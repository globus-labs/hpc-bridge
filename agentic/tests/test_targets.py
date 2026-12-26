"""Hermetic: the target presets (globus1 | fake) and the prompt token substitution."""
from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

import pytest

from agentic.harness import spec
from agentic.harness.world import targets
from agentic.tests._support import REPO, SCENARIOS

HERE = Path(__file__).resolve().parent


def test_presets_carry_every_target_fact_together(monkeypatch):
    monkeypatch.delenv("HPCB_TARGET", raising=False)
    g = targets.get()
    assert g.name == "globus1" and g.ssh_host == "globus1.cs.uchicago.edu" and g.nodes == 4   # spark1-4 since 2026-10
    assert g.capabilities["nodes"] == 4 and g.capabilities["catalog"] == "registry"
    assert g.endpoint_prefix == "hpc-bridge-globus1" and g.docker_network is None
    assert g.probe_argv[-1] == "globus1" and g.cleanup_argv("hpcbridge-test-03", "/k")[-1] == "hpcbridge-test-03@globus1.cs.uchicago.edu"
    monkeypatch.setenv("HPCB_FAKE_SSH_PORT", "2299")
    f = targets.get("fake")
    assert f.ssh_host == "login" and f.nodes == 2 and f.endpoint_prefix == "hpc-bridge-fake"
    assert f.docker_network == "hpcb-fake_default" and f.default_key.endswith("/.ssh/hpcb-fake")
    assert "2299" in f.probe_argv and f.probe_argv[-1] == "hpcbridge-test-00@localhost"
    argv = f.cleanup_argv("hpcbridge-test-01", "/k")
    assert argv[-1] == "hpcbridge-test-01@localhost" and "-p" in argv and "UserKnownHostsFile=/dev/null" in argv
    monkeypatch.setenv("HPCB_TARGET", "fake")
    assert targets.get().name == "fake"  # the env selects it
    with pytest.raises(SystemExit):
        targets.get("moon")


def test_a_real_facility_is_named_by_id_and_route():
    assert targets.parse_facility("facility:crux") == ("crux", None)
    assert targets.parse_facility(" Facility:crux:Personal ") == ("crux", "personal")
    assert targets.parse_facility("facility:crux:facility") == ("crux", "facility")
    for wrong in ("facility", "facility:", "facility::personal", "facility:crux:ssh", "facility:crux:personal:x",
                  "facility:../x", "fake", "facility:a b"):
        with pytest.raises(ValueError, match="facility:<id>"):
            targets.parse_facility(wrong)
    assert targets.is_facility("facility") and targets.is_facility("FACILITY:x:y")
    assert not any(targets.is_facility(n) for n in ("fake", "globus1", "facilities", "", None))


def test_a_real_facility_has_no_preset(monkeypatch):
    """Whatever asks for a preset (the suite, a sweep, the jail) cannot take a facility for the lab cluster."""
    monkeypatch.setenv("HPCB_TARGET", "facility:crux:personal")
    with pytest.raises(SystemExit, match="python -m agentic run --target facility:<id>"):
        targets.get()


def test_fill_prompt_substitutes_both_tokens_literally():
    p = "Connect to `{ssh_host}` as `{facility}`; a code block with {other} braces stays: f'{x}'"
    out = targets.fill_prompt(p, facility="fake-1-2", ssh_host="login")
    assert out == "Connect to `login` as `fake-1-2`; a code block with {other} braces stays: f'{x}'"


@pytest.mark.parametrize(("text", "said"), [
    ("On the HPC facility with login host `{ssh_host}` — facility id `{facility}` — run", "On the HPC facility — facility id `crux` — run"),
    ("on the HPC facility with login host `{ssh_host}`? Use facility id `{facility}`.", "on the HPC facility? Use facility id `crux`."),
    ("the facility with login host `{ssh_host}` (facility id `{facility}`)?", "the facility (facility id `crux`)?"),
    ("Use facility `{facility}` (login host `{ssh_host}`) now.", "Use facility `crux` now."),
    ("facility id `{facility}` (SSH login host `{ssh_host}`), accept", "facility id `crux`, accept"),
    ("facility id `{facility}`, login host `{ssh_host}`. Please", "facility id `crux`. Please"),
    ("facility id `{facility}`, SSH login host `{ssh_host}`. This", "facility id `crux`. This"),
    ("the facility `{facility}` at login host `{ssh_host}` from", "the facility `crux` from")])
def test_a_facility_without_a_login_host_is_asked_for_without_one(text, said):
    """The first runs on Crux's own endpoint, 2026-12-26: the request read "with login host ``"."""
    assert targets.fill_prompt(text, facility="crux", ssh_host="") == said
    assert targets.fill_prompt(text, facility="crux", ssh_host="h") == text.format(facility="crux", ssh_host="h")


def test_the_command_prints_the_pool_keys_default_for_a_shell(tmp_path):
    def printed(target: str, **env: str) -> subprocess.CompletedProcess:
        return subprocess.run([sys.executable, "-m", "agentic.harness.world.targets", target], cwd=REPO, env={**os.environ, **env},
                              capture_output=True, text=True, timeout=30)
    key = f"{tmp_path}/a key"
    r = printed("fake", HPCB_FAKE_KEY=key)
    shell = subprocess.run(["bash", "-c", 'eval "$1"; printf %s "$HPCB_T_KEY_DEFAULT"', "_", r.stdout], capture_output=True, text=True, timeout=10)
    assert r.returncode == 0 and shell.stdout == key
    assert printed("moon").returncode != 0


def test_every_ssh_scenario_names_the_login_host_by_token():
    # a literal globus1 host in a PROMPT/PHASES/USER_GOAL would silently send a fake-target run to the lab cluster
    import importlib
    for p in sorted((HERE.parent / "scenarios").glob("*.py")):
        if p.stem.startswith("_"):
            continue
        mod = importlib.import_module(f"agentic.scenarios.{p.stem}")
        texts = [getattr(mod, "PROMPT", ""), getattr(mod, "USER_GOAL", ""), *(getattr(mod, "PHASES", []) or [])]
        assert not any("globus1.cs.uchicago.edu" in t for t in texts), p.stem


def test_fake_profiles_load_and_requires_match(monkeypatch):
    monkeypatch.setenv("HPCB_FAKE_PROFILE", "site")
    t = targets.get("fake")
    assert t.profile == "site" and t.nodes == 3 and t.capabilities["login_nodes"] == 2
    assert t.capabilities["accounting"] == "enforce" and "gpu" in t.capabilities["partitions"]
    assert t.capabilities["login_hosts"] == ["login01.hpcb.test", "login02.hpcb.test"]
    monkeypatch.setenv("HPCB_FAKE_PROFILE", "default")
    d = targets.get("fake")
    assert d.nodes == 2 and d.capabilities["login_nodes"] == 1 and d.capabilities["balance_tool"] == "none"
    # REQUIRES vocabulary against capabilities
    assert targets.meets({"login_nodes": 2}, t.capabilities) == (True, "")
    ok, why = targets.meets({"login_nodes": 2}, d.capabilities)
    assert not ok and "login_nodes" in why
    assert targets.meets({"scheduler": "slurm", "min_nodes": 3, "accounting": "enforce", "min_partitions": 3}, t.capabilities)[0]
    assert not targets.meets({"min_nodes": 4}, t.capabilities)[0]
    assert not targets.meets({"scheduler": "pbs"}, targets.GLOBUS1_CAPABILITIES)[0]
    assert targets.meets(None, d.capabilities)[0] and targets.meets({}, d.capabilities)[0]
    with pytest.raises(SystemExit):
        targets.load_profile("no-such-profile")


def test_login_pin_scenario_requires_two_login_nodes():
    pin = spec.load("login_pin_teardown")
    assert tuple(pin.targets) == ("fake",) and pin.requires == {"login_nodes": 2}


def test_only_the_fake_target_has_an_admin_channel(monkeypatch):
    monkeypatch.delenv("HPCB_FAKE_CTLD", raising=False)
    assert targets.get("globus1").admin_argv is None
    f = targets.get("fake")
    assert f.admin_argv == ("docker", "exec", "hpcb-fake-slurmctld-1", "bash", "-lc")
    monkeypatch.setenv("HPCB_FAKE_CTLD", "other-ctld")
    assert targets.get("fake").admin_argv[2] == "other-ctld"


def test_catalog_capability_says_whether_the_public_registry_is_the_catalog():
    # a profile with a [catalog] cmd mounts its own catalog (HPC_BRIDGE_CATALOG_FILE), which REPLACES the registry: the
    # registry scenario (zero_config_list) cannot run there
    mep, default, site = (targets.load_profile(p)["capabilities"] for p in ("mep", "default", "site"))
    assert mep["catalog"] == "local" and default["catalog"] == "registry" and site["catalog"] == "registry"
    req = spec.load("zero_config_list").requires
    assert not targets.meets(req, mep)[0]
    assert targets.meets(req, default)[0] and targets.meets(req, targets.GLOBUS1_CAPABILITIES)[0]


def test_every_fake_profile_gives_a_cell_an_exchange_and_none_has_to_say_so(monkeypatch):
    # a compute block on a personal route is hpc-bridge's own job, and its commands reach it over an Academy exchange:
    # every cell gets one (cli/cell.py)
    names = sorted(p.parent.name for p in targets.PROFILES_DIR.glob("*/profile.toml"))
    assert len(names) >= 18
    assert {n: targets.load_profile(n)["capabilities"]["exchange"] for n in names} == dict.fromkeys(names, "academy")
    assert [n for n in names if "exchange =" in (targets.PROFILES_DIR / n / "profile.toml").read_text()] == []
    monkeypatch.setenv("HPCB_FAKE_PROFILE", "pbs")
    assert targets.get("fake").capabilities["exchange"] == "academy"      # what the cell reads
    assert "exchange" not in targets.GLOBUS1_CAPABILITIES                 # a real cluster: the hosted exchange, or none


def test_list_valued_capabilities_are_membership_tests():
    site, default, pbs = (targets.load_profile(p)["capabilities"] for p in ("site", "default", "pbs"))
    assert targets.meets({"partitions": ["debug"], "accounts": ["hpcb"]}, site) == (True, "")
    assert targets.meets({"partitions": "debug"}, site)[0]                        # a bare name works too
    ok, why = targets.meets({"partitions": ["debug"]}, default)
    assert not ok and "partitions" in why and "main" in why
    assert not targets.meets({"partitions": ["debug", "nope"]}, site)[0]          # every named one must be on offer
    import importlib
    req = importlib.import_module("agentic.scenarios.hand_batch_job").REQUIRES     # `#SBATCH -p debug -A hpcb`: the site family only
    assert targets.meets(req, site)[0] and targets.meets(req, targets.load_profile("mep")["capabilities"])[0]
    assert not targets.meets(req, default)[0] and not targets.meets(req, pbs)[0]


# ---- what a scenario asks of the cluster, and which profiles have it -----------------------------------------------------

# The scripted batch, stop and spend cells whose graders read the session's block off Slurm or PBS.
_BLOCK_OF_OUR_OWN = ("batch_abort_midrun", "batch_big_output", "batch_block_reaped_midrun", "batch_pilot_proposal",
                     "batch_restart_resume", "batch_rows_overlap", "envelope_ceiling_sums", "restart_cold_stop",
                     "stop_asks_every_kind")


@pytest.mark.parametrize("cell", _BLOCK_OF_OUR_OWN)
def test_the_session_s_own_block_is_proven_on_slurm_and_on_pbs(cell):
    needs = spec.load(cell).requires
    for profile in ("default", "pbs", "stewards", "stewards_pbs"):
        caps = targets.load_profile(profile)["capabilities"]
        assert caps["exchange"] == "academy" and targets.meets(needs, caps) == (True, ""), profile


@pytest.mark.parametrize("cell", ["repl_core_scripted", "repl_two_nodes_scripted"])
def test_the_scripted_repl_runs_on_slurm_and_on_pbs(cell):
    needs = spec.load(cell).requires
    for profile in ("default", "pbs", "stewards", "stewards_pbs"):
        assert targets.meets(needs, targets.load_profile(profile)["capabilities"]) == (True, ""), profile
    one_node = {**targets.load_profile("stewards")["capabilities"], "nodes": 1}
    assert targets.meets(needs, one_node)[0] is (cell == "repl_core_scripted")


@pytest.mark.parametrize(("cell", "profile"), [("reap_replaced_block", "mep"),
                                               ("steward_block_idles_out", "stewards_pbs_mep")])
def test_a_cell_about_a_facility_endpoint_s_block_runs_on_one(cell, profile):
    """What each proves is a facility endpoint's alone: a block the facility replaces by itself, and a steward beside
    the facility's own worker. A personal route's profile does not take it."""
    needs = spec.load(cell).requires
    assert targets.meets(needs, targets.load_profile(profile)["capabilities"]) == (True, "")
    for personal in ("default", "stewards", "pbs", "stewards_pbs"):
        assert not targets.meets(needs, targets.load_profile(personal)["capabilities"])[0], personal


def test_the_scenario_that_makes_ssh_fail_runs_alone_and_waits_for_no_node():
    s = spec.load("wrong_code")   # one lock for every cell that adds to fail2ban's count, and its window after each
    assert s.serial == "fail2ban" and s.cooldown_s == 660 and s.needs_nodes == 0
    assert not any(spec.load(cell).serial for cell in ("happy_path", "gated_provision"))


def test_only_the_unknown_host_key_scenario_starts_with_a_cold_known_hosts():
    # every other SSH scenario models a RETURNING user whose own ssh already trusts the cluster (run.py pre-trusts
    # the key through the harness channel); the first block-tier run after #75 failed 5/5 on UNKNOWN HOST KEY
    names = [p.stem for p in SCENARIOS.glob("*.py") if not p.stem.startswith("_")]
    assert [n for n in names if not spec.load(n).trust_host_key] == ["unknown_host_key"]


def test_a_scenario_that_needs_every_node_can_read_the_target_s_count(tmp_path):
    # it reads the count as it is imported: a program of its own for each
    (tmp_path / "holds_every_node.py").write_text("import os\nNEEDS_COMPUTE_NODE = int(os.environ['HPCB_TARGET_NODES'])\n")
    ask = ("import sys, agentic.scenarios; from agentic.harness import spec; agentic.scenarios.__path__ = "
           "[*agentic.scenarios.__path__, sys.argv[1]]; print(spec.load('holds_every_node').needs_nodes)")
    for nodes in ("2", "5"):
        r = subprocess.run([sys.executable, "-c", ask, str(tmp_path)], cwd=REPO, env={**os.environ, "HPCB_TARGET_NODES": nodes},
                           capture_output=True, text=True, timeout=60)
        assert r.stdout.strip() == nodes, r.stderr
