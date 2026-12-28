"""Hermetic: one scenario against a real facility (`python -m agentic run --target facility:<id>`), from the command line
to the ledger. No facility, no Globus and no model is reached: the settings are made up, HOME and the live runner's folder
are the test's own, `ssh` is a stub that writes down how it was called, and the sign-in checks are answered here."""
from __future__ import annotations

import importlib
import itertools
import json
import os
import re
import subprocess
import sys
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any

import pytest
import yaml

from agentic.cli import cell, facility_plan, host_cell
from agentic.harness.operators import proctree
from agentic.harness.world import facility_teardown, real_facility, teardown
from agentic.harness.world.spend_guard import environment_problem
from agentic.tests._support import add_scenarios, forget, scenario_source
from hpc_bridge.catalog.bundled import BundledCatalog
from live import manifest, runs
from live import run as live

ACCOUNT = "MadeUpProject"
SETTINGS: dict[str, Any] = {
    "crux": {"ssh_host": "my-crux-alias", "accounts": {"facility": ACCOUNT, "personal": ACCOUNT},
             "runs": {"facility": {"partition": "debug", "cap": "0.25 node-hours"},
                      "personal": {"partition": "debug", "cap": "0.25 node-hours"}}},
    "anvil": {"accounts": {"personal": "abc123456"},
              "runs": {"personal": {"partition": "shared", "cores": 1, "cap": "0.5 SU"}}},
}
SOCKETS = "/tmp/hpcb-made-up-cm"  # noqa: S108 - a path in a command; no ssh here is a real one
WORKS = {"login": ("works", None), "consent": ("works", None)}

_SSH = r'''#!/usr/bin/env bash
printf '%s\x1f' "$@" >> "$STUB_DIR/ssh.calls"; printf '\n' >> "$STUB_DIR/ssh.calls"
cat "$STUB_DIR/ssh.answer" 2>/dev/null
exit "$(cat "$STUB_DIR/ssh.rc" 2>/dev/null || echo 0)"
'''
# In place of run.py: it writes down what it was given, says that it tore down, does what the test's lines say, and ends.
_CHILD = r'''
import json, os, sys
from pathlib import Path
def _open_files():
    found = []
    for fd in sorted(int(name) for name in os.listdir("/dev/fd") if int(name) > 2):   # the lock's may be a high one
        try:
            os.fstat(fd)
        except OSError:
            continue
        found.append(fd)
    return found
run = json.loads(Path(os.environ["HPCB_FACILITY_RUN"]).read_text())
folder = Path(run["folder"])
Path(os.environ["STUB_DIR"], "child.json").write_text(json.dumps(
    {"argv": sys.argv[1:], "env": dict(os.environ), "cwd": os.getcwd(), "run": run,
     "open": [[s.st_dev, s.st_ino] for s in map(os.fstat, _open_files())],
     "limits": json.loads((folder / "limits.json").read_text()), "catalog": (folder / "catalog.yaml").read_text(),
     "ledger": json.loads((folder.parent.parent / "spend.json").read_text())}))
(folder / "torn-down").touch()
'''


@dataclass
class Desk:
    """The maintainer's machine, made up."""

    tmp: Path
    capsys: pytest.CaptureFixture[str]
    child_does: str = ""
    globus: dict[str, tuple[str, str | None]] = field(default_factory=lambda: dict(WORKS))
    out: str = ""

    @property
    def root(self) -> Path:
        return self.tmp / "live"

    @property
    def ledger(self) -> Path:
        return self.root / "spend.json"

    def settings(self, **facilities: Any) -> None:
        (self.tmp / "facilities.yaml").write_text(yaml.safe_dump({"facilities": {**SETTINGS, **facilities}}))

    def scenario(self, settings: str = "", name: str = "a_scenario") -> None:
        """One that an agent or a script can drive, but for what `settings` say otherwise."""
        forget(f"agentic.scenarios.{name}")
        (self.tmp / "scenarios" / f"{name}.py").write_text(scenario_source(
            name, f'**dict(prompt="Connect to {{facility}}.", script=SCRIPT) | dict({settings})', "async def SCRIPT(ops): pass\n"))

    def run(self, *args: str) -> int:
        """The command, as typed. What it printed is in `out`."""
        shell = dict(os.environ)
        try:
            rc = cell.main(list(args))
        except SystemExit as exc:
            rc = exc.code if isinstance(exc.code, int) else 1
        finally:   # each command is a process of its own
            os.environ.clear()
            os.environ.update(shell)
        self.out = "".join(self.capsys.readouterr())
        return rc

    @property
    def child(self) -> dict[str, Any]:
        file = self.tmp / "child.json"
        return json.loads(file.read_text()) if file.exists() else {}

    @property
    def ssh(self) -> list[list[str]]:
        file = self.tmp / "ssh.calls"
        return [call.split("\x1f") for call in file.read_text().split("\x1f\n")[:-1]] if file.exists() else []

    @property
    def entries(self) -> list[dict[str, Any]]:
        return json.loads(self.ledger.read_text())["entries"] if self.ledger.exists() else []

    def spent(self, amount: float, facility: str = "crux", unit: str = "node-hours") -> None:
        month = host_cell.time.strftime("%Y-%m", host_cell.time.gmtime())
        runs.Ledger(self.ledger).reserve(facility=facility, route="facility", sweep="s", month=month, unit=unit, worst=amount)


@pytest.fixture
def desk(tmp_path, monkeypatch, capsys) -> Desk:
    made = Desk(tmp_path, capsys)
    before = dict(os.environ)
    for name, text in (("ssh", _SSH), ("docker", _SSH.replace("ssh.", "docker.")), ("caffeinate", "#!/bin/sh\n")):
        (tmp_path / "bin").mkdir(exist_ok=True)
        (tmp_path / "bin" / name).write_text(text)
        (tmp_path / "bin" / name).chmod(0o755)
    for folder in ("home", "scenarios", "cm", "live"):
        (tmp_path / folder).mkdir(mode=0o700)
    made.ledger.write_text('{"schema": 1, "entries": []}')
    for name in [n for n in os.environ if n.startswith(("HPCB_", "HPC_BRIDGE_"))]:
        del os.environ[name]
    os.environ.update({"PATH": f"{tmp_path / 'bin'}{os.pathsep}{before['PATH']}", "HOME": str(tmp_path / "home"),
                       "STUB_DIR": str(tmp_path), "HPCB_OPERATOR": "script", "HPCB_RUNID": "r1",
                       "HPCB_FACILITY_SETTINGS": str(tmp_path / "facilities.yaml"),
                       "HPC_BRIDGE_LIVE_DIR": str(tmp_path / "live"), "HPC_BRIDGE_SSH_CONTROL_DIR": SOCKETS})
    add_scenarios(monkeypatch, tmp_path / "scenarios")
    monkeypatch.setattr(host_cell, "ENV_FILE", tmp_path / "no.env")
    monkeypatch.setattr(host_cell, "RUNS", tmp_path / "runs")
    monkeypatch.setattr(live, "globus_state", lambda **kw: made.globus)
    monkeypatch.setattr(manifest, "LOCAL", tmp_path / "no-settings.yaml")
    monkeypatch.setattr(real_facility, "RUN", None)   # put back afterwards: a teardown from here sets it
    monkeypatch.setattr(facility_plan, "LOCAL_PYTHON", "3.13")   # Crux's, whichever one runs these tests
    monkeypatch.setattr(teardown, "_deregister_in_project_env", lambda eids, **kw: pytest.fail("asked Globus"))
    monkeypatch.setattr(sys, "path", list(sys.path))
    monkeypatch.setattr(sys, "dont_write_bytecode", True)   # a scenario may be written twice in one second
    run_jail = cell.Stopper.run_jail

    def stand_in(self, argv, **options):
        assert argv[:3] == [sys.executable, "-m", "agentic.harness.run"]
        return run_jail(self, [sys.executable, "-c", _CHILD + made.child_does, *argv[3:]], **options)

    monkeypatch.setattr(cell.Stopper, "run_jail", stand_in)
    made.settings()
    made.scenario('operators=["claude", "script"]')
    yield made
    forget("agentic.scenarios.a_scenario")
    os.environ.clear()
    os.environ.update(before)


def _written(desk: Desk) -> list[str]:
    """What the command left on the machine."""
    return sorted(str(p.relative_to(desk.tmp)) for p in [desk.root, *desk.root.rglob("*")] if p.exists())


# ---- the dry run -------------------------------------------------------------------------------------------------------

@pytest.mark.parametrize(("target", "route", "host", "needs"), [
    ("facility:crux", "facility", "none: this route has no ssh", "globus"),
    ("facility:crux:personal", "personal", "my-crux-alias", "mfa")])
def test_a_dry_run_says_what_would_run_and_reaches_nothing(desk, monkeypatch, target, route, host, needs):
    monkeypatch.setattr(live, "globus_state", lambda **kw: pytest.fail("asked Globus"))
    monkeypatch.setattr(live, "take_lock", lambda root: pytest.fail("took the lock"))
    assert desk.run("--target", target, "--dry-run", "a_scenario") == 0, desk.out
    rows = dict(line.strip().split(None, 1) for line in desk.out.splitlines()[1:])
    assert rows["facility"].endswith(f"{route} route") and rows["login"] == f"node {host}"
    assert ACCOUNT not in desk.out and rows["account"] == runs.mask(ACCOUNT)
    assert rows["partition"] == "debug" and "at most 1 node(s) for 00:05:00" in rows["block"]
    assert rows["cap"] == "0.25 node-hours for this run" and rows["month"].startswith("20 of 20 node-hours left")
    assert "NOT THERE" not in rows["month"]
    assert rows["operator"] == "script" and rows["scenario"] == "a_scenario: fits"
    assert rows["sign-ins"] == f"not checked (this route needs: {needs})"
    assert rows["command"] == f"{sys.executable} -m agentic.harness.run a_scenario --operator script"
    desk.ledger.unlink()                                     # another folder than the live runner's would show a full month
    assert desk.run("--target", target, "--dry-run", "a_scenario") == 0, desk.out
    assert "NOT THERE YET" in desk.out and "a run is refused" in desk.out
    assert not desk.child and not desk.ssh and _written(desk) == ["live"]


def test_a_dry_run_says_every_reason_a_run_would_be_refused(desk):
    desk.scenario('targets=["fake"], node_actions=True')
    desk.spent(20)
    before = _written(desk)
    os.environ["HPCB_OPERATOR"] = "codex"
    assert desk.run("--target", "facility:crux", "--dry-run", "a_scenario") == 2
    for why in ("no spend left", "operator codex may not drive a real facility", "is for fake only", "node_actions"):
        assert why in desk.out
    assert "WOULD NOT RUN" in desk.out and _written(desk) == before


def test_a_dry_run_is_for_a_real_facility(desk):
    assert desk.run("--target", "fake", "--dry-run", "a_scenario") == 2
    assert desk.out.strip() == "ERROR: --dry-run is for a real facility: --target facility:<id>"


# ---- refused before anything starts ------------------------------------------------------------------------------------

def _refused(desk: Desk, *args: str) -> str:
    """The one line of a run that was refused with exit code 2, having started, asked and written nothing."""
    before = _written(desk)
    assert desk.run(*(args or ("--target", "facility:crux", "a_scenario"))) == 2, desk.out
    assert not desk.child and not desk.ssh and _written(desk) == before
    assert len(desk.out.strip().splitlines()) == 1, desk.out
    return desk.out


@pytest.mark.parametrize(("target", "why"), [
    ("facility:moon", "unknown facility 'moon'"),
    ("facility:", "facility:<id>"),
    ("facility:midway3", "has no entry in hpc-bridge's catalog"),
    ("facility:polaris", "no settings for polaris"),
    ("facility:anvil:facility", "no account and runs block for anvil's facility route"),
    ("facility:deltaai:facility", "has no facility route"),
    ("facility:delta", "a GPU block is opt-in")])
def test_a_facility_without_an_entry_or_settings_is_refused(desk, target, why):
    gpu = {"accounts": {"personal": "x"}, "runs": {"personal": {"cap": "0.3 GPU-hours"}}}
    desk.settings(deltaai={"gpu": True, **gpu}, **({"delta": gpu} if target == "facility:delta" else {}))
    assert why in _refused(desk, "--target", target, "a_scenario")


def test_a_paused_facility_is_refused(desk, monkeypatch):
    load = manifest.load_manifest
    monkeypatch.setattr(manifest, "load_manifest", lambda **kw: [replace(f, paused="moved house") for f in load(**kw)])
    assert "crux is paused in live/facilities.yaml: moved house" in _refused(desk)


def test_a_personal_route_whose_compute_nodes_take_no_commands_is_refused(desk, monkeypatch):
    entries = manifest.seed_entries()
    crux = entries["crux"]
    no_way = {"compute": crux.compute.model_copy(update={"node_exchange": "none"})}
    monkeypatch.setattr(manifest, "seed_entries", lambda: {**entries, "crux": crux.model_copy(update=no_way)})
    assert "cannot take commands on the personal route" in _refused(desk, "--target", "facility:crux:personal", "a_scenario")


@pytest.mark.parametrize(("facility", "route", "local", "refused"), [
    ("crux", "facility", "3.13", False), ("crux", "facility", "3.12", True), ("crux", "facility", "3.14", True),
    ("polaris", "facility", "3.11", True),
    ("crux", "personal", "3.12", False),       # hpc-bridge sets up the endpoint and its Python there
    ("anvil", "facility", "3.12", False)])     # its workers get the Python of whoever asks
def test_a_facility_whose_workers_run_another_python_is_refused(desk, monkeypatch, facility, route, local, refused):
    """A block would start and bill, and hpc-bridge's functions would not load on it."""
    monkeypatch.setattr(facility_plan, "LOCAL_PYTHON", local)
    desk.settings(**{facility: {"ssh_host": "my-alias", "accounts": {route: "MyProject"},
                                "runs": {route: {"partition": "debug", "cap": "0.25 node-hours"}}}})
    desk.run("--dry-run", "--target", f"facility:{facility}:{route}", "a_scenario")
    said = [line for line in desk.out.splitlines() if "Python 3.13" in line]
    assert bool(said) is refused, desk.out
    if refused:
        assert f"this is Python {local}:" in said[0] and "uv run --python 3.13" in said[0]


def test_the_live_folder_is_never_hpc_bridges_own_state(desk):
    os.environ["HPC_BRIDGE_LIVE_DIR"] = str(desk.tmp / "home" / ".hpc-bridge" / "live")
    assert "is hpc-bridge's own state" in _refused(desk)
    assert not (desk.tmp / "home" / ".hpc-bridge").exists()


def test_a_ledger_that_cannot_be_read_is_refused(desk):
    """Never taken for a month with nothing spent."""
    desk.ledger.write_text('{"entries": [{"spe')
    assert "spend.json" in _refused(desk)


@pytest.mark.parametrize(("settings", "said"), [
    ("requiers={}", "unexpected keyword argument 'requiers'"),        # a misspelt setting
    ("persona=NOBODY", "NameError: name 'NOBODY' is not defined"),
])
def test_a_scenario_that_does_not_load_is_refused(desk, settings, said):
    desk.scenario(settings)
    for more in ((), ("--dry-run",)):
        assert said in _refused(desk, "--target", "facility:crux", *more, "a_scenario")
    (desk.tmp / "scenarios" / "of_old.py").write_text('PROMPT = "Go."\n')
    assert "has no SCENARIO" in _refused(desk, "--target", "facility:crux", "of_old")


@pytest.mark.parametrize("named", [True, False])
def test_a_run_without_a_ledger_is_refused_until_one_is_started(desk, monkeypatch, named):
    """In another folder than the live runner's, the month would start again at nothing, under a lock of its own."""
    desk.ledger.unlink()
    desk.root.rmdir()
    if not named:
        monkeypatch.setattr(live, "default_root", lambda: desk.root)
        del os.environ["HPC_BRIDGE_LIVE_DIR"]
    said = _refused(desk)
    assert f"no spend ledger at {desk.ledger}" in said and "HPC_BRIDGE_LIVE_DIR" in said
    command = said.partition("start an empty one: ")[2].strip()
    assert subprocess.run(["bash", "-c", command]).returncode == 0
    assert desk.run("--target", "facility:crux", "a_scenario") == 0, desk.out
    assert len(desk.entries) == 1
    assert desk.root.stat().st_mode & 0o777 == 0o700 and desk.ledger.stat().st_mode & 0o777 == 0o600
    assert subprocess.run(["bash", "-c", command], capture_output=True).returncode != 0      # typed again, it keeps the month
    assert len(desk.entries) == 1


def test_settings_that_are_no_yaml_are_refused_without_a_word_of_them(desk):
    text = (desk.tmp / "facilities.yaml").read_text()
    (desk.tmp / "facilities.yaml").write_text(f"facilities:\n  crux:\n    accounts: {{facility: {ACCOUNT}\n    cap: [\n{text}")
    for more in ((), ("--dry-run",)):
        said = _refused(desk, "--target", "facility:crux", *more, "a_scenario")
        assert ACCOUNT not in said and "accounts" not in said
        assert re.search(r"facilities\.yaml, line \d+: \S", said)


def test_a_run_id_is_used_once(desk):
    assert desk.run("--target", "facility:crux", "a_scenario") == 0, desk.out
    (desk.tmp / "child.json").unlink()
    assert "is there already: give another HPCB_RUNID" in _refused(desk)


@pytest.mark.parametrize("operator", [*cell.OPERATORS, "next-years-agent"])
def test_only_an_operator_known_to_act_through_hpc_bridge_alone_is_let_through(desk, monkeypatch, operator):
    """The others are command-line agents with a shell, which would run on the maintainer's own machine. A new operator
    is refused until it is named."""
    monkeypatch.setenv("CLAUDE_CODE_OAUTH_TOKEN", "made-up")
    desk.scenario()
    os.environ["HPCB_OPERATOR"] = operator
    if operator in ("claude", "alcf", "script"):
        assert desk.run("--target", "facility:crux", "--dry-run", "a_scenario") == 0, desk.out
    else:
        assert f"operator {operator} may not drive a real facility" in _refused(desk)


@pytest.mark.parametrize(("settings", "why"), [
    ('targets=["fake"]', "is for fake only"),
    ('targets=["fake", "globus1"]', "is for fake and globus1 only"),
    ('admin_setup=["true"]', "needs admin rights on the cluster (admin_setup)"),
    ('admin_tap={"cmd": "true"}', "needs admin rights on the cluster (admin_tap)"),
    ("node_actions=True", "needs admin rights on the cluster (node_actions)"),
    ("value_collect=True", "is the value study's"),
    ('setup=["true"]', "commands of its own (setup)"),
    ('cleanup=["true"]', "commands of its own (cleanup)"),
    ('local_setup=["true"]', "commands of its own (local_setup)"),
    ('requires={"scheduler": "slurm"}', "needs scheduler"),
    ('requires={"min_nodes": 2}', "needs min_nodes"),
    ('requires={"mfa": "totp"}', "needs mfa"),               # what is not known of a facility is not met
    ("needs_compute_node=4", "needs 4 compute nodes"),
    ('extra_env={"HPC_BRIDGE_ACCOUNT": "other"}', "HPC_BRIDGE_ACCOUNT"),
    ('extra_env={"HPC_BRIDGE_REACH": "1"}', "needs the batch, job, campaign or swarm tools"),
    ("trust_host_key=False", "trust_host_key"),
    ('facility_id="anvil"', "is about another facility"),
    ('postchecks=[{"name": "x", "cmd": "true"}]', "commands of its own on the login node (postchecks)"),
    ('targets=["facility"], postchecks=[{"name": "x", "cmd": "true", "on": "local"}]', "runs commands on this machine"),
    ('world_checks=[lambda *a: None]', "commands of its own on the login node (world_checks)"),
    ('midrun_hooks=[{"after_tool": "status", "cmd": "true"}]', "commands of its own on the login node (midrun_hooks)"),
    ('interphase_setup=["true"]', "commands of its own (interphase_setup)"),
    ('seed_facility_cache=True', "needs a prepared state or login (seed_facility_cache)"),
    ('no_globus_db=True', "needs a prepared state or login (no_globus_db)"),
    ('teardown="leave"', "leaves its endpoint running"),
    ('keep_running=["mine"]', "leaves jobs running"),
    ('phases=[ScriptPhase(SCRIPT, server="0.1.39"), ScriptPhase(SCRIPT)]', "would run outside the spend guard"),
    ('phases=[ScriptPhase(SCRIPT, env={"HPC_BRIDGE_USER_DIR": "/x"}), PromptPhase("go")]',
     "sets HPC_BRIDGE_USER_DIR in the server's environment (phases)"),
    ('phases=[ScriptPhase(SCRIPT, env={"HPC_BRIDGE_STEWARDS": "1"})]',      # (extra_env's to say: it is one run's)
     "sets HPC_BRIDGE_STEWARDS in the server's environment (phases)"),
    ('phases=[ScriptPhase(SCRIPT, env={"HPC_BRIDGE_REACH": "1"})]', "needs the batch, job, campaign or swarm tools"),
    ('operators=["claude"]', "is for the operators claude, not script"),
    ('script=None', "operator script cannot drive a_scenario"),
    ('persona="cooperative"', "operator script cannot drive a_scenario: an interactive persona")])
def test_a_scenario_that_does_not_fit_is_refused(desk, settings, why):
    desk.scenario(settings)
    assert why in _refused(desk)


@pytest.mark.parametrize("name", ["session_persistence", "endpoint_reuse", "endpoint_reuse_chain"])
def test_a_scenario_that_works_on_the_login_node_fits_only_a_route_that_has_one(desk, name):
    needs = importlib.import_module(f"agentic.scenarios.{name}").SCENARIO.requires
    desk.scenario(f"requires={needs!r}")
    assert "login_nodes" in _refused(desk)   # the facility's own endpoint serves compute blocks alone
    assert desk.run("--target", "facility:crux:personal", "--dry-run", "a_scenario") == 0, desk.out


def test_a_scenario_may_look_at_the_login_node_when_it_names_the_facility_target(desk):
    desk.scenario('targets=["facility"], postchecks=[{"name": "x", "cmd": "true"}]')
    assert desk.run("--target", "facility:crux", "--dry-run", "a_scenario") == 0, desk.out


@pytest.mark.parametrize("asked", [None, "0", "1"])
def test_a_run_samples_its_nodes_only_when_the_scenario_asks(desk, asked):
    desk.scenario("" if asked is None else f'extra_env={{"HPC_BRIDGE_STEWARDS": "{asked}", "HPC_BRIDGE_TELEMETRY": "1"}}')
    assert desk.run("--target", "facility:crux:personal", "a_scenario") == 0, desk.out
    env = real_facility.server_env(real_facility.FacilityRun(**desk.child["run"]))
    assert env["HPC_BRIDGE_STEWARDS"] == ("1" if asked == "1" else "0")


def test_a_month_with_nothing_left_is_refused(desk):
    desk.spent(19.99)
    assert desk.run("--target", "facility:crux", "--dry-run", "a_scenario") == 0
    assert "0.01 node-hours for this run" in desk.out         # what is left, when it is less than the settings' cap
    desk.spent(0.01)
    assert "no spend left" in _refused(desk)


def test_a_month_spent_while_the_run_was_made_ready_is_refused(desk, monkeypatch):
    """The live runner may have booked it since the plan was made."""
    def signed_in(**kw):
        desk.spent(20)
        return WORKS
    monkeypatch.setattr(live, "globus_state", signed_in)
    assert desk.run("--target", "facility:crux", "a_scenario") == 2
    assert "month was spent meanwhile" in desk.out and not desk.child and len(desk.entries) == 1
    assert list((desk.root / "agentic").iterdir()) == []


def test_a_run_is_refused_while_another_holds_the_lock(desk):
    """The live runner's lock: neither a sweep of its nor another run goes on beside this one."""
    held = live.take_lock(desk.root)
    try:
        assert "is held" in _refused(desk)
    finally:
        live.release_lock(held)


def test_a_missing_sign_in_is_refused_and_leaves_nothing_behind(desk):
    desk.globus = {"login": ("expired", "refused")}
    assert desk.run("--target", "facility:crux", "a_scenario") == 2
    assert "--globus-login" in desk.out and not desk.child and not desk.entries
    desk.globus = dict(WORKS)
    (desk.tmp / "ssh.rc").write_text("255")                 # no open sign-in, which on this route takes a person
    assert desk.run("--target", "facility:crux:personal", "a_scenario") == 2
    assert "not signed in to my-crux-alias: run `" in desk.out and not desk.child and not desk.entries
    assert all("-O" in call or "-G" in call for call in desk.ssh)      # it looked, and never signed in
    assert list((desk.root / "agentic").iterdir()) == []


@pytest.mark.parametrize(("route", "consent"), [("facility", False), ("personal", True)])
def test_a_personal_route_needs_the_consent_its_compute_commands_travel_by(desk, monkeypatch, route, consent):
    asked: list[dict[str, bool]] = []
    monkeypatch.setattr(live, "globus_state", lambda **kw: asked.append(kw) or WORKS)
    assert desk.run("--target", f"facility:crux:{route}", "a_scenario") == 0, desk.out
    assert asked == [{"node_blocks": consent}]


def test_a_sign_in_that_fails_leaves_nothing_behind(desk, monkeypatch):
    def fails(*args, **kw):
        raise SystemExit(2)
    monkeypatch.setattr(cell, "sign_in", fails)                       # the operator's model login
    assert desk.run("--target", "facility:crux", "a_scenario") == 2
    assert "no model login for operator script" in desk.out and not desk.child and not desk.entries
    assert list((desk.root / "agentic").iterdir()) == []
    monkeypatch.setattr(live, "globus_state", lambda **kw: fails())   # and an end that nobody foresaw
    desk.run("--target", "facility:crux", "a_scenario")
    assert not desk.child and not desk.entries and list((desk.root / "agentic").iterdir()) == []


def test_claude_is_refused_without_its_login_or_its_package(desk, monkeypatch):
    desk.scenario()
    os.environ["HPCB_OPERATOR"] = "claude"
    monkeypatch.delenv("CLAUDE_CODE_OAUTH_TOKEN", raising=False)
    monkeypatch.delenv("ANTHROPIC_API_KEY", raising=False)
    assert "no login for Claude" in _refused(desk)
    os.environ["CLAUDE_CODE_OAUTH_TOKEN"] = "made-up"
    monkeypatch.setitem(sys.modules, "claude_agent_sdk", None)
    assert "uv run --with claude-agent-sdk==" in _refused(desk)


def test_a_persona_the_caller_adds_is_held_against_the_operator(desk):
    os.environ["HPCB_PERSONA"] = "cooperative"
    assert "operator script cannot drive a_scenario: an interactive persona" in _refused(desk)


def _on_a_keyless_endpoint(desk: Desk, **more: str) -> None:
    """The `alcf` operator with a simulated user, on an endpoint that no bearer is minted for."""
    desk.scenario('persona="cooperative"')
    os.environ.update({"HPCB_OPERATOR": "alcf", "HPCB_ALCF_NO_AUTH": "1", "HPCB_ALCF_BASE_URL": "http://127.0.0.1:9/v1", **more})


def test_a_user_whom_claude_plays_needs_its_login_and_package(desk, monkeypatch):
    monkeypatch.delenv("CLAUDE_CODE_OAUTH_TOKEN", raising=False)
    monkeypatch.setenv("ANTHROPIC_API_KEY", "made-up")       # cell.sign_in hands that one to the claude operator only
    _on_a_keyless_endpoint(desk, HPCB_SIM_BACKEND="claude")
    assert "no login for Claude" in _refused(desk)
    os.environ["CLAUDE_CODE_OAUTH_TOKEN"] = "made-up"
    monkeypatch.setitem(sys.modules, "claude_agent_sdk", None)
    assert "uv run --with claude-agent-sdk==" in _refused(desk)


@pytest.mark.parametrize("settings", ["", 'persona="cooperative"'], ids=["nobody-answers", "a-user-answers"])
def test_a_model_that_cannot_play_the_user_is_refused_with_or_without_one(desk, settings):
    """So that a dry run and a run say the same: the sign-in looks at the setting, not at the scenario."""
    _on_a_keyless_endpoint(desk, HPCB_SIM_BACKEND="another")
    desk.scenario(settings)
    assert "HPCB_SIM_BACKEND=another is no model that plays the user" in _refused(desk)


def test_a_user_whom_the_alcf_model_plays_needs_nothing_of_claudes(desk, monkeypatch):
    """Beside the `alcf` operator that is so unless the caller says otherwise, also when Claude's login is at hand."""
    monkeypatch.setenv("CLAUDE_CODE_OAUTH_TOKEN", "made-up")
    monkeypatch.setitem(sys.modules, "claude_agent_sdk", None)
    _on_a_keyless_endpoint(desk, HPCB_CLI_TURN_TIMEOUT_S="600")
    assert desk.run("--target", "facility:crux", "a_scenario") == 0, desk.out
    env = desk.child["env"]
    assert env["ALCF_INFERENCE_TOKEN"] and env["HPCB_ALCF_BASE_URL"] == "http://127.0.0.1:9/v1"
    assert "CLAUDE_CODE_OAUTH_TOKEN" not in env            # run.py would take the user for Claude's
    assert env["HPCB_CLI_TURN_TIMEOUT_S"] == "600"         # the operator's own time limit


def test_without_the_projects_environment_it_says_how_to_start_it(desk, monkeypatch):
    monkeypatch.setitem(sys.modules, "agentic.cli.host_cell", None)
    monkeypatch.delattr("agentic.cli.host_cell")
    assert "uv run python -m agentic run --target facility:crux" in _refused(desk)


# ---- what the run is given ---------------------------------------------------------------------------------------------

def test_the_run_is_a_process_of_this_machine_with_folders_of_its_own(desk):
    os.environ.update({"HPC_BRIDGE_ENDPOINT_ID": "someone-elses", "HPC_BRIDGE_ACCOUNT": "other", "HPCB_FAKE_PROFILE": "pbs",
                       "HPC_BRIDGE_SSH_HOST": "elsewhere"})
    assert desk.run("--target", "facility:crux:personal", "a_scenario") == 0, desk.out
    child, folder = desk.child, desk.root / "agentic" / "r1"
    assert child["argv"] == ["a_scenario", "--operator", "script"] and not (desk.tmp / "docker.calls").exists()
    assert Path(child["cwd"]).samefile(folder / "scratch")
    env = child["env"]
    assert env["HPC_BRIDGE_STATE_DIR"] == str(folder / "state") and env["CLAUDE_PLUGIN_DATA"] == str(folder / "plugin-data")
    assert env["CLAUDE_CONFIG_DIR"] == str(folder / "claude") and env["HPC_BRIDGE_TEST_GUARD"] == "1"
    assert env["HPC_BRIDGE_SSH_CONTROL_DIR"] == SOCKETS
    assert env["HPCB_TARGET"] == "facility:crux:personal"
    assert not {"HPC_BRIDGE_ENDPOINT_ID", "HPC_BRIDGE_ACCOUNT", "HPC_BRIDGE_SSH_HOST", "HPCB_FAKE_PROFILE",
                "HPC_BRIDGE_SEARCH_INDEX"} & set(env)
    assert env["HPCB_RUNS_DIR"] == str(desk.tmp / "runs")
    assert folder.stat().st_mode & 0o077 == 0
    assert all("-O" in call for call in desk.ssh)            # the shared sign-in is looked at, never closed
    assert not any("exit" in call or "stop" in call for call in desk.ssh)


@pytest.mark.parametrize(("operator", "kept"), [("claude", {"CLAUDE_CODE_OAUTH_TOKEN"}), ("script", set())])
def test_the_run_gets_the_model_logins_it_uses_and_no_other(desk, operator, kept):
    """An API key would win over the subscription's login, and a script needs none."""
    logins = {name: "made-up" for name in host_cell.MODEL_LOGINS}
    os.environ.update({"HPCB_OPERATOR": operator, **logins})
    assert desk.run("--target", "facility:crux", "a_scenario") == 0, desk.out
    assert set(logins) & set(desk.child["env"]) == kept


@pytest.mark.parametrize("route", ["personal", "facility"])
def test_the_catalog_is_one_entry_and_the_guard_takes_the_run(desk, route):
    assert desk.run("--target", f"facility:crux:{route}", "a_scenario") == 0, desk.out
    child, folder = desk.child, desk.root / "agentic" / "r1"
    [entry] = BundledCatalog(folder / "catalog.yaml").entries()
    run = real_facility.FacilityRun(**child["run"])
    limits = child["limits"]
    assert limits["facility"] == entry.id == run.entry and limits["account"] == ACCOUNT and limits["partition"] == "debug"
    assert (limits["max_nodes"], limits["max_walltime_s"], limits["cap"], limits["gpu"]) == (1, 300, 0.25, False)
    env = real_facility.server_env(run)
    if route == "personal":
        assert entry.compute.endpoint_name == run.endpoint_name == "hpc-bridge-eval-crux-r1" == env["HPC_BRIDGE_ENDPOINT_NAME"]
        assert entry.ssh_host == run.ssh_host == limits["ssh_host"] == "my-crux-alias" and entry.compute_mep_uuid is None
        assert "hpc-bridge-crux-personal" not in child["catalog"]
    else:
        assert entry.compute_mep_uuid and entry.personal is None and run.ssh_host is limits["ssh_host"] is None
        assert "HPC_BRIDGE_ENDPOINT_NAME" not in env
    from agentic.harness.world.spend_guard import Limits
    assert environment_problem(Limits.from_json(json.dumps(limits)), env) is None


@pytest.mark.parametrize("runid", ["personal", "../x", "a b", "", "x" * 80])
def test_the_runs_endpoint_is_never_taken_for_the_maintainers_own(desk, runid):
    """hpc-bridge finds an endpoint by its name: `hpc-bridge-<id>-personal` is the maintainer's."""
    os.environ["HPCB_RUNID"] = runid
    plain = desk.run("--target", "facility:crux:personal", "--dry-run", "a_scenario")
    if runid in ("personal", ""):       # "": a name is made up
        assert plain == 0 and "hpc-bridge-eval-crux-" in desk.out
    else:
        assert plain == 2 and "HPCB_RUNID" in desk.out


@pytest.mark.parametrize("alias", ["eval-crux-r1-login", "eval-crux"])
def test_an_endpoint_that_begins_like_one_of_the_maintainers_is_refused(desk, alias):
    desk.settings(crux={**SETTINGS["crux"], "ssh_host": alias})
    assert f"could be taken for your own hpc-bridge-{alias}:" in _refused(
        desk, "--target", "facility:crux:personal", "a_scenario")


def test_the_operator_is_told_what_the_guard_would_refuse_it(desk):
    desk.settings(crux={**SETTINGS["crux"], "runs": {"personal": {
        "partition": "debug", "nodes": 2, "walltime": "00:10:00", "cap": "0.5 node-hours"}}})
    assert desk.run("--target", "facility:crux", "a_scenario") == 0, desk.out        # the one route the settings are for
    note = desk.child["run"]["note"]
    assert desk.child["run"]["route"] == "personal" and "`crux-personal`" in note
    assert f"account='{ACCOUNT}', partition='debug', nodes=2, walltime='00:10:00'" in note


# ---- the month's ledger ------------------------------------------------------------------------------------------------

_JOB = ("create table job (id text, native_id text, state text, source text, partition text, script_path text,"
        " created_at real)")
_OTHER = "create table campaign (created_at real); create table envelope (created_at real)"
_APPROVED = 'print(json.dumps({"event": "approved", "booking": "b1", "amount": 0.2}), file=open(folder / "spend-guard.jsonl", "a"))\n'
_SECOND = _APPROVED.replace("b1", "b2")
_RELEASED = 'print(json.dumps({"event": "released", "booking": "b1"}), file=open(folder / "spend-guard.jsonl", "a"))\n'
_RAISED = 'print(json.dumps({"event": "raised", "booking": "b1", "amount": 0.3}), file=open(folder / "spend-guard.jsonl", "a"))\n'
_NO_JOBS = (f"import sqlite3\ncon = sqlite3.connect(folder / 'state' / 'ledger.sqlite3')\n"
            f"con.executescript({_JOB + ';' + _OTHER!r})\n")


_KILLED = "(folder / 'torn-down').unlink()\nimport signal\nos.kill(os.getpid(), signal.SIGKILL)\n"


def _job(*natives: str | None) -> str:
    rows = [(f"job-0123456789a{n}", native, "running", "pool_block", "debug", "", n) for n, native in enumerate(natives)]
    return _NO_JOBS + f"con.executemany('insert into job values (?, ?, ?, ?, ?, ?, ?)', {rows!r})\ncon.commit()\n"


def _answers(*answers: tuple[str, dict[str, Any]], apart: float | None = 5.0, asks_with: int | None = None) -> str:
    """The child's lines that keep the run's record: each tool it called, what hpc-bridge answered a second later, and
    `apart` seconds to the next call (None: a record without times). The message with call `asks_with` first asks the user
    something, who takes 400 s."""
    rows: list[dict[str, Any]] = []
    clock = 0.0

    def row(kind: str, *blocks: dict[str, Any]) -> None:
        rows.append({"__type__": kind, "content": list(blocks), **({} if apart is None else {"__t__": clock})})

    for n, (tool, answer) in enumerate(answers):
        use = {"__type__": "ToolUseBlock", "id": f"t{n}", "name": f"mcp__endpoint__{tool}", "input": {}}
        if n == asks_with:
            row("AssistantMessage", {"__type__": "ToolUseBlock", "id": "q", "name": "AskUserQuestion", "input": {}}, use)
            clock += 400
            row("UserMessage", {"__type__": "ToolResultBlock", "tool_use_id": "q", "content": "yes"})
        else:
            row("AssistantMessage", use)
        clock += 1
        row("UserMessage", {"__type__": "ToolResultBlock", "tool_use_id": f"t{n}", "content": json.dumps(answer)})
        clock += apart or 0
    text = "".join(json.dumps(row) + "\n" for row in rows)
    return ("kept = Path(os.environ['HPCB_RUNS_DIR'], os.environ['HPCB_RUNID'] + '-a_scenario')\nkept.mkdir(parents=True)\n"
            f"(kept / 'messages.jsonl').write_text({text!r})\n")


def _final(*jobs: str | None, held: bool = False, multi: bool = False, checks: bool = False) -> tuple[str, dict[str, Any]]:
    """The stop of a session on a facility's own endpoint, in hpc-bridge's words: the blocks it left, the last one first."""
    from hpc_bridge import config
    from hpc_bridge.context import AppCtx, LeftBlock
    from hpc_bridge.facility.mep import MEPFacility
    from hpc_bridge.notices.stop import _no_cancel_notice
    from hpc_bridge.profile import Profile
    app = AppCtx(facility=MEPFacility(endpoint_id="e", name="m", user_opts={}), profile=Profile(), stewards=config.stewards())
    left = [LeftBlock(endpoint_id="e", job=job, until=240.0, left_at=0.0, how="switch" if n else "stop", kind="block",
                      partition="debug", account=ACCOUNT, held="its submit timed out" if held else None, multi=multi,
                      check_queued=checks) for n, job in enumerate(jobs)]
    return "stop_endpoint", {"status": "draining", "block_job_id": jobs[0] if jobs else None,
                             "notice": _no_cancel_notice(app, left, 0.0, current=left[0] if left else None)}


_UP = "ensure_endpoint_up", {"status": "up", "block_job_id": "4242.made-up"}
_COMING = "ensure_endpoint_up", {"status": "provisioning"}
_ASKED = "ensure_endpoint_up", {"status": "needs_confirmation"}
_NO_ANSWER = "ensure_endpoint_up", {"error": "the call timed out"}


def _qstat(walltime: str, state: str = "F", natives: tuple[str, ...] = ("4242.made-up",)) -> str:
    job = {"Job_Name": "hpcb-job-0123456789a0", "job_state": state, "queue": "debug", "Resource_List": {"nodect": 1},
           "resources_used": {"walltime": walltime, "ncpus": 1}, "stime": "Fri Dec 25 10:00:00 2026"}
    from hpc_bridge import meter
    return f"{meter.QSTAT_MARK}\n{json.dumps({'Jobs': dict.fromkeys(natives, job)})}\nHPCB_QSTAT_RC=0\n{meter.END_MARK}\n"


def test_the_whole_cap_is_booked_before_anything_starts_and_a_run_that_bought_nothing_costs_nothing(desk):
    assert desk.run("--target", "facility:crux", "a_scenario") == 0, desk.out
    [while_it_ran] = desk.child["ledger"]["entries"]
    assert (while_it_ran["facility"], while_it_ran["unit"], while_it_ran["worst"], while_it_ran["spend"]) == (
        "crux", "node-hours", 0.25, None)
    [after] = desk.entries
    assert after == {**while_it_ran, "spend": 0.0}


@pytest.mark.parametrize(("route", "does", "spend"), [
    ("personal", _APPROVED + _job("4242.made-up"), 0.1),                 # read from the scheduler's own record
    ("personal", _APPROVED + _job(None), None),                          # no job number
    ("personal", _APPROVED + _SECOND + _job("4242.made-up"), None),      # two approved, and one of them on it
    ("personal", _APPROVED + _SECOND + _RELEASED + _job("4242.made-up"), 0.1),
    ("personal", _APPROVED, None),                                       # approved, and no record
    ("personal", _APPROVED + _NO_JOBS, None),                            # approved, and nothing on it
    ("personal", _APPROVED + _RELEASED + _job("4242.made-up"), 0.1),     # said not to have started, and there it is
    ("personal", _APPROVED + _RELEASED, 0.0),                            # hpc-bridge said that nothing started
    ("personal", "(folder / 'spend-guard.jsonl').write_text('{half a li')\n", None),
    ("personal", "(folder / 'state' / 'ledger.sqlite3').write_text('no database, whatever its name says')\n", None),
    # the facility's own endpoint submits the job, and hpc-bridge's stop names it
    ("facility", _APPROVED + _job(None) + _answers(_final("4242.made-up")), 0.1),
    ("facility", _APPROVED + _job(None) + _answers(_UP, _final("4242.made-up"), _final("4242.made-up")), 0.1),
    ("facility", _APPROVED + _RELEASED + _RAISED + _job(None) + _answers(_final("4242.made-up")), 0.1),
    ("facility", _APPROVED + _SECOND + _job(None) + _answers(_final("4242.made-up")), None),  # two approved, one named
    ("facility", _APPROVED + _job(None) + _answers(_UP), None),          # it was never stopped: another may have started
    ("facility", _APPROVED + _job(None) + _answers(_final("4242.made-up"), _UP), None),
    ("facility", _APPROVED + _job(None) + _answers(("stop_endpoint", {"status": "draining", "notice": "not yet"})), None),
    ("facility", _APPROVED + _job(None) + _answers(_final(None)), None),               # a block whose job it cannot name
    ("facility", _APPROVED + _job(None) + _answers(_final()), None),
    ("facility", _APPROVED + _job(None) + _answers(_final("4242.made-up", held=True)), None),    # and maybe another job
    ("facility", _APPROVED + _job(None) + _answers(_final("4242.made-up", multi=True)), None),
    ("facility", _APPROVED + _job(None) + _answers(_final("4242.made-up", checks=True)), None),
    # a check still queued at the first stop may have started another block, which the second no longer speaks of
    ("facility", _APPROVED + _job(None) + _answers(_final("4242.made-up", checks=True), _final("4242.made-up")), None),
    # a block may have come up and gone between two calls, and no answer names that one
    ("facility", _APPROVED + _job(None) + _answers(_COMING, _UP, _final("4242.made-up"), apart=100), 0.1),
    ("facility", _APPROVED + _job(None) + _answers(_COMING, _UP, _final("4242.made-up"), apart=240), None),
    ("facility", _APPROVED + _job(None) + _answers(_COMING, _ASKED, _ASKED, _UP, _final("4242.made-up"), apart=100), None),
    ("facility", _APPROVED + _job(None) + _answers(_ASKED, _ASKED, _UP, _final("4242.made-up"), apart=100), 0.1),
    ("facility", _APPROVED + _job(None) + _answers(_NO_ANSWER, _UP, _final("4242.made-up"), apart=100), 0.1),
    ("facility", _APPROVED + _job(None) + _answers(_NO_ANSWER, _ASKED, _UP, _final("4242.made-up"), apart=100), None),
    ("facility", _APPROVED + _job(None) + _answers(_COMING, _UP, _final("4242.made-up"), asks_with=0), 0.1),
    ("facility", _APPROVED + _job(None) + _answers(_COMING, _UP, _final("4242.made-up"), asks_with=1), None),
    ("facility", _APPROVED + _job(None) + _answers(_UP, _final("4242.made-up"), apart=None), None),
    ("facility", _APPROVED + _job(None), None),                          # the run kept no record of what it was told
    ("facility", _APPROVED + _answers(_final("4242.made-up")), None),    # approved, and hpc-bridge kept no record
    ("facility", _APPROVED + _RELEASED + _RAISED, None),                 # said not to have started, then to cost more
    ("facility", _APPROVED, None)], ids=map(str, itertools.count()))   # (numbers: the texts quote the time of day)
def test_what_the_run_cost_is_written_or_its_whole_cap_stays(desk, route, does, spend):
    (desk.tmp / "ssh.answer").write_text(_qstat("00:06:00"))
    desk.child_does = does + "sys.exit(1)\n"
    assert desk.run("--target", f"facility:crux:{route}", "a_scenario") == 1, desk.out
    [entry] = desk.entries
    assert entry["worst"] == 0.25 and entry["spend"] == (pytest.approx(spend) if spend is not None else None)
    assert ("NOT KNOWN" in desk.out) == (spend is None)
    read = [call for call in desk.ssh if "-O" not in call]
    assert len(read) == (1 if spend == 0.1 else 0)
    for call in read:   # on either route, over the sign-in that is open, and never a new one
        assert "ControlMaster=no" in call and "BatchMode=yes" in call and f"ControlPath={SOCKETS}/%C" in call
        assert "4242.made-up" in call[-1] and call[-2] == "my-crux-alias" and "-i" not in call


def test_a_short_job_costs_the_least_that_its_facility_charges(desk):
    """SDSC charges no job less than 1 SU: 75 s on two cores are 0.0417 SU in the scheduler's record."""
    desk.settings(expanse={"ssh_host": "my-expanse-alias", "accounts": {"personal": "abc123"},
                           "runs": {"personal": {"partition": "debug", "cores": 2, "cap": "1 SU"}}})
    (desk.tmp / "ssh.answer").write_text("4242|COMPLETED|75|1|billing=7200,cpu=2,mem=2G,node=1\nHPCB_SACCT_RC=0\n")
    desk.child_does = _APPROVED + _job("4242")
    assert desk.run("--target", "facility:expanse:personal", "a_scenario") == 0, desk.out
    [entry] = desk.entries
    assert (entry["unit"], entry["worst"], entry["spend"]) == ("SU", 1.0, pytest.approx(1.0)), desk.out


def _on_a_facility_endpoint(*answers: tuple[str, dict[str, Any]]) -> str:
    return _APPROVED + _job(None) + _answers(*answers)


def test_every_job_the_run_was_told_of_is_charged(desk):
    """A block that a switch left is billed too, and so is one hpc-bridge met and would not use."""
    ids = ("4242.made-up", "4243.made-up", "4244.made-up")
    (desk.tmp / "ssh.answer").write_text(_qstat("00:06:00", natives=ids))
    met = "run_shell", {"phase": "needs_confirmation", "notice": "the command reached a new block (job 4244.made-up) instead"}
    desk.child_does = _on_a_facility_endpoint(_UP, met, _final("4243.made-up", "4242.made-up"))
    assert desk.run("--target", "facility:crux", "a_scenario") == 0, desk.out
    assert "record of 3 job(s)" in desk.out and desk.entries[0]["spend"] == pytest.approx(0.3)


def test_a_facility_route_reads_the_record_only_over_a_sign_in_that_is_open(desk):
    (desk.tmp / "ssh.rc").write_text("255")
    desk.child_does = _on_a_facility_endpoint(_final("4242.made-up"))
    assert desk.run("--target", "facility:crux", "a_scenario") == 0, desk.out
    assert desk.ssh and all("-O" in call or "-G" in call for call in desk.ssh)          # asked whether it is open, no more
    assert desk.entries[0]["spend"] is None and "NOT KNOWN" in desk.out
    assert "no ssh sign-in to my-crux-alias is open" in desk.out


def test_a_sign_in_that_closes_during_the_wait_is_not_opened_again(desk, monkeypatch):
    """ssh over a shared connection that has gone would sign in by itself: again and again, on a host that takes a code."""
    monkeypatch.setattr(host_cell, "RECORD_POLL_S", 0.01)
    (desk.tmp / "ssh.answer").write_text(_qstat("00:06:00", state="R"))
    (desk.tmp / "ssh.ended").write_text(_qstat("00:06:00"))     # what a second read would find
    ssh = desk.tmp / "bin" / "ssh"
    ssh.write_text(ssh.read_text().replace("cat ", """case "$*" in
*-O*) [ -e "$STUB_DIR/ssh.read" ] && exit 255; exit 0;;
*-G*) ;;
*) [ -e "$STUB_DIR/ssh.read" ] && cp "$STUB_DIR/ssh.ended" "$STUB_DIR/ssh.answer"; : > "$STUB_DIR/ssh.read";;
esac
cat """, 1))
    desk.child_does = _on_a_facility_endpoint(_final("4242.made-up"))
    assert desk.run("--target", "facility:crux", "a_scenario") == 0, desk.out
    assert len([call for call in desk.ssh if "-O" not in call and "-G" not in call]) == 1
    assert "the ssh sign-in to my-crux-alias has closed" in desk.out and desk.entries[0]["spend"] is None


def test_a_facility_route_waits_for_a_block_nobody_can_end(desk, monkeypatch):
    """It goes on until its idle release, and until its walltime at the most."""
    assert desk.run("--target", "facility:crux", "--dry-run", "a_scenario") == 0
    assert "read on my-crux-alias once the job has ended, if your ssh sign-in there is open" in desk.out
    monkeypatch.setattr(host_cell, "RECORD_WAIT_S", 7.0)
    (desk.tmp / "ssh.answer").write_text(_qstat("00:06:00"))
    desk.child_does = _on_a_facility_endpoint(_final("4242.made-up"))
    assert desk.run("--target", "facility:crux", "a_scenario") == 0, desk.out
    assert "record of 1 job(s), for at most 307 s in all" in desk.out                   # its walltime is five minutes
    assert desk.child["run"]["ssh_host"] is None                                        # the run itself has no ssh


def test_the_registrys_login_host_serves_where_the_settings_name_none(desk):
    crux = {k: v for k, v in SETTINGS["crux"].items() if k != "ssh_host"}
    desk.settings(crux={**crux, "runs": {"facility": crux["runs"]["facility"]}})
    (desk.tmp / "ssh.answer").write_text(_qstat("00:06:00"))
    desk.child_does = _on_a_facility_endpoint(_final("4242.made-up"))
    assert desk.run("--target", "facility:crux", "a_scenario") == 0, desk.out
    host = manifest.seed_entries()["crux"].route("personal").ssh_host
    assert host and {call[-2] for call in desk.ssh if "-O" not in call and "-G" not in call} == {host}
    assert desk.entries[0]["spend"] == pytest.approx(0.1)


def test_the_jobs_of_one_budget_do_not_stand_for_another_approval(desk):
    """A budget and a block were approved. The budget's two jobs are on the record, the block's is not."""
    (desk.tmp / "ssh.answer").write_text(_qstat("00:06:00", natives=("4242.made-up", "4243.made-up")))
    in_a_budget = "con.execute('alter table job add column envelope_id text')\ncon.execute(\"update job set envelope_id = 'e1'\")\n"
    desk.child_does = _APPROVED + _SECOND + _job("4242.made-up", "4243.made-up") + in_a_budget + "con.commit()\n"
    assert desk.run("--target", "facility:crux:personal", "a_scenario") == 0, desk.out
    assert desk.entries[0]["spend"] is None and "NOT KNOWN" in desk.out


def test_a_job_the_scheduler_still_shows_is_waited_for_and_then_charged_in_full(desk, monkeypatch):
    monkeypatch.setattr(host_cell, "RECORD_WAIT_S", 0.0)
    (desk.tmp / "ssh.answer").write_text(_qstat("00:06:00", state="R"))
    desk.child_does = _APPROVED + _job("4242.made-up")
    assert desk.run("--target", "facility:crux:personal", "a_scenario") == 0, desk.out
    assert desk.entries[0]["spend"] is None


def test_the_wait_for_the_records_is_one_for_all_the_jobs(desk, monkeypatch):
    monkeypatch.setattr(host_cell, "RECORD_WAIT_S", 0.0)
    (desk.tmp / "ssh.answer").write_text(_qstat("00:06:00", state="R"))
    desk.child_does = _APPROVED + _job("4242.made-up", "4243.made-up")
    assert desk.run("--target", "facility:crux:personal", "a_scenario") == 0, desk.out
    assert "record of 2 job(s), for at most 0 s in all" in desk.out
    assert not [call for call in desk.ssh if "4243.made-up" in call[-1]]    # the first one used the time up
    assert desk.entries[0]["spend"] is None


def test_an_interrupt_ends_the_wait_for_the_record_and_the_whole_cap_stays(desk, monkeypatch):
    """A Ctrl-C at the terminal reaches the ssh that reads it too. The ledger is written all the same."""
    monkeypatch.setattr(host_cell, "RECORD_WAIT_S", 20.0)
    monkeypatch.setattr(host_cell, "RECORD_POLL_S", 0.01)
    (desk.tmp / "ssh.answer").write_text(_qstat("00:06:00", state="R"))
    ssh = desk.tmp / "bin" / "ssh"
    ssh.write_text(ssh.read_text().replace("cat ", 'case "$*" in *-O*) ;; *) kill -INT "$PPID" $$;; esac\ncat ', 1))
    desk.child_does = _APPROVED + _job("4242.made-up")
    assert desk.run("--target", "facility:crux:personal", "a_scenario") == 0, desk.out
    assert "a Ctrl-C ends the wait" in desk.out and "the wait was ended by a signal" in desk.out
    assert len([call for call in desk.ssh if "-O" not in call]) == 1
    assert desk.entries[0]["spend"] is None and "NOT KNOWN" in desk.out


# ---- a run that was killed ---------------------------------------------------------------------------------------------

@pytest.mark.parametrize("logs_can_be_kept", [True, False])
def test_what_a_killed_run_left_is_torn_down_from_here(desk, logs_can_be_kept):
    (desk.tmp / "ssh.answer").write_text(_qstat("00:06:00"))
    (desk.tmp / "ssh.queue").write_text("4242.made-up me debug hpcb-job-0123456789a0 1 1 1 -- 00:05 R 00:01\n")
    ssh = desk.tmp / "bin" / "ssh"
    ssh.write_text(ssh.read_text().replace("cat ", """case "$*" in
*"qdel 4242"*) : > "$STUB_DIR/ssh.queue"; exit 0;;
*"qstat -u"*) cat "$STUB_DIR/ssh.queue"; exit 0;;
*"tail -n"*) echo "what the endpoint wrote"; exit 0;;
esac
cat """, 1))
    desk.child_does = (_APPROVED + _job("4242.made-up") + "import subprocess\n"
                       + ("" if logs_can_be_kept else "(folder / 'endpoint-logs.txt').mkdir()\n") +
                       "left = subprocess.Popen(['sleep', '60'])\n(folder / 'left').write_text(str(left.pid))\n" + _KILLED)
    assert desk.run("--target", "facility:crux:personal", "a_scenario") == 128 + 9, desk.out
    folder = Path(desk.child["run"]["folder"])
    assert proctree._gone(int((folder / "left").read_text()))                 # the operator's CLI, which could go on
    assert {call[-2] for call in desk.ssh if "-O" not in call} == {"my-crux-alias"}   # never the harness's own cluster
    said = [call[-1] for call in desk.ssh if "-O" not in call]
    name = desk.child["run"]["endpoint_name"]
    cancel, delete, cost = (next(n for n, command in enumerate(said) if what in command)
                            for what in ("qdel 4242.made-up", f"delete {name} --yes", "qstat -x"))
    assert cancel < delete < cost and (folder / "torn-down").exists()
    assert "without its teardown" in desk.out and "own jobs: none left in the queue" in desk.out
    logs = folder / "endpoint-logs.txt"   # `delete` removes them there, so this is the only copy
    if logs_can_be_kept:
        assert logs.read_text() == "what the endpoint wrote\n" and f"the endpoint's logs: {logs}" in desk.out
    else:
        assert "the endpoint's logs could not be kept (" in desk.out
    assert "after the teardown: [" in desk.out and "FAILED from here" not in desk.out
    assert desk.entries[0]["spend"] == pytest.approx(0.1)


def test_a_killed_run_on_a_facilitys_own_endpoint_stays_booked(desk):
    desk.child_does = _APPROVED + _KILLED
    assert desk.run("--target", "facility:crux", "a_scenario") == 128 + 9
    assert "without its teardown" in desk.out and "ends at its idle release" in desk.out and not desk.ssh
    assert desk.entries[0]["spend"] is None


def test_a_teardown_that_cannot_run_from_here_names_what_may_be_left(desk, monkeypatch):
    def broken(*args):
        raise RuntimeError("made up")

    monkeypatch.setattr(facility_teardown, "tear_down", broken)
    (desk.tmp / "ssh.answer").write_text(_qstat("00:06:00"))
    desk.child_does = _APPROVED + _job("4242.made-up") + _KILLED
    assert desk.run("--target", "facility:crux:personal", "a_scenario") == 128 + 9
    for said in ("RuntimeError: made up", "4242.made-up (hpcb-job-0123456789a0)", desk.child["run"]["endpoint_name"],
                 "ssh my-crux-alias 'qstat -u", "ssh my-crux-alias 'ps "):
        assert said in desk.out
    assert desk.entries[0]["spend"] == pytest.approx(0.1)


def test_a_run_that_ended_before_its_server_started_needs_no_teardown(desk):
    desk.child_does = "sys.stdout.flush()\n" + _KILLED
    assert desk.run("--target", "facility:crux:personal", "a_scenario") == 128 + 9
    assert "without its teardown" not in desk.out and desk.entries[0]["spend"] == 0.0


@pytest.mark.parametrize("ends", ["", "import signal; os.kill(os.getppid(), signal.SIGTERM); import time; time.sleep(30)\n"])
def test_the_lock_is_free_after_the_run_and_held_while_it_lasts(desk, ends):
    desk.child_does = ("import fcntl\nfd = os.open(folder.parent.parent / 'sweep.lock', os.O_RDWR)\n"
                       "try:\n    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)\nexcept OSError:\n"
                       "    (folder.parent / 'held').touch()\n" + ends)
    assert desk.run("--target", "facility:crux", "a_scenario") == (128 + 15 if ends else 0)
    assert (desk.root / "agentic" / "held").exists()
    ours = (desk.root / "sweep.lock").stat()
    assert [ours.st_dev, ours.st_ino] in desk.child["open"]           # a run whose starter was killed holds it still
    lock = live.take_lock(desk.root)
    assert lock is not None
    live.release_lock(lock)


def test_the_stubs_are_what_these_tests_used(desk):
    """Not one of them may find the real ssh."""
    assert subprocess.run(["ssh", "-V"], capture_output=True).returncode == 0
    assert desk.ssh == [["-V"]]
