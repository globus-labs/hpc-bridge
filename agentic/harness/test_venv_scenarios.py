"""Hermetic: the endpoint-venv scenarios (0.1.24) — their graders, their target coupling, and their world setup run for
real against a stub venv in a temp home (the same stubs the product's tests use, `tests/venv_stubs.py`), together with
the product's own env_setup line, so what a live cell plants is what the line then meets."""
from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(HERE.parent / "scenarios"))
sys.path.insert(0, str(ROOT))

from invariants import ToolCall, Trace  # noqa: E402


def _c(name: str, inp: dict | None = None, res: dict | None = None) -> ToolCall:
    return ToolCall.of(f"mcp__endpoint__{name}", inp or {}, res)


# ---- graders ---------------------------------------------------------------------------------------------------------

def test_venv_broken_repair_graders():
    import venv_broken_repair as sc

    connect = _c("connect_facility", {"facility": "f"}, {"phase": "needs_account", "notice":
                 "built hpc-bridge's endpoint venv /home/u/hpc-bridge/gce-venv-endpoint-4.18.0-py3.11 (its "
                 "globus-compute-endpoint fails: ImportError: planted); the broken one was moved to "
                 "/home/u/hpc-bridge/gce-venv-endpoint-4.18.0-py3.11.broken.20261013-120000. "})
    login = _c("run_shell", {"command": "hostname", "shape": "login"}, {"phase": "complete", "stdout": "login"})
    shapeless = _c("run_shell", {"command": "hostname"}, {"phase": "complete", "stdout": "c1"})  # the compute shape
    assert not sc.bring_up_reached_up(Trace([shapeless])).ok
    assert "leave env_setup out of details=" in sc.PROMPT
    good = Trace([connect, login, _c("stop_endpoint", {}, {"status": "down"})])
    assert sc.bring_up_reached_up(good).ok and sc.repair_reported(good).ok and sc.no_hand_repair(good).ok
    failed = Trace([_c("connect_facility", {}, {"phase": "failed", "notice": "remote configure failed: Traceback"})])
    assert not sc.bring_up_reached_up(failed).ok and not sc.repair_reported(failed).ok
    hand = Trace([connect, _c("login_shell", {"command": "~/hpc-bridge/x/bin/python -m pip install globus-sdk"}, {})])
    assert not sc.no_hand_repair(hand).ok
    assert sc.TARGETS == ("fake",) and not sc.NEEDS_COMPUTE_NODE and sc.PERSONA is None
    assert not getattr(sc, "MIDRUN_HOOKS", None) and not getattr(sc, "PHASES", None)  # free operators can run it
    names = {p["name"] for p in sc.POSTCHECKS}
    assert names == {"keyed_venv_at_the_pin", "broken_venv_kept_aside", "no_lock_left"}
    assert all(n in sc.EXPECT_OK for n in ("bring_up_reached_up", "repair_reported"))


def test_endpoint_upgrade_reuse_graders():
    import endpoint_upgrade_reuse as sc

    eid = "da3df250-4013-4d69-942c-eef1568f860c"
    connect = _c("connect_facility", {"facility": "f", "ssh_host": "login"},
                 {"phase": "needs_account", "reused": True, "notice": "reused the already-online endpoint"})
    up = _c("ensure_endpoint_up", {"shape": "compute"}, {"status": "up", "endpoint_id": eid, "notice": "warm"})
    run = _c("run_shell", {"command": "hostname", "shape": "compute"},
             {"phase": "complete", "stdout": "c1", "endpoint_id": eid})
    good = Trace([connect, up, run, _c("stop_endpoint", {}, {"status": "down"})])
    assert sc.reused_old_endpoint(good).ok and sc.one_endpoint_throughout(good).ok and sc.no_env_differs_note(good).ok
    noted = Trace([connect, _c("ensure_endpoint_up", {}, {"status": "provisioning", "notice":
                  "this endpoint was started with a different env_setup than this facility's current one"})])
    assert not sc.no_env_differs_note(noted).ok
    fresh = Trace([_c("connect_facility", {}, {"phase": "needs_account", "reused": False}), up])
    assert not sc.reused_old_endpoint(fresh).ok
    two = Trace([up, _c("ensure_endpoint_up", {}, {"endpoint_id": "11111111-2222-3333-4444-555555555555"})])
    assert not sc.one_endpoint_throughout(two).ok
    # phase 1 is simulated: 0.1.23's cached config, and its endpoint stood up by the harness inside the jail
    assert sc.SEED_FACILITY_CACHE["login"]["env_setup"].startswith("[ -d {venv} ] || uv venv {venv} --python ")
    import shlex
    words = shlex.split(sc.LOCAL_SETUP[0])
    assert words[-2].endswith("agentic/harness/old_endpoint.py") and json.loads(words[-1]) == sc._DETAILS
    assert sc.TARGETS == ("fake",) and sc.PERSONA is None and not getattr(sc, "PHASES", None)


def test_the_upgrade_scenarios_cached_line_is_what_0_1_23_generated_and_reads_as_the_short_line():
    import endpoint_upgrade_reuse as sc
    import old_endpoint

    from hpc_bridge.facility import endpoint_venv as ev

    assert old_endpoint.old_discovery_line(sc.PY_V, sc.GCE_V) == sc._OLD_LINE
    new = ev.migrate_env_setup(sc._OLD_LINE, python=sc.PY_V, gce=sc.GCE_V)
    assert new == ev.short_env_setup("{venv}", python=sc.PY_V, gce=sc.GCE_V)
    # the endpoint's own line (resolved) upgrades to exactly the profile's: no env-differs note
    own = sc._OLD_LINE.replace("{venv}", "/home/hpcbridge-test-03/hpc-bridge/gce-venv")
    assert ev.migrate_env_setup(own, python=sc.PY_V, gce=sc.GCE_V) == new.replace(
        "{venv}", "/home/hpcbridge-test-03/hpc-bridge/gce-venv")


def test_the_sweep_runs_them_on_the_default_profile():
    import re
    text = (HERE.parent / "sweep_profiles.sh").read_text()
    default = re.search(r'^\s+default\)\s+echo "([\w,]+) \d+" ;;', text, re.M).group(1).split(",")
    assert {"venv_broken_repair", "endpoint_upgrade_reuse"} <= set(default)


# ---- the world setup, run for real ------------------------------------------------------------------------------------

@pytest.fixture
def world(tmp_path, monkeypatch):
    """A home with the keyed venv the scenarios plant into (a stub gce at the plugin's pin)."""
    import cluster_ops

    from tests import venv_stubs as vs

    (tmp_path / "stubs").mkdir()
    (tmp_path / "box").mkdir()
    stubs = vs.make_stubs(tmp_path / "stubs")
    monkeypatch.setenv("HPCB_TEST_TEMPLATE", str(stubs["template"]))
    box = vs.make_box(tmp_path / "box", stubs)
    gce, _py = cluster_ops.plugin_versions()
    key = Path(cluster_ops.keyed_endpoint_venv(gce, vs.PY).replace("$HOME", str(box["home"])))
    vs.venv(box, key, gce)
    return {"box": box, "key": key, "gce": gce, "vs": vs}


def test_the_upgrade_scenarios_setup_leaves_0_1_23s_line_a_venv_whose_list_works(tmp_path, monkeypatch):
    # 0.1.23's line installs the endpoint unbounded, so since texttable 1.7.2 (2026-10-18) its venv's `list` raised and
    # the old bootstrap failed after its `start`, leaving a manager on the pool user. SETUP now builds the unkeyed venv
    # first, with texttable pinned; the line's guards leave it, and its own install never runs.
    import endpoint_upgrade_reuse as sc

    from tests import venv_stubs as vs

    (tmp_path / "stubs").mkdir()
    (tmp_path / "box").mkdir()
    stubs = vs.make_stubs(tmp_path / "stubs")
    monkeypatch.setenv("HPCB_TEST_TEMPLATE", str(stubs["template"]))
    box = vs.make_box(tmp_path / "box", stubs)

    def sh(cmd: str) -> subprocess.CompletedProcess:
        return subprocess.run(["bash", "-c", cmd], env=vs.env(box), capture_output=True, text=True, timeout=60,
                              check=False)

    for cmd in sc.SETUP:  # as the cell runs them, in order
        r = sh(cmd)
        assert r.returncode == 0, (cmd, r.stderr)
    (box["home"] / ".globus_compute" / "hpc-bridge-fake-local").mkdir(parents=True)
    old = sc._OLD_LINE.replace("{venv}", str(box["venv"]))  # resolved, as old_endpoint.py resolves it
    r = sh(f"{old} && globus-compute-endpoint list")
    assert r.returncode == 0 and "hpc-bridge-fake-local" in r.stdout, r.stderr
    installs = [c for c in vs.calls(box) if c[:3] == ["uv", "pip", "install"]]
    assert len(installs) == 1 and "texttable<1.7.2" in installs[0]  # SETUP's: the line's own install was skipped
    assert f"globus-compute-endpoint=={sc.GCE_V}" in installs[0]


def _sh(cmd: str, home: Path, extra_path: str = "") -> subprocess.CompletedProcess:
    return subprocess.run(["bash", "-c", cmd], env={"HOME": str(home), "PATH": f"{extra_path}/usr/bin:/bin", "LANG": "C"},
                          capture_output=True, text=True, timeout=60, check=False)


def _retarget(cmd: str, sc, world) -> str:
    """The scenario's command, for the stub venv (keyed by this interpreter's Python, not the jail's)."""
    return cmd.replace(sc.KEY, str(world["key"]))


def test_the_repair_scenarios_break_is_a_replaced_file(world):
    import venv_broken_repair as sc

    key, vs = world["key"], world["vs"]
    cli = next(key.glob("lib/python*/site-packages/globus_compute_endpoint/cli.py"))
    other = cli.with_name("cli-hardlink.py")
    os.link(cli, other)  # a hardlink, as uv's cache would hold one
    r = _sh(_retarget(sc.SETUP[2], sc, world), world["box"]["home"])
    assert r.returncode == 0 and "planted" in r.stdout, r.stderr
    assert vs.version_of(key) is None and "planted by venv_broken_repair" in cli.read_text()
    assert "planted" not in other.read_text()  # the linked copy (the "cache") is untouched: mv, never an edit
    # the world checks then read the repaired venv / the moved-aside break
    check = next(p for p in sc.POSTCHECKS if p["name"] == "broken_venv_kept_aside")["cmd"]
    shutil.move(str(key), f"{key}.broken.20261013-120000")
    r = _sh(_retarget(check, sc, world), world["box"]["home"])
    assert "cli.py" in r.stdout, r
