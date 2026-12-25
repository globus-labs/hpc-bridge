"""Hermetic: the endpoint-venv scenario (0.1.24) — its graders, its target coupling, and its world setup run for
real against a stub venv in a temp home (the same stubs the product's tests use, `tests/venv_stubs.py`), together with
the product's own env_setup line, so what a live cell plants is what the line then meets."""
from __future__ import annotations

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


def test_the_sweep_runs_it_on_the_default_profile():
    import re
    text = (HERE.parent / "sweep_profiles.sh").read_text()
    default = re.search(r'^\s+default\)\s+echo "([\w,]+) \d+" ;;', text, re.M).group(1).split(",")
    assert "venv_broken_repair" in default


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
