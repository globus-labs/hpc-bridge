"""What a test run leaves in the system's temp directory: none of the state dirs its conftest made."""
import os
import subprocess
import sys
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parent.parent
QUICK = {"tests": "tests/test_core.py::test_the_two_queues_are_gone",   # one test that needs next to nothing
         "agentic/tests": "agentic/tests/test_invariants.py::test_logical_name_strips_namespace"}


def _run(tier: str, tmp: Path, *args: str, state: Path | None = None) -> list[str]:
    """Run one quick test of `tier` in a pytest of its own, with `tmp` as its temp directory: what it left there, but
    for pytest's own `pytest-of-<user>`."""
    tmp.mkdir()
    env = {k: v for k, v in os.environ.items() if not k.startswith(("HPC_BRIDGE_", "PYTEST_"))}
    env |= {"TMPDIR": str(tmp), "PYTHONPATH": os.pathsep.join([str(REPO / "src"), env.get("PYTHONPATH", "")]).rstrip(os.pathsep)}
    if state is not None:
        env["HPC_BRIDGE_STATE_DIR"] = str(state)
    p = subprocess.run([sys.executable, "-m", "pytest", "-q", "-p", "no:cacheprovider", *args, QUICK[tier]], cwd=REPO,
                       env=env, capture_output=True, text=True, timeout=120)
    assert p.returncode == 0 and "1 passed" in p.stdout, p.stdout + p.stderr
    return sorted(d.name for d in tmp.iterdir() if not d.name.startswith("pytest-of-"))


@pytest.mark.slow
@pytest.mark.parametrize("workers", ["0", "2"])
@pytest.mark.parametrize("tier", sorted(QUICK))
def test_a_run_removes_the_state_dir_it_made(tier, workers, tmp_path):
    pytest.importorskip("xdist")
    assert _run(tier, tmp_path / "t", "-n", workers) == []


@pytest.mark.slow
@pytest.mark.parametrize("tier", sorted(QUICK))
def test_a_run_leaves_the_state_dir_it_was_given(tier, tmp_path):
    pytest.importorskip("xdist")
    given = tmp_path / "given"
    given.mkdir()
    (given / "kept").write_text("the caller's own")
    assert _run(tier, tmp_path / "t", "-n", "2", state=given) == []
    assert (given / "kept").read_text() == "the caller's own"


@pytest.mark.slow
@pytest.mark.parametrize("workers", ["0", "2"])
@pytest.mark.parametrize("tier", sorted(QUICK))
def test_two_runs_given_one_state_dir_never_share_it(tier, workers, tmp_path):
    """A shell that exports HPC_BRIDGE_STATE_DIR gives it to every run it starts: each keeps to a dir of its own in it,
    its workers (gw0, gw1, ...) below that, so two runs at once share no file, lock or ledger."""
    pytest.importorskip("xdist")
    given = tmp_path / "given"                              # not made yet: the run makes it
    for n in (1, 2):
        assert _run(tier, tmp_path / f"t{n}", "-n", workers, state=given) == []
        runs = sorted(given.iterdir())
        assert len(runs) == n and all(d.name.startswith("run-") for d in runs), runs
    if workers == "2":
        assert all({d.name for d in run.iterdir()} == {"gw0", "gw1"} for run in runs), [list(r.iterdir()) for r in runs]
