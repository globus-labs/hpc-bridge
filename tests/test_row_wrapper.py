"""The row wrapper (`row_engine.task_script`): what one attempt of a batch row sets up on its worker, run in real bash.

The first tests characterize the wrapper as it was when its bash lived in a Python string (they passed on that code
before it moved to `row_wrapper.sh`); the rest pin how the file is shipped and sent: package data, read once, sent
unchanged after one shell-quoted assignment per value.
"""
from __future__ import annotations

import json
import os
import re
import shlex
import shutil
import subprocess
import sys
import tomllib
from pathlib import Path

import pytest

from hpc_bridge import envs, row_engine, session_shell
from tests.test_batch_sizing import _result, _spawn, _wrapper_env

_BASH = shutil.which("bash")
needs_bash = pytest.mark.skipif(_BASH is None, reason="needs bash")

_SHOW = ("printf 'CPUS=%s GPUS=%s OMP=%s MKL=%s OB=%s NE=%s PY=%s SC=%s SR=%s OV=%s CUDA=%s ROCR=%s TRES=%s BIND=%s "
         "IDX=%s ATT=%s DIR=%s F=%s\\n' \"${HPCB_SLOT_CPUS-unset}\" \"${HPCB_SLOT_GPUS-unset}\" \"$OMP_NUM_THREADS\" "
         "\"${MKL_NUM_THREADS-unset}\" \"${OPENBLAS_NUM_THREADS-unset}\" \"${NUMEXPR_NUM_THREADS-unset}\" "
         "\"${PYTHON_CPU_COUNT-unset}\" \"${SLURM_CPUS_PER_TASK-unset}\" \"${SRUN_CPUS_PER_TASK-unset}\" "
         "\"${SLURM_OVERLAP-unset}\" \"${CUDA_VISIBLE_DEVICES-unset}\" \"${ROCR_VISIBLE_DEVICES-unset}\" "
         "\"${SLURM_TRES_PER_TASK-unset}\" \"${SLURM_CPU_BIND-unset}\" \"$HPCB_ROW_INDEX\" \"$HPCB_ATTEMPT\" "
         "\"$HPCB_TASK_DIR\" \"$HPCB_F_x\"")


def _seen(tail: str) -> dict[str, str]:
    line = next(ln for ln in tail.splitlines() if ln.startswith("CPUS="))
    return dict(kv.split("=", 1) for kv in line.split(" "))


_VALUE = "a;b|c&d'e\"$HOME`id`"


def _row(tmp_path: Path, *, slot=None, index=3, attempt=2, value=_VALUE, **env):
    tmp_path.mkdir(parents=True, exist_ok=True)
    fields = row_engine.row_values({"x": value}, index, {"x"})
    script = row_engine.task_script(_SHOW, results_dir=str(tmp_path / "rd"), index=index, attempt=attempt,
                                    task_walltime_s=30, fields=fields, slot=slot)
    rep = _result(_spawn(script, _wrapper_env(tmp_path, **env)))
    assert rep.rc == 0, (rep.rc, rep.why, rep.error, rep.stderr_tail)
    return rep, _seen(rep.tail)


def _gpu_slot(**kw):
    base = dict(cores=2, cpu_ids=(0, 1, 2, 3), gpus=1, gpu_ids=("0", "1"), gpu_kind="cuda", pin=False, claim_wait_s=5,
                token="ab" * 8)
    base.update(kw)
    return row_engine.Slot(**base)


# ---- characterization (the wrapper's behaviour, unchanged by where its text lives) -----------------------------------

@needs_bash
def test_a_sized_gpu_row_gets_its_slot_its_thread_counts_its_gpu_and_a_srun_that_can_run(tmp_path):
    rep, seen = _row(tmp_path, slot=_gpu_slot(), SLURM_TRES_PER_TASK="cpu=8,gres/gpu:1",
                     SLURM_CPU_BIND="mask_cpu:0xFF", OMP_NUM_THREADS="99")
    assert seen["CPUS"] == "0,1" and seen["GPUS"] == "0" and rep.cpus == "0,1" and rep.gpu_ids == "0", seen
    for k in ("OMP", "MKL", "OB", "NE", "PY", "SC", "SR"):
        assert seen[k] == "2", (k, seen)
    assert seen["OV"] == "1" and seen["CUDA"] == "0" and seen["ROCR"] == "unset", seen
    assert seen["TRES"] == "cpu=2,gres/gpu:1" and seen["BIND"] == "unset", seen   # srun 23.11+ runs (F3)
    assert seen["IDX"] == "3" and seen["ATT"] == "2" and seen["DIR"].endswith("/rd/tasks/3/attempt-2"), seen
    assert seen["F"] == _VALUE, seen   # the row's value is data: every character as given


@pytest.mark.slow
@needs_bash
def test_a_cpu_row_on_a_cuda_block_sees_no_gpu_and_on_a_rocm_block_is_not_restricted(tmp_path):
    _rep, cuda = _row(tmp_path / "c", slot=_gpu_slot(cores=1, gpus=0))
    assert cuda["CUDA"] == "" and cuda["GPUS"] == "", cuda           # an empty CUDA_VISIBLE_DEVICES hides every GPU
    _rep, rocm = _row(tmp_path / "r", slot=_gpu_slot(cores=1, gpus=0, gpu_kind="rocm"))
    assert rocm["ROCR"] == "unset" and rocm["CUDA"] == "unset", rocm  # status says it is not restricted (gpu_note)


@needs_bash
def test_an_unsized_row_claims_nothing_and_keeps_the_sessions_thread_counts(tmp_path):
    rep, seen = _row(tmp_path, OMP_NUM_THREADS="99")
    assert seen["CPUS"] == "unset" and seen["OMP"] == "99" and seen["SC"] == "unset", seen
    assert rep.cpus is None and rep.gpu_ids is None and rep.pinned is False, rep
    meta = json.loads((tmp_path / "rd" / "tasks" / "3" / "attempt-2" / "meta.json").read_text())
    assert meta["index"] == 3 and meta["attempt"] == 2 and meta["job"] == "101", meta
    assert rep.index == 3 and rep.attempt == 2 and rep.job == "101" and rep.remaining_s is not None, rep


# ---- the file: shipped as package data, read once, sent unchanged ----------------------------------------------------

_FILE = Path(row_engine.__file__).with_name(row_engine.WRAPPER_FILE)
_TEXT = _FILE.read_text(encoding="utf-8")
_SENT = row_engine.without_comment_lines(_TEXT)
_NAMES = re.compile(r"__hb_([A-Z][A-Z0-9_]*)")   # capitals: the values task_script assigns; lower case: the wrapper's own


def _render(*, sized: bool, command: str = "echo hi", index: int = 0) -> tuple[str, str]:
    """A rendered script with every optional input given, and its header (the assignments between guard and file)."""
    guard = session_shell.Guard.new("123")
    act = envs.Activation(how="activate", key="d" * 16, line="export HPCB_TAG=act")
    script = row_engine.task_script(command, results_dir="$HOME/.hpc-bridge/batches/b1", index=index, attempt=1,
                                    task_walltime_s=60, session=session_shell.Session("s1", "$HOME/.hpc-bridge"),
                                    guard=guard, fields=row_engine.row_values({"x": _VALUE}, index, {"x"}),
                                    slot=_gpu_slot(memory_mb=512, pin=True) if sized else None,
                                    env_sh=envs.activation_sh(act, "a1b2c3d4e5f60718"))
    prefix = session_shell.guard_prefix(guard)
    assert script.startswith(prefix)
    return script, script[len(prefix):len(script) - len(_SENT)]


def test_the_wrapper_ships_beside_its_module_and_every_row_ends_with_its_code():
    assert row_engine.read_wrapper() == _TEXT                       # importlib.resources finds the installed file
    a, _ = _render(sized=True, command="echo a; exit 3", index=0)
    b, _ = _render(sized=False, command=_VALUE, index=7)
    assert a.endswith(_SENT) and b.endswith(_SENT)                  # the same text for every row: no value spliced in
    assert "@@" not in _TEXT and "__hb_COMMAND_B64" in _SENT
    assert not re.search(r"(?m)^\s*#", _SENT)                        # no whole-line comment is sent


@needs_bash
def test_the_sent_code_is_the_files_script_less_its_comments():
    def parsed(text: str) -> str:   # bash's own reading of the text as a function body: comments gone, code kept
        proc = subprocess.run([_BASH, "-c", 'eval "__hb_f() {\n$1\n}" && declare -f __hb_f', "_", text],
                              capture_output=True, text=True, timeout=30)
        assert proc.returncode == 0 and proc.stdout, proc.stderr
        return proc.stdout
    assert parsed(_SENT) == parsed(_TEXT)


def test_a_missing_wrapper_fails_naming_the_file_and_the_cause():
    with pytest.raises(RuntimeError, match=r"no-such\.sh.*No such file") as err:
        row_engine.read_wrapper("hpc_bridge", "no-such.sh")
    assert "reinstall" in str(err.value) and isinstance(err.value.__cause__, OSError)


_PROBE = """
import sys
from pathlib import Path
import hpc_bridge.server
from hpc_bridge import row_engine
assert Path(row_engine.__file__).resolve().is_relative_to(Path(sys.argv[1]).resolve()), row_engine.__file__
try:
    row_engine.task_script("echo hi", results_dir="/r", index=0, attempt=1, task_walltime_s=10)
except RuntimeError as exc:
    print("RAISED", exc)
"""


@pytest.mark.slow
def test_a_missing_wrapper_leaves_the_server_importable_and_the_first_row_names_the_cause(tmp_path):
    """An incomplete install (the file gone) must not take the server's other tools down: it is read on first use."""
    shutil.copytree(_FILE.parent, tmp_path / "hpc_bridge",
                    ignore=shutil.ignore_patterns(row_engine.WRAPPER_FILE, "__pycache__"))
    res = subprocess.run([sys.executable, "-c", _PROBE, str(tmp_path)], capture_output=True, text=True, timeout=120,
                         env={**os.environ, "PYTHONPATH": str(tmp_path)})
    assert res.returncode == 0, res.stderr[-2000:]
    assert "RAISED" in res.stdout and row_engine.WRAPPER_FILE in res.stdout, res.stdout
    assert "No such file" in res.stdout and "reinstall hpc-bridge" in res.stdout, res.stdout


@pytest.fixture
def _no_wrapper(monkeypatch):
    monkeypatch.setattr(row_engine, "WRAPPER_FILE", "no-such.sh")
    row_engine.wrapper_code.cache_clear()
    yield
    row_engine.wrapper_code.cache_clear()


async def test_a_missing_wrapper_refuses_run_batch_with_nothing_recorded_or_sent(tmp_path, _no_wrapper):
    from hpc_bridge import batch, server
    from tests.test_batch_phase1 import _batch_app

    app, _rt, runner = await _batch_app()
    out = await server._run_batch(app, command="echo {x}", rows=[{"x": 0}], task_walltime_s=60,
                                  results_dir=str(tmp_path / "out"))
    assert out.phase == "refused" and "no-such.sh" in out.notice and "reinstall" in out.notice, out
    assert batch.ledger_of(app).batches() == [] and not any(row_engine.RESULT_MARK in c for c in runner.commands)


async def test_a_wrapper_gone_under_a_running_batch_raises_before_a_row_is_reserved(tmp_path, monkeypatch):
    from hpc_bridge import batch
    from tests.test_batch_phase1 import _batch_app, _ok_report, _start

    app, _rt, runner = await _batch_app(workers=3)                       # capacity 2: four rows wait
    out = await _start(app, n=6)
    monkeypatch.setattr(row_engine, "WRAPPER_FILE", "no-such.sh")
    row_engine.wrapper_code.cache_clear()
    try:
        runner.futures[0].finish(_ok_report(0))                         # a slot frees: the next pass would admit
        before = len(runner.commands)
        with pytest.raises(RuntimeError, match=r"no-such\.sh"):
            await batch.tick(app, out.batch_id)
        assert len(runner.commands) == before
        assert app.ledger.counts(out.batch_id).get("backlog") == 4, app.ledger.counts(out.batch_id)
    finally:
        row_engine.wrapper_code.cache_clear()


@pytest.mark.parametrize("sized", [True, False])
def test_the_header_assigns_exactly_what_the_wrapper_reads_each_as_one_quoted_word(sized):
    _script, header = _render(sized=sized)
    words = shlex.split(header)                                     # one word per assignment: no value is code
    assert all(re.fullmatch(r"__hb_[A-Z][A-Z0-9_]*=.*", w, re.S) for w in words), words
    assigned = [w.split("=", 1)[0][len("__hb_"):] for w in words]
    assert len(assigned) == len(set(assigned)), assigned
    assert set(assigned) == set(_NAMES.findall(_SENT))              # none unset, none unused


@needs_bash
def test_a_rendered_row_and_each_piece_it_evals_is_valid_bash():
    script, header = _render(sized=True)
    pieces = [w.split("=", 1)[1] for w in shlex.split(header) if w.split("=", 1)[0].endswith("_SH")]
    assert len(pieces) == 6 and all(pieces), pieces                 # SCRUB REMAINING SESSION ENV FIELDS GPU, all set
    for text in (script, *pieces):
        proc = subprocess.run([_BASH, "-n"], input=text, capture_output=True, text=True, timeout=30)
        assert proc.returncode == 0, (proc.stderr, text[:300])


def test_a_new_wrapper_text_rebuilds_the_plugins_cached_install():
    keys = tomllib.loads((Path(__file__).parents[1] / "pyproject.toml").read_text())["tool"]["uv"]["cache-keys"]
    assert {"file": "src/**/*.sh"} in keys    # uvx rebuilds only on a listed file's change: else old bash, new Python
