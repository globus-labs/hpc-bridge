"""The node program in roles, and its install in a module of its own (the steward build's step 2: no behaviour change).

hpc_bridge.counterpart is the ONE node program for every mode, run in the role each launch names on its command line
(`--role`), never in counterpart.json: that file is one per facility home, shared by a swarm's nodes and a job's
steward alike. Its roles are `swarm` and (since step 3a) `steward`. Its install in the facility home moved from
swarm_sched into hpc_bridge.node_install.

What it pins:
(a) a missing role reads as `swarm` (a swarm's job script names none), and so does `--role swarm`; the swarm's own
    arguments are handed on as they were;
(b) a role this build does not have refuses to start, saying so — the shipped file, run as a node runs it, exits 2
    before it reads counterpart.json or the credential;
(c) the install, run for real in a home under tmp: the files uploaded under their own sha256 and put in place only
    whole, a small command whatever their size, two versions and two architectures side by side on one home, and
    `node-python`, which starts the node program with the venv of the machine it runs on or says why it cannot;
(d) the credential is written by counterpart.write_secret, a function task on the login shape, to
    `.hpc-bridge/counterpart/credential`, its result waited on 120 s — and never by one that expires sooner than the one
    in place: one rule, held by both functions that write it (`write_secret`, `lay_down`), run here as the endpoint
    runs them (the source the runner sends, in a namespace of its own);
(e) counterpart.json holds what main's did: the exchange, and the facility's `node_proxy` when it names one;
(f) a swarm's job script starts the counterpart from the same directory, and names no role; its counterpart.json is
    the exchange alone, as before.
"""
from __future__ import annotations

import gzip
import hashlib
import json
import os
import re
import shutil
import stat
import subprocess
import sys
import time
from concurrent.futures import Future
from pathlib import Path
from types import SimpleNamespace

import pytest

from tests.support import node_home

SRC = Path(__file__).resolve().parents[1] / "src" / "hpc_bridge"

SWARM_ARGV = ["--swarm", "swm-0123456789ab", "--job", "job-0123456789ab", "--node", "1", "--dir", "/x/jobs/j",
              "--dead-man-s", "3600", "--deadline", "1796260000", "--mailbox", "0b7c9a52-1d3e-4f60-8a71-92b3c4d5e6f7",
              "--native", "1001.pbsserver", "--scheduler", "pbs"]


# ---- (a), (b): the role ------------------------------------------------------------------------------------------------

def test_the_roles_are_swarm_steward_and_sampler_and_a_missing_role_reads_as_swarm():
    from hpc_bridge import counterpart

    # the steward: tests/test_steward_node.py; the sampler (#395): tests/test_node_samplers_node.py
    assert list(counterpart.ROLES) == ["swarm", "steward", "sampler"]
    assert counterpart.role_of(SWARM_ARGV) == ("swarm", SWARM_ARGV)                     # none named: swarm
    assert counterpart.role_of(["--role", "swarm", *SWARM_ARGV]) == ("swarm", SWARM_ARGV)
    assert counterpart.role_of([*SWARM_ARGV, "--role=swarm"]) == ("swarm", SWARM_ARGV)
    role, rest = counterpart.role_of([*SWARM_ARGV, "--lead"])
    assert role == "swarm" and counterpart.parse_args(rest) == {**counterpart.parse_args(SWARM_ARGV), "lead": True}
    assert counterpart.role_of(["--rol", "steward"]) == ("swarm", ["--rol", "steward"])   # never an abbreviation


def test_a_role_this_build_does_not_have_refuses_to_start_saying_so(capsys):
    from hpc_bridge import counterpart

    with pytest.raises(SystemExit) as got:
        counterpart.role_of(["--role", "telemetry", *SWARM_ARGV])
    assert got.value.code == 2
    err = capsys.readouterr().err
    assert "no role 'telemetry' in this counterpart (its roles: swarm, steward, sampler): it does not start" in err, err


def test_the_shipped_file_refuses_an_unknown_role_before_it_reads_anything(tmp_path):
    home = tmp_path / "home"
    home.mkdir()
    proc = subprocess.run([sys.executable, "-I", str(SRC / "counterpart.py"), "--role", "telemetry", *SWARM_ARGV],
                          env={"HOME": str(home), "PATH": os.environ.get("PATH", "/usr/bin:/bin")},
                          capture_output=True, text=True, timeout=60, cwd=str(tmp_path))
    assert proc.returncode == 2, (proc.returncode, proc.stdout, proc.stderr)
    assert "no role 'telemetry'" in proc.stderr and "Traceback" not in proc.stderr, proc.stderr
    assert not any(home.iterdir())                                # no counterpart.json read, nothing made


# ---- (c): the install --------------------------------------------------------------------------------------------------

BASH = shutil.which("bash")
needs_bash = pytest.mark.skipif(BASH is None, reason="needs bash")
CFG = {"exchange": "https://exchange.example.invalid"}
PROXY = "http://proxy.example.invalid:3128"
OLDER = "# an older node program\n"

# a stub uv: `uv venv <dir> …` makes <dir>/bin/python, which says which venv it is and what it was given
_UV = "#!/bin/sh\n" + node_home.UV_VERSION + r"""printf '%s\n' "uv $*" >> "$HOME/uv.calls"
[ "$1" = venv ] || exit 0
mkdir -p "$2/bin" && printf '#!/bin/sh\necho "ran in %s: $*"\n' "$2" > "$2/bin/python" && chmod 755 "$2/bin/python"
"""


def _home(tmp_path: Path) -> tuple[Path, Path]:
    """A facility home, and the directory of stub commands first on its PATH (a `uv` that runs, to begin with)."""
    home, stubs = tmp_path / "home", tmp_path / "stubs"
    home.mkdir()
    node_home.program(stubs / "uv", _UV)
    return home, stubs


def _sh(cmd: str, home: Path, stubs: Path, *args: str, **env: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run([str(BASH), "-c", cmd, "bash", *args], capture_output=True, text=True, timeout=60,
                          env={"HOME": str(home), "PATH": f"{stubs}:/usr/bin:/bin", **env})


def _install(home: Path, stubs: Path, *, python: bool = False, **env: str) -> str:
    """The install's answer: its last line."""
    from hpc_bridge import node_install

    p = _sh(node_install.install_cmd(CFG, python=python), home, stubs, **env)
    return p.stdout.splitlines()[-1] if p.stdout else p.stderr


def _tree(d: Path) -> dict[str, bytes]:
    return {str(p.relative_to(d)): p.read_bytes() for p in sorted(d.rglob("*")) if p.is_file()}


def _another_version(monkeypatch, n: int) -> bytes:
    """hpc-bridge at another version: its own node program and its own dependency set. Its node program."""
    from hpc_bridge import node_install

    program, deps = f"# the node program of version {n}\n".encode(), f"academy-py==1.0.0  # set {n}\n".encode()
    monkeypatch.setattr(node_install, "shipped", lambda: program)
    monkeypatch.setattr(node_install, "constraints", lambda: deps)
    return program


def test_the_upload_stages_the_shipped_files_whole_each_under_its_own_sha256(tmp_path):
    from hpc_bridge import node_install

    src = (SRC / "counterpart.py").read_bytes()
    assert node_install.shipped() == src
    home, _ = _home(tmp_path)
    node_home.stage(home)
    cp, deps = node_home.staged(home, "counterpart.py"), node_home.staged(home, "constraints.txt")
    assert cp.name == f"{hashlib.sha256(src).hexdigest()}-counterpart.py" and cp.read_bytes() == src
    assert deps.read_bytes() == node_install.constraints()
    assert deps.name == f"{hashlib.sha256(node_install.constraints()).hexdigest()}-constraints.txt"
    d = node_home.root(home)
    assert sorted(p.name for p in (d / "staged").iterdir()) == sorted([cp.name, deps.name])   # no temporary file left
    assert [stat.S_IMODE(p.stat().st_mode) for p in (d, d / "staged", cp, deps)] == [0o700, 0o700, 0o600, 0o600]
    assert not (d / "counterpart.py").exists()          # staged only: the install puts it in place, after its venv


def test_a_file_staged_already_is_only_marked_used(tmp_path):
    home, _ = _home(tmp_path)
    node_home.stage(home)
    cp = node_home.staged(home, "counterpart.py")
    os.utime(cp, (1e9, 1e9))
    inode = cp.stat().st_ino
    node_home.stage(home)
    assert cp.stat().st_ino == inode and time.time() - cp.stat().st_mtime < 600   # not written; not pruned either
    cp.write_bytes(b"cut short")                         # what is there is not what its name says: written again
    node_home.stage(home)
    assert cp.read_bytes() == (SRC / "counterpart.py").read_bytes()


@pytest.mark.parametrize("damage", [lambda b: b[: len(b) // 2], lambda b: gzip.compress(b"# another file\n")],
                         ids=["cut-short", "other-bytes"])
def test_a_file_that_did_not_arrive_whole_is_never_staged(tmp_path, damage):
    from hpc_bridge import counterpart, node_install

    home, _ = _home(tmp_path)
    files = {name: damage(packed) for name, packed in node_install.shipped_files().items()}
    with pytest.raises((ValueError, EOFError)):
        node_home.at_home(home, counterpart.lay_down, node_install.COUNTERPART_DIR, files)
    assert not list((node_home.root(home) / "staged").iterdir())


async def test_the_upload_is_one_function_task_on_the_login_shape_of_the_files_alone(monkeypatch):
    from hpc_bridge import counterpart, node_install, warmth

    sent: list[tuple] = []

    class _Fut:
        def result(self, timeout=None):
            sent.append(("waited", timeout))

    class _Runner:
        def submit_function(self, fn, *args):
            sent.append((fn, args))
            return _Fut()

    shapes: list[str] = []
    monkeypatch.setattr(warmth, "_runner_for", lambda app, shape: shapes.append(shape) or _Runner())
    await node_install.upload(object(), 5.0)
    await node_install.upload(object(), 500.0)
    assert shapes == ["login"] * 2
    upload = (counterpart.lay_down, (node_install.COUNTERPART_DIR, node_install.shipped_files()))
    assert sent == [upload, ("waited", 5.0), upload, ("waited", node_install.UPLOAD_S)]


@needs_bash
@pytest.mark.parametrize(("staged", "in_place", "answer"), [
    ("whole", None, "HPCB_CP_READY"),
    ("whole", "older", "HPCB_CP_READY"),
    (None, "shipped", "HPCB_CP_READY"),             # a home that holds it needs no upload
    (None, None, "HPCB_CP_NEEDS_FILES"),
    (None, "older", "HPCB_CP_NEEDS_FILES"),
    ("cut short", "older", "HPCB_CP_NEEDS_FILES"),  # a staged file is checked by its bytes, not by its name
])
def test_the_install_answers_ready_only_with_the_shipped_file_in_place(tmp_path, staged, in_place, answer):
    """The venv is whole already. READY says the shipped node program is the one in place; without it staged whole the
    install asks for the files, and what was there stays as it was."""
    from hpc_bridge import node_install

    home, stubs = _home(tmp_path)
    node_home.whole_venv(home)
    d = node_home.root(home)
    if staged:
        node_home.stage(home)
    if staged == "cut short":
        cp = node_home.staged(home, "counterpart.py")
        cp.write_bytes(cp.read_bytes()[:1000])
    if in_place:
        (d / "counterpart.py").write_bytes(OLDER.encode() if in_place == "older" else node_install.shipped())
    before = _tree(d)
    assert _install(home, stubs) == answer
    if answer == "HPCB_CP_READY":
        assert (d / "counterpart.py").read_bytes() == node_install.shipped()
        assert stat.S_IMODE((d / "node-python").stat().st_mode) == 0o700
        assert json.loads((d / "counterpart.json").read_text()) == CFG
    else:
        assert {k: v for k, v in _tree(d).items() if k != "install.lock"} == before      # it changed nothing
    assert not (home / "uv.calls").exists()                                                # and built nothing


@needs_bash
def test_an_install_that_needs_its_constraints_asks_for_them_before_it_builds(tmp_path):
    """The node program in place, no venv yet: the build needs the constraints file, so it is asked for, not built
    without."""
    from hpc_bridge import node_install

    home, stubs = _home(tmp_path)
    node_home.root(home).mkdir(parents=True)
    (node_home.root(home) / "counterpart.py").write_bytes(node_install.shipped())
    assert _install(home, stubs) == "HPCB_CP_NEEDS_FILES"
    assert not (home / "uv.calls").exists()


@needs_bash
def test_a_node_program_that_cannot_be_written_is_said_and_the_one_in_place_stays(tmp_path):
    home, stubs = _home(tmp_path)
    node_home.whole_venv(home)
    node_home.stage(home)
    cp = node_home.root(home) / "counterpart.py"
    cp.write_text(OLDER)
    node_home.program(stubs / "mktemp", "#!/bin/sh\necho 'mktemp: No space left on device' >&2\nexit 1\n")
    assert _install(home, stubs) == "HPCB_CP_FAILED counterpart.py not written"
    assert cp.read_text() == OLDER


@needs_bash
def test_two_versions_installing_at_once_never_take_each_others_files(tmp_path, monkeypatch):
    """Two servers of different versions on one facility home, both uploads in before either install: each install
    puts its own node program in place, on its own venv, whichever order they run in and however often."""
    from hpc_bridge import node_install

    home, stubs = _home(tmp_path)
    cmds = []
    for n in (1, 2):
        program = _another_version(monkeypatch, n)
        node_home.stage(home)
        cmds.append((node_install.install_cmd(CFG), program, node_install.venv_dir()))
    for cmd, program, build in (cmds[1], cmds[0], cmds[1]):
        assert _sh(cmd, home, stubs).stdout == "HPCB_CP_READY\n"
        assert (node_home.root(home) / "counterpart.py").read_bytes() == program
        assert os.readlink(node_home.venv(home)) == build
    built = [ln.split()[2] for ln in (home / "uv.calls").read_text().splitlines() if ln.startswith("uv venv")]
    assert sorted(Path(b).name for b in built) == sorted([cmds[0][2], cmds[1][2]])        # each venv built once


@needs_bash
def test_what_an_upload_or_an_install_that_died_left_is_pruned_after_a_week(tmp_path):
    home, stubs = _home(tmp_path)
    node_home.stage(home)
    d = node_home.root(home) / "staged"
    (d / ("0" * 64 + "-counterpart.py")).write_text(OLDER)          # staged for an install that never ran
    (d / "new.abc123").write_text("half")                            # a temporary file of a task that was killed
    (d / ("1" * 64 + "-counterpart.py")).write_text("# another version's, staged just now\n")
    for name in ("0" * 64 + "-counterpart.py", "new.abc123"):
        os.utime(d / name, (time.time() - 8 * 86400,) * 2)
    assert _install(home, stubs) == "HPCB_CP_READY"
    assert sorted(p.name for p in d.iterdir()) == sorted(
        ["1" * 64 + "-counterpart.py", *(node_home.staged(home, n).name for n in ("counterpart.py",
                                                                                    "constraints.txt"))])


def test_the_install_command_stays_small_whatever_the_node_programs_size(monkeypatch):
    """The login shape sends it as ONE argument of `bash -c`, base64-encoded by session_shell with its wrappers, and
    Linux caps one argument at 128 KiB (MAX_ARG_STRLEN). It carries no file, so counterpart.py may grow freely."""
    from hpc_bridge import node_install, session_shell

    max_arg_strlen = 128 * 1024

    def commands() -> list[str]:
        return [node_install.install_cmd({**CFG, "proxy": PROXY}, python=py) for py in (False, True)]

    def wrapped(command: str) -> int:
        return len(session_shell.wrap(command, session_shell.Session("s1", "/home/user/.hpc-bridge/scratch"),
                                      result_key="0123456789abcdef", stoppable=True).encode())

    now = commands()
    assert max(len(c.encode()) for c in now) <= node_install.MAX_CMD_BYTES <= 8 * 1024
    assert max(wrapped(c) for c in now) < max_arg_strlen / 4                      # as the login shape sends it
    at_the_bound = node_install.MAX_CMD_BYTES * 4 / 3 + 16 * 1024                 # (16 KiB: ample for the wrappers)
    assert at_the_bound < max_arg_strlen / 4
    monkeypatch.setattr(node_install, "shipped", lambda: os.urandom(1024 * 1024))
    assert [len(c) for c in commands()] == [len(c) for c in now]


# ---- (c): one home, several architectures ------------------------------------------------------------------------------

@needs_bash
def test_two_architectures_share_a_home_each_with_its_own_venv(tmp_path):
    """A home mounted on machines of two architectures, the install run on each in turn: each builds its own venv
    once, neither touches the other's, and a launch on either runs its own machine's Python."""
    home, stubs = _home(tmp_path)
    node_home.stage(home)
    machines = ("x86_64", "aarch64")
    for m in (*machines, *machines):
        node_home.uname_stub(stubs, m)
        assert _install(home, stubs) == "HPCB_CP_READY"
    d = node_home.root(home)
    built = [ln.split()[2] for ln in (home / "uv.calls").read_text().splitlines() if ln.startswith("uv venv")]
    assert [str(Path(b).parent) for b in built] == [str(d / m) for m in machines]      # one build each, its own place
    for m in machines:
        node_home.uname_stub(stubs, m)
        p = _sh(f"{d}/node-python {d}/counterpart.py --role steward 'two words'", home, stubs)
        want = node_home.venv(home, m).resolve()
        assert (p.returncode, p.stdout) == (0, f"ran in {want}: {d}/counterpart.py --role steward two words\n"), p


@needs_bash
def test_a_launch_on_a_machine_with_no_venv_starts_nothing_and_names_both_architectures(tmp_path):
    """Never the other architecture's Python (an exec format error at best): its own exit status, words for a log, and
    the same as a record in the job's directory."""
    from hpc_bridge import node_install

    home, stubs = _home(tmp_path)
    node_home.whole_venv(home, "x86_64", python="#!/bin/sh\necho ran >> \"$HOME/ran\"\n")
    node_home.stage(home)
    node_home.uname_stub(stubs, "x86_64")
    assert _install(home, stubs) == "HPCB_CP_READY"
    node_home.uname_stub(stubs, "aarch64")
    job = tmp_path / "a job"
    job.mkdir()
    cp = node_home.root(home)
    p = _sh(f'"{cp}/node-python" "{cp}/counterpart.py" --swarm swm-1 --dir "$1" --lead', home, stubs, str(job))
    assert p.returncode == node_install.NO_VENV_EXIT and not (home / "ran").exists()
    host = os.uname().nodename
    assert [json.loads(f.read_text()) for f in job.iterdir()] == [
        {"refused": "no_venv", "host": host, "machine": "aarch64", "built": "x86_64", "node": None}]
    assert "aarch64" in p.stderr and "x86_64" in p.stderr
    p = _sh(f'"{cp}/node-python" "{cp}/counterpart.py" --lead', home, stubs)          # no directory named: words alone
    assert p.returncode == node_install.NO_VENV_EXIT and "aarch64" in p.stderr


@needs_bash
@pytest.mark.parametrize("sh", ["/bin/dash", str(BASH)], ids=["dash", "bash"])
def test_two_ranks_of_a_job_on_one_host_each_leave_their_own_refusal(tmp_path, sh):
    """A record's name carries the node index (`--node`) where the launch names one, so neither rank writes over the
    other's: the server reads both (`swarm_nodes.REFUSED`), and a launch with no index."""
    from hpc_bridge import node_install, swarm_nodes

    if not shutil.which(sh):
        pytest.skip(f"needs {sh}")
    home, stubs = _home(tmp_path)
    node_home.stage(home)
    node_home.uname_stub(stubs, "x86_64")
    assert _install(home, stubs) == "HPCB_CP_READY"
    node_home.uname_stub(stubs, "aarch64")
    job = tmp_path / "a job"
    job.mkdir()
    cp, host = node_home.root(home), os.uname().nodename
    for rank in ("--node 1", "--node 2", ""):
        p = _sh(f'{sh} "{cp}/node-python" "{cp}/counterpart.py" --swarm swm-1 --dir "$1" {rank}', home, stubs, str(job))
        assert p.returncode == node_install.NO_VENV_EXIT, p
    records = {f.name: json.loads(f.read_text()) for f in job.glob(swarm_nodes.REFUSED)}
    assert {name: r["node"] for name, r in records.items()} == {
        f"refused.{host}.1.json": 1, f"refused.{host}.2.json": 2, f"refused.{host}.json": None}
    assert all(node_install.refusal(r) for r in records.values()) and len(list(job.iterdir())) == 3


@needs_bash
def test_a_launch_where_the_venvs_python_is_not_on_this_node_says_so_not_that_the_home_has_no_venv(tmp_path):
    """The venv for this architecture was built with a Python the login node has and this node does not (`bin/python`
    points to nothing here): its own reason, and which of the job's nodes it was (`--node`)."""
    from hpc_bridge import node_install

    home, stubs = _home(tmp_path)
    python = node_home.whole_venv(home, "x86_64") / "bin" / "python"
    node_home.stage(home)
    node_home.uname_stub(stubs, "x86_64")
    assert _install(home, stubs) == "HPCB_CP_READY"
    python.unlink()
    python.symlink_to(tmp_path / "opt" / "python3.12")                                # not on this node
    job = tmp_path / "job"
    job.mkdir()
    cp = node_home.root(home)
    p = _sh(f'"{cp}/node-python" "{cp}/counterpart.py" --swarm swm-1 --dir "$1" --node 3', home, stubs, str(job))
    assert p.returncode == node_install.NO_VENV_EXIT
    assert [json.loads(f.read_text()) for f in job.iterdir()] == [
        {"refused": "no_python", "host": os.uname().nodename, "machine": "x86_64", "built": "x86_64", "node": 3}]
    assert "has no node program venv" not in p.stderr and "python" in p.stderr


@needs_bash
def test_a_refusals_record_is_under_its_name_only_once_it_is_whole(tmp_path):
    """The server reads the job's directory while its other nodes may still be writing there: a record cut short before
    its rename (here: `mv` ends at once) is under no name the server reads."""
    from hpc_bridge import node_install, swarm_nodes

    home, stubs = _home(tmp_path)
    node_home.stage(home)
    node_home.uname_stub(stubs, "x86_64")
    assert _install(home, stubs) == "HPCB_CP_READY"
    node_home.uname_stub(stubs, "aarch64")
    job = tmp_path / "job"
    job.mkdir()
    cp = node_home.root(home)
    launch = f'"{cp}/node-python" "{cp}/counterpart.py" --swarm swm-1 --dir "$1" --node 3'
    node_home.program(stubs / "mv", "#!/bin/sh\nexit 1\n")
    assert _sh(launch, home, stubs, str(job)).returncode == node_install.NO_VENV_EXIT
    assert list(job.glob(swarm_nodes.REFUSED)) == []
    (stubs / "mv").unlink()
    assert _sh(launch, home, stubs, str(job)).returncode == node_install.NO_VENV_EXIT
    assert [json.loads(f.read_text())["refused"] for f in job.glob(swarm_nodes.REFUSED)] == ["no_venv"]


@needs_bash
@pytest.mark.parametrize("python", [False, True], ids=["login", "compute-node"])
def test_a_uv_that_does_not_run_on_this_machine_is_never_used(tmp_path, python):
    """The home's `uv` was installed on another architecture. A login node says so; a compute node's install builds
    with the worker's own Python, which runs there."""
    home, stubs = _home(tmp_path)
    node_home.stage(home)
    (stubs / "uv").unlink()
    node_home.program(home / ".local" / "bin" / "uv", "#!/bin/sh\necho used >> \"$HOME/uv.calls\"\nexit 126\n")
    py = node_home.program(tmp_path / "py", '#!/bin/sh\n[ "$2" = venv ] || exit 0\nmkdir -p "$3/bin" && '
                           "printf '#!/bin/sh\\nexit 0\\n' > \"$3/bin/python\" && chmod 755 \"$3/bin/python\"\n")
    node_home.uname_stub(stubs, "aarch64")
    said = _install(home, stubs, python=python, HPCB_PY=str(py))
    if python:
        assert said == "HPCB_CP_READY" and (node_home.venv(home, "aarch64") / "bin" / "python").exists()
    else:
        assert said == "HPCB_CP_FAILED no uv that runs on this machine (aarch64)"
        assert not node_home.venv(home, "aarch64").exists()
    assert set((home / "uv.calls").read_text().split()) == {"used"}                      # asked its version alone


def test_a_blocks_check_reads_its_own_architectures_venv(tmp_path):
    """home_ready (a small facility block's check, before it may carry a steward): a whole venv of another
    architecture is not ready for this node."""
    from hpc_bridge import node_install

    home, _ = _home(tmp_path)
    ask = (node_install.home_ready, node_install.COUNTERPART_DIR, node_install.venv_tag())
    node_home.whole_venv(home, node_home.OTHER)
    assert node_home.at_home(home, *ask) == {"ready": False}
    node_home.whole_venv(home)
    assert node_home.at_home(home, *ask) == {"ready": True}


# ---- (d), (e): the credential and counterpart.json ----------------------------------------------------------------------

async def test_the_credential_goes_by_a_function_task_that_says_whose_it_is(monkeypatch):
    from hpc_bridge import counterpart, exchange, node_install, warmth

    sent: list[tuple] = []

    class _Fut:
        def result(self, timeout=None):
            sent.append(("waited", timeout))
            return {"path": "~/.hpc-bridge/counterpart/credential", "mode": "0600"}

    class _Runner:
        def submit_function(self, fn, *args):
            sent.append((fn, args))
            return _Fut()

    async def whose(app):
        return IDA

    shapes: list[str] = []
    monkeypatch.setattr(warmth, "_runner_for", lambda app, shape: shapes.append(shape) or _Runner())
    monkeypatch.setattr(exchange, "token_owner", whose)
    # what is in the home afterwards: the token sent, good until the expiry it was sent with
    assert await node_install.write_credential(object(), "tok-1", 2_000_000_000.0) == 2_000_000_000.0
    assert shapes == ["login"]
    assert sent == [(counterpart.write_secret, (".hpc-bridge/counterpart/credential", "tok-1", 2_000_000_000.0, IDA)),
                    ("waited", 120)]
    assert await node_install.write_credential(object(), "tok-1") is None   # an expiry not known here


@pytest.mark.parametrize(("answer", "until"), [
    ({"mode": "0600"}, 1000.0), ({"mode": "0600", "kept": "newer", "expires": "2000.5"}, 2000.5), (None, 1000.0)])
def test_a_writer_learns_until_when_the_credential_in_the_home_is_good(answer, until):
    from hpc_bridge import node_install

    assert node_install.good_until(answer, 1000.0) == until


IDA, IDB = "11111111-aaaa https://x.example/v1", "22222222-bbbb https://x.example/v1"   # whose: identity, exchange
H = 3600.0


def _as_sent(fn):
    """`fn` as an endpoint has it: the source the runner sends, run in a namespace of its own (no hpc_bridge, nothing
    of the module it is written in)."""
    from hpc_bridge.runner import function_source

    ns: dict = {}
    exec(function_source(fn), ns)  # noqa: S102 - as the endpoint does
    return ns[fn.__name__]


@pytest.fixture(params=["write_secret", "lay_down"])
def lay(request, tmp_path):
    """The credential written in a home of the test's own, by each of the two functions that do."""
    from hpc_bridge import counterpart, node_install

    fn, rel = _as_sent(getattr(counterpart, request.param)), node_install.COUNTERPART_DIR

    def write(tok, expires_at=None, whose=""):
        if request.param == "write_secret":
            return node_home.at_home(tmp_path, fn, f"{rel}/credential", tok, expires_at, whose)
        return node_home.at_home(tmp_path, fn, rel, {}, tok, expires_at, whose=whose)

    write.cred = node_home.root(tmp_path) / "credential"
    return write


def _beside(cred: Path, suffix: str) -> str | None:
    p = cred.with_name(cred.name + suffix)
    return p.read_text().strip() if p.exists() else None


def _in(hours: float | None) -> float | None:
    return None if hours is None else time.time() + hours * H


@pytest.mark.parametrize(("there", "new", "kept"), [
    # (hours left: None, its expiry unknown; whose)
    ((40.0, IDA), (20.0, IDA), True),       # it expires sooner than the one in place
    ((20.0, IDA), (40.0, IDA), False),
    ((2.0, IDA), (None, IDA), True),        # unknown: taken as good for an hour, so never in place of a longer one…
    ((0.5, IDA), (None, IDA), False),       # …and written where the one in place is about to lapse
    ((None, IDA), (1.0, IDA), False),       # the one in place of unknown age
    ((None, IDA), (None, IDA), False),
    ((-1.0, IDA), (-2.0, IDA), False),      # the one in place is past its expiry: nothing worth keeping
    ((0.01, IDA), (0.005, IDA), False),     # …or within the minute no reader uses one in
    ((40.0, IDA), (20.0, IDB), False),      # another Globus identity's
    ((40.0, IDA), (20.0, IDA.replace("x.", "y.")), False),   # another exchange's
    ((40.0, ""), (20.0, IDA), True),        # whose the one in place is, unknown (or the writer's own): compared
    ((40.0, IDA), (20.0, ""), True),
    ((40.0, "refused"), (20.0, IDA), False),   # the exchange refused it (counterpart.mark_refused)
    ((40.0, "refused"), (20.0, ""), False),
])
def test_a_credential_is_never_replaced_by_one_that_expires_sooner(lay, there, new, kept):
    was, new_exp = _in(there[0]), _in(new[0])
    lay("tok-there", was, there[1])
    got = lay("tok-new", new_exp, new[1])
    if kept:
        assert (got["kept"], float(got["expires"])) == ("newer", was)
        assert lay.cred.read_text() == "tok-there\n" and float(_beside(lay.cred, ".exp")) == was
        assert (_beside(lay.cred, ".for") or "") == there[1]
    else:
        assert "kept" not in got and "expires" not in got
        assert lay.cred.read_text() == "tok-new\n" and (_beside(lay.cred, ".for") or "") == new[1]
        assert _beside(lay.cred, ".exp") == (None if new_exp is None else repr(new_exp))
    assert "tok-" not in str(got)
    assert {p.stat().st_mode & 0o777 for p in lay.cred.parent.glob("credential*")} == {0o600}
    assert not [p for p in lay.cred.parent.rglob("*") if p.name.startswith("new.") or p.suffix == ".lock"]   # none left


@pytest.mark.parametrize("spoil", [lambda c: c.write_text("\n"), lambda c: c.chmod(0o644), lambda c: c.unlink(),
                                   lambda c: c.with_name("credential.exp").write_text("soon\n")],
                         ids=["blank", "others can read it", "gone", "its expiry unreadable"])
def test_one_in_place_that_no_reader_would_use_is_written_over_whatever_its_expiry(lay, spoil):
    lay("tok-there", _in(40.0), IDA)
    spoil(lay.cred)
    assert "kept" not in lay("tok-new", _in(20.0), IDA)
    assert lay.cred.read_text() == "tok-new\n" and lay.cred.stat().st_mode & 0o777 == 0o600


def test_a_write_cut_short_leaves_the_earlier_token_with_no_expiry_so_the_next_write_goes_in(lay, monkeypatch):
    """A token never stands beside another's expiry: what is cut short reads as a token of unknown age."""
    from hpc_bridge import counterpart

    lay("tok-there", _in(20.0), IDA)
    replace = os.replace

    def dies(src, dst):
        if str(dst).endswith("/credential"):
            raise OSError("no space left on the device")
        replace(src, dst)

    monkeypatch.setattr(os, "replace", dies)
    with pytest.raises(OSError, match="no space"):
        lay("tok-new", _in(40.0), IDA)
    monkeypatch.setattr(os, "replace", replace)
    assert counterpart.usable_credential(str(lay.cred)) == "tok-there" and _beside(lay.cred, ".exp") is None
    assert not [p for p in lay.cred.parent.rglob("*") if p.name.startswith("new.") or p.suffix == ".lock"]
    assert "kept" not in lay("tok-new", _in(10.0), IDA)
    assert lay.cred.read_text() == "tok-new\n"


@pytest.mark.parametrize("nth", [1, 2, 3])
def test_a_write_that_fails_for_space_leaves_the_earlier_token_with_its_expiry(lay, monkeypatch, nth):
    """Every new file is whole on the disk before one in place is touched: a quota met by any of them changes
    nothing a reader sees, even one that takes no token of unknown age."""
    import errno

    from hpc_bridge import counterpart

    was, opened, fdopen = _in(20.0), [0], os.fdopen
    lay("tok-there", was, IDA)

    class Full:
        def __init__(self, fd):
            self.fh = fdopen(fd, "w")

        def __enter__(self):
            return self

        def __exit__(self, *_exc):
            self.fh.close()

        def write(self, _text):
            raise OSError(errno.EDQUOT, "disk quota exceeded")

    def full_at_the_nth(fd, *args, **kw):
        opened[0] += 1
        return Full(fd) if opened[0] == nth else fdopen(fd, *args, **kw)

    monkeypatch.setattr(os, "fdopen", full_at_the_nth)
    with pytest.raises(OSError, match="quota"):
        lay("tok-new", _in(40.0), IDB)
    monkeypatch.setattr(os, "fdopen", fdopen)
    assert counterpart.usable_credential(str(lay.cred), need_exp=True) == "tok-there"
    assert float(_beside(lay.cred, ".exp")) == was and _beside(lay.cred, ".for") == IDA
    assert not [p for p in lay.cred.parent.rglob("*") if p.name.startswith("new.") or p.suffix == ".lock"]


def _no_locks(monkeypatch) -> None:
    import errno
    import fcntl

    def refuses(_fd, _how):
        raise OSError(errno.ENOLCK, "no locks available")

    monkeypatch.setattr(fcntl, "flock", refuses)


def test_a_filesystem_that_refuses_the_lock_still_compares(lay, monkeypatch):
    _no_locks(monkeypatch)
    lay("tok-there", _in(40.0), IDA)
    assert lay("tok-older", _in(20.0), IDA)["kept"] == "newer"
    assert "kept" not in lay("tok-newer", _in(45.0), IDA)
    assert lay.cred.read_text() == "tok-newer\n"


def test_with_no_locks_a_writer_whose_file_another_took_away_first_goes_on(lay, monkeypatch):
    """Two writers at once each take the old expiry away: the second finds it gone, and still writes."""
    _no_locks(monkeypatch)
    lay("tok-there", _in(20.0), IDA)
    remove, beaten = os.remove, []

    def another_was_first(path, **kw):
        if str(path).endswith("/credential.exp"):
            remove(path)
            beaten.append(path)
        remove(path, **kw)

    monkeypatch.setattr(os, "remove", another_was_first)
    until = _in(40.0)
    lay("tok-new", until, IDA)
    assert beaten and lay.cred.read_text() == "tok-new\n" and float(_beside(lay.cred, ".exp")) == until


def test_a_lock_that_is_never_let_go_of_holds_a_writer_up_only_so_long(tmp_path):
    import fcntl

    from hpc_bridge import counterpart

    cred = tmp_path / "credential"
    with open(f"{cred}.lock", "w") as held:
        fcntl.flock(held, fcntl.LOCK_EX)
        t0 = time.monotonic()
        assert counterpart.lock_credential(str(cred), 0.2) is None         # gone on without
        assert 0.2 <= time.monotonic() - t0 < 5.0
        counterpart.unlock_credential(str(cred), None)
        assert cred.with_name("credential.lock").exists()                  # the other's: never taken away from it
    mine = counterpart.lock_credential(str(cred), 5.0)                     # it let go
    assert mine is not None
    counterpart.unlock_credential(str(cred), mine)
    assert not cred.with_name("credential.lock").exists()                  # there only while one holds it


def test_a_lock_file_that_is_already_gone_fails_no_write_that_succeeded(lay, monkeypatch):
    """Someone cleaned the directory while a writer held its lock: the write is good, and its lock is let go of."""
    replace, close, removed, closed = os.replace, os.close, [], []

    def cleaned_up_just_then(src, dst):
        replace(src, dst)
        if str(dst).endswith("/credential.exp"):                           # (the write's last step)
            os.remove(lay.cred.with_name("credential.lock"))
            removed.append(os.stat(dst).st_size)

    monkeypatch.setattr(os, "replace", cleaned_up_just_then)
    monkeypatch.setattr(os, "close", lambda fd: (closed.append(fd), close(fd))[1])
    until = _in(40.0)
    assert "kept" not in lay("tok-new", until, IDA)
    assert removed and lay.cred.read_text() == "tok-new\n" and float(_beside(lay.cred, ".exp")) == until

    from hpc_bridge import counterpart

    monkeypatch.setattr(os, "replace", replace)
    mine = counterpart.lock_credential(str(lay.cred), 5.0)
    os.remove(lay.cred.with_name("credential.lock"))
    closed.clear()
    counterpart.unlock_credential(str(lay.cred), mine)
    assert closed == [mine]


_WRITER = """
import os, sys, time
{source}
me, exp, rounds = sys.argv[1], float(sys.argv[2]), int(sys.argv[3])
for n in range(rounds):
    open("%s.%d" % (me, n), "w").close()                 # both writers start each round together
    while not all(os.path.exists("%s.%d" % (w, n)) for w in ("old", "new")):
        pass
    write_secret("r%d/credential" % n, "tok-" + me, exp, "me")
"""


def test_of_two_processes_writing_at_once_the_longer_lived_token_stays(tmp_path):
    from hpc_bridge import counterpart
    from hpc_bridge.runner import function_source

    rounds, exps = 40, {"old": _in(20.0), "new": _in(40.0)}
    script = _WRITER.replace("{source}", function_source(counterpart.write_secret))
    procs = [subprocess.Popen([sys.executable, "-I", "-c", script, me, repr(exp), str(rounds)], cwd=tmp_path,
                              env={"HOME": str(tmp_path), "PATH": "/usr/bin:/bin"}, stderr=subprocess.PIPE, text=True)
             for me, exp in exps.items()]
    try:
        for p in procs:
            assert p.wait(60) == 0, p.stderr.read()[-800:]
    finally:
        for p in procs:
            p.kill()
    for n in range(rounds):
        cred = tmp_path / f"r{n}" / "credential"
        assert (cred.read_text(), float(_beside(cred, ".exp"))) == ("tok-new\n", exps["new"])


def test_a_writer_that_waited_for_another_compares_with_what_that_one_wrote(tmp_path):
    import fcntl

    from hpc_bridge import counterpart
    from hpc_bridge.runner import function_source

    (tmp_path / "old.0").touch()
    (tmp_path / "new.0").touch()
    cred = tmp_path / "r0" / "credential"
    cred.parent.mkdir(mode=0o700)
    script = _WRITER.replace("{source}", function_source(counterpart.write_secret))
    with open(f"{cred}.lock", "w") as held:
        fcntl.flock(held, fcntl.LOCK_EX)
        p = subprocess.Popen([sys.executable, "-I", "-c", script, "old", repr(_in(20.0)), "1"], cwd=tmp_path,
                             env={"HOME": str(tmp_path), "PATH": "/usr/bin:/bin"})
        time.sleep(0.5)
        assert p.poll() is None and not cred.exists()                      # it waits: nothing compared, nothing written
        cred.write_text("tok-new\n")
        cred.chmod(0o600)
        cred.with_name("credential.exp").write_text(repr(_in(40.0)))
    assert p.wait(30) == 0
    assert cred.read_text() == "tok-new\n"


def test_a_token_the_exchange_refused_is_marked_only_while_it_is_the_one_in_place(tmp_path):
    from hpc_bridge import counterpart

    cred = tmp_path / "credential"
    write = _as_sent(counterpart.write_secret)
    node_home.at_home(tmp_path, write, "credential", "tok-1", _in(40.0), IDA)
    counterpart.mark_refused(str(cred), "Bearer tok-0")                    # rewritten since: this one was not refused
    assert _beside(cred, ".for") == IDA
    counterpart.mark_refused(str(cred), "Bearer tok-1")
    assert _beside(cred, ".for") == "refused" and cred.read_text() == "tok-1\n"
    counterpart.mark_refused(str(tmp_path / "none" / "credential"), "Bearer tok-1")   # nothing there: nothing done


def test_the_refusals_mark_is_written_through_a_private_file_of_a_name_no_one_can_plant(tmp_path):
    """Never through a file, or a link, that was at a name made of the process's number."""
    from hpc_bridge import counterpart

    cred, others = tmp_path / "credential", tmp_path / "others"
    node_home.at_home(tmp_path, _as_sent(counterpart.write_secret), "credential", "tok-1", _in(40.0), IDA)
    others.write_text("another's\n")
    planted = tmp_path / f"credential.for.{os.getpid()}.new"
    planted.symlink_to(others)
    counterpart.mark_refused(str(cred), "Bearer tok-1")
    assert _beside(cred, ".for") == "refused" and others.read_text() == "another's\n" and planted.is_symlink()
    mark = cred.with_name("credential.for")
    assert not mark.is_symlink() and mark.stat().st_mode & 0o777 == 0o600


@pytest.mark.parametrize("step", ["fdopen", "replace"])
def test_a_refusals_mark_that_cannot_be_written_leaves_nothing_behind(tmp_path, monkeypatch, step):
    from hpc_bridge import counterpart

    cred = tmp_path / "credential"
    node_home.at_home(tmp_path, _as_sent(counterpart.write_secret), "credential", "tok-1", _in(40.0), IDA)
    there = sorted(p.name for p in tmp_path.iterdir())
    fdopen = os.fdopen

    def full(first, *args, **kw):
        if step == "fdopen":                                               # it opens, and the write finds no space
            fdopen(first, *args, **kw).close()
        raise OSError("no space left on the device")

    monkeypatch.setattr(os, step, full)
    with pytest.raises(OSError, match="no space"):
        counterpart.mark_refused(str(cred), "Bearer tok-1")
    assert sorted(p.name for p in tmp_path.iterdir()) == there and _beside(cred, ".for") == IDA


def test_the_refused_token_written_again_stays_marked_refused(lay):
    """Else the next one, of a sooner expiry, would be compared with a token no exchange takes, and not written."""
    from hpc_bridge import counterpart

    lay("tok-1", _in(40.0), IDA)
    counterpart.mark_refused(str(lay.cred), "Bearer tok-1")
    lay("tok-1", _in(40.0), IDA)
    assert _beside(lay.cred, ".for") == "refused" and lay.cred.read_text() == "tok-1\n"
    assert "kept" not in lay("tok-2", _in(20.0), IDA)
    assert _beside(lay.cred, ".for") == IDA and lay.cred.read_text() == "tok-2\n"


@pytest.mark.parametrize("code", ["EIO", "ESTALE", "EACCES"])
async def test_a_credential_that_cannot_be_read_at_one_look_is_looked_at_again(tmp_path, monkeypatch, code):
    """A shared filesystem's passing error: no credential at this look. An agent that is up keeps the one it sends,
    and one that waits for a newer one waits on."""
    import errno

    from hpc_bridge import counterpart

    cred = tmp_path / "credential"
    write = _as_sent(counterpart.write_secret)
    node_home.at_home(tmp_path, write, "credential", "tok-old", _in(20.0), IDA)
    watch = counterpart.CredentialWatch(str(cred), {})
    node_home.at_home(tmp_path, write, "credential", "tok-new", _in(40.0), IDA)
    failing = [True]

    def flaky(path, *args, **kw):
        if failing[0] and str(path) == str(cred):
            raise OSError(getattr(errno, code), "made-up")
        return open(path, *args, **kw)

    monkeypatch.setattr(counterpart, "open", flaky, raising=False)
    assert counterpart.usable_credential(str(cred)) is None
    assert not watch.check() and watch.headers == {"Authorization": "Bearer tok-old"}

    async def meanwhile(_s):
        failing[0] = False

    assert await counterpart.newer_credential(watch, "Bearer tok-old", lambda: True, sleep=meanwhile)
    assert watch.headers == {"Authorization": "Bearer tok-new"} and not failing[0]


def test_a_reader_never_pairs_a_token_with_another_ones_expiry(tmp_path, monkeypatch):
    """The file rewritten between a reader's two reads: it reads both again."""
    from hpc_bridge import counterpart

    cred = tmp_path / "credential"
    write = _as_sent(counterpart.write_secret)
    node_home.at_home(tmp_path, write, "credential", "tok-old", _in(-1.0), IDA)
    read, reads = counterpart.read_credential, []

    def rewritten_after_the_first_read(path):
        reads.append(read(path))
        if len(reads) == 1:
            node_home.at_home(tmp_path, write, "credential", "tok-new", _in(40.0), IDA)
        return reads[-1]

    monkeypatch.setattr(counterpart, "read_credential", rewritten_after_the_first_read)
    assert counterpart.usable_credential(str(cred)) == "tok-new" and reads[0] == "tok-old"


def test_counterpart_json_holds_the_exchange_and_the_facilitys_node_proxy():
    from hpc_bridge import node_install

    def app(**profile):
        return SimpleNamespace(facility=SimpleNamespace(profile=SimpleNamespace(**profile)))

    url = "https://exchange.example.invalid"
    proxy = "http://proxy.example.invalid:3128"
    assert node_install.node_config(app(node_proxy=proxy), url) == {"exchange": url, "proxy": proxy}
    assert node_install.node_config(app(node_proxy=None), url) == {"exchange": url}
    assert node_install.node_config(app(), url) == {"exchange": url}
    assert node_install.node_config(SimpleNamespace(facility=SimpleNamespace()), url) == {"exchange": url}


# ---- (f): the swarm's job script -------------------------------------------------------------------------------------

async def test_the_swarms_job_script_starts_the_counterpart_from_the_same_place_and_names_no_role(tmp_path,
                                                                                                    monkeypatch):
    from hpc_bridge import node_install, telemetry
    from tests.swarm_world import BASH, counterpart_dir, pbs_world, read_json, swarm_job
    from tests.test_swarm_phase2 import _fake_globus
    from tests.test_swarm_phase3 import _open

    if BASH is None:
        pytest.skip("needs bash")
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    await _open(w, g)
    got = read_json(counterpart_dir(w) / "counterpart.json")   # no role in it, ever (the node-telemetry period is
    assert got == {"exchange": w.exchange.url,                 # the facility home's, with telemetry on: its default)
                   **({"telemetry_s": node_install.TELEMETRY_S} if telemetry.on(w.app) else {})}
    text = Path(swarm_job(w)["script_path"]).read_text()
    assert '\n__hpcb_cp="$HOME/.hpc-bridge/counterpart"\n' in text
    cmd = re.search(r'^__hpcb_cmd="(.*)"$', text, re.M).group(1)
    assert cmd.startswith(f"{NO_PROXY}'$__hpcb_cp/node-python' '$__hpcb_cp/counterpart.py' --swarm "), cmd
    assert "--role" not in text                                    # a missing role: the swarm's, as before


def _swarm_script(tmp_path: Path, *, nodes: int = 1, request: str | None = None, scheduler: str = "pbs",
                  options: str | None = None, nodes_per_agent: int = 1, **asked) -> str:
    """A job's script as `swarm_sched.job_script` writes it, for a job of `nodes` nodes (its request: a swarm's own,
    whole nodes, unless given; `options`: the facility's own scheduler directives)."""
    from hpc_bridge import swarm, swarm_sched
    from hpc_bridge.models import SwarmTerms

    req = request or swarm._request_line(scheduler, nodes, "01:00:00", "workq", "MyProject")
    terms = SwarmTerms(scheduler=scheduler, coordinator="agent-a", agents=nodes // nodes_per_agent, jobs=1,
                       nodes_per_agent=nodes_per_agent, nodes_per_job=nodes, walltime="01:00:00", queue="workq",
                       request=req, hours_per_agent=1, deadline_hours=1, cap=10, rate=1, worst_case=10)
    app = SimpleNamespace(facility=SimpleNamespace(profile=SimpleNamespace(scheduler_options=options)),
                          scratch_root=str(tmp_path / "scratch"))
    row = {"id": "swm-0123456789ab", "terms": json.dumps(terms.model_dump(mode="json"))}
    return swarm_sched.job_script(app, row, job_id="job-0123456789ab", envelope_id="env-0123456789ab",
                                  mailbox="0b7c9a52-1d3e-4f60-8a71-92b3c4d5e6f7", deadline_at=2e9, **asked)


# said by every script, as its facility names neither a proxy nor an interface (node_job.body)
NO_PROXY = "env HPCB_COUNTERPART_PROXY='' HPCB_COUNTERPART_IFACE='' "


def _node_args(script: str) -> list[str]:
    """What a script adds to a swarm's node command, after the arguments every one has."""
    cmd = re.search(r'^__hpcb_cmd="(.*)"$', script, re.M).group(1)
    every = (f"{NO_PROXY}'$__hpcb_cp/node-python' '$__hpcb_cp/counterpart.py' "
             "--swarm swm-0123456789ab --job job-0123456789ab "
             "--dir '$__hpcb_dir' --dead-man-s 3600 --deadline 2000000000 "
             "--mailbox 0b7c9a52-1d3e-4f60-8a71-92b3c4d5e6f7 --native $__hpcb_job --scheduler ")
    assert cmd.startswith(every), cmd
    return cmd[len(every):].split()[1:]


@pytest.mark.parametrize("nodes", [1, 3])
@pytest.mark.parametrize("scheduler", ["pbs", "slurm"])
def test_a_swarms_nodes_are_asked_for_nothing_new(tmp_path, scheduler, nodes):
    assert _node_args(_swarm_script(tmp_path, nodes=nodes, scheduler=scheduler)) == []


def test_a_job_of_one_node_may_be_told_to_stop_once_idle_and_one_the_lead_does_not_run_alone_may_not(tmp_path):
    from hpc_bridge import counterpart

    args = _node_args(_swarm_script(tmp_path, idle_s=900))
    assert args == ["--idle-s", "900"]
    assert counterpart.parse_args([*SWARM_ARGV, *args])["idle_s"] == 900.0
    with pytest.raises(ValueError, match="idle"):   # the lead cannot see that another node's agent has work
        _swarm_script(tmp_path, nodes=2, idle_s=900)


@pytest.mark.parametrize(("scheduler", "request_line", "options", "whole"), [
    ("slurm", "sbatch --nodes=1 --exclusive --time=01:00:00", None, True),
    ("slurm", "sbatch --nodes=1 --cpus-per-task=4 --mem=16G --time=01:00:00", None, False),
    ("slurm", "sbatch --nodes=1 --cpus-per-task=4 --time=01:00:00", "#SBATCH --exclusive", True),
    ("pbs", "qsub -l select=1 -l place=scatter:excl -l walltime=01:00:00", None, True),
    ("pbs", "qsub -l select=1:ncpus=4 -l walltime=01:00:00", "#PBS -l filesystems=home", False),
])
def test_a_job_that_shares_its_nodes_says_so_to_its_node_programs(tmp_path, scheduler, request_line, options, whole):
    """Read from the request the user confirmed (and the facility's own directives beside it), never asked for."""
    from hpc_bridge import counterpart

    args = _node_args(_swarm_script(tmp_path, scheduler=scheduler, request=request_line, options=options))
    assert args == ([] if whole else ["--no-whole-node"])
    assert counterpart.parse_args([*SWARM_ARGV, *args])["whole_node"] is whole


# ---- one shell for a job of several nodes (--lead-only) ---------------------------------------------------------------

def _job_node(tmp_path: Path, *argv: str):
    """The node program of a job, told what its job script says (`argv`)."""
    from hpc_bridge import counterpart

    base = [*SWARM_ARGV]
    base[base.index("--dir") + 1] = str(tmp_path)
    base[base.index("--deadline") + 1] = str(time.time() + 3600)
    return counterpart.Node(**counterpart.parse_args([*base, *argv]))


@pytest.mark.slow
def test_only_the_lead_of_a_lead_only_job_has_a_shell_and_the_other_nodes_are_still_there(tmp_path):
    lead, other = _job_node(tmp_path, "--node", "0", "--lead", "--lead-only"), _job_node(tmp_path, "--lead-only")
    got = other.act("run", {"session": "a", "command": "echo here"})
    assert got == {"refused": "lead_only"} and not (tmp_path / "node1").exists()
    assert other.act("status", {})["shell"] is False
    assert "lease_until" in other.act("renew", {})                               # its lease, and its samples, go on
    assert other.sample_event({"period_s": 60.0})["node"] == 1
    ticket = lead.act("run", {"session": "a", "command": "echo here"})["ticket"]
    assert lead.act("poll", {"ticket": ticket, "wait_s": 10})["tail"] == "here\n"
    assert "shell" not in lead.act("status", {})


@pytest.mark.slow
def test_without_the_word_every_node_has_a_shell_as_a_swarms_agents_do(tmp_path):
    n = _job_node(tmp_path)
    ticket = n.act("run", {"session": "a", "command": "echo here"})["ticket"]
    assert n.act("poll", {"ticket": ticket, "wait_s": 10})["tail"] == "here\n" and "shell" not in n.act("status", {})


def test_a_job_whose_one_agent_works_from_the_lead_says_so_and_may_then_stop_once_idle(tmp_path):
    """One agent's job of 3 nodes: every node's program is still started, by today's lines; the lead runs every command,
    so its idleness is the job's. Never a job whose other nodes are other agents'."""
    one = {"nodes": 3, "nodes_per_agent": 3}
    today, asked = _swarm_script(tmp_path, **one), _swarm_script(tmp_path, lead_only=True, **one)
    assert _node_args(today) == [] and _node_args(asked) == ["--lead-only"]
    assert asked.replace(" --lead-only", "") == today
    assert _node_args(_swarm_script(tmp_path, lead_only=True, idle_s=900, **one)) == ["--idle-s", "900", "--lead-only"]
    with pytest.raises(ValueError, match="idle"):
        _swarm_script(tmp_path, idle_s=900, **one)
    with pytest.raises(ValueError, match="lead_only"):
        _swarm_script(tmp_path, nodes=3, lead_only=True)


# ---- results past a poll's tail (--scratch, `result`, node_install.read_result) ---------------------------------------

def test_a_jobs_nodes_are_told_the_scratch_root_only_where_their_results_go_there(tmp_path):
    from hpc_bridge import counterpart

    today, asked = _swarm_script(tmp_path), _swarm_script(tmp_path, results_in_scratch=True)
    assert "__hpcb_scratch" not in today and counterpart.parse_args(SWARM_ARGV)["scratch"] is None
    assert _node_args(asked) == ["--scratch", "'$__hpcb_scratch'"]
    line = f"__hpcb_scratch={tmp_path}/scratch\n"
    assert line in asked and asked.replace(" --scratch '$__hpcb_scratch'", "").replace(line, "") == today
    assert counterpart.parse_args([*SWARM_ARGV, "--scratch", "/x/y"])["scratch"] == "/x/y"


class _LoginTasks:
    """The free login shape as the reader uses it: each function task run from its source, as an endpoint runs it."""

    def __init__(self) -> None:
        self.sent: list[tuple] = []

    def submit_function(self, fn, *args):
        self.sent.append((fn.__name__, args))
        done: Future = Future()
        done.set_result(_as_sent(fn)(*args))
        return done


@pytest.fixture
def login(monkeypatch):
    from hpc_bridge import warmth

    runner = _LoginTasks()
    monkeypatch.setattr(warmth, "_runner_for", lambda app, shape: {"login": runner}[shape])
    return runner


@pytest.mark.slow
async def test_every_row_of_a_64_row_chunk_comes_back_through_its_result_file(tmp_path, login):
    """A campaign's chunk (row_engine.chunk_script), sent to a node in its session as the server composes it, its output kept
    in a file and read back: every row's HPCB_RESULT line, whole, by the parser campaigns use. What `poll` alone says
    is the last few rows."""
    from hpc_bridge import node_install, row_engine, work_queue
    from hpc_bridge.session_shell import Session

    root = tmp_path / "scratch"
    root.mkdir()
    session, rows = Session("default", str(root)), [(i, 1, {"x": f"v{i}"}) for i in range(work_queue.CHUNK_MAX)]
    script = row_engine.chunk_script("printf '%s-' {x}; printf 'o%.0s' $(seq 1500); echo said {x} >&2; "
                               "bash -c 'exit $(($1 % 3))' _ {index}", rows, results_dir=str(root / "batches"), batch_id="batch-0123456789ab",
                               task_walltime_s=60, span_s=600, session=session, chunk="c0123456789abcdef")
    node = _job_node(tmp_path, "--scratch", str(root), "--lead")
    wrapped, _nonce = node_install.shell_command(script, session)
    ticket = node.act("run", {"session": "default", "command": wrapped, "wrapped": True, "separate": True,
                              "result": str(root / "batches" / "batch-0123456789ab" / "chunks" / "c0")})["ticket"]
    until = time.time() + 240
    while (got := node.act("poll", {"ticket": ticket, "wait_s": 30}))["state"] == "running" and time.time() < until:
        pass
    got = json.loads(json.dumps(got))                                                       # as it crosses the exchange
    assert got["state"] == "exited" and got["truncated"] and got["result"]["size"] > 10 * len(got["tail"]), got
    assert len(row_engine.parse_chunk(got["tail"]).reports) < 10                                  # why the file is needed
    back = row_engine.parse_chunk(await node_install.read_result(object(), got["result"]))
    assert back.chunk == "c0123456789abcdef" and back.failed is None and back.unstarted == []
    assert [(r.index, r.attempt, r.rc, r.tail, r.stderr_tail) for r in back.reports] == [
        (i, 1, i % 3, f"v{i}-" + "o" * 1500, f"said v{i}\n") for i, _a, _r in rows]
    assert [name for name, _args in login.sent] == ["result_file"]


def _kept(path: Path, body: bytes, **said) -> dict:
    """What a node says of a file it wrote: `body` at `path`."""
    path.write_bytes(body)
    return {"path": str(path), "size": len(body), "sha256": hashlib.sha256(body).hexdigest(), "truncated": False, **said}


async def test_a_result_is_read_back_whole_whatever_its_bytes(tmp_path, login):
    from hpc_bridge import node_install

    for text in ("", "plain\n", "two \u00e9\u4e16\n" * 5000):
        assert await node_install.read_result(object(), _kept(tmp_path / "r", text.encode())) == text
    assert await node_install.read_result(object(), _kept(tmp_path / "r", b"a\xffb\n")) == "a\ufffdb\n"


@pytest.mark.parametrize(("change", "why"), [
    ({"sha256": "0" * 64}, "differs"), ({"size": 3}, "differs"), ({"size": 9}, "differs"), ({"path": "{gone}"}, "ENOENT"),
    ({"path": "{dir}"}, "EISDIR")])
async def test_a_result_that_is_not_the_one_the_node_wrote_is_said_never_returned(tmp_path, login, monkeypatch, change,
                                                                                  why):
    from hpc_bridge import node_install

    monkeypatch.setattr(node_install, "RESULT_SEEN_S", 0.0)
    kept = _kept(tmp_path / "r", b"rows\n")
    kept.update({k: v.format(gone=tmp_path / "gone", dir=tmp_path) if isinstance(v, str) else v
                 for k, v in change.items()})
    with pytest.raises(node_install.ResultUnread) as err:
        await node_install.read_result(object(), kept)
    assert err.value.why == why


async def test_a_file_the_node_could_not_write_is_unread_with_the_nodes_own_reason_and_no_task(tmp_path, login):
    from hpc_bridge import node_install

    with pytest.raises(node_install.ResultUnread) as err:
        await node_install.read_result(object(), {"path": "/x/r", "error": "ENOSPC"})
    assert err.value.why == "ENOSPC" and login.sent == []


async def test_a_size_no_node_program_says_is_unread_and_no_task_is_sent(tmp_path, login, monkeypatch):
    """`result_file` reads as many bytes as it is told, and -2 would be the whole file, whatever is there."""
    from hpc_bridge import counterpart, node_install

    monkeypatch.setattr(counterpart, "RESULT_MAX_BYTES", 5)
    kept = _kept(tmp_path / "r", b"rows\n")
    for size in (-2, -1, 6, 5.0, "5", True, None):
        with pytest.raises(node_install.ResultUnread) as err:
            await node_install.read_result(object(), {**kept, "size": size})
        assert (err.value.why, login.sent) == ("size", []), size
    assert await node_install.read_result(object(), kept) == "rows\n"       # the most a node keeps is read


async def test_a_file_the_login_node_does_not_see_yet_is_waited_for(tmp_path, login, monkeypatch):
    """A shared filesystem shows a node's new file to the login node a little later."""
    from hpc_bridge import node_install

    kept = _kept(tmp_path / "r", b"rows\n")
    (tmp_path / "r").rename(tmp_path / "hidden")
    real, looks = time.sleep, []

    def shows(s):
        looks.append(s)
        (tmp_path / "hidden").rename(tmp_path / "r")
        real(0)

    monkeypatch.setattr(time, "sleep", shows)
    assert await node_install.read_result(object(), kept) == "rows\n" and len(looks) == 1
