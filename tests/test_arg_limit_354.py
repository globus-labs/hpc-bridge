"""Commands past Linux's 128 KiB single-argument limit (#354).

Every command hpc-bridge sends to a login or compute shape reaches the worker as a Globus Compute ShellFunction, which
hands its whole script to `/bin/bash -c` as ONE argument, and Linux takes at most 128 KiB in one (MAX_ARG_STRLEN, its
closing NUL counted). A longer script failed at exec, before any of it ran, and came back as a bare failure: a campaign
chunk of 8 rows of an 8 KB command, a submit_job command near MAX_COMMAND (its job.sh write), a run_batch row at
MAX_COMMAND with a long field, a run_shell command over ~94 KB. Now a script that long goes as a function task's
ARGUMENT, written to a file of the worker's own choosing (`runner.run_file`), and a short line sources that file in the
task's shell; the file's first command removes it. Every script under the limit goes exactly as before.

The worker here runs each task as the endpoint does — a ShellFunction called with its script; a function registered by
its source, rebuilt from that source by the SDK's own serializer and called with its arguments — with Linux's limit kept
at `subprocess.Popen` (macOS has none per argument). The last test asks a real Linux kernel (skipped elsewhere; CI's
Linux legs run it).
"""
from __future__ import annotations

import asyncio
import base64
import errno
import json
import os
import random
import re
import shlex
import shutil
import signal
import subprocess
import sys
import tempfile
import textwrap
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest

from hpc_bridge import row_engine, runner, sched_channel, sched_jobs, session_shell, work_queue
from hpc_bridge.runner import GlobusRunner
from hpc_bridge.server import _INTERNAL_SESSION

pytest.importorskip("globus_compute_sdk")
pytestmark = pytest.mark.skipif(sys.platform == "win32", reason="the worker is a POSIX shell")

LIMIT = 128 * 1024            # MAX_ARG_STRLEN: one argument of an exec, its closing NUL included
_FILE = re.compile(r"/\S*/hpcb-[a-z0-9_]+\.sh")


def _noise(n: int, seed: int = 354) -> str:
    """`n` characters that neither compress nor need quoting (base64 of random bytes): synthetic command text."""
    return base64.b64encode(random.Random(seed).randbytes(n)).decode()[:n]


def _too_long(arg: str | bytes) -> bool:
    return len(os.fsencode(arg)) + 1 > LIMIT


class _Worker:
    """The endpoint's side of the SDK Executor GlobusRunner drives: each task run as the endpoint runs it, in a thread of
    its own — a ShellFunction called with its script (`submit`); a function registered by its SOURCE rebuilt from that
    source by the SDK's serializer (PureSourceTextInspect, as the endpoint reads the payload's header) and called with
    its arguments (`register_source_code`, `submit_to_registered_function`)."""

    def __init__(self) -> None:
        self.pool = ThreadPoolExecutor(max_workers=2)
        self.sources: dict[str, tuple[str, str]] = {}
        self.shell_tasks: list[str] = []
        self.function_tasks: list[tuple] = []

    def submit(self, fn, **kw):
        self.shell_tasks.append(kw["script"])
        return self.pool.submit(fn, **kw)

    def register_source_code(self, source: str, function_name: str, **kw) -> str:
        fid = f"fn-{len(self.sources)}"
        self.sources[fid] = (source, function_name)
        return fid

    def submit_to_registered_function(self, function_id, args=None, kwargs=None):
        from globus_compute_sdk.serialize import ComputeSerializer
        from globus_compute_sdk.serialize.concretes import PureSourceTextInspect

        source, name = self.sources[function_id]
        fn = ComputeSerializer().deserialize(
            f"{PureSourceTextInspect.identifier}{name}{PureSourceTextInspect._separator}{source}")
        self.function_tasks.append(tuple(args or ()))
        return self.pool.submit(fn, *(args or ()), **(kwargs or {}))


@pytest.fixture
def worker_env(tmp_path, monkeypatch):
    """The worker's process: its own temporary directory (what `tempfile` names: $TMPDIR, read once a process — so the
    test sets both) and working directory (the SDK writes each task's output files there; monkeypatch restores the
    cwd)."""
    tmp = tmp_path / "worker-tmp"
    tmp.mkdir()
    monkeypatch.setenv("TMPDIR", str(tmp))
    monkeypatch.setattr(tempfile, "tempdir", str(tmp))
    monkeypatch.delenv("GC_TASK_SANDBOX_DIR", raising=False)
    monkeypatch.chdir(tmp_path)
    return tmp


@pytest.fixture
def linux(monkeypatch, worker_env):
    """Linux's exec at the worker: an argument of 128 KiB or more is refused (E2BIG) before anything runs."""
    real = subprocess.Popen

    class _LinuxPopen(real):  # type: ignore[misc, valid-type]
        def __init__(self, args, *a, **kw):
            argv = [kw.get("executable") or "/bin/sh", "-c", args] if kw.get("shell") else list(args)
            if any(_too_long(x) for x in argv):
                raise OSError(errno.E2BIG, os.strerror(errno.E2BIG))
            super().__init__(args, *a, **kw)

    monkeypatch.setattr(subprocess, "Popen", _LinuxPopen)
    return worker_env


@pytest.fixture
def dry_linux(monkeypatch, worker_env):
    """Linux's exec at the worker, run dry: what each exec would be handed is refused as Linux refuses it, else recorded
    and not run (rc 0) — with the file a file-route line runs, read while it is there."""
    seen: dict[str, list] = {"argv": [], "files": []}

    class _DryPopen:
        def __init__(self, args, *a, **kw):
            argv = [kw.get("executable") or "/bin/sh", "-c", args] if kw.get("shell") else list(args)
            if any(_too_long(x) for x in argv):
                raise OSError(errno.E2BIG, os.strerror(errno.E2BIG))
            seen["argv"].append(argv)
            for path in _FILE.findall(" ".join(map(str, argv))):
                seen["files"].append(Path(path).read_bytes())
            self.returncode = 0

        def wait(self, timeout=None):
            return 0

    monkeypatch.setattr(subprocess, "Popen", _DryPopen)
    return seen


def _runner(w: _Worker, *, kills: bool = False) -> GlobusRunner:
    r = GlobusRunner("eid", executor_factory=lambda: w, walltime=60.0)
    r.kills_at_ceiling = kills
    return r


# ---- a command just over the limit runs, whole ------------------------------------------------------------------------

@pytest.mark.parametrize("kills", [False, True], ids=["free-shape", "billed-shape-ceiling"])
def test_a_command_just_over_one_argument_runs_whole(linux, kills):
    """A script of 128 KiB and a little more failed at exec, before any of it ran (OSError E2BIG out of the task).
    Now it runs whole: every byte of it reached bash (the variable's length), its quotes intact, and its file is gone
    after. On a billed shape it still runs under the ceiling's `timeout`."""
    pad = _noise(LIMIT + 64)
    cmd = f"v='{pad}'; printf 'len=%s\\n' \"${{#v}}\"; echo \"it's whole\""
    w = _Worker()
    res = _runner(w, kills=kills).submit(cmd).result(timeout=60)
    assert res.returncode == 0, res.stderr[-500:]
    assert res.stdout == f"len={len(pad)}\nit's whole\n"
    assert not _too_long(res.cmd)                                   # what bash was handed: the short line
    assert list(linux.iterdir()) == []                              # the file went as the command started


@pytest.mark.parametrize("kills", [False, True], ids=["free-shape", "billed-shape-ceiling"])
def test_a_command_over_one_argument_that_replaces_its_shell_leaves_its_output(linux, tmp_path, monkeypatch, kills):
    """`exec prog` leaves no shell of its own to wait for the output (`session_shell.output_wait`): the shell that
    sources its file does. The `tee` starts late here."""
    late = tmp_path / "bin"
    late.mkdir()
    for name in ("tee", "gnutee"):
        (late / name).write_text(f'#!/bin/bash\nsleep 0.4\nexec {shutil.which("gnutee") or shutil.which("tee")} "$@"\n')
        (late / name).chmod(0o755)
    monkeypatch.setenv("PATH", f"{late}{os.pathsep}{os.environ['PATH']}")
    wrapped = session_shell.wrap(f": {_noise(LIMIT)}\nexec sh -c 'echo whole; exit 5'\n",
                                 session_shell.Session("s1", str(tmp_path / "scratch")), result_key="0123456789abcdef")
    w = _Worker()
    res = _runner(w, kills=kills).submit(wrapped).result(timeout=60)
    assert (res.returncode, res.stdout) == (5, "whole\n") and len(w.function_tasks) == 1
    assert list(linux.iterdir()) == []


def test_a_script_of_exactly_the_limit_goes_as_a_file_one_byte_less_as_before(linux):
    """The boundary, on the argument bash -c is handed: 131,071 bytes (+ its NUL = 128 KiB) still fits and goes as a
    ShellFunction script, as before; 131,072 does not, and goes as a file. The function that writes the file is
    registered once per runner, not once per command."""
    def exactly(n: int) -> str:
        head = "v='"
        tail = "'; echo ok"
        return head + "x" * (n - len(head) - len(tail)) + tail

    w = _Worker()
    r = _runner(w)
    fits = exactly(LIMIT - 1)
    assert r.submit(fits).result(timeout=60).stdout == "ok\n"
    assert w.shell_tasks == [fits] and w.function_tasks == []      # exactly as before
    for _ in range(2):
        assert r.submit(exactly(LIMIT)).result(timeout=60).stdout == "ok\n"
    assert len(w.shell_tasks) == 1 and len(w.function_tasks) == 2
    assert len(w.sources) == 1                                      # run_file registered once


# ---- every path the issue names -------------------------------------------------------------------------------------

_SESS = session_shell.Session("default", "/home/user/.hpc-bridge/scratch")


def _chunk() -> str:
    """A campaign task: 8 rows of an ~8 KB command (the issue's measure: 164 KB)."""
    cmd = f": {_noise(8000)}; echo row {{index}}"
    return row_engine.chunk_script(cmd, [(i, 1, {"x": str(i)}) for i in range(8)], results_dir="/home/user/results",
                             batch_id="b-0123456789ab", task_walltime_s=60, session=_SESS, chunk="c0123456789abcdef")


def _row() -> str:
    """A run_batch row: a command at MAX_COMMAND with a 16 KB field."""
    cmd = f": {_noise(row_engine.MAX_COMMAND - 20)}; echo {{f}}"
    row, names = {"f": _noise(16_000, seed=1)}, {"index", "f"}
    return row_engine.task_script(row_engine.substitute(cmd, row, 0, names), results_dir="/home/user/results/b",
                                  index=0, attempt=1, task_walltime_s=60, session=_SESS,
                                  guard=session_shell.Guard.new("4242"), fields=row_engine.row_values(row, 0, names))


def _run_shell() -> str:
    """An agent's run_shell command of 100 KB on the login shape (stoppable)."""
    return session_shell.wrap(f": {_noise(100_000)}", _SESS, result_key="0123456789abcdef", stoppable=True,
                              guard=session_shell.Guard.new("4242"))


def _job_sh_write(monkeypatch) -> str:
    """submit_job's job.sh write — the command the login channel sends, as it wraps it — for the job script (its
    steward's lines included) of a 52,000-character command, under MAX_COMMAND (the issue: past the limit from
    ~50.4K)."""
    from hpc_bridge.context import AppCtx
    from hpc_bridge.profile import Profile
    from tests.fakes import FakeFacility

    sent: list[str] = []

    async def login(app, cmd):
        sent.append(cmd)
        raise RuntimeError("captured, not sent")

    monkeypatch.setattr(sched_channel, "_login", login)
    app = AppCtx(facility=FakeFacility(), profile=Profile())
    app.scratch_root = "/home/user/.hpc-bridge/scratch"
    spec = sched_jobs.Spec(command=f": {_noise(52_000 - 2)}", session_id="default", account=None, partition=None, nodes=1,
                           whole_node=False, cores=2, memory_gb=None, gpus=None, walltime_s=600, tasks=1, throttle=None,
                           array=None, depends=[], rate=1.0, per_task=1.0, worst_case=1.0, basis="", min_charge_h=None,
                           shape=None)
    text = sched_jobs.job_script(app, job_id="job-0123456789ab", envelope_id="env-0123456789ab", spec=spec, deadline=0.0,
                                 steward="00000000-0000-4000-8000-000000000354")
    assert len(spec.command) < row_engine.MAX_COMMAND
    with pytest.raises(sched_channel.JobRefusal, match="captured, not sent"):
        asyncio.run(sched_jobs.write_job_script(app, "job-0123456789ab", text, session_id="default",
                                                deadline=time.time() + 3600))
    return session_shell.wrap(sent[0], session_shell.Session(_INTERNAL_SESSION, app.scratch_root),
                              guard=session_shell.Guard.new("4242"))


@pytest.mark.parametrize("path", ["campaign_chunk", "submit_job_write", "run_batch_row", "run_shell"])
def test_every_path_the_issue_names_reaches_the_worker_whole(dry_linux, monkeypatch, path):
    """Each path's own script at the issue's sizes is past the limit (so it takes the new route at all), and what the
    worker's exec is handed now fits, while the file it runs holds that script byte for byte. Before: OSError E2BIG."""
    script = {"campaign_chunk": _chunk, "run_batch_row": _row, "run_shell": _run_shell,
              "submit_job_write": lambda: _job_sh_write(monkeypatch)}[path]()
    assert _too_long(script), len(script)
    w = _Worker()
    res = _runner(w).submit(script).result(timeout=60)
    assert res.returncode == 0
    [file] = dry_linux["files"]
    first, rest = file.split(b"; ", 1)
    assert first.startswith(b"rm -f -- /") and rest == os.fsencode(script)   # the script whole, after its own removal
    assert all(not _too_long(a) for argv in dry_linux["argv"] for a in argv)


# ---- a stoppable command sent as a file is still stopped by its call -------------------------------------------------

@pytest.mark.parametrize("kills", [False, True], ids=["free-shape", "billed-shape-ceiling"])
def test_a_stoppable_login_command_over_the_limit_runs_and_its_call_still_stops_it(linux, tmp_path, kills):
    """An agent's login-node command stops with its call (Esc): the stop proves its wrapper by the results dir its
    command line names. Sent as a file, the line names the file — so it carries that results dir as a comment
    (`session_shell.stop_label`), and the stop still finds, and stops, exactly it. The file is gone once the command
    has started."""
    sess = session_shell.Session("s1", str(tmp_path / "scratch"))
    key = "0123456789abcdef"
    started = tmp_path / "started"
    cmd = f": {_noise(LIMIT)}\ntouch {shlex.quote(str(started))}\nsleep 60\n"
    wrapped = session_shell.wrap(cmd, sess, result_key=key, stoppable=True)
    w = _Worker()
    fut = _runner(w, kills=kills).submit(wrapped)
    t0 = time.monotonic()
    while not started.exists():
        if fut.done():
            fut.result()                                           # raises what the task raised (E2BIG before)
            pytest.fail("the command ended before it started")
        assert time.monotonic() - t0 < 20, "the command never started"
        time.sleep(0.05)
    assert list(linux.iterdir()) == []                                 # no path left while it runs
    out = subprocess.run(["/bin/bash", "-c", session_shell.stop_command(sess, key)], capture_output=True, text=True,
                         timeout=60)
    verdict = session_shell.stop_verdict(out.stdout)
    assert verdict is not None and verdict[0] == "done", out.stdout + out.stderr
    assert fut.result(timeout=30).returncode != 0
    assert session_shell.stop_label(wrapped) == f"/results/{key}/"
    assert session_shell.stop_label(session_shell.wrap(cmd, sess, result_key=key)) is None   # not stoppable


# ---- a campaign's chunks are sized by bytes too --------------------------------------------------------------------

async def test_one_admission_pass_sends_at_most_its_bytes_and_the_rest_waits(tmp_path, monkeypatch):
    """Sent whole now, a campaign's chunks can be megabytes (64 rows of an 8 KB command: 1.3–3.4 MB), and the SDK
    sends the tasks of one admission pass as ONE submission, which Globus Compute refuses past 10 MB. So a pass sends
    at most PASS_MAX_BYTES of scripts: a chunk over what is left gives its last rows back to the backlog, and the next
    pass sends them. Before: the window's two chunks of 16 rows went in one pass, whatever their size. (On a facility's
    endpoint, whose tasks the SDK sends. A pass on hpc-bridge's own jobs keeps the same bound.)"""
    from hpc_bridge import server
    from tests.support.facility_pool import _BlockRunner, _opened
    from tests.support.facility_world import _mep_app

    budget = 300_000
    monkeypatch.setattr(work_queue, "PASS_MAX_BYTES", budget, raising=False)
    monkeypatch.setattr(work_queue, "next_chunk", lambda *a, **kw: 16)   # rows measured fast: 16 rows a chunk
    app = await _mep_app(tmp_path, monkeypatch)
    app.batch_autoloop = False
    built = []

    def queued(_eid, user_endpoint_config=None, **_kw):   # every chunk stays out: only what a pass sends is looked at
        built.append(_BlockRunner())
        built[-1].user_endpoint_config = dict(user_endpoint_config or {})
        return built[-1]

    app.runner_factory = queued
    pool = {"account": "hpcb", "partition": "debug", "max_blocks": 2, "walltime": "00:30:00", "task_walltime_s": 300}
    c = (await _opened(app, pool)).campaign
    rows = [{"x": _noise(6000, seed=i)} for i in range(48)]           # ~25 KB a row, unlike its neighbours
    b = await server._run_batch(app, command="echo {x}", rows=rows, task_walltime_s=60.0, campaign_id=c.campaign_id)
    assert b.batch_id and b.capacity == 2, b
    [r] = [r for r in built if r.commands]
    assert len(r.commands) == 1 and len(r.commands[0]) <= budget, [len(x) for x in r.commands]
    counts = app.ledger.counts(b.batch_id)
    sent_rows = 48 - counts.get("backlog", 0)
    assert 1 < sent_rows < 16 and counts.get("in_flight", 0) == sent_rows, counts   # the rest went back, unclaimed
    async with app.lock:
        assert work_queue._admit(app, app.campaigns[c.campaign_id]) == 1   # the next pass sends the next chunk
    assert len(r.commands) == 2 and len(r.commands[1]) <= budget


# ---- the worker-side function runs where hpc_bridge is not installed -------------------------------------------------

_ENDPOINT = textwrap.dedent('''
    import json, sys
    class _NoHpcBridge:                       # the facility's endpoint: hpc_bridge is not installed there
        def find_spec(self, name, path=None, target=None):
            if name == "hpc_bridge" or name.startswith("hpc_bridge."):
                raise ModuleNotFoundError(f"No module named {name!r}")
            return None
    sys.meta_path.insert(0, _NoHpcBridge())
    sys.path.append(sys.argv[1])
    from globus_compute_sdk.serialize import ComputeSerializer
    s = ComputeSerializer()
    task = json.load(sys.stdin)
    fn, args = s.deserialize(task["fn"]), s.deserialize(task["args"])
    r = fn(*args)
    print(json.dumps([r.returncode, r.stdout]))
''')


def test_run_file_runs_on_an_endpoint_where_hpc_bridge_is_not_installed(tmp_path):
    """run_file goes as its source and is exec'd on the endpoint, which has the SDK and not hpc_bridge: it must be
    self-contained — no module global, no annotation the endpoint cannot evaluate."""
    import inspect

    import globus_compute_sdk
    from globus_compute_sdk.serialize import ComputeSerializer
    from globus_compute_sdk.serialize.concretes import PureSourceTextInspect

    source = textwrap.dedent(inspect.getsource(runner.run_file))
    payload = f"{PureSourceTextInspect.identifier}run_file{PureSourceTextInspect._separator}{source}"
    pad = _noise(LIMIT)
    args = (f"v='{pad}'; echo ${{#v}}", f". {runner.FILE_MARK}", 30.0, 100)
    task = json.dumps({"fn": payload, "args": ComputeSerializer().serialize(args)})
    tmp = tmp_path / "tmp"
    tmp.mkdir()
    site = str(Path(globus_compute_sdk.__file__).resolve().parents[1])
    p = subprocess.run([sys.executable, "-I", "-S", "-c", _ENDPOINT, site], input=task, capture_output=True, text=True,
                       env={"HOME": str(tmp_path), "PATH": "/usr/bin:/bin", "TMPDIR": str(tmp)}, cwd=tmp_path,
                       timeout=120)
    assert p.returncode == 0, p.stderr[-800:]
    assert json.loads(p.stdout.splitlines()[-1]) == [0, f"{len(pad)}\n"]
    assert list(tmp.iterdir()) == []


# ---- whatever ends the worker, no file is left, and the same task runs again ----------------------------------------

def _endpoint_task(script: str, command: str) -> str:
    """The task as the endpoint receives it: run_file's source (PureSourceTextInspect) and its arguments, serialized."""
    import inspect

    from globus_compute_sdk.serialize import ComputeSerializer
    from globus_compute_sdk.serialize.concretes import PureSourceTextInspect

    source = textwrap.dedent(inspect.getsource(runner.run_file))
    payload = f"{PureSourceTextInspect.identifier}run_file{PureSourceTextInspect._separator}{source}"
    return json.dumps({"fn": payload, "args": ComputeSerializer().serialize((script, command, 120.0, 100))})


def _endpoint_worker(tmp_path: Path, task: str, tmp: Path) -> subprocess.Popen:
    """A worker process of the endpoint's, in a process group of its own (as a block's job is), running `task`."""
    import globus_compute_sdk

    site = str(Path(globus_compute_sdk.__file__).resolve().parents[1])
    (tmp_path / "task.json").write_text(task)
    with open(tmp_path / "task.json") as stdin:
        return subprocess.Popen([sys.executable, "-I", "-S", "-c", _ENDPOINT, site], stdin=stdin,
                                stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, cwd=tmp_path,
                                start_new_session=True, env={"HOME": str(tmp_path), "PATH": "/usr/bin:/bin",
                                                             "TMPDIR": str(tmp)})


@pytest.mark.parametrize("sig", [signal.SIGTERM, signal.SIGKILL], ids=["SIGTERM", "SIGKILL"])
def test_a_worker_killed_mid_command_leaves_no_file_and_the_task_runs_again(tmp_path, sig):
    """Review round 1, C1: the file was removed only after the command, in run_file's `finally`, which a killed worker
    never reaches (a block's end TERMs then KILLs its job; a lost worker; a stop). The user's whole script stayed in
    the shared /tmp, under a name chosen client-side, so the same task run again on that node failed with EEXIST. Now
    the worker chooses a fresh name, and the file is gone as soon as the command starts."""
    tmp = tmp_path / "tmp"
    tmp.mkdir()
    started, again = tmp_path / "started", tmp_path / "again"
    script = (f": {_noise(LIMIT)}\ntouch {shlex.quote(str(started))}\n"
              f"[ -e {shlex.quote(str(again))} ] || sleep 60\necho done\n")
    task = _endpoint_task(script, f". {runner.FILE_MARK}")
    p = _endpoint_worker(tmp_path, task, tmp)
    try:
        t0 = time.monotonic()
        while not started.exists():
            assert p.poll() is None, p.stderr.read()[-800:] if p.stderr else p.returncode
            assert time.monotonic() - t0 < 30, "the command never started"
            time.sleep(0.05)
        assert list(tmp.iterdir()) == []                                # gone once the command started
        os.killpg(p.pid, sig)                                           # the worker's whole group: its job's end
        p.wait(timeout=30)
    finally:
        try:
            os.killpg(p.pid, signal.SIGKILL)
        except OSError:
            pass
    assert list(tmp.iterdir()) == []
    again.touch()
    q = _endpoint_worker(tmp_path, task, tmp)                           # the same task, on the same node
    out, err = q.communicate(timeout=60)
    assert q.returncode == 0, err[-800:]
    assert json.loads(out.splitlines()[-1]) == [0, "done\n"]
    assert list(tmp.iterdir()) == []


def test_a_bash_env_that_moves_tmpdir_changes_nothing_and_it_runs_once(linux, tmp_path, monkeypatch):
    """Review round 1, P1 and P2: the line re-derived the file's path from `${TMPDIR:-/tmp}` after the shell had read
    $BASH_ENV, so a BASH_ENV that exports TMPDIR sent bash elsewhere (rc 127); and it started one more bash, which read
    $BASH_ENV once more and named the file as `$0`. Now the line carries the path the worker wrote, sourced in the
    task's own shell: $BASH_ENV is read once and `$0` is bash, as inline."""
    env = tmp_path / "bash_env"
    env.write_text(f"export TMPDIR={shlex.quote(str(tmp_path / 'elsewhere'))}\necho bash_env >&2\n")
    monkeypatch.setenv("BASH_ENV", str(env))
    w = _Worker()
    r = _runner(w)
    small = r.submit('echo "$0"').result(timeout=60)
    big = r.submit(f": {_noise(LIMIT)}\necho \"$0\"").result(timeout=60)
    assert len(w.shell_tasks) == 1 and len(w.function_tasks) == 1
    assert (big.returncode, big.stdout) == (small.returncode, small.stdout) == (0, "/bin/bash\n"), big.stderr[-500:]
    assert big.stderr.count("bash_env") == small.stderr.count("bash_env") == 1


def _launch_with_its_filter(pad: int) -> str:
    """A run_batch row's launch as row_wrapper.sh runs it — its stderr set aside in launch.err, the command started
    under job control, and the wrapper's own filter line verbatim (`row_engine.wrapper_code()`) folding bash's own words
    back — where the command's stdout stream cannot be opened (a launch failure bash itself reports). `pad` > 0: past
    one argument's limit, so it goes as a file."""
    [line] = [ln for ln in row_engine.wrapper_code().splitlines() if re.match(r'awk -v p="[^"]*: ".*launch\.err', ln)]
    return ((f": {_noise(pad)}\n" if pad else "")
            + '__hb_td=$(mktemp -d "${TMPDIR:-/tmp}/launch.XXXXXX")\n'
            + 'exec 5>&2 2> "$__hb_td/launch.err"\n'
            + "set -m\n"
            + '( echo the-command ) > "$__hb_td/no/such/dir/stdout" &\n'
            + "__hb_c=$!\n"
            + "set +m\n"
            + "exec 2>&5 5>&-\n"
            + 'wait "$__hb_c" 2>/dev/null\n'
            + f"{line}\n"
            + 'rm -rf "$__hb_td"\n')


@pytest.mark.parametrize("route", ["inline", "file"])
def test_a_rows_launch_words_survive_on_both_routes(linux, route):
    """Review round 2, C1: the row wrapper keeps bash's own launch words (a fork, or a stream of the command's, that
    failed) from launch.err by their prefix, which it took to be `$0`. A sourced script's messages carry the file's
    name instead, so on the file route a row's error lost its cause. The prefix is now bash's own rule: the sourced
    file's name where there is one, else `$0`."""
    w = _Worker()
    script = _launch_with_its_filter(LIMIT if route == "file" else 0)
    res = _runner(w).submit(script).result(timeout=60)
    assert (len(w.function_tasks), len(w.shell_tasks)) == ((1, 0) if route == "file" else (0, 1))
    words = [ln for ln in res.stderr.splitlines() if "no/such/dir/stdout" in ln]
    assert words and "No such file or directory" in words[0], res.stderr[-800:]


# ---- a real Linux kernel ----------------------------------------------------------------------------------------------

@pytest.mark.skipif(not sys.platform.startswith("linux"), reason="Linux's own limit: macOS has none per argument")
def test_on_a_real_linux_kernel_a_command_over_one_argument_runs(worker_env):
    """No emulation: the worker's real exec. Before, this task raised OSError [Errno 7] Argument list too long."""
    pad = _noise(LIMIT + 1024)
    w = _Worker()
    res = _runner(w).submit(f"v='{pad}'; echo ${{#v}}").result(timeout=60)
    assert (res.returncode, res.stdout) == (0, f"{len(pad)}\n"), res.stderr[-500:]
