"""Commands past Linux's 128 KiB single-argument limit (#354).

Every command hpc-bridge sends to a login or compute shape reaches the worker as a Globus Compute ShellFunction, which
hands its whole script to `/bin/bash -c` as ONE argument, and Linux takes at most 128 KiB in one (MAX_ARG_STRLEN, its
closing NUL counted). A longer script failed at exec, before any of it ran, and came back as a bare failure: a campaign
chunk of 8 rows of an 8 KB command, a submit_job command near MAX_COMMAND (its job.sh write), a run_batch row at
MAX_COMMAND with a long field, a run_shell command over ~94 KB. Now a script that long goes as a function task's
ARGUMENT, written to a file on the worker (`runner.run_file`), and a short line runs that file; every script under the
limit goes exactly as before.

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
import subprocess
import sys
import textwrap
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest

from hpc_bridge import jobs, pool, row_engine, runner, session_shell
from hpc_bridge.runner import GlobusRunner
from hpc_bridge.server import _INTERNAL_SESSION

pytest.importorskip("globus_compute_sdk")
pytestmark = pytest.mark.skipif(sys.platform == "win32", reason="the worker is a POSIX shell")

LIMIT = 128 * 1024            # MAX_ARG_STRLEN: one argument of an exec, its closing NUL included
_FILE = re.compile(r"hpcb-[0-9a-f]{16}\.sh")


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
    """The worker's process: its own temporary directory ($TMPDIR) and working directory (the SDK writes each task's
    output files there; monkeypatch restores the cwd)."""
    tmp = tmp_path / "worker-tmp"
    tmp.mkdir()
    monkeypatch.setenv("TMPDIR", str(tmp))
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
            for name in _FILE.findall(" ".join(map(str, argv))):
                seen["files"].append(Path(os.environ.get("TMPDIR") or "/tmp", name).read_bytes())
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
    assert list(linux.iterdir()) == []                              # the file went with the command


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
    return pool.chunk_script(cmd, [(i, 1, {"x": str(i)}) for i in range(8)], results_dir="/home/user/results",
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

    monkeypatch.setattr(jobs, "_login", login)
    app = AppCtx(facility=FakeFacility(), profile=Profile())
    app.scratch_root = "/home/user/.hpc-bridge/scratch"
    spec = jobs.Spec(command=f": {_noise(52_000 - 2)}", session_id="default", account=None, partition=None, nodes=1,
                     whole_node=False, cores=2, memory_gb=None, gpus=None, walltime_s=600, tasks=1, throttle=None,
                     array=None, depends=[], rate=1.0, per_task=1.0, worst_case=1.0, basis="", min_charge_h=None,
                     shape=None)
    text = jobs.job_script(app, job_id="job-0123456789ab", envelope_id="env-0123456789ab", spec=spec, deadline=0.0,
                           steward="00000000-0000-4000-8000-000000000354")
    assert len(spec.command) < row_engine.MAX_COMMAND
    with pytest.raises(jobs.JobRefusal, match="captured, not sent"):
        asyncio.run(jobs.write_job_script(app, "job-0123456789ab", text, session_id="default",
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
    assert dry_linux["files"] == [os.fsencode(script)]
    assert all(not _too_long(a) for argv in dry_linux["argv"] for a in argv)


# ---- a stoppable command sent as a file is still stopped by its call -------------------------------------------------

def test_a_stoppable_login_command_over_the_limit_runs_and_its_call_still_stops_it(linux, tmp_path):
    """An agent's login-node command stops with its call (Esc): the stop proves its wrapper by the results dir its
    command line names. Sent as a file, its command line names the file — so it takes that results dir as its process
    name (`session_shell.process_name`), and the stop still finds, and stops, exactly it."""
    sess = session_shell.Session("s1", str(tmp_path / "scratch"))
    key = "0123456789abcdef"
    started = tmp_path / "started"
    cmd = f": {_noise(LIMIT)}\ntouch {shlex.quote(str(started))}\nsleep 60\n"
    wrapped = session_shell.wrap(cmd, sess, result_key=key, stoppable=True)
    w = _Worker()
    fut = _runner(w).submit(wrapped)
    t0 = time.monotonic()
    while not started.exists():
        if fut.done():
            fut.result()                                           # raises what the task raised (E2BIG before)
            pytest.fail("the command ended before it started")
        assert time.monotonic() - t0 < 20, "the command never started"
        time.sleep(0.05)
    out = subprocess.run(["/bin/bash", "-c", session_shell.stop_command(sess, key)], capture_output=True, text=True,
                         timeout=60)
    verdict = session_shell.stop_verdict(out.stdout)
    assert verdict is not None and verdict[0] == "done", out.stdout + out.stderr
    assert fut.result(timeout=30).returncode != 0
    assert session_shell.process_name(wrapped) == f"/results/{key}/"
    assert session_shell.process_name(session_shell.wrap(cmd, sess, result_key=key)) is None   # not stoppable


# ---- a campaign's chunks are sized by bytes too --------------------------------------------------------------------

async def test_one_admission_pass_sends_at_most_its_bytes_and_the_rest_waits(tmp_path, monkeypatch):
    """Sent whole now, a campaign's chunks can be megabytes (64 rows of an 8 KB command: 1.3–3.4 MB), and the SDK
    sends the tasks of one admission pass as ONE submission, which Globus Compute refuses past 10 MB. So a pass sends
    at most PASS_MAX_BYTES of scripts: a chunk over what is left gives its last rows back to the backlog, and the next
    pass sends them. Before: the window's two chunks of 16 rows went in one pass, whatever their size."""
    from hpc_bridge import server
    from tests.test_campaign_phase3a import _opened, _pool_runners, _world

    budget = 300_000
    monkeypatch.setattr(pool, "PASS_MAX_BYTES", budget, raising=False)
    monkeypatch.setattr(pool, "next_chunk", lambda *a, **kw: 16)   # rows measured fast: 16 rows a chunk
    w = _world(tmp_path)
    c = (await _opened(w.app)).campaign
    rows = [{"x": _noise(6000, seed=i)} for i in range(48)]           # ~25 KB a row, unlike its neighbours
    b = await server._run_batch(w.app, command="echo {x}", rows=rows, task_walltime_s=60.0, campaign_id=c.campaign_id)
    assert b.batch_id and b.capacity == 2, b
    [r] = _pool_runners(w, c.token)
    assert len(r.commands) == 1 and len(r.commands[0]) <= budget, [len(x) for x in r.commands]
    counts = w.app.ledger.counts(b.batch_id)
    sent_rows = 48 - counts.get("backlog", 0)
    assert 1 < sent_rows < 16 and counts.get("in_flight", 0) == sent_rows, counts   # the rest went back, unclaimed
    async with w.app.lock:
        assert pool._admit(w.app, w.app.ledger.campaign(c.campaign_id)) == 1   # the next pass sends the next chunk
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
    args = (f"v='{pad}'; echo ${{#v}}", "hpcb-00000000000000ab.sh", 'exec /bin/bash "${TMPDIR:-/tmp}"/hpcb-00000000000000ab.sh',
            30.0, 100)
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


# ---- a real Linux kernel ----------------------------------------------------------------------------------------------

@pytest.mark.skipif(not sys.platform.startswith("linux"), reason="Linux's own limit: macOS has none per argument")
def test_on_a_real_linux_kernel_a_command_over_one_argument_runs(worker_env):
    """No emulation: the worker's real exec. Before, this task raised OSError [Errno 7] Argument list too long."""
    pad = _noise(LIMIT + 1024)
    w = _Worker()
    res = _runner(w).submit(f"v='{pad}'; echo ${{#v}}").result(timeout=60)
    assert (res.returncode, res.stdout) == (0, f"{len(pad)}\n"), res.stderr[-500:]
