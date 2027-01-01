"""A cancelled login-node command no longer blocks the cancel that follows it (the value-study pilot, 2026-12-16,
product finding 1; vault `Planned/Value hypotheses - pilot 2026-12.md`).

What happened, in both T4 runs of arm B: the agent watched a batch job with a long `run_shell(shape="login")` loop; the
user pressed Esc; the call ended but its command did not (#175 keeps a cancelled call's command running and tracked);
the login shape had ONE worker, so the `scancel` the agent sent next — even from a session of its own — queued behind
the loop, and the job ran to DONE. Nothing in the toolset could stop the loop.

Now:
- the login shape runs two workers (shapes.LOGIN_WORKERS), so hpc-bridge's own short commands never wait behind one
  agent command;
- an agent's login-node command stops with its call: a client cancel sends `session_shell.stop_command` for exactly that
  command — found by its random result key, this user's, its own process tree only — on the free worker
  (server._stop_cancelled), and every later answer naming the task says what the stop did.

The first tests here run REAL processes: a runner whose workers run each payload in `/bin/bash`, in the test's own
process group, as Globus Compute's ShellFunction does (Popen(shell=True), output to files) — so a stop that took the
worker's group would take the test with it.
"""
from __future__ import annotations

import asyncio
import os
import signal
import stat
import subprocess
import sys
import tempfile
import time
from concurrent.futures import Future, ThreadPoolExecutor
from pathlib import Path

import pytest

from hpc_bridge import server, session_shell, shapes
from hpc_bridge.lifecycle import EndpointState
from hpc_bridge.profile import Profile
from hpc_bridge.server import AppCtx, _poll_task, _run_shell, _shape_runtime
from tests.fakes import FakeFacility
from tests.support.runners import _FakeRunner, _Res
from tests.test_cancel_stop_honesty import _BlockingRunner, _Ctx, _until

pytestmark = pytest.mark.skipif(sys.platform == "win32", reason="the login node is a POSIX shell")

# Where /proc is (every login node's Linux) a stop finds what the command started while it ended by the command's key
# in its environment; elsewhere (macOS, a developer's machine) a stop whose processes outlived the TERM cannot say
# nothing was left: PARTIAL where Linux says DONE (review round 3 of #386, item 4)
_SWEEPS = Path("/proc/self/environ").exists()
_LINGERED = "done" if _SWEEPS else "partial"


# ---- a login node whose workers run real bash ------------------------------------------------------------------------

class _BashPool(_FakeRunner):
    """The login shape's user endpoint, for real: `max_workers_per_node` workers (read from the shape's config, as parsl
    reads it), each running one payload at a time in `/bin/bash` — Popen(shell=True), stdout and stderr to files, in
    the test process's own group: exactly ShellFunction's way. A payload waits for a free worker, as on the endpoint."""

    def __init__(self, endpoint_id: str, workers: int, *, timeout: float) -> None:
        super().__init__(endpoint_id, _Res(0, "", ""), timeout=timeout)
        self.workers = workers
        self.kills_at_ceiling = False
        self._pool = ThreadPoolExecutor(max_workers=workers)
        self.procs: list[subprocess.Popen] = []

    def _run(self, payload: str) -> _Res:
        with tempfile.TemporaryFile() as out, tempfile.TemporaryFile() as err:
            p = subprocess.Popen(payload, shell=True, executable="/bin/bash", stdout=out, stderr=err,  # noqa: S602
                                 stdin=subprocess.DEVNULL)
            self.procs.append(p)
            rc = p.wait()
            out.seek(0)
            err.seek(0)
            return _Res(rc, out.read().decode(errors="replace"), err.read().decode(errors="replace"))

    def submit(self, command: str) -> Future:
        self.commands.append(command)
        fut = self._pool.submit(self._run, command)
        self.futures.append(fut)
        return fut

    def shutdown(self) -> None:
        for p in self.procs:
            if p.poll() is None:
                _kill_tree(p.pid)
        self._pool.shutdown(wait=True, cancel_futures=True)


def _kill_tree(pid: int) -> None:
    """A test's own cleanup: `pid` and every process under it (a failed test must leave nothing running)."""
    table = subprocess.run(["ps", "-A", "-o", "pid=", "-o", "ppid="], capture_output=True, text=True).stdout
    kids: dict[int, list[int]] = {}
    for ln in table.splitlines():
        a, b = ln.split()
        kids.setdefault(int(b), []).append(int(a))
    todo, seen = [pid], []
    while todo:
        x = todo.pop()
        seen.append(x)
        todo.extend(kids.get(x, []))
    for x in seen:
        try:
            os.kill(x, 9)
        except OSError:
            pass


def _login_app(tmp_path: Path, *, timeout: float = 20.0) -> tuple[AppCtx, list[_BashPool]]:
    f = FakeFacility()
    f.workers = 1   # the manager is online
    app = AppCtx(facility=f, profile=Profile(), state=EndpointState(endpoint_id="fake-eid"))
    app.scratch_root = str(tmp_path / "scratch")
    made: list[_BashPool] = []

    def factory(eid, user_endpoint_config=None, **_kw):
        r = _BashPool(eid, int((user_endpoint_config or {}).get("max_workers_per_node") or 1), timeout=timeout)
        made.append(r)
        return r

    app.runner_factory = factory
    return app, made


def _pids_with(text: str) -> list[int]:
    """The processes whose command line holds `text` (a wrapper's own carries its results dir, `/results/<key>/`)."""
    out = subprocess.run(["ps", "-A", "-ww", "-o", "pid=", "-o", "args="], capture_output=True, text=True).stdout
    return [int(ln.split(None, 1)[0]) for ln in out.splitlines() if text in ln and "ps -A" not in ln]


def _key_of(payload: str) -> str:
    """The result key a stoppable command's wrapper was sent with."""
    return payload.split("/results/", 1)[1].split("\n", 1)[0]


async def _cancel_running(app: AppCtx, work, marker: Path) -> None:
    """Start an agent call the way the tool does (under the heartbeat), wait until its command runs (its marker file),
    then cancel the call as the MCP layer does on notifications/cancelled (Esc)."""
    call = asyncio.ensure_future(server._heartbeat(_Ctx(), work, "run_shell"))
    await _until(marker.exists, timeout=15.0)
    call.cancel()
    with pytest.raises(asyncio.CancelledError):
        await call


def test_the_login_shape_has_a_worker_to_spare():
    assert shapes.LOGIN_WORKERS == 2
    assert shapes.shape_config("login")["max_workers_per_node"] == shapes.LOGIN_WORKERS


async def test_esc_on_a_watch_loop_stops_it_and_the_scancel_then_lands(tmp_path):
    # RED before the fix: the loop held the one worker after its call was cancelled, so the `scancel` the agent sent
    # next — from a session of its own, as the pilot's third run did — waited behind it past its sync-wait.
    app, made = _login_app(tmp_path)
    marker = tmp_path / "loop-started"
    # the session as an earlier command left it: a directory of its own, a variable of its own
    first = await _run_shell(app, "mkdir -p watched && cd watched && export HBX=before", session_id="watch",
                             shape="login", agent_call=True)
    assert first.phase == "complete", first
    # the loop runs in the wrapper's own shell, after changing both (a stopped command persists nothing)
    loop = f"cd /; export HBX=after; touch {marker}; while true; do echo watching; sleep 1; done"
    try:
        await _cancel_running(app, _run_shell(app, loop, session_id="watch", shape="login", agent_call=True), marker)
        (tid, handle), = app.tasks.items()
        assert handle.client_cancelled and handle.shape == "login"
        wrapper = f"/results/{_key_of(made[0].commands[1])}/"
        assert _pids_with(wrapper)
        # the cancel the user asked for: it runs at once, never behind the cancelled loop
        t0 = time.monotonic()
        out = await _run_shell(app, "echo scancel-landed", session_id="cancel", shape="login", agent_call=True)
        assert out.phase == "complete" and out.stdout.strip() == "scancel-landed", out
        assert time.monotonic() - t0 < 15.0     # (at once on an idle machine: no waiting behind the loop)
        # the loop was stopped by hpc-bridge's own stop, which said so
        await _until(lambda: handle.stop not in (None, "sending"), timeout=20.0)
        assert handle.stop == "stopped", handle.stop
        await _until(lambda: not _pids_with(wrapper), timeout=10.0)
        assert any(f"sessions/{server._CONTROL_SESSION}" in c for c in made[0].commands)
        done = await _poll_task(app, tid, wait=10.0)
        assert done.phase == "complete" and done.exit_code != 0
        assert "client cancelled" in done.notice and "hpc-bridge stopped it" in done.notice
        rc = Path(app.scratch_root, "sessions", "watch", "results", _key_of(made[0].commands[1]), "rc")
        assert rc.read_text().strip() == "143"
        # the session is free again, its cwd and env as they were before the stopped command (review round 1, T1)
        again = await _run_shell(app, 'pwd; echo "HBX=$HBX"', session_id="watch", shape="login", agent_call=True)
        assert again.phase == "complete", again
        cwd, hbx = again.stdout.split()
        assert cwd.endswith("/watched") and hbx == "HBX=before"
    finally:
        for r in made:
            r.shutdown()


async def test_a_cancel_tool_call_after_an_esc_does_not_queue(tmp_path):
    # hpc-bridge's own scheduler commands ride the internal login session: with the agent's cancelled loop on one
    # worker they take the other, even before the loop's stop has landed
    app, made = _login_app(tmp_path)
    marker = tmp_path / "loop-started"
    try:
        await _cancel_running(app, _run_shell(app, f"touch {marker}; sleep 300", shape="login", agent_call=True),
                              marker)
        wrapper = f"/results/{_key_of(made[0].commands[0])}/"
        out = await server._login_runner(app)("echo internal-read")
        assert out.phase == "complete" and out.stdout.strip() == "internal-read"
        await _until(lambda: not _pids_with(wrapper), timeout=20.0)
    finally:
        for r in made:
            r.shutdown()


# ---- the stop itself: only that command, never anyone else's ---------------------------------------------------------

def _start(root: Path, session_id: str, key: str, body: str) -> subprocess.Popen:
    """A stoppable wrapper as the worker starts it (in the test's own process group)."""
    s = session_shell.Session(session_id, str(root))
    p = subprocess.Popen(session_shell.wrap(body, s, result_key=key, stoppable=True), shell=True,  # noqa: S602
                         executable="/bin/bash", stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    p.hb = (root, session_id, key)   # type: ignore[attr-defined]  (for `_reap`)
    return p


def _reap(*procs: subprocess.Popen) -> None:
    """Leave nothing behind, whatever a test did: a wrapper still there is stopped with its whole tree (the stop under
    test, which a failed assertion may not have reached), anything else killed."""
    for p in procs:
        if p.poll() is None and hasattr(p, "hb"):
            try:
                _stop(*p.hb)
            except subprocess.TimeoutExpired:
                pass
        if p.poll() is None:
            _kill_tree(p.pid)   # (a stop that could not finish — a capped read on a loaded machine: its tree all the same)
        p.wait()


def _keys(n: int) -> list[str]:
    """Fresh result keys: a process an earlier run left behind can never pass for one of this run's."""
    import secrets
    return [secrets.token_hex(8) for _ in range(n)]


def _stop(root: Path, session_id: str, key: str, env: dict | None = None) -> tuple[str, str] | None:
    p = subprocess.run(["/bin/bash", "-c", session_shell.stop_command(session_shell.Session(session_id, str(root)),
                                                                    key)],
                       capture_output=True, text=True, timeout=30, env=env)
    return session_shell.stop_verdict(p.stdout)


def _wait_file(path: Path, timeout: float = 10.0) -> None:
    t0 = time.monotonic()
    while not path.exists():
        assert time.monotonic() - t0 < timeout, f"{path} never appeared"
        time.sleep(0.05)


@pytest.mark.slow
def test_the_stop_takes_its_command_tree_and_nothing_else(tmp_path):
    root = tmp_path / "s"
    k1, k2, k3 = _keys(3)
    # (each `sh -c '…; : <marker>'` carries its marker in its own command line, where `ps` sees it)
    target = _start(root, "watch", k1, f"sh -c 'sleep 400; : hpcb-t-child-{k1}' & while true; do sleep 1; done")
    same_session = _start(root, "watch2", k2, f"sh -c 'sleep 400; : hpcb-t-other-{k2}'")
    other_session = _start(root, "default", k3, f"sh -c 'sleep 400; : hpcb-t-third-{k3}'")
    # a process this user started outside any wrapper (another login, another tool): never a target
    bystander = subprocess.Popen(["/bin/sleep", "401"])
    try:
        for k, sid in ((k1, "watch"), (k2, "watch2"), (k3, "default")):
            _wait_file(root / "sessions" / sid / "results" / k / "pid")
        _wait_file(root / "sessions" / "watch" / "results" / k1 / "pid")
        time.sleep(0.3)
        assert _pids_with(f"hpcb-t-child-{k1}")
        verdict = _stop(root, "watch", k1)
        assert verdict is not None and verdict[0] == "done", verdict
        assert target.wait(timeout=10) != 0                     # the wrapper is gone…
        time.sleep(0.3)
        assert not _pids_with(f"hpcb-t-child-{k1}")              # …and the child it started in the background
        assert not _pids_with(f"/results/{k1}/")
        assert same_session.poll() is None and other_session.poll() is None and bystander.poll() is None
        assert _pids_with(f"hpcb-t-other-{k2}") and _pids_with(f"hpcb-t-third-{k3}")
        assert (root / "sessions" / "watch" / "results" / k1 / "rc").read_text().strip() == "143"
        # stopped again: it already ended, and nothing else is touched
        assert _stop(root, "watch", k1)[0] == "ended"
        assert same_session.poll() is None and other_session.poll() is None
    finally:
        _reap(target, same_session, other_session, bystander)


def test_a_planted_or_recycled_pid_is_never_killed(tmp_path):
    # the pid file names a process that is not this command's wrapper — a pid recycled to another program, or one
    # another user owns (pid 1 is root's) — so the stop kills nothing and says the command is gone
    root = tmp_path / "s"
    k, = _keys(1)
    d = root / "sessions" / "watch" / "results" / k
    d.mkdir(parents=True)
    victim = subprocess.Popen(["/bin/sleep", "402"])
    try:
        # this user's own unrelated process: still ours under that pid, another command line (as after an exec)
        # — never killed; another user's (root's pid 1 on a host; in a container, whichever is not ours): never killed
        table = subprocess.run(["ps", "-A", "-o", "pid=", "-o", "uid="], capture_output=True, text=True).stdout
        theirs = next((int(p) for p, u in (ln.split() for ln in table.splitlines()) if int(u) != os.getuid()), None)
        cases = [(victim.pid, ("gone", "replaced"))] + ([(theirs, ("gone", ""))] if theirs is not None else [])
        for planted, said in cases:
            (d / "pid").write_text(f"{planted}\n")
            (d / "stop").unlink(missing_ok=True)
            assert _stop(root, "watch", k) == said
            assert victim.poll() is None
    finally:
        victim.kill()
        victim.wait()


def test_a_command_of_another_user_is_never_killed(tmp_path):
    # the same wrapper, this time seen as another user's: `id -u` answers another uid, so the process is not "ours"
    # and nothing is killed (kill(2) would refuse another user's process anyway: the stop never tries)
    root = tmp_path / "s"
    k, = _keys(1)
    target = _start(root, "watch", k, "sleep 403")
    fake = tmp_path / "bin"
    fake.mkdir()
    idf = fake / "id"
    idf.write_text("#!/bin/sh\necho 999999\n")   # a wrapper script of our own in tmp: never a link to a real one
    idf.chmod(idf.stat().st_mode | stat.S_IXUSR)
    try:
        _wait_file(root / "sessions" / "watch" / "results" / k / "pid")
        env = {**os.environ, "PATH": f"{fake}{os.pathsep}{os.environ.get('PATH', '')}"}
        # (seen as another user's, it is not the wrapper: GONE — "replaced" here, as kill(2) still reaches it; a real
        # other user's process refuses even that) — and nothing is killed
        verdict = _stop(root, "watch", k, env=env)
        assert verdict is not None and verdict[0] == "gone", verdict
        time.sleep(0.3)
        assert target.poll() is None
    finally:
        _reap(target)


def test_a_stop_before_the_command_starts_ends_it_having_run_nothing(tmp_path):
    root = tmp_path / "s"
    k, = _keys(1)
    assert _stop(root, "watch", k) == ("queued", "")
    flag = tmp_path / "ran"
    p = subprocess.run(session_shell.wrap(f"touch {flag}", session_shell.Session("watch", str(root)), result_key=k,  # noqa: S602
                                          stoppable=True), shell=True, executable="/bin/bash", capture_output=True,
                       text=True, timeout=30)
    assert p.returncode == 143 and not flag.exists()
    assert "HPCB_STOP stopped before it started" in p.stderr
    assert (root / "sessions" / "watch" / "results" / k / "rc").read_text().strip() == "143"


@pytest.mark.slow
def test_the_stop_survives_a_term_ignoring_child(tmp_path):
    root = tmp_path / "s"
    k, = _keys(1)
    target = _start(root, "watch", k, f"bash -c \"trap '' TERM; sleep 404; : hpcb-t-stubborn-{k}\"")
    try:
        _wait_file(root / "sessions" / "watch" / "results" / k / "pid")
        time.sleep(0.5)
        assert _stop(root, "watch", k)[0] == _LINGERED
        assert target.wait(timeout=15) != 0
        time.sleep(0.3)
        assert not _pids_with(f"hpcb-t-stubborn-{k}")
    finally:
        _reap(target)


BIG_ENV_S = 180.0   # a command after `_big_env`'s 20,000 variables starts within this: 5 s as a rule, 68 s seen on a
#                     machine with six times the work it has CPUs for


def _big_env(root: Path, session_id: str, n: int) -> Path:
    """`session_id`'s persisted env as an earlier command left it: n exported variables."""
    sd = Path(session_shell.Session(session_id, str(root)).state_dir)
    sd.mkdir(parents=True, exist_ok=True)
    (sd / ".env").write_text("".join(f"export HBV{i:06d}=x\n" for i in range(n)))
    return sd / ".env"


@pytest.mark.slow
def test_a_stop_while_the_wrapper_persists_never_wipes_the_session_env(tmp_path):
    # review round 1 of #386, K1 (the reviewer's persist_race.py): the command had ended and the wrapper was rewriting
    # a 20000-line .env through `>|` — truncated first — when the stop KILLed it: the .env read 0 lines. Now the
    # wrapper writes its status before it persists (the stop then finds it ENDED and leaves it to finish), and it
    # persists through files of its own renamed into place
    root = tmp_path / "s"
    env = _big_env(root, "watch", 20000)
    k, = _keys(1)
    marker = tmp_path / "cmd-done"
    p = _start(root, "watch", k, f": > {marker}")
    try:
        _wait_file(marker, BIG_ENV_S)
        time.sleep(0.05)
        assert _stop(root, "watch", k) == ("ended", "")
        assert p.wait(timeout=120) == 0
        assert env.read_text().count("\n") == 20000
    finally:
        _reap(p)


@pytest.mark.slow
def test_a_wrapper_killed_mid_persist_leaves_the_env_whole(tmp_path):
    # whatever kills a wrapper while it persists (a ceiling, a node going down), the session's .env is the old one or
    # the new one, never cut: the new one is written beside it and renamed into place
    root = tmp_path / "s"
    old = _big_env(root, "watch", 20000).read_text()
    for delay in (0.0, 0.05, 0.2, 0.5):
        k, = _keys(1)
        marker = tmp_path / f"done-{k}"
        payload = session_shell.wrap(f": > {marker}; export HBNEW=1", session_shell.Session("watch", str(root)),
                                     result_key=k)
        p = subprocess.Popen(payload, shell=True, executable="/bin/bash",  # noqa: S602 - as ShellFunction runs it
                             stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        try:
            _wait_file(marker, BIG_ENV_S)
            time.sleep(delay)
            p.kill()
            p.wait()
        finally:
            _reap(p)
        now = (root / "sessions" / "watch" / ".env").read_text()
        assert now == old or (now.count("\n") == 20001 and "HBNEW" in now), (delay, now.count("\n"))
        old = now


def _fake_ps(tmp_path: Path, body: str) -> Path:
    """A `ps` of our own in tmp (a wrapper file, never a link to the real one) that runs `body` before the real ps."""
    real = subprocess.run(["/bin/sh", "-c", "command -v ps"], capture_output=True, text=True).stdout.strip()
    assert real and not real.startswith(str(tmp_path))
    d = tmp_path / "fakebin"
    d.mkdir(exist_ok=True)
    f = d / "ps"
    assert not f.is_symlink()
    f.write_text(f"#!/bin/sh\n{body}\nexec {real} \"$@\"\n")
    f.chmod(f.stat().st_mode | stat.S_IXUSR)
    return d


def test_a_command_that_ends_as_the_stop_freezes_it_is_left_to_persist(tmp_path):
    # the race K1 left: the stop proved the wrapper's identity, and the command ended before the freeze — the stop reads
    # the status again with the wrapper frozen, finds it, lets it go on: ENDED, and its cwd and env persisted. (A `ps`
    # of our own writes the status right after the identity read, as the wrapper would.)
    root = tmp_path / "s"
    k, = _keys(1)
    p = _start(root, "watch", k, "sleep 2; export HBX=after")
    rc = root / "sessions" / "watch" / "results" / k / "rc"
    fake = _fake_ps(tmp_path, f'case "$*" in *"-o uid= -o args= -p"*) [ -e {rc} ] || echo 0 > {rc};; esac')
    try:
        _wait_file(root / "sessions" / "watch" / "results" / k / "pid")
        env = {**os.environ, "PATH": f"{fake}{os.pathsep}{os.environ.get('PATH', '')}"}
        assert _stop(root, "watch", k, env=env) == ("ended", "")
        assert p.wait(timeout=30) == 0
        assert "HBX=after" in (root / "sessions" / "watch" / ".env").read_text()
    finally:
        _reap(p)


def test_a_command_that_execs_itself_is_said_as_maybe_still_running(tmp_path):
    # review round 1, K2 (exec_gone.py): `exec` replaces the wrapper — same pid, another command line. The stop never
    # kills what it cannot prove is the command's, and says it may still be running
    root = tmp_path / "s"
    k, = _keys(1)
    p = _start(root, "watch", k, "exec sleep 405")
    try:
        _wait_file(root / "sessions" / "watch" / "results" / k / "pid")
        time.sleep(0.5)
        assert _stop(root, "watch", k) == ("gone", "replaced")
        assert p.poll() is None
    finally:
        _reap(p)
    from hpc_bridge.notices.outcomes import cancelled_words
    words = cancelled_words("gone: replaced")
    assert "marked process is gone" in words and "may still be running" in words


@pytest.mark.slow
def test_a_hung_process_table_never_holds_the_stop(tmp_path, monkeypatch):
    # review round 1, K3: a `ps` stuck in the kernel had no cap — the stop held the spare worker. Every read is capped
    # (`__hb_capped`, all of a stop's within STOP_READS_S); one that hangs kills nothing
    monkeypatch.setattr(session_shell, "STOP_READS_S", 3)
    root = tmp_path / "s"
    k, = _keys(1)
    p = _start(root, "watch", k, "sleep 406")
    fake = _fake_ps(tmp_path, "sleep 60")
    try:
        _wait_file(root / "sessions" / "watch" / "results" / k / "pid")
        env = {**os.environ, "PATH": f"{fake}{os.pathsep}{os.environ.get('PATH', '')}"}
        t0 = time.monotonic()
        verdict = _stop(root, "watch", k, env=env)
        assert time.monotonic() - t0 < 12
        # review round 2, C3: a read cut while the command still runs is FAILED, never GONE
        assert verdict is not None and verdict[0] == "failed", verdict
        assert p.poll() is None
    finally:
        _reap(p)


def _state(pid: int) -> str:
    return subprocess.run(["ps", "-o", "stat=", "-p", str(pid)], capture_output=True, text=True).stdout.strip()


def _children(pid: int) -> list[int]:
    table = subprocess.run(["ps", "-A", "-o", "pid=", "-o", "ppid="], capture_output=True, text=True).stdout
    return [int(a) for a, b in (ln.split() for ln in table.splitlines()) if int(b) == pid]


def _kill_all(*pids: int) -> None:
    """A test's cleanup: each pid once — one may be gone by now (ended, or KILLed and already reaped: a CI runner's
    init reaps an orphan at once), which is no failure of the test."""
    for pid in dict.fromkeys(pids):
        try:
            os.kill(pid, 9)
        except ProcessLookupError:
            pass


def _counting_ps(tmp_path: Path, *, fail_table_from: int | None = None, fail_identity: bool = False) -> Path:
    """A `ps` of our own (a wrapper in tmp, calling the real one): the full-table reads (`-A`) from the n-th on fail,
    or the identity read (`-o uid= -o args=`) fails — a transient failure, as a /proc read cut or EAGAIN would be."""
    count = tmp_path / "table-reads"
    body = (f'case "$*" in *"-A "*) n=$(cat {count} 2>/dev/null || echo 0); n=$((n+1)); echo $n > {count}\n'
            + (f'  [ $n -ge {fail_table_from} ] && exit 1;;\n' if fail_table_from else "  :;;\n")
            + ('*"-o uid= -o args="*) exit 1;;\n' if fail_identity else "")
            + "esac")
    return _fake_ps(tmp_path, body)


def test_a_failed_identity_read_is_failed_never_gone(tmp_path):
    # review round 2, C3: an identity read that failed read like "not this process" — GONE, while it ran on
    root = tmp_path / "s"
    k, = _keys(1)
    p = _start(root, "watch", k, "sleep 408")
    fake = _counting_ps(tmp_path, fail_identity=True)
    try:
        _wait_file(root / "sessions" / "watch" / "results" / k / "pid")
        env = {**os.environ, "PATH": f"{fake}{os.pathsep}{os.environ.get('PATH', '')}"}
        verdict = _stop(root, "watch", k, env=env)
        assert verdict is not None and verdict[0] == "failed" and "could not read the process table" in verdict[1]
        assert p.poll() is None and "T" not in _state(p.pid)
    finally:
        _reap(p)
    from hpc_bridge.notices.outcomes import cancelled_words
    assert "may still be running" in cancelled_words("failed: could not read the process table")


def test_a_table_read_that_fails_after_the_term_never_says_done_nor_leaves_the_wrapper_frozen(tmp_path):
    # review round 2, C1 (frozen_stubborn.py): after the TERM a table read failed, the KILL step was skipped, the final
    # re-read failed too — the wrapper stayed SIGSTOPped for good, a TERM-ignoring child ran on, and the verdict said
    # DONE. Now the wrapper (frozen since its identity was proven) is KILLed without a re-read, and the verdict says
    # what is left may still run (PARTIAL) — or, when the failure came before the TERM, nothing was killed (FAILED)
    root = tmp_path / "s"
    k, = _keys(1)
    mark = f"hpcb-t-stubborn2-{k}"
    p = _start(root, "watch", k, f"bash -c \"trap '' TERM; sleep 409; : {mark}\"")
    fake = _counting_ps(tmp_path, fail_table_from=3)    # two freeze rounds read; the first read after the TERM fails
    stubborn: list[int] = []
    try:
        _wait_file(root / "sessions" / "watch" / "results" / k / "pid")
        # the whole tree up — its leaf, the `sleep 409`, runs and nothing forks after it — so the stop's two freeze
        # rounds read the same tree and its third table read is the first after the TERM, whatever the load
        t0 = time.monotonic()
        while not ((stubborn := [x for x in _pids_with(mark) if x != p.pid]) and _children(stubborn[0])):
            assert time.monotonic() - t0 < 10, "the command never started"
            time.sleep(0.05)
        stubborn += _children(stubborn[0])
        env = {**os.environ, "PATH": f"{fake}{os.pathsep}{os.environ.get('PATH', '')}"}
        verdict = _stop(root, "watch", k, env=env)
        # what is left after the TERM is not known: never DONE
        assert verdict is not None and verdict[0] == "partial", verdict
        # the wrapper, frozen since its identity was proven, KILLed without a re-read — never left stopped
        assert p.wait(timeout=10) == -signal.SIGKILL
        # what ignored the TERM runs on, resumed with the tree — never left frozen (it is what PARTIAL warns of)
        assert all((st := _state(pid)) and "T" not in st for pid in stubborn), [_state(pid) for pid in stubborn]
    finally:
        _reap(p)
        _kill_all(*stubborn, *_pids_with(mark))
    from hpc_bridge.notices.outcomes import cancelled_words
    assert "may still be running" in cancelled_words("partial")


def test_a_process_that_leaves_the_tree_while_frozen_is_resumed(tmp_path):
    # review round 2, C2 (stray_freeze.py): a child whose parent exits between a table read and its STOP is reparented
    # and drops out of the tree — it was frozen and never resumed. Every process frozen is resumed now (never killed)
    root = tmp_path / "s"
    k, = _keys(1)
    bpid, cpid = tmp_path / "bpid", tmp_path / "cpid"
    body = f"bash -c 'sleep 401 & echo $! > {cpid}; echo $$ > {bpid}; wait'; while true; do sleep 1; done"
    p = _start(root, "watch", k, body)
    once = tmp_path / "once"
    # the real ps; on the first full-table read the middle shell exits right after the table is read
    fake = _fake_ps(tmp_path, f'case "$*" in *"-A "*) if [ ! -e {once} ]; then : > {once}; '
                              f'( sleep 0.1; kill -9 $(cat {bpid}) ) & fi;; esac')
    try:
        _wait_file(cpid)
        time.sleep(0.5)
        env = {**os.environ, "PATH": f"{fake}{os.pathsep}{os.environ.get('PATH', '')}"}
        verdict = _stop(root, "watch", k, env=env)
        assert verdict is not None and verdict[0] in ("done", "partial"), verdict
        c = int(cpid.read_text())
        time.sleep(0.5)
        st = _state(c)
        assert st == "" or "T" not in st, st                    # gone, or running: never left frozen
    finally:
        _reap(p)
        try:
            os.kill(int(cpid.read_text()), 9)
        except (OSError, ValueError):
            pass


@pytest.mark.slow
def test_what_a_term_handler_starts_during_the_grace_is_ended_too(tmp_path):
    # review round 3, item 4 (test_probe_grace_fork.py): a process that traps TERM ran on during the grace and started
    # a child there; it was never tracked, so when its parent was KILLed it ran on behind a DONE. Now what appears under
    # the tree during the grace is tracked and sent TERM, the survivors are frozen again and their new children KILLed
    # with them, and (Linux) whatever carries the command's key and was not there when the stop began is KILLed too
    root = tmp_path / "s"
    k, = _keys(1)
    mark = f"hpcb-t-grace-{k}"
    body = f"bash -c 'trap \"(exec -a {mark} sleep 300) &\" TERM; while :; do sleep 0.1; done'"
    p = _start(root, "watch", k, body)
    try:
        _wait_file(root / "sessions" / "watch" / "results" / k / "pid")
        time.sleep(0.5)
        verdict = _stop(root, "watch", k)
        time.sleep(0.5)
        assert verdict is not None and verdict[0] == _LINGERED, verdict
        assert not _pids_with(mark)
    finally:
        _reap(p)
        _kill_all(*_pids_with(mark))


@pytest.mark.skipif(not _SWEEPS, reason="the key sweep reads /proc (a login node's Linux)")
def test_a_child_whose_parent_ends_during_the_grace_is_found_by_the_key(tmp_path):
    # the escape the tree cannot see: a TERM handler starts a child and its shell ends at once — the child is reparented
    # out of every tree before any read sees it. It carries the command's key (`__hb_stopkey`): KILLed, DONE
    root = tmp_path / "s"
    k, = _keys(1)
    mark = f"hpcb-t-escape-{k}"
    body = f"bash -c 'trap \"(exec -a {mark} sleep 300) & exit 0\" TERM; while :; do sleep 0.1; done'"
    p = _start(root, "watch", k, body)
    try:
        _wait_file(root / "sessions" / "watch" / "results" / k / "pid")
        time.sleep(0.5)
        verdict = _stop(root, "watch", k)
        time.sleep(0.5)
        assert verdict is not None and verdict[0] == "done", verdict
        assert not _pids_with(mark)
    finally:
        _reap(p)
        _kill_all(*_pids_with(mark))


@pytest.mark.slow
def test_a_daemon_the_command_left_before_the_stop_is_left(tmp_path):
    # the key sweep takes only what started DURING the stop: a daemon the command detached earlier (it carries the key
    # too) is no longer the command's, and is left — as before
    root = tmp_path / "s"
    k, = _keys(1)
    mark = f"hpcb-t-daemon-{k}"
    # (a subshell's background child: reparented at once, out of the tree)
    body = f"(bash -c 'exec -a {mark} sleep 300' </dev/null >/dev/null 2>&1 &) ; while :; do sleep 0.2; done"
    p = _start(root, "watch", k, body)
    try:
        _wait_file(root / "sessions" / "watch" / "results" / k / "pid")
        time.sleep(0.8)
        assert _pids_with(mark)
        verdict = _stop(root, "watch", k)
        assert verdict is not None and verdict[0] == "done", verdict
        time.sleep(0.3)
        assert _pids_with(mark)
    finally:
        _reap(p)
        _kill_all(*_pids_with(mark))


def _fake_scheduler_client(tmp_path: Path, *, ignores_term: bool) -> Path:
    d = tmp_path / "sched"
    d.mkdir(exist_ok=True)
    f = d / "salloc"
    f.write_text("#!/bin/sh\n" + ("trap '' TERM\n" if ignores_term else "") + "sleep 300 & wait\nsleep 300\n")
    f.chmod(f.stat().st_mode | stat.S_IXUSR)
    return f


@pytest.mark.slow
@pytest.mark.parametrize("ignores_term, said", [(True, "sched-killed"), (False, "sched-termed")])
def test_a_scheduler_client_gets_longer_and_a_kill_of_it_is_said(tmp_path, monkeypatch, ignores_term, said):
    # review round 1, K4: an `salloc` / `srun` on the login node gives its allocation back on TERM — it gets a longer
    # grace, and one KILLed after it is said (its allocation may bill until the scheduler notices)
    monkeypatch.setattr(session_shell, "STOP_SCHED_GRACE_S", 2)
    root = tmp_path / "s"
    k, = _keys(1)
    client = _fake_scheduler_client(tmp_path, ignores_term=ignores_term)
    p = _start(root, "watch", k, f"{client} --pty bash")
    try:
        _wait_file(root / "sessions" / "watch" / "results" / k / "pid")
        time.sleep(0.5)
        verdict = _stop(root, "watch", k)
        # (one that ignored TERM outlived it: PARTIAL off Linux, the suffix carried there too)
        assert verdict is not None and verdict[0] == (_LINGERED if ignores_term else "done"), verdict
        assert verdict[1].endswith(said), verdict
        assert p.wait(timeout=15) != 0
        time.sleep(0.3)
        assert not _pids_with(str(client))
    finally:
        _reap(p)


def test_stoppable_needs_a_key_and_the_key_is_checked():
    s = session_shell.Session("watch", "/tmp/x")
    with pytest.raises(ValueError):
        session_shell.wrap("true", s, stoppable=True)
    with pytest.raises(ValueError):
        session_shell.stop_command(s, "../etc")
    assert session_shell.stop_verdict("noise\nHPCB_STOP QUEUED\n") == ("queued", "")
    assert session_shell.stop_verdict("HPCB_STOP DONE 4\n") == ("done", "4")
    assert session_shell.stop_verdict("no verdict here") is None
    # an ordinary command (no stop asked) carries none of it
    assert "/stop ]" not in session_shell.wrap("true", s, result_key="0b0b0b0b0b0b0b0b")


# ---- the server: what is sent, and what every later answer says --------------------------------------------------------

def _blocking_app(*, timeout: float = 5.0):
    f = FakeFacility()
    f.workers = 1
    app = AppCtx(facility=f, profile=Profile(), state=EndpointState(endpoint_id="fake-eid"))
    runner = _BlockingRunner("fake-eid", _Res(0, "ok", ""), timeout=timeout)
    app.runner_factory = lambda eid, user_endpoint_config=None, **_kw: runner
    return app, runner


async def _cancel_mid_wait(app, rt, work):
    call = asyncio.ensure_future(server._heartbeat(_Ctx(), work, "run_shell"))
    await _until(lambda: rt.inflight == 1)
    call.cancel()
    with pytest.raises(asyncio.CancelledError):
        await call


async def test_a_cancelled_login_call_sends_the_stop_of_that_command_only():
    app, runner = _blocking_app()
    try:
        login = _shape_runtime(app, "login")
        await _cancel_mid_wait(app, login, _run_shell(app, "make -j8", session_id="build", shape="login",
                                                      agent_call=True))
        (tid, handle), = app.tasks.items()
        assert handle.stop == "sending"
        await _until(lambda: len(runner.commands) == 2)
        sent, stop = runner.commands
        key = sent.split("/results/", 1)[1].split("\n", 1)[0]
        assert "/stop ]" in sent and f"results/{key}/pid" in sent           # the command was stoppable…
        assert f"sessions/{server._CONTROL_SESSION}" in stop                  # …and its stop is hpc-bridge's own
        # the stop names that key in that session, nothing wider (it travels base64-encoded in the wrapper)
        import base64
        import re
        b64 = re.search(r"printf %s '?([A-Za-z0-9+/=]+)'? \| base64 -d", stop).group(1)
        script = base64.b64decode(b64).decode()
        assert f"sessions/build'/results/{key}" in script or f"sessions/build/results/{key}" in script
        # a second agent command in that session meanwhile: refused, saying what is happening to the first
        busy = await _run_shell(app, "ls", session_id="build", shape="login", agent_call=True)
        assert busy.phase == "failed" and tid in busy.notice and "hpc-bridge is stopping it" in busy.notice
        runner.futures[1].set_result(_Res(0, "HPCB_STOP DONE 3\n", ""))
        await _until(lambda: handle.stop == "stopped")
        polled = await _poll_task(app, tid)
        assert polled.phase == "running" and "hpc-bridge stopped it" in polled.notice and "NOT cut" not in polled.notice
        runner.futures[0].set_result(_Res(-9, "", ""))
        done = await _poll_task(app, tid)
        assert done.phase == "complete" and "hpc-bridge stopped it" in done.notice
    finally:
        runner.settle()


@pytest.mark.parametrize("said, state", [("HPCB_STOP QUEUED\n", "queued"), ("HPCB_STOP ENDED\n", "ended"),
                                         ("HPCB_STOP GONE\n", "gone"),
                                         ("HPCB_STOP GONE replaced\n", "gone: replaced"),
                                         ("HPCB_STOP DONE 2 sched-killed\n", "stopped: sched-killed"),
                                         ("HPCB_STOP PARTIAL 3\n", "partial"),
                                         ("HPCB_STOP FAILED cannot write its stop marker\n",
                                          "failed: cannot write its stop marker"),
                                         ("", "unknown")])
async def test_each_stop_verdict_is_said_as_the_stop_said_it(said, state):
    app, runner = _blocking_app()
    try:
        login = _shape_runtime(app, "login")
        await _cancel_mid_wait(app, login, _run_shell(app, "sleep 99", shape="login", agent_call=True))
        (tid, handle), = app.tasks.items()
        await _until(lambda: len(runner.commands) == 2)
        runner.futures[1].set_result(_Res(0, said, ""))
        await _until(lambda: handle.stop not in (None, "sending"))
        assert handle.stop.startswith(state), handle.stop
        polled = await _poll_task(app, tid)
        assert "client cancelled" in polled.notice
        if state in ("unknown",):
            assert "could not stop it" in polled.notice and "may still be running" in polled.notice
    finally:
        runner.settle()


async def test_a_stop_that_outlives_its_sync_wait_is_waited_for(monkeypatch):
    # a login node under load: the stop's own task outlives its sync-wait — its verdict is polled for within the stop's
    # bound, never lost as "unknown" while it still runs. The ratios are the product's (review round 3 of #386, item
    # 1): the login runner's sync-wait (120 s) is LONGER than the stop's bound (60 s) — round 2's test had it shorter,
    # and its poll never ran with the defaults. Here 6 s and 3 s; the stop's own sync-wait is a third of its bound
    monkeypatch.setattr("hpc_bridge.commands.STOP_WAIT_S", 3.0)
    app, runner = _blocking_app(timeout=6.0)
    try:
        login = _shape_runtime(app, "login")
        await _cancel_mid_wait(app, login, _run_shell(app, "sleep 99", shape="login", agent_call=True))
        (_tid, handle), = app.tasks.items()
        await _until(lambda: len(runner.commands) == 2)
        await asyncio.sleep(1.4)                      # past the stop's own sync-wait (1 s), inside its bound (3 s)
        assert handle.stop == "sending"
        assert any(h.session_id == server._CONTROL_SESSION for h in app.tasks.values())   # a poll handle now
        runner.futures[1].set_result(_Res(0, "HPCB_STOP DONE 1\n", ""))
        await _until(lambda: handle.stop == "stopped", timeout=5.0)
        assert not any(h.session_id == server._CONTROL_SESSION for h in app.tasks.values())   # claimed by the poll
    finally:
        runner.settle()


async def test_a_stop_with_no_verdict_within_its_bound_is_said_unknown(monkeypatch):
    monkeypatch.setattr("hpc_bridge.commands.STOP_WAIT_S", 1.5)
    app, runner = _blocking_app(timeout=6.0)
    try:
        login = _shape_runtime(app, "login")
        await _cancel_mid_wait(app, login, _run_shell(app, "sleep 99", shape="login", agent_call=True))
        (_tid, handle), = app.tasks.items()
        await _until(lambda: handle.stop not in (None, "sending"), timeout=10.0)
        assert handle.stop.startswith("unknown")
    finally:
        runner.settle()


async def test_a_cancelled_compute_call_is_not_stopped():
    # on a facility endpoint's block the command still runs on (#175): the login shape's stops with its call, and so does
    # one on a block that is a job of hpc-bridge's own (tests/test_session_block.py, esc_mid_call)
    app, runner = _blocking_app()
    rt = _shape_runtime(app, "compute")
    rt.spend_confirmed = True
    try:
        await _cancel_mid_wait(app, rt, _run_shell(app, "python train.py", shape="compute", agent_call=True))
        (tid, handle), = app.tasks.items()
        await asyncio.sleep(0.2)
        assert handle.stop is None and len(runner.commands) == 1
        assert "/stop ]" not in runner.commands[0]
        polled = await _poll_task(app, tid)
        assert "cancelling a call does not stop its command" in polled.notice
    finally:
        runner.settle()


async def test_the_stop_never_brings_up_a_login_shape_or_goes_to_another_endpoint():
    app, runner = _blocking_app()
    try:
        login = _shape_runtime(app, "login")
        await _cancel_mid_wait(app, login, _run_shell(app, "sleep 99", shape="login", agent_call=True))
        (_tid, handle), = app.tasks.items()
        # (the stop raced the bind: here the endpoint changed before it was sent)
        handle.stop = None
        app.state = EndpointState(endpoint_id="another-eid")
        n = len(runner.commands)
        await server._stop_cancelled(app, handle, "default", "0c0c0c0c0c0c0c0c")
        assert handle.stop.startswith("unsent:") and "no longer bound" in handle.stop
        # …and with its endpoint still bound but the login shape gone cold: never brought up for a stop
        app.state = EndpointState(endpoint_id="fake-eid")
        login.block.warm_confirmed_at = None
        await server._stop_cancelled(app, handle, "default", "0c0c0c0c0c0c0c0c")
        assert handle.stop.startswith("unsent:") and "never brings it up" in handle.stop
        assert len(runner.commands) == n and runner.canaries == 1
    finally:
        runner.settle()
