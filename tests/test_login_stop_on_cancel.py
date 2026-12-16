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
from tests.test_cancel_stop_honesty import _BlockingRunner, _Ctx, _until
from tests.test_server import _FakeRunner, _Res

pytestmark = pytest.mark.skipif(sys.platform == "win32", reason="the login node is a POSIX shell")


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


def _login_app(tmp_path: Path, *, timeout: float = 8.0) -> tuple[AppCtx, list[_BashPool]]:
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
    loop = f"touch {marker}; while true; do echo watching; sleep 1; done"   # the loop runs in the wrapper's own shell
    try:
        await _cancel_running(app, _run_shell(app, loop, session_id="watch", shape="login", agent_call=True), marker)
        (tid, handle), = app.tasks.items()
        assert handle.client_cancelled and handle.shape == "login"
        wrapper = f"/results/{_key_of(made[0].commands[0])}/"
        assert _pids_with(wrapper)
        # the cancel the user asked for: it runs at once, never behind the cancelled loop
        t0 = time.monotonic()
        out = await _run_shell(app, "echo scancel-landed", session_id="cancel", shape="login", agent_call=True)
        assert out.phase == "complete" and out.stdout.strip() == "scancel-landed", out
        assert time.monotonic() - t0 < 6.0
        # the loop was stopped by hpc-bridge's own stop, which said so
        await _until(lambda: handle.stop not in (None, "sending"), timeout=20.0)
        assert handle.stop == "stopped", handle.stop
        await _until(lambda: not _pids_with(wrapper), timeout=10.0)
        assert any(f"sessions/{server._CONTROL_SESSION}" in c for c in made[0].commands)
        done = await _poll_task(app, tid, wait=10.0)
        assert done.phase == "complete" and done.exit_code != 0
        assert "client cancelled" in done.notice and "hpc-bridge stopped it" in done.notice
        rc = Path(app.scratch_root, "sessions", "watch", "results")
        assert [p.read_text().strip() for p in rc.glob("*/rc")] == ["143"]
        # the session is free again, its cwd and env as they were before the stopped command
        again = await _run_shell(app, "echo free", session_id="watch", shape="login", agent_call=True)
        assert again.phase == "complete" and again.stdout.strip() == "free"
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
            _stop(*p.hb)
        if p.poll() is None:
            p.kill()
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
        for planted in (victim.pid, 1):
            (d / "pid").write_text(f"{planted}\n")
            (d / "stop").unlink(missing_ok=True)
            assert _stop(root, "watch", k) == ("gone", "")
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
        assert _stop(root, "watch", k, env=env) == ("gone", "")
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


def test_the_stop_survives_a_term_ignoring_child(tmp_path):
    root = tmp_path / "s"
    k, = _keys(1)
    target = _start(root, "watch", k, f"bash -c \"trap '' TERM; sleep 404; : hpcb-t-stubborn-{k}\"")
    try:
        _wait_file(root / "sessions" / "watch" / "results" / k / "pid")
        time.sleep(0.5)
        assert _stop(root, "watch", k)[0] == "done"
        assert target.wait(timeout=15) != 0
        time.sleep(0.3)
        assert not _pids_with(f"hpcb-t-stubborn-{k}")
    finally:
        _reap(target)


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


async def test_a_cancelled_compute_call_is_not_stopped():
    # a billed block's command still runs on (#175, esc_mid_call): only the login shape's stops with its call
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
