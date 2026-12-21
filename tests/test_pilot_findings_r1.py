"""Review round 1 of #386 after the merge with main (at 434b7d12): four confirmed issues, each reproduced red first.

1. The stop's verdict was lost when the command's own result was read first. The stop KILLs the command's wrapper as its
   last step and prints its verdict after, so the result comes back first; the answer that claimed it said only
   "hpc-bridge is stopping it" — never "an allocation it held may bill" (a KILLed salloc) nor PARTIAL. Now the claim
   waits for the verdict, within the stop's own bound (server._stop_verdict_first).
2. (Linux: the key sweep.) What a daemon the command detached BEFORE the stop started during it inherits the command's
   key and was KILLed by the sweep. A daemon is left; now what descends from one is left too.
3. A process that `exec`s in its TERM handler (same pid, another command line) read as gone: never KILLed, and the
   stop said DONE while it ran on. A process is now tracked by pid and start time, so it is still itself.
4. A footprint not read was said "Hpc-bridge's own processes…": hpc-bridge stays lower-case.

The stop-script cases (2, 3) need nothing but the standard library and `hpc_bridge.session_shell`, so they also run as a
script in a bare Linux container (no pytest there), e.g. the fake cluster's own image:
  docker run --rm --user 1000:1000 -e HOME=/tmp -v <worktree>/src:/src:ro -e PYTHONPATH=/src \
    -v <worktree>/tests:/w:ro --entrypoint python3 hpcb-fake:latest /w/test_pilot_findings_r1.py
"""
from __future__ import annotations

import asyncio
import inspect
import os
import secrets
import stat
import subprocess
import sys
import tempfile
import time
from pathlib import Path

from hpc_bridge import session_shell

try:
    import pytest
except ImportError:   # (run as a script in a bare Linux container: the stop-script cases only)
    pytest = None  # type: ignore[assignment]

if pytest is not None:
    pytestmark = pytest.mark.skipif(sys.platform == "win32", reason="the login node is a POSIX shell")

# Where /proc is (every login node's Linux) the stop sweeps by the command's key; elsewhere a stop whose processes
# outlived the TERM says PARTIAL where Linux says DONE
_SWEEPS = Path("/proc/self/environ").exists()
_LINGERED = "done" if _SWEEPS else "partial"


def _linux_only(fn):
    return pytest.mark.skipif(not _SWEEPS, reason="the key sweep reads /proc")(fn) if pytest is not None else fn


# ---- the stop script, on real processes (a wrapper as a worker starts it, in this process's own group) ---------------

def _keys(n: int) -> list[str]:
    return [secrets.token_hex(8) for _ in range(n)]


def _start(root: Path, session_id: str, key: str, body: str) -> subprocess.Popen:
    s = session_shell.Session(session_id, str(root))
    return subprocess.Popen(session_shell.wrap(body, s, result_key=key, stoppable=True), shell=True,  # noqa: S602
                            executable="/bin/bash", stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


def _stop(root: Path, session_id: str, key: str, env: dict | None = None) -> tuple[str, str] | None:
    p = subprocess.run(["/bin/bash", "-c", session_shell.stop_command(session_shell.Session(session_id, str(root)),
                                                                    key)],
                       capture_output=True, text=True, timeout=60, env=env)
    return session_shell.stop_verdict(p.stdout)


def _wait_file(path: Path, timeout: float = 10.0) -> None:
    t0 = time.monotonic()
    while not path.exists():
        assert time.monotonic() - t0 < timeout, f"{path} never appeared"
        time.sleep(0.05)


def _pids_with(text: str) -> list[int]:
    out = subprocess.run(["ps", "-A", "-ww", "-o", "pid=", "-o", "args="], capture_output=True, text=True).stdout
    return [int(ln.split(None, 1)[0]) for ln in out.splitlines() if text in ln and "ps -A" not in ln]


def _kill(*pids: int) -> None:
    for pid in pids:
        try:
            os.kill(pid, 9)
        except OSError:
            pass


def _reap(p: subprocess.Popen) -> None:
    """The wrapper and its tree, whatever the test did (a failed assertion may leave them)."""
    if p.poll() is None:
        table = subprocess.run(["ps", "-A", "-o", "pid=", "-o", "ppid="], capture_output=True, text=True).stdout
        kids: dict[int, list[int]] = {}
        for ln in table.splitlines():
            a, b = ln.split()
            kids.setdefault(int(b), []).append(int(a))
        todo, seen = [p.pid], []
        while todo:
            x = todo.pop()
            seen.append(x)
            todo.extend(kids.get(x, []))
        _kill(*seen)
    p.wait()


def _fake_ps(tmp: Path, body: str) -> Path:
    """A `ps` of our own in tmp — a wrapper file that runs `body`, then the real ps (never a link to it)."""
    real = subprocess.run(["/bin/sh", "-c", "command -v ps"], capture_output=True, text=True).stdout.strip()
    assert real and not real.startswith(str(tmp))
    d = tmp / "fakebin"
    d.mkdir(exist_ok=True)
    f = d / "ps"
    assert not f.is_symlink()
    f.write_text(f"#!/bin/sh\n{body}\nexec {real} \"$@\"\n")
    f.chmod(f.stat().st_mode | stat.S_IXUSR)
    return d


@pytest.mark.slow
def test_a_process_that_execs_in_its_term_handler_is_still_itself_and_ended(tmp_path: Path) -> None:
    # item 3: the grace tracked pid AND command line, so an exec in a TERM handler read as "gone" — never KILLed, and
    # the stop said DONE while it ran on (Linux too: its pid was there at t0, so the key sweep skipped it). Same pid,
    # same start time: still the process tracked, KILLed after the grace
    root = tmp_path / "s"
    k, = _keys(1)
    mark = f"hpcb-r1-renamed-{k}"
    p = _start(root, "watch", k, f"bash -c 'trap \"exec -a {mark} sleep 300\" TERM; while :; do sleep 0.1; done'")
    try:
        _wait_file(root / "sessions" / "watch" / "results" / k / "pid")
        time.sleep(0.5)
        verdict = _stop(root, "watch", k)
        time.sleep(0.5)
        assert not _pids_with(mark), (verdict, _pids_with(mark))
        # it outlived the TERM, as itself: KILLed after the grace (off Linux, a lingering stop says PARTIAL)
        assert verdict is not None and verdict[0] == _LINGERED, verdict
    finally:
        _reap(p)
        _kill(*_pids_with(mark))


@_linux_only
def test_what_a_daemon_left_before_the_stop_starts_during_it_is_left_too(tmp_path: Path) -> None:
    # item 2: a daemon the command detached before the stop is left (test_a_daemon_the_command_left_before_the_stop_
    # is_left) — but a child it started while the stop ran inherited the command's key, was not there at t0, and the
    # sweep KILLed it. A fake `ps` (a wrapper) wakes the daemon on the stop's 2nd table read, after t0 was taken
    root = tmp_path / "s"
    k, = _keys(1)
    trigger, codes, mark = tmp_path / "trigger", tmp_path / "codes", f"hpcb-r1-daemon-child-{k}"
    daemon = (f'while [ ! -e {trigger} ]; do sleep 0.02; done; (exec -a {mark} sleep 30) & wait $!; '
              f'echo "$?" > {codes}')
    p = _start(root, "watch", k, f"(bash -c '{daemon}' </dev/null >/dev/null 2>&1 &) ; while :; do sleep 0.2; done")
    count = tmp_path / "table-reads"
    fake = _fake_ps(tmp_path, f'case "$*" in *"-A "*) n=$(cat {count} 2>/dev/null || echo 0); n=$((n+1)); '
                              f'echo $n > {count}; [ $n -eq 2 ] && : > {trigger};; esac')
    try:
        _wait_file(root / "sessions" / "watch" / "results" / k / "pid")
        time.sleep(0.5)
        env = {**os.environ, "PATH": f"{fake}{os.pathsep}{os.environ.get('PATH', '')}"}
        verdict = _stop(root, "watch", k, env=env)
        assert trigger.exists()                                 # the daemon's child started during the stop
        _wait_file(tmp_path / "s" / "sessions" / "watch" / "results" / k / "rc")
        time.sleep(0.5)
        assert verdict is not None and verdict[0] == "done", verdict
        # the daemon's child runs on (or ended by itself): never KILLed (137)
        assert _pids_with(mark) or (codes.exists() and codes.read_text().strip() != "137"), (
            codes.read_text() if codes.exists() else "neither running nor ended")
        assert p.wait(timeout=10) != 0                           # the command itself was stopped
    finally:
        _reap(p)
        _kill(*_pids_with(mark), *_pids_with(str(trigger)))


@_linux_only
def test_what_the_command_leaves_running_during_the_stop_is_still_ended(tmp_path: Path) -> None:
    # …while what the command's own TERM handler leaves behind (reparented out of every tree) is still KILLed — with a
    # daemon of the command's beside it, so the sweep reads ancestry: the daemon is left, the escape is not
    root = tmp_path / "s"
    k, = _keys(1)
    dmark, emark = f"hpcb-r1-daemon-{k}", f"hpcb-r1-escape-{k}"
    body = (f"(bash -c 'exec -a {dmark} sleep 300' </dev/null >/dev/null 2>&1 &) ; "
            f"bash -c 'trap \"(exec -a {emark} sleep 300) & exit 0\" TERM; while :; do sleep 0.1; done'")
    p = _start(root, "watch", k, body)
    try:
        _wait_file(root / "sessions" / "watch" / "results" / k / "pid")
        time.sleep(0.8)
        assert _pids_with(dmark)
        verdict = _stop(root, "watch", k)
        time.sleep(0.5)
        assert verdict is not None and verdict[0] == "done", verdict
        assert not _pids_with(emark)          # the command's own escape: KILLed
        assert _pids_with(dmark)              # the daemon it had left before the stop: left
    finally:
        _reap(p)
        _kill(*_pids_with(dmark), *_pids_with(emark))


# ---- the server: the verdict reaches the answer that claims the result (item 1), and the words (item 4) -------------

def _server():
    """The server-side pieces (imported here: the stop-script cases above run where none of it is installed)."""
    from types import SimpleNamespace

    from hpc_bridge import server
    from tests import test_login_stop_on_cancel as stops
    from tests.test_server import _Res
    return SimpleNamespace(server=server, stops=stops, Res=_Res)


_VERDICTS = [("HPCB_STOP DONE 2 sched-killed\n", "may bill"), ("HPCB_STOP PARTIAL 3\n", "may still be running")]


async def _cancelled_login_call(s, command: str):
    app, runner = s.stops._blocking_app()
    login = s.server._shape_runtime(app, "login")
    await s.stops._cancel_mid_wait(app, login, s.server._run_shell(app, command, session_id="w", shape="login",
                                                                   agent_call=True))
    (tid, _handle), = app.tasks.items()
    await s.stops._until(lambda: len(runner.commands) == 2)     # the command, then its stop
    return app, runner, tid


if pytest is not None:
    @pytest.mark.parametrize("said, words", _VERDICTS)
    async def test_the_answer_that_claims_the_result_says_what_the_stop_did(said, words):
        s = _server()
        app, runner, tid = await _cancelled_login_call(s, "salloc -N1 srun sleep 600")
        try:
            # the order the real stop makes: its KILL of the wrapper ends the command, whose result comes back first…
            runner.futures[0].set_result(s.Res(-9, "", ""))
            poll = asyncio.ensure_future(s.server._poll_task(app, tid))
            await asyncio.sleep(0.3)
            # …and its verdict, printed after that KILL, after it
            runner.futures[1].set_result(s.Res(0, said, ""))
            done = await asyncio.wait_for(poll, 10.0)
            assert done.phase == "complete" and words in (done.notice or ""), done.notice
            assert "hpc-bridge is stopping it" not in (done.notice or "")
        finally:
            runner.settle()

    @pytest.mark.slow
    async def test_a_stop_that_never_answers_holds_the_claim_no_longer_than_its_own_bound(monkeypatch):
        s = _server()
        monkeypatch.setattr(s.server, "STOP_WAIT_S", 1.5)
        app, runner, tid = await _cancelled_login_call(s, "sleep 600")
        try:
            runner.futures[0].set_result(s.Res(-9, "", ""))
            t0 = time.monotonic()
            done = await asyncio.wait_for(s.server._poll_task(app, tid), 20.0)
            assert time.monotonic() - t0 < 10.0
            # the stop's own word when none came back: never "stopping it" on the answer that is the task's last
            assert done.phase == "complete" and "could not stop it" in (done.notice or ""), done.notice
        finally:
            runner.settle()

    @pytest.mark.slow
    async def test_a_poll_with_a_wait_returns_the_verdict_with_the_result(tmp_path, monkeypatch):
        # the same with real processes: a scheduler client that ignores TERM, Esc, then the agent polls the task it was
        # told about with a wait — which the KILL used to end before the verdict came back
        s = _server()
        monkeypatch.setattr(session_shell, "STOP_SCHED_GRACE_S", 2)
        app, made = s.stops._login_app(tmp_path)
        marker = tmp_path / "started"
        client = s.stops._fake_scheduler_client(tmp_path, ignores_term=True)
        try:
            await s.stops._cancel_running(app, s.server._run_shell(app, f"touch {marker}; {client} --pty bash",
                                                                   session_id="w", shape="login", agent_call=True),
                                          marker)
            (tid, _handle), = app.tasks.items()
            out = await s.server._poll_task(app, tid, wait=30.0)
            assert out.phase == "complete" and "may bill" in (out.notice or ""), out.notice
        finally:
            for r in made:
                r.shutdown()

    async def test_a_footprint_not_read_keeps_hpc_bridge_lower_case():
        # item 4: "Hpc-bridge's own processes on the login node: not read just now"
        s = _server()
        from tests.test_login_footprint import _app, _warm
        app, _runner = _app()
        await _warm(app)
        st = await s.server._status(app)
        assert "hpc-bridge's own processes on the login node: not read just now" in (st.notice or ""), st.notice
        assert "Hpc-bridge" not in (st.notice or "")
        if app.footprint_task is not None:
            await app.footprint_task


if __name__ == "__main__":   # a bare container: the stop-script cases, each in a fresh temp dir
    failed = 0
    for name, fn in sorted(globals().items()):
        if name.startswith("test_") and callable(fn) and not inspect.iscoroutinefunction(fn):
            if not _SWEEPS and name.startswith("test_what_"):
                print(f"SKIP {name} (no /proc)")
                continue
            try:
                fn(Path(tempfile.mkdtemp()))
                print(f"PASS {name}")
            except AssertionError as e:
                failed += 1
                print(f"FAIL {name}: {e}")
    sys.exit(1 if failed else 0)
