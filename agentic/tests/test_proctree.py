"""Hermetic: the operator's process tree is stopped — and gone — before the harness tears down (proctree, run.py's exit
path, the CLI operators' turns). A process that would "re-provision" after the teardown stands in for the operator."""
from __future__ import annotations

import asyncio
import os
import signal
import subprocess
import time
from pathlib import Path

from agentic.harness.operators import proctree
from agentic.tests._support import _alive, _spawn_operator

HERE = Path(__file__).resolve().parent


def test_stop_tree_stops_the_operator_and_its_server_and_waits(tmp_path):
    op, server, marker = _spawn_operator(tmp_path)
    try:
        assert {op.pid, server} <= set(proctree.descendants())
        found, left = proctree.stop_tree(grace_s=5, kill_s=2)
        assert {op.pid, server} <= set(found) and left == []
        assert not _alive(op.pid) and not _alive(server)          # gone when stop_tree returns, not "signalled"
        time.sleep(3)
        assert not marker.exists()                                # the server never got to re-provision
    finally:
        for p in (op.pid, server):
            try:
                os.kill(p, 9)
            except ProcessLookupError:
                pass
        op.wait()


def test_a_cancelled_cli_turn_takes_its_whole_process_group_down(tmp_path):
    # the CLI operators (Codex, Pi, Hermes-latest) ran in a worker thread: a cancelled turn kept going, and its MCP
    # server's next call re-provisioned the endpoint after the teardown. Now the turn is its own process group,
    # terminated and waited for on cancellation.
    from agentic.harness.operators import cli_runner

    pidfile = tmp_path / "grandchild.pid"
    argv = ["bash", "-c", f"sleep 60 & echo $! > {pidfile}; wait"]

    async def go():
        task = asyncio.create_task(cli_runner.run_turn_process(argv, cwd=str(tmp_path), env=dict(os.environ),
                                                               timeout_s=120))
        t0 = time.monotonic()
        while not (pidfile.exists() and pidfile.read_text().strip()) and time.monotonic() - t0 < 10:
            await asyncio.sleep(0.05)
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            return "cancelled"
        return "finished"

    assert asyncio.run(go()) == "cancelled"
    grandchild = int(pidfile.read_text())
    t0 = time.monotonic()
    while _alive(grandchild) and time.monotonic() - t0 < 5:
        time.sleep(0.05)
    assert not _alive(grandchild)


def test_a_cli_turn_that_times_out_is_stopped_with_its_group(tmp_path):
    from agentic.harness.operators import cli_runner

    pidfile = tmp_path / "grandchild.pid"
    argv = ["bash", "-c", f"sleep 60 & echo $! > {pidfile}; wait"]
    rc, _out, err = asyncio.run(cli_runner.run_turn_process(argv, cwd=str(tmp_path), env=dict(os.environ), timeout_s=1))
    assert rc == 124 and "timed out" in err
    t0 = time.monotonic()
    while _alive(int(pidfile.read_text())) and time.monotonic() - t0 < 5:
        time.sleep(0.05)
    assert not _alive(int(pidfile.read_text()))


def test_a_timed_out_cli_turn_keeps_what_it_printed(tmp_path):
    # Pi's calls live only in its stdout events: a turn cut off at the deadline used to lose them all, so a run that had
    # acted read as one with no tool call (review of the INFRA verdict, F4)
    from agentic.harness.operators import cli_runner

    argv = ["bash", "-c", 'echo \'{"type": "tool_execution_start", "toolName": "bash"}\'; echo warn >&2; sleep 60']
    rc, out, err = asyncio.run(cli_runner.run_turn_process(argv, cwd=str(tmp_path), env=dict(os.environ), timeout_s=1))
    assert rc == 124 and '"tool_execution_start"' in out
    assert err.splitlines() == ["warn", "timed out after 1 s"]


def test_a_group_has_ended_when_only_its_dead_are_left_in_it():
    group = subprocess.Popen(["sh", "-c", "sleep 60 & echo up; exec sleep 60"], start_new_session=True,
                             stdout=subprocess.PIPE)
    try:
        assert group.stdout.readline() == b"up\n"
        assert not proctree.group_ended(group.pid)
        os.kill(group.pid, signal.SIGKILL)
        assert not proctree.group_ended(group.pid)   # its first process is dead, and what that one started goes on
    finally:
        proctree.kill_group(group.pid, grace_s=0.1)
    end = time.monotonic() + 30
    while not proctree.group_ended(group.pid):       # nobody has waited for the first one yet
        assert time.monotonic() < end
        time.sleep(0.02)
    group.wait()
    assert proctree.group_ended(group.pid)


def test_kill_group_takes_eperm_from_an_all_exited_group_as_gone(monkeypatch):
    # macOS answers the liveness probe with EPERM once every member of the group has exited but is not reaped yet: that
    # escaped kill_group and failed a timed-out turn (about 1 run in 25 of the test above, 2026-10-16)
    sent = []

    def killpg(pid, sig):
        sent.append(sig)
        if sig == 0:
            raise PermissionError(1, "Operation not permitted")

    monkeypatch.setattr(proctree.os, "killpg", killpg)
    proctree.kill_group(12345, grace_s=5)
    assert sent == [proctree.signal.SIGTERM, 0, proctree.signal.SIGKILL]
