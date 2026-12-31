"""The server's background tasks and their one owner (hpc_bridge.reconciler)."""
from __future__ import annotations

import ast
import asyncio
import contextvars
from pathlib import Path

import pytest

import hpc_bridge
from hpc_bridge import commands, work_queue
from hpc_bridge.context import TaskHandle
from hpc_bridge.pool_backend import Queue
from hpc_bridge.reconciler import Reconciler
from tests.support.runners import _PendingFuture
from tests.support.sessions import _facilities

SRC = Path(hpc_bridge.__file__).parent

# Who may start an asyncio task without the reconciler, and why:
OWN_TASKS = {
    "reconciler.py": "the owner itself",
    "server.py": "_heartbeat awaits the tool call it runs, and cancels it with the call",
    "counterpart.py": "the node program: it runs on a compute node, not in the server",
    "exchange.py": "a client made or closed behind the calls that use it: `close` waits for them all (Core.close's last)",
}


async def _forever() -> None:
    await asyncio.Event().wait()


async def test_a_task_is_kept_until_it_ends():
    r, gate = Reconciler(), asyncio.Event()
    task = r.start("read", gate.wait(), key="ep-1")
    assert r.running() == r.running("read") == r.running("read", "ep-1") == [task]
    assert r.running("read", "ep-2") == r.running("write") == []
    gate.set()
    await task
    await asyncio.sleep(0)
    assert r.running() == []


async def test_what_a_standing_loop_starts_is_a_part_of_it():
    """Else a loop that starts a short task now and then would look like work to stay for, again and again."""
    r = Reconciler()

    async def loop() -> None:
        r.start("its read", _forever())
        # (a task of its own: Python 3.11's `wait_for` makes one too)
        await asyncio.gather(asyncio.wait_for(starts("its write"), 5), starts("its look", contextvars.copy_context()))
        await _forever()

    async def starts(kind: str, context: contextvars.Context | None = None) -> None:
        r.start(kind, _forever(), context=context)

    r.start("loop", loop(), standing=True)
    work = r.start("teardown", starts("a stop"))
    await asyncio.sleep(0.05)
    assert len(r.running()) == 5 and work.done()
    assert r.finite() == ["a stop"]   # what a piece of work starts is work, and so is what this test starts:
    r.start("batch", _forever())
    assert r.finite() == ["a stop", "batch"]
    await r.close()


async def test_closing_ends_every_task_and_starts_no_more():
    r = Reconciler()
    tasks = [r.start("loop", _forever(), key=str(i)) for i in range(3)]
    await r.close()
    assert all(t.cancelled() for t in tasks) and r.running() == []
    with pytest.raises(RuntimeError):
        r.start("loop", _forever())


async def test_closing_never_waits_for_a_task_that_will_not_end():
    r, release = Reconciler(), asyncio.Event()

    async def stubborn() -> None:
        while not release.is_set():
            try:
                await release.wait()
            except asyncio.CancelledError:
                continue

    task = r.start("loop", stubborn())
    await asyncio.sleep(0)
    await asyncio.wait_for(r.close(wait_s=0.05), 2.0)
    assert not task.done()
    release.set()
    await task


async def test_a_failure_nobody_waits_for_is_logged(capsys):
    async def fails() -> None:
        raise OSError("disk full")

    r = Reconciler()
    await asyncio.wait({r.start("write", fails(), key="ep-1"), r.start("install", fails(), key="ep-2", awaited=True)})
    await asyncio.sleep(0)
    said = capsys.readouterr().err
    assert "write of ep-1" in said and "ep-2" not in said


def test_with_no_running_loop_nothing_is_started():
    with pytest.raises(RuntimeError):
        Reconciler().start("loop", _forever())


async def test_work_left_undone_at_the_shutdown_never_fails_the_call_that_wanted_it(monkeypatch):
    """A call that ends while the server does — cancelled on its way out above all — keeps its own answer: what it would
    have started is not started, and says so where it is said at all."""
    session, _bound = _facilities("anvil")
    app = session.app
    app.tasks["login-1"] = TaskHandle(future=_PendingFuture(), shape="login", session_id="default", command="sleep 60",
                                      submitted_at=0.0, ceiling_s=60.0, client_cancelled=True)
    monkeypatch.setattr(commands, "_footprint_eligible", lambda _app: "ep-anvil")
    await app.reconciler.close()
    assert app.reconciler.start_or_none("loop", _forever()) is None
    commands._start_stop(app, "login-1", "default", "k")
    assert app.tasks["login-1"].stop.startswith("unsent: ") and app.tasks["login-1"].stop_task is None
    commands._footprint_soon(app)
    assert app.footprint_task is None
    app.batch_autoloop, run = True, Queue("b-1", backend=object())
    work_queue._start_loop(app, run)
    assert run.loop is None


def test_only_the_reconciler_starts_background_tasks():
    """RATCHET: a task started elsewhere is one the shutdown does not end."""
    found = {str(p.relative_to(SRC)) for p in SRC.rglob("*.py") for n in ast.walk(ast.parse(p.read_text()))
             if isinstance(n, ast.Call) and getattr(n.func, "attr", getattr(n.func, "id", None))
             in ("create_task", "ensure_future")}
    assert found == set(OWN_TASKS)
