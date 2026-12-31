"""The server's background work, owned in one place.

What it is: hpc-bridge does some of its work after a tool call has answered — the swarms' and batches' loops, the
stewards' credential rotation, the telemetry reads, a catch-up at a connect, the writes of the sent-check record, a
teardown on a slow login node. Each is an asyncio task, and every one is started here (`Reconciler.start`), so none is
lost to the garbage collector, none fails unseen, and all of them end with the server (`Reconciler.close`).

How it works: a task has a `kind` (what it does, in plain words) and may have a `key` (what it does it for: an endpoint
id, a batch id). The module that starts one still decides when it is needed and what it means that it ended; this one
only keeps it. tests/test_reconciler.py holds that no other module starts a task of its own. A task that goes on for
as long as the server does, or as there is something to look after, is started `standing`: it is no work of its own that
the server's end would cut short (`finite`), which is what a daemon with no client left asks before it ends
(`Core.obligations`, which counts what such a task looks after).
"""
from __future__ import annotations

import asyncio
import contextvars
import math
import sys
import time
from collections.abc import Coroutine
from typing import Any, TypeVar

_T = TypeVar("_T")

CLOSE_S = 5.0   # what the server's shutdown waits for its cancelled tasks to unwind, at most

# Whether what runs now is a task started `standing`, or was started by one, however deep (the context goes along).
_IN_STANDING: contextvars.ContextVar[bool] = contextvars.ContextVar("hpcb_in_standing", default=False)


class Reconciler:
    """The background tasks of one server session."""

    def __init__(self) -> None:
        self._tasks: dict[asyncio.Task[Any], tuple[str, str]] = {}   # each task -> its kind and key
        self._standing: set[asyncio.Task[Any]] = set()
        self._began: dict[asyncio.Task[Any], float] = {}   # …and when (time.monotonic)
        self._closed = False

    def start(self, kind: str, work: Coroutine[Any, Any, _T], *, key: str = "",
              context: contextvars.Context | None = None, awaited: bool = False,
              standing: bool = False) -> asyncio.Task[_T]:
        """Run `work` in the background until it ends or the server does. `context`: the context variables it runs
        with (sched_channel.detached_context, for work that outlives the call starting it; default: the caller's).
        `standing`: a loop that looks after things for as long as they or the server are there, not a piece of work with
        an end of its own; whatever it starts is a part of it, and `standing` too.
        `awaited`: a caller waits for its result and says its failure; any other failure is logged here. Raises
        RuntimeError where there is no running event loop, or the server is closing: nothing was started."""
        try:
            if self._closed:
                raise RuntimeError(f"the server is closing: no {kind} is started")
            loop = asyncio.get_running_loop()
        except RuntimeError:
            work.close()   # never run: closed, so Python does not warn that it was never awaited
            raise
        standing, context = standing or _IN_STANDING.get(), context or contextvars.copy_context()
        context.run(_IN_STANDING.set, standing)
        task = loop.create_task(work, name=f"hpc-bridge {kind} {key}".rstrip(), context=context)
        self._tasks[task] = (kind, key)
        self._began[task] = time.monotonic()
        if standing:
            self._standing.add(task)
        task.add_done_callback(self._ended_quietly if awaited else self._ended)
        return task

    def start_or_none(self, kind: str, work: Coroutine[Any, Any, _T], *, key: str = "",
                      context: contextvars.Context | None = None, standing: bool = False) -> asyncio.Task[_T] | None:
        """`start`, for work a call does without: None where nothing can be started (the server is closing, or a
        synchronous caller has no running event loop), so the call still gives its own answer."""
        try:
            return self.start(kind, work, key=key, context=context, standing=standing)
        except RuntimeError:
            return None

    def running(self, kind: str | None = None, key: str | None = None) -> list[asyncio.Task[Any]]:
        """The tasks still running: all of them, those of a `kind`, or the one of a kind and `key`."""
        return [t for t, (k, of) in self._tasks.items()
                if not t.done() and kind in (None, k) and key in (None, of)]

    def finite(self, within_s: float = math.inf) -> list[str]:
        """The kinds of the tasks still running that have an end of their own and began at most `within_s` ago, one for
        each task."""
        since = time.monotonic() - within_s
        return [kind for t, (kind, _) in self._tasks.items()
                if not t.done() and t not in self._standing and self._began[t] >= since]

    async def close(self, wait_s: float = CLOSE_S) -> None:
        """End every task: cancel each and wait, at most `wait_s`, for them to unwind. None starts afterwards."""
        self._closed = True
        tasks = self.running()
        for t in tasks:
            t.cancel()
        if tasks:
            await asyncio.wait(tasks, timeout=wait_s)

    def _ended_quietly(self, task: asyncio.Task[Any]) -> BaseException | None:
        self._tasks.pop(task, None)
        self._standing.discard(task)
        self._began.pop(task, None)
        return None if task.cancelled() else task.exception()   # read here, so asyncio does not log it as unread

    def _ended(self, task: asyncio.Task[Any]) -> None:
        kind, key = self._tasks.get(task, ("task", ""))
        if (failed := self._ended_quietly(task)) is not None:
            print(f"hpc-bridge: background {kind}{f' of {key}' if key else ''} failed: "
                  f"{type(failed).__name__}: {failed}", file=sys.stderr)
