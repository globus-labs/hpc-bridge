"""Turns: who works on a facility's shapes, one call at a time, without holding the facility's lock.

What it is: `FacilityContext.lock` guards one facility's state and is held for moments: nothing that a network, a login
node or a worker answers is awaited under it. A bring-up waits for all three (the endpoint's start, its status, the
check that a worker answers), so it goes by turns instead (`FacilityContext.turns`).

How it works:

- A call that brings a shape up has that shape's turn (`one`) from before it reads the shape's state until its answer is
  decided, and lets go of the lock while it waits for something outside (`aside`). Another call for the shape waits for
  the turn, not at the lock, then goes on from what the first one left. A look that ended while it waited is its look
  too (`asked_at`; warmth._provision), so fifty calls on a block that is starting send one check.
- Whatever puts work on a shape's block, or takes the block away, has its turn as well: a command and a batch's rows, a
  stop. A teardown and a connect have every shape's (`every`). So a bring-up back from a wait finds its runtime and its
  terms as they were, and nothing new on the block it checked. What it does read again: whether the user's yes still
  stands (a result read, which needs no turn, may have found the block gone) and which endpoint is bound (another
  shape's call may have repaired it).
- The rest needs the lock alone, and waits for none of these: a result read, a campaign's rows (its pool is its own), a
  read of the scheduler on a login shape that is up.
- The endpoint is every shape's, so starting or repairing it has a turn of its own (`endpoint`), taken inside a shape's.

A turn is always asked for before the lock, never while holding it. tests/test_turns.py holds that nothing else is
awaited under the lock."""
from __future__ import annotations

import asyncio
import time
from collections.abc import AsyncIterator, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass

from .shapes import SHAPES


class NotYet(Exception):
    """A turn, or the lock after it, did not come in the time the caller had (`until`): the caller holds neither."""


@dataclass(frozen=True, eq=False)
class _Call:
    """A call that has its turns, one shape's or every one."""

    asked: float   # when it asked for them (time.monotonic)


class Turns:
    """The turns of one facility, beside its `lock`."""

    def __init__(self, lock: asyncio.Lock) -> None:
        self._lock = lock
        self._shapes = {shape: asyncio.Lock() for shape in SHAPES}
        self._endpoint = asyncio.Lock()
        self._calls: dict[str, _Call] = {}   # who has each shape's turn (a call that waits for more turns is not in it)

    def taken(self, shape: str) -> bool:
        """A call has `shape`'s turn."""
        turn = self._shapes.get(shape)
        return turn is not None and turn.locked()

    def free(self, shape: str) -> bool:
        """No call has `shape`'s turn, or the lock: until the caller's next await, `shape` is its own."""
        return not self.taken(shape) and not self._lock.locked()

    def asked_at(self, shape: str) -> float:
        """When the call that has `shape`'s turn asked for it (time.monotonic); now, where none has it."""
        call = self._calls.get(shape)
        return time.monotonic() if call is None else call.asked

    def at_work_beside(self, shape: str) -> list[str]:
        """The shapes other calls are at work on, beside the one that has `shape`'s turn. (A connect has every shape's:
        it is not at work beside itself.)"""
        mine = self._calls.get(shape)
        return [other for other, call in self._calls.items() if other != shape and call is not mine]

    @asynccontextmanager
    async def one(self, shape: str, *, until: float | None = None) -> AsyncIterator[None]:
        """`shape`'s turn, and the lock. `until` (monotonic): raises NotYet where they have not come by then; free ones
        are taken whatever the time."""
        async with self._have([shape], until):
            yield

    @asynccontextmanager
    async def every(self, *, until: float | None = None) -> AsyncIterator[None]:
        """Every shape's turn, and the lock: no bring-up is under way. `until`: as in `one`."""
        async with self._have(SHAPES, until):
            yield

    @asynccontextmanager
    async def _have(self, shapes: Sequence[str], until: float | None) -> AsyncIterator[None]:
        call, held = _Call(time.monotonic()), list[asyncio.Lock]()
        try:
            for lock in [*(self._shapes.setdefault(s, asyncio.Lock()) for s in shapes), self._lock]:
                await _take_by(lock, until)
                held.append(lock)
            self._calls.update(dict.fromkeys(shapes, call))
            yield
        finally:
            for shape in shapes:
                if self._calls.get(shape) is call:
                    del self._calls[shape]
            for lock in reversed(held):
                lock.release()

    @asynccontextmanager
    async def aside(self, shape: str) -> AsyncIterator[None]:
        """Without the lock, for the call that has `shape`'s turn, while it waits for something outside. It has the lock
        again at the end, however the wait ended. Where no call has the turn (a step called by itself, in a test), the
        lock is left as it is."""
        if shape not in self._calls:
            yield
            return
        self._lock.release()
        try:
            yield
        finally:
            await _take_back(self._lock)

    @asynccontextmanager
    async def endpoint(self, shape: str) -> AsyncIterator[None]:
        """The endpoint's turn, for the call that has `shape`'s: it alone starts or repairs the endpoint. The lock is
        let go of while the call waits for this turn, so what it read of the endpoint before is read again inside."""
        if shape not in self._calls:
            yield
            return
        mine = False
        try:
            async with self.aside(shape):
                mine = await self._endpoint.acquire()
            yield
        finally:
            if mine:
                self._endpoint.release()

    @property
    def endpoint_taken(self) -> bool:
        """A call is starting or repairing the endpoint."""
        return self._endpoint.locked()


async def _take_by(lock: asyncio.Lock, until: float | None) -> None:
    if until is None:
        await lock.acquire()
        return
    try:   # (a free lock is taken without waiting; one let go of a moment ago may be the next call's already)
        async with asyncio.timeout(max(0.0, until - time.monotonic())):
            await lock.acquire()
    except TimeoutError:
        raise NotYet from None


async def _take_back(lock: asyncio.Lock) -> None:
    """Take `lock` whatever happens (as asyncio.Condition.wait does): a call cancelled meanwhile has it all the same,
    and is cancelled then, because the block it goes back into lets go of it."""
    cancelled: asyncio.CancelledError | None = None
    while True:
        try:
            await lock.acquire()
            break
        except asyncio.CancelledError as exc:
            cancelled = exc
    if cancelled is not None:
        raise cancelled
