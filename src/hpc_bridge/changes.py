"""Word that something changed, for the waits of a session (`waits`): one per session (`SessionState.changes`).

A wait looks at what the ledger and this process hold, and rests until there may be news. This process's own writes to
the ledger (`Ledger.on_write`), and the few changes no write shows, end the rest at once (`poke`). A write of another
hpc-bridge process does not: the wait's own look every `waits.POLL_S` finds it.

A poke says that something changed, never what, and a look costs a few reads of the ledger. So a hundred waits are not
all woken in one turn of the event loop, which every other call would wait behind, but `WAKE_EACH` in each. And however
much changes, the next round of them all begins `ROUND_S` after the last one ended, or later where its looks took long
(`REST`): they never take more than a quarter of the loop. The first change after a quiet moment is heard of at once."""
from __future__ import annotations

import asyncio
import contextlib
import math
import time
from collections.abc import Iterator

WAKE_EACH = 4
ROUND_S = 0.1
REST = 3   # the time between two rounds, in times what the last one took of the loop's thread


class Changes:
    def __init__(self) -> None:
        self._waits: dict[asyncio.Event, None] = {}
        self._due: dict[asyncio.Event, None] = {}   # those of them still to be woken in this round, in order
        self._under_way = False                     # a round is: its last looks are not over
        self._poked = False                         # another one is due
        self._next = -math.inf                      # …and begins no sooner, by the loop's clock
        self._loop: asyncio.AbstractEventLoop | None = None

    @contextlib.contextmanager
    def heard_by(self, news: asyncio.Event) -> Iterator[None]:
        """`news` is set at every change, until this ends."""
        self._loop = asyncio.get_running_loop()
        self._waits[news] = None
        try:
            yield
        finally:
            del self._waits[news]
            self._due.pop(news, None)

    def poke(self) -> None:
        """Something changed. From any thread: a command's result lands on one of the SDK's."""
        if self._waits and self._loop is not None and not self._poked:
            self._poked = True
            try:
                self._loop.call_soon_threadsafe(self._round, self._loop)
            except RuntimeError:   # the loop is closed: a command's result came in after the server
                self._poked = False

    def _round(self, loop: asyncio.AbstractEventLoop) -> None:
        if self._under_way:
            return   # (its end begins the next)
        if loop.time() < self._next:
            loop.call_at(self._next, self._round, loop)
            return
        self._poked, self._under_way, self._due = False, True, dict(self._waits)
        self._wake(loop, time.thread_time())

    def _wake(self, loop: asyncio.AbstractEventLoop, began: float) -> None:
        """Wake the next few. They look in the loop's next turn, before this is called again."""
        if self._due:
            for news in list(self._due)[:WAKE_EACH]:
                del self._due[news]
                news.set()
            loop.call_soon(self._wake, loop, began)
            return
        self._under_way = False
        self._next = loop.time() + max(ROUND_S, REST * (time.thread_time() - began))
        if self._poked:
            self._round(loop)
