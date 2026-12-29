"""Word that something changed, for the waits of a session (`waits`): one per session (`SessionState.changes`).

A wait looks at what the ledger and this process hold, and rests until there may be news. This process's own writes to
the ledger (`Ledger.on_write`), and the few changes no write shows, end the rest at once (`poke`). A write of another
hpc-bridge process does not: the wait's own look every `waits.POLL_S` finds it.

A poke says that something changed, never what, and a look costs a few reads of the ledger. So a hundred waits are not
all woken in one turn of the event loop, which every other call would wait behind, but `WAKE_EACH` in each; and however
much changes, a round of them all begins at most every `ROUND_S`. The first change after a quiet moment is heard of at
once."""
from __future__ import annotations

import asyncio
import contextlib
import math
from collections.abc import Iterator

WAKE_EACH = 4
ROUND_S = 0.1


class Changes:
    def __init__(self) -> None:
        self._waits: dict[asyncio.Event, None] = {}
        self._due: dict[asyncio.Event, None] = {}   # those of them still to be woken in this round, in order
        self._poked = False                         # another round is on its way (`_round`)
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
            self._loop.call_soon_threadsafe(self._round, self._loop)

    def _round(self, loop: asyncio.AbstractEventLoop) -> None:
        if loop.time() < self._next:
            loop.call_at(self._next, self._round, loop)
            return
        self._poked, self._next, waking = False, loop.time() + ROUND_S, bool(self._due)
        self._due.update(self._waits)
        if not waking:
            self._wake(loop)

    def _wake(self, loop: asyncio.AbstractEventLoop) -> None:
        for news in list(self._due)[:WAKE_EACH]:
            del self._due[news]
            news.set()
        if self._due:
            loop.call_soon(self._wake, loop)
