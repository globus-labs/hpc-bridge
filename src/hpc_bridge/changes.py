"""Word that something changed, for the waits of a session (`waits`): one per session (`SessionState.changes`).

A wait looks at what the ledger and this process hold, and rests until there may be news. This process's own writes to
the ledger (`Ledger.on_write`), and the few changes no write shows, end the rest at once (`poke`). A write of another
hpc-bridge process does not: the wait's own look every `waits.POLL_S` finds it.

A poke says that something changed, never what. A look costs a few reads of the ledger, so a hundred waits are not all
woken in one turn of the event loop, which every other call would wait behind, but `WAKE_EACH` in each."""
from __future__ import annotations

import asyncio
import contextlib
from collections.abc import Iterator

WAKE_EACH = 4


class Changes:
    def __init__(self) -> None:
        self._waits: dict[asyncio.Event, None] = {}
        self._due: dict[asyncio.Event, None] = {}   # those of them still to be woken, in order
        self._poked = False                         # …and more will be: `_spread` is on its way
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
            self._loop.call_soon_threadsafe(self._spread)

    def _spread(self) -> None:
        self._poked, waking = False, bool(self._due)
        self._due.update(self._waits)
        if not waking:
            self._wake()

    def _wake(self) -> None:
        for news in list(self._due)[:WAKE_EACH]:
            del self._due[news]
            news.set()
        if self._due:
            asyncio.get_running_loop().call_soon(self._wake)
