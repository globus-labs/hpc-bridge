"""What a process prints once nobody reads it: `… | tee log` whose tee ended with the same Ctrl-C, or a terminal window
that was closed. Each print then fails, and a clean-up that says what it does would stop at its first line. Used by the
live runner and by `python -m agentic`."""
from __future__ import annotations

import contextlib
import os
import sys
from collections.abc import Iterable
from typing import Any, TextIO


def to_nowhere(stream: TextIO) -> None:
    """Send what `stream` still holds, and whatever is written to it from here on, nowhere."""
    fd = stream.fileno()
    nowhere = os.open(os.devnull, os.O_WRONLY)
    if nowhere == fd:   # it was closed, and its number was the next one free: it stays open, for child processes too
        os.set_inheritable(fd, True)
    else:
        os.dup2(nowhere, fd)
        os.close(nowhere)


class _Unread:
    """`stream`, but a write that fails sends the rest nowhere."""

    def __init__(self, stream: TextIO) -> None:
        self._stream = stream

    def write(self, text: str) -> int:
        try:
            return self._stream.write(text)
        except UnicodeEncodeError:   # somebody may still read it: only this character cannot be shown
            return self.write(text.encode("ascii", "backslashreplace").decode())
        except (OSError, ValueError):   # ValueError: the stream itself was closed
            self._lost()
            return len(text)

    def writelines(self, lines: Iterable[str]) -> None:
        for line in lines:
            self.write(line)

    def flush(self) -> None:
        try:
            self._stream.flush()
        except (OSError, ValueError):
            self._lost()

    def _lost(self) -> None:
        with contextlib.suppress(OSError, ValueError):   # a closed stream has no descriptor to send anywhere
            to_nowhere(self._stream)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._stream, name)


def outlive_the_reader() -> None:
    """From here on no print of this process fails, to standard output or to standard error."""
    for name in ("stdout", "stderr"):
        stream = getattr(sys, name)   # None: it was closed before this process started
        if stream is not None and not isinstance(stream, _Unread):
            setattr(sys, name, _Unread(stream))
