"""Clocks a test turns by hand."""
from collections.abc import Callable
from typing import Any


def batch_clock(monkeypatch: Any, now: Callable[[], float]) -> None:
    """The time as a batch reads it, and as the session's block its rows run on does."""
    from hpc_bridge import batch, session_block

    for module in (batch, session_block):
        monkeypatch.setattr(module, "_now", now)
