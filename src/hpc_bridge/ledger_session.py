"""This server's hold on the ledger (`hpc_bridge.ledger`): opening the file, the identity its leases are held under, and
the journal's event rows.

One ledger per server: `app.ledger` keeps it once opened. Which of the three to call:

- `ledger_of` to record, or to decide on what is recorded: it creates the file when there is none, and raises
  LedgerError where it will not open.
- `ledger_if_any` to look for something that may never have been recorded: it never creates the file, and raises where
  one is there but will not open.
- `ledger_if_it_opens` for what an answer only adds: it never raises.
"""
from __future__ import annotations

import json
import os
import re
import sys
import time
from typing import Any

from . import state
from .context import AppCtx
from .ledger import Ledger, LedgerError, NoLedgerHere, Owner

_UUID = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$")


def ledger_of(app: AppCtx) -> Ledger:
    if app.ledger is None:
        app.ledger = Ledger.open()
        app.ledger.on_write = app.changes.poke   # (what waits on it looks again)
    led: Ledger = app.ledger
    return led


def ledger_if_any(app: AppCtx) -> Ledger | None:
    """The ledger, only to LOOK in it (is a swarm open?): the app's own, else the state dir's when it exists. None means
    nothing was recorded: there is none (it is never created just to look), or none can be kept here (`NoLedgerHere`: a
    network filesystem). Raises LedgerError where one is there but will not open (another process holds it, the file is
    damaged): what it holds is not known, and the caller must not take that for nothing."""
    led: Ledger | None = app.ledger
    if led is not None:
        return led
    if not (state._state_dir() / "ledger.sqlite3").exists():
        return None
    try:
        return ledger_of(app)
    except NoLedgerHere:
        return None


def ledger_if_it_opens(app: AppCtx) -> Ledger | None:
    """`ledger_if_any`, for what an answer only adds (a steward's mailbox, a hint, a list to show): None too where the
    ledger will not open now. Never for a decision about spend, or about what of ours a stop would end."""
    try:
        return ledger_if_any(app)
    except LedgerError:
        return None


def owner_of(app: AppCtx) -> Owner:
    """This server, as a lease names its holder."""
    if app.batch_owner is None:
        app.batch_owner = Owner.here()
    own: Owner = app.batch_owner
    return own


def is_task_uuid(task_id: str) -> bool:
    """Whether `task_id` is a Globus task id, which the ledger records for every task sent, and not a session's own."""
    return bool(_UUID.match(str(task_id or "")))


# ---- the journal's event rows ----------------------------------------------------------------------------------------

def journal(record: dict[str, Any]) -> None:
    """An event row in the server's journal (HPC_BRIDGE_JOURNAL): `event`, no `tool` — what the harness grades the
    window and the gate from."""
    path = os.environ.get("HPC_BRIDGE_JOURNAL", "").strip()
    if not path:
        return
    row = {"t": time.strftime("%Y-%m-%dT%H:%M:%S%z"), "ts": round(time.time(), 6), "pid": os.getpid(), **record}
    try:
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
        with os.fdopen(fd, "a") as fh:
            fh.write(json.dumps(row, default=str) + "\n")
    except OSError as exc:
        print(f"hpc-bridge: journal write failed ({exc})", file=sys.stderr)


def event(bid: str, kind: str, index: int, attempt: int, state: str, **extra: Any) -> None:
    """What happened to one attempt of a batch or campaign row, as a journal row."""
    journal({"event": kind, "batch_id": bid, "index": index, "attempt": attempt, "state": state, **extra})
