"""The reach opt-in (HPC_BRIDGE_REACH, `config.reach`): what a server started WITHOUT it says about reach work that is
still open.

The tools that START reach work (batches, jobs and their envelope, campaigns and swarms) are registered only when the
server starts with HPC_BRIDGE_REACH=1 (`server._register_tools`); the tools that MANAGE it (status, cancel, and the
stop's and teardown's answers about it) always are (the user's decision of 2026-12-04). Reach work outlives the server
that started it, in hpc-bridge's ledger, so a server without the starting tools still meets it: a batch, job,
envelope, campaign or swarm another session left open. Its agent
may not know such work exists, so connect_facility, stop_endpoint and teardown_endpoint name it, as work that may still
bill, with the tools that see and end it. A restart with HPC_BRIDGE_REACH=1 is needed only to START new reach work,
never to stop spend.
"""
from __future__ import annotations

import sys

from . import ledger_listing, ledger_session
from .context import AppCtx
from .ledger import LedgerError, NoLedgerHere
from .models import EndpointStatus

_SHOWN = 6   # pieces of work named in full; the rest are counted


def open_work(app: AppCtx) -> tuple[list[str], int]:
    """The reach work still open, each as `<id> (<facility>, <state>)`: the ledger's active batches, jobs, envelopes,
    campaigns and swarms (any facility, as status() lists them: a swarm open or closing is active there, so each is
    named once — review round 1 of #403, when the swarms were also appended here). Never a compute block's reservation
    or the budget its yes opened: that is every session's own path, and an earlier server's block is for
    hpc_bridge.earlier to name. Returns the first page of names and how many there are in all. Raises LedgerError."""
    ledger_session.ledger_of(app)   # opening it is what raises: NoLedgerHere where no ledger can be kept
    listed = ledger_listing.listing(app, active_only=True, limit=ledger_listing.LIST_MAX, blocks=False)
    if listed.phase == "refused":
        raise LedgerError(listed.notice or listed.reason or "the ledger could not be read")
    names = [f"{e.id} ({e.facility or 'facility not recorded'}, {e.state})" for e in listed.entries]
    return names, listed.total if listed.total is not None else len(names)


def open_work_note(app: AppCtx) -> str:
    """With reach off: the words for the reach work still open (`open_work`), as work that may bill, with the tools this
    server has to see and end it; or that the ledger could not be read, so some may be. "" with reach on (its agent
    started that work, or can), and with none open."""
    if app.reach:
        return ""
    try:
        names, total = open_work(app)
    except NoLedgerHere:   # no ledger can be kept on this state dir: no reach work was ever recorded
        return ""
    except Exception as exc:  # noqa: BLE001 - never hide spend: an unreadable ledger is said, not taken for empty
        print(f"hpc-bridge: the reach work in the ledger could not be read ({type(exc).__name__}: {exc})",
              file=sys.stderr)
        return ("hpc-bridge's ledger could not be read, so batch, job, campaign or swarm work another session left may "
                "be open and billing: status() reads the ledger again. ")
    if not names:
        return ""
    shown = "; ".join(names[:_SHOWN]) + (f"; and {total - _SHOWN} more" if total > _SHOWN else "")
    return (f"Reach work another session left is still open and may bill: {shown}. Tell the user. status() lists the "
            "batches, jobs, envelopes, campaigns and swarms; status(id) reads one of those, and cancel(id) ends "
            "one. stop_endpoint asks about all that can still bill (its jobs=, campaigns= and swarms= answers). This "
            "server was started without HPC_BRIDGE_REACH=1, which is needed only to start new batch, job, campaign or "
            "swarm work. ")


def with_open_work(app: AppCtx, st: EndpointStatus) -> EndpointStatus:
    """A stop's or teardown's answer, with reach off: the reach work still open named after what it says."""
    if note := open_work_note(app):
        st.notice = f"{st.notice or ''} {note}".strip()
    return st
