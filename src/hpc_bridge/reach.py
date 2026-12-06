"""The reach opt-in (HPC_BRIDGE_REACH, `config.reach`): what a server started WITHOUT it says about reach work that is
still open.

The tools that START reach work (batches, jobs and their envelope, the endpoint handoff, campaigns and swarms) are
registered only when the server starts with HPC_BRIDGE_REACH=1 (`server._register_tools`); the tools that MANAGE it
(status, cancel, and the stop's and teardown's answers about it) always are (the user's decision of 2026-12-04). Reach
work outlives the server that started it, in hpc-bridge's ledger, so a server without the starting tools still meets
it: a batch, job, envelope, campaign or swarm another session left open, or a handoff of the bound endpoint. Its agent
may not know such work exists, so connect_facility, stop_endpoint and teardown_endpoint name it, as work that may still
bill, with the tools that see and end it. A restart with HPC_BRIDGE_REACH=1 is needed only to START new reach work,
never to stop spend.
"""
from __future__ import annotations

import sys

from . import batch, handoff, swarm_sched
from .context import AppCtx
from .ledger import LedgerError, NetworkFilesystemError
from .models import EndpointStatus

_SHOWN = 6   # pieces of work named in full; the rest are counted


def open_work(app: AppCtx) -> tuple[list[str], int]:
    """The reach work still open, each as `<id> (<facility>, <state>)`: the ledger's active batches, jobs, envelopes and
    campaigns (any facility, as status() lists them), the swarms whose job can bill (any facility), and the handoffs of
    the bound endpoint. Returns the first page of names and how many there are in all. Raises LedgerError."""
    batch.ledger_of(app)   # opening it is what raises: NetworkFilesystemError where no ledger can be kept
    listed = batch.listing(app, active_only=True, limit=batch.LIST_MAX)
    if listed.phase == "refused":
        raise LedgerError(listed.notice or listed.reason or "the ledger could not be read")
    names = [f"{e.id} ({e.facility or 'facility not recorded'}, {e.state})" for e in listed.entries]
    swarms = [f"{r['id']} ({r.get('facility') or 'facility not recorded'}, {r['state']})"
              for r in swarm_sched.live(app)]
    handoffs = [f"handoff {it.ref.handoff_id} ({it.ref.state})" for it in handoff.live(app)]
    total = (listed.total if listed.total is not None else len(names)) + len(swarms) + len(handoffs)
    return names + swarms + handoffs, total


def open_work_note(app: AppCtx) -> str:
    """With reach off: the words for the reach work still open (`open_work`), as work that may bill, with the tools this
    server has to see and end it; or that the ledger could not be read, so some may be. "" with reach on (its agent
    started that work, or can), and with none open."""
    if app.reach:
        return ""
    try:
        names, total = open_work(app)
    except NetworkFilesystemError:   # no ledger can be kept on this state dir: no reach work was ever recorded
        return ""
    except Exception as exc:  # noqa: BLE001 - never hide spend: an unreadable ledger is said, not taken for empty
        print(f"hpc-bridge: the reach work in the ledger could not be read ({type(exc).__name__}: {exc})",
              file=sys.stderr)
        return ("hpc-bridge's ledger could not be read, so batch, job, campaign, swarm or handoff work another session "
                "left may be open and billing: status() reads the ledger again. ")
    if not names:
        return ""
    shown = "; ".join(names[:_SHOWN]) + (f"; and {total - _SHOWN} more" if total > _SHOWN else "")
    return (f"Reach work another session left is still open and may bill: {shown}. Tell the user. status() lists the "
            "batches, jobs, envelopes and campaigns; status(id) reads one of those or a swarm, and cancel(id) ends "
            "one. A handoff takes no id there: stop_endpoint asks about it, and its handoffs=\"cancel\" ends it on an "
            "endpoint hpc-bridge stood up. stop_endpoint asks about all that can still bill (its jobs=, handoffs=, "
            "campaigns= and swarms= answers). This server was started without HPC_BRIDGE_REACH=1, which is needed "
            "only to start new batch, job, campaign, handoff or swarm work. ")


def with_open_work(app: AppCtx, st: EndpointStatus) -> EndpointStatus:
    """A stop's or teardown's answer, with reach off: the reach work still open named after what it says."""
    if note := open_work_note(app):
        st.notice = f"{st.notice or ''} {note}".strip()
    return st
