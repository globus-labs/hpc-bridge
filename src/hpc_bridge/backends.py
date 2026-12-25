"""Which kind of slice runs what (vault `Modules/backends.md`): the one place that knows every backend by its class, so
the queue and the stop know none."""
from __future__ import annotations

from . import config, counterpart_block, counterpart_driver, ledger_session, session_block
from .block_terms import EnsureUp
from .context import AppCtx, ShapeRuntime, facility_caps
from .counterpart_block import CounterpartSessionBlock, Handover
from .counterpart_pool import CounterpartPoolBackend
from .facility.remote import block_number
from .ledger import HOLDING
from .mep_pool import MepPool
from .parsl_pool import ParslPool
from .pool_backend import PoolBackend, Record, RowBackend
from .pool_terms import uec_of


def for_batch(app: AppCtx, bid: str, rt: ShapeRuntime | None = None, ensure_up: EnsureUp | None = None,
              old: RowBackend | None = None) -> RowBackend:
    """What a batch outside a campaign runs on: the session's compute block `rt`, by its kind (`Block.driver`): the node
    program's, or the one behind Globus Compute. None: a batch taken over from a server that is gone, whose block
    nothing here knows; its record says the kind (`kind_of`). `old`: what ran it here before a resume. Rows still out on
    a block of the other kind stay with the class that sent them (`Handover`)."""
    led = ledger_session.ledger_of(app)
    known = led.has_batch(bid)
    was = known and led.batch(bid).get("backend") == CounterpartSessionBlock.name
    on_node = was if rt is None else rt.block.driver is not None
    out = {counterpart_driver.is_row_id(t["task_id"]) if t.get("task_id") else was
           for t in (led.tasks(bid, states=HOLDING) if known else ())}
    old_node, old_globus = counterpart_block.parts(old)
    node = (counterpart_block.for_batch(bid, rt if on_node else None, ensure_up, old_node)
            if on_node or True in out or old_node is not None else None)
    globus = (session_block.for_batch(app, bid, None if on_node else rt, ensure_up, old_globus)
              if not on_node or False in out or old_globus is not None else None)
    now, before = (node, globus) if on_node else (globus, node)
    assert now is not None
    return now if before is None else Handover(now, before)


def kind_of(backend: RowBackend) -> str:
    """The word a batch's record keeps for what runs its rows, which `for_batch` reads."""
    return backend.now.name if isinstance(backend, Handover) else backend.name


def for_opening(app: AppCtx) -> PoolBackend:
    """The pool a campaign opened now would run on: the bound endpoint's kind, and on one of the user's own what
    HPC_BRIDGE_COUNTERPART_POOL says."""
    caps = facility_caps(app)
    if caps.facility_endpoint:
        return MepPool()
    return CounterpartPoolBackend() if config.counterpart_pool() and caps.has_login_channel else ParslPool()


def for_campaign(app: AppCtx, rec: Record) -> PoolBackend:
    """The pool a campaign runs on, by what was recorded when it opened (never by what is bound now, or by the flag):
    the kind it names, or, where it is one of Globus Compute's, its config — a facility endpoint's carries no block
    request of hpc-bridge's own SSH template."""
    if rec.get("backend") == CounterpartPoolBackend.name:
        return CounterpartPoolBackend(rec)
    return MepPool(rec) if block_number(uec_of(rec).get("hpcb_block")) is None else ParslPool(rec)
