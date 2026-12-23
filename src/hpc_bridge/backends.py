"""Which kind of slice runs what (vault `Modules/backends.md`): the one place that knows every backend by its class, so
the queue and the stop know none."""
from __future__ import annotations

from . import session_block
from .block_terms import EnsureUp
from .context import AppCtx, ShapeRuntime, facility_caps
from .facility.remote import block_number
from .mep_pool import MepPool
from .parsl_pool import ParslPool
from .pool_backend import PoolBackend, Record, RowBackend
from .pool_terms import uec_of


def for_batch(app: AppCtx, bid: str, rt: ShapeRuntime | None = None, ensure_up: EnsureUp | None = None,
              old: RowBackend | None = None) -> RowBackend:
    """What a batch outside a campaign runs on: the session's compute block `rt`. None: a batch taken over from a server
    that is gone, whose block nothing here knows. `old`: what ran it here before a resume."""
    return session_block.for_batch(app, bid, rt, ensure_up, old)


def for_opening(app: AppCtx) -> PoolBackend:
    """The pool a campaign opened now would run on: the bound endpoint's kind."""
    return MepPool() if facility_caps(app).facility_endpoint else ParslPool()


def for_campaign(app: AppCtx, rec: Record) -> PoolBackend:
    """The pool a campaign runs on, by the config recorded when it opened (never by what is bound now). A facility
    endpoint's carries no block request of hpc-bridge's own SSH template."""
    return MepPool(rec) if block_number(uec_of(rec).get("hpcb_block")) is None else ParslPool(rec)
