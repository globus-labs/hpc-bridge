"""Which kind of slice runs what (vault `Modules/backends.md`): the one place that knows every backend by its class, so
the queue and the stop know none."""
from __future__ import annotations

from . import config, session_block
from .block_terms import EnsureUp
from .context import AppCtx, ShapeRuntime, facility_caps
from .counterpart_pool import CounterpartPoolBackend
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
