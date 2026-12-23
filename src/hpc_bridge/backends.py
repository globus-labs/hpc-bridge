"""Which kind of slice runs what (vault `Modules/backends.md`): the one place that knows every backend by its class, so
the queue and the stop know none."""
from __future__ import annotations

from .context import AppCtx, facility_caps
from .facility.remote import block_number
from .mep_pool import MepPool
from .parsl_pool import ParslPool
from .pool_backend import Record
from .pool_terms import uec_of

Pool = ParslPool | MepPool


def for_opening(app: AppCtx) -> Pool:
    """The pool a campaign opened now would run on: the bound endpoint's kind."""
    return MepPool() if facility_caps(app).facility_endpoint else ParslPool()


def for_campaign(app: AppCtx, rec: Record) -> Pool:
    """The pool a campaign runs on, by the config recorded when it opened (never by what is bound now). A facility
    endpoint's carries no block request of hpc-bridge's own SSH template."""
    return MepPool(rec) if block_number(uec_of(rec).get("hpcb_block")) is None else ParslPool(rec)
