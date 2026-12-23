"""Which kind of slice runs what (vault `Modules/backends.md`): the one place that knows every backend by its class, so
the queue and the stop know none."""
from __future__ import annotations

from .context import AppCtx, facility_caps
from .mep_pool import MepPool
from .parsl_pool import ParslPool

Pool = ParslPool | MepPool


def for_opening(app: AppCtx) -> Pool:
    """The pool a campaign opened now would run on: the bound endpoint's kind."""
    return MepPool() if facility_caps(app).facility_endpoint else ParslPool()
