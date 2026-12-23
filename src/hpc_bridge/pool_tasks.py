"""What both pools on Globus Compute's own blocks share: tasks submitted to a user endpoint of the pool's own (vault
`Modules/pool_tasks.md`).

The SSH pool (`parsl_pool`) and the facility pool (`mep_pool`) differ in how a pool is planned and ended; a row runs,
comes back and is found again the same way on both."""
from __future__ import annotations

from collections.abc import Sequence

from .context import AppCtx
from .pool_backend import Record


class PoolTasks:
    """`rec`: the campaign whose pool this is; None: the pool is not open yet, and only planned."""

    def __init__(self, rec: Record | None = None) -> None:
        self.rec = rec

    def status_words(self, app: AppCtx, rec: Record, listed: Sequence[str]) -> str:
        return f" Still listed by the scheduler: {' '.join(listed)}." if listed else ""
