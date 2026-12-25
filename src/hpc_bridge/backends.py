"""Which kind of slice runs what (vault `Modules/backends.md`): the one place that knows every backend by its class, so
the queue and the stop know none."""
from __future__ import annotations

from collections.abc import Sequence

from . import counterpart_block, counterpart_driver, ledger_session, session_block
from .block_terms import EnsureUp
from .context import AppCtx, ShapeRuntime, facility_caps
from .counterpart_block import CounterpartSessionBlock, Handover
from .counterpart_pool import CounterpartPoolBackend
from .ledger import HOLDING
from .mep_pool import MepPool
from .models import EndpointStatus
from .pool_backend import PoolBackend, Record, RowBackend
from .pool_terms import named, uec_of


def for_batch(app: AppCtx, bid: str, rt: ShapeRuntime | None = None, ensure_up: EnsureUp | None = None,
              old: RowBackend | None = None) -> RowBackend:
    """What a batch outside a campaign runs on: the session's compute block `rt`, a node job on a personal route
    (`counterpart_driver.serves`), else one behind Globus Compute. `rt` None: a batch taken over from a server that is
    gone, whose block nothing here knows; its record says the kind (`kind_of`). `old`: what ran it here before a resume.

    Its rows still out on a block of the other kind stay with the class that sent them (`Handover`): an earlier
    hpc-bridge sent them through a personal endpoint, or the batch comes from the facility's other route."""
    led = ledger_session.ledger_of(app)
    known = led.has_batch(bid)
    was = known and led.batch(bid).get("backend") == CounterpartSessionBlock.name
    on_node = was if rt is None else counterpart_driver.serves(app)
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


def on_own_jobs(batch: Record, backend: RowBackend | None) -> bool:
    """Whether a batch outside a campaign has its rows on a job of hpc-bridge's own (`RowBackend.own_jobs`): by what
    runs it here, or, where another server runs it, by its record."""
    return backend.own_jobs if backend is not None else batch.get("backend") == CounterpartSessionBlock.name


def for_opening(app: AppCtx) -> PoolBackend:
    """The pool a campaign opened now would run on, by the bound endpoint's kind."""
    return MepPool() if facility_caps(app).facility_endpoint else CounterpartPoolBackend()


class EarlierPool(MepPool):
    """The pool of a campaign that an earlier hpc-bridge opened, on blocks Globus Compute started from an endpoint
    hpc-bridge stood up. No block is started like that any more, and nothing here runs, reads or ends one: the rows that
    came back are collected, the record is read, and it is closed by the clock."""

    def why_no_end(self, app: AppCtx, rec: Record) -> str | None:
        return why_not_driven(rec)

    def over_by_clock(self, app: AppCtx, rec: Record) -> bool:
        return rec["state"] in ("paused", "aborting")

    def status_words(self, app: AppCtx, rec: Record, listed: Sequence[str]) -> str:
        return "" if rec["state"] == "closed" else f" {why_not_driven(rec)}."

    def stop_answer(self, app: AppCtx, st: EndpointStatus, recs: Sequence[Record],
                    choice: str | None) -> EndpointStatus:
        """Drained with no question, and named with what ends their blocks: true of a stop and of a teardown."""
        if st.status == "down":
            st.status, st.spend_stopped = "draining", None
        st.notice = (f"Nothing more is admitted: {named(recs)}. An earlier hpc-bridge opened them, on blocks nothing "
                     "here can read or cancel: each ends by itself when idle, at the latest at its walltime, and "
                     f"normally with its endpoint (teardown_endpoint). {st.notice or ''}").strip()
        return st


def why_not_driven(rec: Record) -> str | None:
    """Why this version does not run the campaign at all, or None: it was opened by an earlier one, on blocks a
    personal endpoint's Globus Compute started. Its config tells: only such a block's request had a number of its own
    (`hpcb_block`), and a released version wrote no `backend` in the record."""
    if rec.get("backend") == CounterpartPoolBackend.name or "hpcb_block" not in uec_of(rec):
        return None
    return (f"{rec['id']} was opened by an earlier hpc-bridge, on blocks this version cannot run, read or end: end it "
            "with the version that opened it. Each block ends by itself when idle, at the latest at its walltime, and "
            "normally with its endpoint (teardown_endpoint)")


def for_campaign(app: AppCtx, rec: Record) -> PoolBackend:
    """The pool a campaign runs on, by what was recorded when it opened (never by what is bound now)."""
    if rec.get("backend") == CounterpartPoolBackend.name:
        return CounterpartPoolBackend(rec)
    return MepPool(rec) if why_not_driven(rec) is None else EarlierPool(rec)
