"""What both pools on Globus Compute's own blocks share: tasks submitted to a user endpoint of the pool's own (vault
`Modules/pool_tasks.md`).

The SSH pool (`parsl_pool`) and the facility pool (`mep_pool`) differ in how a pool is planned and ended; a row runs,
comes back and is found again the same way on both:

- **A task is a chunk** (`row_engine.chunk_script`): one or more rows of one batch, sent through the pool's own runner,
  its own Executor for its own config. What the task's output says of each row is the answer (`read`).
- **A chunk with no future here** is asked for at the service by its id, or by its task group (`recover`).
- **Its stewards' mailbox** is read on the pass, by the campaign's own session alone (`look`)."""
from __future__ import annotations

import sys
from collections.abc import AsyncIterator, Callable, Mapping, Sequence
from typing import Any, ClassVar

from . import globus_tasks, pool_terms, row_engine, stewards
from .context import AppCtx
from .pool_backend import (
    Answer,
    Ended,
    NearEnd,
    Pause,
    Queue,
    Record,
    Recovered,
    Room,
    RowBackend,
    RowRef,
    Sent,
    SliceFacts,
    Verdict,
    Wait,
)
from .runner import LOST_WORKER

STEWARD_READ_EVERY_S = 10.0    # how often a campaign's own server reads its stewards' mailbox (hpc_bridge.stewards)
# …within this: a real read is a round trip, then a 1 s idle listen that says the mailbox is empty, and stewards.read
# keeps 1 s of its budget as the listen's own margin — at 1 s an empty mailbox's read could never succeed
STEWARD_READ_S = 3.0


def runner_for(app: AppCtx, rec: Record) -> Any:
    """The pool's runner: for the campaign's OWN endpoint and its recorded config (never the bound endpoint's: a server
    bound elsewhere never sends a campaign's rows)."""
    ceiling = row_engine.chunk_bound_s(float(rec["task_walltime_s"])) + 60.0
    return app.runner_factory(str(rec.get("endpoint_id") or ""), user_endpoint_config=pool_terms.uec_of(rec),
                              walltime=ceiling, timeout=min(30.0, ceiling))


class PoolTasks(RowBackend):
    """`rec`: the campaign whose pool this is, as recorded when it opened; None: the pool is not open yet, and only
    planned."""

    starter: ClassVar[str] = "user endpoint"
    # the SDK's submitter thread sends after the submit returned, and a stray submit revived a user endpoint and a block
    # in ~18 s (spike S5)
    SEND_GRACE_S: ClassVar[float] = 60.0
    # its blocks are started by a user endpoint, which ends with the endpoint; none is a ledger row of its own
    tied_to_endpoint: ClassVar[bool] = True
    meters_blocks: ClassVar[bool] = False

    def __init__(self, rec: Record | None = None) -> None:
        self.rec = rec
        self.runner: Any = None           # the pool's own, built at its first use (`_runner`)
        self.old_runners: list[Any] = []  # those whose result channel failed, closed once nothing is out
        self.steward_read: float = 0.0    # when its stewards' mailbox was last read

    def _runner(self, app: AppCtx) -> Any:
        if self.runner is None:
            assert self.rec is not None   # a pool that is only planned sends and reads nothing
            self.runner = runner_for(app, self.rec)
        return self.runner

    # ---- admission ----

    def room(self, app: AppCtx, q: Queue, rec: Record) -> Room | Wait | Pause:
        return Room(pool_terms.window_of(rec))

    def config_hash(self) -> str:
        assert self.rec is not None
        return str(self.rec["uec_hash"])

    def send(self, app: AppCtx, q: Queue, rows: tuple[RowRef, ...], script: str, key: str) -> Sent:
        try:
            return Sent(key, rows, self._runner(app).submit(script))
        except Exception:   # never sent: the next chunk gets a runner of its own
            self.runner = None
            raise

    def dropped(self, app: AppCtx, sent: Sent) -> None:
        pass

    async def withdraw(self, app: AppCtx, rec: Record) -> None:
        pass   # its blocks end with the endpoint

    def let_go(self, app: AppCtx, q: Queue) -> None:
        pass

    # ---- what came back ----

    def read(self, app: AppCtx, q: Queue, sent: Sent | None, result: Any) -> Answer:
        got = row_engine.parse_chunk(row_engine.shell_fields(result)[1])
        return Answer(key=got.chunk, reports=got.reports, unstarted=got.unstarted,
                      near_end=NearEnd(got.late_job, max(0.0, float(got.late_left or 0))) if got.late else None,
                      error=f"the chunk could not run: {got.failed}" if got.failed and not got.reports else None)

    def failure(self, exc: BaseException) -> Answer | None:
        if globus_tasks.client_side(exc):
            # the SDK's result watcher quit (a laptop asleep, a network down), not the task, which runs on in the pool:
            # its chunk keeps its slot, the next one gets a runner of its own, and `recover` reads its result by REST
            if self.runner is not None:
                print(f"hpc-bridge: a pool's result channel failed ({type(exc).__name__}: {exc}); rebuilding its "
                      "runner, results by REST", file=sys.stderr)
                self.old_runners.append(self.runner)
                self.runner = None
            return None
        text = f"{type(exc).__name__}: {exc}"   # the endpoint's verdict on the whole task
        return Answer(error=text, lost=bool(LOST_WORKER.search(text)))

    def learn(self, app: AppCtx, q: Queue, sent: Sent | None, answer: Answer) -> None:
        pass

    async def recover(self, app: AppCtx, q: Queue, known: Mapping[str, str], groups: Sequence[str],
                      recorded: Callable[[], frozenset[str]]) -> Recovered | None:
        if not known and not groups:   # its server died before the service named a group: nowhere to look
            return Recovered()
        who = f"campaign {q.id}"
        client = globus_tasks.reading_client(app, self._runner(app), who)
        if client is None:
            return None
        return await globus_tasks.recover(client, who, q, known, groups, recorded,
                                          read=lambda result: self.read(app, q, None, result),
                                          names_its_rows=lambda answer: bool(answer.key))   # its chunk

    # ---- the slice between its rows ----

    async def look(self, app: AppCtx, q: Queue, rec: Record) -> AsyncIterator[Verdict]:
        await self._read_stewards(app, rec)
        none: tuple[Verdict, ...] = ()   # what they say settles no row
        for verdict in none:
            yield verdict

    async def _read_stewards(self, app: AppCtx, rec: Record) -> None:
        """The campaign's stewards' mailbox, read by its own server at most every STEWARD_READ_EVERY_S, within
        STEWARD_READ_S (hpc_bridge.stewards: what they say is kept in the steward table, never in a campaign, batch or
        row record — it settles nothing). So a pass spends at most STEWARD_READ_S (3 s) more, one pass in ten seconds
        at most, only in the campaign's own session, never under app.lock. Stewards off, no mailbox, or closed:
        nothing."""
        if not (app.stewards and rec.get("session") == app.session_token and rec["state"] != "closed"):
            return
        if pool_terms._now() - self.steward_read < STEWARD_READ_EVERY_S:
            return
        self.steward_read = pool_terms._now()
        try:
            await stewards.read(app, "campaign", str(rec["id"]), budget_s=STEWARD_READ_S)
        except Exception:  # noqa: BLE001 - a read that failed is no evidence of anything: tried again next time
            pass

    async def ready(self, app: AppCtx, q: Queue, rec: Record) -> Pause | None:
        return None

    def facts(self) -> SliceFacts:
        groups = (getattr(r, "task_group_id", None) for r in (self.runner, *self.old_runners) if r is not None)
        return SliceFacts(groups=tuple(str(g) for g in groups if g))

    def passed(self, app: AppCtx, q: Queue) -> None:
        if not q.sent:
            globus_tasks.close_all(self.old_runners)

    def close(self) -> None:
        globus_tasks.close_all(self.old_runners)
        if self.runner is not None:
            self.runner.close()

    # ---- how it is said ----

    def ended_words(self, ended: Ended) -> str:
        return ended.said

    def status_words(self, app: AppCtx, rec: Record, listed: Sequence[str]) -> str:
        return f" Still listed by the scheduler: {' '.join(listed)}." if listed else ""
