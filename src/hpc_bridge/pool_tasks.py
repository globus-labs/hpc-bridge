"""What both pools on Globus Compute's own blocks share: tasks submitted to a user endpoint of the pool's own (vault
`Modules/pool_tasks.md`).

The SSH pool (`parsl_pool`) and the facility pool (`mep_pool`) differ in how a pool is planned and ended; a row runs,
comes back and is found again the same way on both:

- **A task is a chunk** (`row_engine.chunk_script`): one or more rows of one batch, sent through the pool's own runner,
  its own Executor for its own config. What the task's output says of each row is the answer (`read`).
- **A chunk with no future here** is asked for at the service by its id, or by its task group (`recover`).
- **Its stewards' mailbox** is read on the pass, by the campaign's own session alone (`look`)."""
from __future__ import annotations

from collections.abc import AsyncIterator, Mapping, Sequence
from typing import Any, ClassVar

from . import globus_tasks, pool_terms, row_engine, stewards
from .context import AppCtx, ShapeRuntime
from .pool_backend import (
    Answer,
    NearEnd,
    NextBlock,
    Pause,
    Queue,
    Record,
    Recovered,
    Room,
    RowRef,
    Sent,
    SliceFacts,
    Verdict,
    Wait,
)
from .sizing import BlockMeasure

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


class PoolTasks:
    """`rec`: the campaign whose pool this is, as recorded when it opened; None: the pool is not open yet, and only
    planned."""

    chunks: ClassVar[bool] = True

    def __init__(self, rec: Record | None = None) -> None:
        self.rec = rec
        self.runner: Any = None           # the pool's own, built at its first use (`_runner`)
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

    def let_go(self, app: AppCtx, q: Queue) -> None:
        pass

    # ---- what came back ----

    def read(self, app: AppCtx, q: Queue, sent: Sent | None, result: Any) -> Answer:
        got = row_engine.parse_chunk(row_engine.shell_fields(result)[1])
        return Answer(key=got.chunk, reports=got.reports, unstarted=got.unstarted,
                      near_end=NearEnd(got.late_job, max(0.0, float(got.late_left or 0))) if got.late else None,
                      error=f"the chunk could not run: {got.failed}" if got.failed and not got.reports else None)

    def failure(self, exc: BaseException) -> Answer | None:
        return Answer(error=f"{type(exc).__name__}: {exc}")   # the endpoint's verdict on the whole task

    def learn(self, app: AppCtx, q: Queue, sent: Sent | None, answer: Answer) -> None:
        pass

    async def recover(self, app: AppCtx, q: Queue, known: Mapping[str, str], groups: Sequence[str],
                      recorded: frozenset[str]) -> Recovered | None:
        who = f"campaign {q.id}"
        client = globus_tasks.reading_client(app, self._runner(app), who)
        if client is None:
            return None
        found = await globus_tasks.recover(client, who, q.id, list(known), groups, recorded)
        if found is None:
            return None
        out = Recovered()
        for tid, r in found.known.items():
            if r.state == "success":
                out.answers[known[tid]] = self.read(app, q, None, r.result)
            elif r.state == "failed":
                out.answers[known[tid]] = Answer(error=r.error)
        for tid, r in (found.strays or {}).items():
            if r.state == "pending":
                out.pending = True
                continue
            answer = self.read(app, q, None, r.result) if r.state == "success" else None
            if answer is not None and answer.key:
                out.strays.append((tid, answer))
            else:   # it was sent, and nothing it said names its chunk
                out.failed.append(r.error or "its task ended with no result the record can place")
        out.complete = found.strays is not None and not out.pending
        return out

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

    async def next_block(self, app: AppCtx, q: Queue, rec: Record) -> NextBlock | None:
        return None   # parsl starts the pool's next block for the work queued

    async def ready(self, app: AppCtx, q: Queue, rec: Record) -> Pause | None:
        return None

    def facts(self) -> SliceFacts:
        group = getattr(self.runner, "task_group_id", None)
        return SliceFacts(groups=(str(group),) if group else ())

    def measure(self, app: AppCtx) -> BlockMeasure | None:
        return None   # a campaign's rows take their pool's size: they are never sized on their own

    def shares_worker(self, rt: ShapeRuntime | None) -> bool:
        return False   # its blocks are its own

    def passed(self, app: AppCtx, q: Queue) -> None:
        pass

    def close(self) -> None:
        if self.runner is not None:
            self.runner.close()

    # ---- how it is said ----

    def status_words(self, app: AppCtx, rec: Record, listed: Sequence[str]) -> str:
        return f" Still listed by the scheduler: {' '.join(listed)}." if listed else ""
