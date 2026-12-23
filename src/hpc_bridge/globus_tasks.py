"""Tasks at the Globus Compute service, for a server that holds no future for them: what every backend of the work queue
that sends through a Globus endpoint shares (vault `Modules/globus_tasks.md`).

- **A client to read with** (`lookup_client`, `reading_client`): the queue's own runner's, else one of this server's
  shapes', else one built for it.
- **The tasks a dead server sent** (`recover`): by the ids on the record, then those its task groups list and the
  record names nowhere. It answers what the service said of each, raw: what that means for a row is the backend's.
- **Whose word an exception is** (`client_side`): the SDK's own, or the task's result.

Below `commands` (poll_task reads by a service id too), so nothing here knows a queue, a pool or a steward.
"""
from __future__ import annotations

import asyncio
import sys
from collections.abc import Collection, Sequence
from dataclasses import dataclass, field
from typing import Any

from . import row_engine
from .context import AppCtx
from .row_engine import RestResult
from .runner import LOST_WORKER


def _client(runner: Any) -> Any:
    return getattr(runner, "task_client", lambda: None)() if runner is not None else None


def lookup_client(app: AppCtx, runner: Any = None) -> Any:
    """A client that reads the service's tasks by id: `runner`'s own (it exists once the runner sent), else one of this
    server's shapes'."""
    for r in (runner, *(getattr(app.shapes.get(n), "runner", None) for n in ("login", "compute"))):
        client = _client(r)
        if client is not None:
            return client
    return None


def reading_client(app: AppCtx, runner: Any, who: str) -> Any:
    """`lookup_client`, else the client of `runner`'s Executor built for it — building one sends nothing, so no block
    starts (a restarted server reads a paused campaign's chunks before anything of its own was sent). None when none
    can be had now; `who` names the queue in what is printed then."""
    client = lookup_client(app, runner)
    if client is None and callable(getattr(runner, "executor", None)):
        try:
            runner.executor()
        except Exception as exc:  # noqa: BLE001 - no client now: the next pass tries again
            print(f"hpc-bridge: {who}: no client to read its tasks ({type(exc).__name__}: {exc})", file=sys.stderr)
            return None
        client = _client(runner)
    return client


def client_side(exc: BaseException) -> bool:
    """A future's exception that is the SDK's own (its AMQP result watcher gave up and failed every open future: "SDK
    thread quit unexpectedly.", a connection it could not reopen, a channel it could not keep) — not the task's result,
    which a TaskExecutionFailed is (a ManagerLost / WorkerLost included)."""
    return not (type(exc).__name__ == "TaskExecutionFailed" or LOST_WORKER.search(str(exc)))


@dataclass
class Pulled:
    """What the service said, by its task id. `known`: of the ids asked for. `strays`: of the tasks its groups list and
    the record names nowhere; None when no group was read."""

    known: dict[str, RestResult] = field(default_factory=dict)
    strays: dict[str, RestResult] | None = None


async def recover(client: Any, who: str, queue_id: str, known: Sequence[str], groups: Sequence[str],
                  recorded: Collection[str]) -> Pulled | None:
    """The tasks `known` by id, then those in the task `groups` whose id is not `recorded`. Only reads. A pull by id
    that failed says nothing (the next pass tries again); None: a group could not be read, so what is missing from the
    rest proves nothing."""
    out = Pulled()
    if known:
        try:
            out.known = await asyncio.to_thread(row_engine.collect_rest, client, list(known))
        except Exception as exc:  # noqa: BLE001 - the service unreachable: the next pass tries again
            print(f"hpc-bridge: {who}: REST pull failed ({exc})", file=sys.stderr)
    if groups:
        ids = await row_engine.group_tasks(client, queue_id, list(groups))
        if ids is None:
            return None
        strays = [i for i in ids if i not in recorded]
        out.strays = await asyncio.to_thread(row_engine.collect_rest, client, strays) if strays else {}
    return out
