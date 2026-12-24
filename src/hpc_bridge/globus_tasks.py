"""Tasks at the Globus Compute service, for a server that holds no future for them: what every backend of the work queue
that sends through a Globus endpoint shares (vault `Modules/globus_tasks.md`).

- **A client to read with** (`lookup_client`, `reading_client`): the queue's own runner's, else one of this server's
  shapes', else one built for it.
- **The tasks a dead server sent** (`recover`): by the ids on the record, then those its task groups list and the
  record names nowhere. What a task's output says of its rows is the backend's to read.
- **Whose word an exception is** (`client_side`): the SDK's own, or the task's result.

Below `commands` (poll_task reads by a service id too), so nothing here knows a pool, a steward or the queue's engine.
"""
from __future__ import annotations

import asyncio
import sys
from collections.abc import Callable, Collection, Mapping, Sequence
from typing import Any

from . import row_engine
from .context import AppCtx
from .pool_backend import Answer, Queue, Recovered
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


def close_all(runners: list[Any]) -> None:
    """Runners of an earlier config or a channel that failed, once nothing waits on them; `runners` is empty after."""
    for r in runners:
        try:
            r.close()
        except Exception:  # noqa: BLE001 - it is done with either way
            pass
    runners.clear()


async def recover(client: Any, who: str, q: Queue, known: Mapping[str, str], groups: Sequence[str],
                  recorded: Callable[[], Collection[str]], *, read: Callable[[Any], Answer],
                  names_its_rows: Callable[[Answer], bool]) -> Recovered:
    """The tasks `known` by the service's id (id -> key), then those in the task `groups` whose id is not
    `recorded`, each as its backend's `read` puts it. Only reads. A pull by id that failed says nothing (the next pass
    tries again). A group that could not be read, or whose tasks could not, leaves the answer not `complete`: what is
    missing from the rest proves nothing. After any read that failed it is not `read_all`."""
    out = Recovered(read_all=True)
    if known:
        try:
            got = await asyncio.to_thread(row_engine.collect_rest, client, list(known))
        except Exception as exc:  # noqa: BLE001 - the service unreachable: the next pass tries again
            print(f"hpc-bridge: {who}: REST pull failed ({exc})", file=sys.stderr)
            got, out.read_all = {}, False
        for tid, r in got.items():
            if r.state == "success":
                out.answers[known[tid]] = read(r.result)
            elif r.state == "failed":
                out.answers[known[tid]] = Answer(error=r.error, lost=bool(LOST_WORKER.search(r.error)))
    if not groups:
        return out
    ids = await row_engine.group_tasks(client, q.id, list(groups))
    if ids is None:
        out.read_all = False
        return out
    told = recorded()   # as the record stands now: a call of the user's may have noted an id while they were listed
    strays = [i for i in ids if i not in told]
    try:
        got = await asyncio.to_thread(row_engine.collect_rest, client, strays) if strays else {}
    except Exception as exc:  # noqa: BLE001 - as an unread group: nothing is decided, and the next pass tries again
        print(f"hpc-bridge: {who}: the task group's results could not be read ({exc})", file=sys.stderr)
        out.read_all = False
        return out
    for tid, r in got.items():
        if r.state == "pending":
            out.pending = True
            continue
        answer = read(r.result) if r.state == "success" else None
        if answer is not None and names_its_rows(answer):
            out.strays.append((tid, answer))
        else:   # it was sent, and nothing it said names its rows
            out.failed.append(r.error or "its task ended with no result the record can place")
    out.complete = not out.pending
    return out
