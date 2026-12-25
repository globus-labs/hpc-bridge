"""poll_task by a Globus task id: the answer a task leaves behind once this process holds no handle of it — a batch's
row, or an interactive command recorded in the ledger as it was sent (`record_interactive`).

An interactive command's result is asked for in the order its places outlive one another: the Globus Compute service
(about 30 minutes), then the session dir the command wrote its exit status and output tail to
(`session_shell.wrap(result_key=…)`), read over the free login shape.

Below the work queue: a batch's own row is brought in by the function the caller passes (`Collect`), so that nothing
here knows how a batch runs."""
from __future__ import annotations

import asyncio
import contextlib
import re
import shlex
import sys
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from types import SimpleNamespace
from typing import Any

from . import dispatch, globus_tasks, ledger_session, row_engine, session_shell
from .context import AppCtx, facility_caps
from .ledger import TERMINAL, LedgerError
from .models import ShellOutcome

# collect(app, batch_id): bring what came back of a batch into the ledger, when this process runs it
Collect = Callable[[AppCtx, str], Awaitable[None]]


async def poll_uuid(app: AppCtx, task_id: str, collect: Collect | None = None) -> ShellOutcome | None:
    """poll_task with a Globus task id: a batch row (this process's future, brought in by `collect`, else the ledger),
    or an interactive task the ledger recorded at send — its result by REST. None when the ledger knows nothing of
    it."""
    try:
        led = ledger_session.ledger_of(app)
    except LedgerError:
        return None
    t = led.task_by_tid(task_id)
    if t is not None:
        if collect is not None and str(t["batch_id"]) in app.batches:
            await collect(app, str(t["batch_id"]))
            t = led.task_by_tid(task_id) or t
        if t["state"] in TERMINAL:
            return ShellOutcome(phase="complete" if t["state"] in ("done", "failed") else "failed",
                                exit_code=t.get("rc"), stdout=t.get("tail") or "",
                                stderr_snippet=t.get("stderr_tail") or "", block_state="warm",
                                notice=f"row {t['idx']} of {t['batch_id']}: {t['state']}"
                                       + (f" ({t['settled_by']})" if t.get("settled_by") else "")
                                       + (f"; the whole stdout is at {t['stdout_path']}"
                                          if t.get("stdout_path") else ""))
        return ShellOutcome(phase="running", block_state="warm", task_id=task_id, globus_task_id=task_id,
                            notice=f"row {t['idx']} of {t['batch_id']} is {t['state'].replace('_', ' ')}; "
                                   f"status('{t['batch_id']}') follows the whole batch")
    it = led.itask(task_id)
    if it is None:
        return None
    client = globus_tasks.lookup_client(app)
    got: row_engine.RestResult | None = None
    if client is not None:
        try:
            got = (await asyncio.to_thread(row_engine.collect_rest, client, [task_id])).get(task_id)
        except Exception as exc:  # noqa: BLE001 - the service unreachable: the session dir may still answer
            print(f"hpc-bridge: poll_task {task_id}: REST failed ({exc})", file=sys.stderr)
    if got is not None and got.state == "failed":
        return ShellOutcome(phase="failed", exit_code=1, stderr_snippet=got.error[-4000:], block_state="warm",
                            notice="the task failed (its result from the service)")
    if got is not None and got.state == "success":
        rc, out, err = row_engine.shell_fields(got.result)
        return dispatch.complete_outcome(SimpleNamespace(returncode=rc, stdout=out, stderr=err), "warm")
    # the service cannot answer (no client yet, unreachable, or it has no result: past its window, or not yet
    # delivered) — the session dir the command wrote its rc and tail to may (session_shell.wrap(result_key=…))
    kept = await _session_result(app, it)
    if kept is not None and kept.ended:
        cut = ""
        if kept.rc == 141:   # an ordinary status under `pipefail` too: nothing it left tells the two apart
            cut = (". Exit 141 is a broken pipe. Either a pipeline whose reader stopped early (`... | head -1`) ended "
                   "with it, and nothing is wrong, or its block's end ended the reader of its output first. In that "
                   "case its output may end part of the way, and its cwd and env changes are not saved; before "
                   "running it again, check what it already did.")
        elif kept.rc in session_shell.SIGNALLED:
            cut = (f". Exit {kept.rc} is that of a command ended by a signal: its block's end, a stop, or a kill of "
                   "its own. Then its output may end part of the way, and its cwd and env changes may not be saved; "
                   "before running it again, check what it already did.")
        return ShellOutcome(phase="complete", exit_code=kept.rc, stdout=kept.tail, block_state="warm",
                            notice="read from the session dir on the facility (the service had no result for it): the "
                                   f"exit code and the output's last 4 kB{cut}")
    if kept is not None and kept.over:
        return ShellOutcome(phase="failed", exit_code=None, stdout=kept.tail, block_state="warm",
                            notice=("No exit status, and it cannot be running any more: the service has no result for "
                                    "it (past its window, or never delivered), and the session dir on the facility "
                                    "holds none — the command was killed at its ceiling (its shell with it, before it "
                                    "could write one), or its block ended under it. Its output's last 4 kB as it "
                                    "stood are above. Its cwd and env changes were not saved; before running it "
                                    "again, check what it already did."))
    if client is None:
        return ShellOutcome(phase="running", block_state="cold", task_id=task_id, globus_task_id=task_id,
                            notice="the ledger knows this task, but no Globus client is up yet to look it up: "
                                   "connect_facility first, then poll_task again")
    return ShellOutcome(phase="running", block_state="warm", task_id=task_id, globus_task_id=task_id,
                        notice="the service lists the task as still pending")


@dataclass
class _Kept:
    """What an interactive task left in its session dir: `ended` — its shell wrote its exit status (`rc`) —, `over` —
    it wrote none, and its `until` (a billed shape's: its ceiling plus the kill's margin, session_shell.wrap) has
    passed on the facility's clock, so it cannot be running any more —, and its output's last 4 kB."""

    rc: int | None
    tail: str
    ended: bool
    over: bool


async def _session_result(app: AppCtx, it: dict[str, Any]) -> _Kept | None:
    """An interactive task's rc and output tail from its session dir, read over the free login shape (an SSH
    endpoint's; a facility MEP has no free channel to read it): None when there is none, or no channel."""
    key, root, sid = it.get("result_key"), it.get("state_dir"), it.get("session_id") or "default"
    if not key or not root or not facility_caps(app).has_login_channel:
        return None
    try:
        d = f"{session_shell.Session(str(sid), str(root)).quoted_state_dir()}/results/{shlex.quote(str(key))}"
    except ValueError:
        return None
    cmd = (f'if [ -f {d}/rc ]; then echo "HPCB_RC $(cat {d}/rc)"; fi; '
           f'if [ -f {d}/until ]; then echo "HPCB_UNTIL $(cat {d}/until) $(date +%s)"; fi; '
           f'if [ -f {d}/tail ]; then echo "HPCB_TAIL $(base64 < {d}/tail 2>/dev/null | tr -d \'\\n\')"; fi')
    try:
        res = await app.login_channel.runner(app)(cmd)
    except Exception:  # noqa: BLE001 - no answer from the files either
        return None
    text = res.stdout or ""
    m = re.search(r"^HPCB_RC (\S*)", text, re.M)
    u = re.search(r"^HPCB_UNTIL (\d+) (\d+)", text, re.M)
    over = m is None and u is not None and int(u.group(2)) > int(u.group(1))
    if m is None and not over:
        return None
    t = re.search(r"^HPCB_TAIL (\S*)", text, re.M)
    rc = int(m.group(1)) if m is not None and m.group(1).lstrip("-").isdigit() else None
    return _Kept(rc=rc, tail=row_engine.decode_b64(t.group(1)) if t else "", ended=m is not None, over=over)


def record_interactive(app: AppCtx, task_id: str | None, *, shape: str, session_id: str, result_key: str | None,
                       handle: str | None, block_row: str | None = None, ticket: str | None = None) -> bool:
    """An interactive task the agent may poll by its Globus id after a restart. `block_row`, `ticket`: the ledger's row
    of the block it went to, where that is a node job, and the node's own name for it, once it has one. A command on
    such a block is on the record from its send on, so that a later server's stop can name it
    (`counterpart_driver.still_running`); one whose own call answers for it goes off again (`forget_interactive`).
    False: it is not on the record."""
    if not task_id:
        return False
    try:
        ledger_session.ledger_of(app).record_itask(str(task_id), endpoint_id=app.state.endpoint_id, shape=shape,
                                                   session_id=session_id, result_key=result_key,
                                                   state_dir=app.scratch_root, handle=handle, block_row=block_row,
                                                   ticket=ticket)
    except LedgerError:
        return False
    return True


def forget_interactive(app: AppCtx, task_id: str) -> None:
    with contextlib.suppress(LedgerError):   # (one left on the record names nothing once its node is done with it)
        ledger_session.ledger_of(app).drop_itask(task_id)
