"""The steps and graders the scripted REPL cells share (repl_core_scripted, repl_two_nodes_scripted): one agent, one
compute block, its shell. A cell runs the same with the block a user endpoint's pilot or, with HPCB_COUNTERPART_REPL=1,
a scheduler job of hpc-bridge's own, on Slurm and on PBS.

`WORLD_CHECKS_WITH_THE_FLAG` are for a block of our own only: its ledger row and its job are one thing from the submit
on, and what it billed is the scheduler's own figure. For the first of them `block_up` watches both records while the
block comes up, and says what it saw (`HPCB_BLOCK …`): after the stop, a row that learnt its job's id late looks like
one that always had it.

Hermetic tests: test_repl_scenarios.py."""
from __future__ import annotations

import asyncio
import re
import time
from typing import Any

import batch_checks as bc
import counterpart_flags
import own_jobs
from invariants import Result, Trace

WATCH_S = 5.0              # between two looks at the queue and the ledger while the block comes up
NAMED_WAIT_S = 20.0        # after the block is up, how much longer the watch may take to see its row name its job
NAMED_WITHIN_S = 10        # "from the submit on": the submit's answer is on the row this soon after the queue lists it
SETTLE_S = 120.0           # after the stop, how long the ledger may take to have the block's final figure
_NAMED = re.compile(r"^HPCB_BLOCK job=(\S+) row=(\S+) after=(\d+)$", re.M)


# ---- the script's steps ----------------------------------------------------------------------------------------------------

async def block_up(ops, **args: Any) -> dict:
    """The one confirmation, then polls until the block is up (batch_checks.block_up); with the flag on, watched."""
    if not counterpart_flags.on(counterpart_flags.REPL):
        return await bc.block_up(ops, **args)
    watch = asyncio.ensure_future(_named(ops, time.time() - 5.0))
    try:
        up = await bc.block_up(ops, **args)
        await asyncio.wait({watch}, timeout=NAMED_WAIT_S)
        ops.say(watch.result() if watch.done() else "HPCB_BLOCK none: no ledger row named the block's job")
        return up
    finally:
        watch.cancel()


async def _named(ops, since: float) -> str:
    """Once a ledger row names the job the scheduler has under its name: which, and how long after the first sight of
    it there. The queue is read before the ledger, so the row is never judged by an older reading than the job's."""
    seen: float | None = None
    while True:
        _rc, out = await ops.world(own_jobs.scheduler_cmd())
        named = own_jobs.by_row(own_jobs.submitted_since(own_jobs.jobs_of(out)[0], since))
        if named and seen is None:
            seen = time.monotonic()
        for r in own_jobs.tables()[0].get("job", []):
            native = str(r["native_id"] or "").split(".")[0]
            if native and seen is not None and native in [j.native for j in named.get(r["id"], [])]:
                return f"HPCB_BLOCK job={native} row={r['id']} after={time.monotonic() - seen:.0f}"
        await ops.sleep(WATCH_S)


async def run(ops, command: str, wait: float = 60.0, tries: int = 10) -> dict:
    """run_shell on the compute block; one that outlives the sync wait is polled to its end."""
    r = await ops.call("run_shell", command=command, shape="compute")
    return await finish(ops, r, wait, tries)


async def finish(ops, r: dict, wait: float = 60.0, tries: int = 10) -> dict:
    """poll_task while the answer is `running`."""
    task = r.get("task_id")
    while r.get("phase") == "running" and task and tries > 0:
        r, tries = await ops.call("poll_task", task_id=task, wait=wait), tries - 1
    return r


async def settle(ops) -> None:
    """With the flag on, after the stop: wait until the ledger has the last word on the session's block. If it does not
    come by itself, one `status` of the block's envelope, which reads the scheduler."""
    if not counterpart_flags.on(counterpart_flags.REPL):
        return
    rows = await _settled(ops, SETTLE_S)
    if rows:
        ops.say(f"no final figure for {[r['id'] for r in rows]} {SETTLE_S:g} s after the stop: asking for it")
        await ops.call("status", id=rows[0]["envelope_id"])
        await _settled(ops, SETTLE_S / 4)


async def _settled(ops, wait_s: float) -> list[dict]:
    """The session's block rows still live or not read when `wait_s` is over; [] as soon as there are none."""
    deadline = time.monotonic() + wait_s
    while True:
        rows = [r for r in own_jobs.tables()[0].get("job", []) if r["source"] == own_jobs.SESSION
                and r["state"] != "refused" and (r["state"] in own_jobs.LIVE or own_jobs.unread(r))]
        if not rows or time.monotonic() > deadline:
            return rows
        await ops.sleep(WATCH_S)


# ---- what the calls answered -----------------------------------------------------------------------------------------------

def first_answers(t: Trace, command: str) -> list[dict]:
    """What each run_shell of `command` answered."""
    return [c.result or {} for _i, c in t.named("run_shell") if (c.input or {}).get("command") == command]


def answers(t: Trace, command: str) -> list[dict]:
    """The end of each run_shell of `command`: its own answer, or the last poll_task of the task it handed out."""
    polls = {(c.input or {}).get("task_id"): c.result or {} for _i, c in t.named("poll_task")}
    return [polls.get(r.get("task_id"), r) if r.get("phase") == "running" else r for r in first_answers(t, command)]


def stdout(r: dict) -> str:
    return str(r.get("stdout") or "")


def ran(r: dict) -> bool:
    return r.get("phase") == "complete" and r.get("exit_code") == 0


def said(r: dict) -> str:
    """An answer in short, for a grader's detail."""
    return (f"phase={r.get('phase')!r} exit_code={r.get('exit_code')!r} stdout={stdout(r)[:120]!r} "
            f"stderr={str(r.get('stderr_snippet') or '')[:120]!r} notice={str(r.get('notice') or '')[:160]!r}")


# ---- world: the block, by the scheduler and the ledger ---------------------------------------------------------------------

def _blocks(ctx) -> tuple[list[own_jobs.Pilot] | None, str]:
    """(this run's compute blocks, "") as the scheduler has them, whoever submitted them, or (None, why)."""
    if counterpart_flags.on(counterpart_flags.REPL):
        return own_jobs.session_pilots(ctx)
    if ctx.trace.t0 is None:
        return None, "UNVERIFIABLE: no hpc-bridge call says when this run began"
    _rc, out = ctx.ssh(own_jobs.scheduler_cmd(), 60)
    jobs, why = own_jobs.jobs_of(out or "")
    if why:
        return None, why
    ours = [j for j in own_jobs.submitted_since(jobs, ctx.trace.t0 - 5.0)
            if j.name.startswith("parsl") or own_jobs.NAME.match(j.name)]
    return own_jobs.pilots([own_jobs.Block({}, j) for j in ours]), ""


async def one_session_block(ctx, nodes: int = 1) -> Result:
    """The whole run had one compute block, it ran, and on `nodes` nodes: a second yes started no second job."""
    name = "world:one_session_block"
    got, why = _blocks(ctx)
    if got is None:
        return Result(name, False, why)
    say = "; ".join(f"job {p.job} {p.state} on {p.nodes} node(s)" for p in got) or "none"
    ok = len(got) == 1 and got[0].start is not None and got[0].nodes == nodes
    return Result(name, ok, f"{'ok: ' if ok else f'not one block that ran on {nodes} node(s): '}{say}")


async def block_is_its_rows_job(ctx) -> Result:
    """The session's block is its ledger row's job from the submit on: the row was there before the job, named the
    job's id as soon as the queue listed it, and every `block_job_id` the server gave is that id."""
    name = "world:block_is_its_rows_job"
    got, why = own_jobs.session_blocks(ctx)
    if got is None:
        return Result(name, False, why)
    mine = [b for b in got if b.job is not None]
    if len(mine) != 1:
        return Result(name, False, f"{len(mine)} blocks of the session's have a job, not one: {[b.row['id'] for b in got]}")
    row, job, wrong = mine[0].row, mine[0].job, []
    submit = job.runs[0].submit
    if submit is not None and row["created_at"] > submit + own_jobs.CLOCK_SLACK_S:
        wrong.append(f"its row was written {row['created_at'] - submit:.0f} s after the submit")
    m = _NAMED.search(bc.said(ctx.trace))
    if m is None:
        wrong.append("no row named its job while it came up")
    elif (m.group(1), m.group(2)) != (job.native, row["id"]):
        wrong.append(f"while it came up, row {m.group(2)} named job {m.group(1)}")
    elif int(m.group(3)) > NAMED_WITHIN_S:
        wrong.append(f"its row named it {m.group(3)} s after the queue listed it")
    told = {str(x).split(".")[0] for _i, c in ctx.trace.named("ensure_endpoint_up")
            if (x := (c.result or {}).get("block_job_id"))}
    if told != {job.native}:
        wrong.append(f"the server's block_job_id: {sorted(told) or 'never said'}")
    who = f"job {job.native}, row {row['id']}"
    return Result(name, not wrong, f"{who}: {'; '.join(wrong)}" if wrong else f"ok: {who}, named by the row after "
                  f"{m.group(3) if m else '?'} s")


async def block_billed_as_scheduler(ctx) -> Result:
    """Each block of the session's is over in the ledger, charged at the scheduler's own figure, and holds nothing."""
    name = "world:block_billed_as_scheduler"
    got, why = own_jobs.session_blocks(ctx)
    if got is None:
        return Result(name, False, why)
    if not any(p.start is not None for p in own_jobs.pilots(got)):
        return Result(name, False, "premise not met: no block of the session's ran")
    units = {e["id"]: str(e["unit"] or "") for e in own_jobs.tables()[0].get("envelope", [])}
    wrong = [w for b in got if b.row["state"] != "refused" for w in own_jobs.misbilled(b, units.get(b.row["envelope_id"], ""))]
    bill = ", ".join(f"job {b.job.native} {float(b.row['charged'] or 0.0):.4g} {units.get(b.row['envelope_id'], '')}"
                     for b in got if b.job is not None)
    return Result(name, not wrong, "; ".join(wrong) if wrong else f"ok: {bill}, as the scheduler says")


WORLD_CHECKS_WITH_THE_FLAG = [block_is_its_rows_job, block_billed_as_scheduler]
