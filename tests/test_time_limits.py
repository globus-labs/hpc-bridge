"""The limit on a wait: `async with asyncio.timeout(…)`, never `asyncio.wait_for`, in all that runs on the user's machine.

Python 3.11's `wait_for` runs what it waits on in a task of its own and gives back that task's result even when a cancel
came just as it ended: the cancel is lost, and a call the user gave up goes on (a stop that reads on, then cancels
jobs). 3.12 rebuilt `wait_for` on `asyncio.timeout`, so these tests fail on the old code under Python 3.11 alone; CI
runs 3.11. The node's own program (counterpart.py) keeps `wait_for`: it must run on Python 3.10, which has no `timeout`.

Where the two differ on every version, the code says what it wants: `wait_for` with no time left never started the call,
`timeout` runs it to its first pause."""
from __future__ import annotations

import ast
import asyncio
import concurrent.futures
import time
from pathlib import Path
from types import SimpleNamespace

import pytest

import hpc_bridge
from hpc_bridge import (
    counterpart_pool,
    earlier,
    exchange,
    ledger_session,
    queues,
    sched_jobs,
    stewards,
    stopping,
    work_queue,
)
from hpc_bridge.context import AppCtx
from hpc_bridge.counterpart_block import CounterpartSessionBlock
from hpc_bridge.ledger import NoLedgerHere
from hpc_bridge.profile import Profile
from tests.fakes import FakeFacility

SRC = Path(hpc_bridge.__file__).parent


def _wait_fors(source: str) -> list[int]:
    """The lines of a module that use asyncio's `wait_for` (not those that only name it in words)."""
    return sorted(n.lineno for n in ast.walk(ast.parse(source))
                  if (isinstance(n, ast.Attribute) and n.attr == "wait_for" and ast.unparse(n.value) == "asyncio")
                  or (isinstance(n, ast.ImportFrom) and (n.module or "").startswith("asyncio")
                      and any(a.name == "wait_for" for a in n.names)))


def test_nothing_on_the_users_machine_waits_with_wait_for():
    assert _wait_fors("import asyncio\nasyncio.wait_for(x, 1)\nfrom asyncio import wait_for\n") == [2, 3]
    found = {str(p.relative_to(SRC)): lines for p in sorted(SRC.rglob("*.py"))
             if p != SRC / "counterpart.py" and (lines := _wait_fors(p.read_text(encoding="utf-8")))}
    assert not found, f"use `async with asyncio.timeout(…)`: {found}"


# ---- a cancel that comes as the step waited on ends -----------------------------------------------------------------

class _Step:
    """A step under a limit: it ends when the test says so (`over`). Each start of it is kept in `done`, as the steps
    after it are (`then`)."""

    def __init__(self, got=None):
        self.got, self.over, self.done = got, asyncio.Event(), []

    async def __call__(self, *_a, **_kw):
        self.done.append("step")
        await self.over.wait()
        return self.got

    def then(self, what, got=None, raises=None):
        async def after(*_a, **_kw):
            self.done.append(what)
            if raises is not None:
                raise raises
            return got
        return after


async def _until(true) -> None:
    async with asyncio.timeout(5):
        while not true():
            await asyncio.sleep(0)


def _app():
    app = AppCtx(facility=FakeFacility(), profile=Profile())
    app.state.endpoint_id = "ep"
    return app


def _a_stop(monkeypatch, step):
    """stop_endpoint(jobs="cancel") at its first read. What comes after it: the next read, then the blocks' release."""
    monkeypatch.setattr(stopping, "_stop_moved", lambda app: None)
    monkeypatch.setattr(sched_jobs, "hand_results", step)
    monkeypatch.setattr(sched_jobs, "billing_jobs", step.then("read", raises=NoLedgerHere("none")))
    monkeypatch.setattr(stopping, "_stop_endpoint_blocks", step.then("release"))
    return stopping._stop_jobs(_app(), "cancel")


def _a_teardown(monkeypatch, step):
    """teardown_endpoint(jobs="cancel") at its first step. What comes after it: the read of what it is to cancel."""
    monkeypatch.setattr(sched_jobs, "reconcile_pending", step)
    monkeypatch.setattr(sched_jobs, "billing_jobs", step.then("read", []))
    app = _app()
    act = stopping._Act(eid="ep", facility=app.facility, deadline=time.monotonic() + 60)
    return stopping._teardown_cancel(app, act)


def _a_look_at_the_endpoint(monkeypatch, step):
    monkeypatch.setattr(stopping, "_endpoint_gone", step)
    return stopping._gone_within(_app(), time.monotonic() + 60)


def _a_stop_of_two_campaigns(monkeypatch, step):
    """The second is ended by the same step: a stop given up during the first never starts it."""
    monkeypatch.setattr(work_queue, "cancel_campaign", step)
    return work_queue.stop_cancel(_app(), [{"id": "camp-1"}, {"id": "camp-2"}], deadline=time.monotonic() + 60)


def _a_read_of_an_earlier_block(monkeypatch, step):
    return earlier._read_login(step, "squeue")


def _a_queue_estimate(monkeypatch, step):
    return queues._read(step, "squeue", queued=True)


def _a_token_refresh(monkeypatch, step):
    monkeypatch.setattr(exchange, "exchange_scope", lambda: ("server", "scope"))
    return stewards._token(SimpleNamespace(steward_local=stewards.Local(refreshing=asyncio.ensure_future(step()))),
                           60.0, wait_s=60.0)


@pytest.mark.parametrize("turns", range(6))
@pytest.mark.parametrize("call", [_a_stop, _a_teardown, _a_look_at_the_endpoint, _a_stop_of_two_campaigns,
                                  _a_read_of_an_earlier_block, _a_queue_estimate, _a_token_refresh])
async def test_a_cancel_that_comes_as_a_step_ends_is_never_lost(monkeypatch, call, turns):
    """The step ends, and the cancel comes that many turns of the event loop later: before the caller hears of the end,
    between the two, or after it. A call not over by then ends cancelled, and starts nothing more."""
    step = _Step()
    task = asyncio.create_task(call(monkeypatch, step))
    await _until(lambda: step.done)
    step.over.set()
    for _ in range(turns):
        await asyncio.sleep(0)
    before = list(step.done)
    asked = task.cancel()   # False: the call was over
    await asyncio.wait({task}, timeout=5)
    assert task.done() and task.cancelled() is asked
    assert step.done == before


@pytest.mark.parametrize("turns", range(6))
async def test_a_pass_given_up_as_the_queue_is_handed_to_it_never_runs_and_leaves_the_queue_free(turns):
    q, ran = SimpleNamespace(id="q", passing=asyncio.Lock()), []

    async def a_pass():
        async with work_queue._one_pass(q, 60.0):
            ran.append("a pass")
            await asyncio.sleep(3600)

    await q.passing.acquire()
    task = asyncio.create_task(a_pass())
    await _until(lambda: q.passing._waiters)
    q.passing.release()
    for _ in range(turns):
        await asyncio.sleep(0)
    before = list(ran)
    task.cancel()
    await asyncio.wait({task}, timeout=1)
    lost = not task.done()
    task.cancel()   # (the old code under 3.11: the pass runs on)
    await asyncio.wait({task}, timeout=5)
    assert not lost and task.cancelled() and ran == before
    assert not q.passing.locked()


# ---- what a limit must not end --------------------------------------------------------------------------------------

def _refresh_waited_for(monkeypatch, limit_s):
    """A token refresh (stewards._token): it runs on, so the next caller finds its token."""
    monkeypatch.setattr(exchange, "exchange_scope", lambda: ("server", "scope"))
    refresh = asyncio.ensure_future(_Step()())
    app = SimpleNamespace(steward_local=stewards.Local(refreshing=refresh))
    return stewards._token(app, 60.0, wait_s=limit_s), refresh, (None, stewards.NO_CONSENT), []


def _marker_waited_for(monkeypatch, limit_s):
    """A batch's cancel marker, written by the block's node (stop_rows): given up through the driver, which tells the
    node, and only when its time is over."""
    sent, given_up = concurrent.futures.Future(), []
    sent.session = "mark-1"
    driver = SimpleNamespace(agent="a", gone=lambda: None, send=lambda *_a, **_kw: sent, cancel=given_up.append,
                             _turns={"mark-1": 1})
    monkeypatch.setattr(counterpart_pool, "mark_cancelled", _Step().then("login", "no login shape"))
    block = SimpleNamespace(found={}, _driver=lambda: driver)
    return (CounterpartSessionBlock.stop_rows(block, None, SimpleNamespace(sent={}), "/results",
                                              time.monotonic() + limit_s), sent, "no login shape", given_up)


@pytest.mark.parametrize("site", [_refresh_waited_for, _marker_waited_for])
async def test_a_limit_ends_the_wait_and_not_what_is_waited_for(monkeypatch, site):
    call, waited_for, answer, given_up = site(monkeypatch, 0.1)
    assert await call == answer
    assert not waited_for.cancelled() and not waited_for.done()
    assert given_up in ([], [waited_for])
    waited_for.cancel()


@pytest.mark.parametrize("site", [_refresh_waited_for, _marker_waited_for])
async def test_a_callers_cancel_goes_on_and_leaves_what_was_waited_for(monkeypatch, site):
    call, waited_for, _answer, given_up = site(monkeypatch, 60.0)
    task = asyncio.create_task(call)
    await asyncio.sleep(0.05)
    task.cancel()
    await asyncio.wait({task}, timeout=5)
    assert task.cancelled() and not waited_for.cancelled() and given_up == []
    waited_for.cancel()


async def test_one_slow_mailbox_never_keeps_the_others_of_its_record_open(monkeypatch):
    """Each has a limit of its own: the slow one leaves the record for the next sweep, and the others are ended."""
    ended, closed = [], []

    async def end_mailbox(box):
        await asyncio.sleep(3600 if box == "slow" else 0)
        ended.append(box)

    monkeypatch.setattr(stewards, "_read", _Step().then("read", "read"))
    monkeypatch.setattr(stewards, "CALL_TIMEOUT_S", 0.2)
    monkeypatch.setattr(exchange, "exchange_of", lambda app: SimpleNamespace(end_mailbox=end_mailbox))
    led = SimpleNamespace(stewards_of=lambda *_a: [{"agent": "one"}, {"agent": "slow"}, {"agent": "two"}],
                          boxes_to_close=lambda *_a: [1], close_box=lambda *a, **_kw: closed.append(a))
    box = {"kind": "job", "ref": "job-1", "mailbox": "its own"}
    assert await stewards._close(None, led, box, time.monotonic() + 60) is False
    assert ended == ["one", "two", "its own"] and closed == []


@pytest.mark.parametrize("given_up", [False, True])
async def test_a_silent_steward_costs_the_others_none_of_their_answers(monkeypatch, given_up):
    """`end()` to three at once: the silent one is out of time alone. A caller's cancel ends all three calls."""
    out = []

    async def call(agent, _action, _args, *, timeout):
        out.append(agent)
        try:
            await asyncio.sleep(3600 if agent == "silent" or given_up else 0)
        finally:
            out.remove(agent)
        return {"cancelling": True}

    led = SimpleNamespace(steward_box=lambda _k, ref: {"ref": ref, "mailbox": "m", "closed_at": None})
    monkeypatch.setattr(ledger_session, "ledger_if_it_opens", lambda app: led)
    monkeypatch.setattr(stewards, "read", _Step().then("read", "read"))
    monkeypatch.setattr(stewards, "current", lambda *_a: ["one", "silent", "two"])
    monkeypatch.setattr(exchange, "exchange_of", lambda app: SimpleNamespace(call=call))
    task = asyncio.create_task(stewards._end_calls(SimpleNamespace(steward_local=None), "job", ["job-1"],
                                                   budget_s=60.0 if given_up else 0.3))
    if given_up:
        await _until(lambda: len(out) == 3)
        task.cancel()
    await asyncio.wait({task}, timeout=5)
    assert task.cancelled() is given_up and out == []
    if not given_up:
        assert [a for a, _said, _at in task.result()] == ["one", "two"]


# ---- no time left: nothing is started -------------------------------------------------------------------------------

async def test_a_pass_with_no_time_left_is_not_started_though_the_queue_is_free():
    q = SimpleNamespace(id="q", passing=asyncio.Lock())
    for left in (0.0, -1.0):
        with pytest.raises(work_queue.PassBusy):
            async with work_queue._one_pass(q, left):
                pytest.fail("a pass ran")
    assert not q.passing.locked()
    async with work_queue._one_pass(q, None):   # no limit: as long as it takes
        assert q.passing.locked()


@pytest.mark.parametrize(("left", "done"), [(-1.0, []), (60.0, ["reached"]), (None, ["reached"])])
async def test_an_earlier_endpoint_is_not_gone_to_once_the_setups_time_is_over(monkeypatch, left, done):
    step = _Step()
    monkeypatch.setattr(earlier, "_target", step.then("reached"))
    monkeypatch.setattr(earlier, "_not_reached", lambda eid, recs, whose, why: why)
    t = earlier._Target("ep", [{"request": "r"}])
    await earlier._set_up(None, t, {}, None, None if left is None else time.monotonic() + left)
    assert step.done == done
    assert t.part == (None if done else earlier._SETUP_OUT)
