"""The work queue (`work_queue`): one engine over a batch's record and a campaign's. What the two records share is
tested here on both, on hpc-bridge's fakes: no network, no cluster."""

from __future__ import annotations

import asyncio
import json
import time
from itertools import pairwise
from types import SimpleNamespace

import pytest
from globus_compute_sdk.errors import TaskExecutionFailed

from hpc_bridge import governance, meter, row_engine
from hpc_bridge.models import CampaignPool, EnvelopeRequest
from hpc_bridge.pool_backend import Wait
from tests.support.clocks import batch_clock
from tests.support.job_pool import RATE, JobSite, job_site
from tests.test_batch_phase1 import (
    _add,
    _batch_app,
    _block_measure,
    _ledger,
    _ok_report,
    _owner,
    _row_of,
    _sends,
    _start,
)
from tests.test_campaign_phase3a import (  # noqa: F401 - `world` is a fixture
    EID,
    POOL,
    _BlockRunner,
    _new_app,
    _opened,
    _pool_runners,
    _Res,
    _rows,
    _with_rows,
    world,
)

# ---- the wait --------------------------------------------------------------------------------------------------------


async def _took(call) -> tuple[object, float]:
    """The call's answer, and how long it took: at most 10 s of its `wait_s`."""
    t0 = time.monotonic()
    out = await asyncio.wait_for(call, timeout=10)
    return out, time.monotonic() - t0


async def test_the_wait_on_a_campaigns_batch_ends_once_nothing_of_it_can_change(world):  # noqa: F811
    """A batch that is over, and one whose campaign is paused with none of its rows out: nothing more happens without
    the user, so there is nothing to wait for."""
    from hpc_bridge import server

    c, b = await _with_rows(world, 10)
    [runner] = _pool_runners(world, c.token)
    drained = await server._cancel(world.app, c.campaign_id, "drain")
    assert drained.in_flight, drained
    runner.run_queued(world)
    st, took = await _took(server._status(world.app, b.batch_id, wait_s=60))
    assert st.phase == "needs_confirmation" and st.counts.in_flight == 0 and st.counts.backlog, st
    assert took < 8, took

    c2 = (await _opened(world.app, {**POOL, "max_blocks": 1})).campaign
    b2 = await _rows(world.app, c2.campaign_id, 1)
    [runner] = _pool_runners(world, c2.token)
    runner.run_queued(world)
    st, _ = await _took(server._status(world.app, b2.batch_id, wait_s=60))
    assert st.phase == "done", st
    st, took = await _took(server._status(world.app, b2.batch_id, wait_s=60))
    assert st.phase == "done" and took < 2, (st, took)


async def test_another_batchs_rows_do_not_hold_the_wait_and_its_own_do(world):  # noqa: F811
    """Two batches of one paused campaign, one with a row out: the wait on it goes on to its end, the wait on the
    other ends at once."""
    from hpc_bridge import server

    c, b = await _with_rows(world, 10)
    other = await _rows(world.app, c.campaign_id, 5)
    await server._cancel(world.app, c.campaign_id, "drain")
    led = world.app.ledger
    assert led.counts(b.batch_id).get("in_flight") and not led.counts(other.batch_id).get("in_flight")
    st, took = await _took(server._status(world.app, other.batch_id, wait_s=60))
    assert st.counts.in_flight == 0 and took < 2, (st, took)
    st, took = await _took(server._status(world.app, b.batch_id, wait_s=3))
    assert st.counts.in_flight and took >= 3, (st, took)


async def test_the_wait_on_a_campaigns_batch_ends_at_a_row_that_failed(world):  # noqa: F811
    from hpc_bridge import server

    c = (await _opened(world.app)).campaign
    b = await _rows(world.app, c.campaign_id, 10, command="exit 3")
    [runner] = _pool_runners(world, c.token)
    asyncio.get_running_loop().call_later(0.5, runner.run_queued, world)
    st, took = await _took(server._status(world.app, b.batch_id, wait_s=60))
    assert st.counts.failed and took >= 0.5, (st, took)


@pytest.mark.parametrize("loops", [False, True])
async def test_the_wait_goes_on_while_the_campaign_still_admits(world, loops):  # noqa: F811
    """Rows that complete are no reason to end it, with the campaign's own loop running and without."""
    from hpc_bridge import server

    c, b = await _with_rows(world, 10)
    [runner] = _pool_runners(world, c.token)
    world.app.batch_autoloop = loops
    asyncio.get_running_loop().call_later(0.5, runner.run_queued, world)
    try:
        st, took = await _took(server._status(world.app, b.batch_id, wait_s=5))
    finally:
        q = world.app.campaigns[c.campaign_id]
        if q.loop is not None:
            q.loop.cancel()
    assert st.phase == "admitting" and st.counts.done and took >= 5, (st, took)


# ---- a result channel that fails here --------------------------------------------------------------------------------


def _ran(w, script: str) -> _Res:
    """What a chunk's script gives on a block."""
    out: list[_Res] = []
    fut = SimpleNamespace(done=lambda: False, finish=out.append)
    _BlockRunner.run_queued(SimpleNamespace(futures=[fut], commands=[script]), w)
    return out[0]


@pytest.mark.parametrize("idempotent", [False, True])
async def test_a_campaigns_task_outlives_the_result_channel_that_failed_here(world, idempotent):  # noqa: F811
    """The SDK's watcher quits (a laptop asleep) and fails every future, while the tasks run on in the pool: each keeps
    its slot — nothing is lost, and nothing sent twice — and its result is read by REST."""
    from hpc_bridge import server

    c = (await _opened(world.app)).campaign
    b = await _rows(world.app, c.campaign_id, 10, idempotent=idempotent)
    [runner] = _pool_runners(world, c.token)
    sent, out = list(runner.commands), [f.task_id for f in runner.futures]
    for fut in runner.futures:
        fut.fail(RuntimeError("SDK thread quit unexpectedly."))
    st = await server._status(world.app, b.batch_id)
    assert (st.counts.in_flight, st.counts.lost, st.counts.backlog) == (len(out), 0, 10 - len(out)), st.counts
    assert sum(len(r.commands) for r in _pool_runners(world, c.token)) == len(out)

    q = world.app.campaigns[c.campaign_id]
    assert q.backend.runner is not runner                          # its channel is dead: what goes out next has another
    for tid, script in zip(out, sent, strict=True):
        q.backend.runner.rest[tid] = ("success", _ran(world, script))
    q.last_recover = 0.0
    st = await server._status(world.app, b.batch_id)
    assert st.counts.done == len(out) and st.counts.lost == 0 and st.counts.in_flight, st.counts
    assert {t["attempt"] for t in world.app.ledger.tasks(b.batch_id) if t["state"] == "done"} == {1}


@pytest.mark.parametrize("sent, exc", [
    (True, TaskExecutionFailed("parsl.executors.high_throughput.errors.ManagerLost: lost", "0")),
    (False, ConnectionError("the response to the batch_run POST was lost"))])
async def test_a_campaigns_task_that_failed_is_not_waited_for(world, sent, exc):  # noqa: F811
    """The service's own word on the task, and a submit that never got an id to read a result by."""
    from hpc_bridge import server

    c, b = await _with_rows(world, 10)
    [runner] = _pool_runners(world, c.token)
    if not sent:
        for t in world.app.ledger.tasks(b.batch_id, states=("in_flight",)):
            world.app.ledger.set_task_id(b.batch_id, t["idx"], t["attempt"], "")
        runner.futures[0].task_id = None
    runner.futures[0].fail(exc)
    st = await server._status(world.app, b.batch_id)
    assert st.counts.lost == 1, st.counts


# ---- what came back is kept until it is on the record ----------------------------------------------------------------

def _busy(monkeypatch, name: str, exc: type[BaseException] | None = None):
    """The ledger's `name` raises: it is locked by another process (or `exc`: the call is dropped there)."""
    from hpc_bridge import ledger

    def locked(*_a, **_kw):
        raise ledger.LedgerBusy("database is locked") if exc is None else exc

    monkeypatch.setattr(ledger.Ledger, name, locked)


@pytest.mark.parametrize("came, state, sends", [
    (lambda fut: fut.finish(_ok_report(0)), "done", 1),
    (lambda fut: (setattr(fut, "task_id", None), fut.cancel()), "backlog", 1)], ids=["a result", "never sent"])
async def test_what_came_back_while_the_ledger_was_busy_is_settled_by_the_next_pass(monkeypatch, came, state, sends):
    """The task is let go of only once its row is settled: its result is read again, not asked for at the service, and
    a send cancelled before the service had it is never taken for a submit of unknown fate."""
    from hpc_bridge import ledger, server, work_queue

    app, rt, runner = await _batch_app(workers=3)
    out = await _start(app, n=2)
    await server._cancel(app, out.batch_id, "drain")
    if state == "backlog":   # (its id never came, so the record has none)
        app.ledger._con.execute("update task set task_id = null where batch_id = ? and idx = 0", (out.batch_id,))
    came(runner.futures[0])
    with monkeypatch.context() as m:
        for write in ("settle", "unsend"):
            _busy(m, write)
        with pytest.raises(ledger.LedgerBusy):
            await work_queue.tick(app, out.batch_id)
    assert app.ledger.task(out.batch_id, 0)["state"] == "in_flight"
    await work_queue.tick(app, out.batch_id)
    row = app.ledger.task(out.batch_id, 0)
    assert (row["state"], _sends(runner.commands, 0)) == (state, sends) and not row["unknown_since"], row
    assert set(app.batches[out.batch_id].sent) == {"1.1"} and rt.batch_inflight == rt.block.rows == 1


@pytest.mark.parametrize("write", ["update_campaign", "add_block_seen", "settle"])
async def test_what_a_chunk_said_of_its_block_is_kept_though_the_ledger_was_busy(world, monkeypatch, write):  # noqa: F811
    """The block may bill on, and `blocks_left` names it from the campaign's record: its job is there before the rows
    that said it are settled, since an answer read again finds none of them out."""
    from hpc_bridge import ledger, work_queue

    c, b = await _with_rows(world, 2)
    q = world.app.campaigns[c.campaign_id]
    _pool_runners(world, c.token)[0].run_queued(world, workers=4, job="1001")
    with monkeypatch.context() as m:
        _busy(m, write)
        with pytest.raises(ledger.LedgerBusy):
            work_queue._collect(world.app, q)
    work_queue._collect(world.app, q)
    camp = world.app.ledger.campaign(c.campaign_id)
    assert json.loads(camp["blocks_seen"]) == ["1001"] and camp["workers_seen"] == 4, camp
    assert world.app.ledger.counts(b.batch_id)["done"] == 2 and len(json.loads(camp["walls"])) == 2 and not q.sent


async def test_a_row_that_found_no_slot_counts_once_however_often_its_answer_is_read(monkeypatch):
    """The third such row in a row pauses the batch, and a busy ledger makes one of them be read again."""
    from hpc_bridge import ledger, work_queue

    app, _rt, runner = await _batch_app(workers=3)
    out = await _start(app, n=2)
    q = app.batches[out.batch_id]
    said = {"index": 0, "attempt": 1, "rc": 76, "slot_busy": True, "ran": False, "job": "101", "workers": 3}
    runner.futures[0].finish(_Res(0, "HPCB_RESULT " + json.dumps(said) + "\n", ""))
    for _ in range(work_queue.SLOT_BUSY_PAUSE):
        with monkeypatch.context() as m:
            _busy(m, "settle")
            with pytest.raises(ledger.LedgerBusy):
                work_queue._collect(app, q)
    work_queue._collect(app, q)
    assert q.busy_streak == 1 and app.ledger.batch(out.batch_id)["state"] == "admitting"
    assert app.ledger.task(out.batch_id, 0)["state"] == "backlog" and set(q.sent) == {"1.1"}


@pytest.mark.parametrize("idempotent", [False, True])
@pytest.mark.parametrize("aborted", [False, True])
async def test_a_campaigns_task_that_was_never_sent_is_no_failure_and_no_lost_row(world, idempotent, aborted):  # noqa: F811
    """Its runner was closed before the service had it, so it ran nothing: its rows go back, or are cancelled with
    their batch. A handle that is an asyncio one raises CancelledError, no Exception, from `result()`: the pass goes
    on all the same."""
    from hpc_bridge import server, work_queue

    c = (await _opened(world.app)).campaign
    b = await _rows(world.app, c.campaign_id, 10, idempotent=idempotent)
    q = world.app.campaigns[c.campaign_id]
    [runner], out = _pool_runners(world, c.token), len(q.sent)
    if aborted:
        async with world.app.lock:
            work_queue._begin_abort(world.app, work_queue._set_campaign_state(
                world.app, world.app.ledger.campaign(c.campaign_id), "abort"))
    else:
        await server._cancel(world.app, c.campaign_id, "drain")
    for sent in q.sent.values():
        sent.handle = asyncio.get_running_loop().create_future()
        sent.handle.cancel()
    work_queue._collect(world.app, q)
    counts = world.app.ledger.counts(b.batch_id)
    assert not q.sent and (counts["lost"], counts["in_flight"]) == (0, 0), counts
    assert counts["cancelled" if aborted else "backlog"] == 10 and out, counts
    assert q.backend.runner is runner and not q.backend.old_runners      # no channel failed


async def test_a_cancelled_task_the_service_had_keeps_its_slot_and_is_found_by_its_id(world):  # noqa: F811
    """Cancelled here with an id: it was sent, and may run."""
    from hpc_bridge import server

    c, b = await _with_rows(world, 10)
    [runner] = _pool_runners(world, c.token)
    out, script = runner.futures[0].task_id, runner.commands[0]
    runner.futures[0].cancel()
    runner.rest[out] = ("success", _ran(world, script))
    st = await server._status(world.app, b.batch_id)
    assert (st.counts.done, st.counts.lost) == (1, 0), st.counts
    assert {t["attempt"] for t in world.app.ledger.tasks(b.batch_id) if t["state"] == "done"} == {1}


async def test_a_result_that_cannot_be_read_does_not_stop_every_later_pass(monkeypatch):
    from hpc_bridge import work_queue

    app, _rt, runner = await _batch_app(workers=3)
    out = await _start(app, n=2)
    q = app.batches[out.batch_id]
    read = q.backend.read

    def unreadable(app_, q_, sent, result):
        if result == "junk":
            raise ValueError("not a result")
        return read(app_, q_, sent, result)

    monkeypatch.setattr(q.backend, "read", unreadable)
    runner.futures[0].finish("junk")
    runner.futures[1].finish(_ok_report(1))
    await work_queue.tick(app, out.batch_id)
    rows = app.ledger.tasks(out.batch_id)
    assert [t["state"] for t in rows] == ["failed", "done"] and "could not be read" in rows[0]["evidence"], rows


# ---- why a row ended -------------------------------------------------------------------------------------------------

@pytest.mark.parametrize("said, state, by", [
    ({"rc": 0}, "done", "result"),
    ({"rc": 3}, "failed", "result"),
    ({"rc": 124, "why": "timeout"}, "failed", "result: the wrapper's own timeout (rc 124)"),
    ({"rc": 124}, "failed", "result"),                                       # the command's own 124
    ({"rc": row_engine.MEMORY_RC, "why": "memory"}, "failed",
     f"result: killed at its memory (rc {row_engine.MEMORY_RC})"),
    ({"rc": row_engine.NO_SPACE_RC, "no_space": True}, "failed",
     "result: too little free space in the results directory"),
    ({"rc": 1, "error": "its folder could not be made"}, "failed", "result: its folder could not be made"),
    ({"rc": row_engine.CANCEL_RC, "why": "cancelled"}, "cancelled",
     f"evidence: the {row_engine.CANCEL_MARKER} marker (cancel abort)")])
async def test_a_row_says_why_it_ended_whichever_record_it_is_on(world, said, state, by):  # noqa: F811
    from hpc_bridge import server

    line = "HPCB_RESULT " + json.dumps({"index": 0, "attempt": 1, "job": "101", "host": "c1", **said}) + "\n"
    c = (await _opened(world.app)).campaign
    in_campaign = await _rows(world.app, c.campaign_id, 1)
    [runner] = _pool_runners(world, c.token)
    [row] = world.app.ledger.tasks(in_campaign.batch_id)
    runner.futures[0].finish(_Res(0, f"HPCB_CHUNK {row['chunk']}\n{line}", ""))
    await server._status(world.app, in_campaign.batch_id)

    app, _rt, on_block = await _batch_app()
    alone = await _start(app, n=1)
    on_block.futures[0].finish(_Res(0, line, ""))
    await server._status(app, alone.batch_id)

    for led, bid in ((world.app.ledger, in_campaign.batch_id), (app.ledger, alone.batch_id)):
        [t] = led.tasks(bid)
        assert (t["state"], t["settled_by"]) == (state, by), (bid, t["evidence"])


# ---- tasks found by their task group ---------------------------------------------------------------------------------

async def test_a_task_recorded_while_its_group_is_listed_is_not_a_stray():
    """The ids on the record are read once the groups are listed: a call of the user's may record a send of this
    process's while the service answers, and that task is no dead server's."""
    from hpc_bridge import globus_tasks
    from hpc_bridge.pool_backend import Answer, Queue

    recorded = {"task-old"}

    class _Service:
        class v2:
            @staticmethod
            def get_task_group(group):
                recorded.add("task-new")   # noted by the user's cancel, beside this read
                return {"tasks": [{"id": "task-old"}, {"id": "task-new"}]}

    client = SimpleNamespace(_compute_web_client=_Service)   # any pull of a task would raise: nothing is a stray
    found = await globus_tasks.recover(client, "campaign x", Queue("camp-000000000000", None), {}, ["group-1"],
                                       lambda: frozenset(recorded), read=lambda r: Answer(), names_its_rows=bool)
    assert found.complete and not found.strays and not found.failed, found


async def test_a_task_this_process_has_out_is_no_dead_servers_though_its_id_is_not_recorded(world):  # noqa: F811
    """A dead server left a chunk that is in no recorded group. While this one lists the groups, a chunk of its own has
    got its id, not on the record yet, and failed: that failure is not the dead server's chunk's."""
    from hpc_bridge import work_queue

    c, b = await _with_rows(world, 10)
    [runner] = _pool_runners(world, c.token)
    q = world.app.campaigns[c.campaign_id]
    left, own = q.sent.values()
    del q.sent[left.key]                                                  # as a restart leaves it: no handle, no id
    runner.group_tasks.remove(left.handle.task_id)
    for t in world.app.ledger.tasks(b.batch_id, states=("in_flight",)):
        world.app.ledger.set_task_id(b.batch_id, t["idx"], t["attempt"], "")
    runner.rest[own.handle.task_id] = ("failed", "TaskExecutionFailed: the chunk raised")
    q.last_unsent = 0.0
    await work_queue._reconcile(world.app, q)
    lost, still = (world.app.ledger.task(b.batch_id, x.rows[0].idx) for x in (left, own))
    assert still["state"] == "in_flight", still                           # its own handle answers for it
    assert lost["state"] == "lost" and "server died" in lost["evidence"] and "raised" not in lost["evidence"], lost


async def test_a_groups_strays_that_cannot_be_read_leave_everything_undecided():
    """The service lists the group and then fails: absence proves nothing, and the next pass asks again."""
    from hpc_bridge import globus_tasks
    from hpc_bridge.pool_backend import Answer, Queue

    class _Service:
        class v2:
            @staticmethod
            def get_task_group(group):
                return {"tasks": [{"id": "task-1"}]}

            @staticmethod
            def get_task_batch(ids):
                raise ConnectionError("the service is unreachable")

    found = await globus_tasks.recover(SimpleNamespace(_compute_web_client=_Service), "campaign x",
                                       Queue("camp-000000000000", None), {}, ["group-1"], frozenset,
                                       read=lambda r: Answer(), names_its_rows=bool)
    assert not found.complete and not found.strays and not found.failed, found


@pytest.mark.parametrize("idempotent", [False, True])
async def test_a_failed_submit_the_ledger_was_too_busy_to_record_still_holds_a_stop(monkeypatch, idempotent):
    """The answer to row 0's submit was lost, so its task may be queued, and the ledger was busy when that was written:
    the row is left in flight with no handle and no id. It is this live server's, not one a dead server left, so no
    absence settles it `lost` and ends the batch: a stop would say `down` beside a task that may still start a block."""
    from hpc_bridge import ledger, live_work, server, work_queue

    clock = [1000.0]
    batch_clock(monkeypatch, lambda: clock[0])
    app, _rt, runner = await _batch_app(workers=3)
    runner.fail_submit_of = {0}
    out = await _start(app, n=2, idempotent=idempotent)
    with monkeypatch.context() as busy:
        def locked(*_a, **_kw):
            raise ledger.LedgerBusy("database is locked")

        busy.setattr(ledger.Ledger, "settle", locked)
        with pytest.raises(ledger.LedgerBusy):
            await work_queue.tick(app, out.batch_id)
    assert app.ledger.task(out.batch_id, 0)["state"] == "in_flight"
    runner.futures[1].finish(_ok_report(1))
    for _ in range(3):
        clock[0] += work_queue.REST_EVERY_S + 1
        await work_queue.tick(app, out.batch_id)
    row = app.ledger.task(out.batch_id, 0)
    assert row["unknown_since"] and not row["unheld"], row
    # an idempotent row is sent again, as one whose failed submit was recorded is; its first copy still holds the stop
    assert (row["state"], _sends(runner.commands, 0)) == (("in_flight", 2) if idempotent else ("submit_unknown", 1)), row
    assert app.ledger.batch(out.batch_id)["state"] == "admitting" and live_work.unknown_note(app) is not None
    st = await server._stop_endpoint(app)
    assert st.status == ("up" if idempotent else "draining") and not st.spend_stopped, st


# ---- one loop a queue ------------------------------------------------------------------------------------------------

async def _loops_left(app, kind: str, qid: str, passes: list[str], monkeypatch) -> tuple[int, int]:
    """The queue's loops still running after a second of short rests, and the passes made in it."""
    from hpc_bridge import work_queue

    real = work_queue._pass

    async def counted(app_, q, deadline):
        passes.append(q.id)
        await real(app_, q, deadline)

    monkeypatch.setattr(work_queue, "_pass", counted)
    monkeypatch.setattr(work_queue, "TICK_S", 0.1)
    monkeypatch.setattr(work_queue, "IDLE_TICK_S", 0.1)
    for sent_from in (app.campaigns, app.batches):   # the loops resting now, at their old pace
        for q in sent_from.values():
            q.wake.set()
    await asyncio.sleep(0.3)
    passes.clear()
    await asyncio.sleep(1.0)
    return len(app.reconciler.running(kind, qid)), len(passes)


async def test_a_resumed_campaign_has_one_loop(world, monkeypatch):  # noqa: F811
    """A drain leaves the campaign's loop running, and the yes that resumes it goes on with that one: two of them would
    wake each other at the end of every pass, with no rest between."""
    from hpc_bridge import server

    app = world.app
    app.batch_autoloop = True
    try:
        c, _b = await _with_rows(world, 10)
        await server._cancel(app, c.campaign_id, "drain")
        old = app.campaigns[c.campaign_id].loop
        assert old is not None and not old.done()
        again = await server._open_campaign(app, campaign_id=c.campaign_id, confirm_spend=True)
        assert again.phase == "open", again
        loops, passes = await _loops_left(app, "campaign", c.campaign_id, [], monkeypatch)
        assert loops == 1 and passes <= 15, (loops, passes)
        assert app.campaigns[c.campaign_id].loop is old
    finally:
        await app.reconciler.close()


@pytest.mark.parametrize("cut", ["ledger busy", "call cancelled"])
async def test_a_campaign_whose_resume_is_cut_off_still_has_its_loop(world, monkeypatch, cut):  # noqa: F811
    """A campaign with no loop here (a restart's) is open on the record before its resume reads the service. Cut off
    there, its loop, which admits its rows and acts on its deadline, runs all the same."""
    from hpc_bridge import ledger, server, work_queue

    app = world.app
    app.batch_autoloop = True
    try:
        c, _b = await _with_rows(world, 10)
        await server._cancel(app, c.campaign_id, "drain")
        q = app.campaigns[c.campaign_id]
        q.loop.cancel()
        q.loop = None
        with monkeypatch.context() as m:
            async def stops(*_a, **_kw):
                raise ledger.LedgerBusy("database is locked") if cut == "ledger busy" else asyncio.CancelledError

            m.setattr(work_queue, "_reconcile", stops)
            if cut == "ledger busy":   # it is open on the record: said
                out = await work_queue._resume_campaign(app, c.campaign_id, confirm_spend=True)
                assert out.phase == "open", out
            else:
                with pytest.raises(asyncio.CancelledError):
                    await work_queue._resume_campaign(app, c.campaign_id, confirm_spend=True)
        assert app.ledger.campaign(c.campaign_id)["state"] == "open"
        loop = app.campaigns[c.campaign_id].loop
        assert loop is not None and not loop.done()
    finally:
        await app.reconciler.close()


async def test_a_loop_whose_queue_has_another_ends(monkeypatch):
    """A queue made anew for the same batch (let go, then taken back) starts a loop of its own: the first one ends."""
    from hpc_bridge import work_queue

    app, _rt, _runner = await _batch_app(workers=3)
    app.batch_autoloop = True
    try:
        out = await _start(app, n=6)
        first = app.batches[out.batch_id]
        assert first.loop is not None
        anew = app.batches[out.batch_id] = work_queue.Queue(out.batch_id, first.backend, sent=first.sent)
        work_queue._start_loop(app, anew)
        first.wake.set()
        loops, passes = await _loops_left(app, "batch", out.batch_id, [], monkeypatch)
        assert loops == 1 and first.loop.done() and passes <= 15, (loops, passes)
    finally:
        await app.reconciler.close()


# ---- one queue a record: a resume, and what else is under way --------------------------------------------------------

def _held_at(monkeypatch, name: str) -> tuple[asyncio.Event, asyncio.Event]:
    """The first call of the queue's step `name` waits: (it is there, let it go on)."""
    from hpc_bridge import work_queue

    real, there, on = getattr(work_queue, name), asyncio.Event(), asyncio.Event()

    async def held(*args):
        if not there.is_set():
            there.set()
            await on.wait()
        return await real(*args)

    monkeypatch.setattr(work_queue, name, held)
    return there, on


async def test_a_resumed_campaign_goes_on_with_the_pool_it_had(world):  # noqa: F811
    """What this process has out, its runner (whose task group may not be on the record yet) and what its blocks have
    said are the queue's and its backend's: a pause ends none of them, so a resume starts none anew."""
    from hpc_bridge import server

    c, _b = await _with_rows(world, 10)
    await server._cancel(world.app, c.campaign_id, "drain")
    q = world.app.campaigns[c.campaign_id]
    pool, runner, out = q.backend, q.backend.runner, dict(q.sent)
    again = await server._open_campaign(world.app, campaign_id=c.campaign_id, confirm_spend=True)
    assert again.phase == "open", again
    now = world.app.campaigns[c.campaign_id]
    assert now is q and now.backend is pool and pool.runner is runner and out.items() <= now.sent.items()
    assert _pool_runners(world, c.token) == [runner]


async def test_an_abort_beside_a_resume_is_not_undone_by_it(world, monkeypatch):  # noqa: F811
    """The resume asks the service what became of the chunks out, under the queue's own lock. The user aborts the
    campaign meanwhile, and it closes: the resume then sends nothing, makes no queue of it again, and says so."""
    from hpc_bridge import server, work_queue

    app = world.app
    c, _b = await _with_rows(world, 10)
    [runner] = _pool_runners(world, c.token)
    await server._cancel(app, c.campaign_id, "drain")
    sent, q = len(runner.commands), app.campaigns[c.campaign_id]
    later = time.time() + 61                                              # nothing sent just now is still on its way
    batch_clock(monkeypatch, lambda: later)
    monkeypatch.setattr(work_queue, "LOCK_WAIT_S", 0.2)
    there, on = _held_at(monkeypatch, "_reconcile")
    app.batch_autoloop = True
    try:
        resume = asyncio.create_task(server._open_campaign(app, campaign_id=c.campaign_id, confirm_spend=True))
        await asyncio.wait_for(there.wait(), 5)
        assert q.passing.locked()                                         # never beside a pass of the loop's
        later += 61
        over = await server._cancel(app, c.campaign_id, "abort")
        later += 61
        over = await server._cancel(app, c.campaign_id, "abort")
        assert over.status == "down" and app.ledger.campaign(c.campaign_id)["state"] == "closed", over
        on.set()
        again = await asyncio.wait_for(resume, 10)
        assert again.phase == "refused" and again.reason == "closed", again
        assert c.campaign_id not in app.campaigns and not app.reconciler.running("campaign", c.campaign_id)
        assert app.ledger.campaign(c.campaign_id)["state"] == "closed"
        assert sum(len(r.commands) for r in _pool_runners(world, c.token)) == sent
    finally:
        on.set()
        await app.reconciler.close()


@pytest.mark.parametrize("step", ["_pull", "_look"])
async def test_a_pass_under_way_does_not_pause_a_batch_resumed_on_another_block(monkeypatch, step):
    """A `status` is inside its pass, waiting on a service, when the user's yes resumes the batch on a new block. What
    that pass does next is of the batch as it runs now: it never takes the block before for the one that went."""
    from hpc_bridge import server, warmth, work_queue

    app, rt, _runner = await _batch_app(workers=3)
    out = await _start(app, n=6)
    warmth._mark_reaped(app, rt, "its job was cancelled", None)
    await work_queue.tick(app, out.batch_id)
    q = app.batches[out.batch_id]
    assert app.ledger.batch(out.batch_id)["state"] == "needs_confirmation"
    there, on = _held_at(monkeypatch, step)
    status = asyncio.create_task(server._status(app, out.batch_id))
    await asyncio.wait_for(there.wait(), 5)
    app.shapes.pop("compute")                                             # (a switch: the yes is for another runtime)
    again = await server._run_batch(app, batch_id=out.batch_id, confirm_spend=True)
    assert again.phase in ("admitting", "waiting"), again
    on.set()
    await asyncio.wait_for(status, 10)
    b = app.ledger.batch(out.batch_id)
    assert b["state"] == "admitting" and b["pause_reason"] is None, b["pause_reason"]
    assert app.batches[out.batch_id] is q and q.backend.rt is app.shapes["compute"] is not rt


async def test_evidence_about_the_block_before_does_not_pause_a_resumed_batch(monkeypatch):
    """The scheduler's word that the old block ended comes once the batch runs on the next: its rows are settled on it,
    and the batch goes on."""
    from hpc_bridge import server, warmth, work_queue
    from hpc_bridge.pool_backend import Pause, RowRef, Verdict

    app, rt, _runner = await _batch_app(workers=3)
    out = await _start(app, n=6)
    warmth._mark_reaped(app, rt, "its job was cancelled", None)
    await work_queue.tick(app, out.batch_id)
    there, on = asyncio.Event(), asyncio.Event()

    async def look(app_, q_, rec):
        there.set()
        await on.wait()
        yield Verdict((RowRef(out.batch_id, 0, 1),), "its job ended", pause=Pause("the block was reaped"))

    monkeypatch.setattr(app.batches[out.batch_id].backend, "look", look)
    status = asyncio.create_task(server._status(app, out.batch_id))
    await asyncio.wait_for(there.wait(), 5)
    app.shapes.pop("compute")
    await server._run_batch(app, batch_id=out.batch_id, confirm_spend=True)
    on.set()
    await asyncio.wait_for(status, 10)
    assert app.ledger.task(out.batch_id, 0)["state"] == "lost"
    assert app.ledger.batch(out.batch_id)["state"] == "admitting"


async def test_a_pass_of_a_queue_that_is_no_longer_the_one_here_sends_nothing(monkeypatch):
    """Another server took the batch over while a pass waited, and this one took it back: the pass is the old queue's,
    whose sends nobody would collect."""
    from hpc_bridge import live_work, work_queue

    app, _rt, runner = await _batch_app(workers=3)
    out = await _start(app, n=6)
    old = app.batches[out.batch_id]
    there, on = _held_at(monkeypatch, "_pull")
    for i in range(2):
        runner.futures[i].finish(_ok_report(i))
    a_pass = asyncio.create_task(work_queue.tick(app, out.batch_id))
    await asyncio.wait_for(there.wait(), 5)
    live_work.let_go(app, out.batch_id)
    anew = app.batches[out.batch_id] = work_queue.Queue(out.batch_id, old.backend)
    on.set()
    await asyncio.wait_for(a_pass, 10)
    assert not old.sent and len(runner.commands) == 2, (old.sent, len(runner.commands))
    await work_queue.tick(app, out.batch_id)
    assert len(anew.sent) == 2 and len(runner.commands) == 4              # the queue here now sends them


@pytest.mark.parametrize("deadline", [None, 60.0])
async def test_a_call_waits_for_a_running_pass_only_so_long(deadline):
    """Whether or not the call has a time of its own; the loop's own pass waits its turn."""
    from hpc_bridge import work_queue

    app, _rt, _runner = await _batch_app(workers=3)
    out = await _start(app, n=2)
    end = None if deadline is None else time.monotonic() + deadline
    async with app.batches[out.batch_id].passing:
        t0 = time.monotonic()
        with pytest.raises(work_queue.PassBusy):
            await asyncio.wait_for(work_queue.tick(app, out.batch_id, deadline=end, lock_wait_s=0.1), 5)
        assert time.monotonic() - t0 < 2
        turn = asyncio.create_task(work_queue.tick(app, out.batch_id, lock_wait_s=None))
        await asyncio.sleep(0.2)
        assert not turn.done()
    await asyncio.wait_for(turn, 5)


async def test_a_campaigns_calls_answer_from_the_record_while_its_loop_is_busy(world, monkeypatch):  # noqa: F811
    from hpc_bridge import server, work_queue

    c, b = await _with_rows(world, 10)
    monkeypatch.setattr(work_queue, "LOCK_WAIT_S", 0.1)
    async with world.app.campaigns[c.campaign_id].passing:
        for qid in (b.batch_id, c.campaign_id):
            st = await asyncio.wait_for(server._status(world.app, qid), 5)
            assert "still running" in st.notice and st.counts.in_flight, st
        more = await asyncio.wait_for(_rows(world.app, c.campaign_id, 3), 5)
        assert more.batch_id and more.tasks == 3, more
        ended = await asyncio.wait_for(server._cancel(world.app, c.campaign_id, "drain"), 5)
        assert world.app.ledger.campaign(c.campaign_id)["state"] == "paused", ended


@pytest.mark.parametrize("at", ["drain", "abort"])
async def test_rows_given_past_the_deadline_are_not_sent_though_no_pass_saw_it_go_by(world, monkeypatch, at):  # noqa: F811
    """A laptop that slept through it: the loop's pass is still waiting on the service, so the call's own does not
    run. Its rows are recorded, and what admits them reads the clock itself."""
    from hpc_bridge import work_queue

    app = world.app
    c = (await _opened(app, envelope={"deadline_hours": 24, "cap": 1000, "at_deadline": at})).campaign
    later = time.time() + 25 * 3600
    monkeypatch.setattr(work_queue, "LOCK_WAIT_S", 0.1)
    batch_clock(monkeypatch, lambda: later)
    async with app.campaigns[c.campaign_id].passing:
        more = await asyncio.wait_for(_rows(app, c.campaign_id, 5), 5)
    assert not any(r.commands for r in _pool_runners(world, c.token)), more
    camp = app.ledger.campaign(c.campaign_id)
    assert (camp["state"], more.admitted) == ("paused" if at == "drain" else "aborting", 0), (camp, more)
    assert at == "abort" or (more.phase, camp["pause_reason"]) == ("needs_confirmation", "deadline"), more


async def test_a_campaign_read_from_another_facility_goes_on_being_read_there(world):  # noqa: F811
    """After a restart its own facility may not be connected: whichever one asks first holds it, to be read, and a call
    from any other reads the same queue."""
    from hpc_bridge import work_queue
    from hpc_bridge.context import FacilityContext

    app = world.app
    c, b = await _with_rows(world, 2)
    q = app.campaigns.pop(c.campaign_id)
    other = app.on(app.facility_manager.bind(FacilityContext(facility=app.facility, machine="other"), default=False))
    other.state.endpoint_id, app.state.endpoint_id = "ep-other", "ep-third"      # neither is the campaign's own
    other.campaigns[c.campaign_id] = q
    _pool_runners(world, c.token)[0].run_queued(world)
    await work_queue.tick(app, c.campaign_id)
    assert app.ledger.counts(b.batch_id)["done"] == 2 and not q.sent
    assert work_queue._pool(app, app.ledger.campaign(c.campaign_id)) is q.backend
    assert other.campaigns[c.campaign_id] is q and c.campaign_id not in app.campaigns


async def test_polling_a_row_reads_the_service_in_its_turn(monkeypatch):
    """`poll_task` with a row's id: a result that is here is taken in at once; the service is not asked beside a pass
    that is asking it."""
    from hpc_bridge import work_queue

    app, _rt, runner = await _batch_app(workers=3)
    out = await _start(app, n=2)
    q, pulls = app.batches[out.batch_id], []

    async def pull(app_, q_):
        pulls.append(q_.passing.locked())

    monkeypatch.setattr(work_queue, "_pull", pull)
    monkeypatch.setattr(work_queue, "LOCK_WAIT_S", 0.1)
    runner.futures[0].finish(_ok_report(0))
    async with q.passing:
        await asyncio.wait_for(work_queue.collect_now(app, out.batch_id), 5)
    assert app.ledger.task(out.batch_id, 0)["state"] == "done" and not pulls
    await work_queue.collect_now(app, out.batch_id)
    assert pulls == [True] and not q.passing.locked()


# ---- a queue that is over --------------------------------------------------------------------------------------------

@pytest.mark.parametrize("view", ["its own", "another"])
async def test_a_campaign_that_closes_leaves_no_runner_open(world, monkeypatch, view):  # noqa: F811
    """Whichever facility's view of the session holds it, and those of a channel that failed too."""
    from hpc_bridge import work_queue

    c, _b = await _with_rows(world, 4)
    app = world.app
    q, closed = app.campaigns[c.campaign_id], []
    q.backend.old_runners.append(SimpleNamespace(close=lambda: closed.append("old"), task_group_id=None))
    q.backend.runner.close = lambda: closed.append("runner")
    if view == "another":
        other = SimpleNamespace(campaigns={c.campaign_id: app.campaigns.pop(c.campaign_id)})
        monkeypatch.setattr(type(app), "views", lambda self: [self, other])
    camp = work_queue._set_campaign_state(app, app.ledger.campaign(c.campaign_id), "abort")
    work_queue._set_campaign_state(app, camp, "settled")
    assert sorted(closed) == ["old", "runner"] and not q.sent and not q.backend.old_runners
    assert c.campaign_id not in app.campaigns and (view == "its own" or not other.campaigns)


@pytest.mark.parametrize("write", ["event", "retire", "cancel_backlog", "update_batch"])
async def test_an_abort_the_ledger_was_too_busy_for_is_finished_by_the_next_step(world, monkeypatch, write):  # noqa: F811
    """The campaign's state says `aborting` before the rest is on the record: whatever was cut off is done before
    anything is ended or read, so nothing is left that could start its pool again."""
    from hpc_bridge import ledger, work_queue

    app = world.app
    c, b = await _with_rows(world, 10)
    q, closed = app.campaigns[c.campaign_id], []
    q.backend.runner.close = lambda: closed.append("runner")
    with monkeypatch.context() as m:
        _busy(m, write)
        with pytest.raises(ledger.LedgerBusy):
            await work_queue.cancel_campaign(app, c.campaign_id, "abort")
    camp = app.ledger.campaign(c.campaign_id)
    assert camp["state"] == "aborting" and not camp["abort_at"], camp    # it is not all done yet
    await work_queue.tick(app, c.campaign_id)
    camp = app.ledger.campaign(c.campaign_id)
    assert closed and camp["abort_at"] and app.ledger.retired(camp["endpoint_id"], camp["uec_hash"]), camp
    assert app.ledger.batch(b.batch_id)["state"] == "cancelled" and not app.ledger.counts(b.batch_id)["backlog"]


@pytest.mark.parametrize("write, by_clock", [("update_batch", False), ("cancel_backlog", False), ("retire", True)])
async def test_an_abort_cut_off_with_nothing_out_ends_its_batches_as_cancelled(world, monkeypatch, write, by_clock):  # noqa: F811
    """None of its rows is out, so whatever looks next could take the batch for finished, or (a pool whose blocks
    nothing here can read) close the campaign by its deadline, before the abort's own steps are done."""
    from hpc_bridge import ledger, work_queue

    app = world.app
    c, b = await _with_rows(world, 10)
    await work_queue.cancel_campaign(app, c.campaign_id, "drain")
    _pool_runners(world, c.token)[0].run_queued(world)
    await work_queue.tick(app, c.campaign_id)
    assert not app.ledger.campaign_holding(c.campaign_id) and app.ledger.counts(b.batch_id)["backlog"]
    with monkeypatch.context() as m:
        _busy(m, write)
        with pytest.raises(ledger.LedgerBusy):
            await work_queue.cancel_campaign(app, c.campaign_id, "abort")
    if by_clock:
        later = time.time() + 25 * 3600
        batch_clock(monkeypatch, lambda: later)
        monkeypatch.setattr(type(app.campaigns[c.campaign_id].backend), "over_by_clock", lambda *_a: True)
    await work_queue.tick(app, c.campaign_id)
    camp = app.ledger.campaign(c.campaign_id)
    assert camp["state"] == ("closed" if by_clock else "aborting") and camp["abort_at"], camp
    assert app.ledger.batch(b.batch_id)["state"] == "cancelled" and not app.ledger.counts(b.batch_id)["backlog"]
    assert app.ledger.retired(camp["endpoint_id"], camp["uec_hash"])


@pytest.mark.parametrize("write", ["update_job", "event"])
async def test_a_close_the_ledger_was_too_busy_for_leaves_nothing_open(world, monkeypatch, write):  # noqa: F811
    from hpc_bridge import ledger, work_queue

    app = world.app
    c, _b = await _with_rows(world, 2)
    q, closed = app.campaigns[c.campaign_id], []
    q.backend.runner.close = lambda: closed.append("runner")
    camp = work_queue._set_campaign_state(app, app.ledger.campaign(c.campaign_id), "abort")
    with monkeypatch.context() as m:
        _busy(m, write)
        with pytest.raises(ledger.LedgerBusy):
            work_queue._set_campaign_state(app, camp, "settled")
    camp = app.ledger.campaign(c.campaign_id)
    if camp["state"] != "closed":                                        # nothing of it is done: the next pass closes it
        assert app.campaigns[c.campaign_id] is q and not closed
        camp = work_queue._set_campaign_state(app, camp, "settled")
    assert camp["state"] == "closed" and closed and c.campaign_id not in app.campaigns
    assert app.ledger.job(camp["job_id"])["state"] == "done"             # its reservation has ended with it


async def test_two_waits_on_one_campaign_do_not_keep_each_other_awake(world, monkeypatch):  # noqa: F811
    """After a restart the campaign is held to be read: no loop of its own, so a `status(…, wait_s)` makes the passes
    itself. Two at once rest between theirs: neither wakes the other at the end of each."""
    from hpc_bridge import server, work_queue

    _c, b = await _with_rows(world, 10)
    app = _new_app(world).app
    passes: list[str] = []
    real = work_queue._pass

    async def counted(app_, q, deadline):
        passes.append(q.id)
        await real(app_, q, deadline)

    monkeypatch.setattr(work_queue, "_pass", counted)
    monkeypatch.setattr(work_queue, "TICK_S", 0.5)
    first, second = await asyncio.gather(*(server._status(app, b.batch_id, wait_s=2) for _ in range(2)))
    assert first.counts.in_flight and second.counts.in_flight, (first, second)   # both waited to the end
    assert 2 < len(passes) <= 12, len(passes)


# ---- a batch that ended while a yes was on its way -------------------------------------------------------------------

async def test_a_yes_does_not_reopen_a_batch_that_ended_while_the_block_was_checked():
    """The user's yes to a drained batch checks the block first, which may take a while: its last rows come back in
    that time and end it. The answer is that it is done; its end is on the record once."""
    from hpc_bridge import core, server, work_queue

    app, _rt, runner = await _batch_app(workers=3)
    out = await _start(app, n=2)
    await server._cancel(app, out.batch_id, "drain")
    assert app.ledger.batch(out.batch_id)["state"] == "needs_confirmation"

    async def slow(app_, confirm_spend, **kw):
        st = await core._batch_ensure_up(app_, confirm_spend, **kw)
        for i, fut in enumerate(runner.futures):
            fut.finish(_ok_report(i))
        await work_queue.tick(app_, out.batch_id)
        assert app_.ledger.batch(out.batch_id)["state"] == "done"
        return st

    again = await work_queue.run_batch(app, ensure_up=slow, batch_id=out.batch_id, confirm_spend=True)
    assert again.phase == "done" and app.ledger.batch(out.batch_id)["state"] == "done", again
    await work_queue.tick(app, out.batch_id)
    ends = app.ledger._con.execute("select count(*) from event where kind = 'batch.done'").fetchone()
    assert ends[0] == 1


async def test_a_yes_does_not_reopen_a_campaigns_batch_whose_last_rows_just_came_back(world):  # noqa: F811
    """The same, for a campaign's batch drained alone: the pass its yes starts with ends it."""
    from hpc_bridge import server

    c, b = await _with_rows(world, 2)
    [runner] = _pool_runners(world, c.token)
    await server._cancel(world.app, b.batch_id, "drain")
    assert world.app.ledger.batch(b.batch_id)["state"] == "needs_confirmation"
    runner.run_queued(world)
    again = await server._run_batch(world.app, batch_id=b.batch_id, confirm_spend=True)
    assert again.phase == "done" and world.app.ledger.batch(b.batch_id)["state"] == "done", again


# ---- a call cut off after its record ---------------------------------------------------------------------------------

def _tool(app):
    """The tools as an agent calls them: a failure is an answer too."""
    from hpc_bridge.core import Agent, ToolCall

    return ToolCall(app, Agent())


def _busy_after(monkeypatch, record: str, step: str, exc: type[BaseException] | None = None):
    """The ledger takes `record`, and from then on its `step` raises (`_busy`)."""
    from hpc_bridge import ledger

    real = getattr(ledger.Ledger, record)

    def recorded(*args, **kw):
        out = real(*args, **kw)
        _busy(monkeypatch, step, exc)
        return out

    monkeypatch.setattr(ledger.Ledger, record, recorded)


async def _runs_to_its_end(app, runner, bid: str) -> list[int]:
    """The batch's passes until it is over, each row out ending well: how often each row was sent."""
    from hpc_bridge import work_queue

    for _ in range(6):
        for fut, script in zip(list(runner.futures), list(runner.commands), strict=True):
            if not fut.done():
                fut.finish(_ok_report(*_row_of(script)))
        await work_queue.tick(app, bid)
    assert app.ledger.batch(bid)["state"] == "done", app.ledger.counts(bid)
    assert app.ledger.counts(bid).get("done") == sum(app.ledger.counts(bid).values()), app.ledger.counts(bid)
    return [_sends(runner.commands, i) for i in range(sum(app.ledger.counts(bid).values()))]


THREE = {"command": "echo {x}", "rows": [{"x": i} for i in range(3)], "task_walltime_s": 60.0}


@pytest.mark.parametrize("step", ["add_block_seen", "reserve", "settle", "counts"])
async def test_a_batch_on_the_record_is_never_answered_as_refused(monkeypatch, step):
    """The rows are on the record, and the ledger is busy for one of the call's later steps. An answer that nothing was
    recorded has the caller send them again, and every row runs twice."""
    app, _rt, runner = await _batch_app(workers=4)
    with monkeypatch.context() as m:
        _busy_after(m, "add_batch", step)
        out = await _tool(app).run_batch(**THREE)
    [b] = app.ledger.batches()
    assert out.batch_id == b["id"] and out.phase in ("admitting", "waiting"), out
    assert (out.tasks, out.admitted) == (3, len(runner.commands)), out
    assert "call it again" not in out.notice and f"status('{b['id']}'" in out.notice, out.notice
    assert json.loads(b["blocks_seen"]) == ["101"]   # what a restart's presumption counts from
    assert await _runs_to_its_end(app, runner, b["id"]) == [1, 1, 1]


@pytest.mark.parametrize("step", ["unknown_holding", "batch"])
async def test_rows_reserved_beside_another_batch_go_out_though_the_ledger_is_busy_next(monkeypatch, step):
    """Two of the four find room beside the other batch, and the ledger is busy when the answer says who holds the
    rest: the two were never sent, and are given back."""
    app, _rt, runner = await _batch_app(workers=5)
    a = (await _start(app, n=2)).batch_id
    with monkeypatch.context() as m:
        _busy_after(m, "reserve", step)
        b = (await _tool(app).run_batch(**THREE)).batch_id
    assert app.ledger.counts(b)["in_flight"] == 2 and not any(b in script for script in runner.commands)
    await _on_one_block(app, {}, a, b)
    assert set(_states(app, b).values()) == {"done"}
    assert sum(b in script for script in runner.commands) == 3 and {t["attempt"] for t in app.ledger.tasks(b)} == {1}


@pytest.mark.parametrize("step", ["reserve_chunk", "update_campaign", "set_task_ids", "counts"])
async def test_a_campaigns_batch_on_the_record_is_never_answered_as_refused(world, monkeypatch, step):  # noqa: F811
    from hpc_bridge import work_queue

    app = world.app
    c = (await _opened(app)).campaign
    with monkeypatch.context() as m:
        _busy_after(m, "add_batch", step)
        out = await _tool(app).run_batch(**THREE, campaign_id=c.campaign_id)
    [b] = app.ledger.batches()
    assert out.batch_id == b["id"] and out.phase in ("admitting", "waiting"), out
    assert (out.tasks, out.admitted) == (3, len(app.campaigns[c.campaign_id].sent)), out
    assert "call it again" not in out.notice and f"status('{b['id']}'" in out.notice, out.notice
    for _ in range(4):
        await work_queue.tick(app, c.campaign_id)
        for runner in _pool_runners(world, c.token):
            runner.run_queued(world)
    await work_queue.tick(app, c.campaign_id)
    rows = app.ledger.tasks(b["id"])
    assert [(r["state"], r["attempt"]) for r in rows] == [("done", 1)] * 3, rows


async def test_a_batch_the_ledger_was_too_busy_to_record_is_refused(monkeypatch):
    """Nothing is on the record then, and the answer says so: the same call again is right."""
    app, _rt, runner = await _batch_app(workers=3)
    with monkeypatch.context() as m:
        _busy(m, "add_batch")
        out = await _tool(app).run_batch(**THREE)
    assert (out.phase, out.batch_id) == ("refused", None) and "LedgerBusy" in out.reason, out
    assert not app.ledger.batches() and not runner.commands and not app.batches


@pytest.mark.parametrize("cut", ["ledger busy", "call cancelled"])
@pytest.mark.parametrize("kind", ["batch", "campaign"])
async def test_a_batch_whose_call_is_cut_off_still_has_its_loop(world, monkeypatch, kind, cut):  # noqa: F811
    """However the call that recorded the rows ends, the queue's loop runs, and admits them."""
    from hpc_bridge import work_queue

    app, into = world.app, {}
    if kind == "batch":
        app, _rt, _runner = await _batch_app(workers=4)
    else:
        into = {"campaign_id": (await _opened(app)).campaign.campaign_id}
        app.campaigns[into["campaign_id"]].loop = None
    app.batch_autoloop = True
    monkeypatch.setattr(work_queue, "TICK_S", 0.05)
    monkeypatch.setattr(work_queue, "IDLE_TICK_S", 0.05)
    try:
        with monkeypatch.context() as m:
            step = "reserve" if kind == "batch" else "reserve_chunk"
            if cut == "ledger busy":
                _busy_after(m, "add_batch", step)
                assert (await _tool(app).run_batch(**THREE, **into)).batch_id
            else:
                _busy_after(m, "add_batch", step, asyncio.CancelledError)
                with pytest.raises(asyncio.CancelledError):
                    await _tool(app).run_batch(**THREE, **into)
        [b] = app.ledger.batches()
        for _ in range(100):
            if app.ledger.counts(b["id"])["in_flight"]:   # a campaign's first chunk may leave some for the next
                break
            await asyncio.sleep(0.05)
        assert app.ledger.counts(b["id"])["in_flight"], app.ledger.counts(b["id"])
    finally:
        await app.reconciler.close()


@pytest.mark.parametrize("then", ["goes on", "aborted"])
async def test_a_batchs_row_reserved_and_never_sent_goes_back(monkeypatch, then):
    """A pass reserves two rows, and the ledger is busy once the first is out. Nothing ever has the second, so no answer
    comes for it: the next pass gives it back, to the backlog or as its batch ended meanwhile."""
    from hpc_bridge import ledger, server, work_queue

    app, _rt, runner = await _batch_app(workers=3)
    bid = (await _start(app, n=4)).batch_id
    q = app.batches[bid]
    for i, fut in enumerate(runner.futures):
        fut.finish(_ok_report(i))
    work_queue._collect(app, q)
    with monkeypatch.context() as m:
        _busy_after(m, "reserve", "settle")
        with pytest.raises(ledger.LedgerBusy):
            work_queue._admit(app, q)
    assert [_sends(runner.commands, i) for i in range(4)] == [1, 1, 1, 0]
    assert [t["state"] for t in app.ledger.tasks(bid)] == ["done", "done", "in_flight", "in_flight"]
    if then == "goes on":
        assert await _runs_to_its_end(app, runner, bid) == [1, 1, 1, 1]
        return
    await server._cancel(app, bid, "abort")
    await work_queue.tick(app, bid)
    assert app.ledger.task(bid, 3)["state"] == "cancelled", app.ledger.counts(bid)
    assert _sends(runner.commands, 3) == 0


async def test_a_chunks_rows_reserved_and_never_sent_go_back(world, monkeypatch):  # noqa: F811
    from hpc_bridge import ledger, work_queue

    c, b = await _with_rows(world, 12)
    led, [runner] = world.app.ledger, _pool_runners(world, c.token)
    runner.run_queued(world)
    q = world.app.campaigns[c.campaign_id]
    work_queue._collect(world.app, q)
    with monkeypatch.context() as m:
        m.setattr(work_queue, "next_chunk", lambda *_a, **_kw: 3)
        m.setattr(work_queue, "PASS_MAX_BYTES", 1)   # over what a pass may send: the chunk's last rows go back
        _busy(m, "unsend")
        with pytest.raises(ledger.LedgerBusy):
            work_queue._admit(world.app, q)
    assert not q.sent and led.counts(b.batch_id)["in_flight"] == 3
    for _ in range(12):
        await work_queue.tick(world.app, c.campaign_id)
        runner.run_queued(world)
    await work_queue.tick(world.app, c.campaign_id)
    assert [(r["state"], r["attempt"]) for r in led.tasks(b.batch_id)] == [("done", 1)] * 12


@pytest.mark.parametrize("cut", ["ledger busy", "call cancelled"])
async def test_a_batchs_resume_on_the_record_is_answered_as_one(monkeypatch, cut):
    """The batch is admitting on the record, and the call that resumed it is cut off before its rows go out: the answer
    is the batch's, never that nothing was done, and its loop sends the rows."""
    from hpc_bridge import server, work_queue

    app, _rt, runner = await _batch_app(workers=3)
    app.batch_autoloop = True
    monkeypatch.setattr(work_queue, "IDLE_TICK_S", 0.05)
    try:
        bid = (await _start(app, n=6)).batch_id
        await server._cancel(app, bid, "drain")
        q = app.batches[bid]
        q.loop.cancel()
        q.loop = None
        for i, fut in enumerate(runner.futures):
            fut.finish(_ok_report(i))
        with monkeypatch.context() as m:
            if cut == "ledger busy":
                _busy_after(m, "update_batch", "event")
                out = await _tool(app).run_batch(batch_id=bid, confirm_spend=True)
                assert (out.batch_id, out.phase) == (bid, "admitting"), out
                assert "call it again" not in out.notice and f"status('{bid}'" in out.notice, out.notice
            else:
                _busy_after(m, "update_batch", "event", asyncio.CancelledError)
                with pytest.raises(asyncio.CancelledError):
                    await _tool(app).run_batch(batch_id=bid, confirm_spend=True)
        assert app.ledger.batch(bid)["state"] == "admitting"
        for _ in range(100):
            if len(runner.commands) == 4:
                break
            await asyncio.sleep(0.05)
        assert len(runner.commands) == 4, app.ledger.counts(bid)
    finally:
        await app.reconciler.close()


async def test_a_batchs_new_size_on_the_record_is_said_though_its_resume_failed(monkeypatch):
    from hpc_bridge import server

    app, _rt, runner = await _batch_app(workers=3)
    bid = (await _start(app, n=6)).batch_id
    await server._cancel(app, bid, "drain")
    with monkeypatch.context() as m:
        _busy_after(m, "update_batch", "unretire")
        out = await _tool(app).run_batch(batch_id=bid, cores=1, memory_gb=1.0, confirm_spend=True)
    assert app.ledger.batch(bid)["memory_mb"] == 1024 and app.ledger.batch(bid)["state"] == "needs_confirmation"
    assert (out.batch_id, out.phase) == (bid, "needs_confirmation") and "new size" in out.notice, out
    with monkeypatch.context() as m:   # nothing on the record: refused, as the call before it
        _busy(m, "unretire")
        out = await _tool(app).run_batch(batch_id=bid, confirm_spend=True)
    assert out.phase == "refused" and app.ledger.batch(bid)["state"] == "needs_confirmation", out
    assert len(runner.commands) == 2


@pytest.mark.parametrize("step", ["reserve_chunk", "counts"], ids=["its rows go out", "its answer is read"])
async def test_a_campaigns_batch_resumed_on_the_record_is_answered_as_one(world, monkeypatch, step):  # noqa: F811
    from hpc_bridge import server, work_queue

    c, b = await _with_rows(world, 10)
    [runner] = _pool_runners(world, c.token)
    await server._cancel(world.app, b.batch_id, "drain")
    runner.run_queued(world)
    with monkeypatch.context() as m:
        _busy_after(m, "update_batch", step)
        out = await _tool(world.app).run_batch(batch_id=b.batch_id, confirm_spend=True)
    assert out.batch_id == b.batch_id and out.phase in ("admitting", "waiting"), out
    assert "call it again" not in out.notice and f"status('{b.batch_id}'" in out.notice, out.notice
    await work_queue.tick(world.app, c.campaign_id)
    assert world.app.ledger.counts(b.batch_id)["in_flight"]


@pytest.mark.parametrize("step", ["campaign", "envelope"])
async def test_a_campaign_on_the_record_is_answered_as_open(world, monkeypatch, step):  # noqa: F811
    """Its worst case is held by its envelope: an answer that nothing was opened has the caller open it twice."""
    app = world.app
    offer = {"pool": CampaignPool(**POOL), "envelope": EnvelopeRequest(deadline_hours=24, cap=1000)}
    assert (await _tool(app).open_campaign(**offer)).phase == "needs_confirmation"
    with monkeypatch.context() as m:
        _busy_after(m, "add_campaign", step)
        out = await _tool(app).open_campaign(**offer, confirm_spend=True)
    [camp] = app.ledger.campaigns()
    assert out.phase == "open" and f"status('{camp['id']}'" in out.notice, out
    assert "call it again" not in out.notice, out.notice
    rows = await _rows(app, camp["id"], 3)
    assert rows.phase == "admitting" and rows.admitted, rows


@pytest.mark.parametrize("step", ["event", "campaign"])
async def test_a_campaigns_resume_on_the_record_is_answered_as_one(world, monkeypatch, step):  # noqa: F811
    from hpc_bridge import server, work_queue

    c, b = await _with_rows(world, 10)
    await server._cancel(world.app, c.campaign_id, "drain")
    with monkeypatch.context() as m:
        _busy_after(m, "update_campaign", step)
        out = await _tool(world.app).open_campaign(campaign_id=c.campaign_id, confirm_spend=True)
    assert world.app.ledger.campaign(c.campaign_id)["state"] == "open"
    assert out.phase == "open" and f"status('{c.campaign_id}'" in out.notice, out
    assert "call it again" not in out.notice and (out.campaign is None) == (step == "campaign"), out
    [runner] = _pool_runners(world, c.token)
    runner.run_queued(world)
    await work_queue.tick(world.app, c.campaign_id)
    assert world.app.ledger.counts(b.batch_id)["in_flight"]


async def test_a_campaigns_resume_that_is_not_on_the_record_is_refused(world, monkeypatch):  # noqa: F811
    from hpc_bridge import server

    c, _b = await _with_rows(world, 10)
    await server._cancel(world.app, c.campaign_id, "drain")
    with monkeypatch.context() as m:
        _busy(m, "update_campaign")
        out = await _tool(world.app).open_campaign(campaign_id=c.campaign_id, confirm_spend=True)
    assert out.phase == "refused" and "LedgerBusy" in out.notice, out
    assert world.app.ledger.campaign(c.campaign_id)["state"] == "paused"


# ---- a pool whose blocks are jobs of their own, tied to no endpoint --------------------------------------------------

OTHER = "0" * 8 + "-1111-2222-3333-" + "4" * 12   # another endpoint


@pytest.fixture
def jobs(world, monkeypatch) -> JobSite:  # noqa: F811
    return job_site(world, monkeypatch)


def _spend(w, cid) -> governance.Spend:
    return governance.campaign_spend(w.app.ledger, w.app.ledger.campaign(cid))


async def test_a_campaigns_record_names_the_kind_of_pool_it_was_opened_on(world, monkeypatch):  # noqa: F811
    """And whether that pool's blocks end with its endpoint: what reads the record without the pool goes by it."""
    tied = (await _opened(world.app)).campaign.campaign_id
    job_site(world, monkeypatch)
    own = (await _opened(world.app)).campaign.campaign_id
    recs = [world.app.ledger.campaign(c) for c in (tied, own)]
    assert [(r["backend"], r["untied"]) for r in recs] == [("parsl", 0), ("jobs", 1)]


async def test_a_campaign_whose_blocks_are_metered_is_charged_what_they_billed(world, jobs):  # noqa: F811
    """Never its whole worst case, which is what it reserved and not what it spent."""
    from hpc_bridge import server

    c, _b = await _with_rows(world, 4)
    jobs.start()
    over = await server._cancel(world.app, c.campaign_id, "abort")
    led = world.app.ledger
    camp = led.campaign(c.campaign_id)
    assert over.status == "down" and camp["state"] == "closed" and not jobs.up(), over
    whole = led.job(camp["job_id"])
    assert (whole["state"], whole["charged"], whole["meter_source"]) == ("done", 0.0, meter.BY_BLOCKS)
    s = _spend(world, c.campaign_id)
    assert s.spent == pytest.approx(s.held) == pytest.approx(RATE * 1200 / 3600) and s.worst == 0.0
    assert (await server._status(world.app, camp["envelope_id"])).envelope.spent == pytest.approx(s.spent, abs=1e-3)


async def test_a_close_that_a_busy_ledger_cut_off_is_finished_by_the_next_look(world, jobs, monkeypatch):  # noqa: F811
    """Its record is closed first, so no block is reserved after its reservation let go; the rest is done again."""
    from hpc_bridge import server, work_queue
    from hpc_bridge.ledger import LedgerBusy

    c, _b = await _with_rows(world, 4)
    led, real = world.app.ledger, governance.close_by_blocks

    def busy(*_a, **_kw):
        raise LedgerBusy("the ledger is busy")

    monkeypatch.setattr(governance, "close_by_blocks", busy)
    with pytest.raises(LedgerBusy):
        await work_queue.cancel_campaign(world.app, c.campaign_id, "abort")
    monkeypatch.setattr(governance, "close_by_blocks", real)
    camp = led.campaign(c.campaign_id)
    assert camp["state"] == "closed" and led.job(camp["job_id"])["state"] != "done"
    st = await server._status(world.app, c.campaign_id)
    assert led.job(camp["job_id"])["state"] == "done" and st.phase == "closed", st


async def _closed_with_a_block_up(w, site):
    """A closed campaign a block of which turned out to be running after all: a later reading listed it again."""
    from hpc_bridge import server

    c, _b = await _with_rows(w, 4)
    [native] = site.up()
    assert (await server._cancel(w.app, c.campaign_id, "abort")).status == "down"
    site.sched.set(native, state="RUNNING")
    [row] = w.app.ledger.campaign_blocks(c.campaign_id)
    w.app.ledger.update_job(row["id"], state="running", ended_at=None)
    return c, native


async def test_a_closed_campaign_with_a_block_up_is_ended_by_a_cancel_and_is_not_down_before(world, jobs):  # noqa: F811
    from hpc_bridge import server

    c, native = await _closed_with_a_block_up(world, jobs)
    drained = await server._cancel(world.app, c.campaign_id, "drain")
    assert drained.status == "draining" and [x.job_id for x in drained.blocks_left] == [native], drained
    jobs.slow = True
    slow = await server._cancel(world.app, c.campaign_id, "abort")
    assert slow.status == "draining" and jobs.up() == [native], slow
    jobs.slow = False
    over = await server._cancel(world.app, c.campaign_id, "abort")
    assert over.status == "down" and not jobs.up() and not over.blocks_left, over
    assert world.app.ledger.campaign(c.campaign_id)["state"] == "closed"


async def test_a_closed_campaign_with_a_block_up_is_not_down_where_nothing_here_can_end_it(world, jobs):  # noqa: F811
    from hpc_bridge import server

    c, native = await _closed_with_a_block_up(world, jobs)
    world.app.state.endpoint_id = None
    for mode in ("abort", "drain"):
        out = await server._cancel(world.app, c.campaign_id, mode)
        assert out.status == "draining" and f"scancel {native}" in out.notice, out
    st = await server._status(world.app, c.campaign_id)
    assert native in st.notice and jobs.up() == [native], st
    [entry] = [x for x in (await server._status(world.app, None, active_only=True)).entries if x.id == c.campaign_id]
    assert entry.active and entry.state == "closed"


async def test_an_untied_campaign_runs_on_whatever_endpoint_of_its_facility_is_bound(world, jobs):  # noqa: F811
    """Its blocks are the facility's own: the endpoint it was opened on may be another, or gone."""
    from hpc_bridge import live_work, server, work_queue

    c, b = await _with_rows(world, 10)
    sent = len(jobs.given)
    world.app.state.endpoint_id = OTHER
    assert [x["id"] for x in work_queue.live_campaigns(world.app)] == [c.campaign_id]
    jobs.run()
    st = await server._status(world.app, b.batch_id)
    assert st.counts.done and len(jobs.given) > sent, st           # more of it went out from here
    more = await _rows(world.app, c.campaign_id, 2)
    assert more.phase != "refused", more
    await server._cancel(world.app, c.campaign_id, "drain")
    again = await server._open_campaign(world.app, campaign_id=c.campaign_id, confirm_spend=True)
    assert again.phase == "open", again
    assert (await server._cancel(world.app, c.campaign_id, "abort")).status == "down" and not jobs.up()
    assert not live_work.read(world.app).campaigns


@pytest.mark.parametrize("bound", [None, "another facility", "no login channel"])
async def test_an_untied_campaign_sends_nothing_where_its_facility_is_not_reached(
        world, jobs, bound, monkeypatch):  # noqa: F811
    """What its nodes wrote is still read."""
    from hpc_bridge import server, work_queue

    c, b = await _with_rows(world, 10)
    sent = len(jobs.given)
    if bound is None:
        world.app.state.endpoint_id = None
    elif bound == "another facility":
        world.app.machine = "elsewhere"
    else:
        monkeypatch.setattr(world.app.facility, "supported_shapes", ("compute",), raising=False)
    assert not work_queue.live_campaigns(world.app)
    jobs.run()
    st = await server._status(world.app, b.batch_id)
    assert st.counts.done == sent and len(jobs.given) == sent, st
    again = await server._open_campaign(world.app, campaign_id=c.campaign_id)
    assert (again.phase, again.reason) == ("refused", "elsewhere"), again
    refused = await server._cancel(world.app, c.campaign_id, "abort")
    assert refused.status == "refused" and jobs.up(), refused


async def test_another_facility_of_the_session_names_its_untied_campaign_with_nothing_bound_there(world, jobs):  # noqa: F811
    from hpc_bridge import elsewhere, live_work

    c, _b = await _with_rows(world, 10)
    world.app.state.endpoint_id = None
    there = elsewhere._held(world.app, live_work.read(world.app))
    assert there is not None and there.campaigns == [c.campaign_id]
    assert "connect_facility" in there.stop and f"cancel('{c.campaign_id}', 'abort')" in there.stop, there.stop


async def test_a_tied_campaign_is_its_endpoints_alone(world):  # noqa: F811
    from hpc_bridge import server, work_queue

    c, _b = await _with_rows(world, 10)
    assert [x["id"] for x in work_queue.live_campaigns(world.app)] == [c.campaign_id]
    world.app.state.endpoint_id = OTHER
    assert not work_queue.live_campaigns(world.app)
    again = await server._open_campaign(world.app, campaign_id=c.campaign_id)
    assert (again.phase, again.reason) == ("refused", "elsewhere"), again


async def test_a_restarted_server_takes_up_an_untied_campaign_from_its_record(world, jobs, monkeypatch):  # noqa: F811
    """On another endpoint of its facility, with no task groups: the rows out are read by their ids, what the pool
    cannot place is not taken for never sent, and what waits goes out on the user's yes alone."""
    from hpc_bridge import server, work_queue

    monkeypatch.setattr(work_queue, "REST_EVERY_S", 0.0)               # each look asks the pool again
    c, b = await _with_rows(world, 10)
    rows = world.app.ledger.tasks(b.batch_id, states=("in_flight",))
    assert len(rows) >= 2
    world.app.ledger.set_task_id(b.batch_id, rows[0]["idx"], rows[0]["attempt"], "")
    world.app.ledger.set_task_id(b.batch_id, rows[1]["idx"], rows[1]["attempt"], "")
    jobs.run(1)                                                      # the first is back, the second still runs
    w2 = _new_app(world)
    w2.app.state.endpoint_id = OTHER
    jobs.w = w2
    sent = len(jobs.given)
    st = await server._status(w2.app, b.batch_id)
    assert st.counts.done == 1 and st.counts.lost == 0, st
    assert st.counts.backlog == 10 - len(rows) and len(jobs.given) == sent, st
    again = await server._open_campaign(w2.app, campaign_id=c.campaign_id, confirm_spend=True)
    assert again.phase == "open", again
    for _ in range(12):
        jobs.run()
        st = await server._status(w2.app, b.batch_id)
        if st.phase == "done":
            break
    assert st.counts.done == 10 and st.counts.lost == 0, st
    assert (await server._cancel(w2.app, c.campaign_id, "abort")).status == "down" and not jobs.up()


# ---- a row that kills what runs it -----------------------------------------------------------------------------------

DIED = "parsl.executors.high_throughput.errors.ManagerLost: Task failure due to loss of manager"


def _by_itself(app, q) -> bool:
    """Whether a row on its last try is out; nothing else of its queue is then."""
    rows = [row for s in q.sent.values() for row in s.rows]
    last = [row for row in rows if app.ledger.task(row.batch_id, row.idx).get("last_try")]
    assert not last or len(rows) == 1, f"{last} went out beside others: {rows}"
    return bool(last)


async def _blocks(app, qid: str, finish, *kills: int, workers: int = 4, blocks: int = 100) -> list[list[int]]:
    """The queue's blocks one after another, `blocks` at most, until nothing is out: on each the first tasks out run
    side by side, one a worker, and a row of `kills` takes its whole node down, each task there with it. The rows on
    each block that went down."""
    from hpc_bridge import work_queue

    q, down = app.campaigns.get(qid) or app.batches[qid], []
    for _ in range(blocks):
        out = list(q.sent.values())[:workers]
        if not out:
            break
        here = [row.idx for s in out for row in s.rows]
        dies = not set(kills).isdisjoint(here)
        down += [here] if dies else []
        for s in out:
            if dies:
                s.handle.fail(TaskExecutionFailed(DIED, "0"))
            else:
                s.handle.finish(finish(s))
        await work_queue.tick(app, qid)
        _by_itself(app, q)
    return down


async def _pool_batch(w, n: int = 24, *, c=None, **kw):
    """An idempotent batch of a campaign on a facility's pool, and what runs its chunks."""
    c = c or (await _opened(w.app)).campaign
    b = await _rows(w.app, c.campaign_id, n, idempotent=True, **kw)
    [runner] = _pool_runners(w, c.token)

    def finish(sent):
        return _ran(w, runner.commands[runner.futures.index(sent.handle)])
    return c, b, finish


def _states(app, bid: str) -> dict[int, str]:
    return {r["idx"]: r["state"] for r in app.ledger.tasks(bid)}


@pytest.mark.parametrize("kills", [(0,), (7,), (0, 1), (3, 20)])
async def test_a_row_that_kills_its_block_is_the_only_one_lost(world, kills):  # noqa: F811
    """The rows beside it go down with it and are sent again with it: they are done all the same, wherever it is."""
    c, b, finish = await _pool_batch(world)
    down = await _blocks(world.app, c.campaign_id, finish, *kills)
    assert _states(world.app, b.batch_id) == {i: "lost" if i in kills else "done" for i in range(24)}
    assert [here for here in down if len(here) == 1][-len(kills):] == [[i] for i in kills]
    assert world.app.ledger.campaign(c.campaign_id)["state"] == "open"


async def test_a_row_that_kills_its_block_is_the_only_one_lost_of_a_session_batch():
    app, _rt, _runner = await _batch_app(workers=4)
    bid = (await _start(app, n=9, idempotent=True)).batch_id
    down = await _blocks(app, bid, lambda s: _ok_report(*map(int, s.key.split("."))), 2)
    assert _states(app, bid) == {i: "lost" if i == 2 else "done" for i in range(9)}
    assert sum(2 in here for here in down) == 4 and down[-1] == [2] and app.ledger.batch(bid)["state"] == "done"


async def test_a_row_is_sent_again_three_times_at_most_and_says_why(world):  # noqa: F811
    from hpc_bridge import server, work_queue

    c, b, finish = await _pool_batch(world, 6)
    down = await _blocks(world.app, c.campaign_id, finish, 0)
    row = world.app.ledger.task(b.batch_id, 0)
    assert (row["state"], row["lost_tries"], row["attempt"], work_queue.MAX_LOST_RETRIES) == ("lost", 4, 4, 3)
    assert sum(0 in here for here in down) == 4
    st = await server._status(world.app, b.batch_id, detail="page")
    assert (st.phase, st.counts.lost, st.counts.done, st.counts.backlog) == ("done", 1, 5, 0), st
    said, = [r for r in st.results if r.index == 0]
    assert said.state == "lost" and said.settled_by.startswith("evidence: "), said
    for words in ("4 times", "no try", "exit code", "by itself", "memory", "ManagerLost", f"{b.batch_id}/tasks/0/"):
        assert words in said.settled_by, (words, said.settled_by)


@pytest.mark.parametrize(("said", "tries", "last"), [
    ({"unstarted": True}, 0, 0),
    ({"error": "RuntimeError: the submit failed"}, 1, 0),
    ({"error": "the chunk could not run: no results directory"}, 1, 0),
    ({}, 1, 0),                                           # its task ended, and said nothing of the row
    ({"error": DIED, "lost": True}, 1, 0),
    ({"error": "it was killed", "lost": True, "outlived": True}, 1, 0)])
async def test_every_try_but_one_that_never_started_is_counted(world, said, tries, last):  # noqa: F811
    from hpc_bridge import work_queue
    from hpc_bridge.pool_backend import Answer

    c, b, _finish = await _pool_batch(world, 6)
    q = world.app.campaigns[c.campaign_id]
    key, sent = next(iter(q.sent.items()))
    said = {**said, "unstarted": [r.idx for r in sent.rows]} if "unstarted" in said else said
    work_queue._settle(world.app, q, key, Answer(**said), sent)
    row = world.app.ledger.task(b.batch_id, sent.rows[0].idx)
    assert (row["state"], row["lost_tries"], row["last_try"]) == ("backlog", tries, last), row


FAILS = "TaskExecutionFailed: RuntimeError: no worker here can run it"   # and names no worker that died


async def test_a_chunk_that_only_ever_fails_is_given_up_and_not_blamed_on_memory(world, monkeypatch):  # noqa: F811
    """Its rows had gone out again for ever. Four tries in all, further and further apart, and none by itself: no row
    is to blame for an error that is the whole chunk's."""
    from hpc_bridge import server, work_queue
    from hpc_bridge.pool_backend import Answer

    c, b, _finish = await _pool_batch(world, 2)
    q, led, waits = world.app.campaigns[c.campaign_id], world.app.ledger, []
    for _ in range(3):
        for key, sent in list(q.sent.items()):
            work_queue._settle(world.app, q, key, Answer(error=FAILS), sent)
        q.sent.clear()
        rows = led.tasks(b.batch_id)
        assert {(r["state"], r["last_try"]) for r in rows} == {("backlog", 0)}, rows
        waits.append(round(min(r["not_before"] for r in rows) - time.time(), -1))
        await work_queue.tick(world.app, c.campaign_id)
        assert not q.sent, "it went out again at once"
        st = await server._status(world.app, b.batch_id)
        assert "no worker here can run it" in st.reason and "again in" in st.reason, st
        led._con.execute("update task set not_before = null")
        while led.due(c.campaign_id):
            await work_queue.tick(world.app, c.campaign_id)
    assert waits == [30, 60, 120]
    for key, sent in list(q.sent.items()):
        work_queue._settle(world.app, q, key, Answer(error=FAILS), sent)
    rows = led.tasks(b.batch_id)
    assert {(r["state"], r["attempt"]) for r in rows} == {("lost", 4)}, rows
    said = rows[0]["settled_by"]
    assert "4 times" in said and "no worker here can run it" in said, said
    assert "exit code" not in said and "more memory" not in said, said


async def test_a_row_that_failed_before_and_then_kills_its_worker_has_its_last_try_by_itself(world):  # noqa: F811
    from hpc_bridge import work_queue
    from hpc_bridge.pool_backend import Answer

    c, b, _finish = await _pool_batch(world, 1)
    q, led, said = world.app.campaigns[c.campaign_id], world.app.ledger, []
    for answer in (*[Answer(error=FAILS)] * 3, *[Answer(error=DIED, lost=True)] * 2):
        for key, sent in list(q.sent.items()):
            work_queue._settle(world.app, q, key, answer, sent)
        q.sent.clear()
        led._con.execute("update task set not_before = null")
        said.append((led.task(b.batch_id, 0)["state"], led.task(b.batch_id, 0)["last_try"]))
        while led.due(c.campaign_id) and not q.sent:
            await work_queue.tick(world.app, c.campaign_id)
    assert said[:4] == [("backlog", 0)] * 3 + [("backlog", 1)] and said[4][0] == "lost", said


@pytest.mark.parametrize(("unheld", "tries"), [(False, 1), (True, 0)])
async def test_a_block_that_ended_with_a_row_counts_for_it_and_one_that_never_had_it_does_not(unheld, tries):
    from hpc_bridge import work_queue
    from hpc_bridge.pool_backend import RowRef, Verdict

    app, _rt, _runner = await _batch_app(workers=4)
    bid = (await _start(app, n=2, idempotent=True)).batch_id
    work_queue._settle_verdict(app, app.batches[bid], Verdict(rows=(RowRef(bid, 0, 1),), why="its block ended",
                                                              unheld=unheld))
    row = app.ledger.task(bid, 0)
    assert (row["state"], row["lost_tries"]) == ("in_flight" if unheld else "backlog", tries), row


@pytest.mark.parametrize(("outlived", "starts"), [(False, 4), (True, 3)])
async def test_a_row_killed_while_its_block_ran_on_is_given_up_sooner(world, outlived, starts):  # noqa: F811
    """Nothing but the row itself is left to blame."""
    from hpc_bridge import work_queue
    from hpc_bridge.pool_backend import Answer

    c, b, _finish = await _pool_batch(world, 1)
    q = world.app.campaigns[c.campaign_id]
    for n in range(1, 9):
        [(key, sent)] = q.sent.items()
        assert _by_itself(world.app, q) == (n == starts)
        work_queue._settle(world.app, q, key, Answer(error="it was killed", lost=True, outlived=outlived), sent)
        q.sent.clear()
        if world.app.ledger.task(b.batch_id, 0)["state"] != "backlog":
            break
        await work_queue.tick(world.app, c.campaign_id)
    row = world.app.ledger.task(b.batch_id, 0)
    assert (row["state"], row["lost_tries"], n) == ("lost", starts, starts), row


async def test_rows_whose_blocks_only_reached_their_end_go_out_together_again(world):  # noqa: F811
    c, b, finish = await _pool_batch(world, 8)
    q, led = world.app.campaigns[c.campaign_id], world.app.ledger
    out = len(q.sent)
    assert out > 1
    for n in (1, 2):
        await _blocks(world.app, c.campaign_id, finish, *range(8), workers=out, blocks=1)
        assert len(q.sent) == out and max(r["lost_tries"] for r in led.tasks(b.batch_id)) == n
    assert not await _blocks(world.app, c.campaign_id, finish)
    assert set(_states(world.app, b.batch_id).values()) == {"done"}


async def test_a_second_batch_waits_for_the_last_try_that_is_out_and_goes_before_the_next_one(world):  # noqa: F811
    """A second batch of the campaign, given its rows while one of the first is held back for a try of its own."""
    from hpc_bridge import work_queue

    c, b, finish = await _pool_batch(world, 2)
    q, led = world.app.campaigns[c.campaign_id], world.app.ledger
    for _ in range(3):
        await _blocks(world.app, c.campaign_id, finish, 0, 1, blocks=1)
    assert _by_itself(world.app, q)
    (_c, more, _f), held = await _pool_batch(world, 8, c=c), dict(q.sent)
    await work_queue.tick(world.app, c.campaign_id)
    assert q.sent == held and led.counts(more.batch_id)["backlog"] == 8   # nothing goes out beside it
    for s in held.values():
        s.handle.fail(TaskExecutionFailed(DIED, "0"))
    await work_queue.tick(world.app, c.campaign_id)
    out = {row.batch_id for s in q.sent.values() for row in s.rows}
    assert out == {more.batch_id} and led.counts(b.batch_id) == {**led.counts(b.batch_id), "lost": 1, "backlog": 1}
    await _blocks(world.app, c.campaign_id, finish)
    assert sorted(_states(world.app, b.batch_id).values()) == ["done", "lost"]
    assert set(_states(world.app, more.batch_id).values()) == {"done"}


async def test_a_new_size_starts_a_rows_count_again():
    from hpc_bridge import server

    app, _rt, _runner = await _batch_app(workers=4)
    bid = (await _start(app, n=2, idempotent=True)).batch_id
    led = app.ledger
    for _ in range(3):
        await _blocks(app, bid, None, 0, 1, blocks=1)
    await server._cancel(app, bid, "drain")
    await server._run_batch(app, batch_id=bid, confirm_spend=True)          # the yes alone gives it no more tries
    assert [(r["lost_tries"], r["last_try"]) for r in led.tasks(bid)] == [(3, 1)] * 2
    await server._cancel(app, bid, "drain")
    await server._run_batch(app, batch_id=bid, cores=1, memory_gb=2.0, confirm_spend=True)
    assert [(r["lost_tries"], r["last_try"]) for r in led.tasks(bid)] == [(0, 0)] * 2


async def _on_one_block(app, kills: dict[str, set[int]], *bids: str, blocks: int = 60) -> list[list[tuple[str, int]]]:
    """Batches on the session's one block, until nothing is out: the rows out run side by side, and one of `kills`
    takes the block down, each row there with it. The rows that were out together, one block or batch of results after
    another."""
    from hpc_bridge import work_queue

    def sent():
        return [(bid, s) for bid in bids if (q := app.batches.get(bid)) for s in q.sent.values()]

    went = []
    for _ in range(blocks):
        if not (out := sent()):
            for bid in bids:                             # one that let another go first: its loop comes round
                await work_queue.tick(app, bid)
        if not (out := out or sent()):
            break
        here = [(bid, row.idx) for bid, s in out for row in s.rows]
        last = [at for at in here if app.ledger.task(*at)["last_try"]]
        assert not last or len(here) == 1, f"{last} went out beside others: {here}"
        went.append(here)
        dies = any(idx in kills.get(bid, ()) for bid, idx in here)
        for _bid, s in out:
            if dies:
                s.handle.fail(TaskExecutionFailed(DIED, "0"))
            else:
                s.handle.finish(_ok_report(*map(int, s.key.split("."))))
        for bid in bids:
            await work_queue.tick(app, bid)
    return went


@pytest.mark.parametrize("killer_first", [True, False])
@pytest.mark.parametrize("n", [2, 9])
async def test_a_row_that_kills_the_block_is_the_only_one_lost_of_two_batches_on_it(killer_first, n):
    """By itself means on its block: a row of another batch beside it would be given up with it."""
    app, _rt, _runner = await _batch_app(workers=6)
    if killer_first:
        a, b = [(await _start(app, n=k, idempotent=True)).batch_id for k in (1, n)]
    else:
        b, a = [(await _start(app, n=k, idempotent=True)).batch_id for k in (n, 1)]
    went = await _on_one_block(app, {a: {0}}, *((a, b) if killer_first else (b, a)))
    assert _states(app, a) == {0: "lost"} and _states(app, b) == dict.fromkeys(range(n), "done")
    down = [here for here in went if (a, 0) in here]
    assert len(down) == 4 and down[-1] == [(a, 0)]


@pytest.mark.parametrize("first", [0, 1])
async def test_two_batches_with_only_last_tries_left_take_turns(first):
    app, _rt, _runner = await _batch_app(workers=8)
    bids = [(await _start(app, n=3, idempotent=True)).batch_id for _ in range(2)]
    all_die = {bid: {0, 1, 2} for bid in bids}
    assert [len(here) for here in await _on_one_block(app, all_die, *bids, blocks=3)] == [6, 6, 6]
    assert all(t["last_try"] for bid in bids for t in app.ledger.tasks(bid))
    went = await _on_one_block(app, {}, *(bids if first == 0 else bids[::-1]))
    assert [len(here) for here in went] == [1] * 6
    assert all(x[0][0] != y[0][0] for x, y in pairwise(went)), went
    assert all(set(_states(app, bid).values()) == {"done"} for bid in bids)


@pytest.mark.parametrize("sized", [True, False])
def test_a_last_try_has_its_block_to_itself(tmp_path, sized):
    """Two batches on one block: what `reserve` lets out, and what it says of a wait."""
    led = _ledger(tmp_path)
    a, b = [_add(led, bid, n=3, capacity=7) for bid in ("batch-00000000000a", "batch-00000000000b")]
    if sized:
        led.learn_measure("fake-eid", "uec-1", None, _block_measure().to_dict())
        for bid in (a, b):
            led.update_batch(bid, cores=1, memory_mb=100, gpus=0)

    def out(bid, n=7):
        got = led.reserve(bid, _owner(), n, uec_hash="uec-1")
        return [t.index for t in got], got.last_try, got.by_itself

    led._con.execute("update task set last_try = 1 where batch_id = ?", (a,))
    assert out(b, 1) == ([0], None, False)
    assert out(a) == ([], None, True)                                  # an ordinary row of the other batch is out
    assert led.settle(b, 0, 1, "done")
    assert out(a) == ([0], None, False)                                # one, by itself
    assert out(a) == out(b) == ([], (a, 0), False)                     # nothing beside it, of either batch
    led.update_batch(a, state="needs_confirmation")
    assert out(b) == ([1, 2], None, False)                             # its batch admits no more: it holds nobody back
    led._con.execute("update task set state = 'backlog', last_try = 1 where batch_id = ?", (b,))
    assert out(b) == ([], None, True)                                  # but another last try
    assert led.settle(a, 0, 1, "done")
    assert out(b) == ([0], None, False)


class _Beside:
    """Batches that share one block, the session's or a campaign's, whose rows of index 0 kill it: the two of one row
    each are on their last try, `first` out and `second` waiting. `one`: `first` alone, and room for one task."""

    def __init__(self, w, app, cid: str | None) -> None:
        self.w, self.app, self.cid = w, app, cid
        self.bids: list[str] = []

    @classmethod
    async def set_up(cls, w, where: str, *, one: bool = False) -> _Beside:
        if where == "campaign":
            pool = {**POOL, "max_blocks": 1} if one else POOL
            it = cls(w, w.app, (await _opened(w.app, pool)).campaign.campaign_id)
        else:
            it = cls(w, (await _batch_app(workers=1 if one else 6))[0], None)
        for _ in range(1 if one else 2):
            await it.start(1)
        for _ in range(3):
            await it.end(dies=True)
        [it.first] = {row.batch_id for s in it.sent() for row in s.rows}
        it.second = next((bid for bid in it.bids if bid != it.first), None)
        assert [it.app.ledger.task(bid, 0)["state"] for bid in it.bids if bid != it.first] == ["backlog"] * (not one)
        return it

    async def start(self, n: int):
        new = await (_start(self.app, n=n, idempotent=True) if self.cid is None else
                     _rows(self.app, self.cid, n, idempotent=True))
        self.bids.append(new.batch_id)
        return new

    def sent(self) -> list:
        queues = [self.app.campaigns[self.cid]] if self.cid else [q for b in self.bids if (q := self.app.batches.get(b))]
        return [s for q in queues for s in q.sent.values()]

    async def end(self, *, dies: bool = False) -> None:
        for s in self.sent():
            if dies:
                s.handle.fail(TaskExecutionFailed(DIED, "0"))
            elif self.cid is None:
                s.handle.finish(_ok_report(*map(int, s.key.split("."))))
            else:
                [runner] = [r for r in self.w.compute if s.handle in r.futures]
                s.handle.finish(_ran(self.w, runner.commands[runner.futures.index(s.handle)]))
        await self.tick()

    async def tick(self) -> None:
        from hpc_bridge import work_queue

        for qid in [self.cid] if self.cid else self.bids * 2:   # twice: one may let another go first
            await work_queue.tick(self.app, qid)


@pytest.mark.parametrize("where", ["campaign", "session"])
async def test_a_batch_that_waits_for_a_last_try_says_so_and_how_to_stop_waiting(world, where):  # noqa: F811
    from hpc_bridge import server

    it = await _Beside.set_up(world, where)
    more = await it.start(4)
    await it.tick()
    st = await server._status(it.app, more.batch_id)
    for said in (more, st):
        assert (said.phase, said.counts.backlog, said.counts.in_flight) == ("waiting", 4, 0), said
        for words in ("row 0", it.first, "last one, by itself", "when it has ended", f"cancel('{it.first}', 'abort')"):
            assert words in said.reason and words in said.notice, (words, said)
        assert "beside it" not in said.notice, said.notice   # nothing promises that here
        assert said.notice.count("by itself") == 1, said.notice
    own = await server._status(it.app, it.first)
    assert own.phase == "admitting" and "by itself" not in (own.notice or ""), own   # nothing of it waits
    await it.end()                                       # and it is said no longer once the row has ended
    st = await server._status(it.app, more.batch_id)
    assert st.counts.in_flight and "by itself" not in f"{st.reason} {st.notice}", st


async def test_a_campaigns_status_says_that_its_rows_wait_for_a_last_try(world):  # noqa: F811
    from hpc_bridge import server

    it = await _Beside.set_up(world, "campaign")
    st = await server._status(it.app, it.cid)
    assert st.counts.backlog == 1 and "by itself" in st.notice and it.first in st.notice, st


async def test_a_batch_whose_last_try_waits_for_the_block_says_so():
    """Another batch's rows are out, with room beside them: this one's needs the block to itself."""
    from hpc_bridge import server

    app, _rt, _runner = await _batch_app(workers=6)
    a = (await _start(app, n=1, idempotent=True)).batch_id
    await _on_one_block(app, {a: {0}}, a, blocks=2)
    b = (await _start(app, n=2, idempotent=True)).batch_id
    await _on_one_block(app, {a: {0}}, b, a, blocks=1)
    assert app.ledger.counts(b)["in_flight"] == 2 and app.ledger.task(a, 0)["last_try"]
    st = await server._status(app, a)
    assert (st.phase, st.counts.backlog) == ("waiting", 1), st
    assert "by itself" in st.reason and b in st.reason, st


@pytest.mark.parametrize(("where", "how"), [("campaign", "drain"), ("campaign", "abort"), ("session", "drain"),
                                            ("session", "abort"), ("session", "pause")])
async def test_a_last_try_whose_batch_admits_no_more_holds_back_only_another_last_try(world, where, how):  # noqa: F811
    from hpc_bridge import server, work_queue

    it = await _Beside.set_up(world, where)
    led = it.app.ledger
    more = await it.start(4)
    assert not led.counts(more.batch_id)["in_flight"]
    if how == "pause":
        work_queue.pause(it.app, it.first, "the user's word")
    else:
        await server._cancel(it.app, it.first, how)
    await it.tick()
    assert led.task(it.first, 0)["state"] == "in_flight"                 # it runs on, and may never answer
    for _ in range(6):
        if not (out := [s for s in it.sent() if s.rows[0].batch_id == more.batch_id]):
            break
        assert led.task(it.second, 0)["state"] == "backlog"
        for s in out:
            if it.cid is None:
                s.handle.finish(_ok_report(*map(int, s.key.split("."))))
            else:
                [runner] = [r for r in world.compute if s.handle in r.futures]
                s.handle.finish(_ran(world, runner.commands[runner.futures.index(s.handle)]))
        await it.tick()
    assert set(_states(it.app, more.batch_id).values()) == {"done"}
    assert led.task(it.second, 0)["state"] == "backlog" and len(it.sent()) == 1
    await it.end()
    assert led.task(it.first, 0)["state"] in ("done", "cancelled")
    assert led.task(it.second, 0)["state"] == "in_flight"
    await it.end()
    assert _states(it.app, it.second) == {0: "done"}


@pytest.mark.parametrize("left", ["submit_unknown", "presumed_lost"])
@pytest.mark.parametrize("where", ["campaign", "session"])
async def test_a_last_try_waits_for_no_row_of_unknown_fate(world, where, left):  # noqa: F811
    """Nothing may ever settle such a row: a last try that waited for it would never go out."""
    it = await _Beside.set_up(world, where)
    led = it.app.ledger
    assert led.settle(it.first, 0, led.task(it.first, 0)["attempt"], left, unknown_since=time.time())
    await it.tick()
    assert led.task(it.first, 0)["state"] == left and led.task(it.second, 0)["state"] == "in_flight"


@pytest.mark.parametrize("mep", [True, False])
async def test_a_failed_submit_of_a_batch_since_ended_holds_no_last_try_back(mep):
    from hpc_bridge import server, work_queue

    app, _rt, runner = await _batch_app(workers=6, mep=mep)
    runner.fail_submit_of = {0}
    gone = (await _start(app, n=1)).batch_id
    for _ in range(3):
        await work_queue.tick(app, gone)
    await server._cancel(app, gone, "abort")
    assert _states(app, gone) == {0: "submit_unknown"} and app.ledger.batch(gone)["state"] == "cancelled"
    bid = (await _start(app, n=2, idempotent=True)).batch_id
    await _on_one_block(app, {bid: {0}}, bid)
    assert _states(app, bid) == {0: "lost", 1: "done"}


def test_rows_of_unknown_fate_keep_their_slots_from_a_last_try(tmp_path):
    led = _ledger(tmp_path)
    a, b, c = [_add(led, f"batch-00000000000{x}", n=3, capacity=3) for x in "abc"]

    def out(bid, n=3):
        got = led.reserve(bid, _owner(), n, uec_hash="uec-1")
        return [t.index for t in got], got.holders, got.by_itself

    assert out(b, 2) == ([0, 1], {}, False)
    for idx in (0, 1):
        assert led.settle(b, idx, 1, "submit_unknown", unknown_since=1.0)
    led._con.execute("update task set last_try = 1 where batch_id = ?", (a,))
    assert out(c, 1) == ([0], {}, False)
    assert out(a) == ([], {c: 1}, True)                                 # it waits for the row in flight alone
    assert led.settle(c, 0, 1, "submit_unknown", unknown_since=1.0)
    assert out(a) == ([], {b: 2, c: 1}, False)                          # the window is full of the others
    assert led.settle(c, 0, 1, "submit_unknown", unheld="its block ended")
    assert out(a) == ([0], {}, False)


@pytest.mark.parametrize(("where", "one"), [("campaign", False), ("session", False), ("campaign", True),
                                            ("session", True)])
async def test_what_still_waits_once_the_last_trys_batch_is_drained_has_a_reason(world, where, one):  # noqa: F811
    """Rows that go out all the same are not all of them: another last try waits on, and so does any row where the
    slice has room for one task. Each says for what, and what is said to end the wait ends it."""
    from hpc_bridge import server

    it = await _Beside.set_up(world, where, one=one)
    waits = (await it.start(4)).batch_id if one else it.second
    await server._cancel(it.app, it.first, "drain")
    for _ in range(3):
        await it.tick()
    st = await server._status(it.app, waits)
    assert (st.phase, st.counts.in_flight, bool(st.counts.backlog)) == ("waiting", 0, True), st
    assert st.reason and st.reason in st.notice and st.reason == st.reason.strip(), st
    assert ("by itself" in st.reason) == (not one), st.reason
    assert it.first in st.reason and "cancel('<id>', 'abort')" in st.reason, st.reason
    if where == "campaign" and not one:
        whole = await server._status(it.app, it.cid)
        assert "by itself" in whole.notice, whole.notice
    await it.end()
    st = await server._status(it.app, waits)
    assert st.counts.in_flight and st.reason is None and "by itself" not in st.notice, st


async def test_a_last_try_that_waits_for_its_campaigns_blocks_says_so(world, monkeypatch):  # noqa: F811
    """Nothing is in flight that it could wait for: the pool keeps it back, and the pool's reason is the one given."""
    from hpc_bridge import server

    it = await _Beside.set_up(world, "campaign")
    monkeypatch.setattr(it.app.campaigns[it.cid].backend, "room", lambda *_a: Wait("no block of it has started yet"))
    await it.end()
    st = await server._status(it.app, it.second)
    assert (st.phase, st.counts.backlog, st.reason) == ("waiting", 1, "Its rows wait: no block of it has started yet."), st
    whole = await server._status(it.app, it.cid)
    assert "by itself" not in st.notice + whole.notice, whole.notice


async def test_what_was_said_of_a_last_try_is_not_said_once_the_block_itself_admits_nothing():
    """The last try ended, and the block has too little time left for another row: only that is said."""
    from hpc_bridge import server, work_queue

    app, _rt, _runner = await _batch_app(workers=6)
    a = (await _start(app, n=1, idempotent=True)).batch_id
    await _on_one_block(app, {a: {0}}, a, blocks=3)
    assert app.ledger.task(a, 0)["last_try"]
    b = (await _start(app, n=3, idempotent=True, walltime=60.0)).batch_id
    assert "by itself" in (await server._status(app, b)).reason
    app.batches[b].next_block = True
    for bid in (a, b):
        app.batches[bid].backend.block_end_at = work_queue._now() + 30
    await _on_one_block(app, {}, a, b, blocks=1)
    st = await server._status(app, b)
    assert (st.phase, st.counts.backlog) == ("waiting", 3) and "too little for a row" in st.reason, st
    assert "by itself" not in f"{st.reason} {st.notice}", st
