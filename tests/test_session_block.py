"""The session's compute block as the place a batch's rows run (`session_block.SessionBlock`): what it answers the queue
that asks, on its own. What a batch makes of the answers is tests/test_batch_phase1.py's and its neighbours'."""
from __future__ import annotations

import ast
import asyncio
import inspect
from pathlib import Path
from types import SimpleNamespace

import pytest
from globus_compute_sdk.errors import TaskExecutionFailed

from hpc_bridge import ledger_session, live_work, pool_backend, row_engine, session_block, warmth, work_queue
from hpc_bridge.context import ShapeRuntime
from hpc_bridge.ledger import LedgerBusy
from hpc_bridge.pool_backend import Pause, Queue, Room, RowRef, Wait
from hpc_bridge.session_block import SessionBlock
from tests.support.runners import _Res
from tests.test_batch_phase1 import _batch_app, _login_fake, _login_through, _ok_report, _start

SRC = Path(session_block.__file__).parent


def _imports(name: str) -> set[str]:
    """Every sibling module `name` imports anywhere in it, a lazy import too."""
    out: set[str] = set()
    for n in ast.walk(ast.parse((SRC / f"{name}.py").read_text())):
        if isinstance(n, ast.ImportFrom) and n.level:
            out |= {a.name for a in n.names} if n.module is None else {n.module.split(".")[0]}
        elif isinstance(n, ast.ImportFrom) and (n.module or "").startswith("hpc_bridge"):
            out |= {a.name for a in n.names} if n.module == "hpc_bridge" else {str(n.module).split(".")[1]}
    return out


# ---- where it sits ---------------------------------------------------------------------------------------------------

def test_no_module_under_the_queue_imports_it():
    """RATCHET. `connect`, `commands` and `bring_up` see a batch only through the protocol (`live_work`), so none of
    them imports the queue or the block under it; and neither `pool_backend` nor the block knows who asks."""
    above = {"work_queue", "backends", "server", "core", "stopping", "commands", "connect", "bring_up"}
    for name in ("pool_backend", "task_polls", "session_block"):
        assert not _imports(name) & above, (name, _imports(name) & above)
    assert {p.stem for p in SRC.glob("*.py") if "session_block" in _imports(p.stem)} == {"backends"}
    importers = {p.stem for p in SRC.glob("*.py") if "work_queue" in _imports(p.stem)}
    assert importers == {"core", "stopping"}


def test_it_answers_everything_a_queue_asks():
    asked = {n: f for n, f in vars(pool_backend.RowBackend).items() if inspect.isfunction(f) and not n.startswith("_")}
    assert "room" in asked and "look" in asked
    for name, want in asked.items():
        have = getattr(SessionBlock, name, None)
        assert have is not None, name
        assert list(inspect.signature(have).parameters) == list(inspect.signature(want).parameters), name


# ---- admission -------------------------------------------------------------------------------------------------------

async def _up(**kw):
    """A batch of six rows on a confirmed block, its first window out: (app, rt, runner, its queue, its block)."""
    app, rt, runner = await _batch_app(**kw)
    out = await _start(app, n=6)
    q = app.batches[out.batch_id]
    assert isinstance(q, Queue) and isinstance(q.backend, SessionBlock)
    return app, rt, runner, q, q.backend


def _room(app, q):
    return q.backend.room(app, q, ledger_session.ledger_of(app).batch(q.id))


async def test_the_window_is_the_workers_less_the_one_kept_for_the_session():
    app, _rt, _runner, q, block = await _up(workers=4)
    room = _room(app, q)
    assert isinstance(room, Room) and (room.window, room.check_left) == (3, False)
    assert room.slot is not None and room.slot.cores == 1
    assert len(q.sent) == 3 and block.config_hash() == pool_backend.uec_hash(app.shapes["compute"])
    facts = block.facts()
    assert facts.job == "101" and facts.left_s is not None and 0 < facts.left_s <= 900


@pytest.mark.parametrize(("end", "answer"), [
    (lambda app, rt: warmth._mark_reaped(app, rt, "found gone", None), Pause),
    (lambda app, rt: setattr(rt, "spend_confirmed", False), Pause),
    (lambda app, rt: setattr(rt.block, "may_be_queued", "a submit that may have queued its job"), Pause),
    (lambda app, rt: app.shapes.pop("compute"), Pause),
    (lambda app, rt: app.shapes.update(compute=ShapeRuntime(user_endpoint_config=dict(rt.user_endpoint_config),
                                                            spend_confirmed=True)), Pause),
], ids=["reaped", "unconfirmed", "held", "released", "another block"])
async def test_a_block_that_can_take_no_row_pauses_the_queue(end, answer):
    app, rt, _runner, q, _block = await _up()
    assert isinstance(_room(app, q), Room)
    end(app, rt)
    assert isinstance(_room(app, q), answer)


async def test_a_block_about_to_end_pauses_and_one_of_unknown_end_waits():
    app, _rt, _runner, q, block = await _up()
    block.block_end_at = session_block._now() + 60 + row_engine.MARGIN_S - 5     # the rows' walltime is 60 s
    assert isinstance(_room(app, q), Pause)
    q.next_block = True                                                         # the user's yes covers the next one
    assert isinstance(_room(app, q), Wait)
    block.block_end_at, q.next_block = None, False
    block._note_block = lambda _app, _rt: None                                  # no check has said
    assert isinstance(_room(app, q), Wait)


# ---- what is out -----------------------------------------------------------------------------------------------------

async def test_a_task_is_counted_on_its_block_once_and_given_back_once():
    app, rt, _runner, q, block = await _up()
    assert rt.batch_inflight == rt.block.rows == len(q.sent) == 2
    sent = q.sent["0.1"]
    assert sent.rows == (RowRef(q.id, 0, 1),) and sent.note.rt is rt and sent.note.block is rt.block
    block.dropped(app, sent)
    block.dropped(app, sent)
    assert rt.batch_inflight == rt.block.rows == 1


async def test_a_refusal_says_so_and_ends_only_the_block_the_task_went_out_on():
    app, rt, _runner, q, block = await _up()
    sent = q.sent["0.1"]
    refusal = _Res(86, "", f"HPCB_WRONG_BLOCK {sent.note.guard.nonce} 102\n")
    # pulled after a restart, or sent to an earlier block: nothing is said of the one confirmed now
    unknown = block.read(app, q, None, refusal)
    assert unknown.refused and unknown.pause is None and not unknown.reports and rt.reap.why is None
    mine = block.read(app, q, sent, refusal)
    assert mine.refused and mine.pause is not None and not mine.reports and rt.reap.why is None
    # what a refusal says is its own answer's: others read before the queue has settled this one take nothing from it
    other = q.sent["1.1"]
    second = block.read(app, q, other, _Res(86, "", f"HPCB_WRONG_BLOCK {other.note.guard.nonce} 103\n"))
    block.learn(app, q, None, block.read(app, q, None, refusal))
    assert rt.reap.why is None and block.relaunched == []
    block.learn(app, q, sent, mine)              # the queue has settled the row: only now is the block marked gone
    assert rt.reap.why is not None and "job 102" in rt.reap.why and block.relaunched == ["102"]
    block.learn(app, q, other, second)
    assert block.relaunched == ["102", "103"]


async def test_a_refused_row_is_settled_before_its_block_is_marked_gone(monkeypatch):
    """Marking the block retires its config in the ledger, which raises while the ledger is busy: the row that was
    refused must not be left out by it, and the next pass retires the config."""
    app, _rt, _runner, q, block = await _up()

    def busy(*_a):
        raise LedgerBusy("busy")

    sent, led = q.sent["0.1"], ledger_session.ledger_of(app)
    sent.handle.finish(_Res(86, "", f"HPCB_WRONG_BLOCK {sent.note.guard.nonce} 102\n"))
    with monkeypatch.context() as m:
        m.setattr(live_work, "retire_all", busy)
        with pytest.raises(LedgerBusy):
            await work_queue.tick(app, q.id)
    assert led.task(q.id, 0)["state"] == "backlog" and not led.retired("fake-eid", block.config_hash())
    await work_queue.tick(app, q.id)
    row = led.task(q.id, 0)
    assert (row["state"], row["attempt"]) == ("backlog", 1) and "0.1" not in q.sent
    assert led.retired("fake-eid", block.config_hash()) and "reaped" in led.batch(q.id)["pause_reason"]


async def test_only_a_result_of_this_block_is_proof_of_life_for_it():
    app, rt, _runner, q, block = await _up()
    sent, was = q.sent["0.1"], rt.block.warm_confirmed_at
    answer = block.read(app, q, sent, _ok_report(0, remaining_s=500.0))
    assert [r.index for r in answer.reports] == [0] and answer.refused is None
    sent.note.block = None                                                      # not known which block it ran on
    block.learn(app, q, sent, answer)
    assert rt.block.warm_confirmed_at == was and block.block_job == "101"
    left = block.remaining()
    assert left is not None and left <= 500
    sent.note.block = rt.block
    block.learn(app, q, sent, answer)
    assert rt.block.warm_confirmed_at not in (None, was)


async def test_a_failure_of_the_channel_here_is_no_answer_and_a_lost_worker_is_evidence():
    _app, _rt, runner, _q, block = await _up()
    lost = block.failure(TaskExecutionFailed("parsl.executors.high_throughput.errors.ManagerLost: lost", "0"))
    assert lost is not None and lost.lost and lost.error
    other = block.failure(TaskExecutionFailed("ValueError: the task raised", "0"))
    assert other is not None and not other.lost and block.runner is runner
    assert block.failure(RuntimeError("SDK thread quit unexpectedly.")) is None
    assert block.runner is None and block.old_runners == [runner]               # what is out on it may still answer


async def test_no_call_sees_a_lost_row_whose_task_is_not_kept_as_evidence(monkeypatch):
    """The scheduler says the block ended. A task on it still counts at the service, so a stop has to wait for it
    (`AppCtx.sent_checks`): between keeping it and settling its row nothing is awaited, so whatever else runs in this
    process sees both or neither."""
    from hpc_bridge import work_queue

    _login_through(monkeypatch, _login_fake([]))
    app, _rt, _runner, q, _block = await _up()
    led = ledger_session.ledger_of(app)
    led._con.execute("update task set admitted_at = admitted_at - 600 where batch_id = ?", (q.id,))
    seen: list[tuple[int, int]] = []

    async def anyone_else():
        while True:
            seen.append((led.counts(q.id)["lost"], len(app.sent_checks.get("fake-eid", []))))
            await asyncio.sleep(0)

    other = asyncio.create_task(anyone_else())
    try:
        await work_queue.tick(app, q.id)
        await asyncio.sleep(0)
    finally:
        other.cancel()
    assert seen[-1] == (2, 2), seen[-1]
    assert set(seen) <= {(0, 0), (2, 2)}, set(seen)


# ---- its end ---------------------------------------------------------------------------------------------------------

async def test_closing_it_closes_its_runner_and_stops_nothing():
    _app, _rt, runner, q, block = await _up()
    closed: list[str] = []
    runner.close = lambda: closed.append("runner")
    block.old_runners.append(SimpleNamespace(close=lambda: closed.append("an earlier config's")))
    out = dict(q.sent)
    block.close()
    assert sorted(closed) == ["an earlier config's", "runner"] and not block.old_runners
    assert q.sent == out                                                        # the rows' tasks go on without us
    SessionBlock("batch-000000000001", None).close()                            # it never had one


async def test_a_runner_that_will_not_close_does_not_fail_the_loop_of_a_batch_that_ended():
    app, _rt, runner = await _batch_app(workers=3)
    out = await _start(app, 2)
    for i in range(2):
        runner.futures[i].finish(_ok_report(i))

    def refuses() -> None:
        raise RuntimeError("already shut down")

    runner.close = refuses
    await asyncio.wait_for(work_queue._loop(app, out.batch_id), timeout=10)          # returns, and raises nothing
    assert ledger_session.ledger_of(app).batch(out.batch_id)["state"] == "done"
