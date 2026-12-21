"""A node's give-back and a closing swarm's polls (the reviews of 2026-12-08; vault `Planned/Agent swarms.md` §13
"Phase 5", `Modules/swarm_nodes.md`). Each written failing first against 379d9c8, but the guards marked so.

1. A slow give-back signalled the next worker's command. W1's give-back waits on its counterpart's `status`;
   meanwhile the coordinator gives the node back and assigns it to W2, and W2 starts a command. W1's `status` then saw
   W2's command running and sent TERM, which hit W2's work; only after that did W1's call find the handle retired. Now
   the node is read again just before its signal, and nothing is sent once it holds W1's handle no more. (A narrow
   window remains, from that read to the signal's arrival; the full fix — the node checks a signal's handle itself —
   is a follow-up.)
2. A give-back while the swarm was `closing` (drained by its coordinator, its job still billing) answered `down`,
   `blocks_left=[]`, "already given back (drained with the swarm)" — while a close that landed during the give-back
   answered `draining`. Now one switch on the swarm's state: open — already given back; closing — `draining`, its job
   in `blocks_left`, "its job is being ended"; closed — `down`. Never `down` with nothing left while the job can bill.
3. In an open swarm, the already-given-back answer did not say the node is still billed with the job, while a fresh
   give-back did. Now both say it, and both name the job in `blocks_left`.
4. A closing swarm refused every poll (`swarm_closed`), so a command that checkpointed and ended in the drain's grace
   (D15: checkpoint, then end) could not be read while its node was up. Now a poll of a command already sent, whose
   outcome has not reached its agent, is read while the swarm is closing; a new command is still refused, and after
   the job ends the ended answer stands.
5. The "could not read" refusal (a swarm's doors) said "Send it again; if this goes on, restart hpc-bridge": it now
   also says to write it more simply (never to put it in a script, which the guard does not read).
6. A node's count, or its state, written after another process's close had ended it: a closing swarm's poll whose
   answer lands as `finish_swarm` commits left the node `ended` with `running 1`, and a drained node's free after its
   reset turned an `ended` node `free`. Neither write touches an `ended` node now.
"""
from __future__ import annotations

import asyncio

import pytest

from tests.swarm_world import pbs_world
from tests.test_swarm_phase2 import COORD, W1, W2, _call, _fake_globus, _ledger, _opened, _world
from tests.test_swarm_phase3 import _as, _assign, _on, _running
from tests.test_swarm_phase3 import pytestmark as _phase3_marks
from tests.test_swarm_pilot import _login_exec, _reset_all, _unreadable

pytestmark = _phase3_marks


def _node_of(sid: str, handle: str) -> dict:
    led = _ledger()
    idx = led.swarm_handle(handle)["idx"]
    return next(n for n in led.swarm_nodes(sid) if n["idx"] == idx)


def _gated_status(w, monkeypatch) -> asyncio.Event:
    """The first `status` asked of any counterpart waits until the returned event is set (a slow give-back)."""
    real, gate, asked = w.exchange.call, asyncio.Event(), []

    async def call(cp, action, args, *, timeout=10.0):
        if action == "status" and not asked:
            asked.append(cp)
            await gate.wait()
        return await real(cp, action, args, timeout=timeout)

    monkeypatch.setattr(w.exchange, "call", call)
    return gate


# ================================================================================================================
# 1. A give-back reads its node again before it signals it
# ================================================================================================================

@pytest.mark.slow
async def test_a_slow_give_back_never_signals_the_next_workers_command(tmp_path, monkeypatch):
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    try:
        sid = (await _running(w, g, monkeypatch)).swarm.swarm_id
        h1 = (await _assign(w, sid, "w1")).handle
        assert (await _on(w, W1, h1, "echo hi")).phase == "complete"
        gate = _gated_status(w, monkeypatch)
        first = asyncio.create_task(_as(w.app, W1, "cancel", id=h1))    # W1's give-back waits on its counterpart…
        await asyncio.sleep(0.05)
        await _as(w.app, COORD, "cancel", id=h1)                          # …the coordinator gives the node back…
        h2 = (await _assign(w, sid, "w2")).handle                         # …and gives a node to W2…
        run = await _on(w, W2, h2, "sleep 600")                           # …which starts a command there
        assert run.phase == "running", run
        theirs = str(_node_of(sid, h2)["counterpart"])
        sent = len(w.exchange.calls)
        gate.set()
        out = await first
        hit = [c for c in w.exchange.calls[sent:] if c[0] == theirs and c[1] in ("signal", "reset")]
        assert hit == [], hit                                             # nothing of W1's give-back reached W2's node
        still = await _as(w.app, W2, "poll_task", task_id=run.task_id)
        assert still.phase == "running", still                            # W2's command still runs
        notice = out.notice or ""
        assert out.status == "down" and "Nothing was sent" in notice and "assign_node" not in notice, out
        assert "given back by the coordinator" in notice and "still billed" in notice, notice
    finally:
        _reset_all(w)


# ================================================================================================================
# 2. A give-back of a retired handle answers by the swarm's state: closing is `draining`, never `down`
# ================================================================================================================

@pytest.mark.slow
@pytest.mark.parametrize("when", ["before", "during"])   # "during": green on 379d9c8 too (a guard)
async def test_a_give_back_while_the_swarm_drains_answers_draining_with_its_job(tmp_path, monkeypatch, when):
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    try:
        opened = await _running(w, g, monkeypatch)
        sid, native = opened.swarm.swarm_id, opened.job.native_id
        h = (await _assign(w, sid, "w1")).handle
        assert (await _on(w, W1, h, "sleep 600")).phase == "running"
        if when == "before":
            assert (await _as(w.app, COORD, "cancel", id=sid, mode="drain")).status == "draining"
        else:
            real = w.exchange.call

            async def call(cp, action, args, *, timeout=10.0):
                if action == "status":                     # the coordinator's drain lands during the give-back
                    other = _ledger()
                    other.close_swarm(sid, reason="drained by its coordinator (cancel)", drain_at=w.clock.t)
                    other.close()
                return await real(cp, action, args, timeout=timeout)

            monkeypatch.setattr(w.exchange, "call", call)
        out = await _as(w.app, W1, "cancel", id=h)
        assert _ledger().swarm(sid)["state"] == "closing"
        notice = out.notice or ""
        assert out.status == "draining", out                               # never `down` while its job can bill
        assert [b.job_id for b in out.blocks_left] == [native], out.blocks_left
        assert "being ended" in notice and sid in notice, notice
        assert "assign_node" not in notice and "already given back" not in notice, notice
    finally:
        _reset_all(w)


@pytest.mark.slow
async def test_a_give_back_after_the_swarm_closed_answers_down(tmp_path, monkeypatch):
    """A guard (green on 379d9c8 too): once the swarm is closed, nothing of it bills — `down`."""
    from hpc_bridge import swarm_nodes

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    try:
        sid = (await _running(w, g, monkeypatch)).swarm.swarm_id
        h = (await _assign(w, sid, "w1")).handle
        assert (await _on(w, W1, h, "echo hi")).phase == "complete"
        assert (await _as(w.app, COORD, "cancel", id=sid, mode="abort")).status in ("draining", "down")
        for _ in range(6):
            if _ledger().swarm(sid)["state"] == "closed":
                break
            await swarm_nodes.tick(w.app)
        assert _ledger().swarm(sid)["state"] == "closed"
        out = await _as(w.app, W1, "cancel", id=h)
        assert out.status == "down" and out.blocks_left == [], out
        assert "closed" in (out.notice or "") and "assign_node" not in (out.notice or ""), out.notice
    finally:
        _reset_all(w)


# ================================================================================================================
# 3. In an open swarm, a give-back of a retired handle says the node is still billed, as a fresh one does
# ================================================================================================================

@pytest.mark.slow
async def test_a_second_give_back_in_an_open_swarm_says_the_node_is_still_billed(tmp_path, monkeypatch):
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    try:
        opened = await _running(w, g, monkeypatch)
        sid, native = opened.swarm.swarm_id, opened.job.native_id
        h = (await _assign(w, sid, "w1")).handle
        assert (await _on(w, W1, h, "echo hi")).phase == "complete"
        first = await _as(w.app, W1, "cancel", id=h)
        again = await _as(w.app, W1, "cancel", id=h)
        assert first.status == "down" and "still billed" in (first.notice or ""), first
        assert again.status == "down" and "already given back" in (again.notice or ""), again
        assert "still billed" in (again.notice or "") and native in (again.notice or ""), again.notice
        assert [b.job_id for b in again.blocks_left] == [b.job_id for b in first.blocks_left] == [native], again
    finally:
        _reset_all(w)


# ================================================================================================================
# 4. A closing swarm's commands already sent can be polled (D15: checkpoint, then end)
# ================================================================================================================

CHECKPOINTS = "trap 'echo checkpointed; exit 0' TERM; sleep 600 & wait"


@pytest.mark.slow
async def test_a_command_that_checkpoints_in_the_drains_grace_can_be_read(tmp_path, monkeypatch):
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    try:
        sid = (await _running(w, g, monkeypatch)).swarm.swarm_id
        h = (await _assign(w, sid, "w1")).handle
        run = await _on(w, W1, h, CHECKPOINTS)
        assert run.phase == "running", run
        assert (await _as(w.app, COORD, "cancel", id=sid, mode="drain")).status == "draining"   # TERM, the grace
        assert _ledger().swarm(sid)["state"] == "closing"
        got = await _as(w.app, W1, "poll_task", task_id=run.task_id, wait=5)
        assert got.phase == "complete" and got.exit_code == 0 and "checkpointed" in got.stdout, got
    finally:
        _reset_all(w)


@pytest.mark.slow
async def test_a_closing_swarm_still_refuses_a_new_command_and_anothers_poll(tmp_path, monkeypatch):
    """A guard (green on 379d9c8 too): a poll is no new command — but a new command is, and another agent's poll of a
    worker's command is not its own."""
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    try:
        sid = (await _running(w, g, monkeypatch)).swarm.swarm_id
        h = (await _assign(w, sid, "w1")).handle
        run = await _on(w, W1, h, "sleep 600")
        assert run.phase == "running", run
        assert (await _as(w.app, COORD, "cancel", id=sid, mode="drain")).status == "draining"
        calls = len(w.exchange.calls)
        new = await _on(w, W1, h, "echo new")
        assert new.phase == "refused" and new.reason == "swarm_closed", new
        for other in (W2, COORD, None):
            got = await _as(w.app, other, "poll_task", task_id=run.task_id)
            assert got.phase == "refused", (other, got)
        assert not [c for c in w.exchange.calls[calls:] if c[1] in ("run", "poll")], w.exchange.calls[calls:]
    finally:
        _reset_all(w)


@pytest.mark.slow
async def test_after_the_job_ends_a_poll_of_a_command_left_unread_says_it_ended_with_it(tmp_path, monkeypatch):
    """A guard (green on 379d9c8 too): once the swarm's job has ended, a command whose outcome never reached its agent
    answers as ended with the job, with no result — the closing swarm's reading never stands in for it."""
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    try:
        sid = (await _running(w, g, monkeypatch)).swarm.swarm_id
        h = (await _assign(w, sid, "w1")).handle
        run = await _on(w, W1, h, "sleep 600")
        assert run.phase == "running", run
        assert (await _as(w.app, COORD, "cancel", id=sid, mode="drain")).status == "draining"
        other = _ledger()
        other.finish_swarm(sid, reason="drained by its coordinator (cancel)")
        other.close()
        calls = len(w.exchange.calls)
        got = await _as(w.app, W1, "poll_task", task_id=run.task_id)
        assert got.phase == "failed" and "ended with" in (got.notice or "") and "no result" in got.notice, got
        assert len(w.exchange.calls) == calls
    finally:
        _reset_all(w)


# ================================================================================================================
# 5. A command a swarm's door could not read: send it again, or write it more simply — never a script
# ================================================================================================================

@pytest.mark.slow
async def test_a_node_command_that_could_not_be_read_is_told_to_write_it_more_simply(tmp_path, monkeypatch):
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    try:
        sid = (await _running(w, g, monkeypatch)).swarm.swarm_id
        h = (await _assign(w, sid, "w1")).handle
        _unreadable(monkeypatch)
        notice = (await _on(w, W1, h, "echo hi")).notice or ""
        assert "could not read" in notice and "write it more simply" in notice, notice
        assert "script" not in notice, notice
    finally:
        _reset_all(w)


@pytest.mark.slow
@pytest.mark.parametrize("agent", [COORD, W1], ids=["coordinator", "worker"])
async def test_a_login_command_that_could_not_be_read_is_told_to_write_it_more_simply(tmp_path, monkeypatch, agent):
    g = _fake_globus(monkeypatch)
    w = _world(tmp_path)
    await _opened(w, g)
    _unreadable(monkeypatch)
    _login_exec(w)
    for tool, args in (("run_shell", {"shape": "login"}), ("login_shell", {})):
        notice = (await _call(w.app, tool, agent=agent, command="echo free", **args)).notice or ""
        assert "could not read" in notice and "write it more simply" in notice, (tool, notice)
        assert "script" not in notice, (tool, notice)


# ================================================================================================================
# 6. A write that lands after another process's close never touches the `ended` node
# ================================================================================================================

@pytest.mark.slow
async def test_a_drained_nodes_free_never_reopens_a_node_its_swarms_end_closed(tmp_path, monkeypatch):
    """A node given back with its command still running drains; after the grace the owner's loop resets it — and just
    then another process ends the swarm's job (finish_swarm). The loop's free leaves the node `ended`, never `free`."""
    from hpc_bridge import swarm_nodes, swarm_sched

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    try:
        sid = (await _running(w, g, monkeypatch)).swarm.swarm_id
        h = (await _assign(w, sid, "w1")).handle
        assert (await _on(w, W1, h, "trap '' TERM; sleep 600")).phase == "running"     # ignores TERM: still runs
        idx = _node_of(sid, h)["idx"]
        assert (await _as(w.app, W1, "cancel", id=h)).status == "draining"
        real = w.exchange.call

        async def call(cp, action, args, *, timeout=10.0):
            got = await real(cp, action, args, timeout=timeout)
            if action == "reset":                          # the job ends as the reset's answer comes back
                other = _ledger()
                other.finish_swarm(sid, reason="its job ended on its own (exit 0)")
                other.close()
            return got

        monkeypatch.setattr(w.exchange, "call", call)
        w.clock.advance(swarm_sched._grace() + 1)
        await swarm_nodes.tick(w.app)
        n = next(x for x in _ledger().swarm_nodes(sid) if x["idx"] == idx)
        assert (n["state"], n["running"]) == ("ended", 0), n
    finally:
        _reset_all(w)


@pytest.mark.slow
async def test_a_closing_polls_answer_racing_the_jobs_end_never_leaves_an_ended_node_running(tmp_path, monkeypatch):
    """A poll a closing swarm admits (4) brings the command's state back just as another process ends the swarm's job
    (finish_swarm): the node stays `ended` with nothing running."""
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    try:
        sid = (await _running(w, g, monkeypatch)).swarm.swarm_id
        h = (await _assign(w, sid, "w1")).handle
        run = await _on(w, W1, h, "trap '' TERM; sleep 600")
        assert run.phase == "running", run
        assert (await _as(w.app, COORD, "cancel", id=sid, mode="drain")).status == "draining"
        real = w.exchange.call

        async def call(cp, action, args, *, timeout=10.0):
            got = await real(cp, action, args, timeout=timeout)
            if action == "poll":                           # the job ends as the poll's answer comes back
                other = _ledger()
                other.finish_swarm(sid, reason="drained by its coordinator (cancel)")
                other.close()
            return got

        monkeypatch.setattr(w.exchange, "call", call)
        await _as(w.app, W1, "poll_task", task_id=run.task_id)
        nodes = [(n["state"], n["running"]) for n in _ledger().swarm_nodes(sid)]
        assert nodes == [("ended", 0)] * len(nodes), nodes
    finally:
        _reset_all(w)
