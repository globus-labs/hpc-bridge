"""A node's give-back and a closing swarm's polls (the reviews of 2026-12-08; vault `Planned/Agent swarms.md` §13
"Phase 5", `Modules/swarm_nodes.md`). Each written failing first against 379d9c8, but the guards marked so.

1. A give-back signalled the node before it claimed the handle. W1's slow give-back waits on its counterpart's
   `status`; meanwhile the coordinator gives the node back and assigns it to W2, and W2 starts a command. W1's `status`
   then saw W2's command running and sent TERM, which hit W2's work; only after that did W1's call find the handle
   retired. Now the handle is claimed (retired) first, and its node stays out of the pool until that give-back has
   signalled it: a give-back that finds the handle retired signals nothing.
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
"""
from __future__ import annotations

import asyncio
import contextlib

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
# 1. A give-back claims the handle before it signals the node
# ================================================================================================================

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
        await first
        hit = [c for c in w.exchange.calls[sent:] if c[0] == theirs and c[1] in ("signal", "reset")]
        assert hit == [], hit                                             # nothing of W1's give-back reached W2's node
        still = await _as(w.app, W2, "poll_task", task_id=run.task_id)
        assert still.phase == "running", still                            # W2's command still runs
    finally:
        _reset_all(w)


async def test_a_give_back_cut_short_after_its_claim_returns_the_node_after_the_grace(tmp_path, monkeypatch):
    """A guard for (1)'s claim: a give-back whose call is cut short (cancelled) after it retired the handle leaves its
    node out of the pool — never given to another worker while it may still be signalled. The owner's tick takes it
    over: its commands get TERM (D15: checkpoint, then end — review round 1 of 5147aae: it had killed them with no
    TERM), and after the grace from that TERM they are killed and the node is free."""
    from hpc_bridge import swarm_nodes, swarm_sched

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    try:
        sid = (await _running(w, g, monkeypatch)).swarm.swarm_id
        h1 = (await _assign(w, sid, "w1")).handle
        assert (await _on(w, W1, h1, "trap '' TERM; sleep 600")).phase == "running"
        idx = _node_of(sid, h1)["idx"]
        cp = str(_node_of(sid, h1)["counterpart"])
        _gated_status(w, monkeypatch)                                     # its status never answers
        cut = asyncio.create_task(_as(w.app, W1, "cancel", id=h1))
        await asyncio.sleep(0.05)
        cut.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await cut
        h2 = (await _assign(w, sid, "w2")).handle
        assert _node_of(sid, h2)["idx"] != idx                            # not given out meanwhile
        sent = len(w.exchange.calls)
        await swarm_nodes.tick(w.app)                                     # the owner's loop takes it over: TERM
        n = next(x for x in _ledger().swarm_nodes(sid) if x["idx"] == idx)
        assert n["state"] == "draining" and n["handle"] is None, n
        assert [c[1:] for c in w.exchange.calls[sent:] if c[0] == cp and c[1] in ("signal", "reset")] == \
            [("signal", {"sig": "TERM"})], w.exchange.calls[sent:]
        w.clock.advance(swarm_sched._grace() + 1)
        await swarm_nodes.tick(w.app)                                     # the grace over: killed, free
        n = next(x for x in _ledger().swarm_nodes(sid) if x["idx"] == idx)
        assert (n["state"], n["handle"], n["worker"], n["running"]) == ("free", None, None, 0), n
    finally:
        _reset_all(w)


# ================================================================================================================
# 2. A give-back of a retired handle answers by the swarm's state: closing is `draining`, never `down`
# ================================================================================================================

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
# Review round 1 (of 5147aae), each written failing first against it
# ================================================================================================================

def _gone(monkeypatch) -> None:
    """Every give-back's process reads as gone (as after a crash): the owner's loop may take its node over."""
    from hpc_bridge.ledger import Ledger

    monkeypatch.setattr(Ledger, "holder_alive", lambda self, holder: False)


async def test_a_give_back_slower_than_the_grace_keeps_its_node_and_never_signals_the_next_worker(tmp_path,
                                                                                                  monkeypatch):
    """F1: W1's give-back claims h1, then waits on its node's `status` past the grace (a slow exchange client, a
    suspended laptop). Its process still runs, so the owner's loop never takes the node over: no one else is given it,
    and W1's give-back, when it answers, signals only what was W1's."""
    from hpc_bridge import swarm_nodes, swarm_sched

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    try:
        sid = (await _running(w, g, monkeypatch)).swarm.swarm_id
        h1 = (await _assign(w, sid, "w1")).handle
        assert (await _on(w, W1, h1, "sleep 600")).phase == "running"
        idx = _node_of(sid, h1)["idx"]
        gate = _gated_status(w, monkeypatch)
        first = asyncio.create_task(_as(w.app, W1, "cancel", id=h1))
        await asyncio.sleep(0.05)
        w.clock.advance(swarm_sched._grace() + 1)
        await swarm_nodes.tick(w.app)
        assert _node_of(sid, h1)["handle"] == h1                          # still out of the pool: its give-back lives
        h2 = (await _assign(w, sid, "w2")).handle
        run = await _on(w, W2, h2, "sleep 600")
        assert run.phase == "running", run
        theirs = str(_node_of(sid, h2)["counterpart"])
        sent = len(w.exchange.calls)
        gate.set()
        await first
        hit = [c for c in w.exchange.calls[sent:] if c[0] == theirs and c[1] in ("signal", "reset")]
        assert _node_of(sid, h2)["idx"] != idx and hit == [], hit
        assert (await _as(w.app, W2, "poll_task", task_id=run.task_id, wait=1)).phase == "running"
    finally:
        _reset_all(w)


async def test_a_give_back_reads_its_node_again_before_it_signals_it(tmp_path, monkeypatch):
    """F1 (a): a give-back whose node left it meanwhile — the owner's loop took it over (its process read as gone), and
    the node went on to W2 — sends the node nothing, and says so: never that it is free to be given again."""
    from hpc_bridge import swarm_nodes, swarm_sched

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    try:
        sid = (await _running(w, g, monkeypatch)).swarm.swarm_id
        h1 = (await _assign(w, sid, "w1")).handle
        assert (await _on(w, W1, h1, "sleep 600")).phase == "running"
        idx = _node_of(sid, h1)["idx"]
        gate = _gated_status(w, monkeypatch)
        first = asyncio.create_task(_as(w.app, W1, "cancel", id=h1))
        await asyncio.sleep(0.05)
        _gone(monkeypatch)
        for _ in range(2):                                                # taken over, then free after the grace
            await swarm_nodes.tick(w.app)
            w.clock.advance(swarm_sched._grace() + 1)
        await swarm_nodes.tick(w.app)
        h2 = (await _assign(w, sid, "w2")).handle
        assert _node_of(sid, h2)["idx"] == idx, "the premise: W2 has W1's old node"
        run = await _on(w, W2, h2, "sleep 600")
        assert run.phase == "running", run
        theirs = str(_node_of(sid, h2)["counterpart"])
        sent = len(w.exchange.calls)
        gate.set()
        out = await first
        hit = [c for c in w.exchange.calls[sent:] if c[0] == theirs and c[1] in ("signal", "reset")]
        assert hit == [], hit
        assert (await _as(w.app, W2, "poll_task", task_id=run.task_id, wait=1)).phase == "running"
        notice = out.notice or ""
        assert "Nothing was sent" in notice and "assign_node" not in notice and "is free" not in notice, notice
        assert _node_of(sid, h2)["handle"] == h2                          # W2's node stays W2's
    finally:
        _reset_all(w)


async def test_a_given_back_nodes_grace_counts_from_its_term_not_its_claim(tmp_path, monkeypatch):
    """F1, secondary: the drain's grace counts from the TERM. A give-back that waited 100 s on its node before the TERM
    leaves the node draining 30 s after that TERM (130 s after its claim), and free once the grace is over."""
    from hpc_bridge import swarm_nodes, swarm_sched

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    try:
        sid = (await _running(w, g, monkeypatch)).swarm.swarm_id
        h1 = (await _assign(w, sid, "w1")).handle
        assert (await _on(w, W1, h1, "trap '' TERM; sleep 600")).phase == "running"   # ignores TERM: still runs
        idx = _node_of(sid, h1)["idx"]
        gate = _gated_status(w, monkeypatch)
        first = asyncio.create_task(_as(w.app, W1, "cancel", id=h1))
        await asyncio.sleep(0.05)
        w.clock.advance(100)
        gate.set()
        assert (await first).status == "draining"                          # TERM sent 100 s after the claim
        w.clock.advance(30)
        await swarm_nodes.tick(w.app)
        assert next(n for n in _ledger().swarm_nodes(sid) if n["idx"] == idx)["state"] == "draining"
        w.clock.advance(swarm_sched._grace())
        await swarm_nodes.tick(w.app)
        n = next(n for n in _ledger().swarm_nodes(sid) if n["idx"] == idx)
        assert (n["state"], n["running"]) == ("free", 0), n
    finally:
        _reset_all(w)


async def test_the_loops_takeover_never_undoes_a_fresh_assignment(tmp_path, monkeypatch):
    """F2: the owner's loop takes a node over (its give-back's process read as gone) and, while its call to the node is
    on its way back, the give-back — alive after all — returns the node and the coordinator gives it to W2. The loop's
    write then leaves W2's assignment as it is: never one node with two workers."""
    from hpc_bridge import swarm_nodes, swarm_sched

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    try:
        sid = (await _running(w, g, monkeypatch)).swarm.swarm_id
        h1 = (await _assign(w, sid, "w1")).handle
        assert (await _on(w, W1, h1, "echo hi")).phase == "complete"
        idx = _node_of(sid, h1)["idx"]
        real = w.exchange.call
        status_gate, loop_gate, loop_in_call = asyncio.Event(), asyncio.Event(), asyncio.Event()
        seen: dict[str, int] = {"status": 0, "sig": 0}

        async def call(cp, action, args, *, timeout=10.0):
            if action == "status":
                seen["status"] += 1
                if seen["status"] == 1:
                    await status_gate.wait()               # W1's give-back is slow
            if action in ("signal", "reset"):
                seen["sig"] += 1
                if seen["sig"] == 1:                       # the loop's call: delivered, its answer slow
                    got = await real(cp, action, args, timeout=timeout)
                    loop_in_call.set()
                    await loop_gate.wait()
                    return got
            return await real(cp, action, args, timeout=timeout)

        monkeypatch.setattr(w.exchange, "call", call)
        first = asyncio.create_task(_as(w.app, W1, "cancel", id=h1))
        await asyncio.sleep(0.05)
        _gone(monkeypatch)
        w.clock.advance(swarm_sched._grace() + 1)
        ticking = asyncio.create_task(swarm_nodes.tick(w.app))
        await asyncio.wait_for(loop_in_call.wait(), 5)
        status_gate.set()
        await first                                        # W1's give-back returns the node…
        h2 = (await _assign(w, sid, "w2")).handle          # …and the coordinator gives it to W2
        assert _node_of(sid, h2)["idx"] == idx, "the premise: W2 has W1's old node"
        loop_gate.set()
        await ticking
        assert _node_of(sid, h2)["handle"] == h2, _node_of(sid, h2)          # W2's assignment stands
        h3 = await _assign(w, sid, "w3")
        assert h3.handle is None or _node_of(sid, h3.handle)["idx"] != idx, h3
    finally:
        _reset_all(w)


async def test_a_closing_polls_answer_racing_the_jobs_end_never_leaves_an_ended_node_running(tmp_path, monkeypatch):
    """F3: a poll a closing swarm admits brings the command's state back just as another process ends the swarm's job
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
