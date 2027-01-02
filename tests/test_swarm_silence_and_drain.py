"""A swarm's node that answers no more, and a drain with nothing left to wait for (vault `Modules/swarm_nodes.md`,
`Modules/swarm_sched.md`, `Modules/waits.md`).

What it is: a node's program is called `lost` only once it has been silent for SILENT_S (180 s), so that a hiccup of the
exchange never takes a node away. Until then the silence is shown, from the first call that gets no answer:

- a swarm's status: how many nodes do not answer, each among its `anomalies` with how long ago it was heard (`silent_s`);
- a wait: ended by a node that goes silent, and by one that is lost; one that ends with no news says what it could not
  read, and never that nothing changed;
- a refusal for the per-agent max: which of the handles held are on such a node, and the cancel that frees their place.

And a drain ends its job as soon as no node that can be heard runs anything: the grace is for work that still runs.

The world is tests/swarm_world.py: real node programs, a fake PBS, a fake exchange and one clock, moved by the test.
"""
from __future__ import annotations

import asyncio
import time
from typing import Any

import pytest

from hpc_bridge import counterpart as cp
from hpc_bridge import swarm_nodes, swarm_sched
from tests.support.swarm_rows import set_node
from tests.swarm_world import BASH, HOSTS
from tests.test_swarm_jobs import _add, _given, _native, _qdels, _row, _swarm
from tests.test_swarm_phase2 import COORD, W1, W2, _ledger
from tests.test_swarm_phase3 import _as, _assign, _job_ended, _on, _settle
from tests.test_waits import _done, _still_waits, _waiting, rests

_FIXTURES = (rests,)   # a pytest fixture, used by name below
pytestmark = pytest.mark.skipif(BASH is None, reason="needs bash")
MISSED_S = swarm_nodes.RENEW_S + 1   # past a renewal, and well short of SILENT_S


@pytest.fixture(autouse=True)
def _nothing_left_running(monkeypatch):
    """Every command a test started on a node is killed at its end."""
    nodes: list[cp.Node] = []
    made = cp.Node.__init__

    def init(self: Any, *a: Any, **kw: Any) -> None:
        made(self, *a, **kw)
        nodes.append(self)

    monkeypatch.setattr(cp.Node, "__init__", init)
    yield
    for n in nodes:
        n.act("reset", {})


def _dies(w, i: int, job: str | None = None) -> str:
    """Node `i` (of the job with this scheduler id) answers nothing from now on: its program's id."""
    n = next(n for n in w.exchange.nodes.values() if n.node == i and (job is None or str(n.native).startswith(job)))
    w.exchange.dead.add(n.id)
    return n.id


async def _looks(w, s: float) -> None:
    """The owner's next look, `s` seconds on."""
    w.clock.advance(s)
    await swarm_nodes.tick(w.app)


async def _status(w, sid: str, who: str = COORD, **kw: Any) -> Any:
    return await _as(w.app, who, "status", id=sid, **kw)


async def _runs(w, who: str, handle: str, command: str, session: str = "long") -> str:
    """A command that goes on, on the node of `handle`: its task id."""
    out = await _on(w, who, handle, command, session_id=session, wait_s=0.2)
    assert out.phase == "running" and out.task_id, out
    return out.task_id


# ---- a status shows a node's silence before it is lost -----------------------------------------------------------------

async def test_a_status_shows_a_node_that_missed_a_renewal_long_before_it_is_lost(tmp_path, monkeypatch):
    w, sid = await _swarm(tmp_path, monkeypatch, jobs=1)
    await _given(w, sid, W1, W2)
    gone = _dies(w, 1)
    sw = (await _status(w, sid)).swarm
    assert (sw.silent, sw.anomalies, [n.silent_s for n in sw.nodes]) == (0, [], [None, None]), sw   # not asked yet

    await _looks(w, MISSED_S)
    st = await _status(w, sid)
    sw = st.swarm
    assert (sw.busy, sw.lost, sw.silent) == (2, 0, 1), sw                 # its worker's still, and not lost
    assert [n.silent_s for n in sw.nodes] == [None, MISSED_S], sw.nodes
    assert [(n.node, n.state, n.silent_s) for n in sw.anomalies] == [(1, "assigned", MISSED_S)], sw.anomalies
    assert "Node 1 has not answered" in st.notice and f"{MISSED_S:.0f} s" in st.notice, st.notice
    assert f"lost after {swarm_nodes.SILENT_S:.0f} s" in st.notice, st.notice

    await _looks(w, swarm_nodes.SILENT_S - MISSED_S - 1)                  # SILENT_S is not moved
    assert (await _status(w, sid)).swarm.lost == 0
    await _looks(w, 2)
    sw = (await _status(w, sid)).swarm
    assert (sw.lost, sw.silent) == (1, 0), sw
    assert [(n.node, n.state, n.silent_s) for n in sw.anomalies] == [(1, "lost", swarm_nodes.SILENT_S + 1)], sw

    w.exchange.dead.discard(gone)
    await _looks(w, 1)
    sw = (await _status(w, sid)).swarm
    assert (sw.lost, sw.silent, sw.anomalies) == (0, 0, []), sw


async def test_a_call_with_no_answer_shows_in_the_status_at_once_and_an_answer_takes_it_back(tmp_path, monkeypatch):
    w, sid = await _swarm(tmp_path, monkeypatch, jobs=1)
    held = await _given(w, sid, W1, W2)
    gone = _dies(w, 0)
    w.clock.advance(5)
    assert (await _on(w, W1, held[W1], "hostname")).phase == "no_answer"
    sw = (await _status(w, sid)).swarm                                    # no look of the owner's since
    assert (sw.silent, [n.silent_s for n in sw.nodes]) == (1, [5, None]), sw
    own = await _status(w, sid, W1)                                       # its worker is told of its own node…
    assert [n.silent_s for n in own.swarm.nodes] == [5] and "Node 0 has not answered" in own.notice, own
    other = await _status(w, sid, W2)                                     # …and the other worker nothing of it
    assert (other.swarm.silent, other.swarm.anomalies) == (0, []) and "answered" not in other.notice, other

    w.exchange.dead.discard(gone)
    assert (await _on(w, W1, held[W1], "hostname")).phase == "complete"
    assert (await _status(w, sid)).swarm.silent == 0


async def test_a_node_nobody_asked_is_not_called_silent(tmp_path, monkeypatch):
    """A node that answers was last heard over RENEW_S ago just before every renewal: its age alone says nothing."""
    w, sid = await _swarm(tmp_path, monkeypatch, jobs=1)
    w.clock.advance(MISSED_S)
    sw = (await _status(w, sid)).swarm
    assert (sw.silent, sw.anomalies) == (0, []), sw


async def test_a_large_swarms_summary_names_its_silent_nodes_after_the_lost_ones(tmp_path, monkeypatch):
    w, sid = await _swarm(tmp_path, monkeypatch, jobs=3, slices=4)
    await _add(w, sid)
    await _add(w, sid)
    led = _ledger()
    assert len(led.swarm_slices(sid)) == 24
    set_node(led, sid, 23, state="lost")                                  # (a share's node: all four of it)
    _dies(w, 0, _native(_row(sid)["job_id"]).split(".")[0])
    await _looks(w, MISSED_S)
    set_node(led, sid, 23, state="lost")                                  # (that look heard it again)
    sw = (await _status(w, sid)).swarm
    assert (sw.nodes, sw.nodes_omitted, sw.lost, sw.silent) == ([], 24, 4, 4), sw
    assert [(n.node, n.state) for n in sw.anomalies] == [(i, "lost") for i in range(20, 24)] + [
        (i, "free") for i in range(4)], sw.anomalies


# ---- a wait ------------------------------------------------------------------------------------------------------------

async def test_a_wait_ends_as_its_commands_node_goes_silent_and_again_as_it_is_lost(tmp_path, monkeypatch, rests):
    w, sid = await _swarm(tmp_path, monkeypatch, jobs=1)
    held = await _given(w, sid, W1)
    task = await _runs(w, W1, held[W1], "sleep 300")
    wait = _waiting(_as(w.app, W1, "wait_for", ids=[task], wait_s=90))
    await _still_waits(rests, wait)
    gone = _dies(w, 0)
    w.clock.advance(20)
    out = await _done(wait)
    [item] = out.items
    assert (out.woke, item.state, item.done, item.changed) == ([task], "no_answer", False, True), out
    assert "20 s" in item.note and "may still run" in item.note and "not read just now" not in item.note, item

    monkeypatch.setattr("hpc_bridge.waits.FIRST_S", 1.0)
    out = await _done(_waiting(_as(w.app, W1, "wait_for", ids=[task], wait_s=1)))    # silent before, silent now
    assert (out.phase, out.woke, out.items[0].state) == ("timed_out", [], "no_answer"), out
    assert "Nothing changed" not in out.notice and task in out.notice and "does not answer" in out.notice, out

    wait = _waiting(_as(w.app, W1, "wait_for", ids=[task], wait_s=90))
    await _still_waits(rests, wait)
    await _looks(w, swarm_nodes.SILENT_S)
    out = await _done(wait)
    assert out.woke == [task] and "lost" in out.items[0].note and not out.items[0].done, out
    w.exchange.dead.discard(gone)


async def test_a_node_that_answers_again_does_not_end_a_wait_and_the_command_is_read(tmp_path, monkeypatch, rests):
    """A hiccup costs the agent one turn, not two: that the node is back is no news. What its command did is."""
    w, sid = await _swarm(tmp_path, monkeypatch, jobs=1)
    held = await _given(w, sid, W1)
    go = tmp_path / "go"
    task = await _runs(w, W1, held[W1], f"until [ -e {go} ]; do sleep 0.05; done")
    gone = _dies(w, 0)
    assert (await _as(w.app, W1, "poll_task", task_id=task)).phase == "no_answer"
    wait = _waiting(_as(w.app, W1, "wait_for", ids=[task], wait_s=90))
    await _still_waits(rests, wait)
    w.exchange.dead.discard(gone)
    while (await _status(w, sid)).swarm.silent:                           # the wait's own question hears it
        await rests()
    await _still_waits(rests, wait)
    go.write_text("")
    out = await _done(wait)
    assert (out.woke, out.items[0].state) == ([task], "complete"), out


async def test_a_wait_on_the_swarm_ends_as_one_of_its_nodes_goes_silent(tmp_path, monkeypatch, rests):
    w, sid = await _swarm(tmp_path, monkeypatch, jobs=1)
    wait = _waiting(_as(w.app, COORD, "wait_for", ids=[sid], wait_s=90))
    await _still_waits(rests, wait)
    _dies(w, 1)
    await _looks(w, MISSED_S)
    out = await _done(wait)
    assert out.woke == [sid] and "2 of 2 nodes ready, 1 of them not answering" in out.items[0].note, out
    out = await _as(w.app, COORD, "wait_for", ids=[sid], wait_s=0)
    assert out.phase == "timed_out" and "Nothing changed" not in out.notice and sid in out.notice, out


async def test_a_wait_with_every_node_answering_still_says_that_nothing_changed(tmp_path, monkeypatch, rests):
    w, sid = await _swarm(tmp_path, monkeypatch, jobs=1)
    held = await _given(w, sid, W1)
    task = await _runs(w, W1, held[W1], "sleep 300")
    out = await _as(w.app, W1, "wait_for", ids=[task, sid], wait_s=0)
    assert out.phase == "timed_out" and "Nothing changed" in out.notice, out


# ---- the per-agent max -------------------------------------------------------------------------------------------------

async def _two_each(tmp_path, monkeypatch) -> tuple[Any, str, str, str]:
    """A swarm whose agents hold two nodes each, two of them W1's: (the world, the swarm, its handles)."""
    w, sid = await _swarm(tmp_path, monkeypatch, jobs=1, nodes_per_agent=2, start=False)
    w.exchange.start(w, hosts=HOSTS)
    await swarm_nodes.tick(w.app)
    first, second = [(await _assign(w, sid, "alice")).handle for _ in range(2)]
    for h in (first, second):
        assert (await _on(w, W1, h, "hostname")).phase == "complete"
    return w, sid, first, second


@pytest.mark.parametrize("state", ["silent", "lost"])
async def test_a_refusal_for_the_per_agent_max_names_the_handles_on_nodes_that_do_not_answer(
        tmp_path, monkeypatch, state):
    w, sid, well, dead = await _two_each(tmp_path, monkeypatch)
    extra = (await _assign(w, sid, "someone")).handle                     # one more, free to whoever uses it first
    _dies(w, 1)
    await _looks(w, MISSED_S if state == "silent" else swarm_nodes.SILENT_S + 1)
    said = f"{dead} (node 1: {'lost, ' if state == 'lost' else ''}not heard for "
    asked, ran = await _assign(w, sid, "alice"), await _on(w, W1, extra, "hostname")
    for out in (asked, ran):
        assert (out.phase, out.reason) == ("refused", "per_agent_max"), out
        assert f"{well} (node 0)" in out.notice and said in out.notice, out.notice
        assert f'cancel("{dead}")' in out.notice and f'cancel("{well}")' not in out.notice, out.notice
    assert asked.handles == [well, dead], asked

    assert (await _as(w.app, W1, "cancel", id=dead)).status == "draining"            # …and that cancel frees the place
    assert (await _on(w, W1, extra, "hostname")).phase == "complete"


async def test_a_refusal_for_the_per_agent_max_with_every_node_answering_offers_no_cancel(tmp_path, monkeypatch):
    w, sid, first, second = await _two_each(tmp_path, monkeypatch)
    extra = (await _assign(w, sid, "someone")).handle
    for out in (await _assign(w, sid, "alice"), await _on(w, W1, extra, "hostname")):
        assert out.reason == "per_agent_max" and f"{first} (node 0), {second} (node 1)" in out.notice, out
        assert "cancel(" not in out.notice, out.notice


# ---- a drain -----------------------------------------------------------------------------------------------------------

def _stop(job: str) -> str:
    return str((_ledger().job(job) or {}).get("stop"))


def _signals(w, since: int = 0) -> list[str]:
    return [node for node, action, _a in w.exchange.calls[since:] if action == "signal"]


@pytest.mark.parametrize("what", ["swarm", "job"])
async def test_a_drain_ends_its_job_as_soon_as_its_commands_have_ended(tmp_path, monkeypatch, what):
    """No clock moves here: the grace (120 s) is never waited out."""
    w, sid = await _swarm(tmp_path, monkeypatch, jobs=2)
    job = str(_row(sid)["job_id"])
    other = await _add(w, sid) if what == "job" else None
    held = await _given(w, sid, W1, W2)
    saved = tmp_path / "saved"
    await _runs(w, W1, held[W1], f"trap 'echo saved > {saved}; exit 0' TERM; while :; do sleep 0.05; done")
    drained = sid if what == "swarm" else job
    first = await _as(w.app, COORD, "cancel", id=drained, mode="drain")
    assert first.status == "draining" and _stop(job) == "draining", first
    assert "as soon as" in first.notice and f"{cp.GRACE_S:.0f} s" in first.notice, first.notice
    assert _settle(saved.exists)                                          # it had its TERM, and time to save
    node = w.exchange.by_node(0) if other is None else next(
        n for n in w.exchange.nodes.values() if n.lead and str(n.native).startswith(_native(job).split(".")[0]))
    assert _settle(lambda: node.running() == 0)
    again = await _as(w.app, COORD, "cancel", id=drained, mode="drain")
    w.exchange.tick()
    assert _stop(job) == "lead_exit" and _qdels(w) == [], again           # asked to exit: no qdel
    assert (await _as(w.app, COORD, "cancel", id=drained, mode="drain")).status == "down"
    if other is not None:
        assert _row(sid)["state"] == "open" and _stop(other) == "none"


async def test_a_drain_gives_work_that_goes_on_after_term_its_whole_grace(tmp_path, monkeypatch):
    w, sid = await _swarm(tmp_path, monkeypatch, jobs=1)
    job = str(_row(sid)["job_id"])
    held = await _given(w, sid, W1, W2)
    await _runs(w, W1, held[W1], "trap '' TERM; while :; do sleep 0.05; done")
    await _runs(w, W2, held[W2], "sleep 300")
    await _as(w.app, COORD, "cancel", id=sid, mode="drain")
    for s in (1, 58, cp.GRACE_S - 60):                                    # a second short of it
        await _looks(w, s)
        assert _stop(job) == "draining" and _qdels(w) == [], s
    await _looks(w, 2)
    assert _stop(job) == "lead_exit", _stop(job)


async def test_a_lost_nodes_old_count_holds_up_no_drain(tmp_path, monkeypatch):
    """Nothing runs on the node that can be heard: the job ends with the first step, with no TERM and no grace."""
    w, sid = await _swarm(tmp_path, monkeypatch, jobs=1)
    held = await _given(w, sid, W1, W2)
    await _runs(w, W2, held[W2], "sleep 300")
    _dies(w, 1)
    await _looks(w, swarm_nodes.SILENT_S + 1)
    assert [(n["state"], n["running"]) for n in _ledger().swarm_slices(sid)] == [("assigned", 0), ("lost", 1)]
    native = _native(_row(sid)["job_id"])
    out = await _as(w.app, COORD, "cancel", id=sid, mode="drain")
    assert _qdels(w) == [native] and _signals(w) == [], out
    assert "lost" in out.notice and "TERM" not in out.notice, out.notice
    assert (await _as(w.app, COORD, "cancel", id=sid, mode="drain")).status == "down"


async def test_a_job_whose_lead_is_lost_is_cancelled_by_its_id_once_the_others_are_idle(tmp_path, monkeypatch):
    w, sid = await _swarm(tmp_path, monkeypatch, jobs=1)
    job = str(_row(sid)["job_id"])
    held = await _given(w, sid, W1, W2)
    await _runs(w, W1, held[W1], "sleep 300")                             # on the lead, which is lost
    await _runs(w, W2, held[W2], "sleep 300")
    _dies(w, 0)
    await _looks(w, swarm_nodes.SILENT_S + 1)
    await _as(w.app, COORD, "cancel", id=sid, mode="drain")
    assert _stop(job) == "draining" and _qdels(w) == []
    assert _settle(lambda: w.exchange.by_node(1).running() == 0)
    await _as(w.app, COORD, "cancel", id=sid, mode="drain")
    assert _qdels(w) == [_native(job)] and "end" not in [action for _n, action, _a in w.exchange.calls]


async def test_a_node_that_is_silent_but_not_lost_keeps_the_grace_for_its_work(tmp_path, monkeypatch):
    """It may only be slow to answer, and its command may be saving its work: what it said last stands."""
    w, sid = await _swarm(tmp_path, monkeypatch, jobs=1)
    job = str(_row(sid)["job_id"])
    held = await _given(w, sid, W1, W2)
    await _runs(w, W2, held[W2], "sleep 300")
    _dies(w, 1)
    await _as(w.app, COORD, "cancel", id=sid, mode="drain")
    await _looks(w, cp.GRACE_S - 1)
    assert _stop(job) == "draining" and _qdels(w) == []
    await _looks(w, 2)
    assert _stop(job) == "lead_exit"


async def test_a_command_whose_first_answer_is_still_waited_for_is_told_term(tmp_path, monkeypatch):
    """A node's count was written only once run_shell's own wait for the command was over (20 s): a drain meanwhile
    found nothing running, and ended the job at once."""
    w, sid = await _swarm(tmp_path, monkeypatch, jobs=1)
    job = str(_row(sid)["job_id"])
    held = await _given(w, sid, W1)
    saved, up = tmp_path / "saved", tmp_path / "up"
    real, seen = w.exchange.call, []

    async def call(node: str, action: str, args: dict, *, timeout: float = 10.0) -> dict:
        if action == "poll" and not seen:                                 # run_shell waits for its command: a drain
            assert _settle(up.exists)
            seen.append((await _as(w.app, COORD, "cancel", id=sid, mode="drain"), _stop(job), _qdels(w)))
        return await real(node, action, args, timeout=timeout)

    monkeypatch.setattr(w.exchange, "call", call)
    await _on(w, W1, held[W1], f"trap 'echo saved > {saved}; exit 0' TERM; touch {up}; while :; do sleep 0.05; done")
    [(out, stop, qdels)] = seen
    assert (stop, qdels) == ("draining", []), out
    assert _settle(saved.exists)


async def test_the_owners_loop_looks_at_a_drain_between_two_ticks(tmp_path, monkeypatch):
    """A tick is a minute away: the job ends within a few of the loop's short looks, with no call from anyone."""
    w, sid = await _swarm(tmp_path, monkeypatch, jobs=1)
    job = str(_row(sid)["job_id"])
    held = await _given(w, sid, W1)
    await _runs(w, W1, held[W1], "sleep 300")
    await _as(w.app, COORD, "cancel", id=sid, mode="drain")
    assert _stop(job) == "draining"
    monkeypatch.setattr(swarm_nodes, "START_HEAR_S", 0.05)
    between = asyncio.ensure_future(swarm_nodes._until_next_tick(w.app))
    try:
        began = time.monotonic()
        while _stop(job) == "draining":
            assert time.monotonic() - began < 20 and not between.done()
            await asyncio.sleep(0.02)
    finally:
        between.cancel()
    assert _stop(job) == "lead_exit" and _job_ended(w) and _qdels(w) == []


async def test_a_drain_asks_only_the_nodes_that_still_run_something(tmp_path, monkeypatch):
    w, sid = await _swarm(tmp_path, monkeypatch, jobs=1)
    held = await _given(w, sid, W1, W2)
    await _runs(w, W1, held[W1], "trap '' TERM; while :; do sleep 0.05; done")
    await _runs(w, W2, held[W2], "sleep 300")
    await _as(w.app, COORD, "cancel", id=sid, mode="drain")
    busy, idle = (w.exchange.by_node(i) for i in (0, 1))
    assert _settle(lambda: idle.running() == 0)
    row, [j] = _row(sid), _ledger().swarm_jobs(sid, left=True)
    asked = []
    for _ in range(2):
        n = len(w.exchange.calls)
        await swarm_sched._drain_step(w.app, row, j)
        asked.append({node for node, action, _a in w.exchange.calls[n:] if action == "status"})
    assert asked == [{busy.id, idle.id}, {busy.id}], asked


async def test_two_looks_at_once_end_a_job_once(tmp_path, monkeypatch):
    """The loop's look and a cancel's own: the lead answers the first one's `end`, and is gone for the second's."""
    w, sid = await _swarm(tmp_path, monkeypatch, jobs=1)
    job = str(_row(sid)["job_id"])
    held = await _given(w, sid, W1)
    await _runs(w, W1, held[W1], "sleep 300")
    await _as(w.app, COORD, "cancel", id=sid, mode="drain")
    assert _settle(lambda: w.exchange.by_node(0).running() == 0)
    real, ends = w.exchange.call, []

    async def call(node: str, action: str, args: dict, *, timeout: float = 10.0) -> dict:
        if action == "end":
            ends.append(node)
            if len(ends) > 1:
                await asyncio.sleep(0.1)
                raise TimeoutError
        return await real(node, action, args, timeout=timeout)

    monkeypatch.setattr(w.exchange, "call", call)
    row, [j] = _row(sid), _ledger().swarm_jobs(sid, left=True)
    await asyncio.gather(*(swarm_sched._drain_step(w.app, row, j) for _ in range(2)))
    assert (len(ends), _stop(job), _qdels(w)) == (2, "lead_exit", []), ends
