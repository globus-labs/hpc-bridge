"""Small fixes from the maintainer's live Aurora swarm runs (scenarios S0–S2, 2026-12-18; vault `Modules/swarm.md`,
`swarm_nodes.md`, `Planned/Agent swarms.md` §13 "Phase 6"). Each written failing first against a8d20fda (main). The
node program's bounded /proc scan (finding 6) is tests/test_counterpart_scan.py.

1. The deadline counts from the user's sign-in, queue wait included (S2: a 16-minute queue wait left 2.5 of 20
   walltime minutes before the deadline drained the job). The confirmed deadline stays an absolute time in the signed
   terms. (a) Its default gives room for a queue wait: the walltime plus `swarm.QUEUE_ALLOWANCE_H` (2 h), at most
   47 h. (b) The terms say plainly how it counts, and past which queue wait the job gets less than its walltime.
   (c) While the job is queued, `status` says what it would get if it started now, once that is below its walltime.
2. Two spend figures disagreed mid-run, unexplained (0.371 node-hours by the swarm's clock beside the envelope's
   0.1489): the status names both, each with its source, and its fields carry both.
3. Giving a node back read "cancel (drain): down · 1 block may still bill" while the swarm stayed open: its headline
   and notice say the node was given back, still billed with its job until that job ends — and "free" only where it
   is (review round 1 of #405: never for a node draining, or given back earlier and since another worker's).
4. `per_agent_max` named one of the worker's two handles: it names every one.
5. poll_task's wait on a node's command is capped at 60 s (asked 90, back at 60.2), unsaid: the tool's description
   says so, and a running answer whose wait was cut says so.
7. Each node's counterpart takes about 1–2 minutes after the job starts before it takes commands (billed, unsaid): the
   terms and assign_node's and cold_start's notices say so, from one constant.
8. HPC_BRIDGE_ENVELOPE_MAX as a bare number counts billing units, and its refusal of Aurora's node-hours gave the fix
   only in the abstract: it names what to write for that figure ("3 node-hours"), never guessing the unit.
9. reach.md had no swarm guidance: a section of domain facts (tests/test_guidance.py pins its heading).
"""
from __future__ import annotations

import inspect
import re
import shutil
import threading
import time

import pytest

from tests.swarm_world import pbs_world
from tests.test_swarm_phase2 import COORD, W1, W2, _fake_globus, _ledger, _user_confirms
from tests.test_swarm_phase3 import _as, _ask, _assign, _clocked, _on, _open, _running
from tests.test_swarm_phase3 import pytestmark as _phase3_marks
from tests.test_swarm_pilot import _reset_all

pytestmark = _phase3_marks


def _flat(text: str | None) -> str:
    return " ".join((text or "").split())


def _hhmm(t: float) -> str:
    """A clock time as every notice gives it: with its zone, and its date when that is not today's."""
    from hpc_bridge.notices.phrases import _wall_clock

    return _wall_clock(t)


# ================================================================================================================
# 1. The deadline: from the user's sign-in, queue wait included
# ================================================================================================================

async def test_the_default_deadline_is_the_walltime_plus_room_for_a_queue_wait(tmp_path, monkeypatch):
    from hpc_bridge import swarm

    _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    assert swarm.QUEUE_ALLOWANCE_H == 2.0
    t = (await _ask(w, walltime="00:20:00")).terms                           # S2's walltime
    assert t.deadline_hours == 2.34, t                                        # 20 min + 2 h, up to a hundredth
    assert swarm.queue_room_s(t.deadline_hours, t.walltime) >= 2 * 3600
    long = (await _ask(w, walltime="45:30:00", agents=2)).terms
    assert long.deadline_hours == swarm.MAX_DEADLINE_H == 47, long            # at most 47 h
    given = (await _ask(w, walltime="00:20:00", deadline_hours=0.34)).terms
    assert given.deadline_hours == 0.34, given                                # what the user asks for stands
    over = await _ask(w, walltime="48:00:00", agents=2)
    assert over.phase == "refused" and over.reason == "invalid" and "longer than the deadline" in over.notice, over


async def test_the_terms_say_the_deadline_counts_from_the_sign_in_queue_wait_included(tmp_path, monkeypatch):
    from hpc_bridge import confirm

    _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    ask = await _ask(w, walltime="00:20:00")
    words = ask.terms.deadline_counts
    assert words.startswith("The deadline counts from your sign-in, queue wait included: "), words
    assert "if the job waits more than 2 h in the queue, it gets less than its walltime (00:20:00)" in words, words
    assert ("deadline 2.34 h from their sign-in, queue wait included (if the job waits more than 2 h, it gets less "
            "than its walltime; a swarm lasts 47 h at most)") in _flat(ask.notice), ask.notice
    row = _ledger().swarm(ask.swarm.swarm_id)
    screen = _flat(re.sub(r"[│╭╮╰╯─]", " ", confirm._plain(confirm._terms_screen(row["id"], row, ask.terms.model_dump(
        mode="json")))))
    assert "deadline 2.34 h from your sign-in queue wait " + _flat(words) in screen, screen   # the user's own screen
    tight = await _ask(w, walltime="00:20:00", deadline_hours=0.34)          # S2's own terms: 24 s of room
    assert "any wait in the queue cuts the job short" in tight.terms.deadline_counts, tight.terms
    assert "no room past the walltime: any queue wait cuts the job short" in _flat(tight.notice), tight.notice


async def test_while_queued_status_says_what_the_job_would_get_once_its_deadline_is_within_its_walltime(
        tmp_path, monkeypatch):
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    _clocked(w, monkeypatch)
    sid = (await _open(w, g)).swarm.swarm_id                                 # 02:00:00, its deadline 4 h; queued
    early = await _as(w.app, COORD, "status", id=sid)
    assert "if it starts now" not in early.notice, early.notice              # 4 h left: no word
    w.clock.advance(2.5 * 3600)                                               # 1.5 h left, under its 2 h walltime
    late = await _as(w.app, COORD, "status", id=sid)
    said = _flat(late.notice)
    assert "Its job is still queued and its deadline is" in said, said
    assert re.search(r"if it starts now it gets 1 h (29|30) min of its 02:00:00 walltime", said), said
    assert "counts from the user's sign-in, queue wait included" in said, said
    worker = await _as(w.app, W1, "status", id=sid)
    assert "if it starts now it gets" in worker.notice, worker.notice       # a worker is told too
    w.clock.advance(1.6 * 3600)                                               # past the deadline, still queued
    gone = await _as(w.app, COORD, "status", id=sid)
    assert "Its deadline has passed with its job still queued" in gone.notice, gone.notice


# ================================================================================================================
# 2. Two spend figures: each named, with its source
# ================================================================================================================

async def test_the_status_names_both_spend_figures_each_with_its_source(tmp_path, monkeypatch):
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    try:
        sid = (await _running(w, g, monkeypatch)).swarm.swarm_id
        led = _ledger()
        job = led.job(led.swarm(sid)["job_id"])
        nodes = len(led.swarm_slices(sid))
        read_at = w.clock.t                                                   # the scheduler's accounting, read now
        led.update_job(job["id"], charged=0.15 * float(job["rate"]) / nodes, meter_source="qstat", metered_at=read_at)
        w.clock.advance(0.1 * 3600)                                           # its clock runs on: 4 nodes × 6 min
        st = await _as(w.app, COORD, "status", id=sid)
        sw = st.swarm
        assert sw.accounting_node_hours == pytest.approx(0.15) and sw.accounting_read_at == pytest.approx(read_at)
        assert sw.clock_node_hours is not None and sw.clock_node_hours > 0.39, sw
        assert sw.billed_node_hours == pytest.approx(max(sw.clock_node_hours, 0.15), abs=1e-6), sw
        # one figure (step 1 of the one spend system, the user's D4): the envelope's `spent` counts the swarm's billed
        # figure in its own unit, labelled — red on 6e32375 (it counted the accounting's 0.15 alone, unlabelled)
        assert sw.billed_basis == "clock", sw
        e, rate = st.envelope, float(job["rate"])
        assert e.spent == pytest.approx(sw.billed_node_hours * rate / nodes, abs=1e-4), (e, sw)
        assert e.spent_clock == pytest.approx(e.spent - 0.15 * rate / nodes, abs=1e-4), e
        assert e.read_at is not None, e
        # its job says the same figure, at the same instant (red on c6fdee72: the accounting's 0.15, "scheduler")
        assert (sw.job.billed, sw.job.billed_basis) == (pytest.approx(e.spent, abs=1e-4), "clock"), (sw.job, e)
        said = _flat(st.notice)
        by_clock = re.search(r"([\d.]+) node-hours billed by its own clock since the job started \(its nodes × the time "
                             r"since the scheduler's start\)", said)   # (3 digits of the figure that the field has 6 of)
        assert by_clock and float(by_clock[1]) == pytest.approx(sw.clock_node_hours, abs=0.00051), said
        assert f"the scheduler's accounting, read {_hhmm(read_at)}, says 0.15 so far" in said, said
        assert "the two agree once the job ends, and the billed figure is the larger (its envelope's `spent`" in said
        worker = (await _as(w.app, W1, "status", id=sid)).swarm
        assert (worker.clock_node_hours, worker.accounting_node_hours) == (None, None), worker   # the coordinator's
    finally:
        _reset_all(w)


def test_a_swarms_clock_times_name_their_zone_and_the_date_of_another_day(monkeypatch):
    """A bare "14:05" was read against the facility's own clock, which is often in another zone, and one from yesterday
    as today's: a swarm's times are worded as every other notice's."""
    from hpc_bridge import swarm_nodes as sn

    monkeypatch.setenv("TZ", "UTC")
    time.tzset()
    try:
        now = 1797868800.0                                                     # 2026-12-21 16:00 UTC
        monkeypatch.setattr(time, "time", lambda: now)
        real = time.localtime
        monkeypatch.setattr(time, "localtime", lambda t=None: real(now if t is None else t))
        env = {"unit": "node-hours"}
        for at, said in ((now - 300, "15:55 UTC"), (now - 86400, "Dec 20 16:00 UTC")):
            words = sn._bill_words(sn.Bill(0.5, 0.5, 0.1, at), [{"charged": 0.1}], env)
            assert f"accounting, read {said}, says 0.1 so far" in words, words
        monkeypatch.setattr(sn, "_now", lambda: now)
        words = sn._queued_words({"state": "open"}, [{"state": "queued", "walltime_s": 7200}], now + 3600)
        assert "its deadline is 17:00 UTC (it counts" in words, words
    finally:
        monkeypatch.undo()
        time.tzset()


def test_the_bill_s_words_never_give_two_unexplained_numbers():
    from hpc_bridge import swarm_nodes as sn

    t = 1797800000.0
    env = {"unit": "node-hours"}
    both = sn._bill_words(sn.Bill(0.371, 0.371, 0.1489, t), [{"charged": 0.1489}], env)
    assert both.startswith("0.371 node-hours billed by its own clock since the job started"), both
    assert f"the scheduler's accounting, read {_hhmm(t)}, says 0.149 so far" in both, both
    assert both.endswith("and the billed figure is the larger (its envelope's `spent`)."), both   # the one it counts
    ended = sn._bill_words(sn.Bill(0.88, None, 0.88, t), [{"charged": 0.88, "ended_at": t}], env)
    assert ended == f"0.88 node-hours billed, by the scheduler's accounting (read {_hhmm(t)}: its envelope's `spent`).", \
        ended
    same = sn._bill_words(sn.Bill(0.5, 0.5, 0.5, t), [{"charged": 0.5}], env)
    assert f"the scheduler's accounting, read {_hhmm(t)}, says the same" in same, same
    unread = sn._bill_words(sn.Bill(0.2, 0.2, None, None), [{}], env)
    assert unread.endswith("the scheduler's accounting has not read it yet."), unread
    assert sn._bill_words(sn.Bill(0.0), [{"state": "queued"}], env) == "nothing billed yet: its job has not started."
    other = sn._bill_words(sn.Bill(0.4, 0.4, 0.15, t), [{"charged": 0.6}], {"unit": "billing units"})
    assert "(its envelope's `spent`: 0.6 billing units)" in other, other     # another unit: its own figure, named


# ================================================================================================================
# 3. A node given back: said as given back, never as the swarm `down`
# ================================================================================================================

async def test_a_node_given_back_is_said_as_given_back_never_as_the_swarm_down(tmp_path, monkeypatch):
    from hpc_bridge import display
    from hpc_bridge.models import CancelResult

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    try:
        out = await _running(w, g, monkeypatch)
        sid, native = out.swarm.swarm_id, out.job.native_id
        a = await _assign(w, sid, "w1")
        h, idx = a.handle, a.node.node
        assert (await _on(w, W1, h, "echo hi")).phase == "complete"
        res = await _as(w.app, W1, "cancel", id=h)
        assert res.status == "down" and [b.job_id for b in res.blocks_left] == [native], res   # the fields' meaning
        assert (res.node, res.swarm_id, res.swarm_state) == (idx, sid, "open"), res
        line = display.headline(res, display.Call(tool="cancel"))
        assert line == f"{h} · node {idx} given back · still billed with its job in {sid} until that job ends"
        assert "down" not in line and "may still bill" not in line and "free" not in line, line
        assert res.notice.startswith(f"Node {idx} given back ({h}): free in swarm {sid}, and it can be given again "
                                     f"with assign_node. It is still billed with its job {native} until that job "
                                     "ends."), res.notice
        assert "`down` is this node's handle, never the swarm: the swarm stays open" in res.notice, res.notice
        b = await _assign(w, sid, "w2")
        assert b.node.node == idx, b                                          # the node, given again
        again = await _as(w.app, W1, "cancel", id=h)                          # given back already: never "free" now
        assert display.headline(again, display.Call(tool="cancel")).startswith(f"{h} · node {idx} given back · still")
        assert "free" not in again.notice and "already given back" in again.notice, again.notice   # (it is W2's)
        assert (await _on(w, W2, b.handle, "sleep 600")).phase == "running"
        draining = await _as(w.app, W2, "cancel", id=b.handle)                # its command gets TERM
        assert draining.status == "draining", draining
        assert display.headline(draining, display.Call(tool="cancel")) == (
            f"{b.handle} · node {b.node.node} given back — draining · still billed with its job in {sid} until "
            "that job ends")
        said = _flat(draining.notice)
        assert "can be given again with" not in said and "free in swarm" not in said, said   # assign_node gives
        assert "free to be given again once nothing of it runs" in said, said                 # only a free node
        assert not {"node", "swarm_id", "swarm_state"} & set(CancelResult(id="batch-0123456789ab", status="down")
                                                              .model_dump()), "a batch's cancel carries none of them"
    finally:
        _reset_all(w)


def test_a_retired_node_s_headline_follows_its_swarm():
    from hpc_bridge import display
    from hpc_bridge.models import CancelResult

    h, sid = "hnd-0123456789ab", "swm-0123456789ab"
    closing = CancelResult(id=h, status="draining", node=2, swarm_id=sid, swarm_state="closing")
    closed = CancelResult(id=h, status="down", node=2, swarm_id=sid, swarm_state="closed")
    said = (display.headline(closing, display.Call(tool="cancel")), display.headline(closed, display.Call(tool="cancel")))
    assert said == (f"{h} · node 2 retired · {sid} closing — its job is being ended",
                    f"{h} · node 2 retired · {sid} closed — nothing of it bills"), said
    refused = CancelResult(id=h, status="refused")
    assert display.headline(refused, display.Call(tool="cancel")) == f"{h} · cancel (drain): refused"


# ================================================================================================================
# 4. per_agent_max names every handle the worker holds
# ================================================================================================================

async def test_per_agent_max_names_every_handle_the_worker_holds(tmp_path, monkeypatch):
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = (await _open(w, g, agents=2, nodes_per_agent=2)).swarm.swarm_id   # 4 nodes, two a worker (S2's shape)
    h1 = (await _assign(w, sid, "w1")).handle
    h2 = (await _assign(w, sid, "w1")).handle
    third = await _assign(w, sid, "w1")
    assert third.phase == "refused" and third.reason == "per_agent_max", third
    assert third.handles == [h1, h2] and third.handle == h2, third           # every one; the latest as before
    assert h1 in third.notice and h2 in third.notice, third.notice


# ================================================================================================================
# 5. poll_task's wait on a node's command: capped, and said
# ================================================================================================================

async def test_a_node_poll_s_wait_is_cut_at_the_node_s_cap_and_the_answer_says_so(tmp_path, monkeypatch):
    from hpc_bridge import counterpart, server, swarm_nodes

    assert swarm_nodes.NODE_POLL_MAX_S == counterpart.POLL_MAX_S == 60.0
    doc = _flat(inspect.cleandoc(server.poll_task.__doc__ or ""))
    assert 'A swarm node\'s command (a task_id "hnd-….n") waits at most 60 s a call' in doc, doc
    assert "a longer `wait` is cut to 60, and a running answer says so" in doc, doc
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    try:
        sid = (await _running(w, g, monkeypatch)).swarm.swarm_id
        h = (await _assign(w, sid, "w1")).handle
        run = await _on(w, W1, h, "sleep 600")
        assert run.phase == "running", run
        monkeypatch.setattr(swarm_nodes, "NODE_POLL_MAX_S", 0.3)             # the cap, small for the test
        monkeypatch.setattr(swarm_nodes, "CALL_TIMEOUT_S", 10.0)
        cut = await _as(w.app, W1, "poll_task", task_id=run.task_id, wait=2)
        assert cut.phase == "running", cut
        assert cut.notice.startswith("Your wait of 2 s was cut to 0.3 s, the most one poll of a swarm node's "
                                     "command waits."), cut.notice
        assert [c[2]["wait_s"] for c in w.exchange.calls if c[1] == "poll"][-1] == 0.3
        within = await _as(w.app, W1, "poll_task", task_id=run.task_id, wait=0.2)
        assert within.phase == "running" and "was cut" not in (within.notice or ""), within
    finally:
        _reset_all(w)


async def test_a_node_command_s_call_waits_as_long_as_it_says_up_to_the_node_s_cap(tmp_path, monkeypatch):
    from hpc_bridge import swarm_nodes

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    try:
        sid = (await _running(w, g, monkeypatch)).swarm.swarm_id
        h = (await _assign(w, sid, "w1")).handle
        monkeypatch.setattr(swarm_nodes, "NODE_WAIT_S", 0.4)                 # (small for the test, both)
        monkeypatch.setattr(swarm_nodes, "NODE_POLL_MAX_S", 0.6)
        for n, (args, waited) in enumerate((({}, 0.4), ({"wait_s": 0}, 0.0), ({"wait_s": -1}, 0.0),
                                            ({"wait_s": float("nan")}, 0.0), ({"wait_s": 0.2}, 0.2), ({"wait_s": 5}, 0.6),
                                            ({"wait_s": float("inf")}, 0.6))):
            out = await _on(w, W1, h, "sleep 600", session_id=f"s{n}", **args)
            assert out.phase == "running" and out.task_id.startswith(f"{h}."), (args, out)
            assert [c[2]["wait_s"] for c in w.exchange.calls if c[1] == "poll"][-1] == waited, args
            cut = "was cut to 0.6 s, the most one call for a swarm node's command waits." in out.notice
            assert cut == (args.get("wait_s", 0) > 1), (args, out.notice)
        polled = await _as(w.app, W1, "poll_task", task_id=out.task_id, wait=0)
        assert polled.phase == "running", polled
    finally:
        _reset_all(w)


# ================================================================================================================
# 7. The counterparts' billed start-up, said
# ================================================================================================================

async def test_the_counterparts_start_up_is_said_in_the_terms_assign_node_and_cold_start(tmp_path, monkeypatch):
    from hpc_bridge import swarm_sched

    words = swarm_sched.START_UP_WORDS
    assert words == ("each node's counterpart takes about 1–2 minutes after the job starts before it takes commands "
                     "(billed)")
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    ask = await _ask(w)
    assert ask.terms.start_up == words[0].upper() + words[1:] + ".", ask.terms
    assert words in _flat(ask.notice), ask.notice
    assert _user_confirms(g, ask.swarm.swarm_id).ok
    assert (await _as(w.app, COORD, "open_swarm", swarm_id=ask.swarm.swarm_id)).phase == "open"
    a = await _assign(w, ask.swarm.swarm_id, "w1")                            # the job is queued: its node starting
    assert a.phase == "assigned" and words in _flat(a.notice), a.notice
    cold = await _on(w, W1, a.handle, "hostname")
    assert cold.phase == "cold_start" and words in _flat(cold.notice), cold


# ================================================================================================================
# 8. A bare HPC_BRIDGE_ENVELOPE_MAX against node-hours: the refusal names what to write
# ================================================================================================================

async def test_a_bare_ceiling_s_refusal_of_node_hours_names_what_to_write(tmp_path, monkeypatch):
    from hpc_bridge.models import PartitionShape

    _fake_globus(monkeypatch)
    debug = PartitionShape(name="debug", kind="whole_node", cores=208, memory_gb=1024.0)   # node-hours (no weights)
    w = pbs_world(tmp_path, partitions=(debug,))
    monkeypatch.setenv("HPC_BRIDGE_ENVELOPE_MAX", "3")
    swarm = await _ask(w, queue="debug", agents=2, walltime="01:00:00")
    job = await _as(w.app, None, "submit_job", command="hostname", partition="debug", nodes=1, walltime="00:30:00",
                    whole_node=True, confirm_spend=False, envelope={"deadline_hours": 2})
    for out in (swarm, job):
        said = _flat(out.notice)
        assert out.phase == "refused" and out.reason == "envelope_ceiling", out
        assert "HPC_BRIDGE_ENVELOPE_MAX counts billing units (a bare number counts billing units)" in said, said
        assert "hpc-bridge never guesses which unit was meant" in said, said
        assert 'the operator sets it to "3 node-hours"' in said, said
    monkeypatch.setenv("HPC_BRIDGE_ENVELOPE_MAX", "3 node-hours")            # as the refusal says
    again = await _ask(w, queue="debug", agents=2, walltime="01:00:00")
    assert again.phase == "needs_confirmation", again
    for given in ("1234567", "2.5", "0.00001"):                               # the operator's figure, exactly
        monkeypatch.setenv("HPC_BRIDGE_ENVELOPE_MAX", given)                   # (review round 1: never 1.23457e+06)
        said = _flat((await _ask(w, queue="debug", agents=2, walltime="01:00:00")).notice)
        assert f'sets it to "{given} node-hours"' in said, said


# ================================================================================================================
# 9. reach.md: the swarm's domain facts
# ================================================================================================================

def test_reach_md_has_a_swarm_section_of_domain_facts():
    from tests.test_guidance import _skill_dir

    reach = (_skill_dir() / "reach.md").read_text()
    head = "## Several agents on one job: `open_swarm`"
    assert head in reach
    section = _flat(reach.split(head, 1)[1].split("\n## ", 1)[0])
    for fact in ("**A swarm is a scheduler job of N nodes that several agents of this harness share**",
                 "**The user confirms the budget in their own terminal.**",
                 "A yes in this chat (`confirm_spend`) never opens a swarm.",
                 "**The deadline counts from that sign-in, queue wait included.**",
                 "**The coordinator gives the nodes:** the agent that asked for the swarm calls `assign_node(swarm_id, "
                 "worker)`",
                 '**Workers run with `run_shell(node="hnd-…", command=…)`**',
                 'polled with `poll_task("hnd-….n")`, which waits at most 60 s a call',
                 "about 1–2 minutes after it starts while each node's counterpart comes up (billed)",
                 '**A worker gives its node back with `cancel("hnd-…")`**',
                 "**A node given back still bills until its job ends**",
                 "**While a swarm is open, every other billed path is refused**",
                 "**The dead-man switch:** if hpc-bridge goes quiet"):
        assert fact in section, fact
    assert not re.search(r"\bevery \d+ ?(s|sec|seconds|min|minutes)\b", section), "a cadence, not a domain fact"


# ================================================================================================================
# Review round 1 of #405: a node whose work could not be read is never freed, reset in place of a TERM, or ended at once
# ================================================================================================================

FAKE_PID = 4_100_001   # a made-up pid in a /proc tree under tmp: read, never signalled (its directory goes first)


def _hung_work(tmp_path, n, monkeypatch, session: str = "default"):
    """On node `n` (a real counterpart of the world), a process its command detached (`setsid python train.py &`) that
    sits in a GPU-driver call: a /proc tree under tmp whose environ read blocks until released. (its directory, the
    gate)."""
    from hpc_bridge import counterpart as cp

    monkeypatch.setattr(cp, "SCAN_S", 0.3)
    d = tmp_path / f"proc{n.node}" / str(FAKE_PID)
    d.mkdir(parents=True)
    (d / "stat").write_text(f"{FAKE_PID} (python) S 1 {FAKE_PID} {FAKE_PID} 0 -1 0 0 0 0 0 0 0 0 0 20 0 1 0 1 0 0\n")
    (d / "environ").write_bytes(f"{cp.WORK_MARKER}={n.id}/{session}".encode() + b"\0")
    gate = threading.Event()

    def read(path: str) -> bytes:
        if path == str(d / "environ"):
            gate.wait(60.0)
        return cp.read_environ(path)

    n.proc, n.read_environ = str(d.parent), read
    return d, gate


def _patient(monkeypatch) -> None:
    """A call's real bound (the world's 0.5 s is shorter than a scan's)."""
    from hpc_bridge import swarm_nodes, swarm_sched

    for mod in (swarm_sched, swarm_nodes):
        monkeypatch.setattr(mod, "CALL_TIMEOUT_S", 10.0)


async def test_a_give_back_never_frees_a_node_whose_work_could_not_be_read(tmp_path, monkeypatch):
    """The reviewer's scenario: a worker's detached `train.py` is stuck in a GPU-driver call. The give-back's node read
    answered running 0, unread 1; hpc-bridge read 0, sent a reset (which kills nothing it cannot read), freed the node,
    and gave it to the next worker while train.py ran. Now unread work takes the TERM path: the node drains, a renewal
    or the drained-node look never frees it while the work may run, and it is free once that work is gone."""
    from hpc_bridge import counterpart, swarm_nodes

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    gate = threading.Event()
    try:
        sid = (await _running(w, g, monkeypatch)).swarm.swarm_id
        _patient(monkeypatch)
        a = await _assign(w, sid, "w1")
        assert (await _on(w, W1, a.handle, "echo hi")).phase == "complete"
        idx = a.node.node
        d, gate = _hung_work(tmp_path, w.exchange.by_node(idx), monkeypatch)

        def node() -> dict:
            return next(x for x in _ledger().swarm_slices(sid) if x["slice_id"] == idx)

        out = await _as(w.app, W1, "cancel", id=a.handle)
        assert out.status == "draining", out                                  # never `down` with work that may run
        assert node()["state"] == "draining" and node()["running"] >= 1, node()
        given = [(await _assign(w, sid, f"w{i}")).node.node for i in (2, 3, 4)]
        assert idx not in given, given                                        # never given to the next worker
        await swarm_nodes.tick(w.app)                                         # its renewal: unread, still draining
        w.clock.advance(counterpart.GRACE_S + 1)
        await swarm_nodes.tick(w.app)                                         # past the grace: reset, still unread
        assert node()["state"] == "draining", node()
        shutil.rmtree(d)                                                      # the process leaves D state and ends
        gate.set()
        assert _settle(lambda: not w.exchange.by_node(idx)._stuck)
        await swarm_nodes.tick(w.app)
        assert node()["state"] == "free" and node()["running"] == 0, node()
    finally:
        gate.set()
        _reset_all(w)


async def test_a_swarm_s_drain_never_ends_its_job_at_once_while_a_node_s_work_could_not_be_read(tmp_path,
                                                                                                monkeypatch):
    """A drain with nothing running ends the job at once (nothing to checkpoint). A node whose work could not be read
    may be running: its drain takes the TERM and the grace, never the qdel at once."""
    from hpc_bridge import swarm_nodes

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    gate = threading.Event()
    try:
        sid = (await _running(w, g, monkeypatch)).swarm.swarm_id
        _patient(monkeypatch)
        d, gate = _hung_work(tmp_path, w.exchange.by_node(0), monkeypatch)
        await swarm_nodes.tick(w.app)                                         # the renewals read it: node 0 unread
        assert next(x for x in _ledger().swarm_slices(sid) if x["slice_id"] == 0)["running"] >= 1
        out = await _as(w.app, COORD, "cancel", id=sid, mode="drain")
        assert out.status == "draining" and _ledger().swarm_jobs(sid)[0]["stop"] == "draining", (out, _ledger().swarm(sid))
        assert w.sched.calls("qdel") == [], w.sched.calls("qdel")
        shutil.rmtree(d)
    finally:
        gate.set()
        _reset_all(w)


async def test_a_draining_give_back_says_what_was_actually_sent(tmp_path, monkeypatch):
    """Review round 2 of #405: the draining answer said "TERM, then a kill after the grace" for every draining
    give-back — an abort sends no TERM, nor does a drain whose node read nothing running but whose reset left work it
    could not read. It says what was sent."""
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    gate = threading.Event()
    try:
        sid = (await _running(w, g, monkeypatch)).swarm.swarm_id
        _patient(monkeypatch)
        a = await _assign(w, sid, "w1")
        assert (await _on(w, W1, a.handle, "echo hi")).phase == "complete"
        d, gate = _hung_work(tmp_path, w.exchange.by_node(a.node.node), monkeypatch)
        out = await _as(w.app, W1, "cancel", id=a.handle, mode="abort")      # a reset, which cannot kill it
        said = _flat(out.notice)
        assert out.status == "draining" and "TERM" not in said, out
        assert "work the node could not read in time is left, never killed blind" in said, said
        b = await _assign(w, sid, "w2")
        assert (await _on(w, W2, b.handle, "sleep 600")).phase == "running"
        term = _flat((await _as(w.app, W2, "cancel", id=b.handle)).notice)   # a drain with a command running
        assert "its commands got TERM, and what still runs after the grace" in term, term
        shutil.rmtree(d)
    finally:
        gate.set()
        _reset_all(w)


async def test_a_lost_node_heard_again_is_free_only_with_nothing_of_it_running(tmp_path, monkeypatch):
    """Review round 2 of #405 (pre-existing): a draining node — its holder gone, its command ignoring TERM — went
    silent (`lost`), and when its counterpart answered again the renewal made it `free` (no holder), whatever ran
    there: it was given to the next worker while the old command still ran, and the drained-node look, which only
    looks at draining nodes, never ended it. Heard again, it is free only once nothing of it runs."""
    from hpc_bridge import swarm_nodes

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    try:
        sid = (await _running(w, g, monkeypatch)).swarm.swarm_id
        a = await _assign(w, sid, "w1")
        idx = a.node.node
        assert (await _on(w, W1, a.handle, "trap '' TERM; sleep 600")).phase == "running"
        assert (await _as(w.app, W1, "cancel", id=a.handle)).status == "draining"

        def node() -> dict:
            return next(x for x in _ledger().swarm_slices(sid) if x["slice_id"] == idx)

        cp = w.exchange.by_node(idx)
        w.exchange.dead.add(cp.id)                                            # silent: three renewals missed
        w.clock.advance(swarm_nodes.SILENT_S + 1)
        await swarm_nodes.tick(w.app)
        assert node()["state"] == "lost", node()
        w.exchange.dead.discard(cp.id)                                        # heard again
        w.clock.advance(60)
        await swarm_nodes.tick(w.app)
        state, running = node()["state"], cp.work()[0]
        assert state in ("draining", "free") and not (state == "free" and running), (node(), running)
        for i in (2, 3, 4):                                                   # whoever gets the node gets it bare
            if (await _assign(w, sid, f"w{i}")).node.node == idx:
                assert cp.work()[0] == 0, cp.work()
    finally:
        _reset_all(w)


def _settle(pred, s: float = 10.0) -> bool:
    end = time.time() + s
    while time.time() < end:
        if pred():
            return True
        time.sleep(0.05)
    return pred()


def test_the_server_imports_where_posix_only_signals_do_not_exist():
    """Windows has no SIGUSR1/SIGUSR2/SIGHUP/SIGKILL/SIGCONT. The node program (counterpart.py) names them in its signal
    table, so the server must never import it at start: an import of it from swarm_nodes crashed the server's boot on
    Windows (CI, PR #405: "module 'signal' has no attribute 'SIGUSR1'", then "Connection closed"). Run in a subprocess
    with those names taken out of `signal`, as on Windows."""
    import os
    import subprocess
    import sys
    from pathlib import Path

    probe = ("import signal, sys\n"
             "for n in ('SIGUSR1', 'SIGUSR2', 'SIGHUP', 'SIGKILL', 'SIGCONT'):\n"
             "    hasattr(signal, n) and delattr(signal, n)\n"
             "import hpc_bridge.server\n"
             "assert 'hpc_bridge.counterpart' not in sys.modules, 'the server imported the node program'\n")
    src = str(Path(__file__).resolve().parents[1] / "src")
    env = {**os.environ, "PYTHONPATH": src + os.pathsep + os.environ.get("PYTHONPATH", "")}
    done = subprocess.run([sys.executable, "-c", probe], env=env, capture_output=True, text=True, timeout=120)
    assert done.returncode == 0, done.stderr[-2000:]
