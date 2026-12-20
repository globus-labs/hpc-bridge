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
   and notice say the node was given back, free in the swarm, still billed with its job until the swarm ends.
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
import time

import pytest

from tests.swarm_world import pbs_world
from tests.test_swarm_phase2 import COORD, W1, _fake_globus, _ledger, _user_confirms
from tests.test_swarm_phase3 import _as, _ask, _assign, _clocked, _on, _open, _running
from tests.test_swarm_phase3 import pytestmark as _phase3_marks
from tests.test_swarm_pilot import _reset_all

pytestmark = _phase3_marks


def _flat(text: str | None) -> str:
    return " ".join((text or "").split())


def _hhmm(t: float) -> str:
    return time.strftime("%H:%M", time.localtime(t))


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
        nodes = len(led.swarm_nodes(sid))
        read_at = w.clock.t                                                   # the scheduler's accounting, read now
        led.update_job(job["id"], charged=0.15 * float(job["rate"]) / nodes, meter_source="qstat", metered_at=read_at)
        w.clock.advance(0.1 * 3600)                                           # its clock runs on: 4 nodes × 6 min
        st = await _as(w.app, COORD, "status", id=sid)
        sw = st.swarm
        assert sw.accounting_node_hours == pytest.approx(0.15) and sw.accounting_read_at == pytest.approx(read_at)
        assert sw.clock_node_hours is not None and sw.clock_node_hours > 0.39, sw
        assert sw.billed_node_hours == pytest.approx(max(sw.clock_node_hours, 0.15), abs=1e-6), sw
        said = _flat(st.notice)
        assert (f"{sw.clock_node_hours:.3g} node-hours billed by its own clock since the job started (its nodes × the "
                "time since the scheduler's start)") in said, said
        assert f"the scheduler's accounting, read {_hhmm(read_at)}, says 0.15 so far (its envelope's `spent`" in said
        assert "the two agree once the job ends" in said, said
        worker = (await _as(w.app, W1, "status", id=sid)).swarm
        assert (worker.clock_node_hours, worker.accounting_node_hours) == (None, None), worker   # the coordinator's
    finally:
        _reset_all(w)


def test_the_bill_s_words_never_give_two_unexplained_numbers():
    from hpc_bridge import swarm_nodes as sn

    t = 1797800000.0
    env = {"unit": "node-hours"}
    both = sn._bill_words(sn.Bill(0.371, 0.371, 0.1489, t), {"charged": 0.1489}, env)
    assert both.startswith("0.371 node-hours billed by its own clock since the job started"), both
    assert f"the scheduler's accounting, read {_hhmm(t)}, says 0.149 so far (its envelope's `spent`)" in both, both
    ended = sn._bill_words(sn.Bill(0.88, None, 0.88, t), {"charged": 0.88, "ended_at": t}, env)
    assert ended == f"0.88 node-hours billed, by the scheduler's accounting (read {_hhmm(t)}: its envelope's `spent`).", \
        ended
    same = sn._bill_words(sn.Bill(0.5, 0.5, 0.5, t), {"charged": 0.5}, env)
    assert f"the scheduler's accounting, read {_hhmm(t)}, says the same" in same, same
    unread = sn._bill_words(sn.Bill(0.2, 0.2, None, None), {}, env)
    assert unread.endswith("the scheduler's accounting has not read it yet."), unread
    assert sn._bill_words(sn.Bill(0.0), {"state": "queued"}, env) == "nothing billed yet: its job has not started."
    other = sn._bill_words(sn.Bill(0.4, 0.4, 0.15, t), {"charged": 0.6}, {"unit": "billing units"})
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
        assert line == f"{h} · node {idx} given back · free in {sid}, still billed with its job until the swarm ends"
        assert "down" not in line and "may still bill" not in line, line
        assert res.notice.startswith(f"Node {idx} given back ({h}): free in swarm {sid}, still billed with its job "
                                     f"{native} until the swarm ends."), res.notice
        assert "`down` is this node's handle, never the swarm: the swarm stays open" in res.notice, res.notice
        again = await _as(w.app, W1, "cancel", id=h)                          # given back already: the same words
        assert display.headline(again, display.Call(tool="cancel")).startswith(f"{h} · node {idx} given back · free")
        b = await _assign(w, sid, "w1")
        assert (await _on(w, W1, b.handle, "sleep 600")).phase == "running"
        draining = await _as(w.app, W1, "cancel", id=b.handle)                # its command gets TERM
        assert draining.status == "draining", draining
        assert display.headline(draining, display.Call(tool="cancel")) == (
            f"{b.handle} · node {b.node.node} given back — its commands get TERM · free in {sid}, still billed with "
            "its job until the swarm ends")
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
        assert 'the operator writes HPC_BRIDGE_ENVELOPE_MAX="3 node-hours"' in said, said
    monkeypatch.setenv("HPC_BRIDGE_ENVELOPE_MAX", "3 node-hours")            # as the refusal says
    again = await _ask(w, queue="debug", agents=2, walltime="01:00:00")
    assert again.phase == "needs_confirmation", again


# ================================================================================================================
# 9. reach.md: the swarm's domain facts
# ================================================================================================================

def test_reach_md_has_a_swarm_section_of_domain_facts():
    from tests.test_guidance import _skill_dir

    reach = (_skill_dir() / "reach.md").read_text()
    head = "## Several agents on one job: `open_swarm`"
    assert head in reach
    section = _flat(reach.split(head, 1)[1].split("\n## ", 1)[0])
    for fact in ("**A swarm is ONE scheduler job of N nodes that several agents of this harness share**",
                 "**The user confirms the budget in their own terminal.**",
                 "A yes in this chat (`confirm_spend`) never opens a swarm.",
                 "**The deadline counts from that sign-in, queue wait included.**",
                 "**The coordinator gives the nodes:** the agent that asked for the swarm calls `assign_node(swarm_id, "
                 "worker)`",
                 '**Workers run with `run_shell(node="hnd-…", command=…)`**',
                 'polled with `poll_task("hnd-….n")`, which waits at most 60 s a call',
                 "about 1–2 minutes after it starts while each node's counterpart comes up (billed)",
                 '**A worker gives its node back with `cancel("hnd-…")`**',
                 "**A node given back still bills until the swarm ends**",
                 "**While a swarm is open, every other billed path is refused**",
                 "**The dead-man switch:** if hpc-bridge goes quiet"):
        assert fact in section, fact
    assert not re.search(r"\bevery \d+ ?(s|sec|seconds|min|minutes)\b", section), "a cadence, not a domain fact"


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
