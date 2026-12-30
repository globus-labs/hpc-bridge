"""Swarm phase 3, attempt 3: the review of bec3b05 (an independent adversarial review's probes, made tests).

What it pins (each written failing first, against bec3b05):
1. An ended job's bill is the larger of PBS's used walltime and its start→end, start→end when PBS has none: never 0
   for a job that ran (PBS may list an ended job with no used walltime). Since the code review's slice 7 that is Jobs
   mode's meter reading (`meter.parse_pbs`), the swarm's job's one meter, so it is pinned there.
2. ...and never below its queue's minimum charge (`min_charge_h`, which the swarm's terms quote): the rule Jobs mode's
   meter bills by (`meter.billed_s`).
3. A node that does not answer says what is known: with a ticket the command started (poll it); without one it may
   or may not have run — never "most likely did not run" (a lost node still gets sends), never "use another node".
4. An install that never answers is bounded by its task's own ceiling: past it the submit fails, naming it. Each
   swarm's install runs in that swarm's own login session, so one wedged install blocks no other swarm.
5. The scheduler's times are read under TZ=UTC0 (the repo's idiom for sacct and scontrol), never in a zone guessed
   from an offset read at another moment (a DST change) or from the laptop.
8. Two installs (two swarms, or a restart's resend) never race: the install holds the facility home's
   lock (`flock`, where the login node has it).
7. Before it stops renewing a swarm it cannot hear, hpc-bridge rebuilds its exchange client once.
9. A job that ended names its cause only when it is known (its exit status, its walltime reached); a bill that is
   not known never says the job ran.
"""
from __future__ import annotations

import calendar
import os
import time

import pytest

from tests.support import node_home
from tests.support.runners import _PendingFuture
from tests.swarm_world import pbs_world, swarm_job
from tests.test_swarm_laydown import INSTALL, _installs
from tests.test_swarm_phase2 import COORD, W1, _fake_globus, _ledger, _user_confirms
from tests.test_swarm_phase3 import _as, _ask, _assign, _on, _running
from tests.test_swarm_phase3 import pytestmark as _phase3_marks

pytestmark = _phase3_marks


def _job_of(sid: str) -> dict:
    led = _ledger()
    return led.job(led.swarm(sid)["job_id"])


# ---- 1 and 2. the ended job's bill ------------------------------------------------------------------------------------

def _pbs_reading(job: dict, **top):
    """Jobs mode's meter reading (the swarm's job's one meter since the code review's slice 7) of one PBS job 77, as
    qstat -f -F json lists it under TZ=UTC0, at 4 per hour with a 2 h walltime."""
    import json

    from hpc_bridge import meter

    out = f"HPCB_QSTAT_BEGIN\n{json.dumps({**top, 'Jobs': {'77.pbs': job}})}\nHPCB_QSTAT_RC=0\n"
    row = {"native_id": "77.pbs", "rate": 4.0, "worst_case": 8.0, "walltime_s": 7200.0}
    return meter.job_reading(row, meter.parse_pbs(out))


def _utc(t: float) -> str:
    return time.strftime("%a %b %e %H:%M:%S %Y", time.gmtime(t))             # as qstat prints it under TZ=UTC0


T0 = 1_800_000_000.0


def test_an_ended_job_bills_the_larger_of_its_used_walltime_and_its_start_to_end():
    r = _pbs_reading({"job_state": "F", "Exit_status": 1, "stime": _utc(T0), "obittime": _utc(T0 + 165),
                      "resources_used": {"walltime": "00:01:32"},               # PBS counted 92 s of a 165 s run
                      "Resource_List": {"walltime": "02:00:00"}})
    assert r.charged == pytest.approx(4.0 * 165 / 3600, abs=1e-6), r


def test_an_ended_job_with_no_used_walltime_bills_its_start_to_end():
    r = _pbs_reading({"job_state": "F", "Exit_status": 271, "stime": _utc(T0), "obittime": _utc(T0 + 3600),
                      "Resource_List": {"walltime": "02:00:00"}})              # e.g. a force-deleted job
    assert r.charged == pytest.approx(4.0, abs=1e-6) and r.committed == 0.0, r


async def test_an_ended_job_bills_at_least_its_queues_minimum_charge(tmp_path, monkeypatch):
    from hpc_bridge import swarm_nodes

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    out = await _running(w, g, monkeypatch, agents=2, queue="minq", walltime="01:00:00")   # minq: 2 h minimum
    sid, nodes = out.swarm.swarm_id, out.terms.nodes_per_job
    job = swarm_job(w)
    w.clock.advance(92)
    w.exchange.dead.update(w.exchange.nodes)
    w.sched.set(str(job["id"]), state="FAILED", end_time=w.clock.t)
    await swarm_nodes.tick(w.app)
    st = await _as(w.app, COORD, "status", id=sid)
    assert _job_of(sid)["charged"] == pytest.approx(nodes * 2.0, abs=1e-4), _job_of(sid)
    assert st.swarm.billed_node_hours == pytest.approx(nodes * 2.0, abs=1e-4), st.swarm


# ---- 3. a node that does not answer: what is known --------------------------------------------------------------------

async def test_a_lost_node_whose_answer_is_lost_may_have_run_the_command(tmp_path, monkeypatch):
    from hpc_bridge import swarm_nodes, swarm_sched

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = (await _running(w, g, monkeypatch)).swarm.swarm_id
    h = (await _assign(w, sid, "w1")).handle
    assert (await _on(w, W1, h, "true")).phase == "complete"                  # the node is w1's now
    for mod in (swarm_sched, swarm_nodes):
        monkeypatch.setattr(mod, "CALL_TIMEOUT_S", 0.05)
    w.exchange.deaf = True                                                    # sends arrive, nothing comes back
    w.clock.advance(swarm_nodes.SILENT_S + 1)
    await swarm_nodes.tick(w.app)
    assert {n["state"] for n in _ledger().swarm_slices(sid)} == {"lost"}
    marker = tmp_path / "it-ran.txt"
    got = await _on(w, W1, h, f"echo ran > {marker}")
    notice = got.notice or ""
    assert got.phase == "no_answer" and "may or may not have run" in notice, notice
    assert "did not run" not in notice and "another node" not in notice, notice
    assert "lost" in notice, notice


async def test_a_command_with_a_ticket_started_and_is_polled_not_moved(tmp_path, monkeypatch):
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = (await _running(w, g, monkeypatch)).swarm.swarm_id
    h = (await _assign(w, sid, "w1")).handle
    real = w.app.exchange.call

    async def call(cp, action, args, *, timeout):
        if action == "poll":
            raise TimeoutError()
        return await real(cp, action, args, timeout=timeout)

    monkeypatch.setattr(w.app.exchange, "call", call)
    got = await _on(w, W1, h, "sleep 1; echo hi")
    notice = got.notice or ""
    assert got.phase == "no_answer" and "started" in notice and f'poll_task("{h}.1")' in notice, notice
    assert "did not run" not in notice and "another node" not in notice, notice


# ---- 4. the install: bounded by its ceiling, one session per swarm ----------------------------------------------------

def _first_install_never_answers(w, monkeypatch) -> list:
    """The first install's task never answers (lost on its way); any later one answers as it ran."""
    real = w.login.submit
    held: list = []

    def submit(command):
        fut = real(command)
        if INSTALL in w.login.commands[-1] and not held:
            held.append(_PendingFuture())
            return held[-1]
        return fut

    monkeypatch.setattr(w.login, "submit", submit)
    return held


async def test_an_install_with_no_result_past_its_ceiling_fails_the_submit_naming_it(tmp_path, monkeypatch):
    # (attempt-4 review: past its ceiling alone it may be queued, still being set up; past the grace for a lost task,
    # `warmth._overdue`, it has failed)
    from hpc_bridge import warmth

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = (await _ask(w)).swarm.swarm_id
    assert _user_confirms(g, sid).ok
    _first_install_never_answers(w, monkeypatch)
    first = await _as(w.app, COORD, "open_swarm", swarm_id=sid)
    assert first.phase == "open" and first.job is None, first                  # still being set up
    for h in w.app.tasks.values():                                             # its ceiling passes, no result
        h.submitted_at -= h.ceiling_s + warmth._LOST_TASK_GRACE_S + 1
    out = await _as(w.app, COORD, "open_swarm", swarm_id=sid)
    assert out.phase == "refused" and out.reason == "not_submitted", out      # (B8: the swarm stays open)
    assert "ceiling" in (out.notice or ""), out.notice
    assert _installs(w) == 1 and w.sched.calls("qsub") == []


async def test_one_swarms_unanswered_install_never_blocks_the_next_swarms(tmp_path, monkeypatch):
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    node_home.stage(w.home)
    first = (await _ask(w)).swarm.swarm_id
    assert _user_confirms(g, first).ok
    _first_install_never_answers(w, monkeypatch)
    assert (await _as(w.app, COORD, "open_swarm", swarm_id=first)).job is None
    assert (await _as(w.app, COORD, "cancel", id=first, mode="abort")).status == "down"
    second = (await _ask(w, walltime="01:00:00")).swarm.swarm_id
    assert second != first and _user_confirms(g, second).ok
    out = await _as(w.app, COORD, "open_swarm", swarm_id=second)
    assert out.phase == "open" and out.job is not None, out                    # its own install, its own session
    assert _installs(w) == 2 and len(w.sched.calls("qsub")) == 1


# ---- 8. two installs never race --------------------------------------------------------------------------------------

async def test_the_install_takes_the_facility_homes_install_lock(tmp_path, monkeypatch):
    from tests.test_swarm_phase3 import _open

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    await _open(w, g)
    assert (w.home / "flock.calls").read_text().split("\n")[0].endswith(" 9")   # held for the whole install
    # (attempt-4 review: bounded, `flock -w`: tests/test_swarm_attempt4_r1.py)
    assert (w.home / ".hpc-bridge" / "counterpart" / "install.lock").exists()


# ---- 5. times read under TZ=UTC0 --------------------------------------------------------------------------------------

def test_the_listing_runs_under_utc_and_reads_its_times_as_utc_whatever_the_laptops_zone():
    from hpc_bridge import swarm_sched

    assert "env TZ=UTC0 qstat" in swarm_sched._listing_cmd("pbs", ["77"])
    assert "env TZ=UTC0 squeue" in swarm_sched._listing_cmd("slurm", ["77"])
    start = calendar.timegm((2026, 11, 1, 8, 30, 0, 0, 0, 0))                # 00:30 PDT, just before a fall-back
    printed = time.strftime("%a %b %e %H:%M:%S %Y", time.gmtime(start))      # as qstat prints it under TZ=UTC0
    out = f'HPCB_QSTAT_BEGIN\n{{"Jobs":{{"77.pbs":{{"job_state":"R","stime":"{printed}"}}}}}}\nHPCB_QSTAT_END 0\n'
    old = os.environ.get("TZ")
    os.environ["TZ"] = "America/Los_Angeles"                                  # the laptop's zone: never used
    time.tzset()
    try:
        assert swarm_sched._parse_listing("pbs", out)["77"].start == float(start)
        sq = f"HPCB_QSTAT_BEGIN\n77|RUNNING|{time.strftime('%Y-%m-%dT%H:%M:%S', time.gmtime(start))}\nHPCB_QSTAT_END 0\n"
        assert swarm_sched._parse_listing("slurm", sq)["77"].start == float(start)
    finally:
        if old is None:
            os.environ.pop("TZ", None)
        else:
            os.environ["TZ"] = old
        time.tzset()


# ---- 7. a client rebuilt once before giving up ------------------------------------------------------------------------

async def _deaf_for_an_hour(w, sid) -> list[int]:
    from hpc_bridge import swarm_nodes

    renews: list[int] = []
    for _ in range(12):
        w.clock.advance(300)
        w.exchange.tick()
        await swarm_nodes.tick(w.app)
        renews.append(sum(1 for c in w.exchange.calls if c[1] == "renew"))
        await _as(w.app, COORD, "status", id=sid)                             # the coordinator is still there
        if _ledger().swarm(sid)["state"] == "closed":
            break
    return renews


async def test_a_listener_a_rebuild_revives_keeps_its_swarm(tmp_path, monkeypatch):
    from hpc_bridge import swarm_nodes, swarm_sched

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    out = await _running(w, g, monkeypatch, dead_man_minutes=15)
    for mod in (swarm_sched, swarm_nodes):
        monkeypatch.setattr(mod, "CALL_TIMEOUT_S", 0.05)
    w.exchange.deaf = True
    w.exchange.heals_on_reconnect = True                                      # a dead listener a new client revives
    await _deaf_for_an_hour(w, out.swarm.swarm_id)
    assert w.exchange.reconnects == 1
    assert _ledger().swarm(out.swarm.swarm_id)["state"] == "open" and swarm_job(w)["state"] == "RUNNING"


async def test_a_listener_a_rebuild_does_not_revive_gives_up_after_one_rebuild(tmp_path, monkeypatch):
    from hpc_bridge import swarm_nodes, swarm_sched

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    out = await _running(w, g, monkeypatch, dead_man_minutes=15)
    for mod in (swarm_sched, swarm_nodes):
        monkeypatch.setattr(mod, "CALL_TIMEOUT_S", 0.05)
    w.exchange.deaf = True
    renews = await _deaf_for_an_hour(w, out.swarm.swarm_id)
    assert w.exchange.reconnects == 1, w.exchange.reconnects
    assert renews[-1] == renews[4], renews                                     # one more round, then none
    assert swarm_job(w)["state"] == "COMPLETED", swarm_job(w)


# ---- 9. wording --------------------------------------------------------------------------------------------------------

async def test_an_ended_job_names_its_cause_only_when_known(tmp_path, monkeypatch):
    from hpc_bridge import swarm_sched

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    out = await _running(w, g, monkeypatch, walltime="01:00:00")
    sid = out.swarm.swarm_id
    led = _ledger()
    row, job = led.swarm(sid), _job_of(sid)
    w.clock.t = float(job["started_at"]) + 3600
    swarm_sched._finished(led, row, job, swarm_sched.Listed("GONE", None, 271, 3600.0, None, listed=True))
    why = led.swarm(sid)["close_reason"]
    assert "walltime" in why and "exit 271" in why and "lead counterpart" not in why, why


async def test_a_bill_not_known_never_says_the_job_ran(tmp_path, monkeypatch):
    from hpc_bridge import swarm_nodes

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    out = await _running(w, g, monkeypatch)
    sid = out.swarm.swarm_id
    _ledger().update_job(_ledger().swarm(sid)["job_id"], started_at=None)
    w.sched.knob(hide_sacct=[str(swarm_job(w)["id"])])                         # its end is not listed: nothing read
    w.exchange.dead.update(w.exchange.nodes)
    await swarm_nodes.tick(w.app)
    st = await _as(w.app, COORD, "status", id=sid)
    assert st.swarm.billed_node_hours is None and "not known" in (st.notice or ""), st.notice
    assert "ran" not in (st.notice or "").split("not known")[1].split(".")[0], st.notice
