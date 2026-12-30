"""Swarm phase 3: what the third live attempt on Aurora found (2026-12-03, swarm swm-2f9c5936fb96, job 9156633).

The lead counterpart died 92 s into the job (its exchange listener cut mid-body: tests/test_exchange_cut.py), and the
job ended with it. What came after, one finding at a time (each written failing first, against ddd6693):
1. Spend honesty. status said "0 node-hours billed" for a job PBS ran 1 min 32 s on 2 nodes, with no exit status and
   the plain "its job ended": the job's start (qstat's stime) was read in the laptop's time zone, not the login
   node's (Aurora prints UTC), so it lay hours in the future and counted nothing. A job that ran never reads 0: the
   scheduler's own reading of the ended job (PBS: used walltime × its nodes, Exit_status), or "not known yet".
2. A node that does not answer names the bound (it said "within the bound ()") and what hpc-bridge knows of the node
   (lost: no "send it again").
3. If hpc-bridge's own listener dies, its renewals still reach the counterparts (a renewal is a send) and would keep
   alive a job it cannot hear: once no counterpart has been heard for the swarm's dead-man time, it stops renewing
   and says so, and the counterparts end the job themselves.
"""
from __future__ import annotations

import pytest

from tests.swarm_world import pbs_world, swarm_job
from tests.test_swarm_phase2 import COORD, W1, _fake_globus, _ledger
from tests.test_swarm_phase3 import _as, _assign, _on, _running
from tests.test_swarm_phase3 import pytestmark as _phase3_marks

pytestmark = _phase3_marks

FACILITY_TZ = "FAC-14"   # a POSIX zone 14 h east of UTC: the login node's own clock, never the laptop's


def _facility_tz(w, monkeypatch, tz: str = FACILITY_TZ) -> None:
    """The login node prints times in its own zone (Aurora's qstat: UTC), whatever the laptop's is."""
    real = w.login.env
    monkeypatch.setattr(w.login, "env", lambda: {**real(), "TZ": tz})


# ---- 1. spend honesty -------------------------------------------------------------------------------------------------

async def test_the_jobs_start_is_read_in_the_login_nodes_time_zone(tmp_path, monkeypatch):
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    _facility_tz(w, monkeypatch)
    out = await _running(w, g, monkeypatch)
    started = _ledger().swarm_jobs(out.swarm.swarm_id)[0]["started_at"]
    assert started == pytest.approx(float(swarm_job(w)["start_time"]), abs=1.0), started   # its stime, to the second


async def test_a_job_that_ended_on_its_own_reads_what_it_billed_its_exit_and_why(tmp_path, monkeypatch):
    from hpc_bridge import swarm_nodes

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    _facility_tz(w, monkeypatch)
    out = await _running(w, g, monkeypatch)
    sid, nodes = out.swarm.swarm_id, out.terms.nodes_per_job
    job = swarm_job(w)
    w.clock.advance(92)
    w.exchange.dead.update(w.exchange.nodes)                                   # the lead died; job.sh ended with it
    w.sched.set(str(job["id"]), state="FAILED", end_time=w.clock.t)            # F, Exit_status 1, walltime 00:01:32
    await swarm_nodes.tick(w.app)
    st = await _as(w.app, COORD, "status", id=sid)
    assert st.swarm.state == "closed", st
    # 92 s on each node (to the second: stime has no fraction), never less (r1: the larger of used and start→end)
    assert nodes * 92 / 3600 - 1e-6 <= st.swarm.billed_node_hours <= nodes * 93 / 3600, st.swarm
    assert f"{st.swarm.billed_node_hours:.3g} node-hours billed" in (st.notice or ""), st.notice
    info = st.swarm.job
    assert info.exit_code == 1 and info.meter_source == "qstat", info
    assert info.charged == pytest.approx(st.swarm.billed_node_hours, abs=1e-4), info   # the terms' unit: 1/node-hour
    why = _ledger().swarm(sid)["close_reason"]
    assert "exit 1" in why and "1 min 32 s" in why, why
    assert f"{job['name']}.o{job['id']}" in why, why                           # where its output (the cause) is


async def test_a_job_that_ran_never_reads_0_billed_when_its_start_is_not_known(tmp_path, monkeypatch):
    from hpc_bridge import swarm_nodes

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    out = await _running(w, g, monkeypatch)
    sid = out.swarm.swarm_id
    job = swarm_job(w)
    _ledger().update_job(_ledger().swarm(sid)["job_id"], started_at=w.clock.t + 6 * 3600)   # a start read wrong: after its end
    w.clock.advance(92)
    w.exchange.dead.update(w.exchange.nodes)
    w.sched.knob(hide_sacct=[str(job["id"])])                                  # its end is not listed: no reading
    await swarm_nodes.tick(w.app)
    st = await _as(w.app, COORD, "status", id=sid)
    assert st.swarm.state == "closed", st
    assert st.swarm.billed_node_hours is None, st.swarm
    assert "not known" in (st.notice or "") and " 0 node-hours" not in (st.notice or ""), st.notice


# ---- 2. a node that does not answer -----------------------------------------------------------------------------------

async def test_a_node_that_does_not_answer_names_the_bound_and_what_is_known_of_it(tmp_path, monkeypatch):
    from hpc_bridge import swarm_nodes, swarm_sched

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = (await _running(w, g, monkeypatch)).swarm.swarm_id
    h = (await _assign(w, sid, "w1")).handle
    assert (await _on(w, W1, h, "true")).phase == "complete"                   # the node is w1's now

    async def silent(*a, **kw):
        raise TimeoutError()                                                   # asyncio.wait_for's: no text

    monkeypatch.setattr(w.app.exchange, "call", silent)
    got = await _on(w, W1, h, "hostname")
    notice = got.notice or ""
    assert got.phase == "no_answer" and "()" not in notice, notice           # missed, never failed (2026-12-20)
    assert f"{swarm_sched.CALL_TIMEOUT_S:g} s" in notice and "TimeoutError" in notice, notice
    w.clock.advance(swarm_nodes.SILENT_S + 1)                                  # no heartbeat since: lost
    await swarm_nodes.tick(w.app)
    lost = await _on(w, W1, h, "hostname")
    notice = lost.notice or ""
    assert lost.phase == "no_answer" and "lost" in notice and "Send it again" not in notice, notice
    assert f"{swarm_nodes.SILENT_S:g} s" in notice, notice


# ---- 3. a swarm hpc-bridge cannot hear --------------------------------------------------------------------------------

async def test_a_swarm_hpc_bridge_cannot_hear_is_not_kept_alive_by_its_renewals(tmp_path, monkeypatch):
    from hpc_bridge import swarm_nodes, swarm_sched

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    out = await _running(w, g, monkeypatch, dead_man_minutes=15)
    for mod in (swarm_sched, swarm_nodes):
        monkeypatch.setattr(mod, "CALL_TIMEOUT_S", 0.05)
    sid = out.swarm.swarm_id
    w.exchange.deaf = True                       # hpc-bridge's listener is dead: its calls still arrive, nothing returns
    renews: list[int] = []
    said = ""
    for _ in range(12):                          # an hour, a look every 5 minutes, the coordinator still calling
        w.clock.advance(300)
        w.exchange.tick()
        await swarm_nodes.tick(w.app)
        renews.append(sum(1 for c in w.exchange.calls if c[1] == "renew"))
        st = await _as(w.app, COORD, "status", id=sid)
        said = said or ("renew" in (st.notice or "") and st.notice) or ""
        if _ledger().swarm(sid)["state"] == "closed":
            break
    assert renews[-1] == renews[3], renews       # none after the dead-man time with nothing heard
    assert "15 min" in said and "renew" in said, said
    assert swarm_job(w)["state"] == "COMPLETED", swarm_job(w)                # its counterparts ended the job
    assert _ledger().swarm(sid)["state"] == "closed"
