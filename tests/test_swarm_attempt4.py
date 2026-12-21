"""Swarm phase 3, attempt 4 on Aurora (2026-12-03, swarm swm-5770328e3dc2, job 9157931): every live check passed;
three small items it showed (1 and 2 written failing first, against 4735799):
1. A job its coordinator drained read FAILED (exit 143): that exit is the SIGTERM hpc-bridge's own stop sent. When
   the swarm has a stop of hpc-bridge's, an exit that stop explains (0: the lead ended when asked; a TERM or a KILL)
   reads CANCELLED, its exit status still recorded; a non-zero exit of the job's own still reads FAILED.
2. A retired handle's refusal said "was given back (given back (drain))".
3. A node session's cwd seemed to reset across the server restart. It did not: the command before (the "(c)" check)
   ran `cd $HOME;` at its top level, and that is the cwd the session kept. A node's sessions live with its
   counterpart (in the job's directory, by node and session name), so they outlive hpc-bridge's process; this test
   pins that across a takeover.
"""
from __future__ import annotations

import pytest

from tests.swarm_world import new_server, pbs_world
from tests.test_swarm_phase2 import COORD, W1, _fake_globus, _ledger
from tests.test_swarm_phase3 import _as, _assign, _on, _running
from tests.test_swarm_phase3 import pytestmark as _phase3_marks

pytestmark = _phase3_marks


async def _ended_after_our_stop(w, g, monkeypatch, exit_status: int) -> str:
    """A swarm its coordinator drained (the stop went as far as a qdel), whose job PBS then lists ended."""
    from hpc_bridge import swarm_sched

    sid = (await _running(w, g, monkeypatch)).swarm.swarm_id
    led = _ledger()
    led.update_swarm(sid, state="closing", stop="qdel_sent", stop_at=w.clock.t,
                     close_reason="drained by its coordinator (cancel)")
    row = led.swarm(sid)
    swarm_sched._finished(led, row, led.job(row["job_id"]),      # it ended after the stop (attempt-4 review)
                          swarm_sched.Listed("GONE", None, exit_status, 369.0, None, listed=True, end=w.clock.t + 30))
    return sid


@pytest.mark.slow
async def test_a_job_its_coordinator_drained_reads_cancelled_with_its_exit_status_kept(tmp_path, monkeypatch):
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = await _ended_after_our_stop(w, g, monkeypatch, 143)                  # bash's 128 + SIGTERM: our stop's
    job = _ledger().job(_ledger().swarm(sid)["job_id"])
    assert job["sched_state"] == "CANCELLED" and job["exit_code"] == 143, job
    st = await _as(w.app, COORD, "status", id=sid)
    assert st.swarm.job.state == "CANCELLED", st.swarm.job


@pytest.mark.slow
async def test_an_exit_of_the_jobs_own_still_reads_failed_after_a_stop(tmp_path, monkeypatch):
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = await _ended_after_our_stop(w, g, monkeypatch, 1)                    # it failed on its own first
    job = _ledger().job(_ledger().swarm(sid)["job_id"])
    assert job["sched_state"] == "FAILED" and job["exit_code"] == 1, job


@pytest.mark.slow
async def test_a_retired_handles_refusal_says_why_once(tmp_path, monkeypatch):
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = (await _running(w, g, monkeypatch)).swarm.swarm_id
    h = (await _assign(w, sid, "w1")).handle
    assert (await _as(w.app, COORD, "cancel", id=h, mode="drain")).status == "down"
    got = await _on(w, W1, h, "pwd")
    notice = got.notice or ""
    # (the Aurora pilot, 2026-12-08: it says who gave it back, never "given back (drain)" — tests/test_swarm_pilot.py)
    assert got.reason == "node_released" and "given back by the coordinator" in notice, notice
    assert "given back (given back" not in notice, notice


@pytest.mark.slow
async def test_a_node_sessions_cwd_outlives_a_server_restart(tmp_path, monkeypatch):
    from hpc_bridge import swarm_nodes

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = (await _running(w, g, monkeypatch)).swarm.swarm_id
    h = (await _assign(w, sid, "w1")).handle
    there = tmp_path / "live"
    there.mkdir()
    assert (await _on(w, W1, h, f"cd {there}")).phase == "complete"
    w2 = new_server(w)                                                         # the first server dies; B takes over
    w.clock.advance(swarm_nodes.STALE_S + 1)
    await swarm_nodes.tick(w2.app)
    assert int(_ledger().swarm(sid)["owner_pid"]) == w2.app.batch_owner.pid
    got = await _on(w2, W1, h, "pwd")
    assert got.phase == "complete" and got.stdout.strip() == str(there), got
    for n in w.exchange.nodes.values():
        n.act("reset", {})
