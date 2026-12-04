"""Swarms: round 2 of the slice-7 fix (an independent review of `fix/swarm-review`; its probes q1–q11, made tests, each
written failing first against the branch's c098806).

1. (S5) A job that never started bills nothing: PBS lists it ended with no `stime` and no used walltime; Slurm with
   no elapsed time, cancelled (or past its deadline) before it ran. The queue's minimum charge applies only to a job
   that started.
2. (B1) A live swarm's "billed so far" is never below the time it has run: the larger of the meter's last reading and
   its nodes × its time since its start (to its walltime, at least the queue's minimum) — after a laptop's sleep, and
   between two of the loop's looks.
3. (S2) C1 holds through the whole collect: a rebind while the counterpart installs (minutes) leaves the job unsent,
   nothing reserved, and the swarm collectable where it was confirmed; the envelope always names the swarm's own
   facility and endpoint.
4. (S3) A stop's own swarms are its caller's — the swarm's coordinator, or an agent of the same harness conversation
   — never the ones its process took over: a single agent whose loop adopted a dead coordinator's swarm on another
   facility is neither asked about it nor able to end it; the coordinator's own stop still names it from anywhere.
"""
from __future__ import annotations

import json
import time

import pytest

from tests.swarm_world import pbs_world, swarm_job
from tests.test_swarm_phase2 import COORD, _fake_globus
from tests.test_swarm_phase3 import _as, _clocked, _node_env, _open
from tests.test_swarm_phase3 import pytestmark as _phase3_marks

pytestmark = _phase3_marks
EID_B = "0b0b0b0b-1111-4222-8333-444455556666"


# ---- 1. (S5) a job that never started bills nothing ----------------------------------------------------------------------

async def test_a_swarm_cancelled_while_queued_on_a_minimum_charge_queue_bills_nothing(tmp_path, monkeypatch):
    from hpc_bridge import swarm_nodes
    from hpc_bridge.ledger import Ledger

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    _clocked(w, monkeypatch)
    _node_env(w, monkeypatch)
    sid = (await _open(w, g, agents=4, walltime="01:00:00", queue="minq")).swarm.swarm_id   # minq: 2 h minimum
    for _ in range(4):                                                         # still queued: it never starts
        await _as(w.app, COORD, "cancel", id=sid, mode="abort")
        w.clock.advance(60)
        await swarm_nodes.tick(w.app)
    assert swarm_job(w)["state"] == "CANCELLED" and not swarm_job(w).get("start_time")
    st = await _as(w.app, COORD, "status", id=sid)
    led = Ledger.open()
    j = led.job(led.swarm(sid)["job_id"])
    assert st.swarm.state == "closed" and j["charged"] == 0.0, j               # no scheduler bills a job that never ran
    assert st.swarm.billed_node_hours == 0.0 and st.envelope.spent == 0.0, st


def _sacct(line: str, squeue: str = "") -> str:
    return (f"HPCB_SACCT_BEGIN\n{line}\nHPCB_SACCT_RC=0\nHPCB_SQUEUE_BEGIN\n{squeue}\nHPCB_SQUEUE_RC=0\n"
            "HPCB_METER_END\n")


def _row(**over) -> dict:
    return {"native_id": "77", "rate": 4.0, "worst_case": 8.0, "walltime_s": 3600.0, "min_charge_h": 2.0, **over}


def test_the_meter_bills_a_slurm_job_cancelled_before_it_ran_nothing_and_one_that_ran_its_minimum():
    from hpc_bridge import meter

    fields = "77|hpcb-x|{state}|{elapsed}|60|billing=4,cpu=4,node=1|billing=4|minq|acct|0:0|None"
    never = meter.job_reading(_row(), meter.parse_slurm(_sacct(fields.format(state="CANCELLED", elapsed=0))))
    assert never.charged == 0.0 and never.committed == 0.0, never
    ran = meter.job_reading(_row(), meter.parse_slurm(_sacct(fields.format(state="CANCELLED", elapsed=30))))
    assert ran.charged == pytest.approx(4.0 * 2.0), ran                       # it ran 30 s: the 2 h minimum
    running = meter.job_reading(_row(), meter.parse_slurm(_sacct(fields.format(state="RUNNING", elapsed=0))))
    assert running.charged == pytest.approx(4.0 * 2.0), running               # it started: the minimum stands


def test_the_meter_bills_a_pbs_job_that_started_its_minimum_and_one_that_never_did_nothing():
    from hpc_bridge import meter

    def reading(job: dict):
        out = f"HPCB_QSTAT_BEGIN\n{json.dumps({'Jobs': {'77.pbs': job}})}\nHPCB_QSTAT_RC=0\n"
        return meter.job_reading(_row(native_id="77.pbs"), meter.parse_pbs(out))

    never = reading({"job_state": "F", "Exit_status": 271, "Resource_List": {"walltime": "01:00:00"}})
    assert never.charged == 0.0, never
    stime = time.strftime("%a %b %e %H:%M:%S %Y", time.gmtime(1_800_000_000))
    started = reading({"job_state": "F", "Exit_status": 271, "stime": stime,
                       "Resource_List": {"walltime": "01:00:00"}})                # started, ended in under a second
    assert started.charged == pytest.approx(4.0 * 2.0), started


# ---- 2. (B1) the live bill is never below the time run -----------------------------------------------------------------

async def test_the_first_status_after_a_laptops_sleep_counts_the_hours_slept(tmp_path, monkeypatch):
    from hpc_bridge import swarm_nodes
    from tests.swarm_world import new_server
    from tests.test_swarm_phase3 import _running

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = (await _running(w, g, monkeypatch, agents=2, walltime="08:00:00", dead_man_minutes=1440)).swarm.swarm_id
    for _ in range(3):                                                        # 30 min of looks, the coordinator active
        w.clock.advance(600)
        await swarm_nodes.tick(w.app)
        await _as(w.app, COORD, "status", id=sid)
    w.clock.advance(5 * 3600)                                                 # asleep 5 h; the job runs on
    w2 = new_server(w)                                                        # it wakes: a new hpc-bridge process
    st = await _as(w2.app, COORD, "status", id=sid)
    assert swarm_job(w)["state"] == "RUNNING"
    assert st.swarm.billed_node_hours == pytest.approx(2 * 5.5, abs=0.01), st.swarm   # 2 nodes × 5.5 h, never 1


async def test_between_two_looks_the_live_bill_counts_to_now(tmp_path, monkeypatch):
    from hpc_bridge import swarm_nodes
    from tests.test_swarm_phase3 import _running

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = (await _running(w, g, monkeypatch, agents=4)).swarm.swarm_id        # 4 nodes, 2 h walltime
    for _ in range(3):
        w.clock.advance(600)
        await swarm_nodes.tick(w.app)
        await _as(w.app, COORD, "status", id=sid)
    w.clock.advance(59)                                                       # before the next look
    st = await _as(w.app, COORD, "status", id=sid)
    true_nh = 4 * (1800 + 59) / 3600                                          # (stime is whole seconds: up to 1 s more)
    assert true_nh <= st.swarm.billed_node_hours <= true_nh + 4 * 1.0 / 3600 + 1e-6, st.swarm
    assert st.envelope.spent + st.envelope.committed == pytest.approx(8.0), st.envelope   # the worst case stays held


# ---- 3. (S2) C1 through the whole collect ------------------------------------------------------------------------------

async def test_a_rebind_while_the_counterpart_installs_sends_nothing_anywhere(tmp_path, monkeypatch):
    from hpc_bridge import swarm_nodes
    from hpc_bridge.ledger import Ledger
    from tests.test_swarm_phase2 import _user_confirms
    from tests.test_swarm_phase3 import SHARED

    g = _fake_globus(monkeypatch)
    wa = pbs_world(tmp_path / "a")
    wb = pbs_world(tmp_path / "b")
    sid = (await _as(wa.app, COORD, "open_swarm", **SHARED)).swarm.swarm_id
    assert _user_confirms(g, sid).ok
    eid_a, real = wa.app.state.endpoint_id, swarm_nodes.lay_down

    async def install_then_rebind(app, ex, tok, s):                           # connect_facility("polaris") meanwhile
        got = await real(app, ex, tok, s)
        app.machine, app.state.endpoint_id = "polaris-small", EID_B
        wa.login.world = wb                                                   # the bound login channel is now B's
        return got

    monkeypatch.setattr(swarm_nodes, "lay_down", install_then_rebind)
    out = await _as(wa.app, COORD, "open_swarm", swarm_id=sid)
    led = Ledger.open()
    qsubs = [j for w in (wa, wb) for j in w.sched.submitted() if str(j.get("name")).startswith("hpcb-swm-")]
    assert out.phase == "refused" and out.reason == "other_facility" and not qsubs, (out, qsubs)
    row = led.swarm(sid)
    assert row["state"] == "open" and not row.get("job_id"), row             # collectable again where confirmed
    assert all(e["state"] == "closed" for e in led.envelopes() if e.get("approved_by") == sid)
    monkeypatch.setattr(swarm_nodes, "lay_down", real)
    wa.login.world, wa.app.machine, wa.app.state.endpoint_id = wa, "aurora-small", eid_a   # back where confirmed
    out = await _as(wa.app, COORD, "open_swarm", swarm_id=sid)
    env = led.envelope(led.swarm(sid)["envelope_id"])
    assert out.phase == "open" and (env["facility"], env["endpoint_id"]) == ("aurora-small", eid_a), (out, env)
    assert len([j for j in wa.sched.submitted() if str(j.get("name")).startswith("hpcb-swm-")]) == 1


# ---- 4. (S3) a stop's own swarms are its caller's ------------------------------------------------------------------------

async def test_a_single_agent_whose_loop_took_a_swarm_over_neither_asks_about_it_nor_ends_it(tmp_path, monkeypatch):
    from hpc_bridge import swarm_nodes
    from hpc_bridge.ledger import Ledger
    from tests.swarm_world import new_server
    from tests.test_swarm_phase3 import _running

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = (await _running(w, g, monkeypatch, agents=2)).swarm.swarm_id
    w.clock.advance(swarm_nodes.STALE_S + 1)                                  # the coordinator's process is gone
    w2 = new_server(w)                                                        # a single agent's session, on Anvil
    w2.app.machine, w2.app.state.endpoint_id = "anvil-small", EID_B
    await swarm_nodes.reconcile(w2.app)                                       # its loop takes the swarm over
    assert swarm_nodes._owner_is_me(w2.app, Ledger.open().swarm(sid))
    st = await _as(w2.app, None, "stop_endpoint")                              # it stops ITS endpoint
    assert st.status != "needs_confirmation" and not st.swarms, st
    await _as(w2.app, None, "stop_endpoint", swarms="cancel")
    assert Ledger.open().swarm(sid)["state"] == "open" and swarm_job(w)["state"] == "RUNNING"
    q = await _as(w2.app, COORD, "stop_endpoint")                              # the coordinator's own stop: its swarm
    assert q.status == "needs_confirmation" and [s.swarm_id for s in q.swarms] == [sid], q
    assert "another hpc-bridge session" not in (q.notice or ""), q.notice
