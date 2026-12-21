"""Swarm phase 3, stage B round 6: the last small items before the live Aurora retry (vault `Planned/Agent swarms.md`
§13 "Phase 3, as built"), each written failing first against 2888174.

1. Mixed-unit caps: HPC_BRIDGE_ENVELOPE_MAX never adds caps in different units. Aurora's and Polaris's Jobs-mode
   envelopes count node-hours now (a PBS queue with no charge weights), so a ceiling in billing units (a bare number,
   as every ceiling was before) cannot hold one, and an envelope left open in billing units is never summed with one:
   refused, the ceiling's unit named — in Jobs mode, for a swarm, and in the ledger's own transaction.
2. The sweeper reads the scheduler only for a swarm whose close was decided WITHOUT evidence (a lookup that found
   nothing, a claim that never answered): one closed with its job confirmed gone, or refused by qsub, is not swept.
3. An open swarm whose submit never answers moves to `closing` at its deadline on the loop's tick, so the sweeper
   decides it without waiting for an agent's call.
4. The swarm's own login session (its qsub's cwd and env files) is reset on the login node when the swarm ends.
"""
from __future__ import annotations

import time
from pathlib import Path

import pytest

from hpc_bridge.models import PartitionShape
from tests.swarm_world import pbs_world
from tests.test_swarm_phase2 import COORD, _fake_globus, _ledger, _user_confirms
from tests.test_swarm_phase3 import _as, _ask, _clocked
from tests.test_swarm_phase3 import pytestmark as _phase3_marks
from tests.test_swarm_phase3_r5 import _collect_held

pytestmark = _phase3_marks
# ALCF's queues state no charge weights: counted in node-hours (round 5's one unit rule)
DEBUG = PartitionShape(name="debug", kind="whole_node", cores=4, memory_gb=16.0)


def _names_read(w) -> int:
    """How many times the sweeper's listing of the user's jobs by name went to the login node."""
    return sum(1 for c in w.login.commands if "HPCB_NAMES_BEGIN" in c)


async def _collected(w, g):
    sid = (await _ask(w)).swarm.swarm_id
    assert _user_confirms(g, sid).ok
    return sid, await _as(w.app, COORD, "open_swarm", swarm_id=sid)


# ---- 1. mixed-unit caps ------------------------------------------------------------------------------------------------

async def test_a_node_hours_envelope_is_refused_under_a_ceiling_in_billing_units(tmp_path, monkeypatch):
    _fake_globus(monkeypatch)
    w = pbs_world(tmp_path, partitions=(DEBUG,))
    monkeypatch.setenv("HPC_BRIDGE_ENVELOPE_MAX", "100")                       # set before: a bare number, billing units
    got = await _as(w.app, None, "submit_job", command="hostname", partition="debug", nodes=2, walltime="00:30:00",
                    whole_node=True, confirm_spend=False, envelope={"deadline_hours": 2})
    assert got.phase == "refused" and got.reason == "envelope_ceiling", got
    assert "100 billing units" in got.notice and "node-hours" in got.notice, got.notice
    monkeypatch.setenv("HPC_BRIDGE_ENVELOPE_MAX", "100 node-hours")             # the ceiling in the envelope's unit
    ok = await _as(w.app, None, "submit_job", command="hostname", partition="debug", nodes=2, walltime="00:30:00",
                   whole_node=True, confirm_spend=False, envelope={"deadline_hours": 2})
    assert ok.phase == "needs_confirmation", ok
    assert "a cap of 1.1 node-hours" in ok.notice and "billing units" not in ok.notice, ok.notice   # the yes's words


async def test_an_envelope_left_open_in_billing_units_is_never_summed_with_node_hours(tmp_path, monkeypatch):
    from hpc_bridge.ledger import Owner

    _fake_globus(monkeypatch)
    w = pbs_world(tmp_path, partitions=(DEBUG,))
    monkeypatch.setenv("HPC_BRIDGE_ENVELOPE_MAX", "100 node-hours")
    _ledger().add_envelope("env-0000000000bb", facility="aurora-small", account=None, unit="billing units", cap=5.0,
                           deadline=time.time() + 3600, approved_by="another-session", owner=Owner.here())
    got = await _as(w.app, None, "submit_job", command="hostname", partition="debug", nodes=2, walltime="00:30:00",
                    whole_node=True, confirm_spend=False, envelope={"deadline_hours": 2})
    assert got.phase == "refused" and got.reason == "envelope_ceiling", got
    assert "env-0000000000bb" in got.notice and "billing units" in got.notice and "node-hours" in got.notice, got


async def test_a_swarm_in_node_hours_is_refused_under_a_ceiling_in_billing_units(tmp_path, monkeypatch):
    _fake_globus(monkeypatch)
    w = pbs_world(tmp_path, partitions=(DEBUG,))
    monkeypatch.setenv("HPC_BRIDGE_ENVELOPE_MAX", "100")
    got = await _ask(w, queue="debug")
    assert got.phase == "refused" and got.reason == "envelope_ceiling", got
    assert "100 billing units" in got.notice and "node-hours" in got.notice, got.notice
    monkeypatch.setenv("HPC_BRIDGE_ENVELOPE_MAX", "100 node-hours")
    assert (await _ask(w, queue="debug")).phase == "needs_confirmation"


def test_the_ledgers_own_check_never_adds_node_hours_to_billing_units(tmp_path):
    from hpc_bridge.ledger import EnvelopeCeiling, Ledger, Owner

    led = Ledger.open(tmp_path / "state")
    led.add_envelope("env-000000000001", facility="f", account="a", unit="billing units", cap=1, deadline=9e9,
                     approved_by="s1", owner=Owner.here(), ceiling=100)
    with pytest.raises(EnvelopeCeiling) as got:
        led.add_envelope("env-000000000002", facility="f", account="a", unit="node-hours", cap=1, deadline=9e9,
                         approved_by="s2", owner=Owner.here(), ceiling=100)
    assert "billing units" in str(got.value) and "node-hours" in str(got.value), got.value


# ---- 2. the sweeper reads only for a close decided without evidence -----------------------------------------------

@pytest.mark.slow
@pytest.mark.parametrize("how", ["job_gone", "qsub_refused"])
async def test_a_swarm_closed_with_evidence_is_not_swept(tmp_path, monkeypatch, how):
    from hpc_bridge import swarm_nodes, swarm_sched

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    if how == "qsub_refused":
        w.sched.knob(refuse=True)
        sid, out = await _collected(w, g)
        assert out.phase == "refused", out
    else:
        sid, out = await _collected(w, g)
        assert out.phase == "open", out
        await _as(w.app, COORD, "cancel", id=sid, mode="abort")               # qdel, then the listing: it is gone
        for _ in range(3):
            await swarm_nodes.tick(w.app)
    assert _ledger().swarm(sid)["state"] == "closed"
    before = _names_read(w)
    await swarm_nodes.tick(w.app)
    assert _names_read(w) == before and not swarm_sched._sweeping(w.app)


# ---- 3. a submit that never answers, at its deadline ---------------------------------------------------------------

@pytest.mark.slow
async def test_an_open_swarm_whose_submit_never_answers_closes_at_its_deadline_on_the_tick(tmp_path, monkeypatch):
    from hpc_bridge import swarm_nodes, swarm_sched

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    _clocked(w, monkeypatch)
    sid, _late = await _collect_held(w, g)                                     # its qsub's task never comes back
    await swarm_nodes.tick(w.app)
    assert (_ledger().swarm(sid)["state"], _ledger().swarm(sid)["job_id"]) == ("open", "submitting")
    w.clock.advance(4 * 3600 + 60)                                             # past its deadline (4 h): no agent calls
    await swarm_nodes.tick(w.app)
    row = _ledger().swarm(sid)
    assert row["state"] == "closed" and "no job" in row["close_reason"] and swarm_sched.live(w.app) == [], row


# ---- 4. the swarm's own login session, reset when it ends -----------------------------------------------------------

@pytest.mark.slow
async def test_the_swarms_own_login_session_is_reset_on_the_login_node_when_it_ends(tmp_path, monkeypatch):
    from hpc_bridge import swarm_nodes, swarm_sched

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid, out = await _collected(w, g)
    assert out.phase == "open", out
    sd = Path(w.app.scratch_root) / "sessions" / swarm_sched._submit_session(sid)
    assert (sd / ".cwd").exists()                                              # its qsub ran there
    await _as(w.app, COORD, "cancel", id=sid, mode="abort")
    for _ in range(3):
        await swarm_nodes.tick(w.app)
    assert _ledger().swarm(sid)["state"] == "closed"
    assert not sd.exists(), sorted(p.name for p in sd.iterdir())
    assert not swarm_sched._sweeping(w.app)                                    # nothing more keeps the loop
