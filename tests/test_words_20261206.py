"""Two wording fixes the user decided on 2026-12-06, written failing first.

P3 (sweep 20261206-0036; decision #9, option b). A connect that reattaches to the endpoint this session stood up answers
   `reused: false` by #78's design, with the note "reconnected to the endpoint this session started". Asked "was the
   existing endpoint REUSED or a new one set up?", two gpt-oss agents read the false field as "a new endpoint was set
   up". The bool stays (the endpoint_reuse grader pins #78's contract); the note now says outright that it is the SAME
   endpoint, not a new one, and why `reused` is false.

Decision #7 (modelling review M4, spike E1). A refusal names only the ways out its own call has. `open_campaign` cannot
   raise an envelope's cap (its yes with `envelope={cap: …}` is exhausted again, the cap unchanged), yet its
   `envelope_exhausted` said "raise the envelope's cap". So did a compute block's admission (ensure_endpoint_up and
   run_batch take no cap) and `submit_job(adopt=…)`, which never reads `envelope.cap`. Only a Jobs-mode job's own
   `submit_job(…, envelope={cap: …}, confirm_spend=True)` raises the cap, and its words keep it.
"""
from __future__ import annotations

import re

import pytest

from hpc_bridge import binding
from hpc_bridge.ledger import Ledger
from hpc_bridge.profile import Profile
from hpc_bridge.server import AppCtx
from tests.fakes import FakeCatalog, FakeFacility, fake_entry
from tests.test_batch_phase2a import _confirmed, _submit, pbs, world  # noqa: F401 - the fixtures, by name
from tests.test_campaign_phase3a import POOL, _open, _opened
from tests.test_campaign_phase3a import world as camp_world  # noqa: F401 - the fixture, by name
from tests.test_catalog_flow import MYBALANCE, _FakeRunner, _Res

SAME = "the SAME endpoint, not a new one"


def _names_a_raise(notice: str | None) -> bool:
    """Does the notice offer a widening as a way out: raise, increase, a higher or a larger limit? ("cannot raise"
    says the opposite.)"""
    said = re.sub(r"cannot (?:raise|increase)", "", (notice or "").lower())
    return re.search(r"\b(?:rais|increas)\w*|\b(?:higher|larger)\b", said) is not None


# ---- P3: a same-session reconnect is the same endpoint, said outright -------------------------------------------------

def test_the_same_session_reconnect_note_says_it_is_the_same_endpoint_and_why_reused_is_false():
    from hpc_bridge import connect

    app = AppCtx(facility=FakeFacility(), profile=Profile())
    app.state.endpoint_id = "eid-A"
    app.bootstrapped_endpoints["eid-A"] = "f"
    note = connect._reuse_note(app, True, object())
    assert note.startswith("reconnected to the endpoint this session started"), note   # the graders' contract string
    assert SAME in note, note
    assert "`reused` is true only for one from before this session" in note, note
    app2 = AppCtx(facility=FakeFacility(), profile=Profile())   # an endpoint from before this session: no such words
    app2.state.endpoint_id = "eid-A"
    assert SAME not in connect._reuse_note(app2, True, object())


async def test_connecting_twice_in_one_session_answers_reused_false_and_the_same_endpoint(monkeypatch):
    from hpc_bridge import server

    f = FakeFacility()
    f.workers = 1
    app = AppCtx(facility=FakeFacility(), profile=Profile())
    app.runner_factory = lambda eid, user_endpoint_config=None, **_kw: _FakeRunner(eid, _Res(0, MYBALANCE, ""))
    monkeypatch.setattr(binding, "make_catalog", lambda: FakeCatalog([fake_entry(id="anvil", facility_key="purdue")]))
    monkeypatch.setattr(binding, "_facility_from_entry", lambda entry, *, account: f)

    first = await server._connect_facility(app, "anvil")
    assert first.phase == "needs_account" and first.reused is False, first   # a fresh bring-up
    assert SAME not in (first.notice or ""), first.notice
    f.reused = True   # the next connect finds the endpoint this session started online
    again = await server._connect_facility(app, "anvil")
    assert again.phase == "needs_account" and again.reused is False, again   # #78: the bool is unchanged
    assert SAME in (again.notice or ""), again.notice


# ---- decision #7: a refusal names only the ways out its own call has --------------------------------------------------

@pytest.mark.slow
async def test_a_jobs_mode_job_still_names_the_cap_raise_its_own_call_does(world):  # noqa: F811
    """submit_job's own yes raises the cap (`_submit_spec`, `set_cap`): its words keep that way out, and it is real."""
    first = await _confirmed(world.app, command="sleep 3600", envelope={"cap": 4.5})   # 4 of 4.5 held
    out = await _submit(world.app, command="sleep 3601")
    assert out.phase == "needs_confirmation" and out.reason == "envelope_exhausted", out
    assert "envelope={cap: …}" in (out.notice or ""), out.notice
    yes = await _submit(world.app, command="sleep 3601", envelope={"cap": 10}, confirm_spend=True)
    assert yes.phase in ("queued", "running"), yes
    assert float(Ledger.open().envelope(first.envelope.envelope_id)["cap"]) == 10.0


@pytest.mark.slow
async def test_a_campaign_that_does_not_fit_names_no_cap_raise_and_its_named_way_out_is_real(camp_world):  # noqa: F811
    """open_campaign has no cap raise (spike E1): the refusal says so, and names a smaller pool, which fits."""
    # 488.4 of 800 held: 2 blocks × 4/h × (24 h × 2.5 + 1.05 h) — a block may idle out after 120 s, each may bill 3
    # min past its end
    first = await _opened(camp_world.app, envelope={"deadline_hours": 24, "cap": 800})
    eid = first.campaign.envelope_id
    big = await _open(camp_world.app, {**POOL, "max_blocks": 2})
    assert big.phase == "needs_confirmation" and big.reason == "envelope_exhausted", big
    assert not _names_a_raise(big.notice), big.notice
    assert "open_campaign cannot raise this envelope's cap" in (big.notice or ""), big.notice
    assert "fewer max_blocks" in (big.notice or "") and "do not split the work" in (big.notice or ""), big.notice
    yes = await _open(camp_world.app, {**POOL, "max_blocks": 2}, envelope={"deadline_hours": 24, "cap": 2000},
                      confirm_spend=True)
    assert yes.phase == "needs_confirmation" and yes.reason == "envelope_exhausted", yes   # the limit, as documented
    assert float(Ledger.open().envelope(eid)["cap"]) == 800.0
    smaller = await _open(camp_world.app, {**POOL, "max_blocks": 1})   # the way out it names: 100 more fits in 320
    assert smaller.phase == "open" and smaller.campaign.envelope_id == eid, smaller


@pytest.mark.slow
async def test_a_block_that_does_not_fit_the_envelope_names_no_cap_raise(world):  # noqa: F811
    """A compute block's confirmation (ensure_endpoint_up, run_batch) takes no cap: its refusal names none."""
    from hpc_bridge import server

    await _confirmed(world.app, command="sleep 3600", envelope={"cap": 4.5})   # 4 of 4.5 held by the job
    server._shape_runtime(world.app, "compute").user_endpoint_config["walltime"] = "01:00:00"   # a bound: 4 units
    st = await server._ensure_endpoint_up(world.app, "compute", confirm_spend=True, partition="main")
    assert st.status == "needs_confirmation" and "does not fit envelope" in (st.notice or ""), st
    assert not _names_a_raise(st.notice), st.notice
    assert "cannot raise the envelope's cap" in (st.notice or ""), st.notice
    assert "slice" not in (st.notice or ""), st.notice   # round 2: a 1-core slice bills 1, over the 0.5 left
    assert "wait for the envelope's jobs to end" in (st.notice or ""), st.notice


@pytest.mark.slow
async def test_an_adoption_that_does_not_fit_names_no_cap_raise(world):  # noqa: F811
    """submit_job(adopt=…) never reads envelope.cap, so its refusal names none: cancel it, or adopt it later."""
    first = await _confirmed(world.app, command="sleep 3600", envelope={"cap": 4.5})   # 4 of 4.5 held
    hand = world.sched.add_job(name="hand", state="RUNNING", elapsed=60, timelimit_min=60, billing=4)
    out = await _submit(world.app, adopt=hand, confirm_spend=True)
    assert out.phase == "needs_confirmation" and out.reason == "envelope_exhausted", out
    assert not _names_a_raise(out.notice), out.notice
    assert f"scancel {hand}" in (out.notice or "") and "adopt it again" in (out.notice or ""), out.notice
    yes = await _submit(world.app, adopt=hand, envelope={"cap": 50}, confirm_spend=True)   # why: no raise on adopt
    assert yes.reason == "envelope_exhausted", yes
    assert float(Ledger.open().envelope(first.envelope.envelope_id)["cap"]) == 4.5


async def test_a_swarm_cap_below_one_job_names_the_cap_argument_not_a_raise(tmp_path, monkeypatch):
    """open_swarm's cap is its own argument, checked before anything is recorded: the refusal names the cap to ask
    for, never "raise the cap" (a swarm's cap is fixed once its terms are signed)."""
    from tests.swarm_world import pbs_world
    from tests.test_swarm_phase2 import _fake_globus
    from tests.test_swarm_phase3 import _ask

    _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    got = await _ask(w, cap=1)
    assert got.phase == "refused" and got.reason == "invalid", got
    assert not _names_a_raise(got.notice), got.notice
    m = re.search(r"ask for a cap of at least ([0-9.]+)", got.notice or "")
    assert m is not None, got.notice
    asked = await _ask(w, cap=float(m.group(1)))   # the way out it names: that cap is taken
    assert asked.phase == "needs_confirmation", asked


# ======================================================================================================================
# Review round 1 of 16a2d07
# ======================================================================================================================

def _sliced_world(tmp_path):
    """The campaign world (hpc-bridge's own SlurmFacility, a fake Slurm) with a per-core partition beside the
    whole-node ones: a slice there is a block that bills less."""
    from hpc_bridge.models import PartitionShape
    from tests.test_campaign_phase3a import PREEMPT, WHOLE, _world

    shared = PartitionShape(name="shared", kind="per_core", cores=4, memory_gb=16.0, billing={"cpu": 1.0})
    return _world(tmp_path, partitions=(WHOLE, PREEMPT, shared))


async def _block(app, **kw):
    """A compute block confirmed (ensure_endpoint_up, confirm_spend=True), its walltime one hour."""
    from hpc_bridge import server

    server._shape_runtime(app, "compute").user_endpoint_config["walltime"] = "01:00:00"
    kw.setdefault("partition", "main")
    return await server._ensure_endpoint_up(app, "compute", confirm_spend=True, **kw)


def _admitted(app) -> list[float]:
    """The worst cases of the block reservations admitted against an envelope (live ones)."""
    from tests.test_batch_phase2a_r1 import _pool_rows

    return [float(j["worst_case"]) for j in _pool_rows(app) if j["state"] != "refused"]


# ---- 1. a limit is not exhaustion: its own answer, its own way out ----------------------------------------------------

@pytest.mark.slow
async def test_a_block_on_a_partition_the_envelope_does_not_allow_names_the_partitions_it_does(tmp_path, monkeypatch):
    from tests.test_batch_phase2a_r1 import _capture_provision

    w = _sliced_world(tmp_path)
    await _confirmed(w.app, command="sleep 60", envelope={"cap": 100, "partitions": ["main"]})
    st = await _block(w.app, partition="preempt")
    assert st.status == "needs_confirmation" and st.reason == "envelope_limit", st
    assert "a partition the envelope allows (main)" in (st.notice or ""), st.notice
    assert not _names_a_raise(st.notice) and "wait" not in (st.notice or ""), st.notice   # no cap, no wait helps
    seen = await _capture_provision(monkeypatch, w.app)
    await _block(w.app, partition="main")                      # the way out it names
    assert seen.get("pool") and _admitted(w.app), seen


@pytest.mark.slow
async def test_a_block_over_max_nodes_per_block_names_how_many_nodes_it_allows(tmp_path, monkeypatch):
    from tests.test_batch_phase2a_r1 import _capture_provision

    w = _sliced_world(tmp_path)
    await _confirmed(w.app, command="sleep 60", envelope={"cap": 100, "max_nodes_per_block": 1})
    st = await _block(w.app, nodes=2)
    assert st.status == "needs_confirmation" and st.reason == "envelope_limit", st
    assert "at most 1 node" in (st.notice or ""), st.notice
    assert not _names_a_raise(st.notice) and "wait" not in (st.notice or ""), st.notice
    seen = await _capture_provision(monkeypatch, w.app)
    await _block(w.app, nodes=1)
    assert seen.get("pool") and _admitted(w.app), seen


@pytest.mark.slow
async def test_an_adoption_on_a_partition_the_envelope_does_not_allow_is_a_limit_not_exhaustion(world):  # noqa: F811
    await _confirmed(world.app, command="sleep 60", envelope={"cap": 100, "partitions": ["main"]})
    hand = world.sched.add_job(name="hand", state="RUNNING", elapsed=60, timelimit_min=60, billing=1,
                               partition="shared")
    out = await _submit(world.app, adopt=hand, confirm_spend=True)
    assert out.phase == "needs_confirmation" and out.reason == "envelope_limit", out
    assert f"scancel {hand}" in (out.notice or "") and "leave it outside the envelope" in (out.notice or ""), out
    assert "adopt it again" not in (out.notice or "") and not _names_a_raise(out.notice), out.notice


# ---- 2. a refused adoption is still counted by the meter --------------------------------------------------------------

@pytest.mark.slow
async def test_a_refused_adoption_says_the_meter_still_counts_the_job(world):  # noqa: F811
    from hpc_bridge import server

    first = await _confirmed(world.app, command="sleep 3600", envelope={"cap": 4.5})
    hand = world.sched.add_job(name="hand", state="RUNNING", elapsed=60, timelimit_min=60, billing=4)
    out = await _submit(world.app, adopt=hand, confirm_spend=True)
    assert out.reason == "envelope_exhausted", out
    assert "the meter still counts it" in (out.notice or ""), out.notice
    st = await server._status(world.app, first.envelope.envelope_id)
    assert hand in [u.native_id for u in st.envelope.unledgered], st.envelope   # what the notice says is so
    assert f"scancel {hand}" in (out.notice or "") and "leave it outside the envelope" in (out.notice or "")
    await server._cancel(world.app, first.job.job_id, "abort")
    again = await _submit(world.app, adopt=hand, confirm_spend=True)   # the way out it names: adopt it later
    assert again.phase == "queued", again


# ---- 3. "the SAME endpoint" is keyed on the endpoint, not the facility name -------------------------------------------

class _Fac(FakeFacility):
    """A facility whose provision reaches the endpoint `eid`."""

    def __init__(self, eid: str, *, reused: bool = False):
        super().__init__()
        self.eid, self.reused, self.workers = eid, reused, 1

    async def provision(self, profile):
        from hpc_bridge.facility.base import EndpointHandle

        self.provisioned = True
        return EndpointHandle(endpoint_id=self.eid, name="fake", reused=self.reused)


async def _two_connects(monkeypatch, first, second):
    from hpc_bridge import server

    app = AppCtx(facility=FakeFacility(), profile=Profile())
    app.runner_factory = lambda eid, user_endpoint_config=None, **_kw: _FakeRunner(eid, _Res(0, MYBALANCE, ""))
    monkeypatch.setattr(binding, "make_catalog", lambda: FakeCatalog([fake_entry(id="anvil", facility_key="purdue")]))
    which = {"f": first}
    monkeypatch.setattr(binding, "_facility_from_entry", lambda entry, *, account: which["f"])
    a = await server._connect_facility(app, "anvil")
    which["f"] = second
    return app, a, await server._connect_facility(app, "anvil")


async def test_another_endpoint_from_an_earlier_session_is_never_called_the_same_one(monkeypatch):
    """The same facility id, then an endpoint online from an earlier session (another ssh_host, say): a reuse — never
    "the SAME endpoint" this session started."""
    app, a, b = await _two_connects(monkeypatch, _Fac("eid-this-session"), _Fac("eid-earlier", reused=True))
    assert a.reused is False and SAME not in (a.notice or ""), a
    assert app.state.endpoint_id == "eid-earlier"
    assert b.reused is True and SAME not in (b.notice or ""), b
    assert "reused the already-online endpoint" in (b.notice or ""), b.notice


async def test_the_endpoint_this_session_started_is_the_same_one_whatever_facility_id_reaches_it(monkeypatch):
    _app, _a, b = await _two_connects(monkeypatch, _Fac("eid-this-session"), _Fac("eid-this-session", reused=True))
    assert b.reused is False and SAME in (b.notice or ""), b


def test_a_reuse_of_an_earlier_endpoint_is_not_committed_as_proven_by_the_facility_name(monkeypatch, tmp_path):
    """`_commit_proven_facility`: the canary proves a config only on an endpoint this session bootstrapped — by its id.
    Facility `byo` was brought up this session (endpoint A); a later connect of `byo` reached endpoint B, online from
    an earlier session under another config: B's canary proves nothing about these details."""
    from hpc_bridge import connect
    from hpc_bridge.models import FacilityDetails
    from hpc_bridge.state import FacilityStore

    store = FacilityStore(tmp_path / "facilities.json")
    monkeypatch.setattr(binding, "_facility_store", lambda: store)
    details = FacilityDetails(ssh_host="h.example.edu", interface="ib0", env_setup="true",
                              scratch_root="/s/{user}", partition="main").model_dump(mode="json")
    app = AppCtx(facility=FakeFacility(), profile=Profile())
    app.state.reused, app.state.endpoint_id = True, "eid-B"
    app.bootstrapped_facilities = {"byo"}         # what 16a2d07 recorded: the facility id …
    app.bootstrapped_endpoints = {"eid-A": "byo"}  # … and what this session started: endpoint A, not B
    app.pending_facility_cache["byo"] = ("h.example.edu", details)
    connect._commit_proven_facility(app, "byo")
    assert store.get("h.example.edu") is None


# ---- 4, 5, 6. ways out named only where the call has them -------------------------------------------------------------

@pytest.mark.slow
async def test_a_campaign_of_one_block_that_does_not_fit_names_no_smaller_pool(camp_world):  # noqa: F811
    await _opened(camp_world.app, {**POOL, "max_blocks": 1}, envelope={"deadline_hours": 24, "cap": 350})   # 244.2
    big = await _open(camp_world.app, {**POOL, "max_blocks": 1})
    assert big.phase == "needs_confirmation" and big.reason == "envelope_exhausted", big
    assert "max_blocks" not in (big.notice or "").split("open_campaign cannot")[-1], big.notice
    assert "wait for the envelope's other work to end" in (big.notice or ""), big.notice
    assert not _names_a_raise(big.notice), big.notice


@pytest.mark.slow
async def test_a_campaign_over_max_concurrent_blocks_names_a_smaller_pool_not_a_larger_limit(camp_world):  # noqa: F811
    await _opened(camp_world.app, {**POOL, "max_blocks": 2},
                  envelope={"deadline_hours": 24, "cap": 1000, "max_concurrent_blocks": 3})
    out = await _open(camp_world.app, {**POOL, "max_blocks": 2})
    assert out.reason == "envelope_limit" and not _names_a_raise(out.notice), out.notice
    assert "max_blocks of at most 1" in (out.notice or ""), out.notice
    yes = await _open(camp_world.app, {**POOL, "max_blocks": 2},
                      envelope={"deadline_hours": 24, "max_concurrent_blocks": 6}, confirm_spend=True)
    assert yes.reason == "envelope_limit", yes                  # why: a yes cannot widen it
    one = await _open(camp_world.app, {**POOL, "max_blocks": 1})   # the way out it names
    assert one.phase == "open", one


@pytest.mark.slow
async def test_a_full_max_concurrent_blocks_names_waiting_not_a_smaller_pool(camp_world):  # noqa: F811
    await _opened(camp_world.app, {**POOL, "max_blocks": 2},
                  envelope={"deadline_hours": 24, "cap": 1000, "max_concurrent_blocks": 2})
    out = await _open(camp_world.app, {**POOL, "max_blocks": 1})
    assert out.reason == "envelope_limit" and not _names_a_raise(out.notice), out.notice
    assert "smaller max_blocks" not in (out.notice or "") and "at most" not in (out.notice or ""), out.notice
    assert "campaigns end" in (out.notice or ""), out.notice


async def test_the_opening_proposal_still_names_a_larger_max_concurrent_blocks(camp_world):  # noqa: F811
    """With no envelope yet the call's own limit is the one the yes approves: a larger one there is real."""
    out = await _open(camp_world.app, {**POOL, "max_blocks": 2}, envelope={"deadline_hours": 24,
                                                                           "max_concurrent_blocks": 1})
    assert out.reason == "envelope_limit" and "a larger max_concurrent_blocks" in (out.notice or ""), out.notice
    yes = await _open(camp_world.app, {**POOL, "max_blocks": 2}, envelope={"deadline_hours": 24, "cap": 1000,
                                                                           "max_concurrent_blocks": 2})
    assert yes.phase == "needs_confirmation" and yes.reason == "envelope_needed", yes


@pytest.mark.slow
async def test_an_array_over_the_envelopes_max_jobs_names_fewer_tasks_not_a_larger_limit(world):  # noqa: F811
    await _confirmed(world.app, command="sleep 60", envelope={"cap": 100, "max_jobs": 3})   # 1 of 3 tasks
    out = await _submit(world.app, command="sleep 1", array="0-4")
    assert out.reason == "envelope_limit" and not _names_a_raise(out.notice), out.notice
    assert "fewer tasks" in (out.notice or ""), out.notice
    yes = await _submit(world.app, command="sleep 1", array="0-4", envelope={"cap": 100, "max_jobs": 10},
                        confirm_spend=True)
    assert yes.reason == "envelope_limit", yes                  # why: a yes cannot widen it
    fewer = await _submit(world.app, command="sleep 1", array="0-1")   # the way out it names: 1 + 2 of 3
    assert fewer.phase in ("queued", "running"), fewer


async def test_the_opening_proposal_still_names_a_larger_max_jobs(world):  # noqa: F811
    out = await _submit(world.app, command="sleep 1", array="0-4", envelope={"max_jobs": 2})
    assert out.reason == "envelope_limit" and "a larger max_jobs" in (out.notice or ""), out.notice


@pytest.mark.slow
async def test_a_one_node_whole_block_that_does_not_fit_names_a_slice_not_fewer_nodes(tmp_path, monkeypatch):
    from tests.test_batch_phase2a_r1 import _capture_provision

    w = _sliced_world(tmp_path)
    await _confirmed(w.app, command="sleep 3600", envelope={"cap": 5.5})        # 4.2 of 5.5 held (1 h + 3 min)
    st = await _block(w.app)                                                    # 1 whole node: 4.2
    assert st.status == "needs_confirmation" and "does not fit envelope" in (st.notice or ""), st
    assert "fewer nodes" not in (st.notice or "") and "smaller block" not in (st.notice or ""), st.notice
    assert "a slice on per-core partition 'shared'" in (st.notice or ""), st.notice
    assert "wait for the envelope's jobs to end" in (st.notice or "") and not _names_a_raise(st.notice), st.notice
    seen = await _capture_provision(monkeypatch, w.app)
    await _block(w.app, partition="shared", cores=1, whole_node=False)          # the way out it names: 1.05
    assert seen.get("pool") == [1.05], seen


@pytest.mark.slow
async def test_a_block_of_several_nodes_that_does_not_fit_names_fewer_nodes(tmp_path, monkeypatch):
    from tests.test_batch_phase2a_r1 import _capture_provision

    w = _sliced_world(tmp_path)
    await _confirmed(w.app, command="sleep 3600", envelope={"cap": 8.5})        # 4.2 of 8.5 held
    st = await _block(w.app, nodes=2)                                           # 8.4
    assert st.status == "needs_confirmation" and "fewer nodes" in (st.notice or ""), st.notice
    seen = await _capture_provision(monkeypatch, w.app)
    await _block(w.app, nodes=1)                                                # the way out it names: 4.2
    assert seen.get("pool") == [4.2], seen


@pytest.mark.slow
async def test_a_block_with_no_cheaper_shape_names_only_waiting(pbs):  # noqa: F811
    """PBS, one whole-node queue: neither fewer nodes nor a per-core partition exists."""
    await _confirmed(pbs.app, command="sleep 3600", partition="workq", envelope={"cap": 5.5})
    st = await _block(pbs.app, partition="workq")
    assert st.status == "needs_confirmation" and "does not fit envelope" in (st.notice or ""), st
    assert "fewer" not in (st.notice or "") and "slice" not in (st.notice or ""), st.notice
    assert "smaller block" not in (st.notice or ""), st.notice                 # there is none
    assert "wait for the envelope's jobs to end" in (st.notice or ""), st.notice


# ---- 7. a swarm's cap is checked against what its envelope reserves --------------------------------------------------

def test_a_swarm_cap_is_checked_against_the_reserved_worst_case_and_the_named_cap_is_taken(tmp_path):
    from hpc_bridge import swarm
    from tests.swarm_world import pbs_world

    w = pbs_world(tmp_path)
    t = swarm.terms_for(w.app, agents=1, walltime="00:20:00", queue="capacity")
    # what the swarm's envelope reserves (jobs._up, 4 decimals): 20 min and the 3 a facility may bill past them
    assert t.worst_case == 0.3834, t
    try:
        swarm.terms_for(w.app, agents=1, walltime="00:20:00", queue="capacity", cap=0.38334)
    except swarm.SwarmRefusal as exc:
        m = re.search(r"ask for a cap of at least ([0-9.]+)", exc.notice)
        assert m is not None, exc.notice
    else:
        raise AssertionError("a cap below what the envelope reserves was accepted")
    named = swarm.terms_for(w.app, agents=1, walltime="00:20:00", queue="capacity", cap=float(m.group(1)))
    assert named.cap >= named.worst_case, named


# ======================================================================================================================
# Review round 2 of 4433b99
# ======================================================================================================================

# ---- A. a smaller block is named only when it fits what is left -------------------------------------------------------

@pytest.mark.slow
async def test_no_smaller_block_is_named_when_none_fits_what_is_left(tmp_path):
    w = _sliced_world(tmp_path)
    await _confirmed(w.app, command="sleep 3600", envelope={"cap": 4.5})        # 4 of 4.5 held: 0.5 left
    st = await _block(w.app, nodes=2)                                           # 8
    assert st.status == "needs_confirmation" and "does not fit envelope" in (st.notice or ""), st
    assert "fewer nodes" not in (st.notice or "") and "slice" not in (st.notice or ""), st.notice
    assert "ask the user to wait for the envelope's jobs to end" in (st.notice or ""), st.notice
    one = await _block(w.app, nodes=1)                                          # why: 1 node is 4, a slice 1
    sl = await _block(w.app, partition="shared", cores=1, whole_node=False)
    assert "does not fit envelope" in (one.notice or "") and "does not fit envelope" in (sl.notice or "")


@pytest.mark.slow
async def test_fewer_nodes_is_not_named_when_one_node_does_not_fit_but_a_slice_that_fits_is(tmp_path, monkeypatch):
    from tests.test_batch_phase2a_r1 import _capture_provision

    w = _sliced_world(tmp_path)
    await _confirmed(w.app, command="sleep 3600", envelope={"cap": 5.5})        # 1.3 left
    st = await _block(w.app, nodes=2)                                     # 8.4; one node 4.2; a 1-core slice 1.05
    assert "fewer nodes" not in (st.notice or ""), st.notice
    assert "a slice on per-core partition 'shared'" in (st.notice or ""), st.notice
    seen = await _capture_provision(monkeypatch, w.app)
    await _block(w.app, partition="shared", cores=1, whole_node=False)          # the way out it names
    assert seen.get("pool") == [1.05], seen


def _pbs_node_hours(tmp_path):
    """PBS with no charge weights (ALCF's shape): every queue counts node-hours, so a slice bills a whole node-hour."""
    from types import SimpleNamespace

    from hpc_bridge.models import PartitionShape
    from tests.fake_sched import FakeSched
    from tests.test_batch_phase2a import _app

    queues = [PartitionShape(name="workq", kind="whole_node", cores=4),
              PartitionShape(name="shared", kind="per_core", cores=4, memory_gb=16.0)]
    sched = FakeSched(tmp_path / "sched", scheduler="pbs", user="u")
    return SimpleNamespace(tmp=tmp_path, sched=sched, app=_app(tmp_path, sched, scheduler="pbs", partitions=queues))


@pytest.mark.slow
async def test_a_slice_billed_as_a_whole_node_hour_is_not_named(tmp_path, monkeypatch):
    from hpc_bridge import jobs, resources, terms

    w = _pbs_node_hours(tmp_path)
    monkeypatch.setattr(terms, "size_refusal", lambda *_a, **_k: None)   # the price alone decides here
    await _confirmed(w.app, command="sleep 3600", partition="workq", envelope={"cap": 1.5})   # 1.05: 0.45 left
    st = await _block(w.app, partition="workq")                                 # 1.05 node-hours
    assert st.status == "needs_confirmation" and "does not fit envelope" in (st.notice or ""), st
    assert "slice" not in (st.notice or ""), st.notice
    one = {"compute": True, "partition": "shared", resources.CORES: 1, resources.WHOLE: False}
    assert jobs._priced(w.app, one, 3600.0).worst == 1.05                     # why: a slice bills a node-hour too


# ---- B. a config is proven only on the endpoint THIS facility id bootstrapped -----------------------------------------

def test_another_facility_ids_untried_config_on_this_sessions_endpoint_is_not_proven(monkeypatch, tmp_path):
    """Two BYO facility ids on one host share one endpoint name, so one endpoint id: the endpoint started for `byo1` is
    reached by `byo2`'s connect, whose config never ran. Its canary proves nothing about that config; it is still the
    SAME endpoint this session started."""
    from hpc_bridge import connect
    from hpc_bridge.models import FacilityDetails
    from hpc_bridge.state import FacilityStore

    store = FacilityStore(tmp_path / "facilities.json")
    monkeypatch.setattr(binding, "_facility_store", lambda: store)
    untried = FacilityDetails(ssh_host="h.example.edu", interface="bogus0", env_setup="true",
                              scratch_root="/s/{user}", partition="gpu").model_dump(mode="json")
    app = AppCtx(facility=FakeFacility(), profile=Profile())
    app.bootstrapped_endpoints = {"eid-A": "byo1"}           # started this session for byo1
    app.state.reused, app.state.endpoint_id = True, "eid-A"   # reached by byo2's connect
    app.pending_facility_cache["byo2"] = ("h.example.edu", untried)
    connect._commit_proven_facility(app, "byo2")
    assert store.get("h.example.edu") is None
    assert SAME in connect._reuse_note(app, True, object())
    ran = FacilityDetails(ssh_host="h.example.edu", interface="ib0", env_setup="true",
                          scratch_root="/s/{user}", partition="main").model_dump(mode="json")
    app.pending_facility_cache["byo1"] = ("h.example.edu", ran)
    connect._commit_proven_facility(app, "byo1")              # the facility it was started for: proven
    assert (store.get("h.example.edu") or {}).get("interface") == "ib0"


# ---- C. a limit the call narrows itself is the call's, not the envelope's ---------------------------------------------

@pytest.mark.slow
async def test_a_calls_own_max_concurrent_blocks_is_named_as_the_calls(camp_world):  # noqa: F811
    await _opened(camp_world.app, {**POOL, "max_blocks": 2})                   # the envelope sets no block limit
    out = await _open(camp_world.app, {**POOL, "max_blocks": 1},
                      envelope={"deadline_hours": 24, "max_concurrent_blocks": 1})
    assert out.reason == "envelope_limit", out
    notice = out.notice or ""
    assert "this call's own max_concurrent_blocks 1" in notice and "the envelope sets none" in notice, notice
    assert "fixed" not in notice and "wait" not in notice, notice
    assert "call again without it, or with one of at least 3" in notice, notice
    wider = await _open(camp_world.app, {**POOL, "max_blocks": 1},
                        envelope={"deadline_hours": 24, "max_concurrent_blocks": 3})   # a way out it names
    assert wider.phase == "open", wider


# ---- D. a block the envelope admits no more names how to go on --------------------------------------------------------

@pytest.mark.slow
async def test_a_block_over_the_envelopes_max_jobs_names_how_to_close_it(tmp_path, monkeypatch):
    from hpc_bridge import server
    from tests.test_batch_phase2a_r1 import _capture_provision

    w = _sliced_world(tmp_path)
    first = await _confirmed(w.app, command="sleep 60", envelope={"cap": 100, "max_jobs": 1})
    eid = first.envelope.envelope_id
    st = await _block(w.app)
    assert st.reason == "envelope_limit", st
    assert "waiting does not help" in (st.notice or ""), st.notice
    assert f"cancel('{eid}', 'drain')" in (st.notice or ""), st.notice
    await server._cancel(w.app, eid, "drain")                                   # the way out it names
    seen = await _capture_provision(monkeypatch, w.app)
    await _block(w.app)
    assert seen.get("confirm") is True, seen


@pytest.mark.slow
async def test_a_block_past_the_envelopes_deadline_names_how_to_go_on(tmp_path, monkeypatch):
    import time

    from tests.test_batch_phase2a_r1 import _capture_provision

    w = _sliced_world(tmp_path)
    first = await _confirmed(w.app, command="sleep 3600", envelope={"cap": 100})
    Ledger.open().update_envelope(first.envelope.envelope_id, deadline=time.time() - 1)   # its deadline passed
    st = await _block(w.app)
    assert st.status == "needs_confirmation" and st.reason == "envelope_limit", st
    assert "admits nothing more" in (st.notice or ""), st.notice
    assert "the same call again starts it outside any envelope" in (st.notice or ""), st.notice
    seen = await _capture_provision(monkeypatch, w.app)
    await _block(w.app)                                                         # the way out it names
    assert seen.get("confirm") is True, seen
