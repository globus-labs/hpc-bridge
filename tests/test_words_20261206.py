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

from hpc_bridge import binding
from hpc_bridge.ledger import Ledger
from hpc_bridge.profile import Profile
from hpc_bridge.server import AppCtx
from tests.fakes import FakeCatalog, FakeFacility, fake_entry
from tests.test_batch_phase2a import _confirmed, _submit, world  # noqa: F401 - the fixture, by name
from tests.test_campaign_phase3a import POOL, _open, _opened
from tests.test_campaign_phase3a import world as camp_world  # noqa: F401 - the fixture, by name
from tests.test_catalog_flow import MYBALANCE, _FakeRunner, _Res

SAME = "the SAME endpoint, not a new one"


def _names_a_raise(notice: str | None) -> bool:
    """Does the notice offer a cap raise as a way out? ("cannot raise" says the opposite.)"""
    return re.search(r"\braise", re.sub(r"cannot raise", "", notice or "")) is not None


# ---- P3: a same-session reconnect is the same endpoint, said outright -------------------------------------------------

def test_the_same_session_reconnect_note_says_it_is_the_same_endpoint_and_why_reused_is_false():
    from hpc_bridge import connect

    app = AppCtx(facility=FakeFacility(), profile=Profile())
    app.bootstrapped_facilities.add("f")
    note = connect._reuse_note(app, "f", True, object())
    assert note.startswith("reconnected to the endpoint this session started"), note   # the graders' contract string
    assert SAME in note, note
    assert "`reused` is true only for one from before this session" in note, note
    app2 = AppCtx(facility=FakeFacility(), profile=Profile())   # an endpoint from before this session: no such words
    assert SAME not in connect._reuse_note(app2, "f", True, object())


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

async def test_a_jobs_mode_job_still_names_the_cap_raise_its_own_call_does(world):  # noqa: F811
    """submit_job's own yes raises the cap (`_submit_spec`, `set_cap`): its words keep that way out, and it is real."""
    first = await _confirmed(world.app, command="sleep 3600", envelope={"cap": 4.5})   # 4 of 4.5 held
    out = await _submit(world.app, command="sleep 3601")
    assert out.phase == "needs_confirmation" and out.reason == "envelope_exhausted", out
    assert "envelope={cap: …}" in (out.notice or ""), out.notice
    yes = await _submit(world.app, command="sleep 3601", envelope={"cap": 10}, confirm_spend=True)
    assert yes.phase in ("queued", "running"), yes
    assert float(Ledger.open().envelope(first.envelope.envelope_id)["cap"]) == 10.0


async def test_a_campaign_that_does_not_fit_names_no_cap_raise_and_its_named_way_out_is_real(camp_world):  # noqa: F811
    """open_campaign has no cap raise (spike E1): the refusal says so, and names a smaller pool, which fits."""
    first = await _opened(camp_world.app, envelope={"deadline_hours": 24, "cap": 320})   # 200 of 320 held
    eid = first.campaign.envelope_id
    big = await _open(camp_world.app, {**POOL, "max_blocks": 2})
    assert big.phase == "needs_confirmation" and big.reason == "envelope_exhausted", big
    assert not _names_a_raise(big.notice), big.notice
    assert "open_campaign cannot raise this envelope's cap" in (big.notice or ""), big.notice
    assert "fewer max_blocks" in (big.notice or "") and "do not split the work" in (big.notice or ""), big.notice
    yes = await _open(camp_world.app, {**POOL, "max_blocks": 2}, envelope={"deadline_hours": 24, "cap": 2000},
                      confirm_spend=True)
    assert yes.phase == "needs_confirmation" and yes.reason == "envelope_exhausted", yes   # the limit, as documented
    assert float(Ledger.open().envelope(eid)["cap"]) == 320.0
    smaller = await _open(camp_world.app, {**POOL, "max_blocks": 1})   # the way out it names: 100 more fits in 320
    assert smaller.phase == "open" and smaller.campaign.envelope_id == eid, smaller


async def test_a_block_that_does_not_fit_the_envelope_names_no_cap_raise(world):  # noqa: F811
    """A compute block's confirmation (ensure_endpoint_up, run_batch) takes no cap: its refusal names none."""
    from hpc_bridge import server

    await _confirmed(world.app, command="sleep 3600", envelope={"cap": 4.5})   # 4 of 4.5 held by the job
    server._shape_runtime(world.app, "compute").user_endpoint_config["walltime"] = "01:00:00"   # a bound: 4 units
    st = await server._ensure_endpoint_up(world.app, "compute", confirm_spend=True, partition="main")
    assert st.status == "needs_confirmation" and "does not fit envelope" in (st.notice or ""), st
    assert not _names_a_raise(st.notice), st.notice
    assert "cannot raise the envelope's cap" in (st.notice or "") and "smaller block" in (st.notice or ""), st.notice
    assert "wait for the envelope's jobs to end" in (st.notice or ""), st.notice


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
