"""One read-only ask first (the stop-path redesign of 2026-12-06: the modelling review's M4, as its skeptic corrected it).

A stop asked about one kind of billing work per call and ACTED between its questions (finding D7): with a campaign and
a Jobs-mode job live, `campaigns="cancel"` aborted the campaign and the answer was the jobs question, saying "Nothing
was changed". Now every stop and teardown makes ONE read-only ask first (`server._stop_question`): every kind still
live with no answer, in one question, before anything is ended; the one call that carries every answer acts. A
teardown asks about Jobs-mode jobs through it too and takes `jobs=` as the stop does (the user's option (b),
2026-12-06): "cancel" ends them before the endpoint goes, "keep" leaves them billing, named.

Each test marked RED was written failing first against edeab7a; the others pin what must not change (a stop with one
kind asks in its own words, word for word)."""
from __future__ import annotations

import shutil

import pytest

from hpc_bridge import pool as poolmode
from hpc_bridge import server
from hpc_bridge.agents import Agent
from hpc_bridge.ledger import JOB_LIVE, Ledger
from hpc_bridge.models import EndpointStatus
from tests.test_campaign_phase3a import EID as CAMP_EID
from tests.test_campaign_phase3a import _with_rows, world  # noqa: F401 - `world` is the fixture
from tests.test_restart_block_record import EID, _session_1, _Slurm
from tests.test_server import _none
from tests.test_stop_kinds import JID, _a_handoff, _a_job, _a_swarm, _an_envelope, _login, _swarm_ends, _worded

_BASH = shutil.which("bash")
pytestmark = pytest.mark.skipif(_BASH is None, reason="needs bash")


async def _campaign_and_job(world):  # noqa: F811 - the fixture
    """A campaign of the bound endpoint with rows out, and a submit_job job in its envelope the scheduler lists."""
    c, _b = await _with_rows(world, 4)
    native = world.sched.add_job(state="RUNNING", name=f"hpcb-{JID}")
    jid = _a_job(world.app, Ledger.open().campaign(c.campaign_id)["envelope_id"], native)
    return c.campaign_id, jid, native


def _cancelled(world, native: str) -> bool:  # noqa: F811
    return any(native in " ".join(c) for c in world.sched.calls("scancel"))


async def _torn(app):
    """The login-node half of a teardown (gce stop + delete over SSH): not what is under test here."""
    return EndpointStatus(status="down", block_state="cold", endpoint_id=app.state.endpoint_id,
                          notice="endpoint fully torn down")


# ---- the bound stop: two kinds, one question ------------------------------------------------------------------------

@pytest.mark.slow
async def test_red_a_stop_with_a_campaign_and_a_job_asks_about_both_at_once_and_changes_nothing(world):  # noqa: F811
    cid, jid, native = await _campaign_and_job(world)
    st = await server._stop_endpoint(world.app)
    assert st.status == "needs_confirmation", st
    assert cid in st.notice and [j.job_id for j in st.jobs] == [jid], st          # both kinds, in one answer
    assert "stop_endpoint(jobs=…, campaigns=…)" in st.notice, st.notice           # the one call that carries both
    assert "nothing is changed until every answer is in" in st.notice, st.notice
    assert Ledger.open().campaign(cid)["state"] == "open" and not _cancelled(world, native)


@pytest.mark.slow
async def test_red_a_partial_answer_changes_nothing_and_names_the_whole_call(world):  # noqa: F811
    """D7: the campaigns answer alone, with the job still unanswered — the campaign is NOT aborted, and the words that
    say nothing was changed are true."""
    cid, jid, native = await _campaign_and_job(world)
    st = await server._stop_endpoint(world.app, campaigns="cancel")
    assert st.status == "needs_confirmation" and [j.job_id for j in st.jobs] == [jid], st
    assert Ledger.open().campaign(cid)["state"] == "open", Ledger.open().campaign(cid)   # not aborted
    assert not _cancelled(world, native) and "Nothing was changed" in st.notice, st.notice
    assert 'stop_endpoint(jobs=…, campaigns="cancel")' in st.notice, st.notice


async def test_a_jobs_answer_alone_cancels_no_job_while_the_campaign_is_asked(world):  # noqa: F811
    cid, _jid, native = await _campaign_and_job(world)
    st = await server._stop_endpoint(world.app, jobs="cancel")
    assert st.status == "needs_confirmation" and cid in st.notice, st
    assert not _cancelled(world, native) and Ledger.open().campaign(cid)["state"] == "open"
    assert 'stop_endpoint(jobs="cancel", campaigns=…)' in st.notice, st.notice


@pytest.mark.slow
async def test_every_answer_in_one_call_ends_every_kind_and_says_so(world):  # noqa: F811
    cid, _jid, native = await _campaign_and_job(world)
    st = await server._stop_endpoint(world.app, jobs="cancel", campaigns="cancel")
    assert st.status in ("draining", "down"), st
    assert _cancelled(world, native) and Ledger.open().campaign(cid)["state"] in ("aborting", "closed")
    assert f"Aborted, as asked: {cid}" in st.notice, st.notice                    # the abort is said


@pytest.mark.slow
async def test_red_a_literal_agent_ends_a_stop_with_every_kind_in_two_calls(world, monkeypatch):  # noqa: F811
    """One question, then the call that acts — never one call per kind (the onion's four questions)."""
    app = world.app
    cid, jid, _native = await _campaign_and_job(world)
    sid, hid = _a_swarm(app, CAMP_EID), _a_handoff(CAMP_EID)
    _swarm_ends(monkeypatch)
    sent, last = await _worded(lambda **kw: server._stop_endpoint(app, **kw, agent=Agent(id="coord")))
    assert sent == [{}, {"jobs": "keep", "handoffs": "keep", "campaigns": "keep", "swarms": "keep"}], sent
    assert last.status == "draining", last
    assert [j.job_id for j in last.jobs] == [jid] and [h.handoff_id for h in last.handoffs] == [hid], last
    assert [s.swarm_id for s in last.swarms] == [sid] and cid in last.notice, last


@pytest.mark.slow
async def test_a_stop_with_one_kind_asks_in_its_own_words_unchanged(world):  # noqa: F811
    """The simple path stays simple: one kind, its own question as it was — no lead, no whole call."""
    await _with_rows(world, 4)
    st = await server._stop_endpoint(world.app)
    own = poolmode.stop_question(world.app, poolmode.live(world.app), op="stop")
    spend = {"session_spend", "session_spend_unit"}   # both filled at the tool's boundary (`server._fills_spend`)
    assert st.model_dump(exclude=spend) == own.model_dump(exclude=spend), (st.notice, own.notice)


# ---- the teardown: Jobs-mode jobs asked about through the same ask (option b) ----------------------------------------

async def test_red_a_teardown_with_a_live_job_asks_first_and_changes_nothing(monkeypatch):
    fac = _Slurm()
    s1, _n = await _session_1(monkeypatch, fac)
    env = _an_envelope(s1, EID)
    jid = _a_job(s1, env, "4242")
    monkeypatch.setattr(server, "_teardown_preauth_gate", lambda *a, **k: _none())
    sent = _login(monkeypatch)
    st = await server._teardown_endpoint(s1)
    assert st.status == "needs_confirmation" and [j.job_id for j in st.jobs] == [jid], st
    assert 'teardown_endpoint(jobs="cancel")' in st.notice and 'teardown_endpoint(jobs="keep")' in st.notice, st.notice
    assert s1.state.endpoint_id == EID and s1.teardown_task is None, s1.state      # nothing torn down
    assert Ledger.open().envelope(env)["state"] == "open" and sent == [], sent    # nor admission closed, nor a cancel


async def test_red_teardown_jobs_keep_tears_down_and_names_the_jobs_that_bill_on(monkeypatch):
    fac = _Slurm()
    s1, _n = await _session_1(monkeypatch, fac)
    env = _an_envelope(s1, EID)
    jid = _a_job(s1, env, "4242")
    monkeypatch.setattr(server, "_teardown_preauth_gate", lambda *a, **k: _none())
    _login(monkeypatch)
    st = await server._teardown_endpoint(s1, jobs="keep")
    assert s1.state.endpoint_id is None and "torn down" in st.notice, st
    assert st.status == "draining" and st.spend_stopped is False and [j.job_id for j in st.jobs] == [jid], st
    assert "Kept running, as asked" in st.notice and f"cancel('{jid}', 'abort')" in st.notice, st.notice
    led = Ledger.open()
    assert led.job(jid)["state"] == "queued" and led.envelope(env)["state"] == "draining"


async def test_red_teardown_jobs_cancel_ends_them_before_the_endpoint_goes_and_is_down_once_none_bills(world, monkeypatch):  # noqa: F811
    """The cancel rides the endpoint's login channel, which the teardown removes: it is sent — and the scheduler read
    until it lists the job no more — before the teardown claims the endpoint."""
    app = world.app
    native = world.sched.add_job(state="RUNNING", name=f"hpcb-{JID}")
    jid = _a_job(app, _an_envelope(app, CAMP_EID), native)
    order: list[str] = []

    async def torn(a):
        order.append("claim:" + ("cancelled" if _cancelled(world, native) else "not cancelled"))
        return await _torn(a)

    monkeypatch.setattr(server, "_teardown_endpoint_blocks", torn)
    st = await server._teardown_endpoint(app, jobs="cancel")
    assert order == ["claim:cancelled"], order
    assert Ledger.open().job(jid)["state"] not in JOB_LIVE, Ledger.open().job(jid)
    assert st.status == "down" and not st.jobs and f"cancelled before the endpoint went: {native}" in st.notice, st


async def test_red_teardown_jobs_cancel_unconfirmed_is_never_down(world, monkeypatch):  # noqa: F811
    """The scheduler took the cancel and still lists the job when the wait is over (a cancel lag): the job is named,
    never `down`, and the words say the cancel went. (A cancel the scheduler did not take tears nothing down:
    test_stop_one_ask_r1, finding 3 — the restart world's login answers no scancel, so this is the fake scheduler's.)"""
    native = world.sched.add_job(state="RUNNING", name=f"hpcb-{JID}")
    jid = _a_job(world.app, _an_envelope(world.app, CAMP_EID), native)
    world.sched.knob(cancel_lag=1000)
    monkeypatch.setattr(server, "JOBS_GONE_S", 0.0)
    monkeypatch.setattr(server, "_teardown_endpoint_blocks", _torn)
    st = await server._teardown_endpoint(world.app, jobs="cancel")
    assert _cancelled(world, native), world.sched.calls("scancel")
    assert st.status == "draining" and st.spend_stopped is None and [j.job_id for j in st.jobs] == [jid], st
    assert "NOT confirmed stopped" in st.notice and "the cancel went to these" in st.notice, st.notice


@pytest.mark.slow
async def test_red_a_teardown_with_a_campaign_and_a_job_asks_about_both_at_once(world, monkeypatch):  # noqa: F811
    cid, jid, native = await _campaign_and_job(world)
    monkeypatch.setattr(server, "_teardown_endpoint_blocks", _torn)
    st = await server._teardown_endpoint(world.app)
    assert st.status == "needs_confirmation" and cid in st.notice and [j.job_id for j in st.jobs] == [jid], st
    assert 'teardown_endpoint(jobs=…, campaigns="cancel")' in st.notice, st.notice
    assert Ledger.open().campaign(cid)["state"] == "open" and not _cancelled(world, native)
    sent, last = await _worded(lambda **kw: server._teardown_endpoint(world.app, **kw), "teardown")
    assert sent == [{}, {"jobs": "keep", "campaigns": "cancel"}], sent
    assert last.status == "draining" and [j.job_id for j in last.jobs] == [jid], last
