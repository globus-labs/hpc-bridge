"""Review round 1 of the one ask (feat/stop-one-ask at 861d323): the reviewer's probes, as tests.

1. A teardown with an approved hand submit still open answered `down` (pre-existing: edeab7a too).
2. "Nothing was changed" after a campaign was aborted, D7 again: the ask's Jobs-mode read failed, or a job landed after
   the ask, and the act's race guard asked after acting. A kind not in the stop's question is now kept, named.
3. teardown(jobs="cancel") said "the cancel went before the endpoint did" when none went, and tore down anyway.
4. During its cancel, a re-bind made the teardown claim another endpoint.
5. The teardown's cancel and its wait had no one deadline.
6. The act's own read decides a stop whose ask could not read.
7. Pins that kill the reviewer's mutations (M4, M5, M6, M8, M10), and P13.
9. An agent that sends the FIRST call a question names went round forever.
10. The merged question in the calls' order; a teardown refuses an invalid answer by name.

Each test named red fails on 861d323 (red_1 on edeab7a too); a pin holds there and fails under the change it names."""
from __future__ import annotations

import re
import shutil
import time

import pytest

from hpc_bridge import ledger_session, sched_channel, sched_jobs, server
from hpc_bridge.agents import Agent
from hpc_bridge.ledger import EnvelopeClosed, Ledger
from hpc_bridge.models import EndpointStatus
from hpc_bridge.sched_jobs import HandResult
from tests.support.node_block import node_jobs  # noqa: F401 - the fixture
from tests.test_campaign_phase3a import EID as CAMP_EID
from tests.test_campaign_phase3a import _with_rows, world  # noqa: F401 - `world` is the fixture
from tests.test_campaign_phase3b import _opened, _polaris
from tests.test_stop_kinds import (  # noqa: F401 - `site` is a fixture
    JID,
    _a_job,
    _a_swarm,
    _an_envelope,
    _block,
    _cancels,
    _later,
    _on_record,
    _queued,
    _swarm_ends,
    site,
)

_BASH = shutil.which("bash")
pytestmark = pytest.mark.skipif(_BASH is None, reason="needs bash")
OTHER = "0f1e2d3c-4b5a-4968-8776-655443322110"


async def _campaign_and_job(world):  # noqa: F811 - the fixture
    c, _b = await _with_rows(world, 4)
    native = world.sched.add_job(state="RUNNING", name=f"hpcb-{JID}")
    jid = _a_job(world.app, Ledger.open().campaign(c.campaign_id)["envelope_id"], native)
    return c.campaign_id, jid, native


def _cancelled(world, native: str) -> bool:  # noqa: F811
    return any(native in " ".join(c) for c in world.sched.calls("scancel"))


async def _torn(app):
    return EndpointStatus(status="down", block_state="cold", endpoint_id=app.state.endpoint_id,
                          notice="endpoint fully torn down")


def _flaky(monkeypatch) -> None:
    """The ask's first Jobs-mode read times out (a slow login channel); every later read is the real one."""
    real = sched_jobs.hand_results
    n = {"calls": 0}

    async def flaky(app, **kw):
        n["calls"] += 1
        if n["calls"] == 1:
            raise TimeoutError
        return await real(app, **kw)

    monkeypatch.setattr(sched_jobs, "hand_results", flaky)


async def _asked_nothing(*_a, **_k):
    return None   # the ask ran before the kind was there (it turned up after the question)


def _claims(monkeypatch) -> list[str | None]:
    claimed: list[str | None] = []

    async def claim(a):
        claimed.append(a.state.endpoint_id)
        return await _torn(a)

    monkeypatch.setattr("hpc_bridge.stopping._teardown_endpoint_blocks", claim)
    return claimed


# ---- 1. a teardown and an approved hand submit still open -----------------------------------------------------------

def _open_hand(app) -> None:
    Ledger.open().add_hand("hand-0123", envelope_id=_an_envelope(app, CAMP_EID), facility=sched_channel.facility_key(app),
                           session=app.session_token, mark_path="/nonexistent/mark")


async def test_red_1_a_teardown_with_an_open_hand_submit_asks_first_and_tears_nothing_down(world, site):  # noqa: F811
    app = world.app
    _open_hand(app)
    st = await server._teardown_endpoint(app)
    assert st.status == "needs_confirmation" and "approved hand-submit" in st.notice, st
    assert app.state.endpoint_id == CAMP_EID and app.teardown_task is None and site.torn == [], app.state


async def test_red_1b_a_teardown_that_keeps_an_open_hand_submit_is_never_down(world, site):  # noqa: F811
    app = world.app
    _open_hand(app)
    st = await server._teardown_endpoint(app, jobs="keep")
    assert app.state.endpoint_id is None and [eid for eid, _up in site.torn] == [CAMP_EID], st   # torn down, as asked
    assert st.status == "draining" and st.spend_stopped is None, st                 # what it submits is unseen
    assert "approved hand-submit" in st.notice and "squeue" in st.notice, st.notice


# ---- 2. a kind not in the stop's question: kept and named, never "Nothing was changed" after acting -----------------

async def test_red_2_a_failed_ask_read_never_says_nothing_was_changed_after_an_abort(world, monkeypatch):  # noqa: F811
    cid, jid, native = await _campaign_and_job(world)
    _flaky(monkeypatch)
    st = await server._stop_endpoint(world.app, campaigns="cancel")
    assert Ledger.open().campaign(cid)["state"] in ("aborting", "closed")            # what the call asked for
    assert st.status == "draining" and st.spend_stopped is False, st
    assert [j.job_id for j in st.jobs] == [jid] and not _cancelled(world, native), st   # never ended unasked
    assert "Nothing was" not in st.notice and f"Aborted, as asked: {cid}" in st.notice, st.notice
    assert "not in this stop's question" in st.notice and f"cancel('{jid}', 'abort')" in st.notice, st.notice


async def test_red_2b_a_job_that_lands_after_the_ask_is_kept_and_named(world, monkeypatch):  # noqa: F811
    from hpc_bridge import work_queue

    c, _b = await _with_rows(world, 4)
    env = Ledger.open().campaign(c.campaign_id)["envelope_id"]
    real = work_queue.stop_cancel
    landed: list[str] = []

    async def cancel_then_a_job_lands(app, camps, **kw):
        out = await real(app, camps, **kw)
        landed.append(world.sched.add_job(state="RUNNING", name=f"hpcb-{JID}"))
        _a_job(app, env, landed[0])
        return out

    monkeypatch.setattr(work_queue, "stop_cancel", cancel_then_a_job_lands)
    st = await server._stop_endpoint(world.app, campaigns="cancel")
    assert st.status == "draining" and st.spend_stopped is False and [j.job_id for j in st.jobs] == [JID], st
    assert "Nothing was" not in st.notice and not _cancelled(world, landed[0]), st.notice


async def test_red_2c_a_campaign_that_turns_up_after_the_ask_is_kept_never_aborted_unasked(world, monkeypatch):  # noqa: F811
    """Kills M10 (the campaign guard swapped for an unasked abort)."""
    c, _b = await _with_rows(world, 4)
    monkeypatch.setattr("hpc_bridge.stopping._stop_question", _asked_nothing)
    st = await server._stop_endpoint(world.app)
    assert Ledger.open().campaign(c.campaign_id)["state"] not in ("aborting", "closed"), "aborted unasked"
    assert st.status == "draining" and st.spend_stopped is False and c.campaign_id in st.notice, st
    assert "Nothing was" not in st.notice and "not in this stop's question" in st.notice, st.notice


async def test_red_2d_a_teardown_that_ended_a_swarm_never_says_nothing_was_done(world, monkeypatch):  # noqa: F811
    from hpc_bridge.live_work import LiveWork

    app = world.app
    c, _b = await _with_rows(world, 4)
    sid = _a_swarm(app, CAMP_EID)
    ended = _swarm_ends(monkeypatch)
    real = LiveWork.untied_at                                # it turns up once the swarm has ended
    monkeypatch.setattr(LiveWork, "untied_at", lambda self, facility: real(self, facility) if ended else [])
    claimed = _claims(monkeypatch)
    st = await server._teardown_endpoint(app, swarms="cancel", agent=Agent(id="coord"))
    assert claimed == [] and app.state.endpoint_id == CAMP_EID, claimed            # not torn down
    assert Ledger.open().campaign(c.campaign_id)["state"] not in ("aborting", "closed")
    assert sid in st.notice and "ended" in st.notice and "Nothing was" not in st.notice, st.notice
    assert c.campaign_id in st.notice and "TEARDOWN NOT DONE" in st.notice, st.notice


# ---- 3. teardown(jobs="cancel"): said only when it went, never torn down when it did not -------------------------------

async def test_red_3_a_teardown_whose_cancel_does_not_reach_the_scheduler_tears_nothing_down(world, monkeypatch):  # noqa: F811
    app = world.app
    native = world.sched.add_job(state="RUNNING", name=f"hpcb-{JID}")
    jid = _a_job(app, _an_envelope(app, CAMP_EID), native)
    real = sched_channel._login

    async def login(a, cmd):
        if "scancel" in cmd:
            raise RuntimeError("the login channel dropped")
        return await real(a, cmd)

    monkeypatch.setattr(sched_channel, "_login", login)
    claimed = _claims(monkeypatch)
    st = await server._teardown_endpoint(app, jobs="cancel")
    assert claimed == [] and app.state.endpoint_id == CAMP_EID, claimed
    assert st.status == "up" and st.spend_stopped is False and [j.job_id for j in st.jobs] == [jid], st
    assert "login channel dropped" in st.notice and f"scancel {native}" in st.notice, st.notice
    assert 'teardown_endpoint(jobs="keep")' in st.notice, st.notice


async def test_red_3_m8_a_cancel_that_raises_is_never_said_done(world, monkeypatch):  # noqa: F811
    app = world.app
    native = world.sched.add_job(state="RUNNING", name=f"hpcb-{JID}")
    _a_job(app, _an_envelope(app, CAMP_EID), native)

    async def boom(a, rows):
        raise RuntimeError("scheduler unreachable")

    monkeypatch.setattr(sched_jobs, "cancel_for_stop", boom)
    claimed = _claims(monkeypatch)
    st = await server._teardown_endpoint(app, jobs="cancel")
    assert claimed == [] and st.status == "up" and st.spend_stopped is False, (claimed, st)
    assert "scheduler unreachable" in st.notice, st.notice


async def _mep_job(tmp_path, monkeypatch):
    app = await _polaris(tmp_path, monkeypatch)
    _ask, out = await _opened(app)
    env = ledger_session.ledger_of(app).campaign(out.campaign.campaign_id)["envelope_id"]
    led = ledger_session.ledger_of(app)
    led.reserve_job(env, JID, session=app.session_token, worst_case=1.0, partition=None, account="hpcb",
                    ignore_owner=True, source="submit_job", walltime_s=3600.0, rate=1.0,
                    deadline=(led.envelope(env) or {}).get("deadline"))
    led.update_job(JID, native_id="4242.polaris", state="queued")
    return app


async def test_red_3b_a_facility_endpoint_teardown_offers_no_cancel_it_cannot_send(tmp_path, monkeypatch):
    app = await _mep_job(tmp_path, monkeypatch)
    st = await server._teardown_endpoint(app)
    assert st.status != "needs_confirmation", st                     # nothing here can cancel it: nothing to choose
    assert [j.job_id for j in st.jobs] == [JID] and st.spend_stopped is False, st
    assert "jobs=\"cancel\"" not in st.notice, st.notice


async def test_red_3b2_a_facility_endpoint_teardown_told_to_cancel_sends_nothing_waits_nothing_and_stays(
        tmp_path, monkeypatch):
    app = await _mep_job(tmp_path, monkeypatch)
    eid = app.state.endpoint_id
    monkeypatch.setattr("hpc_bridge.stopping.JOBS_GONE_S", 5.0)
    t0 = time.monotonic()
    st = await server._teardown_endpoint(app, jobs="cancel")
    assert time.monotonic() - t0 < 4.0, "it waited for a cancel that never went"
    assert app.state.endpoint_id == eid and st.status == "up", st                  # not detached
    assert st.spend_stopped is False, st.notice


async def test_red_3c_an_unbound_teardown_never_says_a_cancel_went(world):  # noqa: F811
    native = _queued(world, world.app)
    w2 = _later(world)                                                   # nothing bound
    st = await server._teardown_endpoint(w2.app, jobs="cancel")
    assert _cancels(world) == [] and world.sched.job(native)["state"] == "PENDING", _cancels(world)
    assert "No cancel was sent" in st.notice, st.notice
    assert st.status == "draining" and st.spend_stopped is False, st
    assert [j.job_id for j in st.jobs] == [JID] and native in st.notice, st


async def _elsewhere(app) -> str:
    led = Ledger.open()
    other = led.add_envelope("env-feedfacefeed", facility="elsewhere", account=None, unit="node-hours", cap=10.0,
                             deadline=time.time() + 86400, approved_by=app.session_token,
                             owner=ledger_session.owner_of(app), endpoint_id=OTHER)
    return _a_job(app, other, "777", jid="job-feedfacefeed")


async def test_red_3d_another_facilitys_job_is_never_asked_about_and_is_named_with_its_way_out(world, monkeypatch):  # noqa: F811
    jid = await _elsewhere(world.app)
    monkeypatch.setattr("hpc_bridge.stopping._teardown_endpoint_blocks", _torn)
    st = await server._teardown_endpoint(world.app)
    assert st.status == "draining" and st.spend_stopped is False and [j.job_id for j in st.jobs] == [jid], st
    assert "on elsewhere: connect_facility to it to cancel it" in st.notice, st.notice


async def test_red_3d2_another_facilitys_job_is_never_said_cancelled(world, monkeypatch):  # noqa: F811
    jid = await _elsewhere(world.app)
    monkeypatch.setattr("hpc_bridge.stopping._teardown_endpoint_blocks", _torn)
    st = await server._teardown_endpoint(world.app, jobs="cancel")
    assert st.spend_stopped is False and [j.job_id for j in st.jobs] == [jid], st
    assert "not cancelled" in st.notice, st.notice


async def test_red_3e_a_lagging_cancel_names_no_other_facility(world, monkeypatch):  # noqa: F811
    app = world.app
    native = world.sched.add_job(state="RUNNING", name=f"hpcb-{JID}")
    _a_job(app, _an_envelope(app, CAMP_EID), native)
    world.sched.knob(cancel_lag=1000)
    monkeypatch.setattr("hpc_bridge.stopping.JOBS_GONE_S", 1.0)
    monkeypatch.setattr("hpc_bridge.stopping.JOBS_GONE_POLL_S", 0.2)
    monkeypatch.setattr("hpc_bridge.stopping._teardown_endpoint_blocks", _torn)
    st = await server._teardown_endpoint(app, jobs="cancel")
    assert _cancelled(world, native) and st.status == "draining" and st.spend_stopped is None, st
    assert "another facility" not in st.notice and "NOT confirmed stopped" in st.notice, st.notice


# ---- 4. and 5. the teardown's cancel: the endpoint it claims, and one deadline ----------------------------------------

async def test_red_4_a_rebind_during_the_teardowns_cancel_claims_nothing(world, monkeypatch):  # noqa: F811
    app = world.app
    native = world.sched.add_job(state="RUNNING", name=f"hpcb-{JID}")
    _a_job(app, _an_envelope(app, CAMP_EID), native)
    real = sched_jobs.cancel_for_stop

    async def cancel_and_rebind(a, rows):
        out = await real(a, rows)
        a.state.endpoint_id = OTHER   # a parallel connect_facility bound another endpoint meanwhile
        return out

    monkeypatch.setattr(sched_jobs, "cancel_for_stop", cancel_and_rebind)
    claimed = _claims(monkeypatch)
    st = await server._teardown_endpoint(app, jobs="cancel")
    assert claimed == [], f"asked to tear down {CAMP_EID}, it claimed {claimed}"
    assert "TEARDOWN NOT DONE" in st.notice and CAMP_EID in st.notice, st.notice


async def test_red_5_the_teardowns_cancel_and_its_wait_share_one_deadline(world, monkeypatch):  # noqa: F811
    app = world.app
    native = world.sched.add_job(state="RUNNING", name=f"hpcb-{JID}")
    _a_job(app, _an_envelope(app, CAMP_EID), native)
    world.sched.knob(cancel_lag=1000)                                # still listed, however long it is read
    monkeypatch.setattr("hpc_bridge.stopping.TEARDOWN_ACT_S", 1.5, raising=False)
    monkeypatch.setattr("hpc_bridge.stopping.JOBS_GONE_S", 10.0)
    monkeypatch.setattr("hpc_bridge.stopping.JOBS_GONE_POLL_S", 0.2)
    monkeypatch.setattr("hpc_bridge.stopping._teardown_endpoint_blocks", _torn)
    t0 = time.monotonic()
    st = await server._teardown_endpoint(app, jobs="cancel")
    assert time.monotonic() - t0 < 6.0, "the wait outran the teardown's one deadline"
    assert st.status == "draining" and st.spend_stopped is None, st


# ---- 6. the act's own read decides a stop whose ask could not read -----------------------------------------------------

async def test_pin_6_a_failed_ask_read_with_nothing_of_ours_billing_is_down(world, monkeypatch):  # noqa: F811
    _an_envelope(world.app, CAMP_EID)
    _flaky(monkeypatch)
    st = await server._stop_endpoint(world.app)        # nothing of ours bills, as the stop's own read sees
    assert st.status == "down" and st.spend_stopped is True, st


async def test_red_6_a_failed_ask_read_leaves_what_the_stops_own_read_finds_kept(world, monkeypatch):  # noqa: F811
    native = world.sched.add_job(state="RUNNING", name=f"hpcb-{JID}")
    jid = _a_job(world.app, _an_envelope(world.app, CAMP_EID), native)
    _flaky(monkeypatch)
    st = await server._stop_endpoint(world.app)        # a job of ours the stop's own read sees: kept, named
    assert st.status == "draining" and st.spend_stopped is False and [j.job_id for j in st.jobs] == [jid], st
    assert not _cancelled(world, native) and "Nothing was" not in st.notice, st.notice


@pytest.mark.slow
async def test_red_6b_a_cold_ask_that_raised_lets_the_stops_own_reads_decide(world, node_jobs, monkeypatch):  # noqa: F811
    block = await _block(world)                                          # an earlier server's, on record
    _an_envelope(world.app, CAMP_EID)
    w2 = _later(world)

    async def raised(*_a, **_k):
        raise RuntimeError("the record of campaigns could not be read")

    monkeypatch.setattr("hpc_bridge.stopping._stop_question", raised)
    st = await server._stop_endpoint(w2.app, agent=Agent(id="coord"))
    assert _cancels(w2) == [block] and _on_record() == [], st
    assert st.status == "down" and st.spend_stopped is True, st          # its own reads found nothing else that bills


# ---- 7. pins that kill the reviewer's mutations ------------------------------------------------------------------------

async def test_pin_7_m6_the_stops_ask_asks_about_an_approved_command_still_running(world, monkeypatch):  # noqa: F811
    adopted: list[bool] = []

    async def hands(app, *, budget_s=60.0, adopt=True):
        adopted.append(adopt)
        return [({"token": "hand-0123", "envelope_id": "env-0123456789ab"}, HandResult(running=True))]

    monkeypatch.setattr(sched_jobs, "hand_results", hands)
    world.app.ledger = Ledger.open()                                      # where an approved command is recorded
    st = await server._stop_endpoint(world.app)
    assert st.status == "needs_confirmation", st
    assert "an approved hand-submit command is still running" in st.notice, st.notice
    assert adopted and not any(adopted), adopted                          # read only: nothing adopted


async def test_pin_7_m1_a_stop_that_asks_leaves_the_envelope_admitting(world, monkeypatch):  # noqa: F811
    native = world.sched.add_job(state="RUNNING", name=f"hpcb-{JID}")
    env = _an_envelope(world.app, CAMP_EID)
    _a_job(world.app, env, native)
    for call in (server._stop_endpoint, server._teardown_endpoint):
        st = await call(world.app)
        assert st.status == "needs_confirmation", st
        assert Ledger.open().envelope(env)["state"] == "open", call   # nothing closed while it asks


async def test_pin_7_m5_a_teardown_cancel_adopts_what_a_hand_submit_left_then_cancels_it(world, monkeypatch):  # noqa: F811
    app = world.app
    env = _an_envelope(app, CAMP_EID)
    native = world.sched.add_job(state="RUNNING", name="hand-made")
    order: list[str] = []

    async def reconcile(a, *, budget_s=60.0):   # the job the approved command submitted, adopted (admission is shut)
        order.append("adopt")
        Ledger.open().reserve_job(env, JID, session=a.session_token, worst_case=4.0, partition="main", source="adopt",
                                  native_id=native, state="running", ignore_owner=True, walltime_s=3600.0, rate=4.0)
        return [f"Adopted into envelope {env}: {native}."]

    monkeypatch.setattr(sched_jobs, "reconcile_pending", reconcile)
    monkeypatch.setattr("hpc_bridge.stopping._teardown_endpoint_blocks", _torn)
    st = await server._teardown_endpoint(app, jobs="cancel")
    assert order == ["adopt"] and _cancelled(world, native), (order, world.sched.calls("scancel"))
    assert st.status == "down", st


async def test_pin_7_m4_a_teardown_cancel_admits_nothing_before_it_cancels(world, monkeypatch):  # noqa: F811
    app = world.app
    env = _an_envelope(app, CAMP_EID)
    native = world.sched.add_job(state="RUNNING", name=f"hpcb-{JID}")
    _a_job(app, env, native)
    real = sched_jobs.cancel_for_stop
    refused: list[bool] = []

    async def cancel(a, rows):
        try:   # a submit_job arriving now: proposed afresh, never admitted from the old envelope
            Ledger.open().reserve_job(env, "job-feedfacefeed", session=a.session_token, worst_case=1.0,
                                      partition="main")
            refused.append(False)
        except EnvelopeClosed:
            refused.append(True)
        return await real(a, rows)

    monkeypatch.setattr(sched_jobs, "cancel_for_stop", cancel)
    monkeypatch.setattr("hpc_bridge.stopping._teardown_endpoint_blocks", _torn)
    await server._teardown_endpoint(app, jobs="cancel")
    assert refused == [True], refused


async def test_pin_7_p13_a_facility_endpoints_campaign_stays_open_while_the_stop_asks(tmp_path, monkeypatch):
    """Review round 2: a stop no longer asks about a job nothing here can cancel (a facility endpoint's), so it asks
    here about the caller's swarm on that endpoint — the campaign stays open while it does."""
    app = await _mep_job(tmp_path, monkeypatch)
    cid = next(c["id"] for c in ledger_session.ledger_of(app).campaigns())
    sid = _a_swarm(app, app.state.endpoint_id)
    st = await server._stop_endpoint(app, agent=Agent(id="coord"))
    assert st.status == "needs_confirmation" and sid in st.notice, st
    assert ledger_session.ledger_of(app).campaign(cid)["state"] == "open"


# ---- 9. and 10. the merged question's words -----------------------------------------------------------------------------

_CALL = re.compile(r"(stop|teardown)_endpoint\(([^()]*)\)")


async def test_red_9_an_agent_that_sends_the_first_call_named_ends_the_stop(world):  # noqa: F811
    await _campaign_and_job(world)
    sent: list[dict] = [{}]
    st = None
    for _ in range(6):
        st = await server._stop_endpoint(world.app, **sent[-1], agent=Agent(id="coord"))
        if st.status != "needs_confirmation":
            break
        args = next(a for o, a in _CALL.findall(st.notice) if o == "stop")   # the FIRST call named, as P10's agent
        nxt = {}
        for part in filter(None, (p.strip() for p in args.split(","))):
            k, _, v = part.partition("=")
            nxt[k] = "keep" if v == "…" else v.strip('"')
        sent.append(nxt)
    assert st is not None and st.status != "needs_confirmation" and len(sent) <= 3, sent


async def test_red_10_the_merged_question_lists_the_kinds_in_the_calls_order(world):  # noqa: F811
    await _campaign_and_job(world)
    st = await server._stop_endpoint(world.app)
    words = st.notice
    assert words.index("Jobs-mode job(s) of ours") < words.index("campaign(s) can still bill"), words
    assert words.index("Jobs-mode jobs and campaigns") < words.index("stop_endpoint(jobs=…, campaigns=…)"), words


async def test_red_10b_a_teardown_refuses_an_invalid_answer_by_name(world):  # noqa: F811
    for kind in ("jobs", "campaigns", "swarms"):
        st = await server._teardown_endpoint(world.app, **{kind: "nuke"})
        assert f"{kind} must be \"cancel\" or \"keep\", not 'nuke'" in st.notice, (kind, st.notice)
        assert world.app.state.endpoint_id == CAMP_EID
