"""Review round 2 of the one ask (feat/stop-one-ask at 162417e): the reviewer's probes, as tests. The rule they all
break: a teardown or a stop acts only on what the user was asked about, on the endpoint it asked about, and says
exactly what it did.

N1. handoffs="cancel" ended the handoff, then a refusal said "nothing was torn down" and named no handoff.
N2. A re-bind during the teardown's cancel: the campaign of the endpoint bound NOW was aborted unasked.
N3. One scancel's answer was given to every id: a refusal for one job was read as gone for both, or failed both.
N4. A refusal said the block was cold while it was warm.
N5. A finished teardown of another endpoint in the slot: the next call tore down what is bound now, unasked.
N8. A re-bind at the claim's lock: "cancelled before the endpoint went", which did not go.
(b), (c). A stop offered jobs="cancel" for jobs it cannot cancel, and said "again until it says down", never reached.
Budget. A stop's ask read outside its one budget.

Each test named red fails on 162417e; a pin holds there and fails under the change it names."""
from __future__ import annotations

import asyncio
import shutil
import time

import pytest

from hpc_bridge import batch, config, handoff, server, swarm_sched, warmth
from hpc_bridge import jobs as jobmode
from hpc_bridge.agents import Agent
from hpc_bridge.ledger import Ledger
from hpc_bridge.models import EndpointStatus, ShellOutcome
from tests.test_campaign_phase3a import EID as CAMP_EID
from tests.test_campaign_phase3a import _with_rows, world  # noqa: F401 - `world` is the fixture
from tests.test_campaign_phase3b import _polaris
from tests.test_server import _none
from tests.test_stop_kinds import JID, _a_handoff, _a_job, _a_swarm, _an_envelope, _swarm_ends

_BASH = shutil.which("bash")
pytestmark = pytest.mark.skipif(_BASH is None, reason="needs bash")
OTHER = "0f1e2d3c-4b5a-4968-8776-655443322110"
JID2 = "job-feedfacefeed"


def _claims(monkeypatch) -> list[str | None]:
    """The claim (`_teardown_endpoint_blocks`), recorded: what it would have torn down."""
    claimed: list[str | None] = []

    async def claim(a):
        claimed.append(a.state.endpoint_id)
        return EndpointStatus(status="down", block_state="cold", endpoint_id=a.state.endpoint_id, spend_stopped=True,
                              notice="endpoint fully torn down.")

    monkeypatch.setattr(server, "_teardown_endpoint_blocks", claim)
    return claimed


def _cancelled(world, native: str) -> bool:  # noqa: F811
    return any(native in " ".join(c) for c in world.sched.calls("scancel"))


def _running(world, jid: str = JID) -> str:  # noqa: F811
    """A job of ours running on this facility, in its one envelope (made on the first)."""
    native = world.sched.add_job(state="RUNNING", name=f"hpcb-{jid}")
    env = "env-0123456789ab"
    _a_job(world.app, env if Ledger.open().envelope(env) else _an_envelope(world.app, CAMP_EID), native, jid=jid)
    return native


def _then(monkeypatch, mod, name: str, after) -> None:
    """`mod.name`, with `after(app)` run once the real one returned (what happened meanwhile)."""
    real = getattr(mod, name)

    async def wrapped(a, *args, **kw):
        out = await real(a, *args, **kw)
        after(a)
        return out

    monkeypatch.setattr(mod, name, wrapped)


def _live_handoffs(app) -> list[str]:
    return [it.ref.handoff_id for it in handoff.live(app)]


# ---- N1. a handoff is ended only by a teardown that goes, or named as ended ---------------------------------------------

@pytest.mark.slow
async def test_red_n1_a_teardown_not_done_never_ends_the_handoff(world, monkeypatch):  # noqa: F811
    app = world.app
    _running(world)
    hid = _a_handoff(CAMP_EID)
    _then(monkeypatch, jobmode, "cancel_for_stop", lambda a: _a_swarm(a, CAMP_EID, coordinator="someone-else"))
    claimed = _claims(monkeypatch)
    st = await server._teardown_endpoint(app, jobs="cancel", handoffs="cancel", agent=Agent(id="coord"))
    assert claimed == [] and "TEARDOWN NOT DONE" in st.notice, (claimed, st.notice)
    assert hid in _live_handoffs(app) and not handoff._ended_path(hid).exists(), "ended, and said nothing of it"


async def test_red_n1b_a_rebind_at_the_lock_names_the_handoff_it_ended(world, monkeypatch):  # noqa: F811
    app = world.app
    hid = _a_handoff(CAMP_EID)

    def rebind(a):
        a.state.endpoint_id = OTHER

    real = server._teardown_admission

    def admission_then_rebind(a):
        out = real(a)
        rebind(a)
        return out

    monkeypatch.setattr(server, "_teardown_admission", admission_then_rebind)
    st = await server._teardown_endpoint(app, handoffs="cancel")
    assert st.status == "up" and "TEARDOWN NOT DONE" in st.notice, st
    ended = handoff._ended_path(hid).exists()
    assert not ended or (hid in st.notice and "ended" in st.notice), st.notice   # ended: said so


# ---- N2. a re-bind while the teardown acts: nothing of the endpoint bound now is touched ----------------------------

@pytest.mark.slow
async def test_red_n2_a_rebind_during_the_cancel_aborts_nothing_of_the_new_endpoint(world, monkeypatch):  # noqa: F811
    app = world.app
    c, _b = await _with_rows(world, 4)                        # a campaign on CAMP_EID
    _running(world)
    app.state.endpoint_id = OTHER                             # the teardown is asked of OTHER (no campaign there)
    _then(monkeypatch, jobmode, "cancel_for_stop", lambda a: setattr(a.state, "endpoint_id", CAMP_EID))
    claimed = _claims(monkeypatch)
    st = await server._teardown_endpoint(app, jobs="cancel", campaigns="cancel")
    assert Ledger.open().campaign(c.campaign_id)["state"] not in ("aborting", "closed"), "aborted unasked"
    assert claimed == [] and "TEARDOWN NOT DONE" in st.notice and OTHER in st.notice, (claimed, st.notice)


async def test_red_n2b_a_rebind_before_the_cancel_sends_no_cancel(world, monkeypatch):  # noqa: F811
    app = world.app
    native = _running(world)
    _then(monkeypatch, jobmode, "reconcile_pending", lambda a: setattr(a.state, "endpoint_id", OTHER))
    claimed = _claims(monkeypatch)
    st = await server._teardown_endpoint(app, jobs="cancel")
    assert not _cancelled(world, native), world.sched.calls("scancel")     # the cancel of what was asked never rode
    assert claimed == [] and "TEARDOWN NOT DONE" in st.notice, (claimed, st.notice)


async def test_red_n2d_a_rebind_during_the_cancels_read_sends_no_cancel(world, monkeypatch):  # noqa: F811
    app = world.app
    native = _running(world)
    real = jobmode.billing_jobs

    async def read_then_rebind(a, **kw):
        out = await real(a, **kw)
        if kw.get("fresh", True):   # the cancel's own read (the ask's is the ledger's view, fresh=False)
            a.state.endpoint_id = OTHER
        return out

    monkeypatch.setattr(jobmode, "billing_jobs", read_then_rebind)
    claimed = _claims(monkeypatch)
    st = await server._teardown_endpoint(app, jobs="cancel")
    assert not _cancelled(world, native) and claimed == [], world.sched.calls("scancel")
    assert "TEARDOWN NOT DONE" in st.notice, st.notice


# ---- N3. a scheduler's answer to one cancel, read id by id ---------------------------------------------------------

def _answers(monkeypatch, said: str) -> None:
    """The login channel answers the cancel with `said` (the scheduler's words, as _scancel prints them)."""
    real = jobmode._login

    async def login(ap, cmd):
        if "scancel" in cmd or "qdel" in cmd:
            return ShellOutcome(phase="complete", exit_code=0, block_state="warm", stdout=said)
        return await real(ap, cmd)

    monkeypatch.setattr(jobmode, "_login", login)
    monkeypatch.setattr(server, "JOBS_GONE_S", 1.0)
    monkeypatch.setattr(server, "JOBS_GONE_POLL_S", 0.2)


async def test_red_n3_a_refusal_for_one_job_is_never_read_as_gone_for_both(world, monkeypatch):  # noqa: F811
    app = world.app
    a, b = _running(world), _running(world, JID2)
    _answers(monkeypatch, f"HPCB_CAN_RC=1\nHPCB_CAN_SAID scancel: error: Kill job error on job id {a}: Access/permission "
                          f"denied scancel: error: Kill job error on job id {b}: Invalid job id specified\n"
                          "HPCB_CANCEL_END\n")
    claimed = _claims(monkeypatch)
    st = await server._teardown_endpoint(app, jobs="cancel")
    assert claimed == [] and st.status == "up" and st.spend_stopped is False, (claimed, st)
    _refused_one_went_one(st, a, b)


def _refused_one_went_one(st, a: str, b: str) -> None:
    """a's cancel refused, named with why; b's went (round 3, G: named as not yet confirmed gone, and listed)."""
    assert f"{a} ({JID}): scancel: error: Kill job error on job id {a}: Access/permission denied" in st.notice, st
    assert f"The cancel went to (not yet confirmed gone): {b} ({JID2})" in st.notice, st.notice
    assert f"{b} ({JID2}): " not in st.notice and sorted(j.job_id for j in st.jobs) == sorted([JID, JID2]), st


async def test_red_n3b_a_refusal_for_one_job_never_fails_another(world, monkeypatch):  # noqa: F811
    app = world.app
    a, b = _running(world), _running(world, JID2)
    _answers(monkeypatch, f"HPCB_CAN_RC=1\nHPCB_CAN_SAID scancel: error: Kill job error on job id {a}: Access/permission "
                          "denied\nHPCB_CANCEL_END\n")
    _claims(monkeypatch)
    st = await server._teardown_endpoint(app, jobs="cancel")
    assert st.status == "up", st
    _refused_one_went_one(st, a, b)                                                 # b's cancel went: not refused


async def test_pin_n3c_an_answer_no_id_owns_fails_every_id(world, monkeypatch):  # noqa: F811
    app = world.app
    _running(world)
    _running(world, JID2)
    _answers(monkeypatch, "HPCB_CAN_RC=1\nHPCB_CAN_SAID scancel: error: Unable to contact slurm controller (connect "
                          "failure)\nHPCB_CANCEL_END\n")
    claimed = _claims(monkeypatch)
    st = await server._teardown_endpoint(app, jobs="cancel")
    assert claimed == [] and sorted(j.job_id for j in st.jobs) == sorted([JID, JID2]), st


async def test_red_n3d_qdel_answers_are_read_id_by_id(world, monkeypatch):  # noqa: F811
    monkeypatch.setattr(jobmode, "scheduler_of", lambda a: "pbs")
    _answers(monkeypatch, "HPCB_CAN_RC=1\nHPCB_CAN_SAID qdel: Unknown Job Id 1001.pbs\nHPCB_CAN_SAID qdel: Unauthorized "
                          "Request  1002.pbs\nHPCB_CANCEL_END\n")
    said = await jobmode._scancel(world.app, ["1001.pbs", "1002.pbs"])
    assert "Unauthorized" in said.failed.get("1002.pbs", ""), said
    assert "Unauthorized" not in said.failed.get("1001.pbs", ""), said


# ---- N4. a refusal names the session's block as it is ------------------------------------------------------------

def _warm(app) -> None:
    rt = warmth._shape_runtime(app, "compute")
    rt.spend_confirmed = True
    rt.block.job = "777"


async def test_red_n4_a_refused_cancel_names_the_warm_block(world, monkeypatch):  # noqa: F811
    app = world.app
    _warm(app)
    _running(world)

    async def boom(ap, natives, **kw):
        return jobmode.Cancelled(failed=dict.fromkeys(natives, "x"), error="RuntimeError: login dropped")

    monkeypatch.setattr(jobmode, "_scancel", boom)
    st = await server._teardown_endpoint(app, jobs="cancel")
    assert "TEARDOWN NOT DONE" in st.notice and (st.block_state, st.block_job_id) == ("warm", "777"), st


async def test_red_n4b_late_work_refusal_names_the_warm_block(world, monkeypatch):  # noqa: F811
    app = world.app
    _warm(app)
    _running(world)
    _then(monkeypatch, jobmode, "cancel_for_stop", lambda a: _a_swarm(a, CAMP_EID, coordinator="someone-else"))
    _claims(monkeypatch)
    st = await server._teardown_endpoint(app, jobs="cancel", agent=Agent(id="coord"))
    assert "TEARDOWN NOT DONE" in st.notice and (st.block_state, st.block_job_id) == ("warm", "777"), st


# ---- N5. a teardown under way is awaited; nothing new is started without its ask -------------------------------------

async def test_red_n5_a_stale_teardown_never_tears_down_what_was_never_asked(world, monkeypatch):  # noqa: F811
    app = world.app
    c, _b = await _with_rows(world, 4)                        # what is bound now: a campaign of it can bill
    _running(world)

    async def a_down():
        return EndpointStatus(status="down", block_state="cold", endpoint_id=OTHER, notice="A torn down")

    t = asyncio.ensure_future(a_down())
    await asyncio.sleep(0)
    app.teardown_task, app.teardown_eid = t, OTHER             # a finished teardown of another endpoint, never seen
    started: list[str] = []

    async def run(ap, fac, machine, eid):
        started.append(eid)
        return EndpointStatus(status="down", block_state="cold", endpoint_id=eid, notice="torn down")

    monkeypatch.setattr(server, "_run_teardown", run)
    monkeypatch.setattr(server, "_teardown_preauth_gate", lambda *a, **k: _none())
    st = await server._teardown_endpoint(app)
    assert started == [] and st.status == "needs_confirmation", (started, st)            # it asks first
    assert c.campaign_id in st.notice and Ledger.open().campaign(c.campaign_id)["state"] == "open", st.notice


async def test_red_n5b_a_teardown_that_asked_nothing_starts_none(world, monkeypatch):  # noqa: F811
    """Nothing bound when called, so nothing asked: a connect that binds while it waits for the lock is never torn down."""
    app = world.app
    app.state.endpoint_id = None
    started: list[str] = []

    async def run(ap, fac, machine, eid):
        started.append(eid)
        return EndpointStatus(status="down", block_state="cold", endpoint_id=eid, notice="torn down")

    monkeypatch.setattr(server, "_run_teardown", run)
    await app.lock.acquire()
    call = asyncio.create_task(server._teardown_endpoint(app))
    await asyncio.sleep(0.1)
    app.state.endpoint_id = CAMP_EID                           # a connect_facility that held the lock bound it
    app.lock.release()
    st = await asyncio.wait_for(call, 10)
    assert started == [] and st.status != "down" and "TEARDOWN NOT DONE" in st.notice, (started, st)


# ---- N8. a re-bind at the claim's lock: the words say what happened ---------------------------------------------------

async def test_red_n8_a_rebind_at_the_lock_never_says_the_endpoint_went(world, monkeypatch):  # noqa: F811
    app = world.app
    native = _running(world)
    real = server._teardown_admission

    def admission_then_rebind(a):
        out = real(a)
        a.state.endpoint_id = OTHER                            # a connect that held the lock re-bound meanwhile
        return out

    monkeypatch.setattr(server, "_teardown_admission", admission_then_rebind)
    st = await server._teardown_endpoint(app, jobs="cancel")
    assert _cancelled(world, native) and "TEARDOWN NOT DONE" in st.notice, st.notice
    assert "before the endpoint went" not in st.notice and native in st.notice, st.notice


async def test_red_n8b_a_teardown_that_failed_after_its_cancel_never_says_the_endpoint_went(world, monkeypatch):  # noqa: F811
    app = world.app
    native = _running(world)

    async def failed(a):
        return EndpointStatus(status="up", block_state="cold", endpoint_id=a.state.endpoint_id,
                              notice="TEARDOWN FAILED: the login node did not answer.")

    monkeypatch.setattr(server, "_teardown_endpoint_blocks", failed)
    st = await server._teardown_endpoint(app, jobs="cancel")
    assert _cancelled(world, native) and f"Jobs-mode job(s) cancelled first: {native}" in st.notice, st.notice
    assert "before the endpoint went" not in st.notice, st.notice


# ---- (b), (c). a stop offers only the cancel it can send, and never "again" where again cannot end it ---------------

async def test_red_b_a_facility_endpoint_stop_names_the_users_cancel_and_never_loops(tmp_path, monkeypatch):
    app = await _polaris(tmp_path, monkeypatch)
    led = batch.ledger_of(app)
    env = _an_envelope(app, app.state.endpoint_id)
    led.reserve_job(env, JID, session=app.session_token, worst_case=1.0, partition=None, ignore_owner=True,
                    source="submit_job", walltime_s=3600.0, rate=1.0, deadline=(led.envelope(env) or {}).get("deadline"))
    led.update_job(JID, native_id="4242.polaris", state="queued")
    first = await server._stop_endpoint(app)
    assert first.status != "needs_confirmation" and 'jobs="cancel"' not in first.notice, first   # nothing to choose
    for _ in range(2):
        st = await server._stop_endpoint(app, jobs="cancel")
        assert st.spend_stopped is False and [j.job_id for j in st.jobs] == [JID], st
        assert "until it says down" not in st.notice and "qdel 4242.polaris" in st.notice, st.notice


async def _elsewhere(app) -> str:
    led = Ledger.open()
    other = led.add_envelope("env-feedfacefeed", facility="elsewhere", account=None, unit="node-hours", cap=10.0,
                             deadline=time.time() + 86400, approved_by=app.session_token,
                             owner=batch.owner_of(app), endpoint_id=OTHER)
    return _a_job(app, other, "777", jid=JID2)


async def test_red_c_another_facilitys_job_is_named_with_its_way_out_and_never_loops(world):  # noqa: F811
    app = world.app
    jid = await _elsewhere(app)
    first = await server._stop_endpoint(app)
    assert first.status != "needs_confirmation", first                            # nothing here can cancel it
    assert Ledger.open().envelope("env-feedfacefeed")["state"] == "open"          # not this stop's to close
    for st in (first, await server._stop_endpoint(app, jobs="cancel")):
        # #368: another facility's job is not this stop's — named in `jobs_elsewhere`, still counted; the stop's own
        # answer is its facility's (it had been `draining`, spend_stopped false, for as long as that job was listed)
        assert st.status == "down" and st.spend_stopped is True and st.jobs == [], st
        assert [j.job_id for j in st.jobs_elsewhere] == [jid] and "still counted" in st.notice, st
        assert "connect_facility to elsewhere" in st.notice and "until it says down" not in st.notice, st.notice
        assert "not in this stop's question" not in st.notice, st.notice


@pytest.mark.slow
async def test_red_c2_the_stops_question_offers_cancel_only_for_what_it_can_cancel(world):  # noqa: F811
    app = world.app
    native = _running(world)
    other = await _elsewhere(app)
    q = await server._stop_endpoint(app)
    assert q.status == "needs_confirmation" and 'jobs="cancel"' in q.notice, q
    assert f"Nothing here can cancel {other}" in q.notice, q.notice
    st = await server._stop_endpoint(app, jobs="cancel")
    # #368: the other facility's job is named apart (`jobs_elsewhere`), still counted; this facility's was cancelled
    assert _cancelled(world, native) and st.jobs == [] and [j.job_id for j in st.jobs_elsewhere] == [other], st
    assert "still counted" in st.notice and "until it says down" not in st.notice, st.notice


@pytest.mark.slow
async def test_red_c3_a_stop_whose_cancel_was_refused_says_why_and_spend_is_not_stopped(world, monkeypatch):  # noqa: F811
    app = world.app
    a = _running(world)
    _answers(monkeypatch, f"HPCB_CAN_RC=1\nHPCB_CAN_SAID scancel: error: Kill job error on job id {a}: Access/permission "
                          "denied\nHPCB_CANCEL_END\n")
    st = await server._stop_endpoint(app, jobs="cancel")
    assert st.status == "draining" and st.spend_stopped is False and [j.job_id for j in st.jobs] == [JID], st
    assert "permission denied" in st.notice and f"scancel {a}" in st.notice, st.notice
    assert "until it says down" not in st.notice, st.notice


# ---- the stop's one budget: its ask's reads included --------------------------------------------------------------

def test_red_budget_a_stop_fits_one_client_tool_call():
    assert server.STOP_PRE_S + config.STOP_CALL_BUDGET_S + server.STOP_AFTER_S <= server.STOP_BUDGET_S < 300.0


@pytest.mark.slow
async def test_red_budget_the_stops_ask_reads_within_its_one_budget(world, monkeypatch):  # noqa: F811
    _running(world)
    monkeypatch.setattr(server, "STOP_PRE_S", 1.0, raising=False)
    monkeypatch.setattr(server, "STOP_JOBS_S", 1.0, raising=False)   # round 3: the Jobs-mode step's own share, too

    async def hung(app, **kw):
        await asyncio.sleep(60)
        return []

    monkeypatch.setattr(jobmode, "hand_results", hung)
    t0 = time.monotonic()
    await server._stop_endpoint(world.app)
    assert time.monotonic() - t0 < 10.0, f"the ask read for {time.monotonic() - t0:.0f} s"


# ---- the pins the probes' paths need -------------------------------------------------------------------------------

async def test_pin_a_rebind_refusal_says_what_the_teardown_did(world, monkeypatch):  # noqa: F811
    """The jobs cancel went, then the session was re-bound: the refusal names the cancel (never "Nothing was done")."""
    app = world.app
    native = _running(world)
    _then(monkeypatch, jobmode, "cancel_for_stop", lambda a: setattr(a.state, "endpoint_id", OTHER))
    claimed = _claims(monkeypatch)
    st = await server._teardown_endpoint(app, jobs="cancel")
    assert claimed == [] and "TEARDOWN NOT DONE" in st.notice and JID in st.notice, st.notice
    assert "Nothing was done" not in st.notice and _cancelled(world, native), st.notice


async def test_red_n2c_a_rebind_between_the_swarms_and_the_jobs_cancels_no_job(world, monkeypatch):  # noqa: F811
    app = world.app
    native = _running(world)
    sid = _a_swarm(app, CAMP_EID)
    ended = _swarm_ends(monkeypatch)
    _then(monkeypatch, server, "_swarms_for_stop", lambda a: setattr(a.state, "endpoint_id", OTHER))
    adopted: list[str | None] = []
    _then(monkeypatch, jobmode, "reconcile_pending", lambda a: adopted.append(a.state.endpoint_id))
    claimed = _claims(monkeypatch)
    st = await server._teardown_endpoint(app, jobs="cancel", swarms="cancel", agent=Agent(id="coord"))
    assert ended == [sid] and not _cancelled(world, native), world.sched.calls("scancel")
    assert adopted == [], "it adopted on the endpoint bound since"                  # nothing done after the re-bind
    assert claimed == [] and "TEARDOWN NOT DONE" in st.notice and sid in st.notice, st.notice


async def test_red_n2e_a_rebind_while_one_swarm_ends_ends_no_other(world, monkeypatch):  # noqa: F811
    app = world.app
    first, second = _a_swarm(app, CAMP_EID), _a_swarm(app, CAMP_EID, sid="swm-feedfacefeed")
    ended: list[str] = []

    async def end_job(a, sid, why):
        ended.append(sid)
        Ledger.open().update_swarm(sid, state="closed", closed_at=time.time())
        a.state.endpoint_id = OTHER                            # a connect re-bound while the first one ended
        return ""

    monkeypatch.setattr(swarm_sched, "end_job", end_job)
    claimed = _claims(monkeypatch)
    st = await server._teardown_endpoint(app, swarms="cancel", agent=Agent(id="coord"))
    assert len(ended) == 1 and {first, second} >= set(ended), ended
    assert claimed == [] and "TEARDOWN NOT DONE" in st.notice and ended[0] in st.notice, st.notice
