"""Review round 4 of the one ask (feat/stop-one-ask at f0e2deb): the reviewer's probes, as tests. The rule they all
break: a stop does what the user asked of what it asked about, within one budget that fits a client's tool call, and
says exactly what it did.

A. A kept campaign, or a swarm whose end hung, could leave the session's own block billing on, while the answer said each
   kept campaign's pool "was spared by the release", of a release that never went. (A campaign's blocks are jobs of
   their own now, which no stop of the session's block can end: what is kept of that is here, and that a kept
   campaign's block runs on is test_stop_kinds' test_h_a_stop_releases_its_block_and_only_cancel_ends_an_untied….)
B. (The endpoint handoff's cancel and its share of the budget: deleted with it in consolidation Stage 3.)
C. A stop with nothing bound counted its budget from before its setup (the session's lock, each recorded endpoint's
   facility, login and reads): a slow setup left the ask's and the Jobs-mode step's reads no time, and nothing bounded
   the setup itself.
D. A cancel cut short named only the jobs a cancel from here reaches: another facility's, still billing, went unnamed.
E. A refusal named another live session's block as this one's, and of several records picked one arbitrarily.
F. A refused stop said "Paused first" of a campaign that was already aborting.

Each test named red fails on f0e2deb; a pin holds there and fails under the change it names."""
from __future__ import annotations

import asyncio
import shutil
import time

import pytest

from hpc_bridge import (
    commands,
    earlier,
    ledger_session,
    sched_channel,
    sched_jobs,
    server,
    swarm_sched,
)
from hpc_bridge.agents import Agent
from hpc_bridge.ledger import Ledger
from hpc_bridge.models import EndpointStatus
from tests.support.node_block import node_jobs  # noqa: F401 - the fixture
from tests.test_campaign_phase3a import EID as CAMP_EID
from tests.test_campaign_phase3a import _opened, _with_rows, world  # noqa: F401 - `world`: the fixture
from tests.test_stop_kinds import (  # noqa: F401 - `site` is the fixture
    JID,
    _a_job,
    _a_swarm,
    _block,
    _cancels,
    _later,
    _on_record,
    _queued,
    site,
)
from tests.test_stop_one_ask_r2 import JID2, OTHER, _running

_BASH = shutil.which("bash")
pytestmark = pytest.mark.skipif(_BASH is None, reason="needs bash")


def _small_budget(monkeypatch) -> float:
    """The stop's one budget, scaled down: 8 s, of which the steps after the swarms and campaigns keep 5.5 s."""
    for name, value in (("STOP_BUDGET_S", 8.0), ("STOP_JOBS_SHARE_S", 2.5), ("STOP_RELEASE_SHARE_S", 2.0),
                        ("STOP_AFTER_SHARE_S", 1.0)):
        monkeypatch.setattr(f"hpc_bridge.stopping.{name}", value)
    return 8.0


# ---- A. neither a kept campaign nor a hung swarm keeps the block billing; a release that did not go spares nothing ---

@pytest.mark.slow
async def test_red_a_a_hung_swarm_end_never_leaves_the_sessions_block_billing(world, node_jobs, monkeypatch):  # noqa: F811
    app = world.app
    native = await _block(world)
    c = (await _opened(app)).campaign               # kept, and no block of its own ever started
    sid = _a_swarm(app, CAMP_EID)
    budget = _small_budget(monkeypatch)

    async def hung(a, s, why):
        await asyncio.sleep(12.0)
        return ""

    monkeypatch.setattr(swarm_sched, "end_job", hung)
    t0 = time.monotonic()
    st = await server._stop_endpoint(app, swarms="cancel", campaigns="keep", agent=Agent(id="coord"))
    took = time.monotonic() - t0
    assert _cancels(world) == [native] and world.sched.job(native)["state"] == "CANCELLED", (st.status, st.notice)
    assert took < budget + 2.0, f"the stop took {took:.1f} s of its {budget:g} s"
    assert st.status != "down" and st.spend_stopped is not True, st       # the swarm may still bill
    assert c.campaign_id in st.notice and f"Not ended: swarm(s) {sid}" in st.notice, st.notice


@pytest.mark.slow
async def test_red_a_a_release_that_did_not_go_never_says_what_it_kept_was_spared_by_it(
        world, site, node_jobs, monkeypatch):  # noqa: F811
    own = await _block(world)
    c, _b = await _with_rows(world, 4)
    site.start()
    [block] = site.up()                             # the kept campaign's, a job of its own
    real = sched_channel._login

    async def no_cancel(a, cmd):
        if "scancel" in cmd:
            raise ConnectionError("the login shape did not answer")
        return await real(a, cmd)

    monkeypatch.setattr(sched_channel, "_login", no_cancel)
    st = await server._stop_endpoint(world.app, campaigns="keep")
    assert st.status == "draining" and st.spend_stopped is not True, st
    assert {world.sched.job(j)["state"] for j in (own, block)} == {"RUNNING"}
    for named in (own, c.campaign_id, "the login shape did not answer"):  # what bills on, and why
        assert named in st.notice, (named, st.notice)
    assert "spared" not in st.notice and "released" not in st.notice, st.notice


# ---- C. a stop with nothing bound: its budget starts after its setup, which is bounded ------------------------------

async def _cold(w, monkeypatch, *, setup_s: float, slow_s: float = 0.0):
    """A stop with nothing bound, an earlier server's block and its Jobs-mode job on record; each recorded endpoint's
    setup takes `setup_s`, each login call `slow_s`. Returns the new server's world and the two jobs."""
    block = await _block(w)
    job = _queued(w, w.app)
    w2 = _later(w)
    real_login, real_target = sched_channel._login, earlier._target

    async def slow_login(*a, **k):
        await asyncio.sleep(slow_s)
        return await real_login(*a, **k)

    async def slow_target(*a, **k):
        await asyncio.sleep(setup_s)
        return await real_target(*a, **k)

    monkeypatch.setattr(sched_channel, "_login", slow_login)
    monkeypatch.setattr(earlier, "_target", slow_target)
    return w2, block, job


@pytest.mark.slow
async def test_red_c_a_cold_stops_budget_starts_after_its_setup(world, node_jobs, monkeypatch):  # noqa: F811
    budget = _small_budget(monkeypatch)
    monkeypatch.setattr("hpc_bridge.stopping.STOP_COLD_SETUP_S", 6.0, raising=False)
    w2, block, job = await _cold(world, monkeypatch, setup_s=5.5, slow_s=0.6)
    t0 = time.monotonic()
    st = await server._stop_endpoint(w2.app, jobs="cancel")
    took = time.monotonic() - t0
    assert _cancels(w2) == [job, block], (st.status, st.notice)
    assert took < 6.0 + budget + 2.0, f"the stop took {took:.1f} s"


@pytest.mark.slow
async def test_red_c_a_cold_stops_setup_is_bounded_and_what_it_did_not_reach_is_named(world, node_jobs, monkeypatch):  # noqa: F811
    monkeypatch.setattr("hpc_bridge.stopping.STOP_COLD_SETUP_S", 1.0, raising=False)
    w2, block, _job = await _cold(world, monkeypatch, setup_s=30.0)
    t0 = time.monotonic()
    st = await server._stop_endpoint(w2.app, jobs="cancel")
    took = time.monotonic() - t0
    assert took < 6.0, f"the stop took {took:.1f} s past a 1 s setup bound"
    assert st.status == "draining" and st.spend_stopped is not True and CAMP_EID in st.notice, st
    assert "not reachable from here" in st.notice and block in st.notice, st.notice
    assert _cancels(w2) == [] and len(_on_record(CAMP_EID)) == 1, _cancels(w2)


@pytest.mark.slow
async def test_red_c_a_cold_stop_waits_for_the_sessions_lock_only_within_its_setup(world, node_jobs, monkeypatch):  # noqa: F811
    monkeypatch.setattr("hpc_bridge.stopping.STOP_COLD_SETUP_S", 1.0, raising=False)
    w2, block, _job = await _cold(world, monkeypatch, setup_s=0.0)
    held = asyncio.Event()

    async def hold():
        async with w2.app.lock:
            held.set()
            await asyncio.sleep(30.0)

    task = asyncio.create_task(hold())
    await held.wait()
    before = len(w2.sched.calls())
    try:
        t0 = time.monotonic()
        st = await server._stop_endpoint(w2.app)
        took = time.monotonic() - t0
    finally:
        task.cancel()
    assert took < 6.0, f"the stop waited {took:.1f} s for the session's lock"
    assert st.status == "draining" and st.spend_stopped is not True and block in st.notice, st
    assert len(w2.sched.calls()) == before, w2.sched.calls()[before:]      # neither read nor cancelled


def test_red_c_the_cold_setup_and_the_budget_fit_one_client_tool_call():
    assert server.STOP_COLD_SETUP_S + server.STOP_BUDGET_S < 300.0


# ---- D. a cancel cut short names every job of ours that can still bill ------------------------------------------

async def test_red_d_a_cancel_cut_short_names_the_jobs_no_cancel_here_reaches(world, monkeypatch):  # noqa: F811
    app = world.app
    _running(world)
    other = Ledger.open().add_envelope("env-feedfacefeed", facility="elsewhere", account=None, unit="node-hours",
                                       cap=10.0, deadline=time.time() + 86400, approved_by=app.session_token,
                                       owner=ledger_session.owner_of(app), endpoint_id=OTHER)
    _a_job(app, other, "777", jid=JID2)
    monkeypatch.setattr("hpc_bridge.stopping.STOP_PRE_S", 2.0)
    monkeypatch.setattr("hpc_bridge.stopping.STOP_JOBS_S", 2.0)

    async def hung(a, rows):
        await asyncio.sleep(12.0)

    monkeypatch.setattr(sched_jobs, "cancel_for_stop", hung)
    st = await server._stop_endpoint(app, jobs="cancel")
    assert sorted(j.job_id for j in st.jobs) == sorted([JID, JID2]) and st.spend_stopped is False, st
    assert f"cancel('{JID}', 'abort')" in st.notice and "connect_facility to elsewhere" in st.notice, st.notice


# ---- E. a refusal names a block of this session's or of a server that is gone, the same one each time --------------

@pytest.mark.slow
async def test_red_e_a_refusal_never_names_another_live_sessions_block_as_this_ones(world, node_jobs):  # noqa: F811
    await _block(world)
    w2 = _later(world, first_runs=True)                       # its server still runs
    w2.app.state.endpoint_id = CAMP_EID
    await earlier.refresh(w2.app, CAMP_EID, commands._login_runner(w2.app))
    assert len(_on_record(CAMP_EID)) == 1
    assert sched_jobs.session_block(w2.app, CAMP_EID) == {"block_state": "cold", "block_job_id": None}


def test_pin_e_of_several_records_a_refusal_names_the_latest_whatever_their_order(world):  # noqa: F811
    """Holds on f0e2deb (the ledger's own order happens to fix the pick); fails if the pick followed the order the
    records were written in, or took the oldest."""
    led = world.app.ledger = Ledger.open()
    led.pid_alive = lambda pid: False                         # every other server is gone
    me, at = earlier._me(), time.time() - 60
    worlds = {OTHER: ((("11", "41", at), ("22", "42", at))),                        # confirmed together
              "1a2b3c4d-5e6f-4a7b-8c9d-0e1f2a3b4c5d": ((("22", "42", at), ("11", "41", at))),
              "2b3c4d5e-6f7a-4b8c-9d0e-1f2a3b4c5d6e": ((("22", "42", at), ("11", "41", at + 1)))}   # 41 the later
    for eid, order in worlds.items():
        for request, job, when in order:
            led.record_block(eid, request, facility="mine", entry=None, mep=False, scheduler="slurm", uec_hash=None,
                             partition=None, account=None, walltime_s=3600.0, session="an-earlier-session",
                             owner_host=me.host, owner_pid=4242, owner_start=None, owner_ns=earlier._me_ns(),
                             owner_machine=earlier._machine_id(), now=when)
            led.block_up(eid, request, job)
    picks = [sched_jobs.session_block(world.app, eid)["block_job_id"] for eid in worlds]
    assert picks[0] == picks[1] and picks[0] in ("41", "42") and picks[2] == "41", picks


# ---- F. a refused stop says what it did to each campaign ----------------------------------------------------------

async def test_red_f_a_refused_stop_never_says_it_paused_a_campaign_already_aborting(world, monkeypatch):  # noqa: F811
    c, _b = await _with_rows(world, 2)
    Ledger.open().update_campaign(c.campaign_id, state="aborting")

    async def busy(a, **kw):
        return EndpointStatus(status="up", block_state="warm", endpoint_id=a.state.endpoint_id, spend_stopped=False,
                              notice="can't stop yet: a command of ours is running.")

    monkeypatch.setattr("hpc_bridge.stopping._stop_endpoint_blocks", busy)
    st = await server._stop_endpoint(world.app, campaigns="keep")
    assert st.status == "up" and c.campaign_id in st.notice and "aborting" in st.notice, st.notice
    assert "Paused first" not in st.notice, st.notice
