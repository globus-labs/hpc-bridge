"""Review round 3 of the one ask (feat/stop-one-ask at ba9158a): the reviewer's probes, as tests. The rule they all
break: a teardown or a stop acts only on what the user was asked about, on the endpoint it asked about, and says
exactly what it did — and a stop does it within one budget that fits a client's tool call.

A. A cancel the bound killed (rc 143) read as sent for every job it never answered for: the teardown went.
B. Any number in a scheduler's message was taken for a job id ("… to 10.0.0.5:6817" failed job 6817; 1001 "went").
C. On PBS's drain path, a refused subjob read as ended: its message was joined with a subjob's "Job has finished".
D. A slow campaign abort used the time the Jobs-mode step had, so the job's scancel was never sent; and a stop's
   swarms and campaigns had no bound at all, so a stop could pass the 300 s a client gives it. (Found beside it: a
   stop whose release refused said nothing of the campaigns it had aborted or paused first.)
E. A refusal said cold while an earlier server's block billed on the endpoint.
F. A re-bind mid swarm loop: the swarm never reached was not named, though it still billed.
G. A refused teardown said "Cancelled first" of jobs its cancel had only been sent to, and left them out of `jobs`.

Each test named red fails on ba9158a; a pin holds there and fails under the change it names."""
from __future__ import annotations

import asyncio
import shutil
import time

import pytest

from hpc_bridge import (
    commands,
    counterpart_driver,
    earlier,
    sched_channel,
    sched_jobs,
    server,
    stopping,
    swarm_sched,
    work_queue,
)
from hpc_bridge.agents import Agent
from hpc_bridge.context import SshLeft
from hpc_bridge.ledger import Ledger
from tests.support.node_block import node_jobs  # noqa: F401 - the fixture
from tests.test_campaign_phase3a import EID as CAMP_EID
from tests.test_campaign_phase3a import _with_rows, world  # noqa: F401 - `world` is the fixture
from tests.test_stop_kinds import JID, _a_swarm, _block, _cancels, _later
from tests.test_stop_one_ask_r2 import JID2, OTHER, _answers, _cancelled, _claims, _running

_BASH = shutil.which("bash")
pytestmark = pytest.mark.skipif(_BASH is None, reason="needs bash")


def _failed(ids, lines, rc) -> dict[str, str]:
    """What a cancel's answer fails, id by id, as the stop reads it: an id whose answer is only that its job had already
    ended (`_BENIGN`) went."""
    out = sched_channel._said_by_id(ids, lines, rc)
    return {i: w for i, w in out.items() if not any(b in w for b in sched_channel._BENIGN)}


# ---- A. a cancel the bound killed is never read as sent ------------------------------------------------------------

def test_red_a_a_killed_cancel_fails_every_id_it_never_answered_for():
    lines = ["scancel: error: Kill job error on job id 1001: Invalid job id specified"]
    for rc in ("143", "137", None):                       # killed by the bound (TERM, KILL), or its rc never printed
        failed = _failed(["1001", "1002"], lines, rc)
        assert "1001" not in failed and "1002" in failed, (rc, failed)   # 1001's own answer: it had already ended
        assert "cut short" in failed["1002"], (rc, failed)


async def test_red_a_a_teardown_whose_cancel_was_killed_tears_nothing_down(world, monkeypatch):  # noqa: F811
    app = world.app
    a, b = _running(world), _running(world, JID2)
    _answers(monkeypatch, f"HPCB_CAN_RC=143\nHPCB_CAN_SAID scancel: error: Kill job error on job id {a}: Invalid job id "
                          "specified\nHPCB_CANCEL_END\n")
    claimed = _claims(monkeypatch)
    st = await server._teardown_endpoint(app, jobs="cancel")
    assert claimed == [] and "TEARDOWN NOT DONE" in st.notice and st.spend_stopped is False, (claimed, st)
    assert JID2 in [j.job_id for j in st.jobs] and b in st.notice and "cut short" in st.notice, st


# ---- B. an id is read only where a scheduler's message puts one ----------------------------------------------------

def test_red_b_a_number_that_is_not_where_a_job_id_goes_names_no_job():
    lines = ["scancel: error: slurm_receive_msg: Socket timed out on send/recv operation to 10.0.0.5:6817"]
    assert set(_failed(["6817", "1001"], lines, "1")) == {"6817", "1001"}       # neither answered: both failed


def test_pin_b_the_scheduler_message_forms_name_their_job():
    p = "4242.polaris-pbs-01.hsn.cm.polaris.alcf.anl.gov"
    cases = [  # (ids, lines, rc, the ids failed)
        (["1001", "1002"], ["scancel: error: Kill job error on job id 1001: Access/permission denied",
                            "scancel: error: Kill job error on job id 1002: Invalid job id specified"], "1", {"1001"}),
        (["123", "1234"], ["scancel: error: Kill job error on job id 1234: Access/permission denied"], "1", {"1234"}),
        (["1001", "1002"], ["scancel: error: Kill job error on JobId=1002: Access/permission denied"], "1", {"1002"}),
        ([p, "4243.polaris"], [f"qdel: Unknown Job Id {p}"], "153", set()),
        (["4242.polaris"], [f"qdel: Unauthorized Request  {p}"], "159", {"4242.polaris"}),
        (["4242[].polaris"], ["qdel: Unknown Job Id 4242[].polaris-pbs-01"], "153", set()),
        (["1001", "1002"], ["scancel: error: Unable to contact slurm controller (connect failure)"], "1",
         {"1001", "1002"}),
    ]
    for ids, lines, rc, want in cases:
        assert set(_failed(ids, lines, rc)) == want, (ids, lines, _failed(ids, lines, rc))


# ---- C. each message is classified on its own; a subjob's is its array's -------------------------------------------

def test_red_c_a_refused_subjob_is_never_read_as_ended_beside_a_finished_one():
    lines = ["qdel: Job has finished 4242[1].polaris", "qdel: Unauthorized Request  4242[2].polaris"]
    failed = _failed(["4242[].polaris"], lines, "159")
    assert "Unauthorized" in failed.get("4242[].polaris", ""), failed


def test_pin_c_an_array_whose_every_subjob_had_finished_went():
    assert _failed(["4242[].polaris"], ["qdel: Job has finished 4242[1].polaris"], "153") == {}


# ---- D. one budget for the whole stop; the Jobs-mode step keeps its own share ---------------------------------------

def _slow(monkeypatch, *, abort_s: float, login_s: float = 0.0) -> list[str]:
    """The campaign abort takes `abort_s`, each Jobs-mode login call `login_s`; returns the scancels sent."""
    real_abort, real_login = work_queue.cancel_campaign, sched_channel._login
    sent: list[str] = []

    async def abort(a, cid, mode="drain"):
        await asyncio.sleep(abort_s)
        return await real_abort(a, cid, mode)

    async def login(a, cmd):
        await asyncio.sleep(login_s)
        if "scancel" in cmd:
            sent.append(cmd)
        return await real_login(a, cmd)

    monkeypatch.setattr(work_queue, "cancel_campaign", abort)
    monkeypatch.setattr(sched_channel, "_login", login)
    return sent


@pytest.mark.slow
async def test_red_d_a_slow_campaign_abort_leaves_the_jobs_cancel_its_own_time(world, monkeypatch):  # noqa: F811
    await _with_rows(world, 2)
    native = _running(world)
    sent = _slow(monkeypatch, abort_s=1.2, login_s=0.6)
    monkeypatch.setattr("hpc_bridge.stopping.STOP_PRE_S", 1.0)             # the ask's reads: what it took had starved the cancel
    st = await server._stop_endpoint(world.app, jobs="cancel", campaigns="cancel")
    assert sent and _cancelled(world, native), (st.status, st.notice)


def _small_budget(monkeypatch) -> float:
    """The stop's one budget, scaled down: 8 s, of which the steps after the swarms and campaigns keep 5.5 s."""
    for name, value in (("STOP_BUDGET_S", 8.0), ("STOP_JOBS_SHARE_S", 2.5), ("STOP_RELEASE_SHARE_S", 2.0),
                        ("STOP_AFTER_SHARE_S", 1.0)):
        monkeypatch.setattr(f"hpc_bridge.stopping.{name}", value)
    return 8.0


async def test_red_d2_campaigns_past_their_share_are_named_and_the_jobs_and_block_still_go(world, monkeypatch):  # noqa: F811
    c, _b = await _with_rows(world, 2)
    native = _running(world)
    budget = _small_budget(monkeypatch)
    sent = _slow(monkeypatch, abort_s=12.0)
    released: list[float] = []
    real_blocks = stopping._stop_endpoint_blocks

    async def blocks(a, **kw):
        released.append(time.monotonic())
        return await real_blocks(a, **kw)

    monkeypatch.setattr("hpc_bridge.stopping._stop_endpoint_blocks", blocks)
    t0 = time.monotonic()
    st = await server._stop_endpoint(world.app, jobs="cancel", campaigns="cancel")
    took = time.monotonic() - t0
    assert took < budget + 2.0, f"the stop took {took:.1f} s of its {budget:g} s"
    assert sent and _cancelled(world, native) and released, (st.status, st.notice)   # the jobs' share, the release's
    assert st.status != "down" and st.spend_stopped is False, st
    assert c.campaign_id in st.notice and f"cancel('{c.campaign_id}', 'abort')" in st.notice, st.notice
    assert "Not ended" in st.notice and f"Aborted, as asked: {c.campaign_id}" not in st.notice, st.notice


async def test_red_d3_a_swarm_past_its_share_is_named_not_ended(world, monkeypatch):  # noqa: F811
    app = world.app
    sid = _a_swarm(app, CAMP_EID)
    budget = _small_budget(monkeypatch)

    async def hung(a, s, why):
        await asyncio.sleep(12.0)
        return ""

    monkeypatch.setattr(swarm_sched, "end_job", hung)
    t0 = time.monotonic()
    st = await server._stop_endpoint(app, swarms="cancel", agent=Agent(id="coord"))
    took = time.monotonic() - t0
    assert took < budget + 2.0, f"the stop took {took:.1f} s of its {budget:g} s"
    assert st.status != "down" and st.spend_stopped is False and sid in st.notice, st
    assert "Not ended" in st.notice and f'cancel("{sid}")' in st.notice, st.notice


@pytest.mark.slow
async def test_red_d6_the_release_takes_only_what_is_left_of_the_stops_budget(world, node_jobs, monkeypatch):  # noqa: F811
    native = await _block(world)
    world.sched.knob(cancel_lag=10**6)                        # cancelled, and listed on: a release waits as long as it may
    budget = _small_budget(monkeypatch)
    assert budget + 2.0 < counterpart_driver.RELEASE_S        # its own bound is not the one that ends it here
    t0 = time.monotonic()
    st = await server._stop_endpoint(world.app)
    took = time.monotonic() - t0
    assert took < budget + 2.0, f"the stop took {took:.1f} s of its {budget:g} s"
    assert _cancels(world) == [native] and st.status == "draining" and st.spend_stopped is not True, st
    assert native in st.notice, st.notice                     # still listed: never `down`, and named


async def test_red_d7_a_cancel_that_did_not_finish_in_its_share_is_named_and_never_stopped(world, monkeypatch):  # noqa: F811
    _running(world)
    monkeypatch.setattr("hpc_bridge.stopping.STOP_PRE_S", 2.0)
    monkeypatch.setattr("hpc_bridge.stopping.STOP_JOBS_S", 2.0, raising=False)

    async def hung(app, rows):
        await asyncio.sleep(12.0)
        return sched_jobs.StopCancel(rows=rows)

    monkeypatch.setattr(sched_jobs, "cancel_for_stop", hung)
    st = await server._stop_endpoint(world.app, jobs="cancel")
    assert st.status == "draining" and st.spend_stopped is False and [j.job_id for j in st.jobs] == [JID], st
    assert "Not confirmed ended" in st.notice and f"cancel('{JID}', 'abort')" in st.notice, st.notice


def test_red_d4_the_shares_fit_one_client_tool_call():
    later = server.STOP_JOBS_SHARE_S + server.STOP_RELEASE_SHARE_S + server.STOP_AFTER_SHARE_S
    assert server.STOP_PRE_S + later < server.STOP_BUDGET_S < 300.0, later


@pytest.mark.parametrize("answer, said", [("cancel", "Aborted, as asked: "), ("keep", "Paused first")])
async def test_red_d5_a_stop_whose_release_refused_still_says_what_it_did_to_its_campaigns(world, monkeypatch,  # noqa: F811
                                                                                         answer, said):
    """Found beside D: the campaigns are aborted (or paused) before the release; a release that then refused (our work
    on the block) said nothing of them."""
    c, _b = await _with_rows(world, 2)

    async def busy(a, **kw):
        return server.EndpointStatus(status="up", block_state="warm", endpoint_id=a.state.endpoint_id,
                                     spend_stopped=False, notice="can't stop yet: a command of ours is running.")

    monkeypatch.setattr("hpc_bridge.stopping._stop_endpoint_blocks", busy)
    st = await server._stop_endpoint(world.app, campaigns=answer)
    assert st.status == "up" and f"{said}" in st.notice and c.campaign_id in st.notice, st.notice


# ---- E. a refusal names a block that bills on the endpoint, whoever's it is ---------------------------------------

@pytest.mark.slow
async def test_red_e_a_refusal_names_an_earlier_servers_block_on_the_endpoint(world, node_jobs):  # noqa: F811
    native = await _block(world)                              # its server is gone, and the job runs on
    w2 = _later(world)
    w2.app.state.endpoint_id = CAMP_EID                       # a later server, connected to the same endpoint
    await earlier.refresh(w2.app, CAMP_EID, commands._login_runner(w2.app))
    assert sched_jobs.session_block(w2.app, CAMP_EID) == {"block_state": "warm", "block_job_id": native}
    st = sched_jobs.cancel_refused(w2.app, sched_jobs.StopCancel(rows=[], failed={"job-x": "x"}, error="x"), eid=CAMP_EID)
    assert (st.block_state, st.block_job_id) == ("warm", native), st


def test_red_e2_a_refusal_names_the_block_a_rebind_left_on_the_endpoint_it_asked_about(world):  # noqa: F811
    app = world.app
    app.ssh_left[CAMP_EID] = SshLeft(up=True, job="777")      # the re-bind left the block up, idling out
    app.state.endpoint_id = OTHER
    assert sched_jobs.session_block(app, CAMP_EID) == {"block_state": "warm", "block_job_id": "777"}


# ---- F. a re-bind mid swarm loop: the swarm never reached is named ----------------------------------------------

async def test_red_f_a_rebind_mid_swarm_loop_names_the_swarm_it_never_ended(world, monkeypatch):  # noqa: F811
    app = world.app
    sids = [_a_swarm(app, CAMP_EID), _a_swarm(app, CAMP_EID, sid="swm-feedfacefeed")]
    ended: list[str] = []

    async def until_gone(a, sid, why):
        ended.append(sid)
        Ledger.open().update_swarm(sid, state="closed", closed_at=time.time())
        a.state.endpoint_id = OTHER                           # a connect_facility re-binds meanwhile
        return True

    monkeypatch.setattr(swarm_sched, "until_gone", until_gone)
    claimed = _claims(monkeypatch)
    st = await server._teardown_endpoint(app, swarms="cancel", agent=Agent(id="coord"))
    left = [s for s in sids if s not in ended]
    assert claimed == [] and len(ended) == 1 and "TEARDOWN NOT DONE" in st.notice, (claimed, ended, st.notice)
    assert f"Not ended: swarm(s) {left[0]}" in st.notice and left[0] in [x.swarm_id for x in st.swarms], st


# ---- G. a refused teardown names the jobs its cancel went to as not yet confirmed gone -------------------------------

async def test_red_g_a_refused_teardown_lists_the_jobs_its_cancel_only_went_to(world, monkeypatch):  # noqa: F811
    app = world.app
    a, b = _running(world), _running(world, JID2)
    _answers(monkeypatch, f"HPCB_CAN_RC=1\nHPCB_CAN_SAID scancel: error: Kill job error on job id {a}: Access/permission "
                          "denied\nHPCB_CANCEL_END\n")
    _claims(monkeypatch)
    st = await server._teardown_endpoint(app, jobs="cancel")
    assert "TEARDOWN NOT DONE" in st.notice and "Jobs-mode job(s) cancelled" not in st.notice, st.notice
    assert f"The cancel went to (not yet confirmed gone): {b} ({JID2})" in st.notice, st.notice
    assert sorted(j.job_id for j in st.jobs) == sorted([JID, JID2]), st
