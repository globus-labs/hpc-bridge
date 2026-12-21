"""Review round 4 of the one ask (feat/stop-one-ask at f0e2deb): the reviewer's probes, as tests. The rule they all
break: a stop does what the user asked of what it asked about, within one budget that fits a client's tool call, and
says exactly what it did.

A. A kept campaign's scope was read in the time the swarms' ends and the campaigns' aborts share: one not read in time
   (a hung swarm qdel, on every call) was kept by its block request, the release found no user endpoint of it and
   refused, and the session's own block billed on — while the answer said each campaign's pool "was spared by the
   release", of a release that never went.
B. A handoff's cancel said "the consumer's blocks are cancelled", and ended its record (so no later stop asked), when
   neither the stop's release nor its own was confirmed; and its step had no share of the stop's budget.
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

from hpc_bridge import batch, earlier, scheduler_ops, server, swarm_sched, warmth
from hpc_bridge import jobs as jobmode
from hpc_bridge import pool as poolmode
from hpc_bridge.agents import Agent
from hpc_bridge.ledger import Ledger
from hpc_bridge.models import EndpointStatus, ShellOutcome
from tests.test_campaign_phase3a import EID as CAMP_EID
from tests.test_campaign_phase3a import _job, _opened, _uep, _with_rows, world  # noqa: F401 - `world`: the fixture
from tests.test_restart_block_record import EID, _connect, _listing, _server, _session_1, _Slurm
from tests.test_stop_kinds import JID, _a_handoff, _a_job, _a_swarm, _an_envelope
from tests.test_stop_kinds import _login as kinds_login
from tests.test_stop_one_ask_r2 import JID2, OTHER, _running

_BASH = shutil.which("bash")
pytestmark = pytest.mark.skipif(_BASH is None, reason="needs bash")
_FAILED = "release failed: squeue could not be read"


def _small_budget(monkeypatch) -> float:
    """The stop's one budget, scaled down: 8 s, of which the steps after the swarms and campaigns keep 6.5 s."""
    for name, value in (("STOP_BUDGET_S", 8.0), ("STOP_JOBS_SHARE_S", 2.5), ("STOP_RELEASE_SHARE_S", 2.0),
                        ("STOP_AFTER_SHARE_S", 1.0), ("STOP_HANDOFF_SHARE_S", 1.0)):
        monkeypatch.setattr(server, name, value, raising=False)
    return 8.0


def _session_block(w) -> tuple[str, object]:
    """The session's own block, confirmed and up: its user endpoint (block request 777) and its job."""
    rt = warmth._shape_runtime(w.app, "compute")
    rt.spend_confirmed = True
    rt.user_endpoint_config["hpcb_block"] = 777
    uep, proc = _uep(w.home, 777)
    return _job(w.sched, w.home, uep), proc


def _releases(monkeypatch, *, main: str = _FAILED, scoped: str | None = None) -> list[str]:
    """Every release over the login channel answers `main` — a scoped one of a handoff's own user endpoint (`only`)
    answers `scoped` when given. Returns the scoped ones sent."""
    real = server._run_shell
    only: list[str] = []
    monkeypatch.setenv("HPC_BRIDGE_RELEASE_BACKOFF_S", "0")

    async def run(a, command, *args, **kw):
        if "released none" in command:
            if "if(k) print" in command:
                only.append(command)
                if scoped is not None:
                    return ShellOutcome(phase="complete", exit_code=0, stdout=scoped + "\n", block_state="warm")
            return ShellOutcome(phase="complete", exit_code=0, stdout=main + "\n", block_state="warm")
        return await real(a, command, *args, **kw)

    monkeypatch.setattr(server, "_run_shell", run)
    return only


# ---- A. a kept campaign never makes the release refuse, and a release that did not go spares nothing --------------

@pytest.mark.slow
async def test_red_a_a_hung_swarm_end_never_leaves_the_sessions_block_billing(world, monkeypatch):  # noqa: F811
    app = world.app
    sess_job, sproc = _session_block(world)
    c = (await _opened(app)).campaign               # kept, and no user endpoint of its own ever started
    sid = _a_swarm(app, CAMP_EID)
    budget = _small_budget(monkeypatch)

    async def hung(a, s, why):
        await asyncio.sleep(12.0)
        return ""

    monkeypatch.setattr(swarm_sched, "end_job", hung)
    try:
        t0 = time.monotonic()
        st = await server._stop_endpoint(app, swarms="cancel", campaigns="keep", agent=Agent(id="coord"))
        took = time.monotonic() - t0
        assert world.sched.job(sess_job)["state"] == "CANCELLED", (st.status, st.notice)
        assert took < budget + 2.0, f"the stop took {took:.1f} s of its {budget:g} s"
        assert c.campaign_id in st.notice and f"Not ended: swarm(s) {sid}" in st.notice, st.notice
    finally:
        sproc.kill()


async def test_red_a_a_keep_scope_that_finds_no_user_endpoint_spares_nothing(world):  # noqa: F811
    sess_job, sproc = _session_block(world)
    try:
        cmd = scheduler_ops._release_cmd("slurm", CAMP_EID, keep=((), (4242,)))   # no user endpoint names 4242
        said = (await poolmode._login(world.app, cmd)).strip().splitlines()[-1]
        assert said == f"released {sess_job}", said
        assert world.sched.job(sess_job)["state"] == "CANCELLED"
    finally:
        sproc.kill()


@pytest.mark.slow
async def test_pin_a_a_kept_campaigns_pool_is_spared_whether_or_not_it_was_read(world, monkeypatch):  # noqa: F811
    """Holds on f0e2deb (its read times out, and the block request keeps the pool); fails if a campaign not read
    spared nothing — the reviewer's first remedy, which would cancel a running pool the user kept."""
    c, _b = await _with_rows(world, 4)
    uep, proc = _uep(world.home, c.token)
    pool_job = _job(world.sched, world.home, uep)
    sess_job, sproc = _session_block(world)
    _small_budget(monkeypatch)

    async def unread(a, camp):
        await asyncio.sleep(12.0)

    monkeypatch.setattr(poolmode, "_listing", unread)
    try:
        st = await server._stop_endpoint(world.app, campaigns="keep")
        assert world.sched.job(pool_job)["state"] == "RUNNING" and proc.poll() is None, (st.status, st.notice)
        assert world.sched.job(sess_job)["state"] == "CANCELLED", (st.status, st.notice)
    finally:
        proc.kill()
        sproc.kill()


@pytest.mark.slow
@pytest.mark.parametrize("kind", ["campaigns", "handoffs"])
async def test_red_a_a_release_that_did_not_go_never_says_what_it_kept_was_spared_by_it(world, monkeypatch,  # noqa: F811
                                                                                        kind):
    if kind == "campaigns":
        c, _b = await _with_rows(world, 2)
        name = c.campaign_id
    else:
        name = _a_handoff(CAMP_EID)
    _releases(monkeypatch)
    st = await server._stop_endpoint(world.app, **{kind: "keep"})
    assert st.status == "draining" and st.spend_stopped is not True and name in st.notice, st
    assert "spared by the release" not in st.notice and "squeue could not be read" in st.notice, st.notice


# ---- B. a handoff is ended only on a release that was confirmed --------------------------------------------------

async def test_red_b_a_handoff_cancel_no_release_confirmed_is_not_said_ended_and_is_asked_again(world, monkeypatch):  # noqa: F811
    app = world.app
    hid = _a_handoff(CAMP_EID)
    _releases(monkeypatch)                          # the stop's release and the handoff's own: neither confirmed
    st = await server._stop_endpoint(app, handoffs="cancel")
    assert st.status == "draining" and st.spend_stopped is not True and hid in st.notice, st
    assert "blocks are cancelled" not in st.notice and "NOT confirmed cancelled" in st.notice, st.notice
    again = await server._stop_endpoint(app)        # still live: the next stop asks about it
    assert again.status == "needs_confirmation" and [h.handoff_id for h in again.handoffs] == [hid], again


async def test_pin_b_the_handoffs_own_release_confirmed_ends_it(world, monkeypatch):  # noqa: F811
    """Holds on f0e2deb; fails if only the stop's own release could confirm the consumer's blocks cancelled."""
    app = world.app
    hid = _a_handoff(CAMP_EID)
    _releases(monkeypatch, scoped="released none")
    st = await server._stop_endpoint(app, handoffs="cancel")
    assert f"Ended, as asked: {hid}" in st.notice and "blocks are cancelled" in st.notice, st.notice
    again = await server._stop_endpoint(app)
    assert again.status != "needs_confirmation" and again.handoffs == [], again


@pytest.mark.slow
async def test_red_b_the_handoffs_step_keeps_its_share_of_the_budget(world, monkeypatch):  # noqa: F811
    app = world.app
    hid = _a_handoff(CAMP_EID)
    budget = _small_budget(monkeypatch)
    only = _releases(monkeypatch, main="released none", scoped="released none")

    async def slow_read(*a, **kw):                  # the read after the release takes all the time it is given
        await asyncio.sleep(12.0)

    monkeypatch.setattr(jobmode, "after_stop", slow_read)
    t0 = time.monotonic()
    st = await server._stop_endpoint(app, handoffs="cancel")
    took = time.monotonic() - t0
    assert took < budget + 2.0, f"the stop took {took:.1f} s of its {budget:g} s"
    assert only, f"the handoff's own release was never sent: {st.notice}"
    assert hid in st.notice, st.notice


# ---- C. a stop with nothing bound: its budget starts after its setup, which is bounded ------------------------------

async def _cold(monkeypatch, *, setup_s: float, slow_s: float = 0.0):
    """A stop with nothing bound, an earlier server's block (job 40) and its Jobs-mode job 4242 on record; each
    recorded endpoint's setup takes `setup_s`, each login call `slow_s`. Returns the new server and what was sent."""
    fac = _Slurm()
    s1, _n = await _session_1(monkeypatch, fac)
    _a_job(s1, _an_envelope(s1, EID), "4242")
    s2 = _server(monkeypatch, fac, bound=False)
    sent = kinds_login(monkeypatch)
    real_run, real_target = server._run_shell, earlier._target

    async def slow_run(*a, **k):
        await asyncio.sleep(slow_s)
        return await real_run(*a, **k)

    async def slow_target(*a, **k):
        await asyncio.sleep(setup_s)
        return await real_target(*a, **k)

    monkeypatch.setattr(server, "_run_shell", slow_run)
    monkeypatch.setattr(earlier, "_target", slow_target)
    return s2, sent


@pytest.mark.slow
async def test_red_c_a_cold_stops_budget_starts_after_its_setup(monkeypatch):
    budget = _small_budget(monkeypatch)
    monkeypatch.setattr(server, "STOP_COLD_SETUP_S", 6.0, raising=False)
    s2, sent = await _cold(monkeypatch, setup_s=5.5, slow_s=0.6)
    t0 = time.monotonic()
    st = await server._stop_endpoint(s2, jobs="cancel")
    took = time.monotonic() - t0
    assert any("scancel" in c and "4242" in c for c in sent), (st.status, st.notice)
    assert took < 6.0 + budget + 2.0, f"the stop took {took:.1f} s"


@pytest.mark.slow
async def test_red_c_a_cold_stops_setup_is_bounded_and_what_it_did_not_reach_is_named(monkeypatch):
    monkeypatch.setattr(server, "STOP_COLD_SETUP_S", 1.0, raising=False)
    s2, sent = await _cold(monkeypatch, setup_s=30.0)
    t0 = time.monotonic()
    st = await server._stop_endpoint(s2, jobs="cancel")
    took = time.monotonic() - t0
    assert took < 6.0, f"the stop took {took:.1f} s past a 1 s setup bound"
    assert st.status == "draining" and st.spend_stopped is not True and EID in st.notice, st
    assert "not reachable from here" in st.notice and "40" in st.notice, st.notice
    assert not any("scancel" in c for c in sent), sent


@pytest.mark.slow
async def test_red_c_a_cold_stop_waits_for_the_sessions_lock_only_within_its_setup(monkeypatch):
    monkeypatch.setattr(server, "STOP_COLD_SETUP_S", 1.0, raising=False)
    s2, sent = await _cold(monkeypatch, setup_s=0.0)
    held = asyncio.Event()

    async def hold():
        async with s2.lock:
            held.set()
            await asyncio.sleep(30.0)

    task = asyncio.create_task(hold())
    await held.wait()
    try:
        t0 = time.monotonic()
        st = await server._stop_endpoint(s2)
        took = time.monotonic() - t0
    finally:
        task.cancel()
    assert took < 6.0, f"the stop waited {took:.1f} s for the session's lock"
    assert st.status == "draining" and st.spend_stopped is not True and "40" in st.notice, st
    assert not any("squeue" in c or "scancel" in c for c in sent), sent


def test_red_c_the_cold_setup_and_the_budget_fit_one_client_tool_call():
    assert server.STOP_COLD_SETUP_S + server.STOP_BUDGET_S < 300.0


# ---- D. a cancel cut short names every job of ours that can still bill ------------------------------------------

@pytest.mark.slow
async def test_red_d_a_cancel_cut_short_names_the_jobs_no_cancel_here_reaches(world, monkeypatch):  # noqa: F811
    app = world.app
    _running(world)
    other = Ledger.open().add_envelope("env-feedfacefeed", facility="elsewhere", account=None, unit="node-hours",
                                       cap=10.0, deadline=time.time() + 86400, approved_by=app.session_token,
                                       owner=batch.owner_of(app), endpoint_id=OTHER)
    _a_job(app, other, "777", jid=JID2)
    monkeypatch.setattr(server, "STOP_PRE_S", 2.0)
    monkeypatch.setattr(server, "STOP_JOBS_S", 2.0)

    async def hung(a, rows):
        await asyncio.sleep(12.0)

    monkeypatch.setattr(jobmode, "cancel_for_stop", hung)
    st = await server._stop_endpoint(app, jobs="cancel")
    assert sorted(j.job_id for j in st.jobs) == sorted([JID, JID2]) and st.spend_stopped is False, st
    assert f"cancel('{JID}', 'abort')" in st.notice and "connect_facility to elsewhere" in st.notice, st.notice


# ---- E. a refusal names a block of this session's or of a server that is gone, the same one each time --------------

async def test_red_e_a_refusal_never_names_another_live_sessions_block_as_this_ones(monkeypatch):
    fac = _Slurm()
    _s1, n = await _session_1(monkeypatch, fac)               # block job 40; its server still runs
    s2 = _server(monkeypatch, fac, earlier_dead=False)
    await _connect(s2, _listing(n=n))
    assert jobmode.session_block(s2, EID) == {"block_state": "cold", "block_job_id": None}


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
    picks = [jobmode.session_block(world.app, eid)["block_job_id"] for eid in worlds]
    assert picks[0] == picks[1] and picks[0] in ("41", "42") and picks[2] == "41", picks


# ---- F. a refused stop says what it did to each campaign ----------------------------------------------------------

@pytest.mark.slow
async def test_red_f_a_refused_stop_never_says_it_paused_a_campaign_already_aborting(world, monkeypatch):  # noqa: F811
    c, _b = await _with_rows(world, 2)
    Ledger.open().update_campaign(c.campaign_id, state="aborting")

    async def busy(a, **kw):
        return EndpointStatus(status="up", block_state="warm", endpoint_id=a.state.endpoint_id, spend_stopped=False,
                              notice="can't stop yet: a command of ours is running.")

    monkeypatch.setattr(server, "_stop_endpoint_blocks", busy)
    st = await server._stop_endpoint(world.app, campaigns="keep")
    assert st.status == "up" and c.campaign_id in st.notice and "aborting" in st.notice, st.notice
    assert "Paused first" not in st.notice, st.notice
