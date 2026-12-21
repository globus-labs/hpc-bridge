"""Review round 5 of the one ask (feat/stop-one-ask at d991a88): the reviewer's probes, as tests. Both bugs are in a
stop with nothing bound, in the setup round 4 bounded.

A. The recorded endpoints' setups ran one after another under one shared bound: one slow endpoint (another machine's
   record, whose read of the scheduler is slow) used it up, and every later one got none — this machine's earlier
   block was never released, on any call. Side by side, a setup that raises is named too, as a stop that raises is:
   never a tool error that leaves the others unsaid.
B. Past the bound (the session's lock held, or an endpoint's setup slow), every record was named as an earlier
   session's, "not reachable from here", with how to release it — a block that another session still running holds,
   or another machine's, included: a stop never releases those, and says whose they are.

C. Three pins the reviewer's mutants showed missing: the stop's own confirmed release ends a handoff whose own cancel
   failed; a keep that tells nothing apart releases nothing; the swarms of a stop with nothing bound keep the budget
   after its setup.

Each test named red fails on d991a88; a pin holds there and fails under the change it names."""
from __future__ import annotations

import asyncio
import shutil
import time

import pytest

from hpc_bridge import earlier, handoff, scheduler_ops, server
from hpc_bridge.ledger import Ledger
from tests.test_campaign_phase3a import EID as CAMP_EID
from tests.test_campaign_phase3a import world  # noqa: F401 - `world`: the fixture
from tests.test_restart_block_record import EID, _server, _session_1, _Slurm
from tests.test_stop_kinds import HID, _a_handoff
from tests.test_stop_kinds import _login as kinds_login
from tests.test_stop_one_ask_r4 import _FAILED, _cold, _releases, _session_block

_BASH = shutil.which("bash")
pytestmark = pytest.mark.skipif(_BASH is None, reason="needs bash")
ELSE = "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee"   # another machine's endpoint, sharing the state directory
_THEIRS = dict(session="other-machine", owner_host="linux-box", owner_pid=4321, owner_start=None, owner_ns="ns:[999]",
               owner_machine="m-other")


def _released_on(sent: list[str], eid: str) -> int:
    return sum(1 for c in sent if eid in c and "released" in c)


def _whose(app) -> set[str]:
    return set(earlier._to_stop(app)[1].values())


# ---- A. one endpoint's slow setup never takes another's time --------------------------------------------------------

@pytest.mark.slow
async def test_red_a_one_slow_endpoints_setup_never_leaves_anothers_block_billing(monkeypatch):
    monkeypatch.setattr(server, "STOP_COLD_SETUP_S", 1.5, raising=False)
    fac = _Slurm()
    await _session_1(monkeypatch, fac)                # an earlier server of this machine: block 40 on EID, billing
    led = Ledger.open()
    r = led.open_blocks(EID)[0]
    led.record_block(ELSE, "991", facility=r["facility"], entry=r["entry"], mep=False, scheduler="slurm",
                     uec_hash=r["uec_hash"], partition=None, account=None, walltime_s=3600.0,
                     now=float(r["confirmed_at"]) - 60, **_THEIRS)   # older: the first one set up, one by one
    led.block_up(ELSE, "991", "77")
    s2 = _server(monkeypatch, fac, bound=False)
    sent = kinds_login(monkeypatch)
    real = server._run_shell

    async def run(a, command, *args, **kw):
        if ELSE in command:                           # the other machine's login node is slow
            await asyncio.sleep(5.0)
        return await real(a, command, *args, **kw)

    monkeypatch.setattr(server, "_run_shell", run)
    t0 = time.monotonic()
    st = await server._stop_endpoint(s2)
    took = time.monotonic() - t0
    assert _released_on(sent, EID) == 1 and Ledger.open().open_blocks(EID) == [], (st.status, st.notice)
    assert took < 1.5 + 3.0, f"the stop took {took:.1f} s past a 1.5 s setup bound"
    assert st.status == "draining" and st.spend_stopped is not True and "77" in st.notice, st
    assert "another machine (linux-box)" in st.notice, st.notice


async def test_red_a_a_setup_that_raises_is_named_and_the_other_endpoints_are_stopped(monkeypatch):
    fac = _Slurm()
    await _session_1(monkeypatch, fac)
    led = Ledger.open()
    r = led.open_blocks(EID)[0]
    led.record_block(ELSE, "991", facility=r["facility"], entry=r["entry"], mep=False, scheduler="slurm",
                     uec_hash=r["uec_hash"], partition=None, account=None, walltime_s=3600.0, session=r["session"],
                     owner_host=r["owner_host"], owner_pid=r["owner_pid"], owner_start=r["owner_start"],
                     owner_ns=r["owner_ns"], owner_machine=r["owner_machine"], now=float(r["confirmed_at"]) - 60)
    led.block_up(ELSE, "991", "77")                   # the same earlier server's block on a second endpoint
    s2 = _server(monkeypatch, fac, bound=False)
    assert _whose(s2) == {"earlier"}
    sent = kinds_login(monkeypatch)
    real = earlier._scratch

    def scratch(app, fac, eid, *a, **kw):
        if eid == ELSE:
            raise RuntimeError("boom")
        return real(app, fac, eid, *a, **kw)

    monkeypatch.setattr(earlier, "_scratch", scratch)
    st = await server._stop_endpoint(s2)
    assert _released_on(sent, EID) == 1 and Ledger.open().open_blocks(EID) == [], (st.status, st.notice)
    assert st.status == "draining" and st.spend_stopped is not True and "77" in st.notice, st
    assert "not reachable from here: reaching it failed (RuntimeError: boom)" in st.notice, st.notice


# ---- B. past the setup's bound, a block another server holds is named as that server's ------------------------------

async def _held_world(monkeypatch, kind: str):
    """Block 40 on EID, held by another server: one of this machine that still runs (`live`), or another machine's
    (`elsewhere`). Returns the new server and what was sent."""
    fac = _Slurm()
    await _session_1(monkeypatch, fac)
    if kind == "elsewhere":
        led = Ledger.open()
        r = led.open_blocks(EID)[0]
        led.record_block(EID, r["request"], facility=r["facility"], entry=r["entry"], mep=False, scheduler="slurm",
                         uec_hash=r["uec_hash"], partition=None, account=None, walltime_s=3600.0, **_THEIRS)
    s2 = _server(monkeypatch, fac, bound=False, earlier_dead=kind != "live")
    assert _whose(s2) == {kind}
    return s2, kinds_login(monkeypatch)


def _named_as_held(st, kind: str) -> None:
    assert st.status == "draining" and st.spend_stopped is not True and "40" in st.notice, st
    whose = ("belongs to another hpc-bridge session that is still running" if kind == "live" else
             "was started by an hpc-bridge server on another machine (linux-box)")
    assert whose in st.notice, st.notice
    assert "an earlier hpc-bridge session started" not in st.notice, st.notice
    assert "then stop_endpoint, releases it" not in st.notice, st.notice
    assert ("`scancel 40`" in st.notice) is (kind == "elsewhere"), st.notice   # another machine's: the user's cancel


@pytest.mark.slow
@pytest.mark.parametrize("kind", ["live", "elsewhere"])
async def test_red_b_the_lock_held_past_the_setup_names_another_servers_block_as_that_servers(monkeypatch, kind):
    monkeypatch.setattr(server, "STOP_COLD_SETUP_S", 1.0, raising=False)
    s2, sent = await _held_world(monkeypatch, kind)
    held = asyncio.Event()

    async def hold():
        async with s2.lock:
            held.set()
            await asyncio.sleep(10.0)

    task = asyncio.create_task(hold())
    await held.wait()
    try:
        t0 = time.monotonic()
        st = await server._stop_endpoint(s2)
        took = time.monotonic() - t0
    finally:
        task.cancel()
    assert took < 4.0, f"the stop waited {took:.1f} s for the session's lock"
    _named_as_held(st, kind)
    assert not any("squeue" in c or "scancel" in c for c in sent), sent


@pytest.mark.slow
@pytest.mark.parametrize("kind", ["live", "elsewhere"])
async def test_red_b_a_slow_setup_names_another_servers_block_as_that_servers(monkeypatch, kind):
    monkeypatch.setattr(server, "STOP_COLD_SETUP_S", 1.5, raising=False)
    s2, sent = await _held_world(monkeypatch, kind)
    if kind == "live":                                # its facility is slow to build
        real_facility = earlier._facility

        async def slow_facility(*a, **kw):
            await asyncio.sleep(5.0)
            return await real_facility(*a, **kw)

        monkeypatch.setattr(earlier, "_facility", slow_facility)
    else:                                             # the read of another machine's record is slow
        real = server._run_shell

        async def run(a, command, *args, **kw):
            if "HPCB_ERR" in command:
                await asyncio.sleep(5.0)
            return await real(a, command, *args, **kw)

        monkeypatch.setattr(server, "_run_shell", run)
    t0 = time.monotonic()
    st = await server._stop_endpoint(s2)
    took = time.monotonic() - t0
    assert took < 1.5 + 3.0, f"the stop took {took:.1f} s past a 1.5 s setup bound"
    _named_as_held(st, kind)
    assert _released_on(sent, EID) == 0, sent


# ---- C. pins ------------------------------------------------------------------------------------------------------

async def test_pin_c_the_stops_confirmed_release_ends_a_handoff_whose_own_cancel_failed(world, monkeypatch):  # noqa: F811
    """Holds on d991a88; fails if only the handoff's own release could end it (M27): the stop's release, confirmed,
    spared nothing of the consumer's."""
    app = world.app
    hid = _a_handoff(CAMP_EID)
    _releases(monkeypatch, main="released none", scoped=_FAILED)
    st = await server._stop_endpoint(app, handoffs="cancel")
    assert f"Ended, as asked: {hid}" in st.notice and "NOT confirmed cancelled" not in st.notice, st.notice
    assert f"is still listed was not confirmed ({_FAILED})" in st.notice, st.notice
    assert st.status == "draining" and st.spend_stopped is not True, st
    again = await server._stop_endpoint(app)          # ended: the next stop asks nothing about it
    assert again.status != "needs_confirmation" and again.handoffs == [], again


async def test_pin_c_a_keep_that_tells_nothing_apart_releases_nothing(world, monkeypatch):  # noqa: F811
    """Holds on d991a88; fails if a kept handoff the stop has neither a user endpoint id nor a block request for let
    the release go unscoped (M28): it would cancel the very pool it keeps."""
    monkeypatch.setenv("HPC_BRIDGE_RELEASE_BACKOFF_S", "0")  # no real sleeps in the retry loop
    app = world.app
    sess_job, sproc = _session_block(world)
    _a_handoff(CAMP_EID)
    rec = handoff.load_record((handoff.handoffs_dir() / f"{HID}.json").read_text())
    rec.endpoint.uep_id_seen = None
    rec.user_endpoint_config.pop("hpcb_block")
    handoff._write(rec)
    try:
        cmd = scheduler_ops._release_cmd("slurm", CAMP_EID, keep=((), ()))
        assert cmd == f'echo "{scheduler_ops.SCOPE_UNTOLD}"', cmd
        st = await server._stop_endpoint(app, handoffs="keep")
        assert world.sched.job(sess_job)["state"] == "RUNNING", (st.status, st.notice)
        assert st.status == "draining" and st.spend_stopped is not True, st
        assert "nothing was released" in st.notice and HID in st.notice, st.notice
    finally:
        sproc.kill()


async def test_pin_c_a_cold_stops_swarms_keep_the_budget_after_its_setup(monkeypatch):
    """Holds on d991a88; fails if the swarms of a stop with nothing bound lost the setup's time from their deadline
    (M37: the stop's budget counted from its start, as round 4 found the endpoints' had been)."""
    s2, _sent = await _cold(monkeypatch, setup_s=0.0)
    real, seen = server._swarms_for_stop, []

    async def spy(*a, **kw):
        seen.append(kw["deadline"])
        return await real(*a, **kw)

    monkeypatch.setattr(server, "_swarms_for_stop", spy)
    t0 = time.monotonic()
    st = await server._stop_endpoint(s2, jobs="cancel")
    assert st.status != "needs_confirmation" and seen, (st.status, st.notice)
    assert seen[-1] - t0 >= server.STOP_COLD_SETUP_S + server.STOP_BUDGET_S - 1.0, seen[-1] - t0
    assert server.STOP_COLD_SETUP_S + server.STOP_BUDGET_S < 300.0
