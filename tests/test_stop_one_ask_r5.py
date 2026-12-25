"""Review round 5 of the one ask (feat/stop-one-ask at d991a88): the reviewer's probes, as tests. Both bugs are in a
stop with nothing bound, in the setup round 4 bounded.

A. The recorded endpoints' setups ran one after another under one shared bound: one slow endpoint (another machine's
   record, whose read of the scheduler is slow) used it up, and every later one got none — this machine's earlier
   block was never released, on any call. Side by side, a setup that raises is named too, as a stop that raises is:
   never a tool error that leaves the others unsaid.
B. Past the bound (the session's lock held, or an endpoint's setup slow), every record was named as an earlier
   session's, "not reachable from here", with how to release it — a block that another session still running holds,
   or another machine's, included: a stop never releases those, and says whose they are.

C. A pin the reviewer's mutants showed missing: the swarms of a stop with nothing bound keep the budget after its setup.
   (The others were of a keep scope and of the endpoint handoff's cancel, both gone.)

Each test named red fails on d991a88; a pin holds there and fails under the change it names."""
from __future__ import annotations

import asyncio
import shutil
import time

import pytest

from hpc_bridge import commands, earlier, server
from hpc_bridge.ledger import Ledger
from tests.support.node_block import node_jobs  # noqa: F401 - the fixture
from tests.test_campaign_phase3a import EID as CAMP_EID
from tests.test_campaign_phase3a import world  # noqa: F401 - the fixture
from tests.test_stop_kinds import OTHER_REC, _a_second_block, _block, _cancels, _later, _on_record
from tests.test_stop_one_ask_r4 import _cold

_BASH = shutil.which("bash")
pytestmark = [pytest.mark.skipif(_BASH is None, reason="needs bash"), pytest.mark.slow]
_THEIRS = dict(session="other-machine", owner_host="linux-box", owner_pid=4321, owner_start=None, owner_ns="ns:[999]",
               owner_machine="m-other")


def _theirs(eid: str) -> None:
    """The one block on record on `eid` is another machine's server's, which shares the state directory."""
    led = Ledger.open()
    [r] = led.open_blocks(eid)
    terms = {k: r[k] for k in ("facility", "entry", "scheduler", "uec_hash", "partition", "account", "walltime_s", "nodes",
                               "row")}
    led.record_block(eid, r["request"], mep=False, now=float(r["confirmed_at"]), **terms, **_THEIRS)
    assert led.open_blocks(eid)[0]["job"] == r["job"]


def _whose(app) -> set[str]:
    return set(earlier._to_stop(app)[1].values())


def _slow_login(monkeypatch, seconds: float, *, eid: str) -> None:
    """The login node of the endpoint `eid` takes `seconds` for each command."""
    real = commands._run_shell

    async def run(a, *args, **kw):
        if a.state.endpoint_id == eid:
            await asyncio.sleep(seconds)
        return await real(a, *args, **kw)

    monkeypatch.setattr(commands, "_run_shell", run)


# ---- A. one endpoint's slow setup never takes another's time --------------------------------------------------------

async def test_red_a_one_slow_endpoints_setup_never_leaves_anothers_block_billing(world, node_jobs, monkeypatch):  # noqa: F811
    monkeypatch.setattr("hpc_bridge.stopping.STOP_COLD_SETUP_S", 1.5, raising=False)
    theirs = await _block(world)
    w2, ours = await _a_second_block(world)           # an earlier server's of this machine, billing
    _theirs(CAMP_EID)                                 # older: the first one set up, one by one
    w3 = _later(w2)
    assert _whose(w3.app) == {"elsewhere", "earlier"}
    _slow_login(monkeypatch, 30.0, eid=CAMP_EID)      # the other machine's login node is slow
    t0 = time.monotonic()
    st = await server._stop_endpoint(w3.app)
    took = time.monotonic() - t0
    assert _cancels(w3) == [ours] and _on_record(OTHER_REC) == [], (st.status, st.notice)
    assert took < 1.5 + 6.0, f"the stop took {took:.1f} s past a 1.5 s setup bound"
    assert st.status == "draining" and st.spend_stopped is not True and theirs in st.notice, st
    assert "another machine (linux-box)" in st.notice, st.notice
    assert w3.sched.job(theirs)["state"] == "RUNNING" and len(_on_record(CAMP_EID)) == 1


async def test_red_a_a_setup_that_raises_is_named_and_the_other_endpoints_are_stopped(world, node_jobs, monkeypatch):  # noqa: F811
    first = await _block(world)
    w2, second = await _a_second_block(world)         # an earlier server's block on a second endpoint
    w3 = _later(w2)
    assert _whose(w3.app) == {"earlier"}
    real = earlier._scratch

    def scratch(app, fac, eid, *a, **kw):
        if eid == CAMP_EID:
            raise RuntimeError("boom")
        return real(app, fac, eid, *a, **kw)

    monkeypatch.setattr(earlier, "_scratch", scratch)
    st = await server._stop_endpoint(w3.app)
    assert _cancels(w3) == [second] and _on_record(OTHER_REC) == [], (st.status, st.notice)
    assert st.status == "draining" and st.spend_stopped is not True and first in st.notice, st
    assert "not reachable from here: reaching it failed (RuntimeError: boom)" in st.notice, st.notice


# ---- B. past the setup's bound, a block another server holds is named as that server's ------------------------------

async def _held_world(w, kind: str):
    """A block held by another server: one of this machine that still runs (`live`), or another machine's (`elsewhere`).
    Returns the new server's world and the job."""
    native = await _block(w)
    if kind == "elsewhere":
        _theirs(CAMP_EID)
    w2 = _later(w, first_runs=kind == "live")
    assert _whose(w2.app) == {kind}
    return w2, native


def _named_as_held(st, native: str, kind: str) -> None:
    assert st.status == "draining" and st.spend_stopped is not True and native in st.notice, st
    whose = ("belongs to another hpc-bridge session that is still running" if kind == "live" else
             "was started by an hpc-bridge server on another machine (linux-box)")
    assert whose in st.notice, st.notice
    assert "an earlier hpc-bridge session started" not in st.notice, st.notice
    assert "then stop_endpoint, releases it" not in st.notice, st.notice
    # another machine's: the user's cancel
    assert (f"`scancel {native}`" in st.notice) is (kind == "elsewhere"), st.notice


@pytest.mark.parametrize("kind", ["live", "elsewhere"])
async def test_red_b_the_lock_held_past_the_setup_names_another_servers_block_as_that_servers(
        world, node_jobs, monkeypatch, kind):  # noqa: F811
    monkeypatch.setattr("hpc_bridge.stopping.STOP_COLD_SETUP_S", 1.0, raising=False)
    w2, native = await _held_world(world, kind)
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
    _named_as_held(st, native, kind)
    assert len(w2.sched.calls()) == before, w2.sched.calls()[before:]      # neither read nor cancelled


@pytest.mark.parametrize("kind", ["live", "elsewhere"])
async def test_red_b_a_slow_setup_names_another_servers_block_as_that_servers(world, node_jobs, monkeypatch, kind):  # noqa: F811
    monkeypatch.setattr("hpc_bridge.stopping.STOP_COLD_SETUP_S", 1.5, raising=False)
    w2, native = await _held_world(world, kind)
    if kind == "live":                                # its facility is slow to build
        real_facility = earlier._facility

        async def slow_facility(*a, **kw):
            await asyncio.sleep(30.0)
            return await real_facility(*a, **kw)

        monkeypatch.setattr(earlier, "_facility", slow_facility)
    else:                                             # the read of another machine's record is slow
        _slow_login(monkeypatch, 30.0, eid=CAMP_EID)
    t0 = time.monotonic()
    st = await server._stop_endpoint(w2.app)
    took = time.monotonic() - t0
    assert took < 1.5 + 6.0, f"the stop took {took:.1f} s past a 1.5 s setup bound"
    _named_as_held(st, native, kind)
    assert _cancels(w2) == [] and len(_on_record(CAMP_EID)) == 1, _cancels(w2)


# ---- C. a pin ------------------------------------------------------------------------------------------------------

async def test_pin_c_a_cold_stops_swarms_keep_the_budget_after_its_setup(world, node_jobs, monkeypatch):  # noqa: F811
    """Holds on d991a88; fails if the swarms of a stop with nothing bound lost the setup's time from their deadline
    (M37: the stop's budget counted from its start, as round 4 found the endpoints' had been)."""
    w2, _block_job, _job = await _cold(world, monkeypatch, setup_s=0.0)
    real, seen = server._swarms_for_stop, []

    async def spy(*a, **kw):
        seen.append(kw["deadline"])
        return await real(*a, **kw)

    monkeypatch.setattr("hpc_bridge.stopping._swarms_for_stop", spy)
    t0 = time.monotonic()
    st = await server._stop_endpoint(w2.app, jobs="cancel")
    assert st.status != "needs_confirmation" and seen, (st.status, st.notice)
    assert seen[-1] - t0 >= server.STOP_COLD_SETUP_S + server.STOP_BUDGET_S - 1.0, seen[-1] - t0
    assert server.STOP_COLD_SETUP_S + server.STOP_BUDGET_S < 300.0
