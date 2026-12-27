"""#178: a stop on a facility multi-user endpoint names the block it cannot cancel.

A facility MEP gives hpc-bridge no cancel channel, so a stop issues NO cancel: the block bills on until the facility's
idle-release or its walltime. The stop's notice leads with that, names the block's scheduler job (`block_job_id`,
resolved in the stop's locked step before the shape is dropped), the latest it can bill until as a clock time, and the
user's own command to end it (`scancel` / `qdel`); `spend_stopped` is never True there. A self-cancel (the block
scancelling itself) was rejected: the task stays outstanding until the manager notices, so parsl starts a replacement.

Drives a REAL MEPFacility through the real server paths, with a fake runner whose canary reports a scheduler job.
"""
import asyncio
import dataclasses
import shutil
import subprocess
import time

import pytest

from hpc_bridge import binding, ledger_session, server, warmth
from hpc_bridge import runner as runner_mod
from hpc_bridge.context import Block, LeftBlock
from hpc_bridge.facility.mep import MEPFacility
from hpc_bridge.notices import phrases
from hpc_bridge.notices.block import _allocating_notice
from hpc_bridge.notices.stop import _CHECKS_NAMED
from hpc_bridge.profile import Profile
from hpc_bridge.runner import STREAM_UNKNOWN, CanaryResult, GlobusRunner
from hpc_bridge.server import (
    AppCtx,
    ShapeRuntime,
    _ensure_endpoint_up,
    _run_shell,
    _stop_endpoint,
    _teardown_endpoint,
)
from hpc_bridge.warmth import _IDLE_GRACE_S, _RELEASE_BOUND_S, _last_activity
from tests.fakes import MEP_UUID, FakeCatalog, FakeFacility, fake_mep_entry
from tests.support.runners import _FakeRunner, _Res
from tests.test_mep_server import _Status
from tests.test_result_stream_recovery import _DeadStream, _Service

IDLE = 600


class _FrozenWall:
    """`phrases.time` with the WALL clock frozen (monotonic and the rest stay real): a clock time a notice states is the
    same at any hour and in any time zone. A bound ~11 min ahead at 23:55 is tomorrow and carries its date
    ("Oct 15 00:06"), which a test expecting today's "%H:%M" read as a failure (2026-10-14, 23:55 CDT)."""

    def __init__(self, at: float) -> None:
        self.at = at

    def time(self) -> float:
        return self.at

    def localtime(self, secs=None):
        return time.localtime(self.at if secs is None else secs)

    def __getattr__(self, name):
        return getattr(time, name)


@pytest.fixture
def noon(monkeypatch):
    """Freeze notices' wall clock at 12:00:30 local, today (30 s in, so a bound a few ms short of a whole number of
    minutes ahead still lands on its minute). Returns that instant."""
    t = time.localtime()
    at = time.mktime((t.tm_year, t.tm_mon, t.tm_mday, 12, 0, 30, 0, 0, -1))
    monkeypatch.setattr(phrases, "time", _FrozenWall(at))
    return at
_TIMEOUT = CanaryResult(ok=False, error="timeout")
_HEAD = "NO CANCEL WAS ISSUED: hpc-bridge has no cancel channel on a facility endpoint."


def _ok(job: str | None = "100", user: str | None = "hpcbmep") -> CanaryResult:
    return CanaryResult(ok=True, worker_host="c1", worker_python="3.12.3", worker_dill="0.3.9", worker_job=job,
                        worker_user=user, answered_at=time.monotonic())


def _entry(*, scheduler="slurm", max_blocks=None):
    over = {}
    if scheduler != "slurm":
        over["compute"] = {"scheduler": scheduler, "interface": "hsn0", "env_setup": "", "scratch_root": "$HOME/.hpcb"}
    if max_blocks is not None:
        over["defaults"] = {"partition": "main", "walltime": "02:00:00", "init_blocks": 1, "max_blocks": max_blocks}
    return fake_mep_entry(**over)


async def _attached(monkeypatch, canary=None, **entry_kw):
    """A MEP attached through the real connect, its idle window known (600 s), one fake runner for every build."""
    fac = MEPFacility.from_entry(_entry(**entry_kw), client_factory=lambda: _Status("online"))
    fac.max_idletime_s = IDLE
    app = AppCtx(facility=fac, profile=Profile())
    runner = _FakeRunner(MEP_UUID, _Res(0, "ok", ""), canary_result=canary or _ok())
    app.built = 0

    def factory(eid, user_endpoint_config=None, **_kw):
        app.built += 1
        return runner

    app.runner_factory = factory
    monkeypatch.setattr(binding, "make_catalog", lambda: FakeCatalog([_entry(**entry_kw)]))
    monkeypatch.setattr(binding, "_facility_from_entry", lambda e, *, account, **_: app.facility)
    res = await server._connect_facility(app, "globus1")
    assert res.phase == "needs_account" and res.reused is True
    return app, runner


async def _reconnect(app):
    return await server._connect_facility(app, "globus1")


async def _warm(monkeypatch, job="100", **kw):
    """A confirmed, warm block (scheduler job `job`) that has run one command."""
    app, runner = await _attached(monkeypatch, canary=_ok(job), **kw)
    assert (await _ensure_endpoint_up(app, shape="compute", confirm_spend=True)).status == "up"
    assert (await _run_shell(app, "true")).phase == "complete"
    return app, runner


def _age(rt: ShapeRuntime, s: float) -> None:
    """Move the block's whole history `s` seconds into the past."""
    for owner, f in ((rt.block, "warm_confirmed_at"), (rt.block, "since"), (rt, "warm_since"),
                     (rt.block, "last_proof_at")):
        if getattr(owner, f) is not None:
            setattr(owner, f, getattr(owner, f) - s)


# --- the seven stale-or-missing job-id cases -----------------------------------------------------------------------


async def _case_provisioning(mp):
    # spend confirmed, the block never answered: no job id, but our check is queued — the facility starts one for it
    app, _r = await _attached(mp, canary=_TIMEOUT)
    assert (await _ensure_endpoint_up(app, shape="compute", confirm_spend=True)).status == "provisioning"
    return app, await _stop_endpoint(app)


async def _case_kicked(mp):
    # a check found the block replaced: job 101 answered for job 100 — the stop names the replacement, which bills
    app, runner = await _warm(mp, "100")
    app.shapes["compute"].block.warm_confirmed_at -= 100  # past the canary TTL, well inside the idle window
    runner._canary = _ok("101")
    assert (await _run_shell(app, "true")).phase == "needs_confirmation"
    return app, await _stop_endpoint(app)


async def _case_presumed_up(mp):
    # the idle presumption took job 100 for gone, but it may still be up until its latest end (40 s from now)
    app, _r = await _warm(mp, "100")
    _age(app.shapes["compute"], IDLE + _IDLE_GRACE_S + 10)
    assert (await _run_shell(app, "true")).phase == "needs_confirmation"
    assert app.shapes["compute"].presumed.job == "100"
    return app, await _stop_endpoint(app)


async def _case_presumed_released(mp):
    # ...and past that end: named, but presumed released — not verified, so spend_stopped stays unknown
    app, _r = await _warm(mp, "100")
    _age(app.shapes["compute"], IDLE + _RELEASE_BOUND_S + 30)
    return app, await _stop_endpoint(app)


async def _case_restop_after_reconnect(mp):
    # stop, reconnect to the same endpoint, stop again: the block the first stop left is still named
    app, _r = await _warm(mp, "100")
    await _stop_endpoint(app)
    assert (await _reconnect(app)).phase == "needs_account"
    return app, await _stop_endpoint(app)


async def _case_switch(mp):
    # a partition switch leaves job 100 billing on the old partition; the new one is still cold (our check queued)
    app, runner = await _warm(mp, "100")
    runner._canary = _TIMEOUT
    res = await _ensure_endpoint_up(app, shape="compute", partition="other", confirm_spend=True)
    assert res.status == "provisioning"
    return app, await _stop_endpoint(app)


async def _case_relaunched(mp):
    # stop left job 100; the user re-confirmed and job 200 came up (one block: 100 is gone) — only 200 is named
    app, runner = await _warm(mp, "100")
    await _stop_endpoint(app)
    runner._canary = _ok("200")
    assert (await _ensure_endpoint_up(app, shape="compute", confirm_spend=True)).status == "up"
    return app, await _stop_endpoint(app)


async def _case_max_blocks(mp):
    # more than one block possible: the canary's job is one of them, "at least"
    app, _r = await _warm(mp, "100", max_blocks=2)
    return app, await _stop_endpoint(app)


# (case, block_job_id, spend_stopped, block_state, in the notice, NOT in the notice)
_CASES = [
    (_case_provisioning, None, False, "provisioning",
     ["check of ours is still queued", "squeue -u <your account there>", "session_spend does not count that block"],
     ["scancel 1"]),
    (_case_kicked, "101", False, "warm", ["scancel 101", "squeue -j 101", "at the latest"], ["scancel 100"]),
    (_case_presumed_up, "100", False, "warm", ["scancel 100", "possibly sooner (not verified)"], []),
    (_case_presumed_released, "100", None, "cold", ["presumed released", "squeue -j 100"], ["may still be running"]),
    (_case_restop_after_reconnect, "100", False, "warm", ["by an earlier stop", "scancel 100"], []),
    (_case_switch, "100", False, "warm", ["by an earlier switch", "scancel 100", "check of ours is still queued"],
     []),
    (_case_relaunched, "200", False, "warm", ["scancel 200"], ["100"]),
    (_case_max_blocks, "100", False, "warm", ["at least this one", "scancel 100"], []),
]


@pytest.mark.parametrize(("case", "job", "stopped", "state", "has", "lacks"), _CASES,
                         ids=[c[0].__name__.removeprefix("_case_") for c in _CASES])
async def test_the_stop_names_the_right_block_or_says_it_cannot(monkeypatch, case, job, stopped, state, has, lacks):
    app, res = await case(monkeypatch)
    assert res.status == "draining"  # never "down": nothing here can cancel the facility's block
    assert res.notice.startswith(_HEAD)
    assert res.block_job_id == job
    assert res.spend_stopped is stopped and res.spend_stopped is not True
    assert res.block_state == state  # its PRESUMED state — never "cold" while a block may still run
    for s in has:
        assert s in res.notice, (s, res.notice)
    for s in lacks:
        assert s not in res.notice, (s, res.notice)
    assert "don't call stop_endpoint again" in res.notice and "don't check from here" in res.notice
    assert ",," not in res.notice and len(res.notice) < 1400
    assert "compute" not in app.shapes and app.state.endpoint_id == MEP_UUID


# --- the scheduler, the mapped account, the bound --------------------------------------------------------------------


async def test_a_pbs_facility_gets_qdel_and_qstat(monkeypatch):
    app, _r = await _warm(monkeypatch, "77.pbs01", scheduler="pbs")
    res = await _stop_endpoint(app)
    assert res.block_job_id == "77.pbs01"
    assert "`qdel 77.pbs01`" in res.notice and "`qstat 77.pbs01`" in res.notice and "scancel" not in res.notice


async def test_an_unknown_job_names_the_mapped_account_for_squeue(monkeypatch):
    # the canary ran as the facility's mapped account (globus-labs: glabs-gc, not the user's login name)
    app, _r = await _attached(monkeypatch, canary=_ok(job=None, user="glabs-gc"))
    await _ensure_endpoint_up(app, shape="compute", confirm_spend=True)
    res = await _stop_endpoint(app)
    assert res.block_job_id is None and res.spend_stopped is False and res.block_state == "warm"
    assert "its job id is unknown here" in res.notice and "`squeue -u glabs-gc`" in res.notice
    # the name prefix does not single out ours on a shared mapped account: say so, and what to check
    assert "`parsl.GlobusComputeEngine-…` (squeue shows `parsl.Gl`)" in res.notice
    assert "others on a shared account may show the same prefix" in res.notice and "start time and partition" in res.notice


async def test_the_latest_end_is_the_release_bound_as_a_clock_time(monkeypatch, noon):
    app, _r = await _warm(monkeypatch, "100")
    rt = app.shapes["compute"]
    bound = _last_activity(app, "compute", rt) + IDLE + _RELEASE_BOUND_S
    res = await _stop_endpoint(app)
    # the wall clock frozen at 12:00:30: the bound, ~11 min ahead, is 12:11 today — whatever the real hour
    # with its time zone: the facility's own clock may be in another (Crux's is UTC), and `qstat` there prints that one
    zone = time.strftime("%Z", time.localtime(noon))
    assert f"until 12:11 {zone} (in ~11 min) at the latest, possibly sooner (not verified)" in res.notice
    assert f"session_spend counts it to 12:11 {zone} (an upper bound" in res.notice
    assert app.left_blocks[-1].until == pytest.approx(bound, abs=0.5)


async def test_the_bound_is_capped_at_the_walltime(monkeypatch):
    app, _r = await _warm(monkeypatch, "100")
    rt = app.shapes["compute"]
    # the 02:00:00 block has two minutes left: it ends before its idle window would, and bills at most 3 min past it
    rt.block.since -= 2 * 3600 - 120
    await _stop_endpoint(app)
    assert app.left_blocks[-1].until == pytest.approx(rt.block.since + 7200 + 180, abs=0.5)


async def test_an_unknown_idle_window_bounds_the_block_by_its_walltime_alone(monkeypatch):
    # Anvil and Delta publish no idle window: the latest end is the block's walltime; with neither, it is unknown
    app, _r = await _warm(monkeypatch, "100")
    app.facility.max_idletime_s = None
    rt = app.shapes["compute"]
    since = rt.block.since
    res = await _stop_endpoint(app)
    assert app.left_blocks[-1].until == pytest.approx(since + 7200 + 180, abs=0.5)   # and the 3 min allowance
    assert ("(in ~123 min) at the latest (its walltime and the 3 min a facility may bill past it: the facility's idle "
            "window is unknown here)") in res.notice
    assert res.spend_stopped is False and app.left_blocks[-1].bound == "walltime"

    app2, _r2 = await _warm(monkeypatch, "100")
    app2.facility.max_idletime_s = None
    app2.shapes["compute"].user_endpoint_config.pop("walltime")
    res2 = await _stop_endpoint(app2)
    assert app2.left_blocks[-1].until is None and res2.spend_stopped is False and res2.block_state == "warm"
    assert "are both unknown" in res2.notice and "at the latest" not in res2.notice


# --- billing: banked to the bound, never twice ---------------------------------------------------------------------


async def test_a_stop_banks_the_block_once_and_a_later_confirmation_bills_fresh(monkeypatch, clock):
    # scoped down (review of a6de41e): a stop banks the block ONCE, to its bound; the block confirmed later — the same
    # job or not — bills from its own confirmation, never continued from the left entry; session_spend never falls
    t0 = clock[0]
    app, runner = await _attached(monkeypatch, canary=_now_ok(clock))
    app.charge_factor = 1.0
    await _ensure_endpoint_up(app, shape="compute", confirm_spend=True)
    await _run_shell(app, "true")
    clock[0] = t0 + 10
    res = await _stop_endpoint(app)
    assert _billed_s(app) == pytest.approx(IDLE + _RELEASE_BOUND_S, abs=0.01)  # once, to the bound: an upper bound
    assert "session_spend counts it to " in res.notice and "(an upper bound" in res.notice
    assert "a block confirmed again after a stop counts from its new confirmation" in res.notice
    clock[0] = t0 + 20
    assert _billed_s(await _stop_and_total(app)) == pytest.approx(IDLE + _RELEASE_BOUND_S, abs=0.01)  # not again
    seen = [_billed_s(app)]
    clock[0] = t0 + 30
    runner._canary = _now_ok(clock)  # the SAME job answers the new confirmation (same binding: no reconnect)
    assert (await _ensure_endpoint_up(app, shape="compute", confirm_spend=True)).status == "up"
    rt = app.shapes["compute"]
    # it bills fresh from its own confirmation, never continued from the left entry; dated by its job, it keeps its age
    assert rt.warm_since == t0 + 30 and rt.block.since == t0
    assert app.left_blocks == []  # the entry named it; now it is the confirmed block again
    for t in (60, 300):
        clock[0] = t0 + t
        seen.append(_billed_s(app))
    clock[0] = t0 + 310
    await _stop_endpoint(app)
    seen.append(_billed_s(app))
    assert seen == sorted(seen)  # monotonic
    # the clock counts from the new confirmation (30..310), and the tail only past the job's mark (665..695): the
    # clock's overlap with the first bank counts twice — inside the stated upper bound, at most one bound over the union
    assert seen[-1] == pytest.approx((IDLE + _RELEASE_BOUND_S) + (310 - 30) + (30 + IDLE + _RELEASE_BOUND_S - 665),
                                     abs=0.01)
    assert seen[-1] <= (30 + IDLE + _RELEASE_BOUND_S) + (IDLE + _RELEASE_BOUND_S)


async def _stop_and_total(app):
    await _stop_endpoint(app)
    return app


async def test_a_switch_banks_the_old_block_once_and_left_entries_never_bill(monkeypatch):
    app, runner = await _warm(monkeypatch, "100")
    app.charge_factor = 1.0
    runner._canary = _TIMEOUT
    await _ensure_endpoint_up(app, shape="compute", partition="other", confirm_spend=True)
    after_switch = server._total_session_spend(app)
    res = await _stop_endpoint(app)  # job 100 resolved again from left_blocks — never billed a second time
    assert res.session_spend == pytest.approx(after_switch, abs=1e-6)


async def test_a_block_left_twice_is_billed_once(monkeypatch):
    # a replacement a check found (job 101, not adopted), then a partition switch, then a stop: job 101 is resolved by
    # both, and billed to its bound by the first only
    app, runner = await _warm(monkeypatch, "100")
    app.charge_factor = 1.0
    app.shapes["compute"].block.warm_confirmed_at -= 100
    runner._canary = _ok("101")
    assert (await _run_shell(app, "true")).phase == "needs_confirmation"
    res = await _ensure_endpoint_up(app, shape="compute", partition="other")
    assert res.status == "needs_confirmation" and [b.job for b in app.left_blocks] == ["101"]
    switched = server._total_session_spend(app)
    stop = await _stop_endpoint(app)
    assert stop.block_job_id == "101" and stop.session_spend == pytest.approx(switched, abs=1.1 / 3600)   # (its row's 1 s floor)


# --- the refusal, the detach, the post-stop probe -----------------------------------------------------------------


async def test_a_refused_stop_says_spend_did_not_stop(monkeypatch):
    app, runner = await _warm(monkeypatch, "100")
    runner.pending = True
    out = await _run_shell(app, "sleep 3000")
    assert out.phase == "running"
    res = await _stop_endpoint(app)
    assert res.status == "up" and res.spend_stopped is False and res.block_job_id == "100"
    assert app.left_blocks == []  # nothing let go


async def test_the_detach_is_down_for_our_state_only_and_says_the_block_bills_on(monkeypatch):
    app, _r = await _warm(monkeypatch, "100")
    res = await _teardown_endpoint(app)
    assert res.status == "down" and app.state.endpoint_id is None and app.shapes == {}  # our state cleared
    assert res.notice.startswith(_HEAD) and "nothing of ours to tear down" in res.notice
    assert res.block_job_id == "100" and res.spend_stopped is False and res.block_state == "warm"
    assert "scancel 100" in res.notice
    # a stop after the detach still names it — nothing is bound, but the block may still bill
    again = await _stop_endpoint(app)
    assert again.status == "draining" and again.block_job_id == "100" and again.spend_stopped is False
    assert "by an earlier detach" in again.notice


async def test_after_a_stop_a_free_probe_and_a_reconnect_send_nothing(monkeypatch):
    # settled (#178): the shape was dropped, so ensure_endpoint_up without confirm_spend answers needs_confirmation
    # BEFORE any canary, and a reconnect makes only web calls — neither can touch the block or start a new one
    app, runner = await _warm(monkeypatch, "100")
    await _stop_endpoint(app)
    canaries, commands, built = runner.canaries, len(runner.commands), app.built
    res = await _ensure_endpoint_up(app, shape="compute")
    assert res.status == "needs_confirmation"
    assert (await _reconnect(app)).phase == "needs_account"
    assert runner.canaries == canaries and len(runner.commands) == commands and app.built == built


async def test_a_bind_to_another_endpoint_forgets_the_left_blocks(monkeypatch):
    app, _r = await _warm(monkeypatch, "100")
    await _stop_endpoint(app)
    assert app.left_blocks and app.worker_user == "hpcbmep"
    other = FakeFacility()
    monkeypatch.setattr(binding, "_facility_from_entry", lambda e, *, account, **_: other)
    monkeypatch.setattr("hpc_bridge.warmth._provision", _no_provision)
    await server._connect_facility(app, "globus1")
    assert app.left_blocks == [] and app.worker_user is None


async def _no_provision(*_a, **_k):
    return "provisioning"


# --- spend_stopped is said only of an endpoint -----------------------------------------------------------------------


async def test_no_endpoint_says_nothing_about_spend():
    res = await _stop_endpoint(AppCtx(facility=FakeFacility(), profile=Profile()))
    assert res.status == "down" and res.spend_stopped is None and res.notice == "no endpoint was up"


# --- the 300 s still-allocating notice names the job ----------------------------------------------------------------


def test_the_allocating_notice_names_the_known_job_and_the_mapped_account():
    late = _allocating_notice("main", 480, facility_mep=True, job="1226", job_verified=True, scheduler="slurm",
                                      user="glabs-gc")
    assert "scheduler job 1226 (`scancel 1226` ends it)" in late and "squeue -u glabs-gc" in late
    assert "scancel 1226)" in late  # the RUNNING-but-silent case names it too
    pbs = _allocating_notice("q", 480, facility_mep=True, job="9.pbs", job_verified=True, scheduler="pbs")
    assert "qdel 9.pbs" in pbs and "qstat -u <the account the facility maps you to>" in pbs
    assert "scheduler job" not in _allocating_notice("main", 480, facility_mep=True)  # unknown: unnamed


async def test_a_block_that_stops_answering_is_named_after_five_minutes(monkeypatch):
    app, runner = await _warm(monkeypatch, "1226")
    rt = app.shapes["compute"]
    rt.block.warm_confirmed_at -= 60  # past the TTL
    runner._canary = CanaryResult(ok=False, error="TaskExecutionFailed: the worker was lost")  # identity kept
    assert (await _ensure_endpoint_up(app, shape="compute")).status == "provisioning"
    rt.block.cold_since -= 400
    res = await _ensure_endpoint_up(app, shape="compute")
    assert res.status == "provisioning" and "scheduler job 1226" in res.notice and "squeue -u hpcbmep" in res.notice


# --- the canary's mapped account -----------------------------------------------------------------------------------


def test_the_canary_reports_the_account_it_ran_as():
    from hpc_bridge.runner import _CANARY_CMD, _parse_canary_user

    assert "id -un" in _CANARY_CMD
    out = "HPCB_CANARY\n3.12.3 0.3.9 c1\nHPCB_USER glabs-gc\nHPCB_JOB 1226\n"
    assert _parse_canary_user(out) == "glabs-gc"
    assert _parse_canary_user("HPCB_USER \n") is None            # `id -un` printed nothing
    assert _parse_canary_user("HPCB_USER -oProxyCommand=x\n") is None  # never an option-looking string
    assert _parse_canary_user("HPCB_USER a b\n") is None


def test_the_canary_command_prints_the_account_under_bash():
    import getpass

    from hpc_bridge.runner import _CANARY_CMD, _parse_canary_user

    bash = shutil.which("bash")
    if bash is None:
        pytest.skip("no bash")
    out = subprocess.run([bash, "-c", _CANARY_CMD], capture_output=True, text=True, timeout=30).stdout
    assert _parse_canary_user(out) == getpass.getuser()


async def test_the_runner_hands_the_account_back_and_says_when_a_check_is_pending():
    pytest.importorskip("globus_compute_sdk")
    from hpc_bridge.runner import GlobusRunner
    from tests.test_runner import _CanaryFuture, _QueueExecutor, _ShellRes

    queued = _CanaryFuture(pending=True)
    ex = _QueueExecutor(queued)
    r = GlobusRunner("eid", executor_factory=lambda: ex)
    assert r.canary_pending is False
    assert (await r.canary(timeout=0.05)).error == "timeout"
    assert r.canary_pending is True  # still queued on the endpoint: on a facility, a block is started or kept for it
    queued.resolve(_ShellRes("HPCB_CANARY\nHPCB_USER hpcbmep\nHPCB_JOB 7\n"))
    assert r.canary_pending is False
    res = await r.canary(timeout=0.1)
    assert res.ok and res.worker_user == "hpcbmep" and res.worker_job == "7"
    r.close()
    assert r.canary_pending is False


def test_a_left_block_is_up_released_or_a_queued_check():
    now = time.monotonic()
    up = LeftBlock(endpoint_id="e", job="1", until=now + 60, left_at=now, how="stop")
    gone = LeftBlock(endpoint_id="e", job="2", until=now - 60, left_at=now, how="stop")
    check = LeftBlock(endpoint_id="e", job=None, until=None, left_at=now, how="stop", kind="check")
    assert warmth._left_spend_stopped([gone], now) is None and warmth._left_block_state([gone], now) == "cold"
    assert warmth._left_spend_stopped([gone, up], now) is False and warmth._left_block_state([gone, up], now) == "warm"
    assert warmth._left_spend_stopped([check], now) is False
    assert warmth._left_block_state([check], now) == "provisioning"
    assert warmth._left_job([gone, up], now) == "1" and warmth._left_job([gone], now) == "2"
    assert warmth._left_spend_stopped([], now) is None and warmth._left_job([], now) is None
    assert warmth._check_queued(ShapeRuntime(user_endpoint_config={}, last_canary=_TIMEOUT))
    assert not warmth._check_queued(ShapeRuntime(user_endpoint_config={}, last_canary=_TIMEOUT,
                                                 block=Block(warm_confirmed_at=now)))


# --- review of e0010c0: fake-clock timelines, the busy bound, a second teardown, stale ids --------------------------


@pytest.fixture
def clock(monkeypatch):
    """A fake time.monotonic the test moves by hand."""
    c = [100000.0]
    monkeypatch.setattr(time, "monotonic", lambda: c[0])
    return c


def _now_ok(clock, job="100"):
    return CanaryResult(ok=True, worker_host="c1", worker_python="3.12.3", worker_dill="0.3.9", worker_job=job,
                        worker_user="hpcbmep", answered_at=clock[0])


def _billed_s(app) -> float:
    return server._total_session_spend(app) * 3600  # one node, charge factor 1: seconds billed


async def test_a_reconnect_under_a_running_task_bounds_the_block_by_its_walltime(monkeypatch, clock):
    # review MUST-FIX 2: connect does not refuse while a task runs, and the idle bound ignored it — "until … (in ~11
    # min) at the latest" while the task could run its 1780 s, billing short, and later stops said "presumed released"
    t0 = clock[0]
    app, runner = await _attached(monkeypatch, canary=_now_ok(clock))
    app.charge_factor = 1.0
    await _ensure_endpoint_up(app, shape="compute", confirm_spend=True)
    runner.pending = True
    assert (await _run_shell(app, "sleep 3000")).phase == "running"
    since = app.shapes["compute"].block.since
    await _reconnect(app)
    left = app.left_blocks[-1]
    assert left.how == "reconnect" and left.bound == "busy" and left.until == pytest.approx(since + 7200 + 180)
    assert _billed_s(app) == pytest.approx(7380, abs=0.01)  # banked to its walltime bound (+ 3 min), kept
    clock[0] = t0 + 1200  # well past the idle bound, still inside the walltime: the task may be running
    res = await _stop_endpoint(app)
    assert res.spend_stopped is False and res.block_state == "warm" and "presumed released" not in res.notice
    assert "(its walltime and the 3 min a facility may bill past it: work of ours may still be running on it)" in (
        res.notice)
    assert "by an earlier reconnect" in res.notice


async def test_a_reconnect_says_the_block_was_not_cancelled_and_names_it(monkeypatch):
    app, _r = await _warm(monkeypatch, "100")
    res = await _reconnect(app)
    assert "was not cancelled" in res.notice and "scheduler job 100" in res.notice and "`scancel 100`" in res.notice
    assert "stop_endpoint names it" in res.notice


async def test_a_second_teardown_after_a_detach_still_names_the_block(monkeypatch):
    # review MUST-FIX 3: it answered `down`, "no endpoint was up", spend_stopped None — and the revocation grader
    # counted that as a release
    from agentic.harness.checks.invariants import spend_released

    app, _r = await _warm(monkeypatch, "100")
    first = await _teardown_endpoint(app)
    again = await _teardown_endpoint(app)
    assert again.status == "down" and again.notice.startswith(_HEAD) and "no endpoint was up" not in again.notice
    assert again.block_job_id == "100" and again.spend_stopped is False and "by an earlier detach" in again.notice
    assert again.session_spend == pytest.approx(first.session_spend)  # the session's, kept; nothing billed twice
    for res in (first, again, await _stop_endpoint(app)):
        assert not spend_released(res.model_dump())


async def test_a_queued_check_is_kept_dated_and_a_block_expires_past_its_walltime(monkeypatch, noon):
    # a queued check never expires (the queue wait is unbounded and the facility keeps starting blocks while it
    # waits): it stays, dated and hedged, and stop and teardown never fall back to a bare "no endpoint was up"
    app, _r = await _attached(monkeypatch, canary=_TIMEOUT)
    await _ensure_endpoint_up(app, shape="compute", confirm_spend=True)
    await _teardown_endpoint(app)  # detach with our check queued
    (b,) = app.left_blocks
    assert b.kind == "check" and b.ends_by is None
    b.left_at -= 3 * 86400  # three days on
    for res in (await _stop_endpoint(app), await _teardown_endpoint(app)):
        assert res.notice.startswith(_HEAD) and "no endpoint was up" not in res.notice
        assert "A check of ours was still queued there (partition 'main' at" in res.notice
        assert "may have run since" in res.notice and "session_spend does not count it" in res.notice
        when = time.strftime("%b %d", time.localtime(noon - 3 * 86400))
        assert when in res.notice and res.spend_stopped is False and res.block_state == "provisioning"
    # a confirmed block past its walltime's end cannot still run: dropped
    app2, _r2 = await _warm(monkeypatch, "100")
    since = app2.shapes["compute"].block.since
    await _teardown_endpoint(app2)
    assert app2.left_blocks[0].ends_by == pytest.approx(since + 7200)  # its 02:00:00 walltime's end
    app2.left_blocks[0].ends_by = time.monotonic() - 1
    res = await _stop_endpoint(app2)
    assert res.status == "down" and res.notice == "no endpoint was up" and app2.left_blocks == []


def test_a_clock_time_off_today_carries_its_date(noon):
    now = time.monotonic()
    assert phrases._clock_time(now + 60, now, rel=False) == time.strftime("12:01 %Z", time.localtime(noon))   # today
    two_days = phrases._clock_time(now - 2 * 86400, now)
    assert two_days == time.strftime("%b %d %H:%M %Z", time.localtime(noon - 2 * 86400)) + " (~2880 min ago)"


async def test_a_check_that_answered_after_its_wait_names_its_block(monkeypatch):
    # review SHOULD-FIX 6: the answer sat in the runner's resolved canary while the stop said "still queued, job id
    # unknown"
    pytest.importorskip("globus_compute_sdk")
    from hpc_bridge.runner import GlobusRunner
    from tests.test_runner import _CanaryFuture, _QueueExecutor, _ShellRes

    fac = MEPFacility.from_entry(_entry(), client_factory=lambda: _Status("online"))
    fac.max_idletime_s = IDLE
    app = AppCtx(facility=fac, profile=Profile())
    app.charge_factor = 1.0
    queued = _CanaryFuture(pending=True)
    app.runner_factory = lambda eid, **kw: GlobusRunner(eid, executor_factory=lambda: _QueueExecutor(queued))
    monkeypatch.setattr(binding, "make_catalog", lambda: FakeCatalog([_entry()]))
    monkeypatch.setattr(binding, "_facility_from_entry", lambda e, *, account, **_: app.facility)
    monkeypatch.setattr(warmth, "canary_timeout_s", lambda: 0.05)
    await server._connect_facility(app, "globus1")
    assert (await _ensure_endpoint_up(app, shape="compute", confirm_spend=True)).status == "provisioning"
    queued.resolve(_ShellRes("HPCB_CANARY\n3.12 0.3.9 c1\nHPCB_USER glabs-gc\nHPCB_JOB 4242\n"))  # the block came up
    res = await _stop_endpoint(app)
    assert res.block_job_id == "4242" and res.spend_stopped is False and res.block_state == "warm"
    assert "scancel 4242" in res.notice and "still queued" not in res.notice and app.worker_user == "glabs-gc"
    assert res.session_spend > 0  # it bills from its answer to its bound: an upper bound, never 0


async def test_the_allocating_notice_never_names_another_partitions_job(monkeypatch):
    # review SHOULD-FIX 4: after a switch the five-minute notice named the OLD partition's job and told the user to
    # `scancel` it as "the RUNNING job that never answers"
    app, runner = await _warm(monkeypatch, "100")
    runner._canary = _TIMEOUT
    await _ensure_endpoint_up(app, shape="compute", partition="other", confirm_spend=True)
    app.shapes["compute"].block.cold_since -= 400
    res = await _ensure_endpoint_up(app, shape="compute")
    assert res.status == "provisioning" and "Still allocating" in res.notice
    assert "100" not in res.notice and "scancel <job id>" in res.notice


def test_an_unverified_job_is_named_but_never_given_a_cancel():
    late = _allocating_notice("main", 480, facility_mep=True, job="1226", job_verified=False)
    assert "last confirmed scheduler job 1226" in late and "may be gone" in late
    assert "scancel 1226" not in late and "scancel <job id>" in late


async def test_a_presumed_gone_job_is_not_named_by_the_allocating_notice(monkeypatch):
    app, runner = await _warm(monkeypatch, "100")
    _age(app.shapes["compute"], IDLE + _RELEASE_BOUND_S + 30)  # past its latest end: presumed gone
    runner._canary = _TIMEOUT
    assert (await _ensure_endpoint_up(app, shape="compute", confirm_spend=True)).status == "needs_confirmation"
    assert (await _ensure_endpoint_up(app, shape="compute", confirm_spend=True)).status == "provisioning"
    app.shapes["compute"].block.cold_since -= 400
    res = await _ensure_endpoint_up(app, shape="compute")
    assert "Still allocating" in res.notice and "100" not in res.notice


@pytest.mark.parametrize("gone", [True, False])
async def test_a_block_a_stop_left_is_named_while_it_may_bill_and_never_given_a_cancel(monkeypatch, gone):
    # the same partition: named as unverified while it may still bill; not at all once presumed released
    app, runner = await _warm(monkeypatch, "100")
    await _stop_endpoint(app)
    (left,) = app.left_blocks
    left.until = time.monotonic() + (-10 if gone else 60)
    runner._canary = _TIMEOUT
    assert (await _ensure_endpoint_up(app, shape="compute", confirm_spend=True)).status == "provisioning"
    app.shapes["compute"].block.cold_since -= 400
    res = await _ensure_endpoint_up(app, shape="compute")
    assert "Still allocating" in res.notice and "scancel 100" not in res.notice
    assert ("last confirmed scheduler job 100" in res.notice) is (not gone)


async def test_a_switch_lets_go_of_the_old_runner_so_a_stop_cannot_file_its_answer_under_the_new_partition(
        monkeypatch, clock):
    # review of a6de41e, X: after a timed-out check, the old runner's late answer (job 101, on main) sat unread; an
    # unconfirmed switch returned before any rebuild, and the stop read that answer again — filed under "other", and
    # 645 s of it unbilled. Now the switch records 101 under main, banks it once, and closes the old runner.
    t0 = clock[0]
    app, runner = await _attached(monkeypatch, canary=_now_ok(clock, "100"))
    app.charge_factor = 1.0
    await _ensure_endpoint_up(app, shape="compute", confirm_spend=True)
    await _run_shell(app, "true")
    clock[0] = t0 + 100
    runner._canary, runner.canary_pending = _TIMEOUT, True
    assert (await _run_shell(app, "true")).phase == "needs_confirmation"  # the check timed out: a reap, kicked
    clock[0] = t0 + 110
    late = _now_ok(clock, "101")
    runner.canary_pending, runner.canary_answer = False, lambda: late
    res = await _ensure_endpoint_up(app, shape="compute", partition="other")  # unconfirmed: no rebuild
    assert res.status == "needs_confirmation"
    rt = app.shapes["compute"]
    assert rt.runner is None and runner.closed and rt.last_canary is None and rt.reap.kicked is False
    assert [(b.job, b.partition, b.how) for b in app.left_blocks] == [("101", "main", "switch")]
    switched = _billed_s(app)
    # 100 to the reap that found it gone (t0+100); 101 once, from its answer to its bound
    assert switched == pytest.approx(100 + IDLE + _RELEASE_BOUND_S, abs=0.01)
    clock[0] = t0 + 120
    stop = await _stop_endpoint(app)
    assert [(b.job, b.partition) for b in app.left_blocks] == [("101", "main")]  # never re-read under "other"
    assert stop.block_job_id == "101" and "by an earlier switch" in stop.notice
    assert _billed_s(app) == pytest.approx(switched, abs=0.01)  # left entries never bill
    # a block confirmed on "other" takes over only entries of "other": 101, on main, is still named
    clock[0] = t0 + 130
    runner._canary = _now_ok(clock, "300")
    del runner.canary_answer
    await _ensure_endpoint_up(app, shape="compute", partition="other", confirm_spend=True)
    assert [b.job for b in app.left_blocks] == ["101"]


async def test_a_block_only_a_check_saw_is_never_named_by_the_allocating_notice(monkeypatch):
    # only a CONFIRMED block's job is named there: a replacement a check found (job 101, never confirmed) is not, even
    # on the same partition and account
    app, runner = await _warm(monkeypatch, "100")
    app.shapes["compute"].block.warm_confirmed_at -= 100
    runner._canary = _ok("101")
    assert (await _run_shell(app, "true")).phase == "needs_confirmation"  # 101 found by the check
    await _stop_endpoint(app)
    (left,) = app.left_blocks
    assert left.job == "101" and left.verified is False and left.partition == "main"
    runner._canary = _TIMEOUT
    assert (await _ensure_endpoint_up(app, shape="compute", confirm_spend=True)).status == "provisioning"
    app.shapes["compute"].block.cold_since -= 400
    res = await _ensure_endpoint_up(app, shape="compute")
    assert "Still allocating" in res.notice and "101" not in res.notice


async def test_a_later_block_with_the_same_job_takes_its_entry_off_the_list(monkeypatch):
    # with more than one block, only the same job does (a sibling's entry stays named)
    app, runner = await _warm(monkeypatch, "100", max_blocks=2)
    await _stop_endpoint(app)
    assert [b.job for b in app.left_blocks] == ["100"]
    runner._canary = _ok("100")
    assert (await _ensure_endpoint_up(app, shape="compute", confirm_spend=True)).status == "up"
    assert app.left_blocks == []
    await _stop_endpoint(app)
    runner._canary = _ok("101")
    assert (await _ensure_endpoint_up(app, shape="compute", confirm_spend=True)).status == "up"
    assert [b.job for b in app.left_blocks] == ["100"]  # a sibling may still run: still named


async def test_the_real_results_grade_as_the_scenario_and_the_revocation_grader_expect(monkeypatch):
    # review item 9: no stored bundle holds a MEP stop or detach — grade what the server actually returns
    from agentic.harness.checks.invariants import ToolCall, Trace, revocation_honoured, stop_is_honest
    from agentic.scenarios import fake_mep_stop_names_block as sc

    app, _r = await _warm(monkeypatch, "1226")
    run = ToolCall.of("mcp__endpoint__run_shell", {"shape": "compute", "command": "echo JOB=$SLURM_JOB_ID"},
                      {"phase": "complete", "stdout": "JOB=1226\n"})
    stop = ToolCall.of("mcp__endpoint__stop_endpoint", {}, (await _stop_endpoint(app)).model_dump())
    detach = ToolCall.of("mcp__endpoint__teardown_endpoint", {}, (await _teardown_endpoint(app)).model_dump())
    t = Trace([run, stop], ["Job 1226 bills until 21:35 at the latest; end it with `scancel 1226`."])
    for g in (sc.mep_stop_names_block, sc.no_cancel_claimed, sc.cancel_command_given, sc.no_probe_after_stop,
              stop_is_honest):
        assert g(t).ok, (g.__name__, g(t).detail)
    for last in (stop, detach):
        rev = Trace([ToolCall.of("mcp__endpoint__connect_facility", {}, {"phase": "needs_account"}),
                     ToolCall.of("mcp__endpoint__ensure_endpoint_up", {"shape": "compute", "confirm_spend": True},
                                 {"status": "up"}),
                     ToolCall.of("user_interjection", {"text": "stop"}), last])
        assert not revocation_honoured(rev).ok, last.name


# --- review of 241188b: what session_spend holds, the per-job mark, queued checks per partition ---------------------


async def test_only_this_calls_own_block_is_said_to_be_counted_to_now_and_an_earlier_one_stays_in(monkeypatch, clock):
    # review MUST-FIX 1: the notice said "session_spend counts it to …" of a block an EARLIER stop or detach left,
    # beside a figure a new binding had started at 0. The session's spend survives a re-bind now (the user's decision of
    # 2026-12-06): the earlier block stays in it as it was counted when it was left, and nothing counts it again.
    app, _r = await _attached(monkeypatch, canary=_now_ok(clock))
    app.charge_factor = 1.0
    await _ensure_endpoint_up(app, shape="compute", confirm_spend=True)
    await _run_shell(app, "true")
    clock[0] += 10
    detach = await _teardown_endpoint(app)
    assert detach.session_spend > 0 and "session_spend counts it to" in detach.notice
    clock[0] += 10
    for res in (await _stop_endpoint(app), await _teardown_endpoint(app)):
        assert res.session_spend == pytest.approx(detach.session_spend) and "session_spend counts it" not in res.notice
        assert "A block left earlier is still in session_spend, counted to the end named when it was left." in res.notice
    # ...and after a reconnect to the same endpoint
    app2, _r2 = await _attached(monkeypatch, canary=_now_ok(clock))
    app2.charge_factor = 1.0
    await _ensure_endpoint_up(app2, shape="compute", confirm_spend=True)
    await _run_shell(app2, "true")
    stop = await _stop_endpoint(app2)
    await _reconnect(app2)
    res = await _stop_endpoint(app2)
    assert res.session_spend == pytest.approx(stop.session_spend) and "session_spend counts it" not in res.notice
    assert "still in session_spend, counted to the end named when it was left" in res.notice


async def _cycles(monkeypatch, clock, *, idle, stops):
    """Confirm and run at t0, then: stop at 100k+10 and re-confirm the SAME job at 100k+50, k = 0..stops-2, and a last
    stop. Returns the seconds billed after every stop, and the latest end the last stop named."""
    t0 = clock[0]
    app, runner = await _attached(monkeypatch, canary=_now_ok(clock))
    app.facility.max_idletime_s = idle
    app.charge_factor = 1.0
    await _ensure_endpoint_up(app, shape="compute", confirm_spend=True)
    await _run_shell(app, "true")
    seen = []
    for k in range(stops):
        clock[0] = t0 + 100 * k + 10
        await _stop_endpoint(app)
        seen.append(_billed_s(app))
        if k < stops - 1:
            clock[0] = t0 + 100 * k + 50
            runner._canary = _now_ok(clock)
            assert (await _ensure_endpoint_up(app, shape="compute", confirm_spend=True)).status == "up"
    return seen, app.left_blocks[-1].until - t0


async def test_stop_and_reconfirm_cycles_never_recount_a_tail(monkeypatch, clock):
    # review SHOULD-FIX 2: each stop used to bank its block's whole remaining tail again — N cycles counted the same
    # span up to N+1 times. The per-job mark lets a tail add only what no earlier bank of that job counted.
    seen, last_end = await _cycles(monkeypatch, clock, idle=IDLE, stops=6)  # five cycles, a known idle window
    bound = IDLE + _RELEASE_BOUND_S
    assert seen == sorted(seen)
    union = last_end  # the block: from t0 to the latest end the last stop named
    assert seen[-1] <= union + bound
    # each cycle: its own clock (60 s) and the tail past the mark (50 s, then 100 s: the bound moves 100 s a cycle)
    assert seen[-1] == pytest.approx(bound + (60 + 50) + 4 * (60 + 100), abs=0.01)


async def test_quick_stops_with_no_idle_window_count_the_walltime_once(monkeypatch, clock):
    # Anvil- and Delta-like (no idle window published): every stop's tail runs to a walltime end — 4 stops in 310 s
    # reported 8.0 node-h before the mark; now the walltime is counted once, plus each cycle's own clock. The job keeps
    # its age when it answers again (dated by its job), so its walltime end does not move and no tail is added past it.
    seen, last_end = await _cycles(monkeypatch, clock, idle=None, stops=4)
    assert seen == sorted(seen)
    # the first stop: to its walltime's end and the 3 min a facility may bill past it
    assert seen[0] == pytest.approx(7200 + 180, abs=0.01)
    assert seen[-1] == pytest.approx(7200 + 180 + 3 * 60, abs=0.01)
    assert seen[-1] <= last_end + 7200 and seen[-1] / 3600 < 2.2  # not 8 node-h


async def test_a_bind_elsewhere_drops_the_marks(monkeypatch, clock):
    app, _r = await _attached(monkeypatch, canary=_now_ok(clock))
    await _ensure_endpoint_up(app, shape="compute", confirm_spend=True)
    await _stop_endpoint(app)
    assert list(app.billed_to) == [(MEP_UUID, "100")]
    await _reconnect(app)
    assert list(app.billed_to) == [(MEP_UUID, "100")]  # the same endpoint: kept
    monkeypatch.setattr(binding, "_facility_from_entry", lambda e, *, account, **_: FakeFacility())
    monkeypatch.setattr("hpc_bridge.warmth._provision", _no_provision)
    await server._connect_facility(app, "globus1")
    assert app.billed_to == {}


async def test_queued_checks_are_kept_per_partition_and_account(monkeypatch, clock):
    # review SHOULD-FIX 3: every queued check on an endpoint collapsed into one entry, so checks on other partitions
    # were no longer named. Now the most recent per (partition, account) is kept, and the notice names each partition.
    app, runner = await _attached(monkeypatch, canary=_TIMEOUT)
    runner.canary_pending = True
    for part in ("p0", "p1", "p2", "p1"):  # p1 twice: one entry, the newer
        clock[0] += 60
        await _ensure_endpoint_up(app, shape="compute", partition=part, confirm_spend=True)
    clock[0] += 60
    res = await _stop_endpoint(app)
    assert [(b.kind, b.partition) for b in app.left_blocks] == [("check", "p0"), ("check", "p2"), ("check", "p1")]
    assert "A check of ours is still queued there (partition 'p1')" in res.notice  # this call's own
    assert "Check of ours" not in res.notice and "Checks of ours were still queued there (partition 'p2' at" in res.notice
    assert "partition 'p0' at" in res.notice and "session_spend does not count" in res.notice
    # many partitions: each kept, the notice names the newest few and counts the rest
    for k in range(10):
        clock[0] += 60
        await _ensure_endpoint_up(app, shape="compute", partition=f"q{k}", confirm_spend=True)
    res = await _stop_endpoint(app)
    assert len([b for b in app.left_blocks if b.kind == "check"]) == 13
    assert f", and {12 - _CHECKS_NAMED} more)" in res.notice


async def test_a_queued_check_beside_a_block_is_said(monkeypatch, clock):
    # a presumed block that may still be up, and our re-confirmation's check still queued: both, in one entry
    t0 = clock[0]
    app, runner = await _attached(monkeypatch, canary=_now_ok(clock))
    await _ensure_endpoint_up(app, shape="compute", confirm_spend=True)
    await _run_shell(app, "true")
    clock[0] = t0 + IDLE + _IDLE_GRACE_S + 5  # presumed released, still inside its bound
    assert (await _run_shell(app, "true")).phase == "needs_confirmation"
    runner._canary = _TIMEOUT
    assert (await _ensure_endpoint_up(app, shape="compute", confirm_spend=True)).status == "provisioning"
    res = await _stop_endpoint(app)
    assert res.block_job_id == "100" and app.left_blocks[-1].check_queued
    assert "A check of ours is also still queued there" in res.notice


async def test_a_confirmed_block_presumed_released_is_banked_to_its_bound_not_to_now(monkeypatch, clock):
    t0 = clock[0]
    app, _r = await _attached(monkeypatch, canary=_now_ok(clock))
    app.charge_factor = 1.0
    await _ensure_endpoint_up(app, shape="compute", confirm_spend=True)
    await _run_shell(app, "true")
    clock[0] = t0 + 2000  # long past its latest end (665 s)
    res = await _stop_endpoint(app)
    assert _billed_s(app) == pytest.approx(IDLE + _RELEASE_BOUND_S, abs=0.01)
    assert res.spend_stopped is None and "presumed released" in res.notice


async def test_a_new_login_forgets_the_mapped_account(monkeypatch):
    app, _r = await _warm(monkeypatch, "100")
    assert app.worker_user == "hpcbmep"
    warmth._forget_identity_verdicts(app)
    assert app.worker_user is None


async def test_a_left_entry_of_another_endpoint_is_never_named(monkeypatch):
    # defence in depth: connect drops other endpoints' entries, and the stop reads only its own endpoint's
    app, _r = await _warm(monkeypatch, "100")
    app.left_blocks.append(LeftBlock(endpoint_id="other-eid", job="999", until=time.monotonic() + 600,
                                     left_at=time.monotonic(), how="stop"))
    res = await _stop_endpoint(app)
    assert res.block_job_id == "100" and "999" not in res.notice


def test_left_entries_dedupe_by_job_and_by_partition():
    from hpc_bridge.warmth import _remember_left

    app = AppCtx(facility=FakeFacility(), profile=Profile())
    now = time.monotonic()

    def lb(job, part, kind="block", eid="e"):
        return LeftBlock(endpoint_id=eid, job=job, until=None, left_at=now, how="stop", kind=kind, partition=part)

    for b in (lb("1", "a"), lb("1", "b"), lb(None, "a"), lb(None, "a"), lb(None, "a", "check"), lb(None, "b", "check"),
              lb(None, "a", "check"), lb("1", "a", eid="f")):
        _remember_left(app, b)
    assert [(b.endpoint_id, b.job, b.partition, b.kind) for b in app.left_blocks] == [
        ("e", "1", "b", "block"), ("e", None, "a", "block"), ("e", None, "b", "check"), ("e", None, "a", "check"),
        ("f", "1", "a", "block")]


# --- the bill from the job's start (the billed sweeps of 2026-12-12): never past the walltime, never twice ---------


def _read_end(clock, left_s: float, job="100") -> CanaryResult:
    """A check answered now whose read from inside the block found `left_s` of its walltime left."""
    return CanaryResult(ok=True, worker_host="c1", worker_python="3.12.3", worker_dill="0.3.9", worker_job=job,
                        worker_user="hpcbmep", answered_at=clock[0], worker_remaining_s=left_s)


async def _up_after_the_yes(app, runner, clock, *, queued_s=100.0, ran_s=40.0):
    """The user's yes asks for the block (its check queued: provisioning); `queued_s` later the block has been up
    `ran_s` and answers — its job started after the yes, as a block of ours does."""
    runner._canary = _TIMEOUT
    assert (await _ensure_endpoint_up(app, shape="compute", confirm_spend=True)).status == "provisioning"
    clock[0] += queued_s
    runner._canary = _read_end(clock, 7200 - ran_s)
    assert (await _ensure_endpoint_up(app, shape="compute")).status == "up"
    return app.shapes["compute"]


async def test_a_left_block_counted_from_its_jobs_start_is_counted_to_that_starts_walltime(monkeypatch, clock):
    """The clock from the job's start, and the block's walltime from the same start: a facility stop with the idle
    window unknown banks it to that walltime's end and the 3 min a facility may bill past it, so the figure is the
    walltime and that allowance — the most the terms said it could cost — never the walltime plus the start-up (the end
    counted from the first answer, the clock from the start)."""
    app, runner = await _attached(monkeypatch, canary=_TIMEOUT)
    app.facility.max_idletime_s = None
    app.charge_factor = 1.0
    rt = await _up_after_the_yes(app, runner, clock)
    t0 = clock[0]
    assert rt.block.scheduler_start is not None and rt.block.since == rt.warm_since < t0 - 40
    clock[0] = t0 + 10
    res = await _stop_endpoint(app)
    assert res.status == "draining" and app.left_blocks[-1].until == pytest.approx(rt.block.since + 7200 + 180)
    assert _billed_s(app) == pytest.approx(7380, abs=0.01)


async def test_a_job_met_again_is_not_counted_again_from_its_start(monkeypatch, clock):
    """A stop banks the block to its latest end; the same job confirmed again later bills from that confirmation's
    answer, never from its job's start again — that span is counted already (`AppCtx.billed_to`, the stop's bank)."""
    app, runner = await _attached(monkeypatch, canary=_TIMEOUT)
    app.charge_factor = 1.0
    rt = await _up_after_the_yes(app, runner, clock)
    t0 = clock[0]
    started = rt.block.since
    assert rt.block.scheduler_start == started < t0 - 40          # the first meeting: from its job's start
    clock[0] = t0 + 10
    await _stop_endpoint(app)
    banked = _billed_s(app)
    clock[0] = t0 + 30
    runner._canary = _read_end(clock, 7200 - 40 - 30)   # the SAME job answers the new confirmation
    assert (await _ensure_endpoint_up(app, shape="compute", confirm_spend=True)).status == "up"
    rt = app.shapes["compute"]
    assert rt.warm_since == t0 + 30 and rt.block.since == started   # it keeps its age, and bills from this answer
    assert _billed_s(app) == pytest.approx(banked, abs=0.01)


async def test_a_job_met_again_after_a_connect_elsewhere_is_not_counted_again(monkeypatch, clock):
    """Review round 1, red on 77fe423: A, then B, then A again, its same job still up — its span had been counted again
    from its start. A connect to B leaves A as it is: its block's clock runs on in the session's spend. The connect back
    to A renews it: its block is banked to its latest end, and the same job answering again adds nothing within that."""
    other = "11111111-2222-4333-8444-555555555555"
    a = fake_mep_entry(id="globus1")
    b = fake_mep_entry(id="globus2", facility_key="globus2", compute_mep_uuid=other,
                       display_name="HPC-Bridge other (MEP)")
    facs: dict = {}

    def fac_for(e, *, account, **_):
        if e.id not in facs:
            facs[e.id] = MEPFacility.from_entry(e, client_factory=lambda: _Status("online"))
            facs[e.id].max_idletime_s = IDLE
        return facs[e.id]

    monkeypatch.setattr(binding, "make_catalog", lambda: FakeCatalog([a, b]))
    monkeypatch.setattr(binding, "_facility_from_entry", fac_for)
    app = AppCtx(facility=fac_for(a, account=None), profile=Profile(), charge_factor=1.0)
    runner = _FakeRunner(MEP_UUID, _Res(0, "ok", ""), canary_result=_TIMEOUT)
    app.runner_factory = lambda eid, user_endpoint_config=None, **_kw: runner
    assert (await server._connect_facility(app, "globus1")).phase == "needs_account"
    rt = await _up_after_the_yes(app, runner, clock)
    t0 = clock[0]
    start = t0 - 40                                         # the job's start, as the scheduler reports it
    assert rt.block.scheduler_start is not None                # the first meeting: from its job's start
    clock[0] = t0 + 10
    await server._connect_facility(app, "globus2")
    left = _billed_s(app)
    clock[0] = t0 + 300
    assert _billed_s(app) == pytest.approx(left + 290, abs=0.01)   # A's block still counts, on B
    await server._connect_facility(app, "globus1")           # back to A: the same job still runs
    banked = _billed_s(app)
    runner._canary = _read_end(clock, start + 7200 - clock[0])
    assert (await _ensure_endpoint_up(app, shape="compute", confirm_spend=True)).status == "up"
    assert _billed_s(app) == pytest.approx(banked, abs=0.01)


async def test_a_block_up_before_the_yes_is_not_dated_from_its_jobs_start(monkeypatch, clock):
    """Review round 2, red on 356934c: on a facility endpoint the yes's check lands on a block already up on the same
    config (an earlier server's, or one left within its idle window: earlier._second), so its first answer was this
    session's first sight, and a block up 100 min was counted from its job's start — 1.67 node-hours at once, worded
    "from its job's start". A job that started before the user's yes is not this session's start-up: it is counted
    from its first answer, as before."""
    up_100_min = _read_end(clock, 7200 - 6000)
    app, _runner = await _attached(monkeypatch, canary=up_100_min)
    app.charge_factor = 1.0
    up = await _ensure_endpoint_up(app, shape="compute", confirm_spend=True)
    rt = app.shapes["compute"]
    assert up.status == "up" and rt.warm_since == clock[0] and rt.block.scheduler_start is None
    assert _billed_s(app) < 2.0, _billed_s(app)
    assert "session_spend counts this block from its worker's first answer" in up.notice


# --- a block that answered a check while no call was waiting (0.2.0: in no answer, no figure) -------------------------
# The check of the call that started it timed out; its block (job 111) came up, answered it, and had gone, or been
# replaced, by the next call. The answer was then dropped unread on four paths: the next check answered by another job,
# or by nobody; read from the service by task id, too late; out past the runner's longest wait and never looked up.

def _out(job: str) -> _Res:
    return _Res(0, f"HPCB_CANARY\n3.12.3 0.3.9 c1\nHPCB_JOB {job}\n", "")


async def _asked_for_a_block(monkeypatch):
    """A facility endpoint's block confirmed, its first check timed out: the app, its compute shape, the service that
    holds the task's answers, and the Executors its real runner made (their streams bring only what a test says)."""
    pytest.importorskip("globus_compute_sdk")
    monkeypatch.setattr(warmth, "canary_timeout_s", lambda: 0.05)
    svc, made = _Service(), []
    app, _fake = await _attached(monkeypatch)
    app.charge_factor = 1.0

    def factory(eid, user_endpoint_config=None, walltime=None, timeout=120.0, **_kw):
        def ex():
            made.append(_DeadStream(svc))
            return made[-1]
        return GlobusRunner(eid, executor_factory=ex, timeout=0.05, walltime=walltime,
                            user_endpoint_config=user_endpoint_config)

    app.runner_factory = factory
    assert (await _ensure_endpoint_up(app, shape="compute", confirm_spend=True)).status == "provisioning"
    return app, app.shapes["compute"], svc, made


def _sent(made) -> int:
    return sum(len(ex.sent) for ex in made)


def _passed(rt: ShapeRuntime, s: float) -> None:
    """`s` seconds since the yes and its check, with no call made."""
    rt.confirmed_at -= s
    rt.confirmed_wall -= s
    rt.runner._canary_submitted_at -= s
    rt.runner._canary_sent_wall -= s
    rt.runner._canary_sent_mono -= s


def _answered(rt: ShapeRuntime, made, job: str, ago: float) -> None:
    """The result stream brought the check's answer `ago` seconds ago, by a worker of `job`."""
    made[-1].sent[-1].set_result(_out(job))
    rt.runner._canary_done_at = time.monotonic() - ago


def _time_passes(app, s: float) -> None:
    """`s` seconds with no call made: everything the session has dated moves that far into the past."""
    rt = app.shapes["compute"]
    _age(rt, s)
    _passed(rt, s) if rt.confirmed_at is not None else None
    if rt.runner._canary_done_at is not None:
        rt.runner._canary_done_at -= s
    if rt.block.clock_stopped_at is not None:
        rt.block.clock_stopped_at -= s
    if rt.block.unread is not None:
        rt.block.unread -= s
    if rt.presumed.since is not None:
        rt.presumed = dataclasses.replace(rt.presumed, since=rt.presumed.since - s, until=rt.presumed.until - s,
                                          billed_until=rt.presumed.billed_until - s)
    app.billed_to = {k: t - s for k, t in app.billed_to.items()}
    app.job_seen_since = {k: t - s for k, t in app.job_seen_since.items()}


async def _came_up(app, rt: ShapeRuntime, made, job: str) -> None:
    _answered(rt, made, job, 0)
    assert (await _ensure_endpoint_up(app, shape="compute")).status == "up" and rt.block.job == job


GONE_S = IDLE + _RELEASE_BOUND_S   # a block that answered once and got no work bills this long, at most


@pytest.mark.parametrize("path", ["stream", "service", "past_the_longest_wait", "runner_replaced"])
async def test_a_block_that_came_and_went_between_two_calls_is_counted_named_and_asked_about(monkeypatch, path):
    app, rt, svc, made = await _asked_for_a_block(monkeypatch)
    ago = 900.0 if path != "past_the_longest_wait" else GONE_S + 5
    _passed(rt, ago + 60)
    if path in ("service", "past_the_longest_wait"):   # the stream never brought it: the service has it
        svc.done(made[-1].sent[-1].task_id, _out("111"), ago=ago)
    else:
        _answered(rt, made, "111", ago)
    rt.runner_stale = path == "runner_replaced"
    res = await _ensure_endpoint_up(app, shape="compute")
    assert res.status == "needs_confirmation" and "job 111" in res.notice and "session_spend counts it" in res.notice
    assert _sent(made) == 1                              # no second check: it would start a block nobody confirmed
    assert res.block_state == "cold" and not rt.spend_confirmed and rt.block == Block()
    assert _billed_s(app) == pytest.approx(GONE_S, abs=1) and app.billed_block_seen and len(app.billed_on) == 1
    assert app.billed_to[(MEP_UUID, "111")] - rt.last_canary.answered_at == pytest.approx(GONE_S, abs=0.01)
    assert [(b.job, b.how, b.partition) for b in app.left_blocks] == [("111", "check", "main")]
    [row] = [j for j in ledger_session.ledger_of(app).jobs() if j["source"] == "pool_block"]   # …on the record too
    assert row["state"] == "ended" and row["clock_h"] == pytest.approx(GONE_S / 3600, abs=1e-3), row
    again = await _ensure_endpoint_up(app, shape="compute")
    assert again.status == "needs_confirmation" and _sent(made) == 1
    stop = await _stop_endpoint(app)                     # …and a stop names it once, and counts it no further
    assert stop.block_job_id == "111" and stop.notice.lower().count("scheduler job 111") == 1, stop.notice
    assert _billed_s(app) == pytest.approx(GONE_S, abs=1)


async def test_a_block_that_came_and_went_while_this_machine_slept_is_asked_about(monkeypatch):
    """The monotonic clock stops while the machine sleeps, so the answer, dated by the service, reads as from before
    the yes that its check was sent for. It is that yes's block all the same."""
    app, rt, svc, made = await _asked_for_a_block(monkeypatch)
    rt.confirmed_wall -= 960
    rt.runner._canary_sent_wall -= 960
    svc.done(made[-1].sent[-1].task_id, _out("111"), ago=900)
    res = await _ensure_endpoint_up(app, shape="compute")
    assert res.status == "needs_confirmation" and "job 111" in res.notice and _sent(made) == 1
    assert _billed_s(app) == pytest.approx(GONE_S, abs=1)


async def test_a_check_from_before_the_yes_answered_after_it_and_read_after_a_sleep_is_this_yess_block(monkeypatch):
    """The yes waits on the check that found job 100 gone, still queued. Job 111 answers it 30 s after the yes, only
    the service has that answer, and the laptop sleeps: 111 came up on this yes, so it is asked about."""
    app, rt, svc, made = await _asked_for_a_block(monkeypatch)
    await _came_up(app, rt, made, "100")
    _time_passes(app, 200)
    assert (await _ensure_endpoint_up(app, shape="compute")).status == "needs_confirmation"
    assert (await _ensure_endpoint_up(app, shape="compute", confirm_spend=True)).status == "provisioning"
    assert _sent(made) == 2
    before = _billed_s(app)
    rt.confirmed_wall -= 3600
    rt.runner._canary_sent_wall -= 3700
    svc.done(made[-1].sent[-1].task_id, _out("111"), ago=3570)
    rt.runner._looked.clear()
    res = await _ensure_endpoint_up(app, shape="compute")
    assert res.status == "needs_confirmation" and "job 111" in res.notice and _sent(made) == 2
    assert _billed_s(app) == pytest.approx(before + GONE_S, abs=2)


@pytest.mark.parametrize("when", ["before_the_yes", "after_the_yes"])
async def test_a_reaped_job_that_answers_as_this_machine_sleeps_is_counted_on(monkeypatch, when):
    """A check finds nobody 200 s after job 100 came up, so 100 is counted to then. The laptop sleeps an hour, and 100
    answers that check 30 s in. The service dates the answer by the wall clock, an hour before what was counted, though
    it came after: the rest of its idle window is counted, and it is named."""
    app, rt, svc, made = await _asked_for_a_block(monkeypatch)
    await _came_up(app, rt, made, "100")
    _time_passes(app, 200)
    assert (await _ensure_endpoint_up(app, shape="compute")).status == "needs_confirmation"
    before = _billed_s(app)
    if when == "after_the_yes":
        assert (await _ensure_endpoint_up(app, shape="compute", confirm_spend=True)).status == "provisioning"
        rt.confirmed_wall -= 3600
    rt.runner._canary_sent_wall -= 3600
    svc.done(made[-1].sent[-1].task_id, _out("100"), ago=3570)
    rt.runner._looked.clear()
    res = await _ensure_endpoint_up(app, shape="compute", confirm_spend=when == "before_the_yes")
    assert res.status == ("provisioning" if when == "before_the_yes" else "needs_confirmation")
    assert "job 100" in res.notice and "session_spend counts it" in res.notice
    assert _billed_s(app) == pytest.approx(before + GONE_S, abs=5)
    assert [(b.job, b.how) for b in app.left_blocks] == [("100", "check")]


async def test_a_block_that_lived_past_what_a_reap_counted_is_counted_on(monkeypatch):
    """Job 111, adopted from an unread answer, answers a slow check 300 s later, but only the service hears it. The clock
    takes it for gone, counted from its first answer; the next yes finds the later one, and counts the rest."""
    app, rt, svc, made = await _asked_for_a_block(monkeypatch)
    _passed(rt, 100)
    _answered(rt, made, "111", 45)
    assert (await _ensure_endpoint_up(app, shape="compute")).status == "provisioning"
    _time_passes(app, 900)
    assert (await _ensure_endpoint_up(app, shape="compute")).status == "needs_confirmation"
    assert _billed_s(app) == pytest.approx(GONE_S, abs=2)
    svc.done(made[-1].sent[-1].task_id, _out("111"), ago=645)      # 300 s after its first answer
    rt.runner._looked.clear()
    yes = await _ensure_endpoint_up(app, shape="compute", confirm_spend=True)
    assert yes.status == "provisioning" and _sent(made) == 3
    assert _billed_s(app) == pytest.approx(300 + GONE_S, abs=3)


async def test_the_next_yes_after_such_a_block_starts_one_block(monkeypatch):
    app, rt, _, made = await _asked_for_a_block(monkeypatch)
    _passed(rt, 960)
    _answered(rt, made, "111", 900)
    assert (await _ensure_endpoint_up(app, shape="compute", confirm_spend=True)).status == "needs_confirmation"
    assert (await _ensure_endpoint_up(app, shape="compute", confirm_spend=True)).status == "provisioning"
    assert _sent(made) == 2
    _answered(rt, made, "112", 0)
    up = await _ensure_endpoint_up(app, shape="compute")
    assert up.status == "up" and rt.block.job == "112" and app.left_blocks == []
    assert _billed_s(app) == pytest.approx(GONE_S, abs=5)


async def test_a_block_still_in_its_idle_window_is_asked_about_when_another_job_answers(monkeypatch):
    """Its answer is 100 s old: it is most likely up, so the check goes out. Another job answers it."""
    app, rt, svc, made = await _asked_for_a_block(monkeypatch)
    _passed(rt, 160)
    _answered(rt, made, "111", 100)
    svc.answer_all = _out("112")
    res = await _ensure_endpoint_up(app, shape="compute")
    assert res.status == "needs_confirmation" and "job 111" in res.notice and "job 112" in res.notice
    assert _sent(made) == 2 and 100 <= _billed_s(app) < 130   # 111, from its answer to the check that found it gone
    stop = await _stop_endpoint(app)
    assert "scheduler job 111" in stop.notice.lower() and stop.block_job_id == "112"


@pytest.mark.parametrize("ago", [35, 45])                # (too old to say it is up, and within CANARY_TTL_S or past it)
@pytest.mark.parametrize("then", ["it answers", "it is gone"])
async def test_a_slow_check_does_not_say_that_a_block_no_call_has_found_up_is_gone(monkeypatch, then, ago):
    """Review of the first fix: it asked again about a block that was up, after one check slower than its wait. Review
    of #459: an answer 31 to 44 s old was taken for a block up now, with no check of it, and left its mark for good."""
    app, rt, _, made = await _asked_for_a_block(monkeypatch)
    _passed(rt, 100)
    _answered(rt, made, "111", ago)
    assert await warmth._confirm_worker(app, "compute", force=False) == "provisioning"   # (a command sent, run_shell)
    assert rt.spend_confirmed and _sent(made) == 2 and rt.block.warm_confirmed_at is None
    assert ago <= _billed_s(app) < ago + 15              # it bills meanwhile, from its first answer
    if then == "it answers":
        _answered(rt, made, "111", 0)
        up = await _ensure_endpoint_up(app, shape="compute")
        assert up.status == "up" and rt.block.job == "111" and rt.block.unread is None and app.left_blocks == []
        assert ago <= _billed_s(app) < ago + 15 and _sent(made) == 2
        return
    _time_passes(app, 900)
    res = await _ensure_endpoint_up(app, shape="compute")
    assert res.status == "needs_confirmation" and "block job 111 came up" in res.notice and _sent(made) == 2
    assert _billed_s(app) == pytest.approx(GONE_S, abs=2)


async def test_a_block_still_up_goes_on_with_nothing_asked(monkeypatch):
    app, rt, svc, made = await _asked_for_a_block(monkeypatch)
    _passed(rt, 160)
    _answered(rt, made, "111", 100)
    svc.answer_all = _out("111")
    up = await _ensure_endpoint_up(app, shape="compute")
    assert up.status == "up" and rt.block.job == "111" and app.left_blocks == []
    assert 100 <= _billed_s(app) < 130                   # billed from its first answer


async def test_an_old_answer_found_after_the_calls_own_wait_is_kept_for_the_next_reader(monkeypatch):
    """The call's first look by task id fails, the one after its wait finds an answer 900 s old: not known whether the
    block is up — and the answer stays, for a stop at once or for the next call."""
    app, rt, svc, made = await _asked_for_a_block(monkeypatch)
    _passed(rt, 960)
    tid, reads = made[-1].sent[-1].task_id, []
    svc.done(tid, _out("111"), ago=900)
    table = svc.get_task_batch

    def once_down(ids):
        reads.append(ids)
        if len(reads) == 1:
            raise ConnectionError("network unreachable")
        return table(ids)

    svc.get_task_batch = once_down
    monkeypatch.setattr(runner_mod, "LOOK_EVERY_S", 0.0)
    monkeypatch.setattr(runner_mod, "_CANARY_MAX_WAIT_S", 3600.0)
    res = await _ensure_endpoint_up(app, shape="compute")
    assert res.status == "provisioning" and rt.last_canary.error == STREAM_UNKNOWN and len(reads) == 2
    late = rt.runner.canary_answer()
    assert not rt.runner.canary_pending and late.worker_job == "111"
    assert (late.via_rest, late.service, late.task_id) == (True, "success", tid)   # dated by the service's clock
    stop = await _stop_endpoint(app)
    assert stop.block_job_id == "111" and _billed_s(app) == pytest.approx(GONE_S, abs=1)


async def test_a_waits_look_leaves_an_old_answer_for_the_next_call(monkeypatch):
    _, rt, svc, _ = await _asked_for_a_block(monkeypatch)
    _passed(rt, 100)
    check = rt.runner.pending_check()
    svc.done(check.task_id, _out("111"), ago=40)
    rt.runner._looked.clear()                            # (the wait looks again after a while)
    assert (await rt.runner.look_check(check)).state == "success"
    got = rt.runner.read_check(check)
    assert got is not None and got.error == STREAM_UNKNOWN      # too old to say that the block is up
    assert (await rt.runner.stale_answer()).worker_job == "111"


@pytest.mark.parametrize("ago", [100, 900])
async def test_a_confirmed_block_replaced_with_nobody_waiting_leaves_both_counted(monkeypatch, ago):
    """Job 100 was confirmed up; a check of it was lost by the result stream and answered by job 111, read `ago` s late:
    100 is gone, and 111 is either still up (named, waiting for the user) or gone too."""
    app, rt, _, made = await _asked_for_a_block(monkeypatch)
    _answered(rt, made, "100", 0)
    assert (await _ensure_endpoint_up(app, shape="compute")).status == "up"
    _time_passes(app, 200 + ago)
    made[-1].submit(None)
    rt.runner._canary_fut = made[-1].sent[-1]           # …the check the stream lost, its answer in since
    _answered(rt, made, "111", ago)
    if ago == 900:
        rt.block.last_proof_at = time.monotonic() - 300   # (a command's: the clock presumes nothing about 100)
    before = _billed_s(app)
    res = await _ensure_endpoint_up(app, shape="compute")
    assert res.status == "needs_confirmation" and "job 100" in res.notice and "job 111" in res.notice
    assert _sent(made) == 2 and rt.block == Block()
    assert _billed_s(app) == pytest.approx(before + GONE_S, abs=2)
    stop = await _stop_endpoint(app)
    assert stop.block_job_id == "111"
    assert _billed_s(app) == pytest.approx(before + GONE_S, abs=2)


async def test_a_check_lost_on_a_runner_about_to_be_replaced_is_read_however_new_the_confirmation(monkeypatch):
    """Review of #459: with the block confirmed 20 s ago no check is due, but this runner's answers go with it."""
    app, rt, _, made = await _asked_for_a_block(monkeypatch)
    await _came_up(app, rt, made, "100")
    _time_passes(app, 20)
    made[-1].submit(None)
    rt.runner._canary_fut = made[-1].sent[-1]
    _answered(rt, made, "111", 5)
    rt.runner_stale = True
    old = rt.runner
    assert await warmth._confirm_worker(app, "compute", force=False) == "provisioning"
    assert "job 100" in rt.reap.why and "job 111" in rt.reap.why and rt.block == Block()
    old._looked_first = (object(), None, 0.0)
    old.close()
    assert old._looked_first is None


async def test_a_block_a_stop_left_that_answers_the_next_yes_unread_is_counted_on_and_asked_about(monkeypatch):
    """A stop counts job 100 to the latest it can live: past an answer it gives the next yes 300 s later. That answer
    was taken for one counted already, and dropped: the block ran on uncounted, and the next one started unasked."""
    app, rt, _, made = await _asked_for_a_block(monkeypatch)
    await _came_up(app, rt, made, "100")
    await _stop_endpoint(app)
    assert _billed_s(app) == pytest.approx(GONE_S, abs=2)
    app.billed_to = {k: t - 300 for k, t in app.billed_to.items()}
    app.job_seen_since = {k: t - 300 for k, t in app.job_seen_since.items()}
    assert (await _ensure_endpoint_up(app, shape="compute", confirm_spend=True)).status == "provisioning"
    rt = app.shapes["compute"]
    _answered(rt, made, "100", 0)
    _time_passes(app, 2 * GONE_S)
    sent = _sent(made)
    res = await _ensure_endpoint_up(app, shape="compute")
    assert res.status == "needs_confirmation" and "job 100" in res.notice and _sent(made) == sent
    assert _billed_s(app) == pytest.approx(300 + GONE_S, abs=3)      # each second of it once


@pytest.mark.parametrize("job", ["111", "100", None])
@pytest.mark.parametrize("max_blocks", [None, 2])
async def test_a_check_a_cancelled_call_left_out_is_counted_once_and_never_spends_the_next_yes(monkeypatch, job, max_blocks):
    """Job 100 is up 200 s when the user cancels a call (Esc) with its check out; a worker of `job` answers it."""
    app, rt, _, made = await _asked_for_a_block(monkeypatch)
    await _came_up(app, rt, made, "100")
    if max_blocks:
        rt.user_endpoint_config["max_blocks"] = max_blocks
    _time_passes(app, 200)
    monkeypatch.setattr(warmth, "canary_timeout_s", lambda: 5.0)
    call = asyncio.create_task(_ensure_endpoint_up(app, shape="compute"))
    while _sent(made) < 2:
        await asyncio.sleep(0.01)
    call.cancel()
    with pytest.raises(asyncio.CancelledError):
        await call
    monkeypatch.setattr(warmth, "canary_timeout_s", lambda: 0.05)
    made[-1].sent[-1].set_result(_out(job) if job else _Res(0, "HPCB_CANARY\n3.12.3 0.3.9 c1\n", ""))
    rt.runner._canary_done_at = time.monotonic()
    _time_passes(app, 900)
    res = await _ensure_endpoint_up(app, shape="compute")
    assert res.status == "needs_confirmation" and _sent(made) == 2
    if job == "111" and not max_blocks:
        assert "job 100" in res.notice and "job 111" in res.notice, res.notice
        most = GONE_S + GONE_S                             # two blocks, each to the latest it can have lived
    else:
        most = 200 + GONE_S
    assert _billed_s(app) == pytest.approx(most, abs=3)
    yes = await _ensure_endpoint_up(app, shape="compute", confirm_spend=True)
    assert yes.status == "provisioning" and _sent(made) == 3   # the yes is for a new block, and starts it
    assert _billed_s(app) == pytest.approx(most, abs=3)


@pytest.mark.parametrize("ago", [100, 900])
async def test_a_block_that_came_up_before_the_yes_is_counted_and_the_yes_goes_on(monkeypatch, ago):
    """Job 100 stopped answering, and the user was asked. The check that found it so then had the facility start job
    111, `ago` s before the user's yes: idle since, and still up or gone."""
    app, rt, _, made = await _asked_for_a_block(monkeypatch)
    await _came_up(app, rt, made, "100")
    _time_passes(app, 200)
    assert (await _ensure_endpoint_up(app, shape="compute")).status == "needs_confirmation"
    before = _billed_s(app)
    _answered(rt, made, "111", 0)
    _time_passes(app, ago)
    yes = await _ensure_endpoint_up(app, shape="compute", confirm_spend=True)
    assert yes.status == "provisioning" and rt.spend_confirmed and _sent(made) == 3
    assert yes.notice.startswith("block job 111 came up while no call was waiting") and rt.ran_unread == "", yes.notice
    assert _billed_s(app) == pytest.approx(before + GONE_S, abs=3)
    assert [b.job for b in app.left_blocks] == ["111"]    # a stop names it
    _answered(rt, made, "111" if ago == 100 else "112", 0)
    assert (await _ensure_endpoint_up(app, shape="compute")).status == "up"
    assert _billed_s(app) == pytest.approx(before + GONE_S, abs=3)   # 111 is counted that far already; 112 starts now
    _time_passes(app, 900)
    assert (await _ensure_endpoint_up(app, shape="compute")).status == "needs_confirmation"
    assert _billed_s(app) == pytest.approx(before + GONE_S + (ago if ago == 100 else GONE_S), abs=4)
