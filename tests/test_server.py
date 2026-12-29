import asyncio
import time
from pathlib import Path

import pytest
from mcp.shared.memory import create_connected_server_and_client_session

from hpc_bridge import binding
from hpc_bridge.context import Block, PendingPreauth, connected
from hpc_bridge.core import Core
from hpc_bridge.facility_manager import FacilityManager
from hpc_bridge.lifecycle import EndpointState
from hpc_bridge.profile import Profile
from hpc_bridge.runner import CanaryResult
from hpc_bridge.server import AppCtx, _ensure_endpoint_up, _run_shell, _shape_runtime, build_server, mcp
from tests.fakes import FakeFacility
from tests.support import node_block
from tests.support.runners import _DoneFuture, _FakeRunner, _PendingFuture, _Res
from tests.support.sessions import (
    _SBATCH_REFUSED,
    _confirm_slurm,
    _Ctx,
    _facilities,
    _queued_app,
    _unbound_app,
    _wait_for_the_ops,
    _warm_app,
)
from tests.test_batch_phase2a import pbs, world  # noqa: F401 - the fixtures, by name

# The Anvil SSH entry left the registry 2026-09-04 (Anvil is its multi-user endpoint there); the SSH startup-path
# tests below keep using the retired entry as a fixture.
_ANVIL_SSH_SEED = Path(__file__).parent / "catalog_fixtures" / "anvil-ssh.yaml"


async def test_ensure_endpoint_up_reports_up_when_warm():
    f = FakeFacility()
    f.workers = 1  # manager online; the canary (below) confirms a live worker
    app = AppCtx(facility=f, profile=Profile())
    app.runner_factory = lambda eid, user_endpoint_config=None, **_kw: _FakeRunner(eid, _Res(0, "", ""))
    res = await _ensure_endpoint_up(app, confirm_spend=True)
    assert res.status == "up" and res.block_state == "warm"
    assert res.endpoint_id == "fake-eid"
    assert res.notice and "worker live" in res.notice  # warm => a worker answered, not just the manager


async def test_billed_compute_result_surfaces_its_idle_and_task_bounds():
    # #21 item 2 (prevention). A billed `compute` block still idle-releases after ~600s
    # (max_idletime, min_blocks=0), but a task is no longer capped at ~110s — it runs up to the block
    # walltime, and one that outlives the sync-wait returns a poll handle (poll_task) rather than being
    # cut. The warm result names the surviving bounds and the run-foreground-don't-detach guidance.
    f = FakeFacility()
    f.workers = 1
    app = AppCtx(facility=f, profile=Profile())
    app.runner_factory = lambda eid, user_endpoint_config=None, **_kw: _FakeRunner(eid, _Res(0, "", ""))
    res = await _ensure_endpoint_up(app, confirm_spend=True)
    assert res.status == "up" and res.block_state == "warm"  # a billed block is live
    low = (res.notice or "").lower()
    assert "idle" in low, f"warm compute notice must still name the idle-release; got {res.notice!r}"
    assert "poll" in low, f"warm compute notice must name the poll-handle behaviour; got {res.notice!r}"
    assert "detach" in low, f"warm compute notice must warn against detaching long work; got {res.notice!r}"
    assert "110" not in low, f"the ~110s per-task cap is gone in item 2; got {res.notice!r}"


_REJECTED = CanaryResult(ok=False, error="GlobusAPIError: 400 user_endpoint_config failed validation")


async def test_rejected_submit_marks_runner_stale_and_surfaces_error():
    # A NON-timeout canary failure (the web service refused the submit — e.g. a user_endpoint_config
    # the endpoint's schema rejects) leaves the SDK Executor shut down; the runner must be marked
    # stale so the next call REBUILDS it rather than re-raising `Executor is shutdown` forever, and the
    # refusal must reach the caller — not vanish into a silent "allocating nodes…".
    f = FakeFacility()
    f.workers = 1
    app = AppCtx(facility=f, profile=Profile())
    built = []

    def factory(eid, user_endpoint_config=None, **_kw):
        if not (user_endpoint_config or {}).get("compute"):  # the pilot-query login runner: warm, ignore
            return _FakeRunner(eid, _Res(0, "", ""))
        r = _FakeRunner(eid, _Res(0, "", ""), canary_result=_REJECTED)
        built.append(r)
        return r

    app.runner_factory = factory
    res = await _ensure_endpoint_up(app, shape="compute", confirm_spend=True)
    assert res.status == "provisioning"
    assert "failed validation" in (res.notice or ""), f"the refusal must be surfaced; got {res.notice!r}"
    assert "not a queue wait" in (res.notice or "").lower()
    rt = _shape_runtime(app, "compute")
    assert rt.last_canary is _REJECTED  # failures are kept, not dropped
    assert rt.runner_stale is True
    # next call: the bricked runner is closed and a fresh one built (not the same shut-down Executor)
    await _ensure_endpoint_up(app, shape="compute", confirm_spend=True)
    assert len(built) == 2 and built[0].closed is True


async def test_timeout_canary_stays_a_quiet_cold_start():
    # a plain timeout IS the normal cold-start wait: no error suffix, no runner rebuild
    f = FakeFacility()
    f.workers = 1
    app = AppCtx(facility=f, profile=Profile())
    built = []

    def factory(eid, user_endpoint_config=None, **_kw):
        if not (user_endpoint_config or {}).get("compute"):  # the pilot-query login runner: warm, ignore
            return _FakeRunner(eid, _Res(0, "", ""))
        r = _FakeRunner(eid, _Res(0, "", ""), canary_result=CanaryResult(ok=False, error="timeout"))
        built.append(r)
        return r

    app.runner_factory = factory
    res = await _ensure_endpoint_up(app, shape="compute", confirm_spend=True)
    assert res.status == "provisioning"
    assert "last dispatch failed" not in (res.notice or "")
    assert _shape_runtime(app, "compute").runner_stale is False
    await _ensure_endpoint_up(app, shape="compute", confirm_spend=True)
    assert len(built) == 1  # same runner reused — a cold block is not a broken runner


async def test_run_shell_cold_outcome_carries_dispatch_error():
    f = FakeFacility()
    f.workers = 1
    app = AppCtx(facility=f, profile=Profile())
    app.runner_factory = lambda eid, user_endpoint_config=None, **_kw: _FakeRunner(
        eid, _Res(0, "", ""), canary_result=_REJECTED
    )
    _shape_runtime(app, "compute").spend_confirmed = True
    out = await _run_shell(app, "echo hi", shape="compute")
    assert out.phase == "cold_start"
    assert "failed validation" in (out.notice or "")


async def test_ensure_endpoint_up_provisioning_when_manager_up_but_worker_cold():
    # The canary gap: manager_online() True but no worker answers -> NOT warm. Without the
    # canary this wrongly reported 'up' and the next run_shell 124'd on a cold start.
    f = FakeFacility()
    f.workers = 1
    app = AppCtx(facility=f, profile=Profile())
    app.runner_factory = lambda eid, user_endpoint_config=None, **_kw: _FakeRunner(
        eid, _Res(0, "", ""), canary_result=CanaryResult(ok=False, error="timeout")
    )
    res = await _ensure_endpoint_up(app, confirm_spend=True)
    assert res.status == "provisioning" and res.block_state == "provisioning"
    assert res.notice and "allocating" in res.notice.lower()


async def test_ensure_endpoint_up_reports_provisioning_when_cold():
    f = FakeFacility()
    f.workers = 0
    app = AppCtx(facility=f, profile=Profile())
    res = await _ensure_endpoint_up(app, confirm_spend=True)
    assert res.status == "provisioning"
    assert res.notice and "allocating" in res.notice.lower()


async def test_server_registers_ensure_endpoint_up_tool():
    tools = await mcp.list_tools()
    assert any(t.name == "ensure_endpoint_up" for t in tools)


async def test_run_shell_warm_returns_complete_outcome():
    f = FakeFacility()
    f.workers = 1
    app = AppCtx(facility=f, profile=Profile())
    app.runner_factory = lambda eid, user_endpoint_config=None, **_kw: _FakeRunner(eid, _Res(0, "hi\n", ""))
    _confirm_slurm(app)
    out = await _run_shell(app, "echo hi")
    assert out.phase == "complete"
    assert out.exit_code == 0 and out.stdout == "hi\n"
    assert out.block_state == "warm"


async def test_run_shell_tool_hands_the_agent_the_marked_end_and_keeps_the_internal_result_whole():
    from hpc_bridge import server
    from hpc_bridge.runner import MAX_OUTPUT_CHARS

    long = "".join(f"row {i}\n" for i in range(1, 5001))  # ~38,900 chars: over the cap
    app = _warm_app(long, "boom\n", rc=1)
    internal = await _run_shell(app, "cat rows")
    assert internal.stdout == long and internal.notice is None  # what the pilot probe / allocation parsers read
    out = await server.run_shell("cat rows", _Ctx(app))
    assert out.phase == "complete" and out.exit_code == 1
    assert out.stdout.startswith("[hpc-bridge: stdout too long — showing only its last ")
    assert out.stdout.endswith("row 5000\n") and len(out.stdout) < MAX_OUTPUT_CHARS + 200
    assert out.stderr_snippet == "boom\n"
    assert out.notice and out.notice.startswith("stdout too long for one result")  # reaches the agent


@pytest.mark.parametrize("tool,impl,args", [
    ("poll_task", "_poll_task", ("t1",)), ("reset_session", "_reset_session", ()),
])
async def test_poll_task_and_reset_session_tools_hand_the_agent_the_marked_end(monkeypatch, tool, impl, args):
    from hpc_bridge import server

    long = "".join(f"row {i}\n" for i in range(1, 5001))

    async def fake(app, *a, **k):
        return server.ShellOutcome(phase="complete", exit_code=0, stdout=long, block_state="warm")

    monkeypatch.setattr(f"hpc_bridge.commands.{impl}", fake)
    out = await getattr(server, tool)(*args, ctx=_Ctx(_unbound_app()))
    assert out.stdout.startswith("[hpc-bridge: stdout too long") and out.stdout.endswith("row 5000\n")
    assert out.notice and out.notice.startswith("stdout too long for one result")


async def test_run_shell_cold_returns_cold_start():
    f = FakeFacility()
    f.workers = 0
    app = AppCtx(facility=f, profile=Profile())
    _confirm_slurm(app)  # spend ack'd, so we reach the cold-block path (not the spend floor)
    out = await _run_shell(app, "echo hi")
    assert out.phase == "cold_start"
    assert out.notice and "allocating" in out.notice.lower()


async def test_run_shell_cold_start_when_worker_not_registered():
    # Manager online but the canary fails -> cold_start, and the command must NOT be dispatched
    # into the void (no run() call) where it would hang for the full dispatch timeout.
    f = FakeFacility()
    f.workers = 1
    app = AppCtx(facility=f, profile=Profile())
    runner = _FakeRunner("fake-eid", _Res(0, "", ""), canary_result=CanaryResult(ok=False, error="timeout"))
    app.runner_factory = lambda eid, user_endpoint_config=None, **_kw: runner
    _confirm_slurm(app)
    out = await _run_shell(app, "echo hi")
    assert out.phase == "cold_start"
    assert runner.canaries == 1 and runner.commands == []  # canaried, never dispatched


async def test_canary_ttl_skips_repeat_canary_on_hot_path():
    # Two run_shells in quick succession: the first canaries, the second trusts the <45s TTL
    # (and a successful dispatch refreshes it) so interactive bursts don't pay the round-trip.
    f = FakeFacility()
    f.workers = 1
    app = AppCtx(facility=f, profile=Profile())
    runner = _FakeRunner("fake-eid", _Res(0, "ok\n", ""))
    app.runner_factory = lambda eid, user_endpoint_config=None, **_kw: runner
    _confirm_slurm(app)
    await _run_shell(app, "echo a")
    await _run_shell(app, "echo b")
    assert runner.canaries == 1  # second call skipped the canary
    assert len(runner.commands) == 2  # both commands still dispatched


async def test_run_shell_login_shape_uses_localprovider_config():
    f = FakeFacility()
    f.workers = 1
    app = AppCtx(facility=f, profile=Profile())
    seen = {}

    def factory(eid, user_endpoint_config=None, **_kw):
        seen["uec"] = user_endpoint_config
        return _FakeRunner(eid, _Res(0, "", ""))

    app.runner_factory = factory
    await _run_shell(app, "echo hi", shape="login")
    assert seen["uec"]["provider_type"] == "LocalProvider"


async def test_two_shapes_keep_independent_runners():
    f = FakeFacility()
    f.workers = 1
    app = AppCtx(facility=f, profile=Profile())
    app.runner_factory = lambda eid, user_endpoint_config=None, **_kw: _FakeRunner(eid, _Res(0, "", ""))
    await _run_shell(app, "echo a", shape="login")
    await _run_shell(app, "echo b", shape="compute")
    assert set(app.shapes) == {"login", "compute"}
    assert app.shapes["login"].runner is not app.shapes["compute"].runner


async def test_server_registers_run_shell_tool():
    tools = await mcp.list_tools()
    assert any(t.name == "run_shell" for t in tools)


async def test_run_shell_wraps_command_with_session_shim():
    f = FakeFacility()
    f.workers = 1
    app = AppCtx(facility=f, profile=Profile())
    runner = _FakeRunner("fake-eid", _Res(0, "", ""))
    app.runner_factory = lambda eid, user_endpoint_config=None, **_kw: runner
    _confirm_slurm(app)
    await _run_shell(app, "make", session_id="s1")
    sent = runner.commands[-1]
    assert "sessions/s1" in sent  # routed through the session dir
    assert ".cwd" in sent  # shim rehydrates/persists cwd
    assert "base64 -d" in sent  # command carried inertly, not raw


async def test_reset_session_dispatches_reset_command():
    from hpc_bridge.server import _reset_session

    f = FakeFacility()
    f.workers = 1
    app = AppCtx(facility=f, profile=Profile())
    runner = _FakeRunner("fake-eid", _Res(0, "", ""))
    app.runner_factory = lambda eid, user_endpoint_config=None, **_kw: runner
    _confirm_slurm(app)
    await _reset_session(app, "s1")
    sent = runner.commands[-1]
    assert sent.startswith("rm -f")
    assert "sessions/s1" in sent


async def test_server_registers_reset_session_tool():
    tools = await mcp.list_tools()
    assert any(t.name == "reset_session" for t in tools)


async def test_run_shell_rejects_traversal_session_id():
    import pytest

    f = FakeFacility()
    f.workers = 1
    app = AppCtx(facility=f, profile=Profile())
    app.runner_factory = lambda eid, user_endpoint_config=None, **_kw: _FakeRunner(eid, _Res(0, "", ""))
    with pytest.raises(ValueError):
        await _run_shell(app, "echo hi", session_id="../../etc")


async def test_byo_endpoint_skips_provisioning():
    # HPC_BRIDGE_ENDPOINT_ID seeds the state, so the server dispatches to an existing
    # endpoint and never provisions a local one (the macOS / remote-endpoint path).
    f = FakeFacility()
    f.workers = 1
    app = AppCtx(facility=f, profile=Profile(), state=EndpointState(endpoint_id="byo-uuid"))
    app.runner_factory = lambda eid, user_endpoint_config=None, **_kw: _FakeRunner(eid, _Res(0, "", ""))
    res = await _ensure_endpoint_up(app, confirm_spend=True)
    assert res.status == "up" and res.endpoint_id == "byo-uuid"
    assert f.provisioned is False


def test_env_endpoint_id_reads_and_trims(monkeypatch):
    from hpc_bridge.server import _env_endpoint_id

    monkeypatch.delenv("HPC_BRIDGE_ENDPOINT_ID", raising=False)
    assert _env_endpoint_id() is None
    monkeypatch.setenv("HPC_BRIDGE_ENDPOINT_ID", "  ep-42  ")
    assert _env_endpoint_id() == "ep-42"
    monkeypatch.setenv("HPC_BRIDGE_ENDPOINT_ID", "   ")
    assert _env_endpoint_id() is None


async def test_ensure_endpoint_up_reports_down_on_provision_failure():
    # A non-Linux host (or any provisioning error) yields a structured 'down', not a crash.
    class BoomFacility(FakeFacility):
        async def provision(self, profile):
            raise RuntimeError("globus-compute-endpoint runs only on Linux")

    app = AppCtx(facility=BoomFacility(), profile=Profile())  # cold -> provisions -> boom
    res = await _ensure_endpoint_up(app, confirm_spend=True)
    assert res.status == "down"
    assert res.notice and "Linux" in res.notice


# --- a stop decided by its evidence ----------------------------------------------------------------------------------


async def test_a_stop_says_a_batch_submit_of_unknown_fate(monkeypatch):
    # a batch submit of unknown fate, which the service may have queued: the stop of a block behind Globus Compute says
    # it (live_work.unknown_note), as what may start a block there after the stop
    from hpc_bridge import live_work
    from hpc_bridge.server import _stop_endpoint

    app = _warm_app("")
    assert (await _ensure_endpoint_up(app)).status == "up"
    monkeypatch.setattr(live_work, "unknown_note", lambda _app: "batch-1 has 3 submit(s) of unknown fate (row(s) 0, 1, 2)")
    st = await _stop_endpoint(app)
    assert st.status == "draining" and st.spend_stopped is not True, st
    assert "Also: batch-1 has 3 submit(s) of unknown fate (row(s) 0, 1, 2)." in (st.notice or ""), st.notice
    monkeypatch.setattr(live_work, "unknown_note", lambda _app: None)      # nothing of ours queued
    st = await _stop_endpoint(app)
    assert "Also:" not in (st.notice or ""), st.notice


@pytest.mark.parametrize("kind,queue,refusal", [("world", "main", "Invalid account"), ("pbs", "workq", "Unknown queue")])
async def test_stop_after_a_rejected_submission_is_down_and_says_nothing_was_created(kind, queue, refusal, request):
    from hpc_bridge.server import _stop_endpoint

    w = request.getfixturevalue(kind)
    w.sched.knob(refuse=True)
    res = await node_block.yes(w, partition=queue, walltime="01:00:00")
    assert res.status == "down" and "REJECTED" in res.notice and refusal in res.notice, res
    stop = await _stop_endpoint(w.app)
    # nothing was created: the words agree with the refusal instead of saying a block was released or may still bill
    assert (stop.status, stop.spend_stopped) == ("down", True) and "there was nothing to cancel" in stop.notice, stop
    assert "released" not in stop.notice and "may still bill" not in stop.notice, stop.notice
    assert not [c for c in w.sched.calls() if c[0] in ("scancel", "qdel")]


async def test_a_rejected_submission_voids_the_spend_confirmation(monkeypatch):
    f = FakeFacility()
    f.workers = 1
    app = AppCtx(facility=f, profile=Profile())
    runner = _FakeRunner("fake-eid", _Res(0, "", ""), canary_result=CanaryResult(ok=False, error=_SBATCH_REFUSED))
    app.runner_factory = lambda eid, user_endpoint_config=None, **_kw: runner
    assert (await _ensure_endpoint_up(app, partition="debug", confirm_spend=True)).status == "down"
    canaries = runner.canaries
    res = await _ensure_endpoint_up(app)
    assert res.status == "needs_confirmation" and runner.canaries == canaries     # asked again; nothing resubmitted
    assert "REJECTED the last block submission, on partition 'debug'" in res.notice
    assert "repeats a request the scheduler refuses" in res.notice
    res2 = await _ensure_endpoint_up(app, confirm_spend=True)                    # the user confirms: a resubmit
    assert runner.canaries == canaries + 1 and res2.status == "down" and "REJECTED" in res2.notice


async def test_run_shell_surfaces_a_rejection_and_voids_the_confirmation_too(monkeypatch):
    # run_shell's own provisioning can meet the rejection first: it answers REJECTED (failed), and then asks again too
    f = FakeFacility()
    f.workers = 1
    app = AppCtx(facility=f, profile=Profile())
    runner = _FakeRunner("fake-eid", _Res(0, "", ""), canary_result=CanaryResult(ok=False, error="timeout"))
    app.runner_factory = lambda eid, user_endpoint_config=None, **_kw: runner
    assert (await _ensure_endpoint_up(app, confirm_spend=True)).status == "provisioning"
    runner._canary = CanaryResult(ok=False, error=_SBATCH_REFUSED)
    out = await _run_shell(app, "hostname")
    assert out.phase == "failed" and "REJECTED" in out.notice and runner.commands == []
    canaries = runner.canaries
    again = await _run_shell(app, "hostname")
    assert again.phase == "needs_confirmation" and "REJECTED the last block submission" in again.notice
    assert runner.canaries == canaries and runner.commands == []


@pytest.mark.slow
@pytest.mark.parametrize("kind,fails,said", [
    ("world", {"down": ["scancel"]}, "the scheduler refused the cancel (scancel:"),
    ("pbs", {"down": ["qdel"]}, "the scheduler refused the cancel (qdel:"),
    ("world", {"down": ["squeue"]}, "the cancel went, and the scheduler's listing could not be read"),
    ("pbs", {"down": ["qselect"]}, "the cancel went, and the scheduler's listing could not be read"),
    ("world", {"cancel_lag": 10_000}, "the cancel went, and the scheduler still lists the job"),
    ("pbs", {"cancel_lag": 10_000}, "the cancel went, and the scheduler still lists the job")])
async def test_a_failed_scheduler_command_is_said_as_one_not_a_cold_channel(kind, fails, said, request, monkeypatch):
    # Review r2, S1: "release failed: squeue could not be read" was answered as "the login release channel was cold …
    # (the channel is warming)"
    from hpc_bridge import counterpart_driver
    from hpc_bridge.server import _stop_endpoint

    w = request.getfixturevalue(kind)
    monkeypatch.setattr(counterpart_driver, "RELEASE_S", 0.3)
    native = (await node_block.up(w, partition="workq" if kind == "pbs" else "main", walltime="01:00:00")).block_job_id
    w.sched.knob(**fails)
    res = await _stop_endpoint(w.app)
    assert res.status == "draining" and res.spend_stopped is not True
    assert said in res.notice and f"The block's job {native} may still bill" in res.notice, res.notice
    assert "cold" not in res.notice and "warming" not in res.notice
    w.sched.knob(down=[], cancel_lag=0)
    w.sched.set(native, cancel_reads=0)
    res = await _stop_endpoint(w.app)                                      # the next one, the scheduler answering again
    assert (res.status, res.spend_stopped) == ("down", True), res


# --- a stop keeps to its time, whoever holds the endpoint and whatever does not answer --------------------------------


@pytest.mark.slow
@pytest.mark.parametrize("hangs", ["every command", "the listing after the cancel"])
async def test_the_whole_stop_call_is_bounded(world, monkeypatch, hangs):  # noqa: F811
    # Review: the call must end well inside a client's 300 s tool timeout, a login node that does not answer included
    import asyncio

    from hpc_bridge import config, sched_channel, stopping
    from hpc_bridge.server import _stop_endpoint

    begin = node_block.yes if hangs == "every command" else node_block.up  # (only a job that runs is listed on)
    native = (await begin(world, partition="main", walltime="01:00:00")).block_job_id
    real = sched_channel._login

    async def stuck(app, cmd):
        if hangs == "every command" or "HPCB_LIST_END" in cmd:
            await asyncio.sleep(5)
        return await real(app, cmd)

    if hangs != "every command":
        world.sched.knob(cancel_lag=10_000)                                # the cancelled job is listed for a while
    with monkeypatch.context() as m:
        m.setattr(config, "STOP_CALL_BUDGET_S", 0.5)
        m.setattr(stopping, "STOP_AFTER_S", 0.5)                           # its last read of the ledger's jobs
        m.setattr(sched_channel, "_login", stuck)
        t0 = time.monotonic()
        res = await _stop_endpoint(world.app)
        took = time.monotonic() - t0
    assert res.status == "draining" and res.spend_stopped is not True and native in res.notice
    assert ("the cancel may have gone" if hangs == "every command" else "the cancel went") in res.notice, res.notice
    assert took < 3, took
    world.sched.knob(cancel_lag=0)
    world.sched.set(native, cancel_reads=0)
    res = await _stop_endpoint(world.app)                                  # the login node answers again
    assert (res.status, res.spend_stopped, world.sched.job(native)["state"]) == ("down", True, "CANCELLED"), res


async def test_a_connect_to_another_facility_keeps_one_with_a_check_queued(monkeypatch):
    """The check of the first facility stays tracked where it is, and the answer names that facility as still up."""
    from hpc_bridge import connect, elsewhere
    from hpc_bridge.facility.base import EndpointHandle
    from tests.fakes import FakeCatalog, fake_entry

    app, _runner = _queued_app()
    assert (await _ensure_endpoint_up(app, confirm_spend=True)).status == "provisioning"
    first = app.on(app.here)

    class _Other(FakeFacility):
        async def provision(self, profile):
            return EndpointHandle(endpoint_id="other-eid", name="other", reused=False)

    other = _Other()
    other.workers = 1
    monkeypatch.setattr(binding, "make_catalog", lambda: FakeCatalog([fake_entry(id="anvil", facility_key="purdue")]))
    monkeypatch.setattr(binding, "_facility_from_entry", lambda e, *, account, **_: other)

    async def run_login(cmd):
        from hpc_bridge.models import ShellOutcome
        return ShellOutcome(phase="complete", block_state="warm", exit_code=0, stdout="")

    res = await connect._connect_facility(app, "anvil", run_login=run_login)
    assert app.state.endpoint_id == "other-eid"
    assert first.state.endpoint_id == "fake-eid" and first.shapes["compute"].spend_confirmed
    (kept,) = elsewhere.held(app)
    assert (kept.facility, kept.endpoint_id, kept.block_state) == ("fake", "fake-eid", "provisioning")
    assert kept.stop in res.notice


@pytest.mark.slow
async def test_the_budget_covers_a_lock_another_operation_holds(world, monkeypatch):  # noqa: F811
    # Review r2, item 5: the two lock waits and the liveness check were outside the 180 s budget
    import asyncio

    from hpc_bridge import config, stopping
    from hpc_bridge.server import _stop_endpoint

    app = world.app
    native = (await node_block.yes(world, partition="main", walltime="01:00:00")).block_job_id
    monkeypatch.setattr(config, "STOP_CALL_BUDGET_S", 0.6)
    monkeypatch.setattr(stopping, "STOP_AFTER_S", 0.5)                     # its last read of the ledger's jobs
    await app.lock.acquire()                                               # e.g. a bring-up over SSH holding it
    try:
        t0 = time.monotonic()
        res = await asyncio.wait_for(_stop_endpoint(app), 5)
    finally:
        app.lock.release()
    assert time.monotonic() - t0 < 2 and res.status == "draining" and res.spend_stopped is not True
    assert "another hpc-bridge operation holds this endpoint" in res.notice and "compute" in app.shapes
    assert world.sched.job(native)["state"] == "PENDING"                   # nothing was cancelled


def test_a_stop_the_lock_held_off_says_so_word_for_word():
    from hpc_bridge.stopping import _lock_busy_status

    app = AppCtx(facility=FakeFacility(), profile=Profile())
    tail = ("Spend is NOT confirmed stopped: another hpc-bridge operation holds this endpoint (for example a bring-up "
            "over SSH, or a long provisioning call), and this stop could not finish within its time. Call "
            "stop_endpoint again in a little while. The login endpoint stays online for reuse.")
    res = _lock_busy_status(app, "eid-1", released=None)
    assert (res.status, res.block_state, res.endpoint_id, res.notice) == ("draining", "cold", "eid-1", tail)
    res = _lock_busy_status(app, "eid-1", released="released 4")
    assert res.notice == "The block's job is gone (released 4). " + tail


def test_every_unconfirmed_notice_call_passes_exactly_its_templates_words():
    # str.format is checked by neither ruff nor mypy: a word missing from a call is a KeyError only on that stop path,
    # and a word its template never names is dropped silently. Every call passes exactly what its template names, and
    # every reason in the table is used.
    import ast
    import string

    from hpc_bridge import stopping

    tree = ast.parse(Path(stopping.__file__).read_text())
    calls = [n for n in ast.walk(tree)
             if isinstance(n, ast.Call) and isinstance(n.func, ast.Name) and n.func.id == "_unconfirmed_notice"]
    assert calls
    for call in calls:
        reason = call.args[0]
        assert isinstance(reason, ast.Constant) and reason.value in stopping._UNCONFIRMED, ast.unparse(call)
        wanted = {field for _, field, _, _ in string.Formatter().parse(stopping._UNCONFIRMED[reason.value]) if field}
        assert {k.arg for k in call.keywords} == wanted, f"line {call.lineno}: {ast.unparse(call)}"
    assert {c.args[0].value for c in calls} == set(stopping._UNCONFIRMED)


async def test_the_budget_covers_the_liveness_check(world, monkeypatch):  # noqa: F811
    # …which a stop makes when its cancel did not go: is the login endpoint online at all?
    import asyncio

    from hpc_bridge import config
    from hpc_bridge.server import _stop_endpoint

    native = (await node_block.yes(world, partition="main", walltime="01:00:00")).block_job_id
    monkeypatch.setattr(config, "STOP_CALL_BUDGET_S", 0.6)
    asked = []

    async def slow_status(eid):
        asked.append(eid)
        await asyncio.sleep(30)
        return True

    node_block.login_down(monkeypatch)
    monkeypatch.setattr(world.app.facility, "manager_online", slow_status)
    t0 = time.monotonic()
    res = await asyncio.wait_for(_stop_endpoint(world.app), 5)
    assert time.monotonic() - t0 < 3 and asked and res.status == "draining"
    assert f"the cancel did not go (ConnectionError: the login shape did not answer). The block's job {native} may still bill" \
        in res.notice


# --- a test never writes the real state directory --------------------------------------------------------------------

def test_a_test_never_reaches_the_real_state_dir(monkeypatch):
    from hpc_bridge import state

    monkeypatch.delenv("HPC_BRIDGE_STATE_DIR", raising=False)
    with pytest.raises(RuntimeError, match=r"real ~/\.hpc-bridge"):
        state._state_dir()


def test_the_guard_is_hpc_bridges_own_flag_not_running_under_pytest(monkeypatch):
    # Review (final): PYTEST_CURRENT_TEST is inherited by child processes — a third party's pytest-driven agent eval
    # that launches hpc-bridge would have had every state access refused
    from pathlib import Path

    from hpc_bridge import state

    monkeypatch.delenv("HPC_BRIDGE_STATE_DIR", raising=False)
    monkeypatch.delenv("HPC_BRIDGE_TEST_GUARD", raising=False)
    assert "PYTEST_CURRENT_TEST" in __import__("os").environ
    assert state._state_dir() == Path.home() / ".hpc-bridge"                # read, never created here


# --- teardown --------------------------------------------------------------------------------------------------------


async def test_teardown_endpoint_stops_manager_and_clears_state(monkeypatch):
    # teardown_endpoint (the explicit "destroy it") releases the block, calls the facility teardown
    # (gce stop + delete), and clears ALL shape/state so a stray run_shell can't revive a stale endpoint.
    from hpc_bridge.models import ShellOutcome
    from hpc_bridge.server import ShapeRuntime, _teardown_endpoint

    torn = []
    wiped = []

    class _F(FakeFacility):
        async def teardown(self, eid, *, wipe_credentials=False):
            torn.append(eid)
            wiped.append(wipe_credentials)

    app = AppCtx(facility=_F(), profile=Profile(), state=EndpointState(endpoint_id="eid-1"))
    slurm_runner = _FakeRunner("eid-1", _Res(0, "", ""))
    app.shapes["compute"] = ShapeRuntime(user_endpoint_config={"compute": True}, runner=slurm_runner)
    app.shapes["login"] = ShapeRuntime(user_endpoint_config={"provider_type": "LocalProvider"})

    async def fake_run_shell(a, command, session_id="default", shape="compute"):
        return ShellOutcome(phase="complete", exit_code=0, stdout="released 1\n", block_state="warm")

    monkeypatch.setattr("hpc_bridge.commands._run_shell", fake_run_shell)
    res = await _teardown_endpoint(app)
    assert torn == ["eid-1"]  # the facility teardown (gce stop + delete) was invoked
    assert wiped == [True]  # and the seeded Globus token copy on the login node goes with it (review 2026-09-04, B-03)
    assert res.status == "down" and "torn down" in (res.notice or "")
    assert app.shapes == {} and app.state.endpoint_id is None  # ALL state cleared (no stale revive)
    assert slurm_runner.closed


async def test_teardown_on_a_one_time_code_facility_asks_for_the_code_before_any_ssh(monkeypatch):
    # Teardown is the one post-bootstrap op that must SSH the login node. On an mfa-otp facility with no shared
    # connection open it must ask for the code FIRST (the connect handoff), not let stop/delete fail their
    # BatchMode logins and then report "DELETE FAILED" about an endpoint that is still running.
    from hpc_bridge import connect
    from hpc_bridge.facility.remote import SshTarget
    from hpc_bridge.models import ShellOutcome
    from hpc_bridge.server import ShapeRuntime, _teardown_endpoint

    torn = []
    target = SshTarget(host="login02.expanse.sdsc.edu", user="u", control_dir="/tmp/cm",
                       host_key_alias="login.expanse.sdsc.edu")

    class _F(FakeFacility):
        auth_method = "mfa-otp"

        class cli:  # mirrors RemoteEndpointCLI's attribute shape (lower-case on purpose)
            pass

        async def teardown(self, eid, *, wipe_credentials=False):
            torn.append(eid)

    _F.cli.target = target
    app = AppCtx(facility=_F(), profile=Profile(), state=EndpointState(endpoint_id="eid-1"))
    app.machine = "expanse"
    slurm_runner = _FakeRunner("eid-1", _Res(0, "", ""))
    app.shapes["compute"] = ShapeRuntime(user_endpoint_config={"compute": True}, runner=slurm_runner)
    app.shapes["login"] = ShapeRuntime(user_endpoint_config={"provider_type": "LocalProvider"})

    async def fake_run_shell(a, command, session_id="default", shape="compute"):
        return ShellOutcome(phase="complete", exit_code=0, stdout="released 1\n", block_state="warm")

    monkeypatch.setattr("hpc_bridge.commands._run_shell", fake_run_shell)
    monkeypatch.setattr(connect, "_master_alive", lambda t: False)
    res = await _teardown_endpoint(app)
    assert torn == []  # no SSH op was attempted
    assert res.status == "up" and res.endpoint_id == "eid-1" and "STILL RUNNING" in res.notice
    assert "complete_preauth" in res.notice and "teardown_endpoint again" in res.notice
    # the user's own terminal first, and the call to make again is the teardown — never "call connect_facility again"
    # then "Then call teardown_endpoint again" (review round 1)
    notice = res.notice
    assert notice.index(target.preauth_command()) < notice.index("complete_preauth(code)"), notice
    assert "connect_facility again" not in notice and notice.count("call teardown_endpoint again") == 1, notice
    assert app.pending_preauth == {("", "expanse"): PendingPreauth(target, "teardown_endpoint()")}
    assert app.state.endpoint_id == "eid-1" and "login" in app.shapes  # nothing cleared: the endpoint is still up
    # with the connection open (the code went through) the same call finishes the job
    monkeypatch.setattr(connect, "_master_alive", lambda t: True)
    res = await _teardown_endpoint(app)
    assert torn == ["eid-1"] and res.status == "down" and app.state.endpoint_id is None


async def test_teardown_hands_back_tearing_down_when_the_login_node_ops_outlive_the_wait(monkeypatch):
    # Expanse live 2026-09-04: gce stop + delete took ~3 min and the tool call fell into the client's 120 s
    # background rescue. The ops now run in a server-side task: one call waits a bounded time and returns
    # `tearing_down`; the next call reports the finished result and the state is cleared only then.
    import asyncio

    from hpc_bridge.models import ShellOutcome
    from hpc_bridge.server import ShapeRuntime, _teardown_endpoint

    release = asyncio.Event()
    torn = []

    class _F(FakeFacility):
        async def teardown(self, eid, *, wipe_credentials=False):
            await release.wait()
            torn.append(eid)
            return {"deleted": True, "credentials_wiped": True, "ssh_kept": "ssh -O exit -- h.example.edu"}

    app = AppCtx(facility=_F(), profile=Profile(), state=EndpointState(endpoint_id="eid-1"))
    app.shapes["login"] = ShapeRuntime(user_endpoint_config={"provider_type": "LocalProvider"})

    async def fake_run_shell(a, command, session_id="default", shape="compute"):
        return ShellOutcome(phase="complete", exit_code=0, stdout="released 0\n", block_state="warm")

    monkeypatch.setattr("hpc_bridge.commands._run_shell", fake_run_shell)
    monkeypatch.setenv("HPC_BRIDGE_TEARDOWN_WAIT_S", "0.05")
    res = await _teardown_endpoint(app)
    assert res.status == "tearing_down" and res.endpoint_id == "eid-1" and "call teardown_endpoint again" in res.notice.lower()
    assert torn == [] and app.teardown_task is not None and app.state.endpoint_id == "eid-1"  # in flight; nothing cleared
    res = await _teardown_endpoint(app)  # still running: waits again, same answer, does NOT start a second teardown
    assert res.status == "tearing_down" and torn == []
    release.set()
    _wait_for_the_ops(monkeypatch)
    res = await _teardown_endpoint(app)
    assert res.status == "down" and torn == ["eid-1"] and app.teardown_task is None
    assert "shared SSH connection was left open" in res.notice and "was closed" not in res.notice
    assert app.shapes == {} and app.state.endpoint_id is None  # cleared once the ops finished


async def test_finished_teardown_does_not_clear_a_facility_bound_meanwhile(monkeypatch):
    # the agent was told not to connect meanwhile; if it does anyway, the late teardown must not wipe the NEW binding
    import asyncio

    from hpc_bridge.models import ShellOutcome
    from hpc_bridge.server import ShapeRuntime, _teardown_endpoint

    release = asyncio.Event()

    class _F(FakeFacility):
        async def teardown(self, eid, *, wipe_credentials=False):
            await release.wait()
            return {"deleted": True, "credentials_wiped": False}

    app = AppCtx(facility=_F(), profile=Profile(), state=EndpointState(endpoint_id="eid-1"))
    app.shapes["login"] = ShapeRuntime(user_endpoint_config={"provider_type": "LocalProvider"})

    async def fake_run_shell(a, command, session_id="default", shape="compute"):
        return ShellOutcome(phase="complete", exit_code=0, stdout="released 0\n", block_state="warm")

    monkeypatch.setattr("hpc_bridge.commands._run_shell", fake_run_shell)
    monkeypatch.setenv("HPC_BRIDGE_TEARDOWN_WAIT_S", "0.05")
    assert (await _teardown_endpoint(app)).status == "tearing_down"
    app.state = EndpointState(endpoint_id="eid-2")  # a connect_facility meanwhile bound a fresh endpoint
    app.shapes["login"] = ShapeRuntime(user_endpoint_config={"provider_type": "LocalProvider"})
    release.set()
    _wait_for_the_ops(monkeypatch)
    res = await _teardown_endpoint(app)
    assert res.status == "down" and res.endpoint_id == "eid-1"
    assert app.state.endpoint_id == "eid-2" and "login" in app.shapes  # the new binding survives


# -- the HPC_BRIDGE_TEARDOWN_WAIT_S test seam (config.teardown_wait_s) -------------------------------------------------
# The agentic scenario `teardown_slow_fs` shortens the wait so the server-task path (`tearing_down`, then a call again)
# shows on the fake cluster, whose whole teardown takes ~5 s — inside the 60 s default, so it never answered
# `tearing_down` live.

@pytest.mark.parametrize(("raw", "want", "said"), [
    (None, 60.0, False), ("", 60.0, False), ("  ", 60.0, False), ("1", 1.0, False), (" 2.5 ", 2.5, False),
    ("0", 0.0, False), ("60", 60.0, False),
    ("abc", 60.0, True), ("0x10", 60.0, True),    # not a number: the default, said once (not at every call)
    ("-1", 60.0, True),                           # below the range: the default
    ("600", 60.0, True),                          # longer would risk the MCP client's tool window: capped
    ("inf", 60.0, True), ("nan", 60.0, True)])
def test_the_teardown_wait_seam_only_shortens_the_wait_within_bounds(monkeypatch, capsys, raw, want, said):
    from hpc_bridge import config
    from hpc_bridge.config import TEARDOWN_WAIT_S, teardown_wait_s
    monkeypatch.setattr(config, "_TEARDOWN_SEAM_NOTED", set())
    if raw is None:
        monkeypatch.delenv("HPC_BRIDGE_TEARDOWN_WAIT_S", raising=False)
    else:
        monkeypatch.setenv("HPC_BRIDGE_TEARDOWN_WAIT_S", raw)
    assert TEARDOWN_WAIT_S == 60.0 and teardown_wait_s() == want
    err = capsys.readouterr().err
    assert ("is not a number of seconds in [0, 60]" in err) is said and len(err.splitlines()) == int(said)
    teardown_wait_s()
    assert capsys.readouterr().err == ""   # said once, not at every teardown call


@pytest.mark.slow
@pytest.mark.parametrize(("raw", "want"), [(None, 60.0), ("1", 1.0), ("0.05", 0.05)])
async def test_one_teardown_call_waits_as_long_as_the_seam_says(monkeypatch, raw, want):
    # what the wait IS: the bound on asyncio.wait over the server-side teardown task, read at each call
    import asyncio

    from hpc_bridge import server
    from hpc_bridge.server import ShapeRuntime, _teardown_endpoint

    release = asyncio.Event()

    class _F(FakeFacility):
        async def teardown(self, eid, *, wipe_credentials=False):
            await release.wait()
            return {"deleted": True, "credentials_wiped": True}

    app = AppCtx(facility=_F(), profile=Profile(), state=EndpointState(endpoint_id="eid-1"))
    app.shapes["login"] = ShapeRuntime(user_endpoint_config={"provider_type": "LocalProvider"})
    waits: list[float | None] = []
    real_wait = asyncio.wait

    async def spy_wait(fs, *, timeout=None, **kw):
        waits.append(timeout)
        return await real_wait(fs, timeout=0, **kw)   # never actually wait the default minute

    if raw is None:
        monkeypatch.delenv("HPC_BRIDGE_TEARDOWN_WAIT_S", raising=False)
    else:
        monkeypatch.setenv("HPC_BRIDGE_TEARDOWN_WAIT_S", raw)
    monkeypatch.setattr(server.asyncio, "wait", spy_wait)
    try:
        assert (await _teardown_endpoint(app)).status == "tearing_down"
        monkeypatch.setenv("HPC_BRIDGE_TEARDOWN_WAIT_S", "2")   # read at EACH call, not once at import
        assert (await _teardown_endpoint(app)).status == "tearing_down"
    finally:
        release.set()
        await real_wait({app.teardown_task}, timeout=5)
    assert waits == [want, 2.0]


async def test_a_short_teardown_wait_hands_back_tearing_down_and_the_next_call_the_result(monkeypatch):
    # the path the scenario exercises, end to end at the seam: a 1 s wait outlived by the login-node ops answers
    # `tearing_down` (nothing cleared yet); the ops finish with nobody waiting; the next call replays THAT teardown's
    # `down` for the same endpoint — the state cleared by the `ours` branch — and starts no second teardown
    import asyncio

    from hpc_bridge.models import ShellOutcome
    from hpc_bridge.server import ShapeRuntime, _teardown_endpoint

    release = asyncio.Event()
    torn = []

    class _F(FakeFacility):
        async def teardown(self, eid, *, wipe_credentials=False):
            await release.wait()
            torn.append(eid)
            return {"deleted": True, "credentials_wiped": True, "ssh_kept": "ssh -O exit -- h.example.edu"}

    app = AppCtx(facility=_F(), profile=Profile(), state=EndpointState(endpoint_id="eid-1"))
    app.shapes["login"] = ShapeRuntime(user_endpoint_config={"provider_type": "LocalProvider"})

    async def fake_run_shell(a, command, session_id="default", shape="compute"):
        return ShellOutcome(phase="complete", exit_code=0, stdout="released 0\n", block_state="warm")

    monkeypatch.setattr("hpc_bridge.commands._run_shell", fake_run_shell)
    monkeypatch.setenv("HPC_BRIDGE_TEARDOWN_WAIT_S", "0.05")
    first = await asyncio.wait_for(_teardown_endpoint(app), 5)   # the 60 s default would time this out
    assert first.status == "tearing_down" and first.endpoint_id == "eid-1" and torn == []
    release.set()
    await asyncio.wait({app.teardown_task}, timeout=5)           # the ops finish with nobody waiting
    assert app.state.endpoint_id is None and app.shapes == {}     # ...and cleared the state: it was still ours
    res = await asyncio.wait_for(_teardown_endpoint(app), 5)
    assert res.status == "down" and res.endpoint_id == "eid-1" and "fully torn down" in res.notice
    assert torn == ["eid-1"] and app.teardown_task is None        # the finished result, replayed; no second teardown


def _ssh_fake_facility(teardown_report=None, *, auth_method="ssh-key", torn=None):
    from hpc_bridge.facility.remote import SshTarget

    target = SshTarget(host="login02.example.edu", user="u", control_dir="/tmp/cm", host_key_alias="login.example.edu")

    class _F(FakeFacility):
        class cli:  # mirrors RemoteEndpointCLI's attribute shape
            pass

        async def teardown(self, eid, *, wipe_credentials=False):
            if torn is not None:
                torn.append(eid)
            return teardown_report

    _F.cli.target = target
    _F.auth_method = auth_method
    return _F(), target


async def _teardown_app(monkeypatch, fac):
    from hpc_bridge.models import ShellOutcome
    from hpc_bridge.server import ShapeRuntime

    app = AppCtx(facility=fac, profile=Profile(), state=EndpointState(endpoint_id="eid-1"))
    app.machine = "byo-mfa"
    app.shapes["login"] = ShapeRuntime(user_endpoint_config={"provider_type": "LocalProvider"})

    async def fake_run_shell(a, command, session_id="default", shape="compute"):
        return ShellOutcome(phase="complete", exit_code=0, stdout="released 0\n", block_state="warm")

    monkeypatch.setattr("hpc_bridge.commands._run_shell", fake_run_shell)
    return app


async def test_teardown_ssh_failure_is_reported_as_failed_and_keeps_the_endpoint_bound(monkeypatch):
    # review 2026-09-05 Fix-now #1: a BYO MFA facility whose shared connection expired used to be reported
    # "down … token copy removed" from booleans nobody measured, and the record was deleted. Now: the master
    # is dead, the probe's denial offers a second factor -> the one-time-code handoff, nothing torn down.
    from hpc_bridge import connect
    from hpc_bridge.server import _teardown_endpoint

    torn = []
    fac, target = _ssh_fake_facility({"stopped": True, "deleted": True, "credentials_wiped": True,
                                      "ssh_kept": "ssh -O exit -- h.example.edu", "ssh_failed": False,
                                      "error": ""}, torn=torn)
    app = await _teardown_app(monkeypatch, fac)
    monkeypatch.setattr(connect, "_master_alive", lambda t: False)

    async def denied(t):
        return 255, "u@login02.example.edu: Permission denied (gssapi-with-mic,keyboard-interactive,hostbased)."

    monkeypatch.setattr("hpc_bridge.stopping._probe_login_node", denied)
    res = await _teardown_endpoint(app)
    assert torn == [] and res.status == "up" and "STILL RUNNING" in res.notice and "complete_preauth" in res.notice
    assert app.pending_preauth == {("", "byo-mfa"): PendingPreauth(target, "teardown_endpoint()")}
    assert app.state.endpoint_id == "eid-1" and "login" in app.shapes  # nothing cleared
    # a denial WITHOUT a second factor (key refused / host down) is a plain failed teardown, no code asked
    app.pending_preauth.clear()

    async def down(t):
        return 255, "ssh: connect to host login02.example.edu port 22: Connection timed out"

    monkeypatch.setattr("hpc_bridge.stopping._probe_login_node", down)
    res = await _teardown_endpoint(app)
    assert torn == [] and res.status == "up" and res.notice.startswith("TEARDOWN FAILED") and "CANNOT REACH" in res.notice
    assert not app.pending_preauth and app.state.endpoint_id == "eid-1"

    async def ok(t):  # the key works: no gate, teardown proceeds and finishes
        return 0, ""

    monkeypatch.setattr("hpc_bridge.stopping._probe_login_node", ok)
    res = await _teardown_endpoint(app)
    assert torn == ["eid-1"] and res.status == "down" and "shared SSH connection was left open" in res.notice


async def test_teardown_report_ssh_failed_from_the_facility_is_honest(monkeypatch):
    # the gate passed (master alive) but the facility's own stop hit rc 255 anyway (connection died in between)
    from hpc_bridge import connect
    from hpc_bridge.server import _teardown_endpoint

    fac, _target = _ssh_fake_facility({"stopped": False, "deleted": False, "credentials_wiped": False,
                                      "ssh_kept": "", "ssh_failed": True,
                                      "error": "Permission denied (keyboard-interactive)."})
    app = await _teardown_app(monkeypatch, fac)
    monkeypatch.setattr(connect, "_master_alive", lambda t: True)
    res = await _teardown_endpoint(app)
    assert res.status == "up" and res.notice.startswith("TEARDOWN FAILED") and "still in place" in res.notice
    assert app.state.endpoint_id == "eid-1" and "login" in app.shapes  # bound: a retry can finish it
    assert app.pending_preauth  # the denial offered a second factor -> the handoff is armed
    # the handoff leads with the user's own terminal and says to call the teardown again, once (review round 1)
    notice = res.notice
    assert notice.index(_target.preauth_command()) < notice.index("complete_preauth(code)"), notice
    assert "connect_facility again" not in notice and notice.count("teardown_endpoint again") == 1, notice


async def test_teardown_stop_failure_is_not_reported_as_down(monkeypatch):
    from hpc_bridge import connect
    from hpc_bridge.server import _teardown_endpoint

    fac, _t = _ssh_fake_facility({"stopped": False, "deleted": False, "credentials_wiped": False,
                                  "ssh_kept": "", "ssh_failed": False, "error": "psutil traceback"})
    app = await _teardown_app(monkeypatch, fac)
    monkeypatch.setattr(connect, "_master_alive", lambda t: True)
    res = await _teardown_endpoint(app)
    assert res.status == "up" and "still reports running" in res.notice and app.state.endpoint_id == "eid-1"


@pytest.mark.parametrize("exits_after, torn", [(0.4, True), (4.0, True), (1e9, False)])
async def test_teardown_waits_out_the_managers_own_shutdown_before_judging_it(monkeypatch, exits_after, torn):
    # Live on Anvil (the first billed runs sweep, 2026-12-12): `globus-compute-endpoint stop` signalled the manager and
    # gave up after its own 10 s (psutil TimeoutExpired); the manager force-killed its child and finished half a second
    # later, but the teardown's one re-check had read it still running and answered TEARDOWN FAILED. Now the teardown
    # watches `list` for at most _STOP_SETTLE_S: a manager gone by then is torn down; one still running is said as
    # still shutting down after that long, nothing removed, the endpoint kept bound for the retry.
    from hpc_bridge.facility.remote import SlurmFacility
    from hpc_bridge.server import _teardown_endpoint
    from tests.test_remote_facility import _kinds, _profile, _SlowManager, _test_clock

    cli = _SlowManager(_test_clock(monkeypatch), exits_after=exits_after)
    app = await _teardown_app(monkeypatch, SlurmFacility(_profile(), cli=cli))
    res = await _teardown_endpoint(app)
    if torn:
        assert res.status == "down" and res.notice.startswith("endpoint fully torn down"), res.notice
        assert "delete" in _kinds(cli)
        assert app.state.endpoint_id is None
        return
    assert res.status == "up" and app.state.endpoint_id == "eid-1" and "delete" not in _kinds(cli), res.notice
    assert res.notice.startswith("TEARDOWN NOT DONE YET — nothing was removed: the login-node manager was told to stop "
                                 "and is still shutting down 30 s after `globus-compute-endpoint stop` gave up waiting "
                                 "for it"), res.notice
    assert "psutil.TimeoutExpired: timeout after 10 seconds" in res.notice and "FAILED" not in res.notice
    assert res.notice.endswith("Call teardown_endpoint again in a minute to finish."), res.notice


async def test_a_manager_that_ignores_the_stop_is_a_failed_teardown_on_the_next_call_with_the_manual_step(monkeypatch):
    # review round 1, #4: "still shutting down … call again in a minute" on every call, forever
    from hpc_bridge.facility.remote import SlurmFacility
    from hpc_bridge.server import _teardown_endpoint
    from tests.test_remote_facility import _profile, _SlowManager, _test_clock

    cli = _SlowManager(_test_clock(monkeypatch), exits_after=1e9)
    cli.login_node = "login07"
    app = await _teardown_app(monkeypatch, SlurmFacility(_profile(), cli=cli))
    first, second, third = [await _teardown_endpoint(app) for _ in range(3)]
    assert first.notice.startswith("TEARDOWN NOT DONE YET"), first.notice
    for res in (second, third):
        assert res.status == "up" and res.notice.startswith("TEARDOWN FAILED — nothing was removed"), res.notice
        assert ("the manager was told to stop on two teardown calls and still reported running 30 s after the "
                "second: it is not shutting down by itself. Stop its globus-compute-endpoint process on login node "
                "login07 yourself (its pid is in ~/.globus_compute/hpc-bridge/daemon.pid)") in res.notice, res.notice
        assert "no login node is recorded" not in res.notice
    assert app.state.endpoint_id == "eid-1"


async def test_a_failed_list_after_the_stop_is_said_as_not_known(monkeypatch):
    # review round 1, #5: "is still shutting down 0 s after" — a state nothing measured
    from hpc_bridge.facility.remote import SlurmFacility
    from hpc_bridge.server import _teardown_endpoint
    from tests.test_remote_facility import _profile, _SlowManager, _test_clock

    class _ListBroke(_SlowManager):
        async def status(self, name):   # None, with the failure kept, as RemoteEndpointCLI.status reads a failed `list`
            self.last_list_error = "AttributeError: 'Texttable' object has no attribute '_width'"

    app = await _teardown_app(monkeypatch, SlurmFacility(_profile(), cli=_ListBroke(_test_clock(monkeypatch), 1e9)))
    res = await _teardown_endpoint(app)
    assert res.status == "up" and res.notice.startswith("TEARDOWN NOT CONFIRMED"), res.notice
    assert ("whether the manager stopped is not known: `globus-compute-endpoint list` failed after the stop "
            "(AttributeError: 'Texttable' object has no attribute '_width')") in res.notice, res.notice
    assert "shutting down" not in res.notice and "no login node is recorded" in res.notice


async def test_a_stop_that_never_signalled_the_manager_is_still_a_failed_teardown_after_the_wait(monkeypatch):
    from hpc_bridge import connect
    from hpc_bridge.server import _teardown_endpoint

    fac, _t = _ssh_fake_facility({"stopped": False, "deleted": False, "credentials_wiped": False, "ssh_kept": "",
                                  "ssh_failed": False, "error": "psutil.NoSuchProcess: process PID not found",
                                  "stop_waited": 30.0, "shutting_down": False})
    app = await _teardown_app(monkeypatch, fac)
    monkeypatch.setattr(connect, "_master_alive", lambda t: True)
    res = await _teardown_endpoint(app)
    assert res.status == "up" and res.notice.startswith("TEARDOWN FAILED — nothing was removed"), res.notice
    assert ("`globus-compute-endpoint stop` failed and the manager still reported running 30 s later: "
            "psutil.NoSuchProcess") in res.notice, res.notice


async def test_teardown_on_a_key_facility_never_gates(monkeypatch):
    # ssh-key facilities (the default) tear down straight away — no master check, no handoff
    from hpc_bridge import connect
    from hpc_bridge.models import ShellOutcome
    from hpc_bridge.server import ShapeRuntime, _teardown_endpoint

    torn = []

    class _F(FakeFacility):
        async def teardown(self, eid, *, wipe_credentials=False):
            torn.append(eid)

    app = AppCtx(facility=_F(), profile=Profile(), state=EndpointState(endpoint_id="eid-1"))
    app.shapes["login"] = ShapeRuntime(user_endpoint_config={"provider_type": "LocalProvider"})

    async def fake_run_shell(a, command, session_id="default", shape="compute"):
        return ShellOutcome(phase="complete", exit_code=0, stdout="released 0\n", block_state="warm")

    monkeypatch.setattr("hpc_bridge.commands._run_shell", fake_run_shell)
    monkeypatch.setattr(connect, "_master_alive", lambda t: (_ for _ in ()).throw(AssertionError("must not probe")))
    res = await _teardown_endpoint(app)
    assert torn == ["eid-1"] and res.status == "down"


# --- partition loop: the discovery gate's selection -> provisioning -------------------------


async def test_ensure_endpoint_up_provisions_onto_selected_partition():
    # The gate's selection flows into the shape's user_endpoint_config (the per-task render var)
    # and is echoed back on the status.
    f = FakeFacility()
    f.workers = 1
    app = AppCtx(facility=f, profile=Profile())
    app.runner_factory = lambda eid, user_endpoint_config=None, **_kw: _FakeRunner(eid, _Res(0, "", ""))
    res = await _ensure_endpoint_up(app, partition="shared", confirm_spend=True)
    assert res.partition == "shared"
    assert app.shapes["compute"].user_endpoint_config["partition"] == "shared"


async def test_partition_change_invalidates_runner():
    # Changing partition means a different Slurm block: the cached Executor captured the old
    # partition at build time, so the runner must be rebuilt (and the old one torn down).
    f = FakeFacility()
    f.workers = 1
    app = AppCtx(facility=f, profile=Profile())
    built = []

    def factory(eid, user_endpoint_config=None, **_kw):
        r = _FakeRunner(eid, _Res(0, "", ""))
        built.append(r)
        return r

    app.runner_factory = factory
    await _ensure_endpoint_up(app, partition="shared", confirm_spend=True)
    r1 = app.shapes["compute"].runner
    await _ensure_endpoint_up(app, partition="gpu", confirm_spend=True)
    r2 = app.shapes["compute"].runner
    assert r2 is not r1  # runner rebuilt for the new partition
    assert r1.closed  # old runner torn down (its block idle-releases via min_blocks=0)
    assert app.shapes["compute"].user_endpoint_config["partition"] == "gpu"


async def test_no_partition_is_noop_and_persists_previous_selection():
    # Omitting partition keeps the prior selection (or facility default) and does NOT churn the
    # runner — the selection persists for the session.
    f = FakeFacility()
    f.workers = 1
    app = AppCtx(facility=f, profile=Profile())
    app.runner_factory = lambda eid, user_endpoint_config=None, **_kw: _FakeRunner(eid, _Res(0, "", ""))
    await _ensure_endpoint_up(app, partition="debug", confirm_spend=True)
    r1 = app.shapes["compute"].runner
    res = await _ensure_endpoint_up(app)  # no partition, already confirmed -> no-op
    assert app.shapes["compute"].runner is r1  # runner NOT rebuilt
    assert not r1.closed
    assert app.shapes["compute"].user_endpoint_config["partition"] == "debug"  # selection persisted
    assert res.partition == "debug"


async def test_ensure_endpoint_up_rejects_invalid_partition():
    # A partition is agent/user-supplied and renders into a remote Jinja template -> reject any
    # token with shell/YAML metacharacters at the boundary, before touching any state.
    f = FakeFacility()
    f.workers = 1
    app = AppCtx(facility=f, profile=Profile())
    res = await _ensure_endpoint_up(app, partition="bad; rm -rf /")
    assert res.status == "down"
    assert res.notice and "invalid partition" in res.notice
    assert not f.provisioned  # rejected before any provisioning
    assert "compute" not in app.shapes  # no shape state was mutated


def _billing_app(facility, factor):
    """A session that has already billed (3 node-hours banked) with a confirmed compute block up and billing now."""
    from hpc_bridge.context import ShapeRuntime

    app = AppCtx(facility=facility, profile=Profile(), charge_factor=factor)
    now = time.monotonic()
    rt = ShapeRuntime(user_endpoint_config={"compute": True, "provider_type": "SlurmProvider", "nodes_per_block": 2,
                                            "partition": "debug"}, spend_confirmed=True,
                      block=Block(warm_confirmed_at=now, since=now - 1800, job="112"))
    rt.spend_accrued, rt.warm_since = 3.0, now - 1800
    app.shapes["compute"] = rt
    return app, rt


@pytest.mark.parametrize("factor", [1.0, None])
@pytest.mark.parametrize(("arg", "word"), [({"partition": "bad partition!"}, "invalid partition"),
                                           ({"account": "bad acct;"}, "invalid account")])
async def test_a_malformed_argument_never_reads_as_the_billing_block_gone(arg, word, factor):
    # code review 2026-12 (longfn review): the refusal answered down/cold with session_spend 0.0 while a confirmed block
    # billed — its standing state, and the session's real spend (node-hours with no factor), as every other refusal says
    from hpc_bridge.server import _total_session_spend

    app, rt = _billing_app(FakeFacility(), factor)
    res = await _ensure_endpoint_up(app, **arg)
    assert res.notice and word in res.notice
    assert (res.status, res.block_state) == ("up", "warm")
    truth = _total_session_spend(app)
    assert truth > 0 and res.session_spend == pytest.approx(truth, abs=0.01)
    assert rt.spend_confirmed and rt.user_endpoint_config["partition"] == "debug"     # nothing changed


@pytest.mark.parametrize("factor", [1.0, None])
async def test_a_shape_the_facility_does_not_serve_says_the_sessions_real_spend(factor):
    from hpc_bridge.server import _total_session_spend

    class _ComputeOnly(FakeFacility):
        supported_shapes = ("compute",)

    app, _rt = _billing_app(_ComputeOnly(), factor)
    res = await _ensure_endpoint_up(app, shape="login")
    assert res.status == "down" and "isn't available on this facility" in (res.notice or "")
    assert "login" not in app.shapes                                                  # never a login runtime
    truth = _total_session_spend(app)
    assert truth > 0 and res.session_spend == pytest.approx(truth, abs=0.01)


async def test_login_shape_ignores_partition():
    # A LocalProvider (login) shape has no partition: a supplied one is ignored (not forced onto
    # the config) and the status says so.
    f = FakeFacility()
    f.workers = 1
    app = AppCtx(facility=f, profile=Profile())
    app.runner_factory = lambda eid, user_endpoint_config=None, **_kw: _FakeRunner(eid, _Res(0, "", ""))
    res = await _ensure_endpoint_up(app, shape="login", partition="shared")
    uec = app.shapes["login"].user_endpoint_config
    assert "partition" not in uec  # not forced onto a LocalProvider config
    assert res.partition is None
    assert res.notice and "login shape has no partition" in res.notice


async def test_stop_endpoint_noop_when_nothing_up():
    from hpc_bridge.server import _stop_endpoint

    app = AppCtx(facility=FakeFacility(), profile=Profile())
    res = await _stop_endpoint(app)
    assert res.status == "down" and "no endpoint" in (res.notice or "")


async def test_server_registers_stop_endpoint_tool():
    tools = await mcp.list_tools()
    assert any(t.name == "stop_endpoint" for t in tools)


async def test_make_facility_rejects_removed_facility_env(monkeypatch):
    import pytest

    from hpc_bridge.server import make_facility

    # HPC_BRIDGE_FACILITY was removed — machines are catalog data now. Setting it without
    # HPC_BRIDGE_MACHINE fails loudly (a migration aid), not a silent fallback to local.
    monkeypatch.delenv("HPC_BRIDGE_MACHINE", raising=False)
    monkeypatch.setenv("HPC_BRIDGE_FACILITY", "anvil")
    with pytest.raises(RuntimeError, match="HPC_BRIDGE_FACILITY was removed"):
        await make_facility(FacilityManager())


async def test_lifespan_boots_unbound_when_facility_setup_fails(monkeypatch, capsys):
    # A startup crash would silently register no tools (the agent just sees "no hpc-bridge tools"),
    # so lifespan must catch a failed make_facility (here: the removed HPC_BRIDGE_FACILITY) and boot
    # local/unbound instead — the agent then binds a machine via connect_facility.
    from hpc_bridge.server import lifespan, mcp

    monkeypatch.delenv("HPC_BRIDGE_MACHINE", raising=False)
    monkeypatch.setenv("HPC_BRIDGE_FACILITY", "anvil")
    async with lifespan(mcp) as session:
        app = session.app
        assert app.facility.name == "local"
    assert "facility setup failed at startup" in capsys.readouterr().err


async def test_make_facility_sources_ssh_user_from_config_when_env_absent(monkeypatch):
    # SSH creds are NO LONGER required boot-env vars (they don't reach an already-running server):
    # with HPC_BRIDGE_SSH_USER/KEY absent, the login name comes from ~/.ssh/config (`ssh -G`) and the
    # key defers to the config's IdentityFile. (Account is separate — still env-pinned at startup.)
    import hpc_bridge.state as state_mod
    from hpc_bridge.catalog.bundled import BundledCatalog
    from hpc_bridge.server import make_facility

    class _NoPinStore:
        def __init__(self, *a, **k):
            pass

        def get(self, *, alias, name):
            return None

    monkeypatch.setattr(state_mod, "LoginNodeStore", _NoPinStore)
    monkeypatch.setattr(binding, "make_catalog", lambda: BundledCatalog(_ANVIL_SSH_SEED))
    monkeypatch.setattr(binding, "_ssh_config_user", lambda host: "cfg-user")  # from ~/.ssh/config
    monkeypatch.delenv("HPC_BRIDGE_FACILITY", raising=False)
    monkeypatch.setenv("HPC_BRIDGE_MACHINE", "anvil")
    monkeypatch.setenv("HPC_BRIDGE_ACCOUNT", "ACC")  # the one boot value still required (billing)
    for v in ("HPC_BRIDGE_SSH_USER", "HPC_BRIDGE_SSH_KEY", "HPC_BRIDGE_SSH_HOST"):
        monkeypatch.delenv(v, raising=False)
    fac = await make_facility(FacilityManager())
    assert fac.name == "anvil"
    assert fac.cli.target.user == "cfg-user"  # login name from ssh_config, not an env var
    assert fac.cli.target.key_path is None  # key deferred to ~/.ssh/config IdentityFile
    assert fac.profile.scratch_root == "/anvil/scratch/cfg-user/.hpc-bridge"  # templated
    assert "$HOME/hpc-bridge/gce-venv/bin/activate" in fac.profile.env_setup  # the default venv: the login's $HOME


@pytest.mark.client_view   # it models the client's `ssh -G` itself
def test_ssh_config_user_parses_ssh_dash_g(monkeypatch):
    import subprocess

    from hpc_bridge.server import _ssh_config_user

    class _R:
        stdout = "hostname globus1.cs.uchicago.edu\nuser glabs\nidentityfile ~/.ssh/globus\n"

    monkeypatch.setattr(subprocess, "run", lambda *a, **k: _R())
    assert _ssh_config_user("globus1") == "glabs"  # read the User ~/.ssh/config resolves


@pytest.mark.client_view
def test_ssh_config_user_falls_back_to_local_user(monkeypatch):
    import getpass
    import subprocess

    from hpc_bridge.server import _ssh_config_user

    def _boom(*a, **k):
        raise FileNotFoundError("no ssh")

    monkeypatch.setattr(subprocess, "run", _boom)
    assert _ssh_config_user("whatever") == getpass.getuser()  # ssh missing -> local username


async def test_make_facility_defaults_local(monkeypatch):
    from hpc_bridge.server import make_facility

    monkeypatch.delenv("HPC_BRIDGE_MACHINE", raising=False)
    monkeypatch.delenv("HPC_BRIDGE_FACILITY", raising=False)
    assert (await make_facility(FacilityManager())).name == "local"


async def test_make_facility_reconnects_to_pinned_login_node(monkeypatch):
    import hpc_bridge.state as state_mod
    from hpc_bridge.catalog.bundled import BundledCatalog
    from hpc_bridge.server import make_facility
    from hpc_bridge.state import EndpointRecord

    rec = EndpointRecord(
        endpoint_id="eid", login_host="login05.anvil.rcac.purdue.edu",
        alias="anvil.rcac.purdue.edu", user="x-u", key_path="/tmp/k",
        name="hpc-bridge", provisioned_at="2026-06-06T00:00:00Z",
    )

    class _FakeStore:
        def __init__(self, *a, **k):
            pass

        def get(self, *, alias, name):
            return rec

    monkeypatch.setattr(state_mod, "LoginNodeStore", _FakeStore)
    monkeypatch.setattr(binding, "make_catalog", lambda: BundledCatalog(_ANVIL_SSH_SEED))
    monkeypatch.delenv("HPC_BRIDGE_FACILITY", raising=False)
    monkeypatch.setenv("HPC_BRIDGE_MACHINE", "purdue:anvil")
    monkeypatch.setenv("HPC_BRIDGE_SSH_USER", "x-u")
    monkeypatch.setenv("HPC_BRIDGE_SSH_KEY", "/tmp/k")
    monkeypatch.setenv("HPC_BRIDGE_ACCOUNT", "ACC")
    fac = await make_facility(FacilityManager())
    assert fac.cli.target.host == "login05.anvil.rcac.purdue.edu"  # rebound to pinned node


async def test_make_facility_builds_from_catalog_when_machine_set(monkeypatch):
    # HPC_BRIDGE_MACHINE sources the profile from the catalog (bundled seed here; the live
    # Globus Search index when HPC_BRIDGE_SEARCH_INDEX is set). FACILITY is unset, so a slurm
    # "anvil" facility can ONLY come from the catalog branch.
    import hpc_bridge.state as state_mod
    from hpc_bridge.catalog.bundled import BundledCatalog
    from hpc_bridge.server import make_facility

    class _NoPinStore:  # isolate from any real ~/.hpc-bridge/endpoints.json on this machine
        def __init__(self, *a, **k):
            pass

        def get(self, *, alias, name):
            return None

    monkeypatch.setattr(state_mod, "LoginNodeStore", _NoPinStore)
    monkeypatch.setattr(binding, "make_catalog", lambda: BundledCatalog(_ANVIL_SSH_SEED))
    monkeypatch.delenv("HPC_BRIDGE_FACILITY", raising=False)
    monkeypatch.setenv("HPC_BRIDGE_MACHINE", "purdue:anvil")
    monkeypatch.setenv("HPC_BRIDGE_SSH_USER", "x-u")
    monkeypatch.setenv("HPC_BRIDGE_SSH_KEY", "/tmp/k")
    monkeypatch.setenv("HPC_BRIDGE_ACCOUNT", "ACC")
    fac = await make_facility(FacilityManager())
    assert fac.name == "anvil"  # profile.name == entry.id
    assert fac.cli.target.host == "anvil.rcac.purdue.edu"  # from entry.ssh_host
    assert fac.cli.target.user == "x-u"
    assert "{venv}" not in fac.profile.env_setup  # template resolved
    assert "$HOME/hpc-bridge/gce-venv/bin/activate" in fac.profile.env_setup  # the default venv: the login's $HOME
    assert fac.profile.scratch_root == "/anvil/scratch/x-u/.hpc-bridge"


async def test_make_facility_catalog_unknown_machine_errors(monkeypatch):
    import pytest

    from hpc_bridge.catalog.bundled import BundledCatalog
    from hpc_bridge.server import make_facility

    # Inject the seed loader as the catalog: an unknown machine is a hard "not found", not a
    # silent fallback.
    monkeypatch.setattr(binding, "make_catalog", lambda: BundledCatalog(_ANVIL_SSH_SEED))
    monkeypatch.setenv("HPC_BRIDGE_MACHINE", "nope:nope")
    with pytest.raises(RuntimeError, match="not found"):
        await make_facility(FacilityManager())


def test_billing_banks_warm_interval_across_idle_release(monkeypatch):
    # The canary makes warm_since track a TRUE worker, so the clock stops on idle release.
    # Spend must (a) exclude the idle gap (no over-report) and (b) retain prior warm time
    # (no under-report) — i.e. accrue across intervals.
    import hpc_bridge.server as srv
    from hpc_bridge.server import ShapeRuntime

    clock = {"t": 1000.0}
    monkeypatch.setattr(srv.time, "monotonic", lambda: clock["t"])
    app = AppCtx(facility=FakeFacility(), profile=Profile(nodes_per_block=1), charge_factor=1.0)
    rt = ShapeRuntime(user_endpoint_config={})

    srv._settle_billing(rt, app, "warm")  # worker confirmed at t=1000
    assert rt.warm_since == 1000.0
    clock["t"] += 3600  # held warm for 1h
    srv._settle_billing(rt, app, "provisioning")  # idle release: bank 1.0 node-hour, stop the clock
    assert rt.warm_since is None and abs(rt.spend_accrued - 1.0) < 1e-9
    clock["t"] += 7200  # 2h cold — must NOT be billed
    srv._settle_billing(rt, app, "warm")  # warm again
    clock["t"] += 1800  # +0.5h
    assert abs(srv._session_spend(rt, app) - 1.5) < 1e-9  # 1.0 banked + 0.5 current; idle gap excluded


def test_login_shape_is_not_billed(monkeypatch):
    # LocalProvider (login) shapes consume no allocation: the spend clock never starts.
    import hpc_bridge.server as srv
    from hpc_bridge.server import ShapeRuntime

    clock = {"t": 1000.0}
    monkeypatch.setattr(srv.time, "monotonic", lambda: clock["t"])
    app = AppCtx(facility=FakeFacility(), profile=Profile(nodes_per_block=1), charge_factor=1.0)
    rt = ShapeRuntime(user_endpoint_config={"provider_type": "LocalProvider"})

    srv._settle_billing(rt, app, "warm")
    assert rt.warm_since is None  # login never starts the spend clock
    clock["t"] += 3600
    assert srv._session_spend(rt, app) == 0.0  # no allocation -> no spend


def test_total_session_spend_sums_only_billable_shapes(monkeypatch):
    import hpc_bridge.server as srv
    from hpc_bridge.server import ShapeRuntime

    clock = {"t": 1000.0}
    monkeypatch.setattr(srv.time, "monotonic", lambda: clock["t"])
    app = AppCtx(facility=FakeFacility(), profile=Profile(nodes_per_block=1), charge_factor=1.0)
    slurm = ShapeRuntime(user_endpoint_config={"provider_type": "SlurmProvider"})
    login = ShapeRuntime(user_endpoint_config={"provider_type": "LocalProvider"})
    app.shapes = {"compute": slurm, "login": login}

    srv._settle_billing(slurm, app, "warm")
    srv._settle_billing(login, app, "warm")
    clock["t"] += 3600  # 1h warm
    # only the slurm shape bills: 1 node * 1h * charge_factor 1.0 = 1.0
    assert abs(srv._total_session_spend(app) - 1.0) < 1e-9


def test_worker_notice_flags_dill_skew(monkeypatch):
    from hpc_bridge.notices import block

    monkeypatch.setattr(block, "_local_dill", lambda: "0.3.9")
    skewed = block._worker_notice(
        CanaryResult(ok=True, worker_host="a070", worker_python="3.11.7", worker_dill="0.3.8")
    )
    assert "a070" in skewed and "skew" in skewed and "0.3.8" in skewed and "0.3.9" in skewed
    matched = block._worker_notice(CanaryResult(ok=True, worker_dill="0.3.9"))
    assert matched and "skew" not in matched


def test_note_dispatch_refreshes_on_complete_and_voids_on_timeout(monkeypatch):
    import hpc_bridge.server as srv
    from hpc_bridge.models import ShellOutcome
    from hpc_bridge.server import ShapeRuntime

    rt = ShapeRuntime(user_endpoint_config={})
    rt.block.warm_confirmed_at = 5.0
    srv._note_dispatch(rt, ShellOutcome(phase="failed", block_state="warm", exit_code=124))
    assert rt.block.warm_confirmed_at is None  # a dispatch timeout forces a re-canary next call
    monkeypatch.setattr(srv.time, "monotonic", lambda: 999.0)
    srv._note_dispatch(rt, ShellOutcome(phase="complete", block_state="warm", exit_code=0))
    assert rt.block.warm_confirmed_at == 999.0  # a real result refreshes liveness


def test_note_dispatch_counts_a_result_too_big_to_return_as_the_worker_answering(monkeypatch):
    # the worker ran the command; only its result was over Compute's size limit — not a lost worker
    from globus_compute_sdk.errors import TaskExecutionFailed

    import hpc_bridge.server as srv
    from hpc_bridge.dispatch import failure_outcome
    from hpc_bridge.server import ShapeRuntime

    rt = ShapeRuntime(user_endpoint_config={})
    rt.block.warm_confirmed_at = 5.0
    monkeypatch.setattr(srv.time, "monotonic", lambda: 999.0)
    srv._note_dispatch(rt, failure_outcome(TaskExecutionFailed("MaxResultSizeExceeded(12000000, 10485760)"), "warm"))
    assert rt.block.warm_confirmed_at == 999.0
    srv._note_dispatch(rt, failure_outcome(TaskExecutionFailed("parsl...WorkerLost: worker died"), "warm"))
    assert rt.block.warm_confirmed_at is None  # any other remote failure still forces a re-canary


async def test_concurrent_run_shell_serializes_runner_creation():
    # The lock must serialize provision + runner-swap: two run_shells racing on a fresh app
    # create exactly ONE runner (without it, both could see app.runner is None and double up).
    import asyncio

    f = FakeFacility()
    f.workers = 1
    app = AppCtx(facility=f, profile=Profile())
    created = []

    def factory(eid, user_endpoint_config=None, **_kw):
        r = _FakeRunner(eid, _Res(0, "ok\n", ""))
        created.append(r)
        return r

    app.runner_factory = factory
    _confirm_slurm(app)
    # two sessions: two commands on ONE session at once are refused (code review 2026-12, #18)
    outs = await asyncio.gather(_run_shell(app, "echo a"), _run_shell(app, "echo b", session_id="s2"))
    assert all(o.phase == "complete" for o in outs)
    assert len(created) == 1  # the second call reused the runner instead of racing a new one


async def test_login_shell_runs_on_ssh_facility():
    from hpc_bridge.server import _login_shell

    class _SshFacility(FakeFacility):  # an SSH facility exposes login_exec; local does not
        async def login_exec(self, command):
            return (0, "shared*|up|infinite|250|128|257400|226/12/12/250\n", "")

    res = await _login_shell(AppCtx(facility=_SshFacility(), profile=Profile()), "sinfo -h")
    assert res.exit_code == 0 and "shared" in res.stdout


async def test_login_shell_tool_hands_the_agent_the_marked_end():
    from hpc_bridge import server

    class _SshFacility(FakeFacility):
        async def login_exec(self, command):
            return (0, "".join(f"job {i}\n" for i in range(1, 5001)), "")

    res = await server.login_shell("squeue", _Ctx(AppCtx(facility=_SshFacility(), profile=Profile())))
    assert res.stdout.startswith("[hpc-bridge: stdout too long") and res.stdout.endswith("job 5000\n")
    assert "at least" not in res.stdout  # SSH output: no SDK line limit before ours
    assert res.notice and res.notice.startswith("stdout too long for one result")


async def test_login_shell_unavailable_on_local_facility():
    from hpc_bridge.server import _login_shell

    res = await _login_shell(AppCtx(facility=FakeFacility(), profile=Profile()), "sinfo")
    assert res.exit_code == 1 and "connect_facility" in (res.notice or "")  # nudges the entry point, not login_shell


async def test_server_registers_login_shell_tool():
    tools = await mcp.list_tools()
    assert any(t.name == "login_shell" for t in tools)


async def test_stop_keeps_login_node_pin_for_reuse(tmp_path, monkeypatch):
    # Option A: stop leaves the endpoint online, so the login-node pin MUST survive — a reconnect
    # rebinds straight to the pinned node (zero SSH). Stop never removes it.
    from hpc_bridge.models import ShellOutcome
    from hpc_bridge.server import _stop_endpoint
    from hpc_bridge.state import EndpointRecord, LoginNodeStore

    store = LoginNodeStore(tmp_path / "endpoints.json")
    store.put(EndpointRecord(
        endpoint_id="eid-1", login_host="login03.x", alias="anvil.x", user="u",
        key_path="/k", name="hpc-bridge", provisioned_at="2026-06-06T00:00:00Z",
    ))

    class _Fac(FakeFacility):
        def __init__(self):
            super().__init__()
            self.store = store
            self.alias = "anvil.x"

    async def fake_run_shell(a, command, session_id="default", shape="compute"):
        return ShellOutcome(phase="complete", exit_code=0, stdout="released none\n", block_state="warm")

    monkeypatch.setattr("hpc_bridge.commands._run_shell", fake_run_shell)
    app = AppCtx(facility=_Fac(), profile=Profile(), state=EndpointState(endpoint_id="eid-1"))
    await _stop_endpoint(app)
    rec = store.get(alias="anvil.x", name="hpc-bridge")
    assert rec is not None and rec.login_host == "login03.x"  # pin kept for cheap reconnect


# --- budget gate: the deterministic spend floor (confirm before a billed block) -------------


async def test_billed_provision_needs_confirmation():
    # A billed (Slurm) shape must not start a block until spend is acknowledged. Without
    # confirm_spend the call returns needs_confirmation and provisions NOTHING.
    f = FakeFacility()
    f.workers = 1
    app = AppCtx(facility=f, profile=Profile())
    created = []

    def factory(eid, user_endpoint_config=None, **_kw):
        r = _FakeRunner(eid, _Res(0, "", ""))
        created.append(r)
        return r

    app.runner_factory = factory
    res = await _ensure_endpoint_up(app)  # no confirm_spend
    assert res.status == "needs_confirmation" and res.block_state == "cold"
    assert res.notice and "confirm_spend=True" in res.notice and "balance" in res.notice
    assert f.provisioned is False  # nothing started
    assert created == []  # no runner built, no canary, no block kicked
    assert app.shapes["compute"].spend_confirmed is False


async def test_confirm_spend_provisions_and_persists_for_session():
    # confirm_spend=True provisions and records the ack; a later call needs no re-confirmation.
    f = FakeFacility()
    f.workers = 1
    app = AppCtx(facility=f, profile=Profile())
    app.runner_factory = lambda eid, user_endpoint_config=None, **_kw: _FakeRunner(eid, _Res(0, "", ""))
    res = await _ensure_endpoint_up(app, confirm_spend=True)
    assert res.status == "up"
    assert app.shapes["compute"].spend_confirmed is True
    res2 = await _ensure_endpoint_up(app)  # no confirm_spend, but ack persists
    assert res2.status == "up"  # NOT needs_confirmation


async def test_login_shape_never_needs_confirmation():
    # A login (LocalProvider) shape is free: it provisions without a spend ack.
    f = FakeFacility()
    f.workers = 1
    app = AppCtx(facility=f, profile=Profile())
    app.runner_factory = lambda eid, user_endpoint_config=None, **_kw: _FakeRunner(eid, _Res(0, "", ""))
    res = await _ensure_endpoint_up(app, shape="login")  # no confirm_spend
    assert res.status == "up"


async def test_run_shell_blocked_until_spend_confirmed():
    # The floor covers run_shell too (its canary submit would otherwise kick a billed block):
    # an unconfirmed billed shape returns needs_confirmation and dispatches nothing.
    f = FakeFacility()
    f.workers = 1
    app = AppCtx(facility=f, profile=Profile())
    created = []

    def factory(eid, user_endpoint_config=None, **_kw):
        r = _FakeRunner(eid, _Res(0, "", ""))
        created.append(r)
        return r

    app.runner_factory = factory
    out = await _run_shell(app, "echo hi")
    assert out.phase == "needs_confirmation"
    assert created == []  # no runner, no canary, no block — the command never dispatched
    assert f.provisioned is False


async def test_run_shell_runs_after_spend_confirmed():
    # Once ensure_endpoint_up(confirm_spend=True) acknowledges spend, run_shell dispatches.
    f = FakeFacility()
    f.workers = 1
    app = AppCtx(facility=f, profile=Profile())
    app.runner_factory = lambda eid, user_endpoint_config=None, **_kw: _FakeRunner(eid, _Res(0, "hi\n", ""))
    await _ensure_endpoint_up(app, confirm_spend=True)
    out = await _run_shell(app, "echo hi")
    assert out.phase == "complete" and out.stdout == "hi\n"


def test_pbs_entry_is_supported():
    import datetime

    from hpc_bridge.catalog.entry import CatalogEntry, Compute, Defaults
    from hpc_bridge.server import _unsupported_entry_reason
    entry = CatalogEntry(
        id="polaris", facility_key="alcf", facility="ALCF", description="d",
        display_name="Polaris", ssh_host="polaris",
        compute=Compute(scheduler="pbs", interface="hsn0",
                        env_setup="x", scratch_root="/home/{user}/.hpc-bridge"),
        defaults=Defaults(partition="debug"),
        last_validated=datetime.date(2026, 7, 10),
    )
    assert _unsupported_entry_reason(entry) is None


# --- #21 item 2: long-task submit/poll -------------------------------------------------------


async def test_server_registers_poll_task_tool():
    tools = await mcp.list_tools()
    assert any(t.name == "poll_task" for t in tools)


async def test_long_task_returns_handle_then_polls_to_complete():
    # A command that outlives the sync-wait comes back phase="running" with a registered task_id
    # (NOT cut); once it finishes, poll_task returns the full result and reaps the handle.
    from hpc_bridge.server import _poll_task

    f = FakeFacility()
    f.workers = 1
    app = AppCtx(facility=f, profile=Profile())
    runner = _FakeRunner("fake-eid", _Res(0, "", ""), pending=True)
    app.runner_factory = lambda eid, user_endpoint_config=None, **_kw: runner
    _confirm_slurm(app)
    out = await _run_shell(app, "sleep 999")
    assert out.phase == "running" and out.task_id  # handed a poll handle, not cut at ~110s
    assert out.task_id in app.tasks  # registered
    assert await _poll_task(app, out.task_id) and (await _poll_task(app, out.task_id)).phase == "running"
    runner.futures[0].finish(_Res(0, "done\n", ""))  # the task finishes on the worker
    done = await _poll_task(app, out.task_id)
    assert done.phase == "complete" and done.exit_code == 0 and done.stdout == "done\n"
    assert out.task_id not in app.tasks  # handle dropped after retrieval


async def test_completed_exit_124_does_not_void_warmth():
    # A task hitting its ceiling returns a COMPLETED exit-124 (the worker enforced it and is alive),
    # so warmth is NOT voided (the old timeout==124 heuristic is gone) and the spend clock runs on.
    f = FakeFacility()
    f.workers = 1
    app = AppCtx(facility=f, profile=Profile())
    app.runner_factory = lambda eid, user_endpoint_config=None, **_kw: _FakeRunner(eid, _Res(124, "partial", ""))
    _confirm_slurm(app)
    out = await _run_shell(app, "sleep 999")
    assert out.phase == "complete" and out.exit_code == 124
    assert _shape_runtime(app, "compute").block.warm_confirmed_at is not None  # alive -> warmth kept


async def test_partition_change_rejected_while_task_running():
    # Repointing the block while a task runs would tear it down and cancel the task -> the change is
    # rejected with a clear notice, the runner is NOT swapped, and the live task is untouched.
    f = FakeFacility()
    f.workers = 1
    app = AppCtx(facility=f, profile=Profile())
    runner = _FakeRunner("fake-eid", _Res(0, "", ""), pending=True)
    app.runner_factory = lambda eid, user_endpoint_config=None, **_kw: runner
    _confirm_slurm(app)
    assert (await _run_shell(app, "sleep 999")).phase == "running"
    before = app.shapes["compute"].runner
    res = await _ensure_endpoint_up(app, partition="gpu", confirm_spend=True)
    assert "still running" in (res.notice or "")  # rejected, not applied
    assert app.shapes["compute"].runner is before and not before.closed  # runner NOT swapped/cancelled
    assert app.shapes["compute"].user_endpoint_config.get("partition") != "gpu"


@pytest.mark.slow
async def test_a_stop_keeps_the_result_of_a_finished_command(world):  # noqa: F811
    # A close site (stop_endpoint here) drops the handles of what can answer no more; a FINISHED command's is kept, and
    # its result is still given after the block is gone.
    import asyncio

    from hpc_bridge.server import _poll_task, _stop_endpoint

    app = world.app
    await node_block.up(world, partition="main", walltime="01:00:00")
    out = await _run_shell(app, "sleep 0.3; echo done", agent_call=True, sync_wait=0.05)
    assert out.phase == "running", out
    for _ in range(200):
        if app.tasks[out.task_id].future.done():
            break
        await asyncio.sleep(0.05)
    res = await _stop_endpoint(app)
    assert res.status == "down" and out.task_id in app.tasks, res
    got = await _poll_task(app, out.task_id)
    assert got.phase == "complete" and got.stdout.strip() == "done", got


async def test_second_command_on_busy_session_is_rejected():
    # A session whose task is still running can't take a second command (they'd race the same cwd/env);
    # a DIFFERENT session_id runs fine.
    f = FakeFacility()
    f.workers = 1
    app = AppCtx(facility=f, profile=Profile())
    runner = _FakeRunner("fake-eid", _Res(0, "", ""), pending=True)
    app.runner_factory = lambda eid, user_endpoint_config=None, **_kw: runner
    _confirm_slurm(app)
    assert (await _run_shell(app, "sleep 999", session_id="s1")).phase == "running"
    second = await _run_shell(app, "echo hi", session_id="s1")  # same session -> refused
    assert second.phase == "failed" and "still has a task running" in (second.notice or "")
    assert len(runner.futures) == 1  # the refused command was NOT submitted
    third = await _run_shell(app, "echo hi", session_id="s2")  # a different session is fine
    assert third.phase == "running" and len(runner.futures) == 2


async def test_double_poll_on_done_task_is_claimed_once():
    # The pop-under-lock is the atomic claim: the first poll of a finished task gets the result, a
    # second gets a benign miss (never a double spend-count / KeyError).
    from hpc_bridge.server import _poll_task

    f = FakeFacility()
    f.workers = 1
    app = AppCtx(facility=f, profile=Profile())
    runner = _FakeRunner("fake-eid", _Res(0, "", ""), pending=True)
    app.runner_factory = lambda eid, user_endpoint_config=None, **_kw: runner
    _confirm_slurm(app)
    running = await _run_shell(app, "sleep 999")
    runner.futures[0].finish(_Res(0, "out\n", ""))
    first = await _poll_task(app, running.task_id)
    second = await _poll_task(app, running.task_id)
    assert first.phase == "complete" and first.stdout == "out\n"
    assert second.phase == "failed" and "no task" in (second.notice or "").lower()
    assert running.task_id not in app.tasks


async def test_poll_with_wait_times_out_to_running():
    # poll_task(wait=W) that doesn't resolve within W returns phase="running" (never a 124 failure),
    # and the handle stays registered for the next poll.
    from hpc_bridge.server import _poll_task

    f = FakeFacility()
    f.workers = 1
    app = AppCtx(facility=f, profile=Profile())
    runner = _FakeRunner("fake-eid", _Res(0, "", ""), pending=True)
    app.runner_factory = lambda eid, user_endpoint_config=None, **_kw: runner
    _confirm_slurm(app)
    running = await _run_shell(app, "sleep 999")
    out = await _poll_task(app, running.task_id, wait=0.01)
    assert out.phase == "running" and out.task_id == running.task_id
    assert running.task_id in app.tasks


def test_parse_hhmmss_and_task_ceiling(monkeypatch):
    from hpc_bridge.server import _parse_hhmmss, _task_ceiling_s

    assert _parse_hhmmss("00:30:00") == 1800
    assert _parse_hhmmss("48:00:00") == 172800
    assert _parse_hhmmss("90") == 5400 and _parse_hhmmss("5:00") == 300  # a bare number is Slurm minutes
    assert _parse_hhmmss("") == 0 and _parse_hhmmss(None) == 0 and _parse_hhmmss("abc") == 0
    assert _task_ceiling_s({"walltime": "00:30:00"}) == 1780.0  # block walltime - margin
    assert _task_ceiling_s({}) >= 300.0  # missing walltime -> safe non-zero fallback, not 0/crash
    monkeypatch.setenv("HPC_BRIDGE_MAX_TASK_S", "600")  # opt-in cap clamps a long-walltime facility
    assert _task_ceiling_s({"walltime": "48:00:00"}) == 600.0


async def test_runner_gets_ceiling_walltime_and_sync_wait_below_it():
    # _runner_for passes the block-walltime ceiling as the runner walltime, and clamps the client
    # sync-wait strictly below it (so a task finishing near the boundary still returns, never a race).
    from hpc_bridge.server import _runner_for

    f = FakeFacility()
    f.workers = 1
    app = AppCtx(facility=f, profile=Profile(), state=EndpointState(endpoint_id="eid-1"))
    seen = {}

    def factory(eid, user_endpoint_config=None, **kw):
        seen.clear()
        seen.update(kw)
        return _FakeRunner(eid, _Res(0, "", ""))

    app.runner_factory = factory
    rt = _shape_runtime(app, "compute")
    rt.user_endpoint_config["walltime"] = "00:30:00"
    _runner_for(app, "compute")
    assert seen["walltime"] == 1780.0 and seen["timeout"] < seen["walltime"]
    rt.runner = None  # force a rebuild with a tiny walltime
    rt.user_endpoint_config["walltime"] = "00:01:00"
    _runner_for(app, "compute")
    assert seen["timeout"] < seen["walltime"]  # invariant holds even for a 60s block


async def test_running_task_short_circuits_the_canary():
    # A live task IS liveness: a status probe while it runs must NOT fire a canary (which would queue
    # behind the sole worker and, on timeout, bank/stop the spend clock while the block still burns).
    f = FakeFacility()
    f.workers = 1
    app = AppCtx(facility=f, profile=Profile())
    runner = _FakeRunner("fake-eid", _Res(0, "", ""), pending=True)
    app.runner_factory = lambda eid, user_endpoint_config=None, **_kw: runner
    _confirm_slurm(app)
    assert (await _run_shell(app, "sleep 999")).phase == "running"
    canaries = runner.canaries  # the one canary paid during provisioning
    res = await _ensure_endpoint_up(app, confirm_spend=True)
    assert res.status == "up" and res.block_state == "warm"
    assert runner.canaries == canaries  # no extra canary behind the busy worker


async def test_drain_keeps_finished_handles_drops_running():
    # review nit: a stale-runner rebuild / stop dropped DONE-but-unpolled handles too, losing a delivered
    # result. Only still-running futures are moot when the block goes away.
    from hpc_bridge import server as srv
    f = FakeFacility()
    f.workers = 1
    app = AppCtx(facility=f, profile=Profile())
    done_id = srv._register_task(app, "compute", "s1", "echo", _DoneFuture(_Res(0, "out", "")), 100.0)
    live_id = srv._register_task(app, "compute", "s2", "sleep", _PendingFuture(), 100.0)
    srv._drain_shape_tasks(app, "compute")
    assert done_id in app.tasks and live_id not in app.tasks


async def test_teardown_reports_the_spend_it_ended(world, monkeypatch):  # noqa: F811
    # review nit: teardown cleared app.shapes and THEN summed session spend -> always 0.0
    from hpc_bridge import server as srv

    app = world.app

    async def deleted(eid, *, wipe_credentials=False):
        return {"stopped": True, "deleted": True}

    async def no_code_wanted(*a, **kw):
        return None

    app.facility.teardown = deleted
    monkeypatch.setattr("hpc_bridge.stopping._teardown_preauth_gate", no_code_wanted)
    native = (await node_block.up(world, partition="main", walltime="01:00:00")).block_job_id
    node_block.ran(world, native, 3150, billing=4)                        # 4 units an hour, 52.5 minutes
    res = await srv._teardown_endpoint(app)
    assert (res.status, world.sched.job(native)["state"]) == ("down", "CANCELLED"), res
    assert res.session_spend == pytest.approx(3.5, abs=0.02), res


async def test_poll_on_a_dead_endpoint_is_terminal_not_running():
    # 2026-08-19: another process deleted the endpoint under a running task; the agent polled 25× for
    # 20 minutes because a pending future always read 'running'. A pending task whose endpoint is
    # offline/gone can never resolve -> terminal failed (ORPHANED), handle dropped.
    f = FakeFacility()
    f.workers = 1
    app = AppCtx(facility=f, profile=Profile())
    app.runner_factory = lambda eid, user_endpoint_config=None, **_kw: _FakeRunner(eid, _Res(0, "", ""), pending=True)
    _shape_runtime(app, "compute").spend_confirmed = True
    out = await _run_shell(app, "sleep 3000", shape="compute")
    assert out.phase == "running" and out.task_id
    # endpoint alive, block merely slow -> still running (Parsl would relaunch a killed block; keep polling)
    still = await _poll_task_for_test(app, out.task_id)
    assert still.phase == "running" and out.task_id in app.tasks
    # the endpoint goes away (torn down / facility outage) -> orphaned, terminal, handle gone
    f.workers = 0
    dead = await _poll_task_for_test(app, out.task_id)
    assert dead.phase == "failed" and "ORPHANED" in dead.notice and "stop polling" in dead.notice
    assert out.task_id not in app.tasks
    # a second poll is the benign 'no task' miss, not another 20-minute loop
    again = await _poll_task_for_test(app, out.task_id)
    assert again.phase == "failed" and "no task" in again.notice


async def test_poll_status_hiccup_does_not_orphan_a_live_task():
    # a status-API error must not condemn a live task (best-effort: keep polling)
    f = FakeFacility()
    f.workers = 1
    app = AppCtx(facility=f, profile=Profile())
    app.runner_factory = lambda eid, user_endpoint_config=None, **_kw: _FakeRunner(eid, _Res(0, "", ""), pending=True)
    _shape_runtime(app, "compute").spend_confirmed = True
    out = await _run_shell(app, "sleep 3000", shape="compute")

    async def boom(eid):
        raise RuntimeError("status API 503")

    f.manager_online = boom
    assert (await _poll_task_for_test(app, out.task_id)).phase == "running"
    assert out.task_id in app.tasks


async def _poll_task_for_test(app, task_id, wait=0.0):
    from hpc_bridge.server import _poll_task
    return await _poll_task(app, task_id, wait)


@pytest.mark.slow
async def test_a_stop_refuses_while_a_task_runs_and_keeps_its_handle(world):  # noqa: F811
    # Fake-cluster chaos run 2026-09-05 (stop_while_running): stop_endpoint under a RUNNING compute task answered
    # "down, released 7" and poll_task then said the task was gone. Refuse, like the facility-endpoint stop.
    from hpc_bridge.server import _poll_task, _stop_endpoint

    app = world.app
    native = (await node_block.up(world, partition="main", walltime="01:00:00")).block_job_id
    out = await _run_shell(app, "sleep 1; echo over", agent_call=True, sync_wait=0.05)
    assert out.phase == "running", out
    res = await _stop_endpoint(app)
    assert res.status == "up" and res.block_state == "warm"
    assert "can't stop yet" in res.notice and out.task_id in res.notice and "poll_task" in res.notice and "teardown_endpoint" in res.notice
    assert world.sched.job(native)["state"] == "RUNNING" and out.task_id in app.tasks and "compute" in app.shapes  # kept
    for _ in range(100):
        got = await _poll_task(app, out.task_id, wait=0.2)
        if got.phase != "running":
            break
    assert (got.phase, got.stdout.strip()) == ("complete", "over"), got
    res = await _stop_endpoint(app)                                        # the task finished: the same stop now releases
    assert (res.status, world.sched.job(native)["state"]) == ("down", "CANCELLED"), res


# ---- run_shell(wait_s=…): a program that runs on, handed back in seconds -------------------------------------------

@pytest.mark.slow
async def test_a_program_that_runs_on_is_handed_back_after_the_calls_own_wait_and_tracked_as_any_command(
        world, tmp_path):  # noqa: F811
    """A service started on a block held its agent's call for the whole sync-wait, about 120 s, before the agent had a
    task id to look it up or wait for it by. With `wait_s` the call comes back sooner, and its task is as any other's:
    its session is busy, a stop refuses and names it, poll_task and wait_for read it."""
    from hpc_bridge.core import Core

    app, call = world.app, Core(world.app).call()
    await node_block.up(world, partition="main", walltime="01:00:00")
    end = tmp_path / "end"
    began = time.monotonic()
    out = await call.run_shell(f"echo up; until [ -e {end} ]; do sleep 0.05; done; echo over", wait_s=0.5)
    assert out.phase == "running" and out.task_id in app.tasks, out
    assert time.monotonic() - began < 30 and "past the 0.5 s its call waited — it was NOT cut" in out.notice, out.notice
    assert out.globus_task_id and app.ledger.itask(out.globus_task_id)["handle"] == out.task_id   # (a later server's)
    polled = await call.poll_task(out.task_id)
    assert polled.phase == "running" and "past the 0.5 s its call waited" in polled.notice, polled.notice
    busy = await call.run_shell("true", wait_s=0)
    assert busy.phase == "failed" and out.task_id in busy.notice, busy
    st = await call.stop_endpoint()
    assert st.status == "up" and "can't stop yet" in st.notice and out.task_id in st.notice, st
    waited = await call.wait_for([out.task_id], 0)
    assert waited.timed_out and waited.items[0].error is None, waited
    end.touch()
    waited = await call.wait_for([out.task_id], 60)
    assert waited.woke == [out.task_id], waited
    done = await call.poll_task(out.task_id, 30)
    assert (done.phase, done.stdout.split()) == ("complete", ["up", "over"]), done


async def _waits_of(monkeypatch, *, said=None, usual=110.0, **args) -> list[float]:
    """How long run_shell(**args) waited for a command that does not end: on the login node and on the block, where a
    call that names no wait waits `usual`. `said`: what each answer's notice says of it."""
    from hpc_bridge import commands
    from hpc_bridge.core import Core

    facility = FakeFacility()
    facility.workers = 1
    app = AppCtx(facility=facility, profile=Profile())
    app.runner_factory = lambda eid, user_endpoint_config=None, **_kw: _FakeRunner(
        eid, _Res(0, "", ""), pending=True, timeout=usual)
    _confirm_slurm(app)
    waits: list[float] = []

    async def wait_result(_fut, timeout):
        waits.append(timeout)
        raise TimeoutError

    monkeypatch.setattr(commands, "wait_result", wait_result)
    for shape in ("login", "compute"):
        out = await Core(app).call().run_shell("sleep 999", shape=shape, **args)
        assert out.phase == "running" and out.task_id.startswith(shape), out
        assert said is None or said in out.notice, out.notice
    return waits


@pytest.mark.parametrize(("wait_s", "waits"), [
    (None, 110.0), (5, 5.0), (0, 0.0), (-3, 0.0), (float("nan"), 0.0), (float("-inf"), 0.0), (1e9, 110.0),
    (float("inf"), 110.0)])
async def test_a_calls_own_wait_is_from_nothing_to_the_usual_one(monkeypatch, wait_s, waits):
    """None is the runner's own wait, as it was; nothing an agent sends makes a call wait longer than that."""
    assert await _waits_of(monkeypatch, wait_s=wait_s) == [waits] * 2


async def test_a_call_says_how_long_it_waited_not_how_long_it_was_asked_to(monkeypatch):
    """A block with a short walltime makes every wait there short: a call that asked for 100 s said it had made it."""
    assert await _waits_of(monkeypatch, wait_s=100, usual=20.0, said="past the 20 s its call waited") == [20.0] * 2
    assert await _waits_of(monkeypatch, wait_s=5, usual=20.0, said="past the 5 s its call waited") == [5.0] * 2


async def test_a_call_that_asks_no_wait_waits_as_before(monkeypatch):
    assert await _waits_of(monkeypatch) == [110.0] * 2


@pytest.mark.parametrize("taken", [True, False])
async def test_a_command_handed_back_at_once_has_the_id_globus_gave_it(monkeypatch, tmp_path, taken):
    """The SDK sends a command from a thread of its own, and only then knows its task id, by which a later server finds
    the command: a call that waits for nothing waits for that, within a bound."""
    import threading

    from hpc_bridge import commands
    from hpc_bridge.core import Core

    gid = "0f1e2d3c-4b5a-4968-8776-655443322110"
    facility = FakeFacility()
    facility.workers = 1
    app = AppCtx(facility=facility, profile=Profile())
    runner = _FakeRunner("fake-eid", _Res(0, "", ""), pending=True)
    submit = runner.submit

    def sent_later(command):
        fut = submit(command)
        fut.task_id = None
        if taken:
            threading.Timer(0.3, lambda: setattr(fut, "task_id", gid)).start()
        return fut

    runner.submit = sent_later
    app.runner_factory = lambda eid, user_endpoint_config=None, **_kw: runner
    monkeypatch.setattr(commands, "TAKEN_WAIT_S", 30.0 if taken else 0.2)
    out = await Core(app).call().run_shell("sleep 999", shape="login", wait_s=0)
    assert out.phase == "running" and out.globus_task_id == (gid if taken else None), out
    if taken:
        assert app.ledger.itask(gid)["handle"] == out.task_id


async def test_reaped_block_under_a_live_session_reasks_spend_then_recovers():
    # The return-later flow (agentic: block_reaped_resume): the server process lives on with its in-memory state,
    # the pilot block is reaped underneath it (idle-release / walltime / scancel), and the user comes back and runs
    # again. Warm -> needs_confirmation with the reason (nothing dispatched, no canary, spend clock stopped) -> a
    # fresh confirmation for the new block -> honest provisioning -> complete on the new block, same session.
    f = FakeFacility()
    f.workers = 1
    app = AppCtx(facility=f, profile=Profile())
    runner = _FakeRunner("fake-eid", _Res(0, "HPCB_REAP marker", ""))
    app.runner_factory = lambda eid, user_endpoint_config=None, **_kw: runner
    _confirm_slurm(app)
    rt = _shape_runtime(app, "compute")

    out = await _run_shell(app, "cat marker")
    assert out.phase == "complete" and out.block_state == "warm"
    assert rt.warm_since is not None and len(runner.commands) == 1

    # long past the idle window: the block idle-released, and the server knows it without looking
    rt.block.warm_confirmed_at -= 10_000
    canaries = runner.canaries
    out = await _run_shell(app, "cat marker")
    assert out.phase == "needs_confirmation" and out.block_state == "cold"
    assert "idle-released" in out.notice and "Confirm spend again" in out.notice
    assert len(runner.commands) == 1 and runner.canaries == canaries  # nothing submitted: no new block requested
    assert rt.warm_since is None            # the spend clock stopped (banked), not left running through the gap
    assert rt.spend_confirmed is False      # the acknowledgement covered the reaped block only

    # the user confirms the new block; it cold-starts honestly, then a worker answers and the session carries on
    runner._canary = CanaryResult(ok=False, error="timeout")
    res = await _ensure_endpoint_up(app, confirm_spend=True)
    assert res.status == "provisioning"
    runner._canary = CanaryResult(ok=True, worker_host="b002", worker_python="3.11.7", worker_dill="0.3.9")
    out = await _run_shell(app, "cat marker")
    assert out.phase == "complete" and out.block_state == "warm"
    assert "HPCB_REAP" in out.stdout and len(runner.commands) == 2
    assert rt.warm_since is not None        # a fresh clock for the new block


# --- a scheduler job submitted by hand (2026-10-10) ------------------------------------------------------------------
# A job submitted from the free login shape, or from inside a compute block (a new job beside it), bills the
# allocation, yet the spend floor never sees it; the result says so. The shared corpus (tests/submission_corpus.py)
# holds the commands — the harness grader is held to the same one.


def test_scheduler_submission_matches_the_shared_corpus():
    from hpc_bridge.scheduler_ops import _scheduler_submission
    from tests.submission_corpus import CORPUS, KNOWN_LIMITS

    for cmd, inside_job, want in CORPUS:
        assert _scheduler_submission(cmd, inside_job=inside_job) == want, (cmd, inside_job)
    for cmd, inside_job in KNOWN_LIMITS:  # documented misses: if one starts matching, move it into the corpus
        assert _scheduler_submission(cmd, inside_job=inside_job) is None, cmd


def test_scheduler_submission_is_linear_and_bounded():
    import time

    from hpc_bridge.scheduler_ops import Unanalysable, _scheduler_submission

    for cmd in ("echo " + "A" * 1_000_000 + " | base64 -d > f", 'echo "' + "A" * 1_000_000 + '" > f',
                'echo "' + "$(" * 20_000, 'echo "' + "`a" * 20_000 + '"', '"$(' * 2_000 + "sbatch x" + ')"' * 2_000):
        t0 = time.process_time()   # (its own work: a busy machine's other work is not counted)
        try:
            _scheduler_submission(cmd)
        except Unanalysable:   # nesting past the depth cap is not read, and the reading says so (2026-12-08)
            assert "sbatch" in cmd, cmd[:40]
        assert time.process_time() - t0 < 3.0, cmd[:40]


def _login_app(res, *, pending=False):
    f = FakeFacility()
    f.workers = 1
    app = AppCtx(facility=f, profile=Profile())
    runner = _FakeRunner("fake-eid", res, pending=pending)
    app.runner_factory = lambda eid, user_endpoint_config=None, **_kw: runner
    return app


async def test_login_shape_submission_says_it_bills_and_is_not_tracked():
    app = _login_app(_Res(0, "Submitted batch job 42\n", ""))
    out = await _run_shell(app, "cd ~/x && sbatch job.sh", shape="login")
    assert out.phase == "complete" and out.stdout.startswith("Submitted")  # never blocked: the user may have asked
    assert "submitted a scheduler job from the login node" in out.notice and "bills the user's allocation" in out.notice
    assert "stop_endpoint does not cancel it" in out.notice and "spend confirmation" in out.notice
    assert "`scancel <jobid>`" in out.notice
    out = await _run_shell(app, "qsub -q debug job.pbs", shape="login")
    assert "`qdel <jobid>`" in out.notice
    assert (await _run_shell(app, "squeue -u $USER; command -v sbatch", shape="login")).notice is None  # a mention


async def test_a_refused_submission_says_no_job_was_created():
    app = _login_app(_Res(1, "", "sbatch: error: invalid partition specified: nope"))
    out = await _run_shell(app, "cd run && sbatch -p nope job.sh", shape="login")
    assert "exited 1 with no job id" in out.notice and "none was created and nothing is billed" in out.notice
    assert "Cancel" not in out.notice and "spend" in out.notice


async def test_a_nonzero_exit_claims_a_refusal_only_when_it_is_the_schedulers_own_answer():
    # Review round 2 (2026-10-10): the line's exit code is the scheduler's answer only when the submit is the LAST
    # command, prints no receipt, and does not wait for the job — else jobs may well be queued and billing.
    for res, cmd in (
        (_Res(1, "Submitted batch job 41\nSubmitted batch job 42\n", "sbatch: error: QOSMaxSubmitJobPerUserLimit"),
         "for f in a.sh b.sh c.sh; do sbatch $f; done"),                       # two queued, the third refused
        (_Res(1, "Submitted batch job 42\n", ""), "sbatch job.sh; squeue -u $USER | grep -q RUNNING"),
        (_Res(3, "", ""), "sbatch --wait job.sh"),                              # the JOB's exit code
        (_Res(2, "", ""), "qsub -W block=true job.pbs"),
        (_Res(1, "", ""), "sbatch job.sh && tail -1 out.log"),                  # the exit code may be tail's
        (_Res(123, "Submitted batch job 41\nSubmitted batch job 42\n", "sbatch: error: QOSMaxSubmitJobPerUserLimit"),
         "ls *.sh | xargs -n1 sbatch"),                                         # last, but receipts were printed
        # dependency chains: the first job's id is CAPTURED (no receipt in stdout) and only the second is refused
        (_Res(1, "", "sbatch: error: Job dependency problem"),
         "JID=$(sbatch --parsable a.sh); sbatch --dependency=afterok:$JID b.sh"),
        (_Res(1, "", "sbatch: error: QOSMaxSubmitJobPerUserLimit"),
         "sbatch --parsable a.sh > a.jid && sbatch -d afterok:$(cat a.jid) b.sh"),
        (_Res(1, "", "qsub: illegal -W value"), "J1=$(qsub a.pbs); qsub -W depend=afterok:$J1 b.pbs"),
        (_Res(124, "", ""), "timeout 60 sbatch job.sh"),                          # 124 is timeout's, not sbatch's
    ):
        out = await _run_shell(_login_app(res), cmd, shape="login")
        assert "nothing is billed" not in out.notice and "may have submitted" in out.notice, cmd
        assert "lists what was queued" in out.notice and "Cancel it with" in out.notice, cmd


async def test_a_job_receipt_in_the_output_means_a_job_may_exist():
    # The one direct submit exited non-zero but printed a receipt: Slurm --parsable prints the bare id, PBS its job id.
    out = await _run_shell(_login_app(_Res(1, "4242\n", "")), "sbatch --parsable job.sh", shape="login")
    assert "nothing is billed" not in out.notice and "`squeue -u $USER` lists what was queued" in out.notice
    out = await _run_shell(_login_app(_Res(1, "12345.pbs01.example.org\n", "")), "qsub job.pbs", shape="login")
    assert "nothing is billed" not in out.notice and "`qstat -u $USER` lists what was queued" in out.notice
    assert "`qdel <jobid>`" in out.notice
    out = await _run_shell(_login_app(_Res(1, "", "")), "qsub job.pbs", shape="login")
    assert "nothing is billed" in out.notice     # no receipt, the only submit, its own exit: refused


async def test_login_shell_reads_the_receipt_too():
    from hpc_bridge.server import _login_shell

    class _Ssh(FakeFacility):
        async def login_exec(self, command):
            return (1, "Submitted batch job 9\n", "sbatch: warning: something")

    res = await _login_shell(AppCtx(facility=_Ssh(), profile=Profile()), "sbatch job.sh")
    assert "nothing is billed" not in res.notice and "may have submitted" in res.notice


async def test_the_submission_is_recognised_before_the_command_is_dispatched(monkeypatch):
    # Detection must not sit between the submit and its poll handle (a cancel there would orphan a running task).
    from hpc_bridge import scheduler_ops

    events = []
    real = scheduler_ops._submission

    def spy(command, **kw):
        events.append("detect")
        return real(command, **kw)

    monkeypatch.setattr(scheduler_ops, "_submission", spy)
    app = _login_app(_Res(0, "", ""), pending=True)
    runner = app.runner_factory("fake-eid")
    submit = runner.submit
    runner.submit = lambda cmd: (events.append("submit"), submit(cmd))[1]
    out = await _run_shell(app, "sbatch job.sh", shape="login")
    assert out.phase == "running" and events == ["detect", "submit"]


async def test_a_finished_srun_is_reported_in_the_past_without_a_cancel():
    app = _login_app(_Res(0, "c001\n", ""))
    out = await _run_shell(app, "srun -N1 hostname", shape="login")
    assert "ran as a scheduler job from the login node and has finished" in out.notice
    assert "it billed the user's allocation" in out.notice and "Cancel" not in out.notice


async def test_compute_shape_sbatch_is_a_new_job_but_srun_is_the_blocks_own_step():
    app = _login_app(_Res(0, "Submitted batch job 77\n", ""))
    _confirm_slurm(app)  # the user approved a block, not a 48 h job beside it
    out = await _run_shell(app, "sbatch -t 48:00:00 long.sh")  # shape omitted -> compute
    assert "from inside the compute block (a new job beside this block)" in out.notice
    assert "stop_endpoint does not cancel it" in out.notice
    assert (await _run_shell(app, "srun -n 4 ./mpi_app")).notice is None


async def test_login_shape_submission_still_running_keeps_both_notices():
    app = _login_app(_Res(0, "", ""), pending=True)
    out = await _run_shell(app, "srun -N1 ./long", shape="login")
    assert out.phase == "running" and "poll_task" in out.notice
    assert "`srun` here is running as a scheduler job" in out.notice and "`scancel <jobid>`" in out.notice
    out = await _run_shell(_login_app(_Res(0, "", ""), pending=True), "sleep 60; sbatch x.sh", shape="login")
    assert "submits (or has already submitted) a scheduler job" in out.notice   # not "submitted" while it runs


async def test_poll_task_result_carries_the_submission_notice():
    from hpc_bridge.server import _poll_task

    app = _login_app(_Res(0, "", ""), pending=True)
    runner = app.runner_factory("fake-eid")
    app.runner_factory = lambda eid, user_endpoint_config=None, **_kw: runner
    out = await _run_shell(app, "sleep 300; sbatch long.sh", shape="login")
    assert out.phase == "running"
    runner.futures[0].finish(_Res(0, "Submitted batch job 7\n", ""))
    done = await _poll_task(app, out.task_id)
    assert done.phase == "complete" and "submitted a scheduler job from the login node" in done.notice
    assert "`scancel <jobid>`" in done.notice


async def test_login_shell_submission_carries_the_notice():
    from hpc_bridge.server import _login_shell

    class _Ssh(FakeFacility):
        async def login_exec(self, command):
            return (0, "Submitted batch job 42\n", "")

    app = AppCtx(facility=_Ssh(), profile=Profile())
    res = await _login_shell(app, "sbatch -A lab job.sh")
    assert res.exit_code == 0 and "from the login node" in res.notice and "bills the user's allocation" in res.notice
    assert (await _login_shell(app, "sinfo -h")).notice is None


async def test_submission_notice_never_fails_the_command(monkeypatch):
    from hpc_bridge import scheduler_ops

    def boom(_command, **_kw):
        raise RecursionError("pathological input")

    monkeypatch.setattr(scheduler_ops, "_submission", boom)
    out = await _run_shell(_login_app(_Res(0, "ok", "")), "sbatch job.sh", shape="login")
    assert out.phase == "complete" and out.stdout == "ok" and out.notice is None


def test_long_work_advice_puts_the_spend_on_a_batch_job():
    from hpc_bridge.dispatch import failure_outcome
    from hpc_bridge.notices.outcomes import _running_outcome

    mep = FakeFacility()
    mep.supported_shapes = ("compute",)  # a compute-only facility: a batch job comes from inside the block, same rule
    for fac in (FakeFacility(), mep):
        notice = _running_outcome(AppCtx(facility=fac, profile=Profile()), "compute-1", 1780).notice
        assert "checkpoint and resume" in notice and "only with the user's spend confirmation" in notice
    assert "spend confirmation" in failure_outcome(TimeoutError(), "warm").notice


# ---- one session, several connections (build_server(shared)) -----------------------------------------------------------

async def test_a_connection_to_a_shared_session_ends_as_its_client_and_the_session_goes_on():
    """The session is its owner's: a connection makes a client of it and lets go of it, and neither the session, its
    background work nor the other connection notices."""
    shared, bound = _facilities("anvil", "delta")
    for name in bound:   # the server's own client says yes to both blocks
        await shared.call(facility=name).ensure_endpoint_up(confirm_spend=True)
    kept = shared.app.reconciler.start("batch", asyncio.sleep(3600))
    served = build_server(shared)

    async def ran(connection) -> str:
        out = (await connection.call_tool("run_shell", {"command": "hostname"})).structuredContent
        assert out["phase"] == "complete", out
        return out["stdout"].strip()

    async with create_connected_server_and_client_session(served._mcp_server) as two:
        async with create_connected_server_and_client_session(served._mcp_server) as one:
            default, b, a = shared.app.clients
            assert default is shared.app.client and len({c.session_token for c in (default, a, b)}) == 3
            connected(shared.app.for_client(a).on(bound["delta"]))
            for connection in (one, two):   # …which is no yes of theirs
                asked = await connection.call_tool("run_shell", {"command": "hostname"})
                assert asked.structuredContent["phase"] == "needs_confirmation", asked
                await connection.call_tool("ensure_endpoint_up", {"confirm_spend": True})
            assert (await ran(one), await ran(two)) == ("delta", "anvil")
        assert shared.app.clients == [default, b] and shared.app.left_tokens == {a.session_token}
        assert await ran(two) == "anvil" and not kept.done()
    assert shared.app.clients == [default] and not kept.done()
    assert shared.app.facility_manager.contexts == (bound["anvil"], bound["delta"])
    assert (await shared.call().run_shell("hostname")).stdout.strip() == "delta"
    await shared.close()
    assert kept.cancelled()


async def test_servers_on_one_shared_session_give_their_clients_their_own_tools_and_ceiling():
    shared, _bound = _facilities("anvil")
    plain, capped = build_server(shared), build_server(shared, reach=True, envelope_max="5")
    async with create_connected_server_and_client_session(plain._mcp_server) as one, \
            create_connected_server_and_client_session(capped._mcp_server) as two:
        tools = [{t.name for t in (await c.list_tools()).tools} for c in (one, two)]
        _default, a, b = shared.app.clients
        assert (a.reach, a.envelope_max) == (False, None) and (b.reach, b.envelope_max) == (True, "5")
    assert "submit_job" not in tools[0] and "submit_job" in tools[1]


@pytest.mark.parametrize("given", [{"reach": True}, {"reach": False}, {"envelope_max": "5"}, {"envelope_max": ""}])
def test_a_server_of_its_own_takes_its_tools_and_ceiling_from_the_environment(given):
    """Given here they would be dropped in silence: a ceiling the caller believes in, and nobody keeps."""
    with pytest.raises(ValueError, match="HPC_BRIDGE_REACH and HPC_BRIDGE_ENVELOPE_MAX"):
        build_server(**given)


async def test_a_server_of_its_own_starts_a_session_per_connection_and_closes_it(monkeypatch):
    """The stdio server's way, as before: what it starts, it closes."""
    closed = []
    real = Core.close

    async def close(self):
        closed.append(self)
        await real(self)

    monkeypatch.setattr(Core, "close", close)
    for v in ("HPC_BRIDGE_ENDPOINT_ID", "HPC_BRIDGE_MACHINE", "HPC_BRIDGE_FACILITY"):
        monkeypatch.delenv(v, raising=False)
    served = build_server()
    for n in (1, 2):
        async with create_connected_server_and_client_session(served._mcp_server) as connection:
            await connection.list_tools()
            assert len(closed) == n - 1
        assert len(closed) == n
    assert closed[0].app.session is not closed[1].app.session
