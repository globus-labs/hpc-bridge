"""The session's spend figure, `session_spend` (the 2026-12 modelling review, slice M2: C1 and C3). Test-first:
every test here ran red on main at 80057b6, but the guards that hold C1 in place (the by-hand detector, every tool
wrapped, the answer through FastMCP's own Tool.run).

- C1: every answer that carries `session_spend` gets it in ONE place, at the tool boundary, from the session's real
  total (since the user's decision of 2026-12-06: its node-hours, or billing units with a charge factor, with
  `session_spend_unit` beside it — tests/test_session_spend_units.py), 0 only when nothing billed. It had been carried
  by hand, and 69 of 111 answer constructions relied on the model's default, 0.0: run_shell's busy, cold-start, error,
  no-facility and shape-reject answers said 0.0 beside a real total of null or 1.0 (probes P1, P2). Review had fixed
  this class twice already, one path at a time.
- (C2, a sleep-inclusive spend clock, is not here: the REPL clock is monotonic, so a laptop sleep pauses it — a known
  limitation; a sleep-inclusive clock for the spend clock and the presumptions alike is the planned fix.)
- C3: the bill started at the call that read the block's proof, not at the proof (probe P3: 25 s late), and a check's
  answer older than 30 s was set aside unread. It now starts at the earliest proof of the block's job.
"""
from __future__ import annotations

import ast
import asyncio
import inspect
import time
from pathlib import Path

import pytest

from hpc_bridge import core, cost, server, spend_view, warmth
from hpc_bridge.context import AppCtx, ShapeRuntime
from hpc_bridge.models import BatchStatus, EndpointStatus, ShellOutcome
from hpc_bridge.profile import Profile
from hpc_bridge.runner import CanaryResult, GlobusRunner
from hpc_bridge.server import (
    _drop_compute_shape,
    _ensure_endpoint_up,
    _poll_task,
    _reset_session,
    _run_shell,
    _status,
    _stop_endpoint,
    _teardown_endpoint,
)
from tests.fakes import FakeFacility
from tests.support.runners import _FakeRunner, _Res
from tests.support.sessions import _Ctx


def _app(runner=None, *, factor: float | None = None, billed: float = 0.0, **facility) -> AppCtx:
    """A bound fake facility whose session has already billed `billed` node-hours on blocks it released."""
    f = FakeFacility()
    f.workers = 1
    for k, v in facility.items():
        setattr(f, k, v)
    app = AppCtx(facility=f, profile=Profile(), charge_factor=factor)
    run = runner or _FakeRunner("fake-eid", _Res(0, "ok", ""))
    app.runner_factory = lambda eid, user_endpoint_config=None, **_kw: run
    app.released_spend = billed
    return app


def _same(said: float | None, real: float | None, filled: float | None = None) -> bool:
    """The answer says the session's real total: both not known, or the same number — or, where a block's clock runs,
    a number between `filled` (the total read as the answer reached the tool boundary: `_read_at_the_boundary`) and
    `real`, read after the call. An equality within 1e-6 of a read after the call failed when a loaded machine paused
    between the two reads (2026-12-08): 1e-6 of a node-hour is 3.6 ms of one node's clock."""
    if said is None or real is None:
        return said is None and real is None
    return (real if filled is None else filled) <= said <= real


def _read_at_the_boundary(mp) -> list[tuple[object, float]]:
    """The session's total read as each answer reaches the tool boundary (server.with_session_spend, the one place the
    figure is filled), with the answer itself (`_filled_read` finds it by identity): the lower bound of what the
    answer can say while a block's clock runs."""
    reads: list[tuple[object, float]] = []
    fill = server.with_session_spend

    def reading(app, out):
        if not any(seen is out for seen, _ in reads):
            reads.append((out, cost._total_session_spend(app)))
        return fill(app, out)

    mp.setattr("hpc_bridge.calls.with_session_spend", reading)
    return reads


def _filled_read(reads: list[tuple[object, float]], out: object) -> float | None:
    return next((v for seen, v in reads if seen is out), None)


# ---- C1: P1 and P2, the probes ---------------------------------------------------------------------------------------

@pytest.mark.parametrize("factor", [None, 1.0])
async def test_p1_a_busy_session_says_the_spend_its_block_is_billing(factor):
    app = _app(_FakeRunner("fake-eid", _Res(0, "ok", ""), pending=True), factor=factor)
    assert (await _ensure_endpoint_up(app, confirm_spend=True)).status == "up"
    assert (await _run_shell(app, "sleep 3600")).phase == "running"   # it outlives the sync-wait: a poll handle
    app.shapes["compute"].warm_since -= 3600                           # the block has billed an hour
    before = cost._total_session_spend(app)
    busy = await _run_shell(app, "pwd")                                # the same session: refused, nothing ran
    after = cost._total_session_spend(app)
    assert busy.phase == "failed" and "still has a task running" in (busy.notice or "")
    assert after == pytest.approx(1.0, abs=1e-3)                       # 1 node-hour (× factor 1)
    # it said 0.0. The session's total as the call read it: its clock runs, so it lies between a read before the call
    # and one after (an equality within 1e-6 of a read after it failed on a loaded machine: 3.6 ms of one node's clock)
    assert busy.session_spend is not None and before <= busy.session_spend <= after, (before, busy.session_spend, after)


async def test_p2_a_cold_start_after_a_stop_says_what_the_stop_banked():
    runner = _FakeRunner("fake-eid", _Res(0, "ok", ""))
    app = _app(runner, factor=1.0)
    assert (await _ensure_endpoint_up(app, confirm_spend=True)).status == "up"
    app.shapes["compute"].warm_since -= 3600
    await _drop_compute_shape(app)                                     # a stop's step: 1 node-hour banked
    runner._canary = CanaryResult(ok=False, error="timeout")           # the next block is still queued
    up = await _ensure_endpoint_up(app, confirm_spend=True)
    cold = await _run_shell(app, "true")
    assert up.status == "provisioning" and up.session_spend == pytest.approx(1.0, abs=1e-3)
    assert cold.phase == "cold_start" and cold.session_spend == pytest.approx(1.0, abs=1e-3)   # it said 0.0


# ---- C1: the guard — every early answer says the session's real total ------------------------------------------------

async def _reserved(app, _mp):
    out = await _run_shell(app, "true", session_id="_hpc-bridge-mine", agent_call=True)
    assert "reserved" in (out.notice or "")
    return out


async def _no_facility(app, _mp):
    app.facility.implicit = True
    out = await _run_shell(app, "true")
    assert "No facility connected" in (out.notice or "")
    return out


async def _shape_not_served(app, _mp):
    app.facility.supported_shapes = ("compute",)
    out = await _run_shell(app, "true", shape="login")
    assert "isn't available on this facility" in (out.notice or "")
    return out


async def _spend_not_confirmed(app, _mp):
    out = await _run_shell(app, "true")
    assert out.phase == "needs_confirmation"
    return out


async def _cold_start(app, _mp):
    app.runner_factory("fake-eid")._canary = CanaryResult(ok=False, error="timeout")
    assert (await _ensure_endpoint_up(app, confirm_spend=True)).status == "provisioning"
    out = await _run_shell(app, "true")
    assert out.phase == "cold_start"
    return out


async def _login_expired(app, _mp):
    app.runner_factory("fake-eid")._canary = CanaryResult(ok=False, error="invalid_grant", login_expired=True)
    await _ensure_endpoint_up(app, confirm_spend=True)
    out = await _run_shell(app, "true")
    assert out.phase == "failed" and "Globus" in (out.notice or "")
    return out


async def _busy(app, _mp):
    app.runner_factory("fake-eid").pending = True
    assert (await _ensure_endpoint_up(app, confirm_spend=True)).status == "up"
    assert (await _run_shell(app, "sleep 3600")).phase == "running"
    out = await _run_shell(app, "pwd")
    assert "still has a task running" in (out.notice or "")
    return out


async def _busy_in_its_sync_wait(app, _mp):
    assert (await _ensure_endpoint_up(app, confirm_spend=True)).status == "up"
    app.sessions_waiting.add("default")                    # another call's command on it is still in its sync-wait
    out = await _run_shell(app, "pwd", agent_call=True)
    assert "still waiting for its result" in (out.notice or "")
    return out


async def _tool_error(app, mp):
    async def boom(*_a, **_k):
        raise RuntimeError("boom")

    mp.setattr("hpc_bridge.commands._ready_session", boom)
    out = await server.run_shell("true", _Ctx(app))       # the tool itself: its own error answer
    assert out.phase == "failed" and "boom" in (out.notice or "")
    return out


async def _reset_reserved(app, _mp):
    out = await _reset_session(app, "_hpc-bridge-mine", agent_call=True)
    assert "reserved" in (out.notice or "")
    return out


async def _poll_unknown(app, _mp):
    out = await _poll_task(app, "task-nope")
    assert "no task" in (out.notice or "")
    return out


async def _ensure_no_facility(app, _mp):
    app.facility.implicit = True
    return await _ensure_endpoint_up(app)


async def _ensure_malformed(app, _mp):
    out = await _ensure_endpoint_up(app, partition="no spaces allowed")
    assert "invalid partition" in (out.notice or "")
    return out


async def _ensure_size_refused(app, _mp):
    out = await _ensure_endpoint_up(app, cores=-1)
    assert "Nothing in this call was set" in (out.notice or "")
    return out


async def _ensure_down_on_error(app, mp):
    async def boom(*_a, **_k):
        raise RuntimeError("boom")

    mp.setattr(warmth, "_provision", boom)
    out = await _ensure_endpoint_up(app, confirm_spend=True)
    assert out.status == "down" and "boom" in (out.notice or "")
    return out


async def _ensure_spend_question(app, _mp):
    out = await _ensure_endpoint_up(app)
    assert out.status == "needs_confirmation"
    return out


async def _status_listing(app, _mp):
    out = await _status(app)
    assert out.kind == "list"
    return out


async def _stop_nothing_up(app, _mp):
    return await _stop_endpoint(app)


async def _teardown_nothing_up(app, _mp):
    out = await _teardown_endpoint(app)
    assert out.status == "down"
    return out


_EARLY = [_reserved, _no_facility, _shape_not_served, _spend_not_confirmed, _cold_start, _login_expired, _busy,
          _busy_in_its_sync_wait, _tool_error, _reset_reserved, _poll_unknown, _ensure_no_facility, _ensure_malformed,
          _ensure_size_refused, _ensure_down_on_error, _ensure_spend_question, _status_listing, _stop_nothing_up,
          _teardown_nothing_up]


async def test_every_early_answer_says_the_sessions_real_spend(monkeypatch, tmp_path):
    """run_shell's, reset_session's, poll_task's, ensure_endpoint_up's, status's, stop's and teardown's answers that
    return before (or instead of) any work: each says the session's real total — its node-hours with no charge
    factor, priced with one — and 0 only when nothing billed (never None there)."""
    wrong = []
    for factor, billed in ((None, 1.0), (1.0, 1.0), (1.0, 0.0), (None, 0.0)):
        for i, path in enumerate(_EARLY):
            with monkeypatch.context() as mp:
                # each path on a ledger of its own: a block request an earlier path recorded is, to a teardown with
                # nothing up, a block on record that may still bill, which it answers `draining` for (#287)
                mp.setenv("HPC_BRIDGE_STATE_DIR", str(tmp_path / f"state-{factor}-{billed}-{i}"))
                app = _app(_FakeRunner("fake-eid", _Res(0, "ok", "")), factor=factor, billed=billed)
                reads = _read_at_the_boundary(mp)
                out = await path(app, mp)
                real = cost._total_session_spend(app)
            if not _same(out.session_spend, real, _filled_read(reads, out)):
                wrong.append(f"{path.__name__} (factor {factor}, billed {billed}): said {out.session_spend}, "
                             f"the session's total is {real}")
            if billed == 0.0 and real == 0.0 and out.session_spend is None:
                wrong.append(f"{path.__name__}: nothing billed read as not known")
    assert not wrong, "\n".join(wrong)


def test_an_answer_nobody_filled_says_not_known_never_free():
    """The safety net: a builder the boundary somehow missed says None ("not known"), never 0.0 (free)."""
    for out in (ShellOutcome(phase="complete", block_state="warm"), EndpointStatus(status="up", block_state="warm"),
                BatchStatus(phase="refused")):
        assert out.session_spend is None, type(out).__name__


async def test_the_boundary_fills_only_what_no_builder_set_and_a_detach_keeps_the_sessions_total():
    """The boundary fills the figure and its unit together, only where no builder set them (the first fill stands: the
    tools and their inner functions each wrap). A facility endpoint's detach drops every shape, and the session's
    total survives it (the user's decision of 2026-12-06: it had started again from 0, so a teardown and a detach had
    to read their figure before the reset and carry it by hand)."""
    app = _app(factor=None, billed=1.0)
    kept = spend_view.with_session_spend(app, EndpointStatus(status="down", block_state="cold", session_spend=1.5,
                                                       session_spend_unit="node-hours"))
    assert kept.session_spend == 1.5
    filled = spend_view.with_session_spend(app, ShellOutcome(phase="failed", block_state="cold"))
    assert filled.session_spend == pytest.approx(1.0) and filled.session_spend_unit == "node-hours"
    assert {"session_spend", "session_spend_unit"} <= filled.model_fields_set
    # end to end: a facility endpoint's detach drops every shape; the session keeps what its block billed
    mep = _app(factor=1.0, supported_shapes=("compute",))
    assert (await _ensure_endpoint_up(mep, confirm_spend=True)).status == "up"
    mep.shapes["compute"].warm_since -= 3600
    st = await _teardown_endpoint(mep)
    assert st.status == "down" and st.session_spend is not None and st.session_spend >= 1.0 - 1e-3
    assert st.session_spend_unit == "billing units"
    assert spend_view.session_bill(mep).spent == pytest.approx(st.session_spend)   # it read 0.0: "a new binding's"


# The functions that may set `session_spend` (and its unit) themselves: the boundary alone. A teardown and a facility
# detach had carried their own, read before the binding reset to 0; the reset keeps the session's total now.
_BY_HAND = {("spend_view.py", "with_session_spend")}


def _sets_session_spend(node: ast.AST) -> bool:
    """Any way the product could set the figure or its unit itself: a keyword (a constructor, `model_copy`, `dict(…)`),
    a store to the attribute (an assignment, `+=`, a tuple unpacking), a dict key (`model_copy(update=…)`, a `**{…}`
    mapping), a store by subscript (`__dict__["session_spend"]`, a kwargs dict), or a call that names the field
    (`setattr`, `object.__setattr__`, `__dict__.update`)."""
    names = ("session_spend", "session_spend_unit")
    if isinstance(node, ast.keyword):
        return node.arg in names
    if isinstance(node, ast.Attribute):
        return node.attr in names and isinstance(node.ctx, ast.Store)
    if isinstance(node, ast.Subscript):
        return (isinstance(node.ctx, ast.Store) and isinstance(node.slice, ast.Constant)
                and node.slice.value in names)
    if isinstance(node, ast.Dict):
        return any(isinstance(k, ast.Constant) and k.value in names for k in node.keys)
    if not isinstance(node, ast.Call):
        return False
    f = node.func
    setter = ((isinstance(f, ast.Name) and f.id == "setattr")
              or (isinstance(f, ast.Attribute) and f.attr in ("__setattr__", "setdefault")))
    return setter and any(isinstance(a, ast.Constant) and a.value in names for a in node.args)


def test_the_by_hand_guard_sees_every_way_to_set_it():
    """Review round 1: the guard missed `object.__setattr__`, a `__dict__[…]` store and a tuple unpacking."""
    ways = ["out.session_spend = 1.0", "out.session_spend += 1.0", "a.session_spend, b = 1.0, 2",
            "setattr(out, 'session_spend', 1.0)", "object.__setattr__(out, 'session_spend', 1.0)",
            "out.__dict__['session_spend'] = 1.0", "kw['session_spend'] = 1.0",
            "ShellOutcome(phase='x', session_spend=1.0)", "ShellOutcome(**{'session_spend': 1.0})",
            "ShellOutcome(**dict(session_spend=1.0))", "out.model_copy(update={'session_spend': 1.0})",
            "out.__dict__.update(session_spend=1.0)"]
    ways += ["out.session_spend_unit = 'node-hours'", "ShellOutcome(phase='x', session_spend_unit='node-hours')"]
    missed = [code for code in ways if not any(_sets_session_spend(n) for n in ast.walk(ast.parse(code)))]
    assert not missed
    assert not any(_sets_session_spend(n) for n in ast.walk(ast.parse("x = out.session_spend")))   # a read


def test_no_answer_carries_session_spend_by_hand():
    """The structural half of the guard: nothing in the product sets `session_spend` outside the boundary (and the two
    answers above), so a new answer cannot forget it, nor carry a figure of its own."""
    found: set[tuple[str, str]] = set()

    def walk(node: ast.AST, path: Path, fn: str) -> None:
        for child in ast.iter_child_nodes(node):
            inner = child.name if isinstance(child, ast.FunctionDef | ast.AsyncFunctionDef) else fn
            if _sets_session_spend(child):
                found.add((path.name, inner))
            walk(child, path, inner)

    for path in sorted(Path(server.__file__).parent.rglob("*.py")):
        walk(ast.parse(path.read_text()), path, "<module>")
    assert found == _BY_HAND


async def _noop() -> None:
    return None


def test_every_tool_whose_answer_carries_the_figure_fills_it_at_the_boundary():
    """Every registered tool (reach off and on) that answers with a ShellOutcome, an EndpointStatus or a BatchStatus is
    a call (core.ToolCall) behind the `_fills_spend` boundary — so a new tool cannot answer without the figure."""
    from mcp.server.fastmcp import FastMCP

    boundary = server._fills_spend(_noop).__code__          # every wrapper shares its code
    carrying, missing = set(), []
    for reach in (False, True):
        mcp = FastMCP("probe")
        server._register_tools(mcp, reach=reach)
        for tool in mcp._tool_manager.list_tools():
            ret = inspect.unwrap(tool.fn).__annotations__.get("return")
            if getattr(ret, "__name__", ret) in ("ShellOutcome", "EndpointStatus", "BatchStatus"):
                carrying.add(tool.name)
                if getattr(core.ToolCall, tool.name).__code__ is not boundary:
                    missing.append(f"{tool.name} (reach {reach})")
    assert not missing
    assert carrying == {"ensure_endpoint_up", "run_shell", "poll_task", "reset_session", "stop_endpoint",
                        "teardown_endpoint", "status", "run_batch"}


async def test_a_busy_answer_carries_the_figure_through_fastmcps_own_tool_run():
    """C1 end to end through FastMCP's Tool.run (argument validation, the Context injected as a keyword, the result
    converted to the structured content the agent reads), as review round 1's probe_fastmcp ran it."""
    app = _app(_FakeRunner("fake-eid", _Res(0, "ok", ""), pending=True), factor=1.0)
    ctx = _Ctx(app)
    tm = server.mcp._tool_manager
    assert (await tm.get_tool("ensure_endpoint_up").run({"confirm_spend": True}, context=ctx)).status == "up"
    assert (await tm.get_tool("run_shell").run({"command": "sleep 3600"}, context=ctx)).phase == "running"
    app.shapes["compute"].warm_since -= 3600
    before = cost._total_session_spend(app)
    busy = await tm.get_tool("run_shell").run({"command": "pwd"}, context=ctx, convert_result=True)
    after = cost._total_session_spend(app)
    # the session's total as the call read it: its clock runs, so it lies between a read before and one after (an
    # equality with a read after the call failed when a loaded machine took more than the few ms pytest.approx allows)
    assert before <= busy[1]["session_spend"] <= after and busy[1]["session_spend"] >= 1.0, (before, busy[1], after)


def test_the_figure_says_whose_blocks_it_counts():
    """Review round 1: the field says whose work it counts — since the one spend system's step 4, everything the
    session started, not its compute blocks alone."""
    for model in (ShellOutcome, EndpointStatus, BatchStatus):
        said = model.model_fields["session_spend"].description or ""
        assert "blocks" in said and "job" in said and "swarm" in said and "campaign" in said, model.__name__


# ---- C3: the bill starts at the block's proof --------------------------------------------------------------------------

async def test_p3_the_bill_starts_at_the_blocks_proof_not_at_the_call_that_read_it():
    now = time.monotonic()
    answered = CanaryResult(ok=True, worker_host="c1", worker_python="3.12", worker_dill="0.3.9", worker_job="112",
                            answered_at=now - 25.0)            # the worker answered 25 s before this call read it
    app = _app(_FakeRunner("fake-eid", _Res(0, "ok", ""), canary_result=answered), factor=1.0)
    up = await _ensure_endpoint_up(app, confirm_spend=True)
    rt = app.shapes["compute"]
    assert up.status == "up" and rt.block.since == pytest.approx(now - 25.0)
    assert rt.warm_since == rt.block.since                     # it started 25 s after the proof
    assert up.session_spend >= 25.0 / 3600


def _canary_out(job: str) -> str:
    return f"HPCB_CANARY\n3.13.12 0.3.9 b001\nHPCB_JOB {job}\n"


async def _confirmed_after_a_stale_answer(monkeypatch, stale_job: str, fresh_job: str) -> ShapeRuntime:
    """A confirmed block whose first check timed out; its block then answered it 100 s before the next call, which
    finds that answer stale (past the runner's 30 s freshness), asks again and is answered by `fresh_job`."""
    pytest.importorskip("globus_compute_sdk")
    from tests.test_runner import _CanaryFuture, _QueueExecutor, _ShellRes

    monkeypatch.setattr(warmth, "canary_timeout_s", lambda: 0.1)   # the still-queued check's wait, in brief
    queued = _CanaryFuture(pending=True)
    compute = _QueueExecutor(queued, _CanaryFuture(result=_ShellRes(_canary_out(fresh_job))))
    login = _QueueExecutor(*[_CanaryFuture(result=_ShellRes("")) for _ in range(5)])   # the pilot probe's

    def factory(eid, user_endpoint_config=None, **_kw):
        mine = compute if (user_endpoint_config or {}).get("compute") else login
        return GlobusRunner(eid, executor_factory=lambda: mine)

    f = FakeFacility()
    f.workers = 1
    app = AppCtx(facility=f, profile=Profile(), charge_factor=1.0)
    app.runner_factory = factory
    assert (await _ensure_endpoint_up(app, confirm_spend=True)).status == "provisioning"
    queued.resolve(_ShellRes(_canary_out(stale_job)))             # the block came up and answered the queued check…
    rt = app.shapes["compute"]
    rt.runner._canary_done_at = time.monotonic() - 100            # …100 s ago, while nobody was calling
    assert (await _ensure_endpoint_up(app)).status == "up"
    assert len(compute.submitted) == 2                            # that answer was stale: the block was asked again
    return rt


async def test_c3_an_answer_set_aside_as_stale_still_dates_the_bill(monkeypatch):
    rt = await _confirmed_after_a_stale_answer(monkeypatch, "112", "112")
    assert time.monotonic() - rt.warm_since >= 99.0               # billed from the first answer (it said from now)
    assert rt.block.since == pytest.approx(rt.warm_since) and rt.block.job == "112"


async def test_c3_a_stale_answer_of_another_job_does_not_date_this_block(monkeypatch):
    began = time.monotonic()
    rt = await _confirmed_after_a_stale_answer(monkeypatch, "111", "112")
    assert rt.last_canary is not None and rt.last_canary.up_since is None   # job 111's answer is about job 111
    # dated inside the call, never from the stale answer 100 s before it (a bound of 5 s of wall since was the clock's
    # to break on a loaded machine)
    assert rt.warm_since is not None and rt.warm_since >= began and rt.block.job == "112"


async def test_c3_an_answer_from_before_a_requeue_does_not_hide_it(monkeypatch):
    """Review round 1 (probe_requeue): walltime 30 min, first proof 2800 s ago, an idle reap; the runner then holds a
    stale success of the job's OLD run, and the requeued run (the same id) answers. The old stamp had dated the block
    from the old run — past its walltime at once: `needs_confirmation`, the clock stopped, the presumed-released gap
    billed and nothing for the live requeued run. The requeue is judged by the fresh answer."""
    pytest.importorskip("globus_compute_sdk")
    from tests.test_runner import _CanaryFuture, _QueueExecutor, _ShellRes

    monkeypatch.setattr(warmth, "canary_timeout_s", lambda: 0.1)
    answers = [_CanaryFuture(result=_ShellRes(_canary_out("112"))) for _ in range(8)]
    compute = _QueueExecutor(*answers)
    login = _QueueExecutor(*[_CanaryFuture(result=_ShellRes("")) for _ in range(40)])

    def factory(eid, user_endpoint_config=None, **_kw):
        mine = compute if (user_endpoint_config or {}).get("compute") else login
        return GlobusRunner(eid, executor_factory=lambda: mine)

    f = FakeFacility()
    f.workers = 1
    app = AppCtx(facility=f, profile=Profile(), charge_factor=1.0)
    app.runner_factory = factory
    assert (await _ensure_endpoint_up(app, confirm_spend=True)).status == "up"
    rt = app.shapes["compute"]
    rt.user_endpoint_config["walltime"] = "00:30:00"
    shift = 1800 + 1000                                            # the first run: proven 2800 s ago, idle since
    for attr in ("since", "warm_confirmed_at", "last_proof_at"):
        if getattr(rt.block, attr, None) is not None:
            setattr(rt.block, attr, getattr(rt.block, attr) - shift)
    rt.warm_since -= shift
    key = (app.state.endpoint_id, "112")
    app.job_seen_since[key] -= shift
    first_proof = app.job_seen_since[key]
    assert (await _ensure_endpoint_up(app)).status == "needs_confirmation"   # the idle reap
    old = _CanaryFuture(result=_ShellRes(_canary_out("112")))
    rt.runner._canary_fut, rt.runner._canary_done_at = old, first_proof + 100   # the OLD run's answer, unread
    spent = cost._total_session_spend(app)
    conf = await _ensure_endpoint_up(app, confirm_spend=True)    # the user's yes; the requeued run answers
    now = time.monotonic()
    assert conf.status == "up" and rt.warm_since is not None     # it said needs_confirmation, the clock stopped
    assert now - rt.block.since < 5.0                            # a fresh walltime, from the requeued run's answer
    assert now - rt.warm_since < 5.0                             # billed from it: not from the old run's stamp
    assert cost._total_session_spend(app) - spent < 0.01         # (it billed the presumed-released gap again)
    nxt = await _ensure_endpoint_up(app)
    assert nxt.status == "up" and rt.warm_since is not None      # the live requeued run is billed


async def test_c3_a_set_aside_answer_dates_only_the_check_asked_right_after_it(monkeypatch):
    """Review round 1 (probe_setaside): the answer set aside as stale outlived the checks after it that timed out, so
    an answer an hour later (3 timeouts) was dated from it. It dates only the check sent in the same call."""
    pytest.importorskip("globus_compute_sdk")
    from tests.test_runner import _CanaryFuture, _QueueExecutor, _ShellRes

    stale = _CanaryFuture(result=_ShellRes(_canary_out("112")))
    later = _CanaryFuture(pending=True)
    r = GlobusRunner("eid", executor_factory=lambda: _QueueExecutor(later))
    r.executor()
    r._canary_fut, r._canary_done_at = stale, time.monotonic() - 3600   # an hour-old unread answer of job 112
    for _ in range(3):
        assert (await r.canary(timeout=0.05)).error == "timeout"       # the check asked after it stays queued
    later.resolve(_ShellRes(_canary_out("112")))
    got = await r.canary(timeout=0.05)
    assert got.ok and got.worker_job == "112" and got.up_since is None   # it said up since an hour ago


# ---- the bill starts at the job's start, where the check read it (the billed sweeps of 2026-12-12) --------------------

def _read_end(left_s: float | None, at: float) -> CanaryResult:
    """A check answered at `at` whose read from inside the block found `left_s` of its walltime left (None: not read)."""
    return CanaryResult(ok=True, worker_host="c1", worker_python="3.12", worker_dill="0.3.9", worker_job="112",
                        answered_at=at, worker_remaining_s=left_s)


async def test_the_bill_starts_at_the_jobs_start_as_the_scheduler_reports_it():
    """Red on f0d38fd: the clock started at the worker's first answer, so the meter read the scheduler's bill short by
    the block's start-up on every personal route of the sweeps of 2026-12-12 (Aurora 0.012 node-hours against a bill
    of 0.027, Perlmutter 0.011 against 0.028). The check already reads the block's end from inside it (its remaining
    walltime: SLURM_JOB_END_TIME, `squeue %L`, PBS stime + walltime), so the job's start is that end less the
    walltime: the bill starts there — a few seconds early (`warmth._START_SLACK_S`), never late — and so does the
    block's age, so its walltime ends where the scheduler's does."""
    runner = _FakeRunner("fake-eid", _Res(0, "ok", ""), canary_result=CanaryResult(ok=False, error="timeout"))
    app = _app(runner, factor=1.0)
    assert (await _ensure_endpoint_up(app, confirm_spend=True, walltime="00:30:00")).status == "provisioning"
    rt = app.shapes["compute"]
    rt.confirmed_at -= 100.0                        # the yes was 100 s ago; the job started 60 s after it
    rt.confirmed_wall -= 100.0
    now = time.monotonic()
    runner._canary = _read_end(1800.0 - 40.0, now)
    up = await _ensure_endpoint_up(app)
    assert up.status == "up"
    assert now - 40.0 - 10.0 <= rt.warm_since <= now - 40.0, rt.warm_since - now   # from the job's start, early
    assert rt.block.since == rt.warm_since == rt.block.scheduler_start             # its walltime counts from there
    assert up.session_spend >= 40.0 / 3600
    assert "session_spend counts this block from its job's start." in up.notice, up.notice


@pytest.mark.parametrize("left_s", [None, 1800.0 + 60.0, -5.0])
async def test_with_no_start_read_the_bill_starts_at_the_first_answer_and_says_so(left_s):
    """No remaining walltime in the answer, or one the walltime asked for cannot hold (the job's own limit is another:
    counted back from it, the clock would start late): the bill starts at the worker's first answer, as before, and the
    answer says the start-up before it is not counted."""
    now = time.monotonic()
    app = _app(_FakeRunner("fake-eid", _Res(0, "ok", ""), canary_result=_read_end(left_s, now)), factor=1.0)
    up = await _ensure_endpoint_up(app, confirm_spend=True, walltime="00:30:00")
    rt = app.shapes["compute"]
    assert up.status == "up" and rt.warm_since == rt.block.since == pytest.approx(now)
    assert "session_spend counts this block from its worker's first answer" in up.notice, up.notice
    assert rt.block.scheduler_start is None


def _ended_out(job: str, left_s: float) -> str:
    """A worker's canary answer that read `left_s` of its block's walltime left (`HPCB_REMAINING`)."""
    return f"HPCB_CANARY\n3.13.12 0.3.9 b001\nHPCB_JOB {job}\nHPCB_REMAINING {int(left_s)}\n"


def _real_runner_app(compute, login) -> AppCtx:
    """A bound fake facility whose runners are REAL GlobusRunners over queued fake futures: the runner stamps each
    answer's `answered_at` in the future's done-callback, after the call that waits on it read its own clock."""
    pytest.importorskip("globus_compute_sdk")

    def factory(eid, user_endpoint_config=None, **_kw):
        mine = compute if (user_endpoint_config or {}).get("compute") else login
        return GlobusRunner(eid, executor_factory=lambda: mine)

    f = FakeFacility()
    f.workers = 1
    app = AppCtx(facility=f, profile=Profile(), charge_factor=1.0)
    app.runner_factory = factory
    return app


@pytest.mark.parametrize("when", ["during_the_confirming_call", "during_a_later_calls_wait", "between_calls"])
async def test_a_jobs_first_answer_dates_it_from_its_start_whenever_it_arrives(monkeypatch, when):
    """Review round 1, red on 77fe423 for the first two: the first-proof test compared the job's stored first proof
    (`_confirm_worker`'s clock, read BEFORE it waited) with the answer's own stamp (set when it arrived, during that
    wait), so an answer arriving while a call waited — the usual bring-up — read as a job met again, and the bill
    started at the first answer still. Whether the start is this session's is now decided against the user's yes
    (`warmth._started_since_the_yes`), never against the answer's stamp."""
    from tests.test_runner import _CanaryFuture, _QueueExecutor, _ShellRes

    # the worker read its end 300 s into a job that started after the yes — at once, in the confirming call
    wall, ran = 1800.0, (0.0 if when == "during_the_confirming_call" else 300.0)
    answers = [_CanaryFuture(result=_ShellRes(_ended_out("112", wall - ran))) for _ in range(4)]
    queued = _CanaryFuture(pending=True)
    compute = _QueueExecutor(*([] if when == "during_the_confirming_call" else [queued]), *answers)
    login = _QueueExecutor(*[_CanaryFuture(result=_ShellRes("")) for _ in range(10)])
    app = _real_runner_app(compute, login)
    if when != "during_the_confirming_call":       # the confirm's check stays queued: the block is still starting
        monkeypatch.setattr(warmth, "canary_timeout_s", lambda: 0.05)
        assert (await _ensure_endpoint_up(app, confirm_spend=True, walltime="00:30:00")).status == "provisioning"
        monkeypatch.setattr(warmth, "canary_timeout_s", lambda: 1.0)
        yes = app.shapes["compute"]
        yes.confirmed_at -= 400.0                   # the yes was 400 s ago: the job started 100 s after it
        yes.confirmed_wall -= 400.0
        if when == "between_calls":
            queued.set_result(_ShellRes(_ended_out("112", wall - ran)))
        else:                                       # it is answered while the next call waits on it
            asyncio.get_running_loop().call_later(0.05, queued.set_result,
                                                  _ShellRes(_ended_out("112", wall - ran)))
    t0 = time.monotonic()
    up = await (_ensure_endpoint_up(app, confirm_spend=True, walltime="00:30:00")
                if when == "during_the_confirming_call" else _ensure_endpoint_up(app))
    rt = app.shapes["compute"]
    assert up.status == "up"
    assert rt.warm_since <= t0 - ran, (when, rt.warm_since - t0)        # from the job's start, not the answer
    assert rt.block.scheduler_start == rt.warm_since == rt.block.since
