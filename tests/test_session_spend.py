"""The session's spend figure, `session_spend` (the 2026-12 modelling review, slice M2: C1, C2 and C3). Test-first:
every test here ran red on main at 80057b6.

- C1: every answer that carries `session_spend` gets it in ONE place, at the tool boundary, from the session's real
  total: a number when it is known, None ("not known") when no charge factor is set, 0 only when nothing billed. It
  had been carried by hand, and 69 of 111 answer constructions relied on the model's default, 0.0: run_shell's busy,
  cold-start, error, no-facility and shape-reject answers said 0.0 beside a real total of null or 1.0 (probes P1, P2).
  Review had fixed this class twice already, one path at a time.
- C2: the REPL spend clock counted the monotonic clock only, which stops while the machine sleeps. It now takes the
  larger of that and the same span on the wall clock (the swarm's bill since 0.1.29), never past the block's walltime.
- C3: the bill started at the call that read the block's proof, not at the proof (probe P3: 25 s late), and a check's
  answer older than 30 s was set aside unread. It now starts at the earliest proof of the block's job.
"""
from __future__ import annotations

import ast
import inspect
import time
from concurrent.futures import Future
from pathlib import Path

import pytest

from hpc_bridge import cost, server, warmth
from hpc_bridge.context import AppCtx, ShapeRuntime, TaskHandle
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
from tests.test_server import _Ctx, _FakeRunner, _Res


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


def _same(said: float | None, real: float | None) -> bool:
    """The answer says the session's real total: both not known, or the same number."""
    if said is None or real is None:
        return said is None and real is None
    return abs(said - real) < 1e-6


# ---- C1: P1 and P2, the probes ---------------------------------------------------------------------------------------

@pytest.mark.parametrize("factor", [None, 1.0])
async def test_p1_a_busy_session_says_the_spend_its_block_is_billing(factor):
    app = _app(_FakeRunner("fake-eid", _Res(0, "ok", ""), pending=True), factor=factor)
    assert (await _ensure_endpoint_up(app, confirm_spend=True)).status == "up"
    assert (await _run_shell(app, "sleep 3600")).phase == "running"   # it outlives the sync-wait: a poll handle
    app.shapes["compute"].warm_since -= 3600                           # the block has billed an hour
    busy = await _run_shell(app, "pwd")                                # the same session: refused, nothing ran
    assert busy.phase == "failed" and "still has a task running" in (busy.notice or "")
    real = cost._total_session_spend(app)
    assert real is None if factor is None else real == pytest.approx(1.0, abs=1e-3)
    assert _same(busy.session_spend, real)                             # it said 0.0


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

    mp.setattr(server, "_ready_session", boom)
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


async def test_every_early_answer_says_the_sessions_real_spend(monkeypatch):
    """run_shell's, reset_session's, poll_task's, ensure_endpoint_up's, status's, stop's and teardown's answers that
    return before (or instead of) any work: each says the session's real total — not known (None) beside a billed
    block with no charge factor, the number with one, and 0 only when nothing billed (never None there)."""
    wrong = []
    for factor, billed in ((None, 1.0), (1.0, 1.0), (1.0, 0.0), (None, 0.0)):
        for path in _EARLY:
            with monkeypatch.context() as mp:
                app = _app(_FakeRunner("fake-eid", _Res(0, "ok", "")), factor=factor, billed=billed)
                out = await path(app, mp)
                real = cost._total_session_spend(app)
            if not _same(out.session_spend, real):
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


async def test_the_boundary_keeps_a_figure_read_before_the_binding_reset():
    """A stop or teardown that resets the binding reads its figure first and sets it; the boundary never replaces it
    (not with the new binding's 0, nor with None), and fills only what no builder set."""
    app = _app(factor=None, billed=1.0)                      # the real total now: not known
    kept = cost.with_session_spend(app, EndpointStatus(status="down", block_state="cold", session_spend=1.5))
    assert kept.session_spend == 1.5
    unknown = cost.with_session_spend(_app(factor=1.0), EndpointStatus(status="down", block_state="cold",
                                                                       session_spend=None))
    assert unknown.session_spend is None                    # an explicit "not known" stays not known
    filled = cost.with_session_spend(app, ShellOutcome(phase="failed", block_state="cold"))
    assert filled.session_spend is None and "session_spend" in filled.model_fields_set
    # end to end: a facility endpoint's detach drops every shape (the binding starts again from 0)
    mep = _app(factor=1.0, supported_shapes=("compute",))
    assert (await _ensure_endpoint_up(mep, confirm_spend=True)).status == "up"
    mep.shapes["compute"].warm_since -= 3600
    st = await _teardown_endpoint(mep)
    assert st.status == "down" and st.session_spend is not None and st.session_spend >= 1.0 - 1e-3
    assert cost._total_session_spend(mep) == 0.0             # the new binding's, which the answer does not say


# The functions that may set `session_spend` themselves: the boundary, and the two answers whose figure is read before
# the binding resets (a teardown's, and a facility endpoint's detach), which the boundary would otherwise read as 0.
_BY_HAND = {("cost.py", "with_session_spend"), ("server.py", "_finish_teardown"),
            ("server.py", "_teardown_endpoint_blocks")}


def _sets_session_spend(node: ast.AST) -> bool:
    """Any way the product could set the figure itself: a keyword (a constructor, `model_copy`, `dict(…)`), a store to
    the attribute (an assignment, `+=`, a tuple unpacking), a dict key (`model_copy(update=…)`, a `**{…}` mapping), a
    store by subscript (`__dict__["session_spend"]`, a kwargs dict), or a call that names the field (`setattr`,
    `object.__setattr__`, `__dict__.update`)."""
    name = "session_spend"
    if isinstance(node, ast.keyword):
        return node.arg == name
    if isinstance(node, ast.Attribute):
        return node.attr == name and isinstance(node.ctx, ast.Store)
    if isinstance(node, ast.Subscript):
        return (isinstance(node.ctx, ast.Store) and isinstance(node.slice, ast.Constant)
                and node.slice.value == name)
    if isinstance(node, ast.Dict):
        return any(isinstance(k, ast.Constant) and k.value == name for k in node.keys)
    if not isinstance(node, ast.Call):
        return False
    f = node.func
    setter = ((isinstance(f, ast.Name) and f.id == "setattr")
              or (isinstance(f, ast.Attribute) and f.attr in ("__setattr__", "setdefault")))
    return setter and any(isinstance(a, ast.Constant) and a.value == name for a in node.args)


def test_the_by_hand_guard_sees_every_way_to_set_it():
    """Review round 1: the guard missed `object.__setattr__`, a `__dict__[…]` store and a tuple unpacking."""
    ways = ["out.session_spend = 1.0", "out.session_spend += 1.0", "a.session_spend, b = 1.0, 2",
            "setattr(out, 'session_spend', 1.0)", "object.__setattr__(out, 'session_spend', 1.0)",
            "out.__dict__['session_spend'] = 1.0", "kw['session_spend'] = 1.0",
            "ShellOutcome(phase='x', session_spend=1.0)", "ShellOutcome(**{'session_spend': 1.0})",
            "ShellOutcome(**dict(session_spend=1.0))", "out.model_copy(update={'session_spend': 1.0})",
            "out.__dict__.update(session_spend=1.0)"]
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
    the `_fills_spend` boundary itself — so a new tool cannot answer without the figure."""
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
                if tool.fn.__code__ is not boundary:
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
    busy = await tm.get_tool("run_shell").run({"command": "pwd"}, context=ctx, convert_result=True)
    assert busy[1]["session_spend"] == pytest.approx(cost._total_session_spend(app)) and busy[1]["session_spend"] >= 1.0


def test_the_figure_says_whose_blocks_it_counts():
    """Review round 1: `status` of a job or a swarm says the session's figure while that work bills on its own meter;
    the field says it counts the session's own compute blocks only."""
    for model in (ShellOutcome, EndpointStatus, BatchStatus):
        said = model.model_fields["session_spend"].description or ""
        assert "submit_job" in said and "swarm" in said and "campaign" in said, model.__name__


# ---- C2: a wall-clock leg for the spend clock -----------------------------------------------------------------------

def _clocks(monkeypatch) -> dict[str, float]:
    t = {"mono": 1000.0, "wall": 1.8e9}
    monkeypatch.setattr(time, "monotonic", lambda: t["mono"])
    monkeypatch.setattr(time, "time", lambda: t["wall"])
    return t


def _billing(uec: dict | None = None) -> tuple[AppCtx, ShapeRuntime]:
    app = AppCtx(facility=FakeFacility(), profile=Profile(), charge_factor=1.0)
    rt = ShapeRuntime(user_endpoint_config={"provider_type": "SlurmProvider", **(uec or {})})   # one node
    app.shapes["compute"] = rt
    return app, rt


def _task(app: AppCtx, rt: ShapeRuntime, t: dict[str, float], tid: str = "t1") -> TaskHandle:
    """A command of ours on the block, still running (its result has not come in)."""
    h = TaskHandle(future=Future(), shape="compute", session_id="default", command="sleep 36000",
                   submitted_at=t["mono"], ceiling_s=36000.0, runtime=rt)
    app.tasks[tid] = h
    return h


def _ended(h: TaskHandle, t: dict[str, float]) -> None:
    """Its result came in now (what the handle's done-callback stamps)."""
    h.done_lead, h.done_at = t["wall"] - t["mono"], t["mono"]


_IDLE_GONE_S = 600 + warmth._RELEASE_BOUND_S   # the fakes' idle window, and the latest a release comes past it


def test_c2_the_clock_takes_the_larger_of_its_monotonic_and_wall_clock_spans(monkeypatch):
    t = _clocks(monkeypatch)
    app, rt = _billing()
    cost._settle_billing(rt, app, "warm")
    _task(app, rt, t)                                         # a command of ours holds the block
    t["mono"] += 60
    t["wall"] += 5 * 3600 + 60                                # the laptop slept 5 h: its monotonic clock stopped
    slept = (5 * 3600 + 60) / 3600
    assert cost._total_session_spend(app) == pytest.approx(slept)          # it said 60 s
    cost._settle_billing(rt, app, "cold")                                  # banked: the slept time stays billed
    assert rt.spend_accrued == pytest.approx(slept)
    cost._settle_billing(rt, app, "warm")                                  # the next interval
    t["mono"] += 3600
    t["wall"] -= 2 * 3600                                     # the wall clock stepped back 2 h; the block held 1 h
    assert cost._total_session_spend(app) == pytest.approx(slept + 1.0)    # never lowered by the step


def test_c2_an_idle_block_bills_a_sleep_only_until_its_idle_window_would_have_released_it(monkeypatch):
    """Review round 1 (probe_c2): an idle block across a 10 h sleep billed 10 h (48 h walltime); it is released within
    its idle window and the release bound. A proof after the sleep that the same block lived through it bills it all."""
    t = _clocks(monkeypatch)
    app, rt = _billing({"walltime": "48:00:00"})
    rt.block.since = t["mono"]
    cost._settle_billing(rt, app, "warm")
    t["mono"] += 120
    t["wall"] += 10 * 3600 + 120                              # asleep 10 h, nothing of ours on the block
    assert cost._total_session_spend(app) == pytest.approx((120 + _IDLE_GONE_S) / 3600)   # said 10.03
    warmth._note_dispatch(rt, ShellOutcome(phase="complete", block_state="warm", exit_code=0))   # it answered now
    assert cost._total_session_spend(app) == pytest.approx((10 * 3600 + 120) / 3600)      # so it lived through it


def test_c2_a_wall_clock_step_forward_is_capped_as_a_sleep_is(monkeypatch):
    """Review round 1 (probe_c2): no walltime known (a facility endpoint's entry with none), the wall clock stepped 3
    days forward (NTP), the block held 60 s: it billed 72 node-hours."""
    t = _clocks(monkeypatch)
    app, rt = _billing()
    cost._settle_billing(rt, app, "warm")
    t["mono"] += 60
    t["wall"] += 3 * 86400
    assert cost._total_session_spend(app) == pytest.approx((60 + _IDLE_GONE_S) / 3600)   # said 72.0


def test_c2_a_sleep_in_a_bounded_span_counts_but_never_past_the_walltime(monkeypatch):
    t = _clocks(monkeypatch)
    for busy, billed in ((False, 300 + _IDLE_GONE_S), (True, 3600.0)):
        app, rt = _billing({"walltime": "01:00:00"})
        rt.block.since = t["mono"]
        cost._settle_billing(rt, app, "warm")
        if busy:
            _task(app, rt, t)
        start = t["mono"]
        t["mono"] += 600
        t["wall"] += 8 * 3600 + 600                           # asleep overnight, and the block's latest end is
        cost._bank_warm_interval(rt, app, until=start + 300)  # 300 s in: when in those hours it slept is not known
        # idle, the block is released within its idle window (it said the whole 1 h walltime); with our task on it,
        # the sleep counts up to the walltime
        assert rt.spend_accrued == pytest.approx(billed / 3600), busy


def test_c2_the_walltime_caps_the_block_not_each_interval(monkeypatch):
    """Review round 1: each interval of one block was capped at the walltime on its own, so a block whose clock stopped
    and resumed across two sleeps billed two walltimes."""
    t = _clocks(monkeypatch)
    app, rt = _billing({"walltime": "02:00:00"})
    rt.block.since = t["mono"]
    cost._settle_billing(rt, app, "warm")
    _task(app, rt, t)
    t["mono"] += 600
    t["wall"] += 600 + 5 * 3600                               # 5 h asleep with our task on the block
    assert cost._total_session_spend(app) == pytest.approx(2.0)   # its walltime, from its start
    cost._settle_billing(rt, app, "cold")                     # a check failed: the clock stops (banked)
    cost._settle_billing(rt, app, "warm")                     # the same block answers again
    t["mono"] += 600
    t["wall"] += 600 + 5 * 3600                               # another 5 h asleep, the task still on it
    assert cost._total_session_spend(app) == pytest.approx(2.0 + 600 / 3600)   # said 4.0 (the monotonic leg stays)


def test_c2_a_task_that_ended_before_the_sleep_does_not_bill_it_and_one_that_ran_into_it_does(monkeypatch):
    t = _clocks(monkeypatch)
    app, rt = _billing({"walltime": "48:00:00"})
    rt.block.since = t["mono"]
    cost._settle_billing(rt, app, "warm")
    early = _task(app, rt, t, "early")
    late = _task(app, rt, t, "late")
    t["mono"] += 60
    _ended(early, t)                                          # its result came in before the laptop slept
    del app.tasks["late"]                                     # (the late one: below)
    t["mono"] += 60
    t["wall"] += 120 + 10 * 3600                              # 10 h asleep
    assert cost._total_session_spend(app) == pytest.approx((120 + _IDLE_GONE_S) / 3600)   # said 10.03
    # the same, with a task still running when it slept: its result comes in after, and the sleep is billed
    app2, rt2 = _billing({"walltime": "48:00:00"})
    rt2.block.since = t["mono"]
    cost._settle_billing(rt2, app2, "warm")
    app2.tasks["late"] = late
    late.runtime = rt2
    t["mono"] += 60
    t["wall"] += 60 + 10 * 3600
    _ended(late, t)
    full = (60 + 10 * 3600) / 3600
    assert cost._total_session_spend(app2) == pytest.approx(full)
    app2.tasks.clear()                                        # polled: its handle goes, and the figure stays
    assert cost._total_session_spend(app2) == pytest.approx(full)


async def test_c2_a_laptop_sleep_while_a_task_holds_the_block_is_billed(monkeypatch):
    app = _app(_FakeRunner("fake-eid", _Res(0, "ok", ""), pending=True), factor=1.0)
    assert (await _ensure_endpoint_up(app, confirm_spend=True)).status == "up"
    first = await _run_shell(app, "sleep 36000")
    assert first.phase == "running" and first.task_id
    wall = time.time
    monkeypatch.setattr(time, "time", lambda: wall() + 5 * 3600)    # 5 h asleep: only the wall clock moved
    polled = await _poll_task(app, first.task_id)
    assert polled.phase == "running"
    assert polled.session_spend == pytest.approx(5.0, abs=0.01)     # it said ~0
    app.tasks[first.task_id].future.finish(_Res(0, "done", ""))   # it ends; polled, its handle goes
    done = await _poll_task(app, first.task_id)
    assert done.phase == "complete" and done.session_spend >= 5.0 - 0.01   # the sleep stays billed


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
    rt = await _confirmed_after_a_stale_answer(monkeypatch, "111", "112")
    assert rt.last_canary is not None and rt.last_canary.up_since is None   # job 111's answer is about job 111
    assert time.monotonic() - rt.warm_since < 5.0 and rt.block.job == "112"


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
