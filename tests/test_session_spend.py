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
import time
from pathlib import Path

import pytest

from hpc_bridge import cost, server, warmth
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
    if isinstance(node, ast.keyword):
        return node.arg == "session_spend"
    if isinstance(node, ast.Assign | ast.AugAssign | ast.AnnAssign):
        targets = node.targets if isinstance(node, ast.Assign) else [node.target]
        return any(isinstance(t, ast.Attribute) and t.attr == "session_spend" for t in targets)
    if isinstance(node, ast.Dict):   # model_copy(update={"session_spend": …})
        return any(isinstance(k, ast.Constant) and k.value == "session_spend" for k in node.keys)
    return isinstance(node, ast.Call) and getattr(node.func, "id", None) == "setattr" and any(
        isinstance(a, ast.Constant) and a.value == "session_spend" for a in node.args)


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


def test_c2_the_clock_takes_the_larger_of_its_monotonic_and_wall_clock_spans(monkeypatch):
    t = _clocks(monkeypatch)
    app, rt = _billing()
    cost._settle_billing(rt, app, "warm")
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


def test_c2_a_sleep_in_a_bounded_span_counts_but_never_past_the_walltime(monkeypatch):
    t = _clocks(monkeypatch)
    app, rt = _billing({"walltime": "01:00:00"})
    cost._settle_billing(rt, app, "warm")
    start = t["mono"]
    t["mono"] += 600
    t["wall"] += 8 * 3600 + 600                               # asleep overnight, and the block's latest end is
    cost._bank_warm_interval(rt, app, until=start + 300)      # 300 s in: when in those hours it slept is not known
    assert rt.spend_accrued == pytest.approx(1.0)             # so the sleep counts, up to its 1 h walltime (said 300 s)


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
