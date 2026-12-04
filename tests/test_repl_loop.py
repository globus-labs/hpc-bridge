"""The REPL loop (code review 2026-12, fix PR E: #18, #19, #20, #23, #24; ShellFunction registered once; wrap_future).

Each test is one of the review's hermetic probes (`_live/code-review-2026-12/slice-2.md`, `slice-1.md`, `slice-4.md`,
`slice-5.md`, `slice-6.md`), made a test:
- #20 (slice 6 C4): four of pool.py's diagnostics printed to stdout, which is the MCP JSON-RPC stream; the pass failure
  repeats every few seconds while Compute is unreachable.
- #24 (slice 4 C3): any parsl "Failed to start block" read as "the scheduler REJECTED these terms", a submit script
  parsl could not write to a full home included; the re-ask and the stop repeated it.
- #19 (slice 2 C2): a partition, account or size switch while the old block was queued kept the old block's cold-start
  clock, so the new block's first probe was already past the grace: "likely REJECTED" seconds after the request (#32).
"""
from __future__ import annotations

import asyncio
import time
from pathlib import Path

import pytest

from hpc_bridge import pool, scheduler_ops
from hpc_bridge.profile import Profile
from hpc_bridge.runner import CanaryResult
from hpc_bridge.server import AppCtx, _ensure_endpoint_up, _shape_runtime
from tests.fake_sched import FakeSched
from tests.fakes import FakeFacility
from tests.test_batch_phase2a import _app as _batch_app
from tests.test_server import _FakeRunner, _Res

# ---- #20: nothing the server prints goes to stdout (the MCP protocol stream) -----------------------------------------


async def test_20_a_failed_campaign_pass_is_reported_on_stderr_never_stdout(tmp_path: Path, monkeypatch, capsys):
    app = _batch_app(tmp_path, FakeSched(tmp_path / "sched", user="u"))

    async def unreachable(app, cid):
        raise RuntimeError("service unreachable")

    monkeypatch.setattr(pool, "tick", unreachable)
    await asyncio.wait_for(pool._loop(app, "camp-0123456789ab"), 10)   # one failed pass; the campaign is not recorded
    out, err = capsys.readouterr()
    assert out == "", out
    assert "campaign camp-0123456789ab pass failed (RuntimeError: service unreachable)" in err, err


def test_20_every_print_in_the_server_names_its_stream():
    """The other three (a chunk not sent, a REST pull, no client) and any later one: a `print` in a module the server
    runs says `file=`. The two command-line tools print their answer to stdout on purpose."""
    import ast

    import hpc_bridge

    src = Path(hpc_bridge.__file__).parent
    clis = {src / "confirm.py", src / "catalog" / "health.py"}
    bare = [f"{p.relative_to(src)}:{n.lineno}" for p in sorted(src.rglob("*.py")) if p not in clis
            for n in ast.walk(ast.parse(p.read_text())) if isinstance(n, ast.Call)
            and getattr(n.func, "id", None) == "print" and not any(k.arg == "file" for k in n.keywords)]
    assert bare == [], bare


# ---- #24: only the scheduler's own answer reads as "the scheduler REJECTED these terms" ------------------------------

_FULL_HOME = ("Unable to create script /scratch/u/.hpc-bridge/submit_scripts/parsl.htex.block-0.submit due to [Errno 28] "
              "No space left on device")


def test_24_a_block_parsl_could_not_write_is_not_called_a_scheduler_rejection():
    """The review's probe (slice 4 C3): parsl writes "Failed to start block N: <exception>" for ANY exception in its
    provider's submit, a submit script it could not write to a full home included."""
    from hpc_bridge import notices
    from hpc_bridge.runner import submit_answer

    err = f"TaskExecutionFailed: Error 1: Failed to start block 0: {_FULL_HOME}"
    assert notices._submit_rejected(err)                          # still the block's failed submission: terminal
    said = notices._submit_rejected_notice(err, submit=submit_answer(err))
    assert "REJECTED" not in said and "refused these terms" not in said and "Do not retry unchanged" not in said, said
    assert "No space left on device" in said and "filesystem" in said, said


async def test_24_the_answer_the_reask_and_the_stop_name_a_full_home_not_the_scheduler(monkeypatch):
    from hpc_bridge import server
    from hpc_bridge.runner import _failed_canary
    from tests.test_rejected_words import _JOB, _UEP_DIR, _refusing, _released_none, _ssh_app, _task_failure

    monkeypatch.setenv("HPC_BRIDGE_RELEASE_BACKOFF_S", "0")
    # as the endpoint writes it: the script's path in the user endpoint's dir puts the cause past the 600-char diagnosis
    full = _task_failure(f"Unable to create script {_UEP_DIR}/submit_scripts/{_JOB}.submit due to [Errno 28] No space "
                         "left on device")
    check = _failed_canary(full)
    assert "No space left" not in check.error and check.block_error.endswith("No space left on device"), check
    app = _ssh_app()
    _refusing(app, full)
    res = await server._ensure_endpoint_up(app, partition="debug", confirm_spend=True)
    assert res.status == "down" and res.block_state == "cold", res
    assert "REJECTED" not in res.notice and "No space left on device" in res.notice, res.notice
    assert "REMOTE FILESYSTEM" in res.notice and "nothing was submitted and nothing bills" in res.notice, res.notice
    assert "the same terms can be confirmed again" in res.notice, res.notice
    again = await server._run_shell(app, "hostname", shape="compute")
    assert again.phase == "needs_confirmation", again
    assert "REJECTED" not in again.notice and "failed before the scheduler answered" in again.notice, again.notice
    assert "repeats a request the scheduler refuses" not in again.notice, again.notice
    monkeypatch.setattr(server, "_run_shell", _released_none)
    stop = await server._stop_endpoint(app)
    assert stop.status == "down", stop
    assert stop.notice.startswith("nothing to cancel: the block's submission failed before the scheduler answered ("), (
        stop.notice)
    assert "REJECTED" not in stop.notice, stop.notice


# ---- #19: a new block's cold-start grace starts with its own request ---------------------------------------------------


def _cold_app(monkeypatch) -> tuple[AppCtx, list[float]]:
    """A billed shape whose block never answers (a check that times out: queued), and the elapsed time each pilot probe
    is handed."""
    f = FakeFacility()
    f.workers = 1
    app = AppCtx(facility=f, profile=Profile())
    app.runner_factory = lambda eid, **kw: _FakeRunner(eid, _Res(0, "", ""),
                                                       canary_result=CanaryResult(ok=False, error="timeout"))
    seen: list[float] = []

    async def probe(app, eid, notice, elapsed, run_login, **kw):
        seen.append(elapsed)
        return "", None
    monkeypatch.setattr(scheduler_ops, "_augment_provisioning", probe)
    return app, seen


@pytest.mark.parametrize("switch", [{"partition": "B"}, {"account": "other"}])
async def test_19_a_switch_while_the_old_block_is_queued_starts_the_new_blocks_grace(monkeypatch, switch):
    """The review's probe (slice 2 C2): block A queued for ten minutes, then the user moves to new terms."""
    app, seen = _cold_app(monkeypatch)
    st = await _ensure_endpoint_up(app, partition="A", confirm_spend=True)
    assert st.status == "provisioning", st
    _shape_runtime(app, "compute").provisioning_since = time.monotonic() - 600
    st = await _ensure_endpoint_up(app, confirm_spend=True, **switch)   # a NEW block request
    assert st.status == "provisioning", st
    assert seen[-1] < 5, seen   # its own clock, not the old block's 600 s


async def test_19_the_same_terms_polled_again_keep_their_clock(monkeypatch):
    """No new request: the block still queued keeps its cold-start clock (the grace is spent once, #32)."""
    app, seen = _cold_app(monkeypatch)
    await _ensure_endpoint_up(app, partition="A", confirm_spend=True)
    _shape_runtime(app, "compute").provisioning_since = time.monotonic() - 600
    await _ensure_endpoint_up(app, partition="A", confirm_spend=True)
    assert seen[-1] > 590, seen
