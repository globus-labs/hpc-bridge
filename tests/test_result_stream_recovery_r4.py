"""Review round 4 of the lost-result fix (feat/login-worker-recovery at eeaa3c5): the reviewer's probes U1, U2 and the
traced poll race as tests, each red there.

U1  While a block's open commands from before a sleep cannot be looked up, the answer says hpc-bridge holds off — no
    check is out and nothing is allocating — never "allocating nodes… the result stream failed".
U2  A check whose verdict a look read leaves `sent_checks` (a stop's evidence, the record on disk, a bind elsewhere).
Race  A poll whose look meets a handle another call settled meanwhile resolves from the handle's own future; a
    `poll_task(wait=…)` waits on the handle's CURRENT future.
"""
from __future__ import annotations

import asyncio
import time

import pytest

from hpc_bridge import warmth
from hpc_bridge.runner import HANDLES_UNREAD
from hpc_bridge.server import _ensure_endpoint_up, _poll_task, _run_shell
from tests.test_result_stream_recovery import _CANARY_OUT, _Res, _runner, _Service
from tests.test_result_stream_recovery_r3 import _billed_block_running_a_command

pytest.importorskip("globus_compute_sdk")


@pytest.fixture(autouse=True)
def _short_check_wait(monkeypatch):
    monkeypatch.setattr(warmth, "canary_timeout_s", lambda: 0.05)


def _down(ids):
    raise ConnectionError("get_task_batch 503")


# ---- U1 ---------------------------------------------------------------------------------------------------------------

async def test_u1_a_held_off_block_says_so_never_allocating_nodes():
    svc, _made, app, rt, _tid = _billed_block_running_a_command(unproven=True)
    svc.get_task_batch = _down
    block_runner = rt.runner._ex                         # the billed block's Executor (the login shape has its own)
    sends = len(block_runner.sent)
    st = await _ensure_endpoint_up(app, confirm_spend=True)
    out = await _run_shell(app, "nvidia-smi", session_id="other")
    for words in (st.notice or "", out.notice or ""):
        assert "allocating nodes" not in words and "result stream failed" not in words, words
        assert "holds off sending anything to the block" in words and "not given up" in words
    assert st.status == "provisioning" and out.phase == "cold_start"
    assert len(block_runner.sent) == sends and rt.reap.why is None   # nothing sent to the block, no reap: kept
    assert rt.last_canary is not None and rt.last_canary.error == HANDLES_UNREAD


# ---- U2 ---------------------------------------------------------------------------------------------------------------

async def test_u2_a_check_answered_by_a_look_is_no_longer_possibly_queued():
    svc, made = _Service(), []
    r = _runner(svc, made)
    await r.canary(timeout=0.02)
    assert [getattr(f, "task_id", None) for f, _c, _a in r.sent_checks()] == ["tid-1-1"]
    svc.done("tid-1-1", _Res(_CANARY_OUT), ago=3.0)
    res = await r.canary(timeout=0.02)
    assert res.ok and res.via_rest
    assert r.sent_checks() == []                         # nor handed on by a retire, nor on the record on disk
    assert not made[0].sent[0].done()                    # (its SDK future still never written)


async def test_u2_the_current_checks_of_the_shape_drop_it_too():
    svc, made = _Service(), []
    r = _runner(svc, made)
    await r.canary(timeout=0.02)
    svc.failed("tid-1-1", "TooManyJobFailuresError")
    assert not (await r.canary(timeout=0.02)).ok
    assert r.sent_checks() == []


# ---- the poll race ----------------------------------------------------------------------------------------------------

async def test_a_poll_whose_handle_another_call_settled_resolves_from_its_own_future(monkeypatch):
    svc, _made, app, rt, tid = _billed_block_running_a_command(unproven=True)
    h = app.tasks[tid]
    svc.done(h.future.task_id, _Res("done\n"), ago=60.0)
    real = rt.runner.look_up

    async def look_then_settled_elsewhere(fut, **kw):
        look = await real(fut, **kw)
        warmth._settle_handle(app, h, look)              # another call (its own look) settles the same handle meanwhile
        return look

    monkeypatch.setattr(rt.runner, "look_up", look_then_settled_elsewhere)
    polled = await _poll_task(app, tid)
    assert polled.phase == "complete" and "done" in (polled.stdout or "")
    assert tid not in app.tasks


@pytest.mark.slow
async def test_a_poll_wait_follows_the_handle_s_current_future():
    svc, _made, app, rt, tid = _billed_block_running_a_command(unproven=True)
    h = app.tasks[tid]
    svc.done(h.future.task_id, _Res("done\n"), ago=60.0)

    async def settle_soon():
        await asyncio.sleep(0.2)
        await warmth._prove_handles(app, "compute", rt.runner)   # settles it into a future of our own

    t0 = time.monotonic()
    settling = asyncio.create_task(settle_soon())
    polled = await _poll_task(app, tid, wait=20.0)
    await settling
    assert time.monotonic() - t0 < 5.0                   # not the whole 20 s on the SDK future it first read
    assert polled.phase == "complete"
