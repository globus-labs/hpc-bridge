"""A breaker on a steward's placement (vault `Planned/Stewards.md` §17, `Modules/stewards.md`). In an exchange outage
every placement spent its budget on a mailbox the exchange never made. After BREAKER_FAILURES (3) in a row, placements
are skipped for BREAKER_COOL_S (10 min) — `exchange_unavailable`, at once, and the job or block goes ahead with no
steward — then tried again. And what the lay-down on a facility's block says it did.
"""
from __future__ import annotations

import asyncio
import os
import subprocess
import sys
import time

import pytest

from hpc_bridge import counterpart, login, node_install, stewards, telemetry
from tests.swarm_world import FakeClock, FakeExchange
from tests.test_stewards import HOUR, STEWARD_MARKS, TOKEN, _box, _script, _submit, _world
from tests.test_stewards_mep import _box as _block_box
from tests.test_stewards_mep import _mep, _uec, _yes

NH = node_install.COUNTERPART_DIR


@pytest.fixture
def no_login(monkeypatch):
    """No hpc-bridge login on this machine holds the exchange's scope (as tests/test_stewards.py's)."""
    monkeypatch.setattr(login, "exchange_token", lambda app_factory=None: None)


@pytest.fixture
def on(tmp_path, monkeypatch, no_login):
    """tests/test_stewards.py's world, stewards on, a token handed in, `stewards._now` its clock."""
    w = _world(tmp_path, on=True)
    monkeypatch.setattr(stewards, "_now", w.clock)
    stewards.hand_token(w.app, TOKEN, w.clock.t + 48 * HOUR)
    return w


@pytest.fixture
def hub():
    return FakeExchange(FakeClock())


# ---- the lay-down on a facility's block ------------------------------------------------------------------------------

def test_a_facility_lay_down_starts_the_install_with_the_workers_own_python_and_names_the_blocks_marker(tmp_path,
                                                                                                        monkeypatch):
    """The install is told the worker's Python (HPCB_PY), the file itself where the worker's is a link to it, which it
    records for nodes whose system has none new enough; the block's marker is its job's, and a worker that is in no job
    gets none."""
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.delenv("PBS_JOBID", raising=False)
    started: list[dict] = []
    monkeypatch.setattr(subprocess, "Popen", lambda *a, **kw: started.append(kw["env"]))
    for job, laid in (("77", "77"), (None, "")):
        monkeypatch.setenv("SLURM_JOB_ID", job) if job else monkeypatch.delenv("SLURM_JOB_ID")
        got = counterpart.lay_down(NH, {}, "example", None, "true", "0" * 64, stewards.LAID)
        assert (got["install"], got["laid"], got["credential"]) == ("started", laid, "0600")
    assert [env["HPCB_PY"] for env in started] == [os.path.realpath(sys.executable)] * 2


# ---- a breaker on placement ----------------------------------------------------------------------------------------

def _hang(w) -> list[str]:
    """The exchange takes every mailbox request and never answers (an outage that hangs, the slow case)."""
    calls: list[str] = []

    async def hangs(kind: str = "swarm") -> str:
        calls.append(kind)
        await asyncio.sleep(3600)
        return ""

    w.exchange.new_mailbox = hangs
    return calls


async def _place(w, ref: str = "job-0123456789ab") -> stewards.Placement:
    return await stewards.place(w.app, "job", ref, walltime_s=HOUR, footprint_ok=True)


async def _open_the_breaker(w, monkeypatch) -> list[str]:
    calls = _hang(w)
    monkeypatch.setattr(stewards, "CALL_TIMEOUT_S", 0.2)   # each failure quick here (10 s in use)
    for i in range(stewards.BREAKER_FAILURES):
        got = await _place(w, f"job-00000000000{i}")
        assert got == stewards.Placement(None, "mailbox"), got
    monkeypatch.setattr(stewards, "CALL_TIMEOUT_S", 10.0)   # as in use: one more call would wait this long
    return calls


async def test_the_breaker_opens_after_3_exchange_failures_and_skips_placements_at_once(on, monkeypatch):
    assert stewards.BREAKER_FAILURES == 3 and stewards.BREAKER_COOL_S == 600.0
    assert "exchange_unavailable" in stewards.WHY_NONE
    calls = await _open_the_breaker(on, monkeypatch)
    assert len(calls) == 3
    t0 = time.monotonic()
    got = await _place(on)
    assert got == stewards.Placement(None, "exchange_unavailable")
    assert len(calls) == 3 and time.monotonic() - t0 < stewards.CALL_TIMEOUT_S   # the exchange never called
    assert _box(on, "job-0123456789ab")["why_none"] == "exchange_unavailable"     # the record says why


async def test_while_it_is_open_a_job_is_submitted_at_once_with_no_steward(on, monkeypatch):
    calls = await _open_the_breaker(on, monkeypatch)
    t0 = time.monotonic()
    out = await _submit(on.app)
    assert time.monotonic() - t0 < stewards.CALL_TIMEOUT_S and len(calls) == 3
    assert _box(on, out.job.job_id)["why_none"] == "exchange_unavailable"
    assert not any(m in _script(on, out.job.job_id) for m in STEWARD_MARKS)   # the script as with no steward


async def test_after_the_cool_down_placements_are_tried_again_and_a_mailbox_closes_it(on, monkeypatch):
    calls = await _open_the_breaker(on, monkeypatch)
    on.clock.advance(stewards.BREAKER_COOL_S - 1)
    assert (await _place(on, "job-0000000000a1")).why_none == "exchange_unavailable" and len(calls) == 3
    on.clock.advance(2)
    del on.exchange.new_mailbox                                         # the exchange is back
    got = await _place(on, "job-0000000000a2")
    assert got.mailbox is not None and got.why_none is None
    on.exchange.mailbox_fails = "the exchange is unreachable"           # closed: it takes 3 in a row again
    for i in range(stewards.BREAKER_FAILURES - 1):
        assert (await _place(on, f"job-0000000000b{i}")).why_none == "mailbox"
    on.exchange.mailbox_fails = None
    assert (await _place(on, "job-0000000000c1")).mailbox is not None


async def test_a_failure_right_after_the_cool_down_opens_it_again_at_once(on, monkeypatch):
    """While the exchange stays down, ONE placement tries it in each cool-down, not three."""
    calls = await _open_the_breaker(on, monkeypatch)
    on.clock.advance(stewards.BREAKER_COOL_S + 1)
    monkeypatch.setattr(stewards, "CALL_TIMEOUT_S", 0.2)
    assert (await _place(on, "job-0000000000a1")).why_none == "mailbox" and len(calls) == 4
    assert (await _place(on, "job-0000000000a2")).why_none == "exchange_unavailable" and len(calls) == 4


async def test_only_the_exchange_failing_counts(on, monkeypatch):
    """A placement that never reached the exchange — here a credential not written — counts nothing toward it."""
    async def refused(app, tok, expires_at=None):
        raise RuntimeError("the function task failed")

    written = node_install.write_credential
    monkeypatch.setattr(node_install, "write_credential", refused)
    for i in range(stewards.BREAKER_FAILURES + 1):
        assert (await _place(on, f"job-00000000000{i}")).why_none == "install_failed"
    monkeypatch.setattr(node_install, "write_credential", written)
    assert (await _place(on, "job-0000000000a1")).mailbox is not None


async def test_while_it_is_open_a_facility_block_goes_ahead_with_no_steward(monkeypatch, hub, no_login):
    """A block's placement (here a facility endpoint's) takes the same breaker: the block comes up, its config with no
    steward key, its record saying why."""
    app = await _mep(monkeypatch, hub, on=True)
    hub.mailbox_fails = "the exchange is unreachable"
    for _ in range(stewards.BREAKER_FAILURES):
        got = await stewards.prepare(app, "block", walltime_s=HOUR, footprint_ok=True, facility=True)
        assert got == stewards.Placement(None, "mailbox"), got
    await _yes(app)
    assert stewards.KEY not in _uec(app) and _block_box(app)["why_none"] == "exchange_unavailable"


def test_the_dashboard_says_why_where_why_none_already_surfaces():
    assert "exchange" in telemetry._NO_STEWARD["exchange_unavailable"]
