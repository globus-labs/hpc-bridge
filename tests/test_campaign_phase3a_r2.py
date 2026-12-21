"""Batch phase 3a, fix round 2 (the review of 8d3d7dc): each test is red on 8d3d7dc and green with its fix, but the
guards, which hold on both (named so).

1. A paused or aborting campaign collects after a restart: status and cancel reconcile in any state but closed — they
   only read the service (no block is started), with a client even before the pool's runner has sent anything.
2. A failed task the service lists in the campaign's task group was sent: its rows are settled from the failure, never
   called never-sent and sent again.
3. A campaign whose envelope admits nothing more is not resumed: refused by name.
4. After an envelope's drain, a campaign with nothing left out or listed is closed, so the envelope closes.
5. The abort's manager-log read: exactly one manager directory (else nothing is settled on it), read through the
   rotation (`endpoint.log.1`, the older part first).
6. The worst case is the tighter of two sound bounds per slot: the blocks counted at max(minimum, walltime) each, or the
   slot's run time plus a minimum per block.
"""
from __future__ import annotations

import json
import math
import random
import shutil
import time
from pathlib import Path

import pytest

from tests.test_campaign_phase3a import (
    EID,
    _BlockRunner,
    _new_app,
    _opened,
    _pool_runners,
    _rows,
    _sent,
    _uep,
    _world,
)
from tests.test_campaign_phase3a_r1 import _simulated

_BASH = shutil.which("bash")
pytestmark = [pytest.mark.skipif(_BASH is None, reason="needs bash")]


@pytest.fixture
def world(tmp_path):
    return _world(tmp_path)


def _service(w, rest: dict | None = None) -> dict:
    """One web service for every runner of every server: a task's REST answer, by its id."""
    rest = {} if rest is None else rest
    for r in w.compute:
        r.rest = rest
    base = w.app.runner_factory

    def factory(eid, user_endpoint_config=None, **kw):
        r = base(eid, user_endpoint_config=user_endpoint_config, **kw)
        if hasattr(r, "rest"):
            r.rest = rest
        return r

    w.app.runner_factory = factory
    return rest


def _ran(w, runner, rest: dict) -> None:
    """The pool's block ran the runner's queued chunks; their results sit at the service (no server collected them)."""
    runner.run_queued(w)
    for fut in runner.futures:
        if fut.done() and fut.task_id:
            rest[fut.task_id] = ("success", fut.result())


def _later(monkeypatch, seconds: float) -> None:
    from hpc_bridge import pool

    real = time.time
    monkeypatch.setattr(pool, "_now", lambda: real() + seconds)


# ---- 1. a paused or aborting campaign collects after a restart -------------------------------------------------------

@pytest.mark.slow
async def test_a_paused_campaign_collects_on_status_after_a_restart_and_sends_nothing(world):
    from hpc_bridge import server

    rest = _service(world)
    c = (await _opened(world.app)).campaign
    await _rows(world.app, c.campaign_id, 2)
    _ran(world, _pool_runners(world, c.token)[0], rest)
    w2 = _new_app(world)
    _service(w2, rest)
    sent = _sent(world)
    st = await server._status(w2.app, c.campaign_id)
    assert st.campaign.state == "paused", st
    assert st.counts.done == 2, st
    assert _sent(world) == sent


@pytest.mark.slow
async def test_a_drain_after_a_restart_collects_and_is_down(world):
    from hpc_bridge import server

    rest = _service(world)
    c = (await _opened(world.app)).campaign
    await _rows(world.app, c.campaign_id, 2)
    _ran(world, _pool_runners(world, c.token)[0], rest)
    w2 = _new_app(world)
    _service(w2, rest)
    d = await server._cancel(w2.app, c.campaign_id, "drain")
    assert d.status == "down" and d.in_flight == 0, d
    assert w2.app.ledger.campaign_counts(c.campaign_id).get("done") == 2


@pytest.mark.slow
async def test_an_abort_after_a_restart_settles_the_finished_chunks_from_their_results(world):
    from hpc_bridge import server

    rest = _service(world)
    c = (await _opened(world.app)).campaign
    await _rows(world.app, c.campaign_id, 2)
    _ran(world, _pool_runners(world, c.token)[0], rest)
    w2 = _new_app(world)
    _service(w2, rest)
    await server._cancel(w2.app, c.campaign_id, "abort")
    assert w2.app.ledger.campaign_counts(c.campaign_id).get("done") == 2


class _NoClientYet(_BlockRunner):
    """As the SDK-backed runner: no client reads the service until it sent something or its Executor was built."""

    built = False

    def executor(self):
        self.built = True
        return self

    def task_client(self):
        return super().task_client() if (self.built or self.commands) else None


@pytest.mark.slow
async def test_a_pool_runner_that_sent_nothing_still_reads_the_service_after_a_restart(world):
    from hpc_bridge import server

    rest = _service(world)
    c = (await _opened(world.app)).campaign
    await _rows(world.app, c.campaign_id, 2)
    _ran(world, _pool_runners(world, c.token)[0], rest)
    w2 = _new_app(world)

    def factory(eid, user_endpoint_config=None, **_kw):
        uec = dict(user_endpoint_config or {})
        if not uec.get("compute"):
            return w2.login
        r = _NoClientYet()
        r.endpoint_id, r.user_endpoint_config, r.rest = eid, uec, rest
        world.compute.append(r)
        return r

    w2.app.runner_factory = factory
    sent = _sent(world)
    st = await server._status(w2.app, c.campaign_id)
    assert st.counts.done == 2, st
    assert _sent(world) == sent


# ---- 2. a failed task in the group was sent -------------------------------------------------------------------------

@pytest.mark.slow
async def test_a_failed_task_in_the_group_is_settled_from_its_failure_never_sent_again(world):
    from hpc_bridge import server

    rest = _service(world)
    c = (await _opened(world.app)).campaign
    b = await _rows(world.app, c.campaign_id, 2)           # one row a chunk, two chunks
    old = _pool_runners(world, c.token)[0]
    old.run_queued(world)                                   # the rows ran (their attempts claimed) ...
    for fut in old.futures:                                 # ... but the service has the tasks failed
        rest[fut.task_id] = ("failed", "ManagerLost: the worker's manager was lost")
    world.app.ledger._con.execute("update task set task_id = null where batch_id = ?", (b.batch_id,))
    w2 = _new_app(world)
    _service(w2, rest)
    sent = _sent(world)
    yes = await server._open_campaign(w2.app, campaign_id=c.campaign_id, confirm_spend=True)
    assert yes.phase == "open", yes
    assert _sent(world) == sent, "a row whose task the service lists as failed was sent again"
    rows = [t["state"] for t in w2.app.ledger.tasks(b.batch_id)]
    assert rows == ["lost", "lost"], rows


# ---- 3. no resume on an envelope that admits nothing ------------------------------------------------------------------

@pytest.mark.slow
@pytest.mark.parametrize("state", ["draining", "closed"])
async def test_a_campaign_whose_envelope_admits_nothing_is_not_resumed(world, state):
    from hpc_bridge import server

    c = (await _opened(world.app)).campaign
    await _rows(world.app, c.campaign_id, 10)
    await server._cancel(world.app, c.campaign_id, "drain")
    world.app.ledger.update_envelope(c.envelope_id, state=state)
    sent = _sent(world)
    yes = await server._open_campaign(world.app, campaign_id=c.campaign_id, confirm_spend=True)
    assert yes.phase == "refused" and c.envelope_id in (yes.notice or "") and state in (yes.notice or ""), yes
    assert world.app.ledger.campaign(c.campaign_id)["state"] == "paused"
    assert _sent(world) == sent


# ---- 4. an envelope's drain closes what has nothing left ----------------------------------------------------------------

@pytest.mark.slow
async def test_an_envelope_drain_closes_a_campaign_with_nothing_left_and_the_envelope_closes(world):
    from hpc_bridge import server

    c = (await _opened(world.app)).campaign
    b = await _rows(world.app, c.campaign_id, 2)
    _pool_runners(world, c.token)[0].run_queued(world)
    await server._status(world.app, b.batch_id)              # collected: nothing of it out
    res = await server._cancel(world.app, c.envelope_id, "drain")
    assert res.status == "down", res
    led = world.app.ledger
    assert led.campaign(c.campaign_id)["state"] == "closed"
    assert led.envelope(c.envelope_id)["state"] == "closed"


@pytest.mark.slow
async def test_guard_a_campaigns_own_drain_with_its_envelope_open_stays_resumable(world):
    from hpc_bridge import server

    c = (await _opened(world.app)).campaign
    b = await _rows(world.app, c.campaign_id, 2)
    _pool_runners(world, c.token)[0].run_queued(world)
    await server._status(world.app, b.batch_id)
    d = await server._cancel(world.app, c.campaign_id, "drain")
    assert d.status == "down", d
    assert world.app.ledger.campaign(c.campaign_id)["state"] == "paused"
    yes = await server._open_campaign(world.app, campaign_id=c.campaign_id, confirm_spend=True)
    assert yes.phase == "open", yes


# ---- 5. the manager's log: one directory, read through its rotation ------------------------------------------------------

_START = "2026-12-01 10:00:00 INFO Creating new user endpoint (pid: 41) [uep.{eid}.{uep}]"
_EXIT = "2026-12-01 10:05:00 INFO Command terminated by signal: 15 (41) [uep.{eid}.{uep}]"


def _manager_dir(home: Path, name: str, *, log: list[str], rotated: list[str] | None = None) -> None:
    m = home / ".globus_compute" / name
    m.mkdir(parents=True, exist_ok=True)
    (m / "endpoint.json").write_text(json.dumps({"endpoint_id": EID}))
    (m / "endpoint.log").write_text("\n".join(log) + "\n")
    if rotated is not None:
        (m / "endpoint.log.1").write_text("\n".join(rotated) + "\n")


async def _aborted_gone(world, monkeypatch):
    """A campaign aborted with its user endpoint's process gone, asked again past the grace."""
    from hpc_bridge import server

    c = (await _opened(world.app)).campaign
    await _rows(world.app, c.campaign_id, 10)
    uep, proc = _uep(world.home, c.token)
    proc.kill()
    proc.wait()
    return c, uep, server


@pytest.mark.slow
async def test_two_manager_directories_naming_the_endpoint_settle_nothing(world, monkeypatch):
    c, uep, server = await _aborted_gone(world, monkeypatch)
    lines = [_START.format(eid=EID, uep=uep), _EXIT.format(eid=EID, uep=uep)]
    _manager_dir(world.home, "hpc-bridge-fakehpc", log=lines)
    _manager_dir(world.home, "hpc-bridge-fakehpc-copy", log=lines)
    await server._cancel(world.app, c.campaign_id, "abort")
    _later(monkeypatch, 61)
    again = await server._cancel(world.app, c.campaign_id, "abort")
    assert again.status == "draining", again


@pytest.mark.slow
async def test_an_exit_only_in_the_rotated_log_is_read(world, monkeypatch):
    c, uep, server = await _aborted_gone(world, monkeypatch)
    _manager_dir(world.home, "hpc-bridge-fakehpc", log=["2026-12-01 11:00:00 INFO an unrelated line"],
                 rotated=[_START.format(eid=EID, uep=uep), _EXIT.format(eid=EID, uep=uep)])
    await server._cancel(world.app, c.campaign_id, "abort")
    _later(monkeypatch, 61)
    again = await server._cancel(world.app, c.campaign_id, "abort")
    assert again.status == "down", again


@pytest.mark.slow
async def test_guard_a_start_after_the_rotated_exit_is_not_down(world, monkeypatch):
    c, uep, server = await _aborted_gone(world, monkeypatch)
    _manager_dir(world.home, "hpc-bridge-fakehpc", log=[_START.format(eid=EID, uep=uep)],
                 rotated=[_START.format(eid=EID, uep=uep), _EXIT.format(eid=EID, uep=uep)])
    await server._cancel(world.app, c.campaign_id, "abort")
    _later(monkeypatch, 61)
    again = await server._cancel(world.app, c.campaign_id, "abort")
    assert again.status == "draining", again


# ---- 6. the worst case: the tighter of two sound bounds ---------------------------------------------------------------

def test_the_worst_case_takes_the_tighter_sound_bound():
    from hpc_bridge import pool

    # the review's example: a 2 h minimum, a 12 h walltime, a 2 h idle release, a day to the deadline
    day, wall = 24 * 3600.0, 12 * 3600.0
    d = pool.drain_period_s(wall, 600)
    wc = pool.worst_case(max_blocks=1, rate=1.0, walltime_s=wall, idle_s=7200, min_charge_h=2.0, horizon_s=day,
                         drain_s=d)
    n = math.ceil(day / 7200) + 1
    # the 2026-12 merge: one formula, the handoff's own — blocks of at least the 2 h minimum bill their runs (24 h),
    # plus the straddling one's 12 h: 36, under round 2's tighter bound (62) and never under the simulation below.
    # Since the charge allowance each block may bill 3 min past its end: a 2 h block 2.05 h (24 h × 1.025), the
    # straddling one 12.05 h — 36.65, under round 2's bound with each block's allowance
    assert wc == pytest.approx(24 * (2.05 / 2.0) + 12.05) == pytest.approx(36.65)
    assert wc <= min(n * 12.05, 24 + 12 + n * 2.05)
    rng = random.Random(11)
    cases = [[7200.0], [wall], [7200.0, wall]] + [[rng.uniform(7200, wall) for _ in range(9)] for _ in range(30)]
    assert wc >= max(_simulated(lives, horizon_s=day, min_charge_h=2.0, rate=1.0, extra=0) for lives in cases)
