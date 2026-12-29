"""Batch phase 3a, fix round 2 (the review of 8d3d7dc): each test is red on 8d3d7dc and green with its fix, but the
guards, which hold on both (named so).

1. A paused or aborting campaign collects after a restart: status and cancel reconcile in any state but closed — they
   only read the service (no block is started), with a client even before the pool's runner has sent anything.
2. A failed task the service lists in the campaign's task group was sent: its rows are settled from the failure, never
   called never-sent and sent again.
3. A campaign whose envelope admits nothing more is not resumed: refused by name.
4. After an envelope's drain, a campaign with nothing left out or listed is closed, so the envelope closes.
6. The worst case is the tighter of two sound bounds per slot: the blocks counted at max(minimum, walltime) each, or the
   slot's run time plus a minimum per block.

What the service says of a chunk's task is a facility pool's to read, so `world` is a facility's own endpoint
(tests/support/facility_pool.py). A pool that is known to have nothing left (4) is one of scheduler jobs: `own`.
"""
from __future__ import annotations

import math
import random
import shutil

import pytest

from tests.support.facility_pool import (
    POOL,
    _BlockRunner,
    _new_app,
    _opened,
    _pool_runners,
    _rows,
    _sent,
    facility_world,
)
from tests.support.job_pool import job_site
from tests.test_campaign_phase3a import _opened as own_opened
from tests.test_campaign_phase3a import _world
from tests.test_campaign_phase3a_r1 import _simulated

_BASH = shutil.which("bash")
pytestmark = [pytest.mark.skipif(_BASH is None, reason="needs bash")]


@pytest.fixture
def world(tmp_path):
    return facility_world(tmp_path)


@pytest.fixture
def own(tmp_path):
    return _world(tmp_path)


@pytest.fixture
def jobs(own, monkeypatch):
    return job_site(own, monkeypatch)


def _service(w, rest: dict | None = None) -> dict:
    """One web service for every runner of every server: a task's REST answer, by its id."""
    rest = {} if rest is None else rest
    for r in w.compute:
        r.rest = rest
    base = w.app.runner_factory

    def factory(eid, user_endpoint_config=None, **kw):
        r = base(eid, user_endpoint_config=user_endpoint_config, **kw)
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


# ---- 1. a paused or aborting campaign collects after a restart -------------------------------------------------------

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


async def test_a_drain_after_a_restart_collects(world):
    from hpc_bridge import server

    rest = _service(world)
    c = (await _opened(world.app)).campaign
    await _rows(world.app, c.campaign_id, 2)
    _ran(world, _pool_runners(world, c.token)[0], rest)
    w2 = _new_app(world)
    _service(w2, rest)
    d = await server._cancel(w2.app, c.campaign_id, "drain")
    assert d.status == "draining" and d.in_flight == 0, d     # its blocks cannot be read: it closes at its deadline
    assert w2.app.ledger.campaign_counts(c.campaign_id).get("done") == 2


async def test_a_campaign_is_its_clients_and_its_passes_are_the_servers(world):
    """Two clients of one server. The other one's yes, rows and resume are not taken for the campaign, but its server's
    passes, whichever client's call makes one, collect it and send its next rows. Once its client has left, it is paused
    as after a restart: what is out is collected, and it admits again on a yes, now the other client's."""
    from hpc_bridge import server, work_queue
    from hpc_bridge.core import Core

    rest = _service(world)
    core = Core(world.app)
    a, b = (world.app.for_client(core.new_client()) for _ in range(2))
    c = (await _opened(a, {**POOL, "max_blocks": 1, "workers_per_node": 1})).campaign
    cid = c.campaign_id
    await _rows(a, cid, 400)
    first = _sent(world)
    assert first and a.campaign_proposals == b.campaign_proposals == {} and world.app.campaign_proposals == {}
    assert (await _rows(b, cid, 1)).reason == "another session's"
    resumed = await server._open_campaign(b, campaign_id=cid, confirm_spend=True)
    assert resumed.phase == "refused" and "another session of this hpc-bridge server" in resumed.notice, resumed

    _ran(world, _pool_runners(world, c.token)[0], rest)
    st = await server._status(b, cid)
    assert st.counts.done and st.campaign.state == "open" and _sent(world) > first, st
    assert "Another session of this hpc-bridge server runs it" in st.notice, st.notice
    assert {ch["session"] for ch in a.ledger.campaigns()} == {a.session_token} and work_queue.runs_here(b, cid)

    core.release_client(a.client)
    sent = _sent(world)
    _ran(world, _pool_runners(world, c.token)[0], rest)
    gone = await server._status(b, cid)
    assert (gone.campaign.state, gone.reason) == ("paused", "restart"), gone
    assert gone.counts.done > st.counts.done and _sent(world) == sent, "collected, and nothing more admitted"
    asked = await server._open_campaign(b, campaign_id=cid)
    assert asked.phase == "needs_confirmation", asked
    again = await server._open_campaign(b, campaign_id=cid, confirm_spend=True)
    assert again.phase == "open" and b.ledger.campaign(cid)["session"] == b.session_token, again


class _NoClientYet(_BlockRunner):
    """As the SDK-backed runner: no client reads the service until it sent something or its Executor was built."""

    built = False

    def executor(self):
        self.built = True
        return self

    def task_client(self):
        return super().task_client() if (self.built or self.commands) else None


async def test_a_pool_runner_that_sent_nothing_still_reads_the_service_after_a_restart(world):
    from hpc_bridge import server

    rest = _service(world)
    c = (await _opened(world.app)).campaign
    await _rows(world.app, c.campaign_id, 2)
    _ran(world, _pool_runners(world, c.token)[0], rest)
    w2 = _new_app(world)

    def factory(eid, user_endpoint_config=None, **_kw):
        r = _NoClientYet()
        r.endpoint_id, r.user_endpoint_config, r.rest = eid, dict(user_endpoint_config or {}), rest
        world.compute.append(r)
        return r

    w2.app.runner_factory = factory
    sent = _sent(world)
    st = await server._status(w2.app, c.campaign_id)
    assert st.counts.done == 2, st
    assert _sent(world) == sent


# ---- 2. a failed task in the group was sent -------------------------------------------------------------------------

async def test_a_failed_task_in_the_group_is_settled_from_its_failure_never_sent_again(world):
    from hpc_bridge import server

    rest = _service(world)
    c = (await _opened(world.app)).campaign
    b = await _rows(world.app, c.campaign_id, 2)           # one row a chunk, two chunks
    old = _pool_runners(world, c.token)[0]
    old.run_queued(world)                                   # the rows ran (their attempts claimed) ...
    for fut in old.futures:                                 # ... but the service has the tasks failed
        rest[fut.task_id] = ("failed", "ManagerLost: the worker's manager was lost")
    world.app.ledger._con.execute(   # sent a while ago: the service lists all of it
        "update task set task_id = null, admitted_at = admitted_at - 31 where batch_id = ?", (b.batch_id,))
    w2 = _new_app(world)
    _service(w2, rest)
    sent = _sent(world)
    yes = await server._open_campaign(w2.app, campaign_id=c.campaign_id, confirm_spend=True)
    assert yes.phase == "open", yes
    assert _sent(world) == sent, "a row whose task the service lists as failed was sent again"
    rows = [t["state"] for t in w2.app.ledger.tasks(b.batch_id)]
    assert rows == ["lost", "lost"], rows


async def test_a_chunk_sent_a_moment_ago_is_not_settled_from_another_ones_failure(world):
    """A server died just after it sent two chunks: one's task failed, the other's is not on the service's list yet."""
    from hpc_bridge import server

    rest = _service(world)
    c = (await _opened(world.app)).campaign
    b = await _rows(world.app, c.campaign_id, 2)
    old = _pool_runners(world, c.token)[0]
    rest[old.futures[0].task_id] = ("failed", "ManagerLost: the worker's manager was lost")
    old.group_tasks.remove(old.futures[1].task_id)
    world.app.ledger._con.execute("update task set task_id = null where batch_id = ?", (b.batch_id,))
    w2 = _new_app(world)
    _service(w2, rest)
    sent = _sent(world)
    await server._open_campaign(w2.app, campaign_id=c.campaign_id, confirm_spend=True)
    assert [t["state"] for t in w2.app.ledger.tasks(b.batch_id)] == ["in_flight", "in_flight"]
    assert _sent(world) == sent


# ---- 3. no resume on an envelope that admits nothing ------------------------------------------------------------------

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

async def test_an_envelope_drain_closes_a_campaign_with_nothing_left_and_the_envelope_closes(own, jobs):
    from hpc_bridge import server

    c = (await own_opened(own.app)).campaign
    b = await _rows(own.app, c.campaign_id, 2)
    jobs.run()
    await server._status(own.app, b.batch_id)              # collected: nothing of it out
    jobs.idle()                                              # and its block released itself
    res = await server._cancel(own.app, c.envelope_id, "drain")
    assert res.status == "down", res
    led = own.app.ledger
    assert led.campaign(c.campaign_id)["state"] == "closed"
    assert led.envelope(c.envelope_id)["state"] == "closed"


async def test_guard_a_campaigns_own_drain_with_its_envelope_open_stays_resumable(own, jobs):
    from hpc_bridge import server

    c = (await own_opened(own.app)).campaign
    b = await _rows(own.app, c.campaign_id, 2)
    jobs.run()
    await server._status(own.app, b.batch_id)
    jobs.idle()                                              # and its block released itself
    d = await server._cancel(own.app, c.campaign_id, "drain")
    assert d.status == "down", d
    assert own.app.ledger.campaign(c.campaign_id)["state"] == "paused"
    yes = await server._open_campaign(own.app, campaign_id=c.campaign_id, confirm_spend=True)
    assert yes.phase == "open", yes


# ---- 6. the worst case: the tighter of two sound bounds ---------------------------------------------------------------

def test_the_worst_case_takes_the_tighter_sound_bound():
    from hpc_bridge import pool_terms

    # the review's example: a 2 h minimum, a 12 h walltime, a 2 h idle release, a day to the deadline
    day, wall = 24 * 3600.0, 12 * 3600.0
    d = pool_terms.drain_period_s(wall, 600)
    wc = pool_terms.worst_case(max_blocks=1, rate=1.0, walltime_s=wall, idle_s=7200, min_charge_h=2.0, horizon_s=day,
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
