"""The work queue (`work_queue`): one engine over a batch's record and a campaign's. What the two records share is
tested here on both, on hpc-bridge's fakes: no network, no cluster."""

from __future__ import annotations

import asyncio
import time

import pytest

from tests.test_campaign_phase3a import (  # noqa: F401 - `world` is a fixture
    POOL,
    _opened,
    _pool_runners,
    _rows,
    _with_rows,
    world,
)

# ---- the wait --------------------------------------------------------------------------------------------------------


async def _took(call) -> tuple[object, float]:
    """The call's answer, and how long it took: at most 10 s of its `wait_s`."""
    t0 = time.monotonic()
    out = await asyncio.wait_for(call, timeout=10)
    return out, time.monotonic() - t0


async def test_the_wait_on_a_campaigns_batch_ends_once_nothing_of_it_can_change(world):  # noqa: F811
    """A batch that is over, and one whose campaign is paused with none of its rows out: nothing more happens without
    the user, so there is nothing to wait for."""
    from hpc_bridge import server

    c, b = await _with_rows(world, 10)
    [runner] = _pool_runners(world, c.token)
    drained = await server._cancel(world.app, c.campaign_id, "drain")
    assert drained.in_flight, drained
    runner.run_queued(world)
    st, took = await _took(server._status(world.app, b.batch_id, wait_s=60))
    assert st.phase == "needs_confirmation" and st.counts.in_flight == 0 and st.counts.backlog, st
    assert took < 8, took

    c2 = (await _opened(world.app, {**POOL, "max_blocks": 1})).campaign
    b2 = await _rows(world.app, c2.campaign_id, 1)
    [runner] = _pool_runners(world, c2.token)
    runner.run_queued(world)
    st, _ = await _took(server._status(world.app, b2.batch_id, wait_s=60))
    assert st.phase == "done", st
    st, took = await _took(server._status(world.app, b2.batch_id, wait_s=60))
    assert st.phase == "done" and took < 2, (st, took)


async def test_another_batchs_rows_do_not_hold_the_wait_and_its_own_do(world):  # noqa: F811
    """Two batches of one paused campaign, one with a row out: the wait on it goes on to its end, the wait on the
    other ends at once."""
    from hpc_bridge import server

    c, b = await _with_rows(world, 10)
    other = await _rows(world.app, c.campaign_id, 5)
    await server._cancel(world.app, c.campaign_id, "drain")
    led = world.app.ledger
    assert led.counts(b.batch_id).get("in_flight") and not led.counts(other.batch_id).get("in_flight")
    st, took = await _took(server._status(world.app, other.batch_id, wait_s=60))
    assert st.counts.in_flight == 0 and took < 2, (st, took)
    st, took = await _took(server._status(world.app, b.batch_id, wait_s=3))
    assert st.counts.in_flight and took >= 3, (st, took)


async def test_the_wait_on_a_campaigns_batch_ends_at_a_row_that_failed(world):  # noqa: F811
    from hpc_bridge import server

    c = (await _opened(world.app)).campaign
    b = await _rows(world.app, c.campaign_id, 10, command="exit 3")
    [runner] = _pool_runners(world, c.token)
    asyncio.get_running_loop().call_later(0.5, runner.run_queued, world)
    st, took = await _took(server._status(world.app, b.batch_id, wait_s=60))
    assert st.counts.failed and took >= 0.5, (st, took)


@pytest.mark.parametrize("loops", [False, True])
async def test_the_wait_goes_on_while_the_campaign_still_admits(world, loops):  # noqa: F811
    """Rows that complete are no reason to end it, with the campaign's own loop running and without."""
    from hpc_bridge import server

    c, b = await _with_rows(world, 10)
    [runner] = _pool_runners(world, c.token)
    world.app.batch_autoloop = loops
    asyncio.get_running_loop().call_later(0.5, runner.run_queued, world)
    try:
        st, took = await _took(server._status(world.app, b.batch_id, wait_s=5))
    finally:
        q = world.app.campaigns[c.campaign_id]
        if q.loop is not None:
            q.loop.cancel()
    assert st.phase == "admitting" and st.counts.done and took >= 5, (st, took)
