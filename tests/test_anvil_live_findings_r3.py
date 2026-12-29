"""Review round 3 of the Anvil live test's fixes (on 7d4ac28), server side. Written failing first; each runs in
conftest's isolated state (never the user's ~/.hpc-bridge). The shell side: tests/test_anvil_live_findings_r3_node.py.

- R3-1 (blocker): a derived block's quote outlived its facility, account and partition. It was keyed by the size
  alone and never cleared, so a yes after connect_facility re-bound elsewhere (or after ensure_endpoint_up moved the
  partition) started 65 CPUs on terms no answer of that binding had named. The same gap reached a resumed batch.
- R3-4: after a stop, a new batch's yes built its block and then paused, asking for a second yes while the block
  billed: the stop had retired the block's config, and only a resume took the yes as consent to it again.
- R3-5: run_batch(batch_id=<a done batch>, cores=…) ignored the resize without a word.
"""
from __future__ import annotations

import dataclasses

import pytest

from hpc_bridge import pool_backend, server
from hpc_bridge.core import Core
from tests.support.node_block import (  # noqa: F401 - the fixture
    asks,
    came_up,
    node_jobs,
    on_node,
    submitted,
    yes,
)
from tests.test_batch_sizing import _measure, _report, _run, _sized_app, _yes
from tests.test_counterpart_driver import _until, rows_quick  # noqa: F401 - the fixture

pytestmark = pytest.mark.usefixtures("node_jobs")

_EIGHT = dict(n=10, cores=8, memory_gb=4, concurrency=8)        # 8 cores × 8 at once: a 65-CPU, 34 GB block


async def _rebind(app, *, account: str = "other-acct", eid: str = "fake-eid-b") -> None:
    """A re-bind as connect_facility's does it: every shape dropped (`warmth._drop_all_shapes`), another facility with
    its own account, another endpoint."""
    from hpc_bridge import warmth
    from tests.test_resource_requests import _app

    async with app.lock:
        warmth._drop_all_shapes(app, bank=True)
    other = _app(account=account)
    app.facility = other.facility
    app.machine = "facility-b"
    app.state.endpoint_id = eid


# =====================================================================================================================
# R3-1 — a quote is for its terms: facility, endpoint, partition, account and size
# =====================================================================================================================

async def test_r3_1_a_quote_does_not_outlive_its_binding(tmp_path):
    """Repro A: 65 CPUs quoted on facility A, nothing started; connect_facility re-binds to another facility (account
    other-acct, another endpoint); the same call with the yes started 65 CPUs / 34 GB on other-acct at once."""
    w = on_node(_sized_app(), tmp_path)
    app = w.app
    quoted = await _run(app, **_EIGHT)
    assert quoted.phase == "needs_confirmation" and quoted.block.cores_per_node == 65 and submitted(w) == [], quoted
    await _rebind(app)
    said = await _run(app, confirm_spend=True, **_EIGHT)
    assert submitted(w) == [], f"a block started on terms no answer of this binding showed: {asks(w)}"
    assert said.phase == "needs_confirmation" and said.block.derived_from, (said.phase, said.notice)
    assert said.block.account == "other-acct" and said.block.cores_per_node == 65, said.block
    again = await _run(app, confirm_spend=True, **_EIGHT)                  # the yes to THESE terms
    assert len(submitted(w)) == 1 and again.batch_id, (again.phase, again.notice)
    assert {"--account=other-acct", "--cpus-per-task=65"} <= set(asks(w)), asks(w)


async def test_r3_1_a_quote_on_one_partition_starts_nothing_on_another(tmp_path):
    """Repro B: 65 CPUs quoted on `shared`; ensure_endpoint_up(partition="capped", cores=4) answered 4 cores on capped;
    the yes then started 65 CPUs on capped."""
    w = on_node(_sized_app(), tmp_path)
    app = w.app
    quoted = await _run(app, **_EIGHT)
    assert quoted.block.queue == "shared" and quoted.block.cores_per_node == 65, quoted.block
    small = await server._ensure_endpoint_up(app, "compute", partition="capped", cores=4)
    assert small.status == "needs_confirmation" and (small.block.queue, small.block.cores_per_node) == ("capped", 4)
    said = await _run(app, confirm_spend=True, **_EIGHT)
    assert submitted(w) == [], f"a block started on terms no answer showed: {asks(w)}"
    assert said.phase == "needs_confirmation" and (said.block.queue, said.block.cores_per_node) == ("capped", 65), (
        said.phase, said.block)
    await _run(app, confirm_spend=True, **_EIGHT)
    assert len(submitted(w)) == 1 and {"--partition=capped", "--cpus-per-task=65"} <= set(asks(w)), asks(w)


async def test_r3_1_a_quote_is_for_its_endpoint(tmp_path):
    """An endpoint registered again (a repair's new id) is another endpoint: its block is quoted again."""
    w = on_node(_sized_app(), tmp_path)
    app = w.app
    await _run(app, **_EIGHT)
    app.state = dataclasses.replace(app.state, endpoint_id="fake-eid-repaired")
    said = await _run(app, confirm_spend=True, **_EIGHT)
    assert submitted(w) == [] and said.phase == "needs_confirmation", (said.phase, said.notice)


async def test_r3_1_a_quote_is_for_the_client_it_was_said_to(tmp_path):
    """Two clients of one server: what one's user was shown says nothing to the other's."""
    w = on_node(_sized_app(), tmp_path)
    session = Core(w.app)
    a, b = (w.app.for_client(session.new_client()) for _ in range(2))
    await _run(a, **_EIGHT)
    said = await _run(b, confirm_spend=True, **_EIGHT)
    assert submitted(w) == [] and said.phase == "needs_confirmation", (said.phase, said.notice)
    await _run(a, confirm_spend=True, **_EIGHT)
    assert len(submitted(w)) == 1 and "--cpus-per-task=65" in asks(w), asks(w)


async def test_r3_1_a_quote_on_the_same_terms_still_starts_on_the_first_yes(tmp_path):
    """A status call, or the same partition named again, changes no term: the quote stands — no extra round trip."""
    w = on_node(_sized_app(), tmp_path)
    app = w.app
    await _run(app, **_EIGHT)
    await server._ensure_endpoint_up(app, "compute")
    await server._ensure_endpoint_up(app, "compute", partition="shared")
    said = await _run(app, confirm_spend=True, **_EIGHT)
    assert len(submitted(w)) == 1 and said.batch_id, (said.phase, said.notice)
    assert "--cpus-per-task=65" in asks(w), asks(w)


async def test_r3_1_a_resumed_batchs_quote_does_not_outlive_its_binding(tmp_path):
    """The same gap on the resume path (`_resume`): a batch's re-derived block quoted, then a re-bind — its yes started
    the block on the new binding's terms, unquoted there."""
    from tests.test_anvil_live_findings_r1 import _restarted

    w, bid = await _restarted(tmp_path, size_owed=False)                   # (its first block was one job)
    quoted = await server._run_batch(w.app, batch_id=bid)
    assert quoted.phase == "needs_confirmation" and quoted.block.derived_from and len(submitted(w)) == 1, quoted
    await _rebind(w.app)
    said = await server._run_batch(w.app, batch_id=bid, confirm_spend=True)
    assert len(submitted(w)) == 1, f"a block started on terms no answer of this binding showed: {asks(w)}"
    assert said.phase == "needs_confirmation" and said.block.account == "other-acct", (said.phase, said.notice)


# =====================================================================================================================
# R3-4 — after a stop: a new batch's yes starts its block and admits it — never a build, then a second question
# =====================================================================================================================

_TWO = dict(n=2, cores=2, memory_gb=1.5, concurrency=4)                 # 2 CPUs × 4 at once: a 9-CPU block


async def _stopped(tmp_path):
    """A sized batch quoted, the yes, its rows done; stop_endpoint: the block's job cancelled, its config retired."""
    w = on_node(_sized_app(), tmp_path)
    app = w.app
    first = await _yes(app, **_TWO)
    assert first.batch_id, (first.phase, first.notice)
    assert (await came_up(w, await yes(w))).status == "up"
    await _until(w, first.batch_id)
    h = pool_backend.uec_hash(app.shapes["compute"])
    st = await server._stop_endpoint(app)
    assert st.status == "down" and "compute" not in app.shapes, (st.status, st.notice)
    assert app.ledger.retired(app.state.endpoint_id, h), "the stop retired no config: the scenario is not set up"
    return w, h


@pytest.mark.slow
@pytest.mark.usefixtures("rows_quick")
async def test_r3_4_after_a_stop_a_new_batchs_yes_starts_its_block_and_admits_it(tmp_path):
    """The yes counts for the config, as a resume's does and as ensure_endpoint_up's yes after a stop starts it: the
    config is taken back before anything is recorded, and the batch admits — no block built, then a second yes."""
    w, _h = await _stopped(tmp_path)
    app = w.app
    again = await _run(app, confirm_spend=True, **_TWO)
    assert again.phase != "needs_confirmation" or len(submitted(w)) == 1, (
        "a block was built, and then the batch asked for the yes again", again.notice)
    assert again.batch_id and again.phase in ("admitting", "waiting"), (again.phase, again.notice)
    assert app.ledger.retired(app.state.endpoint_id, pool_backend.uec_hash(app.shapes["compute"])) is None
    assert (await came_up(w, await yes(w))).status == "up" and len(submitted(w)) == 2
    done = await _until(w, again.batch_id)                             # its rows go out with no other yes
    assert done.counts.done == 2, (done.counts, done.notice)


@pytest.mark.slow
@pytest.mark.usefixtures("rows_quick")
async def test_r3_4_a_new_batch_without_the_yes_on_a_retired_config_asks_once_and_records_nothing(tmp_path):
    """A block a yes brought back after the stop, but a config the stop retired: with no yes on the call, nothing is
    recorded and the one question is asked; the yes then admits."""
    w, _h = await _stopped(tmp_path)
    app = w.app
    up = await _run(app, confirm_spend=True, **_TWO)                    # the yes after the stop
    assert up.batch_id, (up.phase, up.notice)
    assert (await came_up(w, await yes(w))).status == "up"
    await _until(w, up.batch_id)
    rt = app.shapes["compute"]
    app.ledger.retire(app.state.endpoint_id, pool_backend.uec_hash(rt), why="stop_endpoint released this block")
    rt.spend_confirmed = True                                          # … and the block confirmed once more since
    n = len(app.ledger.batches())
    asked = await _run(app, **_TWO)
    assert asked.phase == "needs_confirmation" and asked.batch_id is None, (asked.phase, asked.notice)
    assert len(app.ledger.batches()) == n, "a batch was recorded, then paused to ask"
    assert "retired" in (asked.notice or "") and "confirm_spend=True" in (asked.notice or ""), asked.notice
    said = await _run(app, confirm_spend=True, **_TWO)
    assert said.batch_id, (said.phase, said.notice)
    done = await _until(w, said.batch_id)
    assert done.counts.done == 2 and len(submitted(w)) == 2, (done.counts, done.notice)


# =====================================================================================================================
# R3-5 — a resize of a batch that has ended is answered, never ignored
# =====================================================================================================================

async def test_r3_5_a_resize_of_a_done_batch_says_it_is_done_and_names_a_new_batch():
    from hpc_bridge import work_queue
    from tests.test_batch_sizing import _app_with

    app, _rt, runner = _app_with(_measure(cpus=4, workers=5, mem_limit_mb=4000, idle_mb=500))
    out = await _run(app, n=1, pilot=1)
    runner.futures[0].finish(_report(0, cpu_s=3.9, wall_s=2.0, peak_rss_kb=400 * 1024, nproc=4, cpus="0,1,2,3"))
    await work_queue.tick(app, out.batch_id)
    assert (await work_queue.status(app, out.batch_id)).phase == "done"
    again = await server._run_batch(app, batch_id=out.batch_id, cores=2, memory_gb=0.5)
    assert again.phase == "refused", (again.phase, again.notice)
    words = again.notice or ""
    assert "done" in words and "new batch" in words and "cores=2" in words and "memory_gb=0.5" in words, words
    assert len(runner.commands) == 1, "the resize sent rows"
