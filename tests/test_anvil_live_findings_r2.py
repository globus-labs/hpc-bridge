"""Review round 2 of the Anvil live test's fixes: no billed block starts on terms no answer showed — on a NEW sized
batch's path too, not only a resume's (round 1). Written failing first.

A free agent cell: connect_facility quoted "1 whole node, 4 cores, ≤0.5 node-hours", the user said yes, and the agent's
first call was run_batch(rows=6, cores=1, memory_gb=0.5, concurrency=2, confirm_spend=True) — which started a derived
3-CPU / 2 GB block no answer had named. Smaller there; 8 cores × 8 at once is 65 cores after a yes to a small slice.
A sized batch's yes starts its derived block only when an answer of this process quoted exactly it; otherwise the call
quotes it (needs_confirmation, `derived_from`) and starts nothing, and the next yes starts it.

The addendum (a live free cell, `batch_pilot_agreed`, rows=[s1], pilot=1): a pilot that covers every row was said to
"stop at needs_sizing with a size proposed" — the batch ran to `done` with `proposal: null`. It says the batch runs to
its end now, and the done answer carries the size its rows' use suggests (`proposal`).
"""
from __future__ import annotations

import pytest

from hpc_bridge import server
from tests.support.node_block import asks, came_up, node_jobs, on_node, submitted, yes  # noqa: F401 - the fixture
from tests.test_batch_sizing import _app_with, _measure, _report, _run, _sized_app

pytestmark = pytest.mark.usefixtures("node_jobs")


async def test_r2_eight_cores_by_eight_on_the_first_call_quotes_its_65_cpu_block_before_any_start(tmp_path):
    w = on_node(_sized_app(), tmp_path)
    app = w.app
    first = await _run(app, n=10, cores=8, memory_gb=4, concurrency=8, confirm_spend=True)
    assert submitted(w) == [], f"a block started on terms no answer showed: {asks(w)}"
    assert first.phase == "needs_confirmation" and first.block is not None, (first.phase, first.notice)
    assert first.block.cores_per_node == 65 and first.block.derived_from, first.block
    assert first.batch_id is None and (app.ledger is None or not app.ledger.batches())      # nothing recorded
    assert "nothing started" in (first.notice or "") and "confirm_spend=True" in (first.notice or ""), first.notice
    said = await _run(app, n=10, cores=8, memory_gb=4, concurrency=8, confirm_spend=True)   # the yes, to THESE terms
    assert len(submitted(w)) == 1 and said.batch_id, (said.phase, said.notice)
    assert "--cpus-per-task=65" in asks(w), asks(w)


async def test_r2_a_block_smaller_than_the_one_connect_quoted_is_quoted_too(tmp_path):
    """The agent cell: the session's default terms were quoted (and agreed to); the batch's derived block is another
    — smaller — and was never named: it is quoted first."""
    w = on_node(_sized_app(), tmp_path)
    app = w.app
    default = await server._ensure_endpoint_up(app, "compute")
    assert default.status == "needs_confirmation" and default.block.cores_per_node != 3, default.block
    first = await _run(app, n=6, cores=1, memory_gb=0.5, concurrency=2, confirm_spend=True)
    assert submitted(w) == [], f"a block started on terms no answer showed: {asks(w)}"
    assert first.phase == "needs_confirmation" and first.block.cores_per_node == 3 and first.block.derived_from, (
        first.phase, first.block)
    await _run(app, n=6, cores=1, memory_gb=0.5, concurrency=2, confirm_spend=True)
    assert len(submitted(w)) == 1 and "--cpus-per-task=3" in asks(w), asks(w)


async def test_r2_a_block_already_quoted_starts_on_the_first_yes_no_extra_round_trip(tmp_path):
    w = on_node(_sized_app(), tmp_path)
    app = w.app
    asked = await _run(app, n=10, cores=2, memory_gb=1.5, concurrency=4)                       # the spend question
    assert asked.phase == "needs_confirmation" and asked.block.cores_per_node == 9 and submitted(w) == []
    said = await _run(app, n=10, cores=2, memory_gb=1.5, concurrency=4, confirm_spend=True)
    assert len(submitted(w)) == 1 and said.batch_id, (said.phase, said.notice)
    assert "--cpus-per-task=9" in asks(w), asks(w)


async def test_r2_a_sized_batch_on_the_block_already_up_rides_it_with_no_quote(tmp_path):
    w = on_node(_sized_app(), tmp_path)
    app = w.app
    await _run(app, n=1, cores=2, memory_gb=1.5, concurrency=4)
    await _run(app, n=1, cores=2, memory_gb=1.5, concurrency=4, confirm_spend=True)
    assert (await came_up(w, await yes(w))).status == "up"
    rt = app.shapes["compute"]
    confirmed, uec = rt.confirmed_at, dict(rt.user_endpoint_config)
    out = await _run(app, n=4, cores=1, memory_gb=1.0, concurrency=4, confirm_spend=True)
    assert out.batch_id and out.phase in ("admitting", "waiting"), (out.phase, out.notice)
    assert app.shapes["compute"] is rt and rt.confirmed_at == confirmed and rt.user_endpoint_config == uec
    assert len(submitted(w)) == 1


async def test_r2_the_size_first_answers_tell_the_agent_size_first_then_the_yes(tmp_path):
    """needs_sizing says to send the size (its answer quotes the block), then the user's yes; the quote says the yes
    is the same call with confirm_spend=True."""
    app = on_node(_sized_app(), tmp_path).app
    need = await _run(app, n=4)
    assert need.phase == "needs_sizing", need
    assert "quotes the block" in (need.notice or "") and "then" in (need.notice or ""), need.notice
    asked = await _run(app, n=4, cores=2, memory_gb=1.5, concurrency=4)
    assert "confirm_spend=True" in (asked.notice or "") and "derived" in (asked.notice or ""), asked.notice


# ---- the addendum: a pilot of every row ------------------------------------------------------------------------------

async def test_r2_a_pilot_of_every_row_says_it_runs_to_its_end_and_its_done_answer_proposes_a_size():
    from hpc_bridge import work_queue

    app, _rt, runner = _app_with(_measure(cpus=4, workers=5, mem_limit_mb=4000, idle_mb=500))
    out = await _run(app, n=1, pilot=1)
    assert "stops at needs_sizing" not in (out.notice or ""), out.notice
    assert "runs to its end" in (out.notice or "") and "proposal" in (out.notice or ""), out.notice
    runner.futures[0].finish(_report(0, cpu_s=3.9, wall_s=2.0, peak_rss_kb=400 * 1024, nproc=4, cpus="0,1,2,3"))
    await work_queue.tick(app, out.batch_id)
    st = await work_queue.status(app, out.batch_id)
    assert st.phase == "done", (st.phase, st.notice)
    assert st.proposal is not None, "the pilot's own row ran, and the done answer proposes no size"
    assert (st.proposal.cores, st.proposal.memory_gb) == (2, 0.5), st.proposal
    assert "suggests" in (st.notice or "") and "next batch" in (st.notice or ""), st.notice


async def test_r2_a_pilot_of_some_rows_still_stops_for_its_size():
    app, _rt, _runner = _app_with(_measure(cpus=4, workers=5, mem_limit_mb=4000, idle_mb=500))
    out = await _run(app, n=8, pilot=1)
    assert "stops at needs_sizing" in (out.notice or ""), out.notice


async def test_r2_a_pilot_of_every_row_with_no_block_says_so_in_its_spend_question(tmp_path):
    w = on_node(_sized_app(), tmp_path)
    out = await _run(w.app, n=1, pilot=1)
    assert out.phase == "needs_confirmation" and submitted(w) == [], out
    assert "stops at needs_sizing" not in (out.notice or "") and "runs to its end" in (out.notice or ""), out.notice
