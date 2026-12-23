"""What of ours can still bill, as one list (hpc_bridge.live_work; the one spend system, step 5: vault
`Planned/One spend system.md` §6): the ledger's live rows, by the kind of work, which a stop's and a teardown's question
and an answer about the session's other facilities read. Written on red: before it, each read its own lists — jobs,
campaigns and swarms by three readers — and a compute block was named by none of them."""
from __future__ import annotations

import typing

import pytest

from hpc_bridge import batch, live_work, reach, sched_jobs, server
from hpc_bridge.ledger import JOB_LIVE, Ledger, LedgerError, Owner
from hpc_bridge.models import JobInfo
from tests.test_batch_phase2a import _confirmed, world  # noqa: F401 - the fixture
from tests.test_batch_phase2a import pytestmark as _phase2a_marks
from tests.test_block_budget import REACH_ONLY, _block, _rows

pytestmark = _phase2a_marks


def _reserve(led: Ledger, n: int, source: str, *, state: str = "running", session: str = "s1") -> str:
    eid, jid = f"env-{n:012x}", f"job-{n:012x}"
    led.add_envelope(eid, facility="fakehpc", account=None, unit="node-hours", cap=100.0, deadline=4e9,
                     approved_by=session, owner=Owner.here())
    led.reserve_job(eid, jid, session=session, worst_case=5.0, rate=1.0, walltime_s=3600, source=source,
                    native_id=str(1000 + n))
    led.update_job(jid, state=state)
    return jid


def test_every_kind_of_row_has_the_answer_that_ends_it():
    """A new source of rows without a kind here would be asked about as a job — named on purpose, not by default."""
    sources = {a for a in typing.get_args(JobInfo.model_fields["source"].annotation) if isinstance(a, str)}
    assert sources and sources <= set(live_work.KINDS), sources - set(live_work.KINDS)
    assert set(live_work.KINDS.values()) == {"jobs", "campaigns", "swarms", "blocks"}


def test_the_ledgers_live_rows_by_kind_whichever_session_made_them(world):  # noqa: F811
    led = batch.ledger_of(world.app)
    job, adopted, block = (_reserve(led, i, s) for i, s in enumerate(("submit_job", "adopt", "pool_block"), 1))
    _reserve(led, 4, "submit_job", state="done")
    other = _reserve(led, 5, "submit_job", session="another")
    odd = _reserve(led, 6, "submit_job")
    led.update_job(odd, source="a source nothing knows")
    work = live_work.read(world.app)
    assert {j["id"] for j in work.jobs} == {job, adopted, other, odd}, work.jobs    # an unknown kind: never passed over
    assert [b["id"] for b in work.blocks] == [block] and work.campaigns == [] and work.swarms == [], work


def test_no_ledger_is_no_work_and_a_busy_one_is_never_taken_for_none(world, monkeypatch):  # noqa: F811
    assert live_work.read(world.app) == live_work.LiveWork() and world.app.ledger is None   # looking makes none

    def held(*_a, **_k):
        raise LedgerError("another process holds it")

    monkeypatch.setattr(batch, "ledger_if_any", held)
    with pytest.raises(LedgerError):
        live_work.read(world.app)                                       # a stop never says "nothing" on this
    assert live_work.seen(world.app) == live_work.LiveWork()            # an answer naming what is elsewhere goes on


async def test_a_stops_question_covers_the_job_and_names_the_block_it_releases(world):  # noqa: F811
    """One question: the job asks for `jobs=`; the session's block is said beside it as it stands, not `cold`."""
    app = world.app
    job = await _confirmed(app, command="sleep 3600", envelope={"cap": 20})
    assert (await _block(app)).status == "up"
    ask = await server._stop_endpoint(app)
    assert ask.status == "needs_confirmation" and [j.job_id for j in ask.jobs] == [job.job.job_id], ask
    assert ask.block_state == "warm" and "compute block" in ask.notice, ask.notice
    assert app.shapes["compute"].spend_confirmed and _rows(app)[0]["released_at"] is None   # asked: nothing released
    st = await server._stop_endpoint(app, jobs="cancel")
    assert st.status in ("down", "draining") and "compute" not in app.shapes, st
    assert live_work.read(app).blocks == [], live_work.read(app).blocks


async def test_an_open_campaign_is_its_own_kind_beside_a_job_and_the_question_asks_each_once(tmp_path):
    """A campaign is live by its own record; the reservation that holds its budget is not a job of its own."""
    from tests.test_campaign_phase3a import _opened, _world

    app = _world(tmp_path).app
    cid = (await _opened(app)).campaign.campaign_id
    job = (await _confirmed(app, command="sleep 3600", envelope={"cap": 20})).job.job_id
    assert [r["source"] for r in batch.ledger_of(app).jobs(states=JOB_LIVE)] == ["campaign", "submit_job"]
    work = live_work.read(app)
    assert ([c["id"] for c in work.campaigns], [j["id"] for j in work.jobs]) == ([cid], [job]), work
    assert (work.swarms, work.blocks) == ([], []), work
    ask = await server._stop_endpoint(app)
    assert ask.status == "needs_confirmation" and sorted(ask._asks) == ["campaigns", "jobs"], ask
    assert ([j.job_id for j in ask.jobs], ask.swarms) == ([job], []), ask


async def test_a_swarms_job_is_its_own_kind_beside_a_job_and_the_question_asks_each_once(tmp_path, monkeypatch):
    """A swarm is live by its own record, once its job is submitted: that job is never asked about as a job too."""
    from tests.swarm_world import pbs_world
    from tests.test_swarm_phase2 import _fake_globus
    from tests.test_swarm_phase3 import _open

    g, w = _fake_globus(monkeypatch), pbs_world(tmp_path)
    sid = (await _open(w, g)).swarm.swarm_id
    job = (await _confirmed(w.app, command="sleep 3600", partition="capacity", envelope={"cap": 20})).job.job_id
    assert [r["source"] for r in batch.ledger_of(w.app).jobs(states=JOB_LIVE)] == ["swarm", "submit_job"]
    work = live_work.read(w.app)
    assert ([s["id"] for s in work.swarms], [j["id"] for j in work.jobs]) == ([sid], [job]), work
    assert (work.campaigns, work.blocks) == ([], []), work
    ask = await server._stop_endpoint(w.app)
    assert ask.status == "needs_confirmation" and sorted(ask._asks) == ["jobs", "swarms"], ask
    assert ([s.swarm_id for s in ask.swarms], [j.job_id for j in ask.jobs]) == ([sid], [job]), ask


async def test_a_block_alone_is_never_a_question(world):  # noqa: F811
    """A single agent's stop, its budget open and its block up: it releases it and is done, one call."""
    await _block(world.app)
    st = await server._stop_endpoint(world.app)
    assert st.status == "down" and st.spend_stopped is True and st.jobs == [], st


async def test_what_reach_work_is_left_open_never_counts_a_blocks_budget(world):  # noqa: F811
    """A session without the reach tools is told of reach work another left open: a block's own budget is not that."""
    app = world.app
    await _block(app)
    assert reach.open_work(app) == ([], 0)
    led = batch.ledger_of(app)
    _reserve(led, 9, "submit_job", session="another")
    names, n = reach.open_work(app)
    assert n >= 1 and all(_rows(app)[0]["envelope_id"] not in name for name in names), names


async def test_a_blocks_budget_is_ended_by_its_stop_never_by_cancel(world):  # noqa: F811
    """cancel ends jobs, campaigns and swarms by their ids; a block has one way to end, which the refusal names."""
    app = world.app
    up = await _block(app)
    [row] = _rows(app)
    for ident in (up.envelope.envelope_id, row["id"]):
        out = await server._cancel(app, ident, "abort")
        assert out.status == "refused" and "stop_endpoint" in out.notice, out
        assert not REACH_ONLY.search(out.notice), out.notice
    assert _rows(app)[0]["state"] != "cancelled" and app.shapes["compute"].spend_confirmed


async def test_the_stops_question_costs_no_login_command_for_a_block_alone(world, monkeypatch):  # noqa: F811
    """The question's read ticks what a yes or no could change; a block's reservation is settled by the stop's last
    read, after its release."""
    ticks: list = []
    real = sched_jobs.tick

    async def tick(app, **kw):
        ticks.append(kw.get("envelope_ids"))
        return await real(app, **kw)

    monkeypatch.setattr(sched_jobs, "tick", tick)
    await _block(world.app)
    assert await sched_jobs.billing_jobs(world.app, reconcile=False) == [] and ticks == []
