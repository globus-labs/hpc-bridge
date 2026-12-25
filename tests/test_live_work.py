"""What of ours can still bill, as one list (hpc_bridge.live_work; the one spend system, step 5: vault
`Planned/One spend system.md` §6): the ledger's live rows, by the kind of work, which a stop's and a teardown's question
and an answer about the session's other facilities read. Written on red: before it, each read its own lists — jobs,
campaigns and swarms by three readers — and a compute block was named by none of them."""
from __future__ import annotations

import contextlib
import os
import sqlite3
import typing
from pathlib import Path

import pytest

from hpc_bridge import binding, ledger, ledger_session, live_work, reach, sched_jobs, server, work_queue
from hpc_bridge.ledger import JOB_LIVE, Ledger, LedgerBusy, LedgerError, Owner
from hpc_bridge.models import JobInfo
from tests.fake_sched import FakeSched
from tests.support import node_block
from tests.test_batch_phase2a import WHOLE, _app, _confirmed, _new_session, world  # noqa: F401 - the fixture
from tests.test_batch_phase2a import pytestmark as _phase2a_marks
from tests.test_block_budget import REACH_ONLY, _block, _no_ledger, _rows
from tests.test_restart_block_record import EID, _connect, _open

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
    led = ledger_session.ledger_of(world.app)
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

    monkeypatch.setattr(ledger_session, "ledger_if_any", held)
    with pytest.raises(LedgerError):
        live_work.read(world.app)                                       # a stop never says "nothing" on this
    assert live_work.seen(world.app) == live_work.LiveWork()            # an answer naming what is elsewhere goes on


async def _up(app):
    """The session's block as `_block` asks for it, with its node running."""
    st = await node_block.came_up(app.test_world, await _block(app))
    assert st.status == "up", st
    return st


# ---- a ledger that is there and will not open: never "nothing recorded" ----------------------------------------------

def _will_not_open(monkeypatch, app, *, opens: int | None = None) -> None:
    """The server started again beside a ledger another process holds: it opens the ledger afresh, and cannot — ever, or
    the first `opens` times it tries."""
    real, tried = Ledger.open, []

    def open_(*a, **k):
        tried.append(1)
        if opens is None or len(tried) <= opens:
            raise LedgerBusy("another hpc-bridge process holds the ledger")
        return real(*a, **k)

    ledger_session.ledger_of(app).close()
    app.ledger = None
    monkeypatch.setattr(Ledger, "open", open_)


def test_only_a_ledger_that_is_not_there_is_none(world, monkeypatch, tmp_path):  # noqa: F811
    app = world.app
    assert ledger_session.ledger_if_any(app) is None and app.ledger is None                     # no file: none, and none is made
    ledger_session.ledger_of(app).close()
    app.ledger = None
    with monkeypatch.context() as m:
        m.setattr(Ledger, "open", _no_ledger)                                          # none can be kept here
        assert ledger_session.ledger_if_any(app) is None and live_work.read(app) == live_work.LiveWork()
    path = Path(os.environ["HPC_BRIDGE_STATE_DIR"]) / "ledger.sqlite3"
    kept = tmp_path / "ledger-as-it-was"
    path.rename(kept)
    path.write_text("not a database\n" * 100)                                          # there, and damaged
    with pytest.raises(LedgerError):
        ledger_session.ledger_if_any(app)
    path.unlink()
    kept.rename(path)
    _will_not_open(monkeypatch, app)                                                   # there, and another process has it
    for look in (ledger_session.ledger_if_any, live_work.read, work_queue.live_campaigns):
        with pytest.raises(LedgerError):
            look(app)


def test_a_read_that_fails_is_one_error_whatever_sqlite_calls_it(world, monkeypatch):  # noqa: F811
    led = ledger_session.ledger_of(world.app)

    def fails(*_a, **_k):
        raise sqlite3.OperationalError("disk I/O error")

    monkeypatch.setattr(led, "jobs", fails)
    with pytest.raises(LedgerError):
        live_work.read(world.app)
    assert live_work.seen(world.app) == live_work.LiveWork()


@contextlib.contextmanager
def _unread(app, monkeypatch, why: str, *, opened: bool):
    """The server's ledger file `locked` by another connection, or `damaged`, as SQLite itself meets it: when the server
    opens the ledger, or (`opened`) at the first read of one it has open. As it was, afterwards."""
    path = ledger_session.ledger_of(app).path
    app.ledger.close()
    app.ledger = None
    as_it_was = path.read_bytes()
    with monkeypatch.context() as m, contextlib.closing(sqlite3.connect(path, isolation_level=None)) as other:
        m.setattr(ledger, "BUSY_TIMEOUT_MS", 50)
        if why == "locked":
            other.execute("pragma locking_mode = exclusive")
            other.execute("select count(*) from job").fetchone()
        else:
            path.write_bytes(b"not a database\n" * 100)
        if opened:
            con = sqlite3.connect(path, timeout=0.05, isolation_level=None)     # (it reads nothing yet)
            con.row_factory = sqlite3.Row
            app.ledger = Ledger(path, con)
        yield
        if app.ledger is not None:
            app.ledger.close()
            app.ledger = None
    path.write_bytes(as_it_was)


@pytest.mark.parametrize("why", ["locked", "damaged"])
@pytest.mark.parametrize("op", ["stop", "teardown"])
@pytest.mark.parametrize("scheduler, cancel, opened", [("slurm", "scancel", False), ("pbs", "qdel", True)])
async def test_a_stop_names_the_blocks_job_and_tells_a_held_ledger_from_a_damaged_one(
        scheduler, cancel, opened, op, why, tmp_path, monkeypatch):
    """The block bills on, so the user gets the command that ends it, with its job. A ledger another process holds is
    free again soon; one that cannot be read is the user's to know of at once."""
    node_block.quick(monkeypatch, tmp_path)
    sched = FakeSched(tmp_path / "sched", scheduler=scheduler, user="u")
    app = _app(tmp_path, sched, scheduler=scheduler, partitions=[WHOLE])
    end = server._stop_endpoint if op == "stop" else server._teardown_endpoint
    job = (await _up(app)).block_job_id
    assert job and app.shapes["compute"].block.job == job
    with _unread(app, monkeypatch, why, opened=opened):
        with pytest.raises(LedgerError) as unread:
            live_work.read(app)
        assert isinstance(unread.value, LedgerBusy) is (why == "locked"), unread.value
        st = await end(app)
        assert sched.calls(cancel) == [] and app.state.endpoint_id is not None
    assert st.status == "draining" and st.spend_stopped is False and st.block_job_id == job, st
    assert f"`{cancel} {job}`" in st.notice and "<job>" not in st.notice, st.notice
    assert ("another hpc-bridge process holds it" in st.notice) is (why == "locked"), st.notice
    assert (await end(app)).status == "down" and "compute" not in app.shapes


@pytest.mark.parametrize("opens", [1, 3, 6, None])
@pytest.mark.parametrize("op", ["stop", "teardown"])
async def test_a_stop_that_cannot_open_the_ledger_ends_nothing_and_says_so(op, opens, world, monkeypatch):  # noqa: F811
    """A campaign is recorded there. The stop cannot know it, so it neither asks nor acts: nothing is released or
    cancelled, and it is never `down`. Once the ledger opens, the same call asks about the campaign."""
    from tests.test_campaign_phase3a import _opened

    w = world
    app, end = w.app, server._stop_endpoint if op == "stop" else server._teardown_endpoint
    cid = (await _opened(app)).campaign.campaign_id
    app.shapes["compute"] = rt = server._shape_runtime(app, "compute")
    rt.spend_confirmed = True
    eid, sent = app.state.endpoint_id, len(w.login.commands)
    _will_not_open(monkeypatch, app, opens=opens)
    for _ in range(opens or 3):
        st = await end(app)
        if st.status == "needs_confirmation":
            break
        assert st.status == "draining" and st.spend_stopped is not True, st
        assert "ledger" in st.notice and "another hpc-bridge process holds" in st.notice, st.notice
        assert st.block_job_id is None and "`scancel <job>`" in st.notice, st.notice       # its job is not known yet
        assert len(w.login.commands) == sent and w.sched.calls("scancel") == [], w.login.commands[sent:]
        assert app.state.endpoint_id == eid and app.teardown_task is None
        assert app.shapes["compute"].spend_confirmed and st.block_state == "provisioning", st
    if opens is None:
        monkeypatch.undo()
        return
    ask = st if st.status == "needs_confirmation" else await end(app)
    assert ask.status == "needs_confirmation" and cid in ask.notice, ask
    assert ledger_session.ledger_of(app).campaign(cid)["state"] == "open"


async def test_a_stop_with_nothing_bound_that_cannot_open_the_ledger_ends_nothing(world, monkeypatch):  # noqa: F811
    """A fresh server's first call. Only the record knows the block an earlier server left."""
    first, fac, sched = world.app, world.app.facility, world.sched
    monkeypatch.setattr(binding, "_facility_from_entry", lambda entry, *, account, **_: fac)
    await _connect(first)                                                             # its record says how to reach it
    job = (await _up(first)).block_job_id
    app = _new_session(world)
    app.facility, app.machine, app.state.endpoint_id = binding._default_local_facility(unbound=True), None, None
    sent = app.test_world.login.commands
    with monkeypatch.context() as m:
        _will_not_open(m, app)
        for end in (server._stop_endpoint, server._teardown_endpoint):
            st = await end(app)
            assert st.status == "draining" and st.spend_stopped is not True and "ledger" in st.notice, st
    assert sent == [] and sched.calls("scancel") == [] and len(_open(EID)) == 1
    ledger_session.ledger_of(app).pid_alive = lambda pid: False                       # opened afresh: the earlier server is gone
    st = await server._stop_endpoint(app)
    assert st.status == "down" and st.spend_stopped is True and _open() == [], st
    assert [c for c in sched.calls("scancel") if job in str(c)] and sched.job(job)["state"] == "CANCELLED", sched.job(job)


@pytest.mark.parametrize("tool", ["ensure_endpoint_up", "run_shell", "run_batch", "submit_job", "open_campaign", "open_swarm"])
async def test_a_swarms_worker_is_never_let_spend_for_a_ledger_that_will_not_open(tool, tmp_path, monkeypatch):
    """Whether a swarm is open, and whose, is in the ledger: while it cannot be read, no call here starts spend."""
    from tests.swarm_world import pbs_world
    from tests.test_swarm_phase2 import W1, _fake_globus
    from tests.test_swarm_phase3 import _as
    from tests.test_swarm_phase3 import _open as _open_swarm

    g, w = _fake_globus(monkeypatch), pbs_world(tmp_path)
    await _open_swarm(w, g)
    app, billed = w.app, {
        "ensure_endpoint_up": {"confirm_spend": True}, "run_shell": {"command": "hostname", "confirm_spend": True},
        "run_batch": {"command": "echo {x}", "rows": [{"x": 1}], "task_walltime_s": 60, "confirm_spend": True},
        "submit_job": {"command": "hostname", "walltime": "00:10:00", "confirm_spend": True},
        "open_campaign": {"pool": {"walltime": "01:00:00"}, "envelope": {"cap": 5, "deadline_hours": 1},
                          "confirm_spend": True},
        "open_swarm": {"agents": 2, "walltime": "00:30:00"}}[tool]
    app.swarms.clear()                                       # a restarted server: only the ledger says a swarm is open
    qsubs = len(w.sched.calls("qsub"))
    with monkeypatch.context() as m:
        _will_not_open(m, app)
        out = await _as(app, W1, tool, **billed)
    state = getattr(out, "phase", None) or out.status
    assert state == "refused" and out.reason == "ledger_unreadable", out
    assert len(w.sched.calls("qsub")) == qsubs and "compute" not in app.shapes, app.shapes


async def test_what_is_only_read_still_answers_beside_a_ledger_that_will_not_open(world, monkeypatch):  # noqa: F811
    app = world.app
    await _block(app)
    _will_not_open(monkeypatch, app)
    listed = await server._status(app)
    assert listed.phase == "refused" and "ledger" in listed.notice, listed
    out = await server._run_shell(app, "hostname", shape="login")
    assert out.phase == "complete" and out.session_spend is not None, out


async def test_a_stops_question_covers_the_job_and_names_the_block_it_releases(world):  # noqa: F811
    """One question: the job asks for `jobs=`; the session's block is said beside it as it stands, not `cold`."""
    app = world.app
    job = await _confirmed(app, command="sleep 3600", envelope={"cap": 20})
    await _up(app)
    ask = await server._stop_endpoint(app)
    assert ask.status == "needs_confirmation" and [j.job_id for j in ask.jobs] == [job.job.job_id], ask
    assert ask.block_state == "warm" and "compute block" in ask.notice, ask.notice
    assert app.shapes["compute"].spend_confirmed and _rows(app)[0]["released_at"] is None   # asked: nothing released
    st = await server._stop_endpoint(app, jobs="cancel")
    assert st.status in ("down", "draining") and "compute" not in app.shapes, st
    assert live_work.read(app).blocks == [], live_work.read(app).blocks


async def test_an_open_campaign_is_its_own_kind_beside_a_job_and_the_question_asks_each_once(world):  # noqa: F811
    """A campaign is live by its own record; the reservation that holds its budget is not a job of its own."""
    from tests.test_campaign_phase3a import _opened

    app = world.app
    cid = (await _opened(app)).campaign.campaign_id
    job = (await _confirmed(app, command="sleep 3600", envelope={"cap": 20})).job.job_id
    assert [r["source"] for r in ledger_session.ledger_of(app).jobs(states=JOB_LIVE)] == ["campaign", "submit_job"]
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
    assert [r["source"] for r in ledger_session.ledger_of(w.app).jobs(states=JOB_LIVE)] == ["swarm", "submit_job"]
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
    led = ledger_session.ledger_of(app)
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
