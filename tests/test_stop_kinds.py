"""The kinds of billing work a stop and a teardown reckon with — jobs, campaigns and swarms — and the places
that list them (the modelling review, slice M4, 2026-12-06: its table of where the list is written, and its spikes B
and C). Each test here was written failing first against 80057b6.

B. A stop with nothing bound (the cold stop, hpc_bridge.earlier) dropped the swarms answer: its call to each recorded
   endpoint's stop passed the other kinds' answers but not swarms= (nor the caller, so the caller's own swarm was named
   as another session's), and its read-only ask never asked about one. A swarm on a recorded endpoint was asked about
   forever: swarms="cancel" never reached it.
B2. With nothing bound and nothing on record, the caller's own swarm on another endpoint was never looked at: `down`
   while its job billed (the slice's verify, VB2). The swarm question now also names its coordinator's cancel("swm-…").
C. A teardown never looked at Jobs-mode jobs (submit_job's). It answered `down` while one billed on, never named it, and
   left its envelope admitting. Now it names each (`jobs`, `spend_stopped` False), is never `down` while one bills —
   the stop's own rule — and closes admission as a stop does. Since the one ask (test_stop_one_ask, the user's option
   (b) of 2026-12-06) it asks first and takes `jobs=` as the stop does; these tests answer jobs="keep", which is what
   a teardown did before the question.
D. The guard: every place that lists the kinds covers them all, so the next kind cannot be dropped silently, and each
   takes "cancel" or "keep". Deliberately not pinned here (it needs a decision, not a fix): EndpointStatus has no
   `campaigns` list (a campaign is named in the words).
E. An agent that does just what each question says (the verify, VP): each kind's question named only its own answer
   and answers are not kept between calls, so it was asked the others again, round and round. A question that comes
   back once some answers were given now names the whole call, those answers filled in.
F. The branch's review, round 1.
G, H. A campaign's blocks are jobs of their own beside the session's block: a stop asks about them, cancels its own job
   alone and names what bills on; a teardown lets a kept campaign finish.
I. The same calls in any order, held against what the scheduler runs.

The session's block here is a node job (tests/support/node_block.py): a stop cancels it by its id, and says `down` once
the scheduler lists it no more."""
from __future__ import annotations

import asyncio
import inspect
import os
import re
import shutil
import time

import pytest

from hpc_bridge import (
    earlier,
    governance,
    ledger_session,
    live_work,
    reach,
    sched_channel,
    sched_jobs,
    server,
    stopping,
    swarm_sched,
    work_queue,
)
from hpc_bridge.agents import Agent
from hpc_bridge.context import serves
from hpc_bridge.ledger import JOB_LIVE, EnvelopeClosed, Ledger, LedgerError, Owner
from hpc_bridge.lifecycle import EndpointState
from hpc_bridge.models import EndpointStatus
from tests.fake_sched import FakeSched
from tests.support import node_block
from tests.support.job_pool import RATE, JobSite, job_site
from tests.support.node_block import node_jobs  # noqa: F401 - the fixture
from tests.support.node_pool import NodeSite, another_server, kill, quick
from tests.support.sessions import _scripted_login
from tests.swarm_world import EID as NODE_EID
from tests.swarm_world import slurm_world
from tests.test_campaign_phase3a import EID as CAMP_EID
from tests.test_campaign_phase3a import _new_app, _opened, _rows, _with_rows, world  # noqa: F401 - `world`: the fixture

KINDS = ("swarms", "campaigns", "jobs")   # in the order the bound stop asks about them
SID = "swm-0123456789ab"
JID = "job-0123456789ab"
OTHER_EID = "0f1e2d3c-4b5a-4968-8776-655443322110"      # an endpoint no stop here is bound to, nor has on record
OTHER_REC = "22222222-0000-4000-8000-000000000002"      # a second endpoint on record, an earlier server's
THERE = "otherhpc"                                      # another facility than the one a stop here is about
CID = "camp-0123456789ab"
BLOCK = "job-ba9876543210"                              # a campaign's block, by its row
_BASH = shutil.which("bash")


def _on_record(eid: str | None = None) -> list[dict]:
    """The compute blocks the record still holds (on endpoint `eid`)."""
    return Ledger.open().open_blocks(eid)


def _cancels(w) -> list[str]:
    """The jobs the scheduler was asked to cancel, in order."""
    return [argv[-1] for argv in w.sched.calls("scancel")]


async def _block(w) -> str:
    """The session's compute block, approved, running and answering: its job. (Under a later server it is an earlier
    session's block, on record.)"""
    native = str((await node_block.up(w)).block_job_id)
    assert w.sched.job(native)["state"] == "RUNNING" and len(_on_record(w.app.state.endpoint_id)) == 1
    return native


def _later(w, *, first_runs: bool = False):
    """Another server of this user, with nothing bound yet: the first one's process is gone, or (`first_runs`) goes on."""
    w2 = _new_app(w)
    pid = ledger_session.owner_of(w.app).pid + 100_000        # each server has a process of its own
    w2.app.batch_owner = Owner(host=Owner.here().host, pid=pid)
    w2.app.ledger.pid_alive = (lambda _p: True) if first_runs else (lambda p: p == pid)
    w2.app.state = EndpointState()
    return w2


def _queued(w, app, eid: str = CAMP_EID, *, state: str = "PENDING") -> str:
    """A submit_job job of ours on endpoint `eid`, which the scheduler lists too: its scheduler id."""
    native = w.sched.add_job(state=state, name=f"hpcb-{JID}")
    _a_job(app, _an_envelope(app, eid), native)
    return native


# ---- one of each kind, as the ledger and the state dir hold it ------------------------------------------------------

def _a_swarm(app, eid: str, *, coordinator: str = "coord", sid: str = SID) -> str:
    """A swarm whose job can still bill on endpoint `eid`, as the ledger holds an open one."""
    led = ledger_session.ledger_of(app)
    led.ask_swarm(sid, facility=sched_channel.facility_key(app), endpoint_id=eid, root_id=None, coordinator=coordinator,
                  identity="user@example.org", terms={"coordinator": coordinator, "deadline_hours": 2},
                  digest="d", owner=ledger_session.owner_of(app))
    led.update_swarm(sid, state="open", job_id="job-5eed5eed5eed", opened_at=time.time())
    return sid


def _swarm_ends(monkeypatch) -> list[str]:
    """The swarm's qdel, the one seam (no swarm world here): the swarm closes once its job is said gone — after a turn
    of the loop, as the real one's qdel awaits the login channel first. Returns the ids it ended, once per call that
    ended one."""
    import asyncio

    ended: list[str] = []

    async def end_job(app, sid, why):
        ended.append(sid)
        await asyncio.sleep(0.01)
        Ledger.open().update_swarm(sid, state="closed", closed_at=time.time())
        return ""

    monkeypatch.setattr(swarm_sched, "end_job", end_job)
    return ended


def _an_envelope(app, eid: str) -> str:
    led = ledger_session.ledger_of(app)
    return led.add_envelope("env-0123456789ab", facility=sched_channel.facility_key(app), account=None, unit="node-hours",
                            cap=10.0, deadline=time.time() + 86400, approved_by=app.session_token,
                            owner=ledger_session.owner_of(app), endpoint_id=eid)


def _a_job(app, envelope_id: str, native: str, *, jid: str = JID) -> str:
    """A submit_job job of ours in `envelope_id`, as the ledger holds one once submitted (queued as `native`)."""
    led = ledger_session.ledger_of(app)
    led.reserve_job(envelope_id, jid, session=app.session_token, worst_case=4.0, partition="main",
                    source="submit_job", walltime_s=3600.0, rate=4.0,
                    deadline=(led.envelope(envelope_id) or {}).get("deadline"))
    led.update_job(jid, native_id=native, state="queued")
    return jid


# ---- B. the cold stop and swarms -------------------------------------------------------------------------------------

@pytest.mark.slow
async def test_b_a_cold_stop_asks_about_a_swarm_once_and_its_cancel_ends_it_once(world, node_jobs, monkeypatch):  # noqa: F811
    native = await _block(world)                             # an earlier server's block
    w2 = _later(world)                                       # nothing bound: the stop is its first call
    sid = _a_swarm(w2.app, CAMP_EID)
    ended = _swarm_ends(monkeypatch)
    me = Agent(id="coord")                                   # the swarm's own coordinator stops
    ask = await server._stop_endpoint(w2.app, agent=me)
    assert ask.status == "needs_confirmation" and [s.swarm_id for s in ask.swarms] == [sid], ask
    assert sid in ask.notice and 'swarms="cancel"' in ask.notice, ask.notice
    assert "another hpc-bridge session's" not in ask.notice, ask.notice   # the caller's own, said as such
    assert _cancels(w2) == [] and ended == [] and len(_on_record(CAMP_EID)) == 1   # a question changes nothing
    st = await server._stop_endpoint(w2.app, swarms="cancel", agent=me)   # the answer the question asks for
    assert ended == [sid], ended                             # it reached the recorded endpoint's stop, once
    assert st.status == "down" and st.spend_stopped is True, st
    assert [s.swarm_id for s in st.swarms] == [sid] and f"Swarm(s) {sid} ended" in st.notice, st
    assert _cancels(w2) == [native] and _on_record() == []   # the earlier block's job ended with it
    again = await server._stop_endpoint(_later(w2).app, agent=me)
    assert again.status == "down" and not again.swarms and ended == [sid], again   # never asked again


@pytest.mark.slow
async def test_b_the_cold_stop_hands_every_answer_to_where_it_is_settled(world, node_jobs, monkeypatch):  # noqa: F811
    """The guard for the cold stop's calls: whatever answers a stop with nothing bound is given, each recorded
    endpoint's stop and ask get every answer of theirs (jobs=, campaigns=), and the cold stop's own swarm
    step gets swarms= and the caller (it settles the swarms once: `stopping._cold_swarms`)."""
    await _block(world)
    app2 = _later(world).app
    seen: list[tuple[str, dict]] = []
    for name in ("_stop_endpoint_rest", "_stop_question", "_swarms_for_stop"):
        real = getattr(stopping, name)

        async def spy(app, *a, _real=real, _name=name, **kw):
            seen.append((_name, dict(inspect.signature(_real).bind(app, *a, **kw).arguments) | {"scratch": app is not app2}))
            return await _real(app, *a, **kw)

        monkeypatch.setattr(stopping, name, spy)
    answers = {k: "keep" for k in KINDS}
    me = Agent(id="coord")
    st = await server._stop_endpoint(app2, **answers, agent=me)
    assert st.status == "down", st
    theirs = set(KINDS) - {"swarms"}
    for name in ("_stop_question", "_stop_endpoint_rest"):   # each recorded endpoint's ask, then its stop
        calls = [args for n, args in seen if n == name]
        assert calls and all(a["scratch"] for a in calls), (name, seen)
        for args in calls:
            got = args.get("given") or args                  # the ask takes every answer as one value
            assert {k: got.get(k) for k in theirs} == {k: "keep" for k in theirs}, (name, args)
    assert all(a["swarms"] == [] for n, a in seen if n == "_stop_question"), seen   # the swarms: never a scratch's
    own = [args for n, args in seen if n == "_swarms_for_stop"]
    assert len(own) == 1 and not own[0]["scratch"], seen    # the swarms: once, by the cold stop itself
    assert own[0]["swarms"] == "keep" and own[0]["agent"] == me, own


# ---- B2. the caller's own swarm on another endpoint, with nothing bound ----------------------------------------------

async def test_b2_nothing_bound_nor_recorded_the_callers_swarm_elsewhere_is_asked_about_never_down(world, monkeypatch):  # noqa: F811
    """The verify of the slice (VB2): with nothing bound and nothing on record, the caller's own swarm on another
    endpoint was never looked at — the answer was `down` ("no endpoint was up") while its job billed."""
    app = world.app
    app.state = EndpointState()                              # a fresh server: nothing bound, no block on record
    sid = _a_swarm(app, OTHER_EID)
    ended = _swarm_ends(monkeypatch)
    me = Agent(id="coord")
    ask = await server._stop_endpoint(app, agent=me)
    assert ask.status == "needs_confirmation" and [x.swarm_id for x in ask.swarms] == [sid], ask
    assert 'swarms="cancel"' in ask.notice and f'cancel("{sid}")' in ask.notice, ask.notice
    assert world.login.commands == [] and ended == [], (world.login.commands, ended)   # a question changes nothing
    kept = await server._stop_endpoint(app, swarms="keep", agent=me)
    assert kept.status == "draining" and kept.spend_stopped is not True and [x.swarm_id for x in kept.swarms] == [sid]
    assert ended == [] and f"Kept running, as asked: swarm(s) {sid}" in kept.notice, kept.notice
    done = await server._stop_endpoint(app, swarms="cancel", agent=me)
    assert ended == [sid] and done.status == "down", (ended, done)    # its job gone: nothing of ours bills
    assert f"Swarm(s) {sid} ended" in done.notice, done.notice


@pytest.mark.slow
async def test_b2_with_a_block_on_record_the_callers_swarm_elsewhere_is_asked_before_any_release(
        world, node_jobs, monkeypatch):  # noqa: F811
    native = await _block(world)                             # an earlier server's block
    w2 = _later(world)
    sid = _a_swarm(w2.app, OTHER_EID)
    ended = _swarm_ends(monkeypatch)
    me = Agent(id="coord")
    ask = await server._stop_endpoint(w2.app, agent=me)
    assert ask.status == "needs_confirmation" and [x.swarm_id for x in ask.swarms] == [sid], ask
    assert _cancels(w2) == [] and ended == [] and len(_on_record(CAMP_EID)) == 1   # asked before the cancel
    st = await server._stop_endpoint(w2.app, swarms="cancel", agent=me)
    assert ended == [sid] and st.status == "down" and st.spend_stopped is True, (ended, st)
    assert _cancels(w2) == [native] and _on_record() == [], _on_record()


async def test_the_swarm_question_names_its_coordinators_own_cancel_and_only_its(world):  # noqa: F811
    """cancel("swm-…") ends a swarm too, but only its coordinator's (swarm_nodes.cancel_swarm): the question names it
    for the caller's own swarm, never for another session's."""
    mine = _a_swarm(world.app, CAMP_EID)
    theirs = _a_swarm(world.app, CAMP_EID, coordinator="someone-else", sid="swm-feedfacefeed")
    ask = await server._stop_endpoint(world.app, agent=Agent(id="coord"))
    assert {x.swarm_id for x in ask.swarms} == {mine, theirs}, ask
    assert f'cancel("{mine}")' in ask.notice and f'cancel("{theirs}")' not in ask.notice, ask.notice


# ---- C. a teardown and Jobs-mode jobs --------------------------------------------------------------------------------

@pytest.mark.slow
async def test_c_a_teardown_with_a_live_job_names_it_is_never_down_and_closes_its_envelope(world, site, node_jobs):  # noqa: F811
    s1 = world.app
    block = await _block(world)
    native = _queued(world, s1)
    env = Ledger.open().job(JID)["envelope_id"]
    st = await server._teardown_endpoint(s1, jobs="keep")   # it asks first (test_stop_one_ask): the user keeps them
    assert s1.state.endpoint_id is None and "torn down" in st.notice, st   # the teardown itself went through
    assert [eid for eid, _up in site.torn] == [CAMP_EID] and _cancels(world) == [block], _cancels(world)
    assert st.status == "draining" and st.spend_stopped is False, st      # a job still bills: never down
    assert [j.job_id for j in st.jobs] == [JID] and JID in st.notice and native in st.notice, st
    assert f"cancel('{JID}', 'abort')" in st.notice and "connect_facility" in st.notice, st.notice
    led = Ledger.open()
    assert led.job(JID)["state"] == "queued"                 # a teardown that keeps them never ends a job
    assert led.envelope(env)["state"] == "draining"          # nothing more is admitted, as after a stop
    with pytest.raises(EnvelopeClosed):
        led.reserve_job(env, "job-feedfacefeed", session=s1.session_token, worst_case=1.0, partition="main")
    again = await server._teardown_endpoint(s1)              # nothing bound now: it still names the job
    assert again.status == "draining" and [j.job_id for j in again.jobs] == [JID], again


@pytest.mark.slow
@pytest.mark.parametrize("source, state, word", [("adopt", "running", "UNKNOWN"), ("submit_job", "queued", "PENDING")])
@pytest.mark.parametrize("days", [16, 1 / 24])
async def test_c_an_old_job_the_scheduler_lists_no_more_never_holds_the_block(world, site, node_jobs, days, source,  # noqa: F811
                                                                              state, word):
    """A Crux stop of 2026-12-26: a job adopted 16 days before, `UNKNOWN` ever since (no walltime, no start known), kept
    the stop from releasing the session's own block until it was called with jobs="keep". The stop's own reading ends it
    (the scheduler and its accounting both answer and know it no more), so the block is released and the stop is `down`.
    So too one submitted here that waited in the queue and was deleted there. One an hour old is asked about, as before."""
    app = world.app
    block = await _block(world)
    led = ledger_session.ledger_of(app)
    env = _an_envelope(app, CAMP_EID)
    led.reserve_job(env, JID, session=app.session_token, worst_case=4.0, partition="main", source=source,
                    native_id="777001", state=state, walltime_s=43200.0, rate=4.0, unheld=0)
    led.update_job(JID, created_at=time.time() - days * 86400, meter_source="missing", sched_state=word,
                   committed=4.0)
    st = await server._stop_endpoint(app)
    if days < 1:
        assert st.status == "needs_confirmation" and [j.job_id for j in st.jobs] == [JID], st
        assert world.sched.job(block)["state"] == "RUNNING" and led.job(JID)["state"] == state
        return
    assert st.status == "down" and st.spend_stopped is True, (st.status, st.notice)
    assert _cancels(world) == [block] and world.sched.job(block)["state"] == "CANCELLED", _cancels(world)
    row = led.job(JID)
    assert row["state"] == "ended" and governance.job_hold(row) == pytest.approx(4.0), row   # its worst case, still counted


async def test_c_a_teardown_under_way_names_the_job_on_every_call_and_never_reads_the_scheduler(world, site, monkeypatch):  # noqa: F811
    s1 = world.app
    ops = asyncio.Event()

    async def slow(eid, *, wipe_credentials=False):
        await ops.wait()                                     # the login-node ops (gce stop + delete) take a while
        return {"stopped": True, "deleted": True, "credentials_wiped": True}

    world.fac.teardown = slow
    _queued(world, s1)
    monkeypatch.setenv("HPC_BRIDGE_TEARDOWN_WAIT_S", "0.05")
    first = await server._teardown_endpoint(s1, jobs="keep")
    assert first.status == "tearing_down" and [j.job_id for j in first.jobs] == [JID], first
    assert first.spend_stopped is False and world.sched.calls() == [], (first, world.sched.calls())
    second = await server._teardown_endpoint(s1)             # the ops still run: they own the login channel
    assert second.status == "tearing_down" and [j.job_id for j in second.jobs] == [JID], second
    assert world.sched.calls() == [], world.sched.calls()    # the ledger's view, never the scheduler's
    ops.set()
    monkeypatch.delenv("HPC_BRIDGE_TEARDOWN_WAIT_S")
    done = await server._teardown_endpoint(s1)
    assert done.status == "draining" and done.spend_stopped is False and done.jobs, done


async def test_c_a_teardown_whose_jobs_cannot_be_read_is_never_down(world, site, monkeypatch):  # noqa: F811
    _queued(world, world.app)

    async def unreadable(app, **kw):
        raise LedgerError("database is locked")

    monkeypatch.setattr(sched_jobs, "billing_jobs", unreadable)
    st = await server._teardown_endpoint(world.app)
    assert world.app.state.endpoint_id is None, st
    assert st.status == "draining" and st.spend_stopped is None, st
    assert "database is locked" in st.notice and "NOT confirmed stopped" in st.notice, st.notice


@pytest.mark.slow
async def test_c_a_teardown_whose_ledger_is_there_but_will_not_open_is_never_down(
        world, site, node_jobs, monkeypatch):  # noqa: F811
    """"The ledger could not be read" is not "there is no ledger" (the verify's caution): a server that has not opened
    the ledger yet, whose open fails, never takes that for no jobs — a job of its ledger may still bill. It cannot ask
    about that job, so it tears nothing down: the login node the job would be cancelled through stays."""
    s1 = world.app
    await _block(world)
    _queued(world, s1)
    s1.ledger = None                                          # not opened by this server yet

    def will_not_open(cls, state_dir=None):
        raise LedgerError("disk I/O error")

    monkeypatch.setattr(Ledger, "open", classmethod(will_not_open))
    st = await server._teardown_endpoint(s1)
    assert s1.state.endpoint_id == CAMP_EID and site.torn == [] and _cancels(world) == [], st   # nothing was torn down
    assert st.status == "draining" and st.block_state == "warm" and st.spend_stopped is False, st
    assert "disk I/O error" in st.notice and "NOT confirmed stopped" in st.notice, st.notice


async def test_c_a_single_agents_teardown_with_no_ledger_never_makes_one(world, site, monkeypatch):  # noqa: F811
    """Not a red-first test (80057b6 never read the ledger here): the pin that the new read keeps the no-ledger guard
    (#275 C3) — on a state dir no ledger can live on, a single agent's teardown answers as it always did."""
    from hpc_bridge import ledger

    there = os.path.join(os.environ["HPC_BRIDGE_STATE_DIR"], "ledger.sqlite3")
    assert not os.path.exists(there)
    monkeypatch.setattr(ledger, "fs_type", lambda p: "nfs")
    st = await server._teardown_endpoint(world.app)
    assert st.status == "down" and not st.jobs and len(site.torn) == 1, st
    assert not os.path.exists(there)


# ---- D. the guard: every list of the kinds covers them all -----------------------------------------------------------

def _answers(fn) -> set[str]:
    """The answers a call takes: its parameters but the context, the caller, the facility, and what is keyword-only (a stop's `t0`, a
    teardown's `act`: its own bookkeeping, never an answer)."""
    return {n for n, p in inspect.signature(fn).parameters.items()
            if p.kind is not inspect.Parameter.KEYWORD_ONLY} - {"app", "ctx", "agent", "facility"}


def _asks(st: EndpointStatus, given=()) -> list[str]:
    """The kinds a question asks about: the answers, of those not `given` yet, its words ask for — one question asks
    about every kind still live (the one ask, server._stop_question)."""
    words = st.notice or ""
    kinds = [k for k in KINDS if k not in given and (f'{k}="cancel"' in words or f"{k}=…" in words)]
    assert st.status == "needs_confirmation" and kinds, (kinds, st)
    return kinds


def _named(st: EndpointStatus, ids: dict[str, str]) -> set[str]:
    """The kinds an answer carries: in its own list — a campaign has none (EndpointStatus), so in its words."""
    lists = {"jobs": [j.job_id for j in st.jobs], "swarms": [s.swarm_id for s in st.swarms]}
    return {k for k, i in ids.items() if (i in lists[k] if k in lists else i in (st.notice or ""))}


async def _chain(call, answer: str) -> tuple[list[str], list[EndpointStatus], EndpointStatus | None]:
    """Answer each question as it comes, `answer` for every kind it asks about, until the call stops asking. (the
    kinds asked, the questions, the last answer)"""
    answers: dict[str, str] = {}
    asked: list[str] = []
    questions: list[EndpointStatus] = []
    for _ in range(len(KINDS) + 1):
        st = await call(**answers)
        if st is None or st.status != "needs_confirmation":
            return asked, questions, st
        kinds = _asks(st, answers)                           # an answer given is never asked for again
        asked += kinds
        questions.append(st)
        answers.update({k: answer for k in kinds})
    raise AssertionError(f"still asking after {asked}")


def test_d_the_stop_the_teardown_and_their_tools_take_one_answer_per_kind():
    """The tripwire: a new kind's answer added to one of these and not to the others (or not to KINDS, or to
    `_KIND_WORDS`, the one list the ask reads, in the tools' argument order) fails here. Each recorded endpoint's stop
    takes all but swarms: the cold stop settles those once, itself (`_cold_swarms`); the ask takes them all as one
    value."""
    assert _answers(server._stop_endpoint) == _answers(server._stop_once) == _answers(server.stop_endpoint) == set(KINDS)
    assert _answers(server._stop_endpoint_rest) == _answers(server._teardown_endpoint_rest) == set(KINDS) - {"swarms"}
    assert _answers(server._teardown_endpoint) == _answers(server._teardown_once) == set(KINDS)
    assert _answers(server.teardown_endpoint) == set(KINDS)
    order = [p for p in inspect.signature(server.stop_endpoint).parameters if p not in ("ctx", "facility")]
    assert list(server._KIND_WORDS) == order, order          # the words each kind is named by in a merged question
    assert order == [p for p in inspect.signature(server.teardown_endpoint).parameters if p not in ("ctx", "facility")]


@pytest.mark.parametrize("call", [server._stop_endpoint, server._teardown_endpoint])
@pytest.mark.parametrize("kind", KINDS)
async def test_d_either_call_takes_cancel_or_keep_for_each_kind_and_names_what_it_refuses(world, site, call, kind):  # noqa: F811
    native = _queued(world, world.app, state="RUNNING")
    st = await call(world.app, **{kind: "leave"})
    assert st.status == "needs_confirmation" and st.endpoint_id == CAMP_EID, st
    assert f"{kind} must be \"cancel\" or \"keep\", not 'leave'" in st.notice and "Nothing was done" in st.notice, st.notice
    assert world.sched.job(native)["state"] == "RUNNING" and site.torn == [] and world.login.commands == []


@pytest.mark.skipif(_BASH is None, reason="needs bash")
async def test_d_every_list_of_the_kinds_covers_them_all(world, monkeypatch):  # noqa: F811 - the fixture
    app = world.app
    c, _b = await _with_rows(world, 4)                       # a campaign, its envelope and a batch of its rows
    native = world.sched.add_job(state="PENDING", name=f"hpcb-{JID}")
    ids = {"swarms": _a_swarm(app, CAMP_EID), "campaigns": c.campaign_id,
           "jobs": _a_job(app, Ledger.open().campaign(c.campaign_id)["envelope_id"], native)}
    _swarm_ends(monkeypatch)

    async def torn(a):                                       # the login-node ops of the teardown (SSH): not here
        return EndpointStatus(status="down", block_state="cold", endpoint_id=CAMP_EID, notice="endpoint torn down")

    monkeypatch.setattr("hpc_bridge.stopping._teardown_endpoint_blocks", torn)
    covered: dict[str, set[str]] = {}
    # read only: the cold stop's asks — each recorded endpoint's (_stop_question, as the cold stop calls it: its swarms
    # settled by the cold stop itself) and its own of the swarms (`_cold_swarms`) — their merges, and reach's open work
    asked, questions, last = await _chain(
        lambda **kw: server._stop_question(app, "stop", kw, Agent(id="coord"), swarms=[]), "keep")
    assert last is None and len(questions) == 1, questions   # every kind of the endpoint, in one question
    own = server._cold_swarms(app, Agent(id="coord"))
    questions.append(server._swarm_question(app, own, "stop", Agent(id="coord")))
    covered["the cold stop's asks (_stop_question, _cold_swarms)"] = set(asked) | set(_asks(questions[-1]))
    covered["the cold stop's merged question (earlier.questions)"] = _named(earlier.questions(questions), ids)
    covered["the cold stop's merged answer (earlier.combined)"] = _named(earlier.combined(questions), ids)
    names, _total = reach.open_work(app)
    covered["reach's open work (reach.open_work)"] = {k for k, i in ids.items() if any(i in n for n in names)}
    # the bound stop, every kind kept; then the teardown, every kind it asks about cancelled
    asked, _q, last = await _chain(lambda **kw: server._stop_endpoint(app, **kw), "keep")
    assert last is not None and last.status == "draining", last
    covered["stop_endpoint"] = set(asked) | _named(last, ids)
    asked, _q, last = await _chain(lambda **kw: server._teardown_endpoint(app, **kw), "cancel")
    assert last is not None, last
    covered["teardown_endpoint (asks, or names)"] = set(asked) | _named(last, ids)
    assert covered == {site: set(KINDS) for site in covered}, covered


# ---- E. an agent that does just what each question says is never sent round in circles ------------------------------

_CALL = re.compile(r"\b(stop|teardown)_endpoint\(([^()]*)\)")


def _as_worded(notice: str, op: str) -> dict[str, str]:
    """What an agent that takes a question at its word sends next: the LAST call of `op` its words name, exactly, each
    `…` the user's "keep"."""
    calls = [args for o, args in _CALL.findall(notice) if o == op]
    assert calls, notice
    out: dict[str, str] = {}
    for part in filter(None, (p.strip() for p in calls[-1].split(","))):
        k, _, v = part.partition("=")
        out[k] = "keep" if v == "…" else v.strip('"')
    return out


async def _worded(call, op: str = "stop") -> tuple[list[dict[str, str]], EndpointStatus]:
    """(every call's answers, the last answer): at most one call per kind and the one that acts — an answer that is
    dropped is asked for again, and the agent goes round."""
    sent: list[dict[str, str]] = [{}]
    for _ in range(len(KINDS) + 1):
        st = await call(**sent[-1])
        if st.status != "needs_confirmation":
            return sent, st
        sent.append(_as_worded(st.notice or "", op))
    raise AssertionError(f"still asked after the calls {sent}: the words never named every answer at once")


@pytest.mark.skipif(_BASH is None, reason="needs bash")
async def test_e_a_bound_stop_with_one_of_each_kind_ends_for_an_agent_that_does_as_worded(world, monkeypatch):  # noqa: F811
    app = world.app
    c, _b = await _with_rows(world, 4)
    native = world.sched.add_job(state="PENDING", name=f"hpcb-{JID}")
    ids = {"swarms": _a_swarm(app, CAMP_EID), "campaigns": c.campaign_id,
           "jobs": _a_job(app, Ledger.open().campaign(c.campaign_id)["envelope_id"], native)}
    sent, last = await _worded(lambda **kw: server._stop_endpoint(app, **kw, agent=Agent(id="coord")))
    assert sent[-1] == {k: "keep" for k in KINDS}, sent      # every answer, in one call
    assert last.status == "draining" and _named(last, ids) == set(KINDS), last


@pytest.mark.slow
async def test_e_a_cold_stop_with_a_swarm_and_a_job_ends_for_an_agent_that_does_as_worded(world, node_jobs):  # noqa: F811
    block = await _block(world)                              # an earlier server's block
    native = _queued(world, world.app)
    w2 = _later(world)                                       # nothing bound
    _a_swarm(w2.app, CAMP_EID)
    sent, last = await _worded(lambda **kw: server._stop_endpoint(w2.app, **kw, agent=Agent(id="coord")))
    assert sent[-1] == {"swarms": "keep", "jobs": "keep"}, sent
    assert last.status == "draining" and last.spend_stopped is not True, last
    assert [x.swarm_id for x in last.swarms] == [SID] and [j.job_id for j in last.jobs] == [JID], last
    assert _cancels(w2) == [block] and w2.sched.job(native)["state"] == "PENDING", _cancels(w2)


async def _a_second_block(w):
    """The block of another server, on a second endpoint, that came after `w`'s and is gone too: (its world, the job)."""
    w2 = _later(w)
    w2.app.state.endpoint_id = OTHER_REC
    return w2, await _block(w2)


# ---- F. the branch's review, round 1 (each written failing first against 60b349d) ------------------------------------


async def test_f1_a_teardown_with_nothing_bound_names_the_callers_swarm_elsewhere_never_down(world, monkeypatch):  # noqa: F811
    world.app.state = EndpointState()
    sid = _a_swarm(world.app, OTHER_EID)
    ended = _swarm_ends(monkeypatch)
    st = await server._teardown_endpoint(world.app, agent=Agent(id="coord"))
    assert st.status == "draining" and st.spend_stopped is False and [x.swarm_id for x in st.swarms] == [sid], st
    assert f'cancel("{sid}")' in st.notice and 'stop_endpoint(swarms="cancel")' in st.notice, st.notice
    assert ended == [], ended                                # named, never ended unasked


@pytest.mark.slow
async def test_f1_a_teardown_with_nothing_bound_names_a_block_on_record_never_down(world, node_jobs):  # noqa: F811
    native = await _block(world)                             # an earlier server's block
    w2 = _later(world)
    before = len(w2.login.commands), len(w2.sched.calls())
    st = await server._teardown_endpoint(w2.app, agent=Agent(id="coord"))
    assert st.status == "draining" and st.spend_stopped is None, st
    assert f"block job {native}" in st.notice and CAMP_EID in st.notice and "stop_endpoint()" in st.notice, st.notice
    assert (len(w2.login.commands), len(w2.sched.calls())) == before     # nothing reached…
    assert len(_on_record(CAMP_EID)) == 1 and w2.sched.job(native)["state"] == "RUNNING"   # …nothing released


@pytest.mark.slow
async def test_f1_a_teardown_with_nothing_bound_sends_nobody_to_stop_a_running_servers_block(world, node_jobs):  # noqa: F811
    """stop_endpoint leaves another server's block alone while that server runs: the teardown had said it releases it."""
    native = await _block(world)
    w2 = _later(world, first_runs=True)
    st = await server._teardown_endpoint(w2.app, agent=Agent(id="coord"))
    assert st.status == "draining" and st.spend_stopped is None and st.block_job_id == native, st
    assert f"block job {native}" in st.notice and "another hpc-bridge session that is still running" in st.notice, st.notice
    assert "this teardown leaves" in st.notice and "earlier" not in st.notice, st.notice
    assert "releases what of ours" not in st.notice, st.notice


@pytest.mark.slow
@pytest.mark.parametrize("asked_by,call", [
    ("an older version", "a stop beside its session"), ("an older version", "a stop that does not reach it"),
    ("an older version", "a teardown"), ("a facility endpoint", "a stop beside its session"),
    ("a facility endpoint", "a stop that does not reach it")])
async def test_a_block_no_stop_here_can_end_is_never_said_to_end_by_one(
        asked_by, call, world, node_jobs, monkeypatch):  # noqa: F811
    """The endpoint started it (its record names no job of hpc-bridge's own), so a stop of this version sends nothing for
    it, now or later: what does end it is said instead."""
    native = await _block(world)
    with Ledger.open()._tx() as c:
        c.execute("update block set row = null, mep = ?", (int(asked_by == "a facility endpoint"),))
    w2 = _later(world, first_runs=call == "a stop beside its session")
    if call == "a stop that does not reach it":
        async def none(*_a, **_kw):
            raise RuntimeError("boom")

        monkeypatch.setattr(earlier, "_facility", none)
    end = server._teardown_endpoint if call == "a teardown" else server._stop_endpoint
    st = await end(w2.app, agent=Agent(id="coord"))
    assert (st.status, st.block_job_id) == ("draining", native) and st.spend_stopped is not True, st
    for wrong in ("then stop_endpoint, releases", "then call stop_endpoint here", "releases what of ours"):
        assert wrong not in st.notice, st.notice
    ends = "a block that it started normally ends with it, but nothing here can confirm that"
    assert (ends in st.notice) is (asked_by == "an older version"), st.notice
    assert asked_by == "an older version" or "no cancel channel" in st.notice, st.notice
    assert _cancels(w2) == [] and len(_on_record(CAMP_EID)) == 1 and w2.sched.job(native)["state"] == "RUNNING"


@pytest.mark.slow
async def test_f2_a_cold_stop_that_reaches_no_endpoint_still_asks_about_the_callers_swarm(world, node_jobs, monkeypatch):  # noqa: F811
    native = await _block(world)
    w2 = _later(world, first_runs=True)                      # the earlier server still runs: its block is held
    sid = _a_swarm(w2.app, OTHER_EID)
    ended = _swarm_ends(monkeypatch)
    me = Agent(id="coord")
    ask = await server._stop_endpoint(w2.app, agent=me)
    assert ask.status == "needs_confirmation" and [x.swarm_id for x in ask.swarms] == [sid] and ended == [], ask
    st = await server._stop_endpoint(w2.app, swarms="cancel", agent=me)
    assert ended == [sid] and f"Swarm(s) {sid} ended" in st.notice, (ended, st)
    assert st.status == "draining" and "another hpc-bridge session" in st.notice, st   # the held block, still named
    assert _cancels(w2) == [] and w2.sched.job(native)["state"] == "RUNNING"           # …and left alone


@pytest.mark.skipif(_BASH is None, reason="needs bash")
async def test_f3_a_teardown_whole_call_names_only_what_a_teardown_takes(world, site, monkeypatch):  # noqa: F811
    """An agent that picks "keep" wherever it is offered: the whole call the question names carries every answer a
    teardown takes, so its next call is its last."""
    app = world.app
    c, _b = await _with_rows(world, 4)                       # a campaign of this facility that can still bill
    site.start()
    _a_swarm(app, CAMP_EID)
    ended = _swarm_ends(monkeypatch)
    sent, last = await _worded(lambda **kw: server._teardown_endpoint(app, **kw, agent=Agent(id="coord")), "teardown")
    assert sent == [{}, {"campaigns": "keep", "swarms": "keep"}], sent
    assert last.status == "draining" and [x.swarm_id for x in last.swarms] == [SID] and ended == [], last
    _bills(site, last, c.campaign_id)


@pytest.mark.slow
async def test_f5_a_cold_stop_over_two_endpoints_settles_the_callers_swarm_once(world, node_jobs, monkeypatch):  # noqa: F811
    first = await _block(world)
    w2, second = await _a_second_block(world)
    w3 = _later(w2)
    sid = _a_swarm(w3.app, OTHER_EID)
    ended = _swarm_ends(monkeypatch)
    me = Agent(id="coord")
    kept = await server._stop_endpoint(w3.app, swarms="keep", agent=me)
    assert kept.notice.count(f"Kept running, as asked: swarm(s) {sid}") == 1, kept.notice
    assert sorted(_cancels(w3)) == sorted([first, second]) and _on_record() == [], (_cancels(w3), _on_record())
    st = await server._stop_endpoint(w3.app, swarms="cancel", agent=me)
    assert ended == [sid] and st.notice.count(f"Swarm(s) {sid} ended") == 1, (ended, st.notice)


@pytest.mark.slow
async def test_f5_a_cold_stop_whose_release_was_confirmed_never_says_it_was_not(world, node_jobs):  # noqa: F811
    """A job kept makes the answer `draining`, but the block's job WAS cancelled (its record closed): the answer never
    adds that the block on record is not confirmed stopped, nor the user's own scancel of it."""
    block = await _block(world)
    _queued(world, world.app)
    w2 = _later(world)
    st = await server._stop_endpoint(w2.app, jobs="keep", agent=Agent(id="coord"))
    assert st.status == "draining" and f"released {block}" in st.notice and _on_record(CAMP_EID) == [], st.notice
    assert "NOT confirmed stopped for the block on record" not in st.notice, st.notice
    assert f"scancel {block}" not in st.notice, st.notice
    assert "this stop reached that endpoint" in st.notice, st.notice


async def test_f6_a_teardown_says_which_envelopes_still_admit(world, site):  # noqa: F811
    s1 = world.app
    _queued(world, s1)
    here = Ledger.open().job(JID)["envelope_id"]
    led = Ledger.open()
    there = led.add_envelope("env-bbbbbbbbbbbb", facility="elsewhere-fac", account=None, unit="node-hours", cap=10.0,
                             deadline=time.time() + 86400, approved_by=s1.session_token, owner=ledger_session.owner_of(s1),
                             endpoint_id=OTHER_EID)
    _a_job(s1, there, "777", jid="job-feedfacefeed")
    st = await server._teardown_endpoint(s1, jobs="keep", agent=Agent(id="coord"))
    assert {j.job_id for j in st.jobs} == {JID, "job-feedfacefeed"}, st
    assert Ledger.open().envelope(there)["state"] == "open"           # another facility's: not this teardown's to close
    assert "the envelope admits nothing more" not in st.notice, st.notice
    assert f"{here} admits nothing more" in st.notice and f"{there} still admits" in st.notice, st.notice


@pytest.mark.slow
async def test_f7_the_cold_swarm_question_names_the_block_it_will_release(world, node_jobs):  # noqa: F811
    native = await _block(world)
    w2 = _later(world)
    _a_swarm(w2.app, CAMP_EID)
    ask = await server._stop_endpoint(w2.app, agent=Agent(id="coord"))
    assert ask.status == "needs_confirmation" and ask.block_job_id == native, ask
    assert ask.notice.startswith(
        f"No endpoint was bound in this session; hpc-bridge's record names block job {native}"), ask


async def test_f8_the_whole_call_is_in_the_tools_argument_order(world):  # noqa: F811
    _a_swarm(world.app, CAMP_EID)
    _queued(world, world.app)
    st = await server._stop_endpoint(world.app, swarms="keep", agent=Agent(id="coord"))
    assert 'stop_endpoint(jobs=…, swarms="keep")' in st.notice, st.notice


async def test_f9_a_teardown_claims_its_endpoint_before_it_awaits_the_jobs_read(world, site, monkeypatch):  # noqa: F811
    """`_teardown_endpoint_blocks` decides what is torn down in one locked step with no await before it: a read before
    the claim is a window in which a parallel connect_facility could retarget the teardown. With every answer in (the
    one ask asks nothing, and its read is the ledger's view, which awaits nothing), the claim is still first."""
    s1 = world.app
    _queued(world, s1)
    order: list[str] = []
    claim, read = server._teardown_endpoint_blocks, sched_jobs.billing_jobs

    async def claiming(app):
        order.append("claim")
        return await claim(app)

    async def reading(app, **kw):
        order.append("read")
        return await read(app, **kw)

    monkeypatch.setattr("hpc_bridge.stopping._teardown_endpoint_blocks", claiming)
    monkeypatch.setattr(sched_jobs, "billing_jobs", reading)
    st = await server._teardown_endpoint(s1, jobs="keep", agent=Agent(id="coord"))
    assert order and order[0] == "claim" and "read" in order, order
    assert [j.job_id for j in st.jobs] == [JID] and st.status == "draining", st


# ---- G. a campaign beside the session's block: the stop asks, and a keep never ends its blocks (PR #425's review) ------
#
# A stop with nothing bound gives a recorded endpoint the bound stop's question: asked first and nothing cancelled;
# kept, the session's own job alone is cancelled, the campaign is paused and its blocks run on, never `down`.

@pytest.mark.slow
async def test_g_a_cold_stop_asks_about_a_campaign_then_ends_the_block_and_keeps_the_campaigns(world, site, node_jobs):  # noqa: F811
    block = await _block(world)                              # an earlier server's block, and its campaign's beside it
    w2 = _later(world)                                       # nothing bound
    native = _by_hand(w2.app, site, "fakehpc")
    ask = await server._stop_endpoint(w2.app, agent=Agent(id="coord"))
    assert ask.status == "needs_confirmation" and CID in ask.notice and "campaigns=" in ask.notice, ask
    assert _cancels(w2) == [] and len(_on_record(CAMP_EID)) == 1 and "end" not in site.asked   # asked: nothing released
    kept = await server._stop_endpoint(w2.app, campaigns="keep", agent=Agent(id="coord"))
    assert _cancels(w2) == [block] and _on_record() == [], _cancels(w2)   # the block's own job, and no other
    assert w2.sched.job(native)["state"] == "RUNNING" and "end" not in site.asked, site.asked
    assert Ledger.open().campaign(CID)["state"] == "paused"               # …and nothing more is admitted
    assert kept.status == "draining" and kept.spend_stopped is False and kept.elsewhere == [], kept
    _named_once(kept, native, CID)


# ---- H. a campaign tied to no endpoint: its blocks are jobs of their own ----------------------------------------------

THEIRS = Agent(id="coord")


@pytest.fixture
def site(world, monkeypatch) -> JobSite:  # noqa: F811
    """Campaigns opened from here on run on jobs of their own; the login node's part of a teardown works, and
    `site.torn` is what could still bill of them as it began."""
    s = job_site(world, monkeypatch)
    s.torn = []
    s.fails = None

    async def teardown(eid, *, wipe_credentials=False):
        s.torn.append((eid, s.up()))
        if s.fails is not None:
            raise s.fails

    async def signed_in(_app, _fac):
        return None

    world.fac.teardown = teardown
    monkeypatch.setattr(stopping, "_login_gate", signed_in)
    monkeypatch.setattr(stopping, "JOBS_GONE_S", 0.3)
    monkeypatch.setattr(stopping, "JOBS_GONE_POLL_S", 0.05)
    return s


def _bills(site: JobSite, st: EndpointStatus, cid: str) -> None:
    """`st` names what of campaign `cid` can still bill, until when and what ends it, and is not `down`."""
    [native] = site.up(cid)
    assert st.status != "down" and st.spend_stopped is not True, st
    said = st.notice or ""
    assert cid in said and native in said and "at the latest" in said and f"cancel('{cid}', 'abort')" in said, said


def _by_hand(app, site: JobSite, facility: str) -> str:
    """An open campaign of `facility` tied to no endpoint, as the ledger holds one, its one block running. Returns that
    block's scheduler id."""
    led = ledger_session.ledger_of(app)
    env = led.add_envelope("env-ba9876543210", facility=facility, account=None, unit="node-hours", cap=10.0,
                           deadline=time.time() + 86400, approved_by=app.session_token,
                           owner=ledger_session.owner_of(app), endpoint_id="the-one-it-was-opened-on")
    whole = "job-fedcba987654"
    led.reserve_job(env, whole, session=app.session_token, worst_case=4.0, source="campaign", blocks=1, rate=4.0,
                    walltime_s=3600.0, deadline=time.time() + 7200)
    led.add_campaign(CID, facility=facility, endpoint_id="the-one-it-was-opened-on", scheduler="slurm",
                     session=app.session_token, owner=ledger_session.owner_of(app), uec={"kind": "jobs"}, uec_hash="h",
                     pool={"max_blocks": 1},
                     terms={}, task_walltime_s=60.0, walltime_s=3600.0, max_blocks=1, nodes=1, workers_per_node=None,
                     drain_period_s=60.0, max_idletime_s=120.0, deadline=time.time() + 3600, at_deadline="drain",
                     envelope_id=env, job_id=whole, block_request=7, backend="jobs", untied=True)
    led.reserve_block(CID, BLOCK, session=app.session_token, worst_case=1.0, deadline=time.time() + 7200)
    native = site.sched.add_job(state="RUNNING", name=f"hpcb-{BLOCK}")
    site.by[native] = CID
    led.move_job(BLOCK, only_from=("reserved",), state="running", native_id=native, scheduler="slurm")
    return native


def _jobs_site(tmp_path, monkeypatch) -> JobSite:
    """Jobs of their own on a scheduler with no campaign world around it."""
    from types import SimpleNamespace

    return job_site(SimpleNamespace(sched=FakeSched(tmp_path / "sched", user="u")), monkeypatch)


async def _opened_at(world, site: JobSite, facility: str) -> str:  # noqa: F811
    """A campaign opened at another facility, a block of it running; this server is back where it was."""
    app = world.app
    here, eid = app.machine, app.state.endpoint_id
    app.machine, app.state.endpoint_id = facility, OTHER_EID
    try:
        c, _b = await _with_rows(world, 4)
    finally:
        app.machine, app.state.endpoint_id = here, eid
    site.start()
    return c.campaign_id


def _named_once(st: EndpointStatus, native: str, cid: str) -> None:
    """The answer names the campaign's block once: until when it can bill, and what ends it."""
    said = st.notice or ""
    assert said.count(f"can still bill ({native})") == 1 and "at the latest" in said, said
    assert said.count(f"cancel('{cid}', 'abort')") == 1, said


async def test_h_a_teardown_asks_whether_an_untied_campaign_ends_and_keep_lets_it_finish(world, site):  # noqa: F811
    app = world.app
    c, b = await _with_rows(world, 4)
    site.start()
    ask = await server._teardown_endpoint(app)
    assert ask.status == "needs_confirmation" and c.campaign_id in ask.notice and site.torn == [], ask
    assert app.ledger.campaign(c.campaign_id)["state"] == "open" and "end" not in site.asked
    sent, st = await _worded(lambda **kw: server._teardown_endpoint(app, **kw), "teardown")
    assert sent[-1] == {"campaigns": "keep"}, sent
    assert st.status == "draining" and st.spend_stopped is False and st.jobs == [], st
    _bills(site, st, c.campaign_id)
    assert [eid for eid, _up in site.torn] == [CAMP_EID] and "end" not in site.asked, site.asked
    assert app.ledger.campaign(c.campaign_id)["state"] == "paused" and app.state.endpoint_id is None
    # what is out finishes, read over the exchange; nothing more is sent, and its blocks release themselves
    site.run()
    given, sends = len(site.given), site.asked.count("submit")
    out = await server._status(app, b.batch_id)
    assert (out.counts.done, out.counts.in_flight, out.counts.backlog) == (2, 0, 2), out
    assert (len(site.given), site.asked.count("submit")) == (given, sends)


async def test_h_a_teardown_that_cancels_an_untied_campaign_ends_its_blocks_first(world, site):  # noqa: F811
    c, _b = await _with_rows(world, 4)
    site.start()
    st = await server._teardown_endpoint(world.app, campaigns="cancel")
    assert site.torn == [(CAMP_EID, [])], "the endpoint went first, and a cancel rides its login channel"
    assert st.status == "down" and c.campaign_id in st.notice, st
    assert world.app.ledger.campaign(c.campaign_id)["state"] == "closed"


@pytest.mark.parametrize("wrong", ["deaf", "raises"])
async def test_h_nothing_is_torn_down_when_the_cancel_did_not_go(world, site, monkeypatch, wrong):  # noqa: F811
    c, _b = await _with_rows(world, 4)
    site.start()
    if wrong == "deaf":
        site.deaf = True
    else:
        async def broken(*_a, **_kw):
            raise RuntimeError("the login node hung up")

        monkeypatch.setattr("tests.support.job_pool.JobPool.end", broken)
    st = await server._teardown_endpoint(world.app, campaigns="cancel")
    assert st.status == "up" and st.spend_stopped is False and "TEARDOWN NOT DONE" in st.notice, st
    _bills(site, st, c.campaign_id)
    assert site.torn == [] and world.app.state.endpoint_id == CAMP_EID


async def test_h_a_cancel_that_went_and_is_not_confirmed_is_said_so(world, site):  # noqa: F811
    c, _b = await _with_rows(world, 4)
    site.start()
    site.slow = True
    st = await server._teardown_endpoint(world.app, campaigns="cancel")
    assert len(site.torn) == 1 and st.status == "draining", st
    _bills(site, st, c.campaign_id)


async def test_h_the_whole_call_keeps_an_answer_the_teardown_can_take(world, site):  # noqa: F811
    """campaigns="keep" given, a swarm still to answer for: the call it names carries both."""
    await _with_rows(world, 4)
    _a_swarm(world.app, CAMP_EID)
    st = await server._teardown_endpoint(world.app, campaigns="keep", agent=THEIRS)
    assert st.status == "needs_confirmation", st
    assert _as_worded(st.notice, "teardown") == {"campaigns": "keep", "swarms": "keep"}, st.notice


async def test_h_no_later_call_says_down_while_a_kept_campaign_can_bill(world, site):  # noqa: F811
    app = world.app
    c, _b = await _with_rows(world, 4)
    site.start()
    await server._teardown_endpoint(app, campaigns="keep")
    for call in (server._teardown_endpoint, server._stop_endpoint):
        st = await call(app)
        assert st.status == "draining" and st.spend_stopped is False, (call, st)
        _bills(site, st, c.campaign_id)
    # reached again by any endpoint of its facility, it is ended from there
    app.state.endpoint_id = OTHER_EID
    ask = await server._teardown_endpoint(app)
    assert ask.status == "needs_confirmation" and c.campaign_id in ask.notice, ask
    st = await server._teardown_endpoint(app, campaigns="cancel")
    assert st.status == "down" and site.torn[-1] == (OTHER_EID, []), st


async def test_h_a_teardown_still_running_names_what_bills_on_each_call(world, site, monkeypatch):  # noqa: F811
    import asyncio

    c, _b = await _with_rows(world, 4)
    site.start()
    go = asyncio.Event()

    async def slow(eid, *, wipe_credentials=False):
        await go.wait()

    world.fac.teardown = slow
    monkeypatch.setattr("hpc_bridge.config.teardown_wait_s", lambda: 0.05)
    for answers in ({"campaigns": "keep"}, {}):
        st = await server._teardown_endpoint(world.app, **answers)
        assert st.status == "tearing_down" and st.spend_stopped is False, st
        _bills(site, st, c.campaign_id)
    go.set()
    monkeypatch.setattr("hpc_bridge.config.teardown_wait_s", lambda: 5.0)
    st = await server._teardown_endpoint(world.app)
    assert st.status == "draining", st
    _bills(site, st, c.campaign_id)


async def test_h_a_teardown_that_fails_halfway_leaves_the_kept_campaign_within_reach(world, site):  # noqa: F811
    app = world.app
    c, _b = await _with_rows(world, 4)
    site.start()
    site.fails = RuntimeError("the login node hung up")
    st = await server._teardown_endpoint(app, campaigns="keep")
    assert st.status == "up" and "TEARDOWN FAILED" in st.notice and app.state.endpoint_id == CAMP_EID, st
    _bills(site, st, c.campaign_id)
    site.fails = None
    assert (await server._teardown_endpoint(app)).status == "needs_confirmation"   # it can still bill: asked again
    st = await server._teardown_endpoint(app, campaigns="cancel")
    assert st.status == "down" and site.torn[-1] == (CAMP_EID, []), st


async def test_h_a_rebind_while_the_cancel_runs_tears_nothing_down(world, site, monkeypatch):  # noqa: F811
    from tests.support.job_pool import JobPool

    app = world.app
    c, _b = await _with_rows(world, 4)
    site.start()
    end = JobPool.end

    async def moved(self, app_, rec):
        out = await end(self, app_, rec)
        app.state.endpoint_id = OTHER_EID
        return out

    monkeypatch.setattr(JobPool, "end", moved)
    st = await server._teardown_endpoint(app, campaigns="cancel")
    assert "TEARDOWN NOT DONE" in st.notice and c.campaign_id in st.notice, st
    assert st.status != "down" and site.torn == [] and app.state.endpoint_id == OTHER_EID


@pytest.mark.parametrize("answer", [None, "keep"])
async def test_h_a_campaign_opened_while_it_acts_is_not_ended_unasked(world, site, monkeypatch, answer):  # noqa: F811
    """No answer was given for it: nothing is torn down. "keep" was: it is kept as the others are."""
    app = world.app
    if answer:
        await _with_rows(world, 4)
    native = world.sched.add_job(state="RUNNING", name=f"hpcb-{JID}")
    _a_job(app, _an_envelope(app, CAMP_EID), native)
    late = {}
    cancel = stopping._teardown_cancel

    async def meanwhile(a, act):
        out = await cancel(a, act)
        late["c"], _b = await _with_rows(world, 4)
        return out

    monkeypatch.setattr(stopping, "_teardown_cancel", meanwhile)
    st = await server._teardown_endpoint(app, jobs="cancel", campaigns=answer)
    cid = late["c"].campaign_id
    assert app.ledger.campaign(cid)["state"] == ("paused" if answer else "open") and site.up(cid)
    if answer:
        assert st.status == "draining" and len(site.torn) == 1, st
    else:
        assert "TEARDOWN NOT DONE" in st.notice and site.torn == [] and st.status == "up", st
    _bills(site, st, cid)


async def test_h_a_detach_is_never_down_beside_one_nothing_there_can_end(world, site, monkeypatch):  # noqa: F811
    """The endpoint bound has no login channel (a facility endpoint's): it is not asked about there, and named."""
    c, _b = await _with_rows(world, 4)
    site.start()
    monkeypatch.setattr(world.fac, "supported_shapes", ("compute",), raising=False)
    monkeypatch.setattr(world.fac, "can_cancel_blocks", False, raising=False)
    for call in (server._stop_endpoint, server._teardown_endpoint):
        st = await call(world.app)
        assert st.status == "draining" and st.spend_stopped is False, (call, st)
        _bills(site, st, c.campaign_id)
    assert "end" not in site.asked


@pytest.mark.slow
@pytest.mark.parametrize("answer", ["keep", "cancel"])
async def test_h_a_stop_releases_its_block_and_only_cancel_ends_an_untied_campaigns(world, site, node_jobs, answer):  # noqa: F811
    own = await _block(world)                                # the session's own block, confirmed and up
    c, _b = await _with_rows(world, 4)
    site.start()
    [block] = site.up()
    st = await server._stop_endpoint(world.app, campaigns=answer)
    assert world.sched.job(own)["state"] == "CANCELLED", (st.status, st.notice)
    if answer == "keep":
        assert world.sched.job(block)["state"] == "RUNNING" and "end" not in site.asked
        assert world.app.ledger.campaign(c.campaign_id)["state"] == "paused" and st.status == "draining", st
        _bills(site, st, c.campaign_id)
    else:
        assert site.up() == [] and world.app.ledger.campaign(c.campaign_id)["state"] == "closed", st
        assert st.status == "down" and st.spend_stopped is not False, st


async def test_h_a_cancel_of_our_jobs_never_ends_a_campaigns_blocks(world, site):  # noqa: F811
    """jobs="cancel" is about Jobs-mode jobs: a campaign's blocks are none of them, though each is a job of its own."""
    app = world.app
    c, _b = await _with_rows(world, 4)
    site.start()
    [block] = site.up()
    native = world.sched.add_job(state="RUNNING", name=f"hpcb-{JID}")
    _a_job(app, _an_envelope(app, CAMP_EID), native)
    st = await server._teardown_endpoint(app, jobs="cancel", campaigns="keep")
    assert world.sched.job(native)["state"] == "CANCELLED" and world.sched.job(block)["state"] == "RUNNING"
    assert "end" not in site.asked and st.status == "draining" and st.jobs == [], st
    _bills(site, st, c.campaign_id)


@pytest.mark.slow
async def test_h_a_cold_stop_over_two_endpoints_ends_their_facilitys_untied_campaign_once(world, site, node_jobs):  # noqa: F811
    first = await _block(world)
    w2, second = await _a_second_block(world)
    w3 = _later(w2)
    _by_hand(w3.app, site, "fakehpc")
    ask = await server._stop_endpoint(w3.app, agent=THEIRS)
    assert ask.status == "needs_confirmation" and CID in ask.notice and site.asked == [], ask
    st = await server._stop_endpoint(w3.app, campaigns="cancel", agent=THEIRS)
    assert site.up() == [] and site.asked.count("end") == 1 and CID in st.notice, (site.asked, st)
    assert Ledger.open().campaign(CID)["state"] == "closed" and st.status == "down", st
    assert sorted(_cancels(w3)) == sorted([first, second]), _cancels(w3)


async def test_h_an_answer_given_beside_a_ledger_that_cannot_be_read_is_never_down(world, site, monkeypatch):  # noqa: F811
    from hpc_bridge import work_queue
    from hpc_bridge.ledger import LedgerBusy

    def busy(_app):
        raise LedgerBusy("another process holds it")

    assert work_queue.beside_untied(world.app, EndpointStatus(
        status="down", block_state="cold", spend_stopped=True)).status == "down"
    monkeypatch.setattr(live_work, "read", busy)
    st = work_queue.beside_untied(world.app, EndpointStatus(status="down", block_state="cold", spend_stopped=True))
    assert st.status == "draining" and st.spend_stopped is None and "status()" in st.notice, st


async def test_h_a_block_read_again_meanwhile_is_still_named_once(world, site):  # noqa: F811
    """A later reading of a running block moves the latest it can bill to: the answer that has named it stands."""
    from hpc_bridge import work_queue

    app = world.app
    c, _b = await _with_rows(world, 4)
    site.start()
    st = await server._stop_endpoint(app, campaigns="keep")
    [row] = app.ledger.campaign_blocks(c.campaign_id, states=JOB_LIVE)
    _named_once(st, row["native_id"], c.campaign_id)
    before = governance.ran_out_at(row)
    app.ledger.update_job(row["id"], metered_at=time.time() + 5, live_seen_at=time.time() + 5)
    assert governance.ran_out_at(app.ledger.job(row["id"])) > before + 1
    _named_once(work_queue.beside_untied(app, st, "stop", {"fakehpc"}), row["native_id"], c.campaign_id)


# ---- another facility's: named and counted, never this one's to say (#368's rule for Jobs-mode jobs) ----

@pytest.mark.parametrize("call", [server._stop_endpoint, server._teardown_endpoint])
async def test_h_another_facilitys_campaign_never_keeps_this_one_from_down(world, site, call):  # noqa: F811
    """`down` for the facility asked about, though a teardown has cleared the binding by then; the other's campaign,
    of which nothing is connected here, is named once, with until when it can bill and what ends it."""
    from hpc_bridge import display

    alone = await call(_new_app(world).app)
    world = _new_app(world)
    site.w = world
    cid = await _opened_at(world, site, THERE)
    [native] = site.up(cid)
    st = await call(world.app)
    assert (st.status, st.spend_stopped) == (alone.status, alone.spend_stopped) and st.status == "down", (st, alone)
    _named_once(st, native, cid)
    assert f"connect_facility to {THERE}" in st.notice and "for fakehpc alone" in st.notice, st.notice
    assert [(e.facility, e.campaigns, e.block_state) for e in st.elsewhere] == [(THERE, [cid], "cold")], st.elsewhere
    assert "connect_facility" in st.elsewhere[0].stop and f"cancel('{cid}', 'abort')" in st.elsewhere[0].stop
    assert site.up(cid) == [native] and "end" not in site.asked and world.app.ledger.campaign(cid)["state"] == "open"
    tool = "stop_endpoint" if call is server._stop_endpoint else "teardown_endpoint"
    line = display.headline(st, display.Call(tool, facility="fakehpc"))
    assert f"{THERE} still up" in line and "spend stopped ·" not in line, line


async def test_h_a_campaign_here_holds_the_answer_whatever_is_at_another_facility(world, site):  # noqa: F811
    there = await _opened_at(world, site, THERE)
    here, _b = await _with_rows(world, 4)
    site.start()
    for call in (server._stop_endpoint, server._teardown_endpoint):
        assert (ask := await call(world.app)).status == "needs_confirmation" and there not in ask.notice, ask
        st = await call(world.app, campaigns="keep")
        assert st.status == "draining" and st.spend_stopped is False, (call, st)
        _named_once(st, site.up(here.campaign_id)[0], here.campaign_id)
        _named_once(st, site.up(there)[0], there)
        assert [e.campaigns for e in st.elsewhere] == [[there]], st.elsewhere


async def test_h_a_teardown_that_outlives_its_call_is_down_beside_another_facilitys(world, site, monkeypatch):  # noqa: F811
    """What the later call is about is the endpoint whose teardown it awaits, whatever is bound by then."""
    import asyncio

    cid = await _opened_at(world, site, THERE)
    go = asyncio.Event()

    async def slow(eid, *, wipe_credentials=False):
        await go.wait()

    world.fac.teardown = slow
    monkeypatch.setattr("hpc_bridge.config.teardown_wait_s", lambda: 0.05)
    st = await server._teardown_endpoint(world.app)
    assert st.status == "tearing_down", st
    _named_once(st, site.up(cid)[0], cid)
    go.set()
    await asyncio.sleep(0.2)
    assert world.app.state.endpoint_id is None
    monkeypatch.setattr("hpc_bridge.config.teardown_wait_s", lambda: 5.0)
    st = await server._teardown_endpoint(world.app)
    assert st.status == "down" and st.spend_stopped is not False, st
    _named_once(st, site.up(cid)[0], cid)


@pytest.mark.parametrize("call", [server._stop_endpoint, server._teardown_endpoint])
async def test_h_with_nothing_bound_a_campaign_at_any_facility_holds_the_answer(world, site, call):  # noqa: F811
    """As it holds with a Jobs-mode job there (`sched_jobs.stop_without_channel`): no facility was asked about."""
    cid = await _opened_at(world, site, THERE)
    world.app.state.endpoint_id = None
    st = await call(world.app)
    assert st.status == "draining" and st.spend_stopped is False, st
    _named_once(st, site.up(cid)[0], cid)


@pytest.mark.slow
async def test_h_a_cold_stop_over_a_recorded_endpoint_is_down_beside_another_facilitys(world, site, node_jobs):  # noqa: F811
    """Its records say which facility it is about: as with a Jobs-mode job elsewhere, which each one's stop names."""
    block = await _block(world)
    w2 = _later(world)
    native = _by_hand(w2.app, site, THERE)
    st = await server._stop_endpoint(w2.app)
    assert st.status == "down" and st.spend_stopped is True and _cancels(w2) == [block], st
    _named_once(st, native, CID)
    assert [(e.facility, e.campaigns) for e in st.elsewhere] == [(THERE, [CID])], st.elsewhere
    assert "for fakehpc alone" in st.notice, st.notice


def _two_routes():
    """A session on two personal routes, "anvil" and "delta", each with an endpoint of its own."""
    from tests.support.sessions import _facilities

    session, bound = _facilities("anvil", "delta")
    for context in bound.values():
        context.facility.scheduler = "slurm"
        assert serves(session.app.on(context))
    return session, bound


@pytest.mark.parametrize("tool", ["stop_endpoint", "teardown_endpoint"])
async def test_h_a_connected_facilitys_campaign_is_named_with_the_rest_it_has_up(monkeypatch, tmp_path, node_jobs, tool):  # noqa: F811
    """The session is connected to both: named once, in `elsewhere`, as all that facility has up is."""
    session, bound = _two_routes()
    _scripted_login(monkeypatch)
    for context in bound.values():
        context.shapes.clear()
    alone = await getattr(session.call(facility="anvil"), tool)()
    bound["anvil"].state.endpoint_id = "ep-anvil"
    native = _by_hand(session.app, _jobs_site(tmp_path, monkeypatch), "delta")
    st = await getattr(session.call(facility="anvil"), tool)()
    assert (st.status, st.spend_stopped) == (alone.status, alone.spend_stopped) and st.status == "down", (st, alone)
    assert [(e.facility, e.campaigns) for e in st.elsewhere] == [("delta", [CID])], st.elsewhere
    _named_once(st, native, CID)
    # asked of delta itself, it holds the answer
    st = await getattr(session.call(facility="delta"), tool)(campaigns="keep")
    assert st.status == "draining" and st.spend_stopped is False and st.elsewhere == [], st
    _named_once(st, native, CID)


async def test_h_facilities_connected_and_not_are_all_named_beside_the_answer(monkeypatch, tmp_path, node_jobs):  # noqa: F811
    """One the session is connected to with a block up, and one only the ledger knows with a campaign's."""
    session, bound = _two_routes()
    _scripted_login(monkeypatch)
    bound["anvil"].shapes.clear()
    native = _by_hand(session.app, _jobs_site(tmp_path, monkeypatch), THERE)
    st = await session.call(facility="anvil").stop_endpoint()
    assert st.status == "down", st
    assert sorted((e.facility, e.block_state, tuple(e.campaigns)) for e in st.elsewhere) == [
        ("delta", "provisioning", ()), (THERE, "cold", (CID,))], st.elsewhere
    _named_once(st, native, CID)


async def test_h_with_nothing_bound_a_connected_facilitys_campaign_is_named_once(monkeypatch, tmp_path):
    from tests.support.sessions import _facilities

    session, bound = _facilities("anvil", "delta")
    _scripted_login(monkeypatch)
    for context in bound.values():
        context.shapes.clear()
        context.state.endpoint_id = None
    native = _by_hand(session.app, _jobs_site(tmp_path, monkeypatch), "delta")
    for tool in ("stop_endpoint", "teardown_endpoint"):
        st = await getattr(session.call(facility="anvil"), tool)()
        assert st.status == "draining" and st.spend_stopped is False, (tool, st)
        assert [(e.facility, e.campaigns) for e in st.elsewhere] == [("delta", [CID])], st.elsewhere
        _named_once(st, native, CID)


@pytest.mark.parametrize("bound", [True, False])
async def test_h_a_campaigns_block_is_named_under_its_campaign_and_never_as_a_job(world, site, bound):  # noqa: F811
    """A row of the ledger as a Jobs-mode job is: in no list of those, at this facility or at another."""
    app = world.app
    there = await _opened_at(world, site, THERE)
    here, _b = await _with_rows(world, 4)
    site.start()
    ids = {site.up(c)[0]: c for c in (here.campaign_id, there)}
    if not bound:
        app.state.endpoint_id = None
    for kw in ({}, {"blocks": True}, {"fresh": False}):
        assert await sched_jobs.billing_jobs(app, **kw) == [], kw
    for call in (server._stop_endpoint, server._teardown_endpoint):
        for answer in (None, "keep"):
            st = await call(app, campaigns=answer)
            assert st.jobs == st.jobs_elsewhere == [] and "Jobs-mode" not in (st.notice or ""), (call, answer, st)
            assert "jobs=" not in (st.notice or ""), st.notice
            if st.status != "needs_confirmation":
                for native, cid in ids.items():
                    _named_once(st, native, cid)
            else:
                assert bound and answer is None, st


# ---- I. the same calls in any order, against what the scheduler runs ---------------------------------------------------

class _AnyOrder:
    """Random calls on campaigns, whose blocks are jobs of their own. What can bill is read off the fake scheduler, never
    off the ledger, and each answer is held against it."""

    eids = (CAMP_EID, OTHER_EID)
    facilities = ("fakehpc", "elsewhere")
    rate = RATE                        # what a block costs an hour
    aborts = 1                         # how many calls an abort takes at most, with nothing wrong
    pool: dict | None = None           # the pool of a campaign (None: tests/test_campaign_phase3a.py's)

    def __init__(self, w, site: JobSite | NodeSite, seed: int) -> None:
        import random

        self.w, self.site, self.r = w, site, random.Random(seed)
        self.own: list[str] = []       # the campaigns
        self.batches: list[str] = []
        self.log: list[str] = []

    @property
    def app(self):
        return self.w.app

    def states(self) -> dict[str, str]:
        return {c: self.app.ledger.campaign(c)["state"] for c in self.own}

    def live(self, ids: list[str]) -> list[str]:
        return [c for c in ids if self.states()[c] != "closed"]

    # -- the calls --

    async def open(self) -> None:
        if self.app.state.endpoint_id is None or len(self.live(self.own)) > 2:
            return
        c = (await _opened(self.app, self.pool, envelope={"deadline_hours": 24, "cap": 100_000})).campaign
        self.own.append(c.campaign_id)
        await self.rows(c.campaign_id)

    async def rows(self, cid: str | None = None) -> None:
        ids = [cid] if cid else [c for c, s in self.states().items() if s == "open"]
        if ids and self.app.state.endpoint_id is not None:
            b = await _rows(self.app, self.r.choice(ids), self.r.randint(1, 6))
            if b.batch_id:
                self.batches.append(b.batch_id)

    async def look(self) -> None:
        if self.batches:
            await server._status(self.app, self.r.choice(self.batches))
        await server._status(self.app, None, active_only=True)

    async def tick(self) -> None:
        await governance.tick(self.app)

    async def resume(self) -> None:
        if (ids := [c for c, s in self.states().items() if s == "paused"]) and self.app.state.endpoint_id is not None:
            await server._open_campaign(self.app, campaign_id=self.r.choice(ids), confirm_spend=True)

    async def expire(self) -> None:
        """A campaign's deadline passes; where what is out then comes back, it closes with its blocks still up."""
        if ids := self.live(self.own):
            self.app.ledger.update_campaign(self.r.choice(ids), deadline=time.time() - 1)
            if self.r.random() < 0.7:
                self.site.start()
                await self.work()
                for b in self.batches:
                    await server._status(self.app, b)

    async def cancel(self, cid: str | None = None, mode: str | None = None) -> None:
        if not (ids := [cid] if cid else self.own):
            return
        cid, mode = self.r.choice(ids), mode or self.r.choice(["drain", "abort", "abort"])
        others = {c: self.site.up(c) for c in self.own if c != cid}
        out = await server._cancel(self.app, cid, mode)
        self.log.append(f"  -> {out.status} {out.notice}")
        assert out.status != "down" or not self.site.up(cid), out
        assert others == {c: self.site.up(c) for c in others}, "another campaign's blocks"

    async def work(self, n: int | None = None) -> None:
        """The nodes run what waits (`n`: that many chunks)."""
        self.site.run(n)

    async def machine(self) -> None:
        if self.r.random() < 0.5:
            self.site.start()
        if self.r.random() < 0.6:
            await self.work(self.r.randint(1, 4))
        if self.r.random() < 0.3 and self.own:
            self.site.idle(self.r.choice(self.own))

    async def relisted(self) -> None:
        """A block of a closed campaign turns out to be running after all: a later reading lists it again."""
        closed = [c for c, s in self.states().items() if s == "closed" and c in self.own]
        if rows := [j for c in closed for j in self.app.ledger.campaign_blocks(c, states=("done",)) if j["native_id"]]:
            row = self.r.choice(rows)
            self.site.sched.set(row["native_id"], state="RUNNING")
            self.app.ledger.update_job(row["id"], state="running", ended_at=None)

    def wrong(self, often: float) -> None:
        """What goes wrong from here on: each fault with this chance."""
        for name in ("deaf", "slow", "unread", "lost_submit"):
            setattr(self.site, name, self.r.random() < often)
        self.site.fails = RuntimeError("the login node hung up") if self.r.random() < often else None
        if on := self.faults():
            self.log.append(f"   wrong: {' '.join(on)}")

    def faults(self) -> list[str]:
        return [k for k in ("deaf", "slow", "unread", "lost_submit", "fails") if getattr(self.site, k)]

    async def reconnect(self) -> None:
        self.app.state.endpoint_id = self.r.choice([self.eids[0], *self.eids, None])
        self.app.machine = self.r.choice([self.facilities[0]] * 2 + list(self.facilities))

    async def restart(self) -> None:
        self.w = self.site.w = self.another_server()

    def another_server(self):
        return _new_app(self.w)

    async def stop(self, answer: str | None = None) -> None:
        await self.ended(server._stop_endpoint, answer)

    async def teardown(self, answer: str | None = None) -> None:
        await self.ended(server._teardown_endpoint, answer)

    async def ended(self, call, answer: str | None) -> EndpointStatus:
        """A stop or a teardown, with this answer about the campaigns."""
        app, site = self.app, self.site
        states, up, torn, ends = self.states(), site.up(), len(site.torn), site.asked.count("end")
        eid, here = app.state.endpoint_id, app.machine   # (no endpoint: no login channel either)
        facility = {c: app.ledger.campaign(c)["facility"] for c in self.own}
        own = [c for c in self.own if eid and facility[c] == here
               and (states[c] != "closed" or site.up(c))]
        idle = self.not_started(own) if call is server._teardown_endpoint and answer == "keep" else set()
        st = await call(app, campaigns=answer)
        self.log.append(f"  -> {st.status} {st.spend_stopped} {self.states()}")
        took = len(site.torn) > torn
        # what can still bill at the facility this was about, or anywhere with nothing bound, is never said to be over;
        # what bills at another alone never keeps this one's answer from `down`
        if [c for c in self.own if site.up(c) and (eid is None or facility[c] == here)]:
            assert st.status != "down" and st.spend_stopped is not True, st
        elif eid and not own and not self.faults():
            assert st.status == "down" and st.spend_stopped is not False, st
        if st.status == "needs_confirmation":
            assert (self.states(), site.up(), took) == (states, up, False), "a question changed something"
            return st
        named = [j for ids in re.findall(r"can still bill \(([^)]*)\)", st.notice or "") for j in ids.split(", ")]
        for c in self.own:   # …and all of it is named, once, wherever it is, with what ends it
            rows = app.ledger.campaign_blocks(c, states=JOB_LIVE) if site.up(c) else []   # (each by its job, once known)
            assert all(named.count(j["native_id"] or j["id"]) == 1 for j in rows), st.notice
            assert not rows or f"cancel('{c}', 'abort')" in st.notice, (c, st)
        if idle:   # nothing would run on these once the endpoint is gone; what runs goes on
            left = set(site.up())
            assert set(up) - idle <= left <= set(up), "a block that runs was ended unasked"
            assert not took or self.faults() or not left & idle, "a block nothing will run on is still in the queue"
        elif answer != "cancel":
            assert (site.up(), site.asked.count("end")) == (up, ends), "a campaign was ended unasked"
        if call is server._teardown_endpoint:
            assert answer is not None or not own, (answer, st)
            if took:
                left = [j for c in own for j in site.up(c)]
                assert answer != "cancel" or site.slow or not left, "the endpoint went, and the cancel had not"
                assert app.state.endpoint_id is None or site.fails is not None
        else:
            assert answer is not None or not own, (answer, st)
        if answer == "keep":
            assert all(self.states()[c] != "open" for c in own), self.states()
        return st

    def not_started(self, camps: list[str]) -> set[str]:
        """The blocks a teardown that keeps these campaigns cancels: none, of the stand-in pool."""
        return set()

    # -- the run --

    async def run(self, n: int) -> None:
        steps = ([(self.open, ())] * 4 + [(self.machine, ())] * 5 + [(self.look, ())] * 3
                 + [(f, ()) for f in (self.rows, self.cancel, self.resume, self.expire, self.reconnect)] * 2
                 + [(f, ()) for f in (self.relisted, self.tick, self.restart)]
                 + [(f, (a,)) for f in (self.stop, self.teardown) for a in (None, "keep", "cancel")])
        await self.open()
        assert self.site.sent or self.site.up(), "no row went out of a campaign just opened: the run would show nothing"
        for _ in range(n):
            step, given = self.r.choice(steps)
            self.log.append(f"{step.__name__} {given}")
            self.wrong(self.r.choice([0.0, 0.0, 0.25]))
            await step(*given)
            self.holds()
        await self.settles()

    def holds(self) -> None:
        """After every step: no row went out twice, and each job that can bill has a row that says so."""
        assert not [k for k, n in self.site.sent.items() if n > 1], self.site.sent
        for c in self.own:
            live = self.app.ledger.campaign_blocks(c, states=JOB_LIVE)
            assert len(live) >= len(self.site.up(c)), (c, live)

    async def settles(self) -> None:
        """Everything put right and its facility reached: `aborts` calls each end them, and the figures are the jobs'."""
        self.log.append("settles")
        self.wrong(0.0)
        self.app.state.endpoint_id = self.eids[0]
        for c in self.own:
            self.app.machine = self.app.ledger.campaign(c)["facility"]
            for _ in range(self.aborts):
                await self.cancel(c, "abort")
                if self.states()[c] == "closed":
                    break
        assert not self.site.up(), self.site.up()
        jobs = self.site.sched.jobs()
        for c in self.own:
            camp = self.app.ledger.campaign(c)
            sp = governance.campaign_spend(self.app.ledger, camp)
            cost = sum(self.rate * float(jobs[j]["elapsed"]) / 3600 for j, cid in self.site.by.items() if cid == c)
            assert camp["state"] == "closed" and sp.held == pytest.approx(sp.spent), (camp["state"], sp)
            assert sp.spent == pytest.approx(cost), (c, sp, cost)
        st = await self.ended(server._teardown_endpoint, "cancel")
        assert st.status == "down", st


@pytest.mark.slow
@pytest.mark.parametrize("seed", range(int(os.environ.get("SIM_FROM", "0")), int(os.environ.get("SIM_TO", "8"))))
async def test_i_no_order_of_calls_says_down_while_a_block_can_bill(world, site, monkeypatch, seed):  # noqa: F811
    monkeypatch.setattr(work_queue, "REST_EVERY_S", 0.0)               # each look asks the pool again
    sim = _AnyOrder(world, site, seed)
    try:
        await sim.run(18)
    except Exception as exc:
        raise AssertionError(f"seed {seed}: {type(exc).__name__}: {exc}\n" + "\n".join(sim.log)) from exc


NODE_POOL = {"max_blocks": 2, "walltime": "01:00:00", "task_walltime_s": 60, "partition": "capacity",
             "whole_node": True, "workers_per_node": 2}


class _AnyOrderOnNodes(_AnyOrder):
    """The same calls with the blocks as they really run (tests/support/node_pool.py)."""

    eids = (NODE_EID, OTHER_EID)
    facilities = ("aurora-small", "elsewhere")
    aborts = 5                         # (what its rows left on the disk is read once its blocks are gone)
    pool = NODE_POOL

    def another_server(self):
        w = another_server(slurm_world, self.w)
        w.app.facility.teardown, w.app.facility.takes_pools = self.w.app.facility.teardown, True
        return w

    async def open(self) -> None:
        if self.site.unread:           # none is opened while what is up already cannot be metered
            return
        await super().open()
        await self.work()              # its first block is submitted a pass after its first rows are given

    def not_started(self, camps: list[str]) -> set[str]:
        """Those the scheduler still holds in its queue."""
        jobs = self.site.sched.jobs()
        return {j for c in camps for j in self.site.up(c) if jobs[j]["state"] == "PENDING"}

    async def work(self, n: int | None = None) -> None:
        for _ in range(4):
            for c in self.live(self.own):
                await work_queue.tick(self.app, c)
            self.site.reap()
            self.site.ex.tick()
            await asyncio.sleep(0.05)


@pytest.mark.slow
@pytest.mark.parametrize("seed", range(int(os.environ.get("SIM_FROM", "0")), int(os.environ.get("SIM_TO", "8"))))
async def test_i_the_same_of_blocks_as_they_really_run(tmp_path, monkeypatch, seed):
    w = slurm_world(tmp_path)
    quick(monkeypatch, w.clock)
    site = NodeSite(w)

    async def teardown(eid, *, wipe_credentials=False):
        site.torn.append((eid, site.up()))
        if site.fails is not None:
            raise site.fails

    async def signed_in(_app, _fac):
        return None

    w.app.facility.teardown, w.app.facility.takes_pools = teardown, True
    monkeypatch.setattr(stopping, "_login_gate", signed_in)
    monkeypatch.setattr(stopping, "JOBS_GONE_S", 1.0)
    monkeypatch.setattr(stopping, "JOBS_GONE_POLL_S", 0.05)
    sim = _AnyOrderOnNodes(w, site, seed)
    try:
        await sim.run(18)
    except Exception as exc:
        raise AssertionError(f"seed {seed}: {type(exc).__name__}: {exc}\n" + "\n".join(sim.log)) from exc
    finally:
        for node in site.ex.nodes.values():
            kill(node)
