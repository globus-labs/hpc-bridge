"""The kinds of billing work a stop and a teardown reckon with — jobs, handoffs, campaigns and swarms — and the places
that list them (the modelling review, slice M4, 2026-12-06: its table of where the list is written, and its spikes B
and C). Each test here was written failing first against 80057b6.

B. A stop with nothing bound (the cold stop, hpc_bridge.earlier) dropped the swarms answer. Its call to each recorded
   endpoint's stop passed jobs=, handoffs= and campaigns= but not swarms= (nor the caller, so the caller's own swarm was
   named as another session's). Its read-only ask never asked about a swarm, and its merges kept each endpoint's jobs
   and handoffs but not its swarms. A swarm on a recorded endpoint was asked about forever: swarms="cancel" never
   reached it.
B2. With nothing bound and nothing on record, the caller's own swarm on another endpoint was never looked at: `down`
   while its job billed (the slice's verify, VB2). The swarm question now also names its coordinator's cancel("swm-…").
C. A teardown never looked at Jobs-mode jobs (submit_job's). It answered `down` while one billed on, never named it, and
   left its envelope admitting. Now it names each (`jobs`, `spend_stopped` False), is never `down` while one bills —
   the stop's own rule — and closes admission as a stop does. It takes no `jobs=`: a teardown never ends a job (asking
   `jobs=` as the stop does is the user's open decision).
D. The guard: every place that lists the kinds covers all four, so the next kind cannot be dropped silently.
   Deliberately not pinned here (each needs a decision, not a fix): status() lists no handoff, status(id) and
   cancel(id) take no `hoff-` id (reach's note now says so), and EndpointStatus has no `campaigns` list (a campaign is
   named in the words).
E. An agent that does just what each question says (the verify, VP): each kind's question named only its own answer
   and answers are not kept between calls, so it was asked the others again, round and round. A question that comes
   back once some answers were given now names the whole call, those answers filled in.
"""
from __future__ import annotations

import inspect
import re
import shutil
import time

import pytest

from hpc_bridge import batch, earlier, handoff, meter, reach, server, swarm_sched
from hpc_bridge import jobs as jobmode
from hpc_bridge.agents import Agent
from hpc_bridge.ledger import EnvelopeClosed, Ledger, LedgerError
from hpc_bridge.models import EndpointStatus, ShellOutcome
from tests.test_campaign_phase3a import EID as CAMP_EID
from tests.test_campaign_phase3a import _with_rows, world  # noqa: F401 - `world` is the fixture
from tests.test_restart_block_record import EID, _open, _server, _session_1, _Slurm
from tests.test_server import _none, _scripted_login

KINDS = ("swarms", "handoffs", "campaigns", "jobs")   # in the order the bound stop asks about them
SID = "swm-0123456789ab"
HID = "hoff-0123456789ab"
JID = "job-0123456789ab"
CONSUMER_UEP = "9d8c7b6a-5f4e-4d3c-8b2a-1f0e9d8c7b6a"
OTHER_EID = "0f1e2d3c-4b5a-4968-8776-655443322110"      # an endpoint no stop here is bound to, nor has on record
_BASH = shutil.which("bash")


# ---- one of each kind, as the ledger and the state dir hold it ------------------------------------------------------

def _a_swarm(app, eid: str, *, coordinator: str = "coord", sid: str = SID) -> str:
    """A swarm whose job can still bill on endpoint `eid`, as the ledger holds an open one."""
    led = batch.ledger_of(app)
    led.ask_swarm(sid, facility="mine", endpoint_id=eid, root_id=None, coordinator=coordinator,
                  identity="user@example.org", terms={"coordinator": coordinator, "deadline_hours": 2},
                  digest="d", owner=batch.owner_of(app))
    led.update_swarm(sid, state="open", job_id="job-5eed5eed5eed", opened_at=time.time())
    return sid


def _swarm_ends(monkeypatch) -> list[str]:
    """The swarm's qdel, the one seam (no swarm world here): the swarm closes once its job is said gone. Returns the
    ids it ended, once per call that ended one."""
    ended: list[str] = []

    async def end_job(app, sid, why):
        ended.append(sid)
        Ledger.open().update_swarm(sid, state="closed", closed_at=time.time())
        return ""

    monkeypatch.setattr(swarm_sched, "end_job", end_job)
    return ended


def _a_handoff(eid: str) -> str:
    """An exported, unexpired handoff of endpoint `eid` (export_handoff's record on disk)."""
    now = time.time()
    rec = handoff.HandoffRecord(
        handoff_id=HID, created_at=handoff._iso(now), expires_at=handoff._iso(now + 4 * 3600),
        hpc_bridge_version="test",
        facility=handoff.HandoffFacility(id="fakehpc", system="fakehpc", scheduler="slurm", access="ssh"),
        endpoint=handoff.HandoffEndpoint(manager_id=eid, kind="hpc_bridge_ssh", uep_id_seen=CONSUMER_UEP),
        user_endpoint_config={"partition": "main", "max_blocks": 1, "hpcb_block": 4343},
        template=handoff.HandoffTemplate(), worker=handoff.HandoffWorker(), client_requirements=handoff.HandoffClient(),
        terms=handoff.HandoffTerms(), validation=handoff.HandoffValidation(ok=True), release=handoff.HandoffRelease())
    handoff._write(rec)
    return HID


def _an_envelope(app, eid: str) -> str:
    led = batch.ledger_of(app)
    return led.add_envelope("env-0123456789ab", facility=jobmode.facility_key(app), account=None, unit="node-hours",
                            cap=10.0, deadline=time.time() + 86400, approved_by=app.session_token,
                            owner=batch.owner_of(app), endpoint_id=eid)


def _a_job(app, envelope_id: str, native: str) -> str:
    """A submit_job job of ours in `envelope_id`, as the ledger holds one once submitted (queued as `native`)."""
    led = batch.ledger_of(app)
    led.reserve_job(envelope_id, JID, session=app.session_token, worst_case=4.0, partition="main",
                    source="submit_job", walltime_s=3600.0, rate=4.0,
                    deadline=(led.envelope(envelope_id) or {}).get("deadline"))
    led.update_job(JID, native_id=native, state="queued")
    return JID


def _login(monkeypatch, releases=("released 40\n",)) -> list[str]:
    """The login channel (server._run_shell) of the restart world: the meter's read comes back unread, so the ledger's
    view of a job stands; a release answers the next of `releases` (then `released none`); a pilot probe, nothing
    listed. Returns every command sent."""
    queue, sent = list(releases), []

    async def run(a, command, session_id="default", shape="compute"):
        sent.append(command)
        if meter.END_MARK in command or "HPCB_ERR" in command:   # the meter's read, a pilot probe: nothing read
            return ShellOutcome(phase="complete", exit_code=0, stdout="", block_state="warm")
        out = queue.pop(0) if queue else "released none\n"
        return ShellOutcome(phase="complete", exit_code=0, stdout=out, block_state="warm")

    monkeypatch.setattr(server, "_run_shell", run)
    return sent


def _meter_reads(sent: list[str]) -> int:
    return sum(1 for c in sent if meter.END_MARK in c)


# ---- B. the cold stop and swarms -------------------------------------------------------------------------------------

async def test_b_a_cold_stop_asks_about_a_swarm_once_and_its_cancel_ends_it_once(monkeypatch):
    fac = _Slurm()
    await _session_1(monkeypatch, fac)                       # an earlier server's block on EID (job 40)
    s2 = _server(monkeypatch, fac, bound=False)              # nothing bound: the stop is its first call
    log = _scripted_login(monkeypatch, releases=["released 40\n"])
    sid = _a_swarm(s2, EID)
    ended = _swarm_ends(monkeypatch)
    me = Agent(id="coord")                                   # the swarm's own coordinator stops
    ask = await server._stop_endpoint(s2, agent=me)
    assert ask.status == "needs_confirmation" and [s.swarm_id for s in ask.swarms] == [sid], ask
    assert sid in ask.notice and 'swarms="cancel"' in ask.notice, ask.notice
    assert "another hpc-bridge session's" not in ask.notice, ask.notice   # the caller's own, said as such
    assert log == [] and ended == [] and len(_open(EID)) == 1             # a question changes nothing
    st = await server._stop_endpoint(s2, swarms="cancel", agent=me)       # the answer the question asks for
    assert ended == [sid], ended                             # it reached the recorded endpoint's stop, once
    assert st.status == "down" and st.spend_stopped is True, st
    assert [s.swarm_id for s in st.swarms] == [sid] and f"Swarm(s) {sid} ended" in st.notice, st
    assert _open() == []                                     # the earlier block released with it
    again = await server._stop_endpoint(_server(monkeypatch, fac, bound=False), agent=me)
    assert again.status == "down" and not again.swarms and ended == [sid], again   # never asked again


async def test_b_the_cold_stop_hands_every_answer_and_the_caller_to_each_recorded_endpoint(monkeypatch):
    """The guard for the cold stop's call (and its ask): whatever answers a stop with nothing bound is given, the stop
    of each recorded endpoint gets every one of them, and the caller."""
    fac = _Slurm()
    await _session_1(monkeypatch, fac)
    s2 = _server(monkeypatch, fac, bound=False)
    _scripted_login(monkeypatch, releases=["released 40\n"])
    seen: list[tuple[str, dict]] = []
    for name in ("_stop_once", "_stop_question"):         # the cold stop's call of each endpoint's stop, and its ask
        real = getattr(server, name)

        async def spy(app, *a, _real=real, _name=name, **kw):
            if app is not s2:                                # a scratch context: a recorded endpoint's
                seen.append((_name, dict(inspect.signature(_real).bind(app, *a, **kw).arguments)))
            return await _real(app, *a, **kw)

        monkeypatch.setattr(server, name, spy)
    answers = {k: "keep" for k in KINDS}
    me = Agent(id="coord")
    st = await server._stop_endpoint(s2, **answers, agent=me)
    assert st.status == "down", st
    for name in ("_stop_question", "_stop_once"):
        calls = [args for n, args in seen if n == name]
        assert calls, (name, seen)
        for args in calls:
            assert {k: args.get(k) for k in KINDS} == answers and args.get("agent") == me, (name, args)


# ---- B2. the caller's own swarm on another endpoint, with nothing bound ----------------------------------------------

async def test_b2_nothing_bound_nor_recorded_the_callers_swarm_elsewhere_is_asked_about_never_down(monkeypatch):
    """The verify of the slice (VB2): with nothing bound and nothing on record, the caller's own swarm on another
    endpoint was never looked at — the answer was `down` ("no endpoint was up") while its job billed."""
    s = _server(monkeypatch, _Slurm(), bound=False)          # a fresh server: nothing bound, no block on record
    sent = _login(monkeypatch)
    sid = _a_swarm(s, OTHER_EID)
    ended = _swarm_ends(monkeypatch)
    me = Agent(id="coord")
    ask = await server._stop_endpoint(s, agent=me)
    assert ask.status == "needs_confirmation" and [x.swarm_id for x in ask.swarms] == [sid], ask
    assert 'swarms="cancel"' in ask.notice and f'cancel("{sid}")' in ask.notice, ask.notice
    assert sent == [] and ended == [], (sent, ended)         # a question changes nothing
    kept = await server._stop_endpoint(s, swarms="keep", agent=me)
    assert kept.status == "draining" and kept.spend_stopped is not True and [x.swarm_id for x in kept.swarms] == [sid]
    assert ended == [] and f"Kept running, as asked: swarm(s) {sid}" in kept.notice, kept.notice
    done = await server._stop_endpoint(s, swarms="cancel", agent=me)
    assert ended == [sid] and done.status == "down", (ended, done)    # its job gone: nothing of ours bills
    assert f"Swarm(s) {sid} ended" in done.notice, done.notice


async def test_b2_with_a_block_on_record_the_callers_swarm_elsewhere_is_asked_before_any_release(monkeypatch):
    fac = _Slurm()
    await _session_1(monkeypatch, fac)                       # an earlier server's block on EID (job 40)
    s2 = _server(monkeypatch, fac, bound=False)
    log = _scripted_login(monkeypatch, releases=["released 40\n"])
    sid = _a_swarm(s2, OTHER_EID)
    ended = _swarm_ends(monkeypatch)
    me = Agent(id="coord")
    ask = await server._stop_endpoint(s2, agent=me)
    assert ask.status == "needs_confirmation" and [x.swarm_id for x in ask.swarms] == [sid], ask
    assert log == [] and ended == [] and len(_open(EID)) == 1             # asked before the release: nothing changed
    st = await server._stop_endpoint(s2, swarms="cancel", agent=me)
    assert ended == [sid] and st.status == "down" and st.spend_stopped is True and _open() == [], (ended, st)


async def test_the_swarm_question_names_its_coordinators_own_cancel_and_only_its(monkeypatch):
    """cancel("swm-…") ends a swarm too, but only its coordinator's (swarm_nodes.cancel_swarm): the question names it
    for the caller's own swarm, never for another session's."""
    fac = _Slurm()
    s1, _n = await _session_1(monkeypatch, fac)
    mine = _a_swarm(s1, EID)
    theirs = _a_swarm(s1, EID, coordinator="someone-else", sid="swm-feedfacefeed")
    ask = await server._stop_endpoint(s1, agent=Agent(id="coord"))
    assert {x.swarm_id for x in ask.swarms} == {mine, theirs}, ask
    assert f'cancel("{mine}")' in ask.notice and f'cancel("{theirs}")' not in ask.notice, ask.notice


# ---- C. a teardown and Jobs-mode jobs --------------------------------------------------------------------------------

async def test_c_a_teardown_with_a_live_job_names_it_is_never_down_and_closes_its_envelope(monkeypatch):
    fac = _Slurm()
    s1, _n = await _session_1(monkeypatch, fac)
    env = _an_envelope(s1, EID)
    jid = _a_job(s1, env, "4242")
    monkeypatch.setattr(server, "_teardown_preauth_gate", lambda *a, **k: _none())
    _login(monkeypatch)
    st = await server._teardown_endpoint(s1)
    assert s1.state.endpoint_id is None and "torn down" in st.notice, st   # the teardown itself went through
    assert st.status == "draining" and st.spend_stopped is False, st      # a job still bills: never down
    assert [j.job_id for j in st.jobs] == [jid] and jid in st.notice and "4242" in st.notice, st
    assert f"cancel('{jid}', 'abort')" in st.notice and "connect_facility" in st.notice, st.notice
    led = Ledger.open()
    assert led.job(jid)["state"] == "queued"                 # a teardown never ends a job
    assert led.envelope(env)["state"] == "draining"          # nothing more is admitted, as after a stop
    with pytest.raises(EnvelopeClosed):
        led.reserve_job(env, "job-feedfacefeed", session=s1.session_token, worst_case=1.0, partition="main")
    again = await server._teardown_endpoint(s1)              # nothing bound now: it still names the job
    assert again.status == "draining" and [j.job_id for j in again.jobs] == [jid], again


async def test_c_a_teardown_under_way_names_the_job_on_every_call_and_reads_no_meter_meanwhile(monkeypatch):
    import asyncio

    ops = asyncio.Event()

    class _Slow(_Slurm):
        async def teardown(self, eid, *, wipe_credentials=False):
            await ops.wait()                                 # the login-node ops (gce stop + delete) take a while
            return {"stopped": True, "deleted": True, "credentials_wiped": True}

    fac = _Slow()
    s1, _n = await _session_1(monkeypatch, fac)
    jid = _a_job(s1, _an_envelope(s1, EID), "4242")
    monkeypatch.setattr(server, "_teardown_preauth_gate", lambda *a, **k: _none())
    monkeypatch.setenv("HPC_BRIDGE_TEARDOWN_WAIT_S", "0.05")
    sent = _login(monkeypatch)
    first = await server._teardown_endpoint(s1)
    assert first.status == "tearing_down" and [j.job_id for j in first.jobs] == [jid], first
    assert first.spend_stopped is False and _meter_reads(sent) == 1, (first, sent)   # read while the channel was up
    second = await server._teardown_endpoint(s1)             # the ops still run: they own the login channel
    assert second.status == "tearing_down" and [j.job_id for j in second.jobs] == [jid], second
    assert _meter_reads(sent) == 1, sent                     # the ledger's view, no meter read meanwhile
    ops.set()
    monkeypatch.delenv("HPC_BRIDGE_TEARDOWN_WAIT_S")
    done = await server._teardown_endpoint(s1)
    assert done.status == "draining" and done.spend_stopped is False and done.jobs, done


async def test_c_a_teardown_whose_jobs_cannot_be_read_is_never_down(monkeypatch):
    fac = _Slurm()
    s1, _n = await _session_1(monkeypatch, fac)
    monkeypatch.setattr(server, "_teardown_preauth_gate", lambda *a, **k: _none())
    _login(monkeypatch)

    async def unreadable(app, **kw):
        raise LedgerError("database is locked")

    monkeypatch.setattr(jobmode, "billing_jobs", unreadable)
    st = await server._teardown_endpoint(s1)
    assert s1.state.endpoint_id is None, st
    assert st.status == "draining" and st.spend_stopped is None, st
    assert "database is locked" in st.notice and "NOT confirmed stopped" in st.notice, st.notice


async def test_c_a_teardown_whose_ledger_is_there_but_will_not_open_is_never_down(monkeypatch):
    """"The ledger could not be read" is not "there is no ledger" (the verify's caution): a server that has not opened
    the ledger yet, whose open fails, never takes that for no jobs — a job of its ledger may still bill."""
    fac = _Slurm()
    s1, _n = await _session_1(monkeypatch, fac)
    _a_job(s1, _an_envelope(s1, EID), "4242")
    s1.ledger = None                                          # not opened by this server yet
    monkeypatch.setattr(server, "_teardown_preauth_gate", lambda *a, **k: _none())
    _login(monkeypatch)

    def will_not_open(cls, state_dir=None):
        raise LedgerError("disk I/O error")

    monkeypatch.setattr(Ledger, "open", classmethod(will_not_open))
    st = await server._teardown_endpoint(s1)
    assert s1.state.endpoint_id is None, st                   # the teardown itself went through
    assert st.status == "draining" and st.spend_stopped is None, st
    assert "disk I/O error" in st.notice and "NOT confirmed stopped" in st.notice, st.notice


async def test_c_a_single_agents_teardown_with_no_ledger_never_makes_one(monkeypatch, tmp_path):
    """Not a red-first test (80057b6 never read the ledger here): the pin that the new read keeps the no-ledger guard
    (#275 C3) — on a state dir no ledger can live on, a single agent's teardown answers as it always did."""
    import os

    from hpc_bridge import ledger

    fac = _Slurm()
    s1, _n = await _session_1(monkeypatch, fac)
    s1.ledger = None
    os.remove(os.path.join(os.environ["HPC_BRIDGE_STATE_DIR"], "ledger.sqlite3"))
    monkeypatch.setattr(ledger, "fs_type", lambda p: "nfs")
    monkeypatch.setattr(server, "_teardown_preauth_gate", lambda *a, **k: _none())
    _login(monkeypatch)
    st = await server._teardown_endpoint(s1)
    assert st.status == "down" and not st.jobs, st
    assert not os.path.exists(os.path.join(os.environ["HPC_BRIDGE_STATE_DIR"], "ledger.sqlite3"))


# ---- reach's note: what status and cancel take ------------------------------------------------------------------------

def test_reachs_note_says_a_handoff_ends_through_the_stop_never_by_its_id(world):  # noqa: F811 - the fixture
    world.app.reach = False
    hid = _a_handoff(CAMP_EID)
    note = reach.open_work_note(world.app)
    assert hid in note and "A handoff takes no id there" in note and 'handoffs="cancel"' in note, note


# ---- D. the guard: every list of the kinds covers all four -----------------------------------------------------------

def _answers(fn) -> set[str]:
    return set(inspect.signature(fn).parameters) - {"app", "ctx", "agent"}


def _asks(st: EndpointStatus, given=()) -> str:
    """The kind a question asks about: the one answer, of those not `given` yet, its words ask for."""
    words = st.notice or ""
    kinds = [k for k in KINDS if k not in given and (f'{k}="cancel"' in words or f"{k}=…" in words)]
    assert st.status == "needs_confirmation" and len(kinds) == 1, (kinds, st)
    return kinds[0]


def _named(st: EndpointStatus, ids: dict[str, str]) -> set[str]:
    """The kinds an answer carries: in its own list — a campaign has none (EndpointStatus), so in its words."""
    lists = {"jobs": [j.job_id for j in st.jobs], "handoffs": [h.handoff_id for h in st.handoffs],
             "swarms": [s.swarm_id for s in st.swarms]}
    return {k for k, i in ids.items() if (i in lists[k] if k in lists else i in (st.notice or ""))}


async def _chain(call, answer: str) -> tuple[list[str], list[EndpointStatus], EndpointStatus | None]:
    """Answer each question as it comes, `answer` for its kind, until the call stops asking. (the kinds asked, the
    questions, the last answer)"""
    answers: dict[str, str] = {}
    asked: list[str] = []
    questions: list[EndpointStatus] = []
    for _ in range(len(KINDS) + 1):
        st = await call(**answers)
        if st is None or st.status != "needs_confirmation":
            return asked, questions, st
        kind = _asks(st, answers)                            # an answer given is never asked for again
        asked.append(kind)
        questions.append(st)
        answers[kind] = answer
    raise AssertionError(f"still asking after {asked}")


def test_d_the_stop_its_ask_and_the_tool_take_one_answer_per_kind_and_the_teardown_all_but_jobs():
    """The tripwire: a new kind's answer added to one of these and not to the others (or not to KINDS) fails here."""
    assert _answers(server._stop_endpoint) == _answers(server._stop_once) == _answers(server._stop_question) == set(KINDS)
    assert _answers(server.stop_endpoint) == set(KINDS)
    assert _answers(server._teardown_endpoint) == _answers(server.teardown_endpoint) == set(KINDS) - {"jobs"}


@pytest.mark.skipif(_BASH is None, reason="needs bash")
async def test_d_every_list_of_the_kinds_covers_all_four(world, monkeypatch):  # noqa: F811 - the fixture
    app = world.app
    c, _b = await _with_rows(world, 4)                       # a campaign, its envelope and a batch of its rows
    native = world.sched.add_job(state="PENDING", name=f"hpcb-{JID}")
    ids = {"swarms": _a_swarm(app, CAMP_EID), "handoffs": _a_handoff(CAMP_EID), "campaigns": c.campaign_id,
           "jobs": _a_job(app, Ledger.open().campaign(c.campaign_id)["envelope_id"], native)}
    _swarm_ends(monkeypatch)

    async def torn(a):                                       # the login-node ops of the teardown (SSH): not here
        return EndpointStatus(status="down", block_state="cold", endpoint_id=CAMP_EID, notice="endpoint torn down")

    monkeypatch.setattr(server, "_teardown_endpoint_blocks", torn)
    covered: dict[str, set[str]] = {}
    # read only: the cold stop's ask (as it asks each recorded endpoint), its merges, and reach's open work
    asked, questions, last = await _chain(   # as the cold stop calls it: jobs and handoffs by position
        lambda **kw: server._stop_question(app, kw.pop("jobs", None), kw.pop("handoffs", None), **kw), "keep")
    assert last is None
    covered["the cold stop's ask (_stop_question)"] = set(asked)
    covered["the cold stop's merged question (earlier._questions)"] = _named(earlier._questions(questions), ids)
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
    ids = {"swarms": _a_swarm(app, CAMP_EID), "handoffs": _a_handoff(CAMP_EID), "campaigns": c.campaign_id,
           "jobs": _a_job(app, Ledger.open().campaign(c.campaign_id)["envelope_id"], native)}
    sent, last = await _worded(lambda **kw: server._stop_endpoint(app, **kw, agent=Agent(id="coord")))
    assert sent[-1] == {k: "keep" for k in KINDS}, sent      # every answer, in one call
    assert last.status == "draining" and _named(last, ids) == set(KINDS), last


async def test_e_a_cold_stop_with_a_swarm_and_a_job_ends_for_an_agent_that_does_as_worded(monkeypatch):
    fac = _Slurm()
    s1, _n = await _session_1(monkeypatch, fac)              # an earlier server's block on EID
    _a_job(s1, _an_envelope(s1, EID), "4242")
    s2 = _server(monkeypatch, fac, bound=False)              # nothing bound
    _a_swarm(s2, EID)
    _login(monkeypatch)
    sent, last = await _worded(lambda **kw: server._stop_endpoint(s2, **kw, agent=Agent(id="coord")))
    assert sent[-1] == {"swarms": "keep", "jobs": "keep"}, sent
    assert last.status == "draining" and last.spend_stopped is not True, last
    assert [x.swarm_id for x in last.swarms] == [SID] and [j.job_id for j in last.jobs] == [JID], last
