"""The facilities a session is bound to (hpc_bridge.facility_manager), the view a call takes of one of them
(context.AppCtx), and what calls on two facilities at once must never share."""
from __future__ import annotations

import asyncio
import contextvars
import os
import shutil
import subprocess
import time
import uuid
from types import SimpleNamespace

import pytest
from mcp.server.fastmcp import FastMCP

from hpc_bridge import (
    batch,
    binding,
    config,
    connect,
    core,
    display,
    earlier,
    login_gate,
    sched_channel,
    server,
    swarm_nodes,
)
from hpc_bridge.agents import Agent
from hpc_bridge.context import AppCtx, PendingPreauth, ask_preauth, preauths
from hpc_bridge.core import Core
from hpc_bridge.facility.base import EndpointHandle, ssh_of
from hpc_bridge.facility.mep import MEPFacility
from hpc_bridge.facility.remote import SshTarget
from hpc_bridge.facility_manager import FacilityContext, FacilityManager, UnknownFacility
from hpc_bridge.models import BatchStatus, ConnectFacilityResult, EnvelopeRequest
from hpc_bridge.profile import Profile
from hpc_bridge.warmth import _shape_runtime
from tests.fake_sched import FakeSched
from tests.fakes import FakeCatalog, FakeFacility, fake_entry, fake_mep_entry
from tests.support.runners import _FakeRunner, _Res
from tests.support.sessions import _Ctx, _facilities, _scripted_login, _unbound_app
from tests.swarm_world import EID, pbs_world
from tests.test_batch_phase2a import _app as _sched_app
from tests.test_restart_block_record_r1 import _rec
from tests.test_swarm_phase2 import _fake_globus
from tests.test_swarm_phase3 import _open
from tests.test_swarm_phase3_r5 import UUID, _collect_held


def _app(machine: str = "a") -> AppCtx:
    return AppCtx(facility=FakeFacility(), profile=Profile(), machine=machine)


def _bind(app: AppCtx, machine: str, *, default: bool = False) -> FacilityContext:
    return app.facility_manager.bind(FacilityContext(facility=FakeFacility(), machine=machine), default=default)


# ---- the manager and the view ----------------------------------------------------------------------------------------

def test_a_facility_is_kept_by_its_key_and_the_last_bound_is_the_default():
    app = _app("a")
    a = app.here
    b = _bind(app, "b", default=True)
    assert app.facility_manager.facilities == {"a": a, "b": b}
    assert app.facility_manager.default is b and app.here is b
    assert app.facility_manager.contexts == (a, b)


def test_a_manager_with_nothing_bound_has_no_default():
    with pytest.raises(RuntimeError):
        _ = FacilityManager().default


def test_a_view_on_one_facility_stays_there_when_the_default_moves():
    app = _app("a")
    call = app.for_call()
    b = _bind(app, "b", default=True)
    assert call.machine == "a" and app.machine == "b"
    call.compute_choice["partition"] = "debug"
    assert not b.compute_choice and call.on(b).machine == "b"


def test_views_share_the_session_and_not_the_facility():
    app = _app("a")
    b = app.on(_bind(app, "b"))
    b.ledger = "the ledger"
    b.worker_user = "someone"
    assert app.ledger == "the ledger" and app.worker_user is None
    assert app.lock is not b.lock and app.calls_in_flight is not b.calls_in_flight


# ---- one-time logins: by conversation and facility -------------------------------------------------------------------

def _target(host: str) -> SshTarget:
    return SshTarget(host=host, user="u", control_dir="/tmp/cm")


async def test_a_code_goes_to_the_facility_it_is_named_for(monkeypatch):
    app = _app()
    opened: list[str] = []
    monkeypatch.setattr("hpc_bridge.preauth.open_master_with_code",
                        lambda target, code, *, state_dir: (opened.append(target.host), (True, "opened"))[1])
    ask_preauth(app, "a", _target("login.a"), "connect_facility('a')")
    ask_preauth(app, "b", _target("login.b"), "connect_facility('b')")
    unsaid = await core._complete_preauth(app, "123456")
    assert unsaid.phase == "failed" and unsaid.waiting == ["a", "b"] and not opened
    assert (await core._complete_preauth(app, "123456", "b")).phase == "opened" and opened == ["login.b"]
    assert list(preauths(app)) == ["a"]
    # one left: it needs no name
    assert (await core._complete_preauth(app, "123456")).phase == "opened" and opened == ["login.b", "login.a"]


async def test_a_conversations_one_time_login_is_not_anothers():
    app = _app()
    one, two = app.for_call("root:one"), app.for_call("root:two")
    ask_preauth(one, "a", _target("login.a"), "connect_facility('a')")
    assert (await core._complete_preauth(two, "123456")).waiting == [] and list(preauths(one)) == ["a"]
    assert app.pending_preauth == {("root:one", "a"): PendingPreauth(_target("login.a"), "connect_facility('a')")}


# ---- what a landed login and the optional consent say ----------------------------------------------------------------

def test_a_landed_login_is_said_by_the_call_that_waited_for_it():
    app = _app()
    waited, other = app.for_call(), app.for_call()
    waited.call.login_landed = "Globus login landed. "
    assert login_gate.take_landed(other) == ""
    assert login_gate.take_landed(waited.on(_bind(app, "b"))) and login_gate.take_landed(waited) == ""


def test_the_consents_ask_waits_on_the_facility_that_asked_it():
    app = _app("a")
    b = app.on(_bind(app, "b"))
    app.exchange_note = "No steward for this work"
    assert login_gate.take_consent_note(b) == ""
    assert login_gate.take_consent_note(app) and login_gate.take_consent_note(app) == ""


# ---- the SSH side of a facility that has none ------------------------------------------------------------------------

def test_retargeting_a_facility_with_no_ssh_side_does_nothing():
    target = _target("login.a")
    ssh_of(MEPFacility.from_entry(fake_mep_entry())).retarget(target)
    ssh_of(SimpleNamespace(cli=None)).retarget(target)
    cli = SimpleNamespace(target=None)
    ssh_of(SimpleNamespace(cli=cli)).retarget(target)
    assert cli.target is target


# ---- two calls at once, on two facilities ----------------------------------------------------------------------------
# What a single moving binding could not do: each call runs under its own facility's lock and guard, and says only its
# own facility's things.

class _Machine(FakeFacility):
    """A machine of the registry: its own endpoint is `ep-<name>`. `meet`: its bring-up waits until as many others are
    under way; `denied`: its login node refuses the login with these words."""

    def __init__(self, name: str, *, meet: asyncio.Barrier | None = None, denied: str = "") -> None:
        super().__init__()
        self.name, self.workers, self.meet, self.denied = name, 1, meet, denied
        self.cli = SimpleNamespace(target=_target(f"login.{name}"))

    async def provision(self, profile):
        if self.meet is not None:
            await asyncio.wait_for(self.meet.wait(), 10)
        if self.denied:
            raise RuntimeError(f"remote whoami failed: {self.denied}")
        return EndpointHandle(endpoint_id=f"ep-{self.name}", name=self.name, reused=False)


def _registry(monkeypatch, **kw) -> Core:
    """A session with nothing connected, and a registry of `anvil` and `delta` (`_Machine`, each built with `kw`)."""
    entries = [fake_entry(id="anvil", facility_key="purdue"), fake_entry(id="delta", facility_key="ncsa")]
    for entry in entries:
        entry.allocation = None
    monkeypatch.setattr(binding, "make_catalog", lambda: FakeCatalog(entries))
    monkeypatch.setattr(binding, "_facility_from_entry", lambda entry, **_kw: _Machine(entry.id, **kw))
    app = _unbound_app()
    app.runner_factory = lambda eid, user_endpoint_config=None, **_kw: _FakeRunner(eid, _Res(0, f"{eid}\n", ""))
    return Core(app)


async def test_two_first_connects_at_once_each_bind_their_own_facility(monkeypatch):
    session = _registry(monkeypatch, meet=asyncio.Barrier(2))   # neither comes up before both are coming up
    one, two = Agent("one"), Agent("two")
    manager = session.app.facility_manager
    async with manager.default.lock:   # a call made with nothing connected holds both off, until each has its own
        connects = asyncio.gather(session.call(one).connect_facility("anvil"),
                                  session.call(two).connect_facility("delta"))
        async with asyncio.timeout(5):
            while set(manager.facilities) != {"anvil", "delta"}:
                await asyncio.sleep(0.01)
    first, second = await connects
    assert (first.phase, second.phase) == ("needs_account", "needs_account"), (first.notice, second.notice)
    bound = manager.facilities
    assert {key: c.state.endpoint_id for key, c in bound.items()} == {"anvil": "ep-anvil", "delta": "ep-delta"}
    assert not any(c.calls_in_flight for c in bound.values())
    # …and each conversation's calls that name none go where it connected
    ran = await asyncio.gather(session.call(one).run_shell("hostname", shape="login"),
                               session.call(two).run_shell("hostname", shape="login"))
    assert [out.stdout for out in ran] == ["ep-anvil\n", "ep-delta\n"]


async def test_a_first_connect_that_binds_nothing_leaves_the_session_with_no_facility(monkeypatch):
    session = _registry(monkeypatch)

    async def refused(app, *_a, **_kw):
        assert app.here.key == "anvil"            # its own at once: another first connect gets one of its own
        return ConnectFacilityResult(phase="failed", facility="anvil")

    monkeypatch.setattr(connect, "_bind", refused)
    assert (await session.call().connect_facility("anvil")).phase == "failed"
    (only,) = session.app.facility_manager.contexts
    assert only.implicit and only.machine is None and only.bound_entry is None


async def test_two_logins_that_want_a_code_at_once_ask_for_their_own(monkeypatch):
    session = _registry(monkeypatch, meet=asyncio.Barrier(2),
                        denied="Permission denied (gssapi-with-mic,keyboard-interactive).")
    opened: list[str] = []
    monkeypatch.setattr("hpc_bridge.preauth.open_master_with_code",
                        lambda target, code, *, state_dir: (opened.append(target.host), (True, "opened"))[1])
    one, two = Agent("one"), Agent("two")
    first, second = await asyncio.gather(session.call(one).connect_facility("anvil"),
                                         session.call(two).connect_facility("delta"))
    assert (first.phase, second.phase) == ("needs_preauth", "needs_preauth"), (first.notice, second.notice)
    # each conversation's code goes to the host IT was asked for, with no facility named
    assert (await session.call(two).complete_preauth("123456")).phase == "opened" and opened == ["login.delta"]
    assert (await session.call(two).complete_preauth("123456")).phase == "failed" and opened == ["login.delta"]
    assert (await session.call(one).complete_preauth("123456")).phase == "opened"
    assert opened == ["login.delta", "login.anvil"]


async def test_two_commands_at_once_run_on_their_own_facilities():
    session, bound = _facilities("anvil", "delta")
    runners = {name: _FakeRunner(f"ep-{name}", None, pending=True, timeout=20.0) for name in bound}
    session.app.runner_factory = lambda eid, user_endpoint_config=None, **_kw: runners[eid.removeprefix("ep-")]
    calls = {name: asyncio.ensure_future(session.call(facility=name).run_shell("hostname")) for name in bound}
    async with asyncio.timeout(10):
        while not all(r.futures for r in runners.values()):   # both commands are out before either answers
            await asyncio.sleep(0.01)
    runners["delta"].futures[0].finish(_Res(0, "delta\n", ""))
    assert (await calls["delta"]).stdout == "delta\n" and not calls["anvil"].done()
    runners["anvil"].futures[0].finish(_Res(0, "anvil\n", ""))
    assert (await calls["anvil"]).stdout == "anvil\n"
    assert all(len(r.commands) == 1 for r in runners.values())


async def test_a_facility_that_is_busy_holds_up_no_other():
    session, bound = _facilities("anvil", "delta")
    async with bound["anvil"].lock:   # a long bring-up there
        waits = asyncio.ensure_future(session.call(facility="anvil").ensure_endpoint_up("login"))
        up = await asyncio.wait_for(session.call(facility="delta").ensure_endpoint_up("login"), 10)
        assert up.status == "up" and up.endpoint_id == "ep-delta" and not waits.done()
    assert (await asyncio.wait_for(waits, 10)).endpoint_id == "ep-anvil"


def _two_schedulers(tmp_path) -> tuple[Core, dict[str, FakeSched]]:
    """A session on `anvil` and `delta`, each with a Slurm of its own behind its login shape."""
    scheds, apps = {}, {}
    for name in ("anvil", "delta"):
        (tmp_path / name).mkdir()
        scheds[name] = FakeSched(tmp_path / name / "sched", user="u")
        apps[name] = _sched_app(tmp_path / name, scheds[name])
        apps[name].machine, apps[name].state.endpoint_id = name, f"ep-{name}"
    app, runners = apps["anvil"], {f"ep-{name}": a.test_runner for name, a in apps.items()}
    app.facility_manager.bind(apps["delta"].here)
    app.runner_factory = lambda eid, user_endpoint_config=None, **_kw: runners[eid]
    return Core(app), scheds


@pytest.mark.skipif(shutil.which("bash") is None, reason="needs bash")
async def test_two_jobs_submitted_at_once_go_each_to_their_own_scheduler(tmp_path, monkeypatch):
    session, scheds = _two_schedulers(tmp_path)
    real, met = sched_channel._login, asyncio.Barrier(2)

    async def login(app, cmd):
        if "HPCB_JOB_SH" in cmd:   # both submits are in flight before either is sent
            assert [c.tool for c in app.calls_in_flight.values()] == ["submit_job"]
            await asyncio.wait_for(met.wait(), 30)
        return await real(app, cmd)

    monkeypatch.setattr(sched_channel, "_login", login)
    job = dict(command="sleep 3600", partition="main", walltime="01:00:00", envelope=EnvelopeRequest(cap=20))

    async def submit(name: str):
        asked = await session.call(facility=name).submit_job(**job)
        assert asked.phase == "needs_confirmation", asked
        return await session.call(facility=name).submit_job(**job, confirm_spend=True)

    out = dict(zip(scheds, await asyncio.gather(*map(submit, scheds)), strict=True))
    assert {j.phase for j in out.values()} <= {"queued", "running"} and not any(j.reason for j in out.values()), out
    assert all(len(s.calls("sbatch")) == 1 for s in scheds.values())
    assert out["anvil"].envelope.envelope_id != out["delta"].envelope.envelope_id
    # its id takes a cancel to its facility, the other's job untouched (delta is the default here)
    assert (await session.call().cancel(out["anvil"].job.job_id, "abort")).status in ("down", "draining")
    assert scheds["anvil"].calls("scancel") and not scheds["delta"].calls("scancel")


async def test_a_call_in_flight_holds_off_its_own_facility_s_rebind_only(monkeypatch):
    session, bound = _facilities("anvil", "delta")
    anvil, delta = (session.app.on(c) for c in bound.values())
    with sched_channel.counts_in_flight(anvil, "submit_job", "anvil", "ep-anvil"):
        def another_call(target):   # not nested in the counted one
            sched_channel.COUNTED.set(None)
            return sched_channel.rebind_guard(target, "teardown_endpoint", "")

        def held(target) -> bool:
            with another_call(target) as other:
                return other is not None

        assert contextvars.copy_context().run(held, anvil) and not contextvars.copy_context().run(held, delta)
    assert not anvil.calls_in_flight and not delta.calls_in_flight


async def test_a_login_that_lands_and_a_consent_that_is_asked_are_said_by_their_own_calls():
    session, _bound = _facilities("anvil", "delta")
    anvil, delta = session.call(Agent("one"), "anvil"), session.call(Agent("two"), "delta")
    anvil.app.call.login_landed = "Globus login landed as someone. "
    delta.app.exchange_note = "No steward for this work: the consent was not given."
    first, second = await asyncio.gather(anvil.ensure_endpoint_up("login"), delta.ensure_endpoint_up("login"))
    assert "login landed" in first.notice and "No steward" not in (first.notice or "")
    assert "No steward" in second.notice and "login landed" not in (second.notice or "")


# ---- what a stop leaves on the other facilities ----------------------------------------------------------------------

def _gone_pid() -> int:
    """The pid of a process that has ended: an hpc-bridge server that is gone."""
    p = subprocess.Popen(["true"])
    p.wait()
    return p.pid


async def test_a_stop_names_what_the_other_facility_still_has_up(monkeypatch):
    session, bound = _facilities("anvil", "delta")
    assert (await session.call(facility="anvil").run_shell("hostname")).phase == "complete"
    pending = _FakeRunner("ep-delta", None, pending=True)
    _shape_runtime(session.app.on(bound["delta"]), "compute").runner = pending
    assert (await session.call(facility="delta").run_shell("sleep 60")).phase == "running"
    _scripted_login(monkeypatch)   # the login node's side of the stops: nothing to release

    stopped = await session.call(facility="anvil").stop_endpoint()
    assert stopped.status in ("down", "draining")
    (kept,) = stopped.elsewhere
    assert (kept.facility, kept.endpoint_id, kept.commands) == ("delta", "ep-delta", 1), kept
    assert kept.block_state != "cold" and kept.stop == "stop_endpoint(facility='delta')"
    assert bound["delta"].tasks and not pending.closed                      # untouched
    line = display.headline(stopped, display.Call("stop_endpoint", facility="anvil"))
    assert "stopped here · delta still up" in line, line
    # …and once nothing is left up there, the answer has no `elsewhere` at all
    session.app.on(bound["delta"]).tasks.clear()
    bound["delta"].shapes.clear()
    assert "elsewhere" not in (await session.call(facility="anvil").stop_endpoint()).model_dump()


async def test_a_stop_names_the_block_an_earlier_server_left_on_another_facility(monkeypatch):
    """The record's, which this process never started: a stop on anvil had answered down and said nothing of it."""
    session, bound = _facilities("anvil", "delta")
    for context in bound.values():
        context.shapes.clear()
    bound["anvil"].state.endpoint_id = None                                  # torn down
    led = batch.ledger_of(session.app)
    _rec(led, "ep-delta", "7", facility="delta", job="4242", up_at=time.time(), walltime_s=36000,
         owner_pid=_gone_pid())
    _rec(led, "ep-delta", "8", facility="delta", job="4343", up_at=time.time(), walltime_s=36000,
         owner_pid=os.getpid(), owner_start=earlier._me().started)              # a server that runs: its own to stop
    _scripted_login(monkeypatch)
    session.app.facility_manager.bind(bound["anvil"])                         # connected last
    for tool in ("stop_endpoint", "teardown_endpoint"):
        st = await getattr(session.call(), tool)()
        (kept,) = st.elsewhere
        assert (kept.facility, kept.block_state, kept.earlier_blocks) == ("delta", "cold", ["4242"]), kept
        assert "4242" in st.notice and "stop_endpoint(facility='delta')" in st.notice, st.notice


async def test_a_stop_with_nothing_here_names_a_running_servers_block_on_a_connected_facility(monkeypatch):
    """Another server that runs has a block there: not this session's to stop, and not `down` with nothing said."""
    session, bound = _facilities("anvil", "delta")
    for context in bound.values():
        context.shapes.clear()
    bound["anvil"].state.endpoint_id = None                                  # torn down
    session.app.facility_manager.bind(bound["anvil"])
    _rec(batch.ledger_of(session.app), "ep-delta", "8", facility="delta", job="4343", up_at=time.time(),
         walltime_s=36000, owner_pid=os.getpid(), owner_start=earlier._me().started)
    log = _scripted_login(monkeypatch)
    for tool in ("stop_endpoint", "teardown_endpoint"):
        st = await getattr(session.call(), tool)()
        assert st.status == "draining" and st.spend_stopped is not True and "4343" in st.notice, st
    assert not log                                                           # named, and left alone


async def test_a_stop_that_was_not_confirmed_is_named_by_the_next_one_elsewhere(monkeypatch):
    session, bound = _facilities("anvil", "delta")
    assert (await session.call(facility="anvil").run_shell("hostname")).phase == "complete"
    bound["anvil"].shapes["compute"].block.job = "4242"
    monkeypatch.setattr(config, "release_backoff_s", lambda: 0.0)
    _scripted_login(monkeypatch, releases=[None] * 9)                        # a cold channel: not confirmed
    assert (await session.call(facility="anvil").stop_endpoint()).status == "draining"
    _scripted_login(monkeypatch)                                             # it answers again
    (kept,) = (await session.call(facility="delta").stop_endpoint()).elsewhere
    assert (kept.facility, kept.block_state, kept.block_job_id) == ("anvil", "warm", "4242"), kept
    assert (await session.call(facility="anvil").stop_endpoint()).status == "down"
    assert "elsewhere" not in (await session.call(facility="delta").stop_endpoint()).model_dump()


async def test_a_stop_names_a_swarm_on_another_facility_whoever_asked_for_it(tmp_path, monkeypatch):
    w = pbs_world(tmp_path)
    sid = (await _open(w, _fake_globus(monkeypatch))).swarm.swarm_id
    other = w.app.facility_manager.bind(FacilityContext(facility=FakeFacility(), machine="other"), default=False)
    other.state.endpoint_id = "ep-other"
    _scripted_login(monkeypatch)
    st = await Core(w.app).call(Agent("stranger", root="another-conversation"), "other").stop_endpoint()
    (kept,) = st.elsewhere
    assert (kept.endpoint_id, kept.swarms) == (EID, [sid]) and sid in st.notice, st


# ---- the swarms' loop: one for the session, each swarm on its own facility -------------------------------------------

async def test_the_swarm_loop_reads_a_submit_on_the_facility_it_was_sent_on(tmp_path, monkeypatch):
    """The loop runs on whichever facility first started it. A swarm elsewhere whose qsub is still on its way had been
    closed, and its job deleted when it landed: its task was looked up on the loop's facility."""
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    other = w.app.facility_manager.bind(FacilityContext(facility=FakeFacility(), machine="other"), default=False)
    other.state.endpoint_id = "ep-other"
    sid, late = await _collect_held(w, g)
    late[0].task_id = UUID
    led = batch.ledger_of(w.app)
    await swarm_nodes.tick(w.app.on(other))
    assert led.swarm(sid)["state"] == "open", led.swarm(sid)["close_reason"]
    assert (led.itask(UUID) or {}).get("endpoint_id") == EID          # recorded where it is, for a server to come
    late[0].release()                                                 # the qsub reaches PBS
    await swarm_nodes.reconcile(w.app.on(other))
    await swarm_nodes.tick(w.app.on(other))
    row = led.swarm(sid)
    assert row["state"] == "open" and row["job_id"] not in (None, "submitting"), row
    assert not w.sched.calls("qdel")


# ---- an id says which facility -----------------------------------------------------------------------------------------

async def test_an_id_takes_a_poll_to_the_facility_that_holds_it():
    session, bound = _facilities("anvil", "delta")
    runner = _FakeRunner("ep-anvil", None, pending=True)
    _shape_runtime(session.app.on(bound["anvil"]), "compute").runner = runner
    sent = await session.call(facility="anvil").run_shell("sleep 60")
    runner.futures[0].finish(_Res(0, "slept\n", ""))
    assert session.call().app.here is bound["delta"]
    polled = await session.call().poll_task(sent.task_id)                   # the default is delta
    assert (polled.phase, polled.stdout) == ("complete", "slept\n")
    lost = await session.call(facility="delta").poll_task(sent.task_id)     # a facility that is named is the one asked
    assert lost.phase != "complete"


async def test_a_globus_task_id_takes_a_poll_there_too():
    session, bound = _facilities("anvil", "delta")
    runner = _FakeRunner("ep-anvil", None, pending=True)
    _shape_runtime(session.app.on(bound["anvil"]), "compute").runner = runner
    await session.call(facility="anvil").run_shell("sleep 60")
    runner.futures[0].task_id = UUID
    runner.futures[0].finish(_Res(0, "slept\n", ""))
    polled = await session.call().poll_task(UUID)                            # the default is delta
    assert (polled.phase, polled.stdout) == ("complete", "slept\n"), polled


def test_a_task_the_ledger_knows_is_on_the_facility_of_its_record(monkeypatch):
    """One no handle of this process holds: an earlier server's command, a batch's row."""
    session, bound = _facilities("anvil", "delta")
    led = batch.ledger_of(session.app)
    led.record_itask(UUID, endpoint_id="ep-anvil", shape="compute", session_id="default", result_key=None,
                     state_dir=None, handle="compute-1")
    assert core._home_of(session.app, UUID) is bound["anvil"]
    row = str(uuid.uuid4())
    led.add_batch("batch-0123456789ab", command="true", rows=[{"i": 1}], task_walltime_s=60, capacity=1,
                  results_dir="r", idempotent=False, endpoint_id="ep-anvil", uec_hash=None, session_id="default",
                  owner=batch.owner_of(session.app), facility="anvil")
    monkeypatch.setattr(type(led), "task_by_tid", lambda self, tid: self.task("batch-0123456789ab", 0) if tid == row
                        else None)
    assert core._home_of(session.app, row) is bound["anvil"]


async def test_rows_for_a_campaign_go_to_the_campaigns_facility(monkeypatch):
    session, bound = _facilities("anvil", "delta")
    ran: list[str] = []

    async def run_batch(app, *_a, **_kw):
        ran.append(app.here.key)
        return BatchStatus(phase="running")

    monkeypatch.setattr(core, "_run_batch", run_batch)
    monkeypatch.setattr(core, "_home_of", lambda app, ident: bound["anvil"] if ident == "camp-0123456789ab" else None)
    # the batch id may be the caller's own, for a batch that is new: the campaign says where
    await session.call().run_batch("true", [{"i": 1}], batch_id="batch-mine", campaign_id="camp-0123456789ab")
    await session.call().run_batch("true", [{"i": 1}])
    assert ran == ["anvil", "delta"]


def test_a_stop_with_no_endpoint_here_goes_to_no_other_connected_facility():
    session, bound = _facilities("anvil", "delta")
    bound["anvil"].state.endpoint_id = None          # torn down: its stop is for what earlier servers left, by record
    led = batch.ledger_of(session.app)
    for eid, facility in (("ep-delta", "delta"), ("ep-old", "anvil"), ("ep-far", "polaris")):
        _rec(led, eid, "1", facility=facility, owner_pid=_gone_pid())

    def goes_to(call) -> set[str]:
        return {r["endpoint_id"] for r in earlier._to_stop(call.app)[0]}

    assert goes_to(session.call(facility="anvil")) == {"ep-old"}                       # named: that facility's alone
    session.app.facility_manager.bind(bound["anvil"])                         # connected last
    assert goes_to(session.call()) == {"ep-old", "ep-far"}                            # never the connected delta's


async def test_every_tool_that_acts_on_a_facility_takes_its_name():
    app = AppCtx(facility=FakeFacility(), profile=Profile())
    mcp = FastMCP("reach")
    server._register_tools(mcp, reach=True)
    takes = {t.name for t in await mcp.list_tools() if "facility" in t.inputSchema["properties"]}
    assert takes >= {"ensure_endpoint_up", "run_shell", "poll_task", "reset_session", "login_shell", "stop_endpoint",
                     "teardown_endpoint", "run_batch", "submit_job", "open_campaign", "open_swarm", "complete_preauth",
                     "cancel"}
    for tool in await mcp.list_tools():   # optional everywhere but on the connect: a call made before it was, stands
        assert "facility" not in tool.inputSchema.get("required", []) or tool.name == "connect_facility", tool.name
    with pytest.raises(UnknownFacility):   # (FastMCP answers it as an error result: nothing ran)
        await server.run_shell("hostname", _Ctx(app), facility="delta")
