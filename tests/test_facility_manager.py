"""The facilities a session is bound to (hpc_bridge.facility_manager), the view a call takes of one of them
(context.AppCtx), and what calls on two facilities at once must never share."""
from __future__ import annotations

import asyncio
import contextvars
import functools
import os
import shutil
import subprocess
import time
import uuid
from types import SimpleNamespace

import pytest
from mcp.server.fastmcp import FastMCP

from hpc_bridge import (
    binding,
    connect,
    core,
    display,
    earlier,
    elsewhere,
    ledger_listing,
    ledger_session,
    login_gate,
    sched_channel,
    server,
    swarm_nodes,
    warmth,
    work_queue,
)
from hpc_bridge.agents import Agent
from hpc_bridge.catalog.entry import CatalogEntry
from hpc_bridge.context import AppCtx, LeftBehind, PendingPreauth, TaskHandle, ask_preauth, connected, preauths
from hpc_bridge.core import Core
from hpc_bridge.facility.base import EndpointHandle, ssh_of
from hpc_bridge.facility.mep import MEPFacility
from hpc_bridge.facility.remote import SshTarget
from hpc_bridge.facility_manager import FacilityContext, FacilityManager, UnknownFacility
from hpc_bridge.ledger import Ledger, LedgerBusy
from hpc_bridge.models import (
    BatchStatus,
    ConnectFacilityResult,
    Elsewhere,
    EndpointStatus,
    EnvelopeRequest,
    LoginStatus,
)
from hpc_bridge.profile import Profile
from hpc_bridge.runner import CanaryResult
from hpc_bridge.warmth import _shape_runtime
from tests.fake_sched import FakeSched
from tests.fakes import FakeCatalog, FakeFacility, fake_entry, fake_mep_entry
from tests.support import node_block
from tests.support.runners import _FakeRunner, _PendingFuture, _Res
from tests.support.sessions import _Ctx, _facilities, _scripted_login, _unbound_app
from tests.swarm_world import EID, pbs_world
from tests.test_batch_phase2a import _app as _sched_app
from tests.test_facility_routes import _two
from tests.test_restart_block_record_r1 import _rec
from tests.test_swarm_phase2 import _fake_globus
from tests.test_swarm_phase3 import COORD, _open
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


def _polaris() -> CatalogEntry:
    """A facility with two routes: its own endpoint, and one of the user's own (whose key is `polaris-personal`)."""
    return _two(id="polaris", facility_key="alcf")


async def test_a_teardowns_code_is_asked_for_under_the_facility_s_key(monkeypatch):
    """The key every answer names it by. It was asked under the name the connect was given ("polaris"), which the code's
    own `facility=` then did not match — and the teardown to call again named no facility, so it was another one's."""
    session, bound = _facilities("polaris", "anvil")                          # anvil is the default
    fac = bound["polaris"].facility
    fac.auth_method, fac.cli = "mfa-otp", SimpleNamespace(target=_target("login.polaris"))
    fac.scheduler = "pbs"                                                     # …where hpc-bridge stood it up
    bound["polaris"].bound_entry = _polaris().route("personal")
    opened: list[str] = []
    monkeypatch.setattr("hpc_bridge.preauth.open_master_with_code",
                        lambda target, code, *, state_dir: (opened.append(target.host), (True, "opened"))[1])
    monkeypatch.setattr(connect, "_master_alive", lambda _target: False)
    _scripted_login(monkeypatch)
    for name in ("polaris-personal", "polaris", "alcf:polaris"):              # any name it answers to
        asked = await session.call(facility="polaris-personal").teardown_endpoint()
        again = "teardown_endpoint(facility='polaris-personal')"
        assert asked.status == "up" and f"call {again} again" in asked.notice, asked.notice
        assert list(preauths(session.call().app)) == ["polaris-personal"]
        done = await session.call().complete_preauth("123456", facility=name)
        assert done.phase == "opened" and f"Call {again} again" in done.notice, done
        assert not preauths(session.call().app)
    assert opened == ["login.polaris"] * 3


async def test_a_connect_that_got_in_forgets_the_code_it_was_asked_for_under_any_name(monkeypatch):
    session = _registry(monkeypatch)
    (entry,) = [e for e in await binding.make_catalog().discover("") if e.id == "anvil"]
    call = session.call()
    for name in (entry.subject, "anvil"):
        ask_preauth(call.app, name, _target("login.anvil"), f"connect_facility({name!r})")
    ask_preauth(call.app, "delta", _target("login.delta"), "connect_facility('delta')")
    assert (await call.connect_facility("anvil")).phase == "needs_account"
    assert list(preauths(session.call().app)) == ["delta"]                    # the one left needs no name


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


async def test_two_clients_of_one_server_each_connect_their_own_facility(monkeypatch):
    """…over the real connect, each naming no agent, at once: each one's calls, sign-ins and proposals are its own, a
    third client has nothing connected, and one that connects the other's facility shares it and moves nothing there."""
    session = _registry(monkeypatch, meet=asyncio.Barrier(2))
    manager, unconnected = session.app.facility_manager, session.app.here
    a, b, c = (session.new_client() for _ in range(3))
    assert len(manager.contexts) == 4                             # each its own place, as the server's first client
    first, second = await asyncio.gather(session.call(client=a).connect_facility("anvil"),
                                         session.call(client=b).connect_facility("delta"))
    assert (first.phase, second.phase) == ("needs_account", "needs_account"), (first.notice, second.notice)

    async def ran(client) -> str:
        return (await session.call(client=client).run_shell("hostname", shape="login")).stdout.strip()

    assert (await ran(a), await ran(b)) == ("ep-anvil", "ep-delta")
    for client in (c, session.app.client):
        assert session.call(client=client).app.here.implicit
        assert "No facility connected" in (await session.call(client=client).run_shell("hostname")).notice
    assert manager.default is unconnected, "the first client's default is its own"

    monkeypatch.setattr(binding, "_facility_from_entry", lambda entry, **_kw: _Machine(entry.id))
    assert (await session.call(client=a).connect_facility("delta")).phase == "needs_account"
    assert (await ran(a), await ran(b)) == ("ep-delta", "ep-delta")
    assert session.call(client=a).app.here is session.call(client=b).app.here
    for client in (a, b, c):
        session.release_client(client)
    assert [x.key for x in manager.contexts if not x.implicit] == ["anvil", "delta"]
    assert [x for x in manager.contexts if x.implicit] == [unconnected]


@pytest.mark.parametrize("meanwhile", ["left", "connected another", None])
async def test_a_first_connect_cut_off_puts_its_clients_local_default_back_where_it_is_of_use(meanwhile, monkeypatch):
    session = _registry(monkeypatch)
    manager, client = session.app.facility_manager, session.new_client()
    unconnected, own = manager.contexts
    delta = FacilityContext(facility=_Machine("delta"), machine="delta")

    async def cut(app, *_a, **_kw):
        assert app.here is own and not own.implicit               # taken for the facility, until this ends
        if meanwhile == "left":
            session.release_client(client)
        elif meanwhile:   # …by another of its agents
            connected(session.app.for_client(client).on(delta))
        raise asyncio.CancelledError

    monkeypatch.setattr(connect, "_bind", cut)
    with pytest.raises(asyncio.CancelledError):
        await session.call(client=client).connect_facility("anvil")
    kept = {"left": (), "connected another": (delta,), None: (own,)}[meanwhile]
    assert manager.contexts == (unconnected, *kept) and own.implicit


async def test_a_first_connect_still_on_its_way_holds_up_no_call_on_the_facility_another_bound(monkeypatch):
    """Two first connects, one held at its login: the other takes the place nothing had chosen, and the first one's
    re-bind entry was left on it, so every call there was refused as busy."""
    session = _registry(monkeypatch)
    real, at_login, go = connect._login_gate, asyncio.Event(), asyncio.Event()

    async def login_gate_(app, facility, *a, **kw):
        if facility == "anvil":
            at_login.set()
            await go.wait()
        return await real(app, facility, *a, **kw)

    monkeypatch.setattr(connect, "_login_gate", login_gate_)
    one, two = Agent("one"), Agent("two")
    first = asyncio.ensure_future(session.call(one).connect_facility("anvil"))
    await asyncio.wait_for(at_login.wait(), 10)
    assert (await session.call(two).connect_facility("delta")).phase == "needs_account"
    delta = session.app.facility_manager.facilities["delta"]
    assert not delta.calls_in_flight
    ran = await session.call(two).run_batch("true", [{"i": 1}], task_walltime_s=5)      # a counted call
    assert ran.reason != sched_channel.CALL_IN_FLIGHT, ran
    go.set()
    assert (await first).phase == "needs_account"
    assert {key: c.state.endpoint_id for key, c in session.app.facility_manager.facilities.items()} == {
        "delta": "ep-delta", "anvil": "ep-anvil"}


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
    stopped = await session.call(facility="anvil").stop_endpoint()
    assert stopped.status == "draining"                                      # (nothing can cancel a block there)
    (kept,) = stopped.elsewhere
    assert (kept.facility, kept.endpoint_id, kept.commands) == ("delta", "ep-delta", 1), kept
    assert kept.block_state != "cold" and kept.stop == "stop_endpoint(facility='delta')"
    assert bound["delta"].tasks and not pending.closed                      # untouched
    line = display.headline(stopped, display.Call("stop_endpoint", facility="anvil"))
    assert "delta still up" in line, line
    # …and once nothing is left up there, the answer has no `elsewhere` at all
    pending.futures[0].finish(_Res(0, "", ""))
    session.app.on(bound["delta"]).tasks.clear()
    bound["delta"].shapes.clear()
    assert "elsewhere" not in (await session.call(facility="anvil").stop_endpoint()).model_dump()


async def test_a_stop_names_the_block_an_earlier_server_left_on_another_facility(monkeypatch):
    """The record's, which this process never started: a stop on anvil had answered down and said nothing of it."""
    session, bound = _facilities("anvil", "delta")
    for context in bound.values():
        context.shapes.clear()
    bound["anvil"].state.endpoint_id = None                                  # torn down
    led = ledger_session.ledger_of(session.app)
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
    _rec(ledger_session.ledger_of(session.app), "ep-delta", "8", facility="delta", job="4343", up_at=time.time(),
         walltime_s=36000, owner_pid=os.getpid(), owner_start=earlier._me().started)
    log = _scripted_login(monkeypatch)
    for tool in ("stop_endpoint", "teardown_endpoint"):
        st = await getattr(session.call(), tool)()
        assert st.status == "draining" and st.spend_stopped is not True and "4343" in st.notice, st
    assert not log                                                           # named, and left alone


@pytest.mark.slow
@pytest.mark.skipif(shutil.which("bash") is None, reason="needs bash")
@pytest.mark.parametrize("tool", ["stop_endpoint", "teardown_endpoint"])
@pytest.mark.parametrize("started", [True, False])
async def test_a_job_that_a_stop_could_not_cancel_is_named_by_the_next_one_elsewhere(tmp_path, monkeypatch, started,
                                                                                     tool):
    node_block.quick(monkeypatch, tmp_path)
    session, _scheds = _two_schedulers(tmp_path)
    w = session.app.test_world                                               # anvil's
    w.app = session.call(facility="anvil").app                               # (delta is the default)
    up = await (node_block.up if started else node_block.yes)(w, partition="main", walltime="01:00:00")
    assert up.status == ("up" if started else "provisioning"), up
    native = up.block_job_id
    w.sched.knob(down=["scancel"])
    assert (await getattr(session.call(facility="anvil"), tool)()).status == "draining"
    st = await session.call(facility="delta").stop_endpoint()
    (kept,) = st.elsewhere
    assert (st.status, kept.facility, kept.block_job_id) == ("down", "anvil", native), st
    assert kept.block_state == ("warm" if started else "provisioning"), kept
    w.sched.knob(down=[])
    assert (await getattr(session.call(facility="anvil"), tool)()).status == "down"
    assert "elsewhere" not in (await session.call(facility="delta").stop_endpoint()).model_dump()


BID, CID = "batch-0123456789ab", "camp-0123456789ab"


def _batch(app: AppCtx, facility: str, *, endpoint_id: str | None = None) -> str:
    """A batch of one row this process runs, recorded on `facility`."""
    ledger_session.ledger_of(app).add_batch(
        BID, command="true", rows=[{"i": 1}], task_walltime_s=60, capacity=1, results_dir="r", idempotent=False,
        endpoint_id=endpoint_id or f"ep-{facility}", uec_hash="h", session_id="default", owner=ledger_session.owner_of(app),
        facility=facility)
    return BID


def _campaign(app: AppCtx, facility: str) -> str:
    """An open campaign of this session's, recorded on `facility`."""
    ledger_session.ledger_of(app).add_campaign(
        CID, facility=facility, endpoint_id=f"ep-{facility}", scheduler="slurm", session=app.session_token,
        owner=ledger_session.owner_of(app), uec={}, uec_hash="h", pool={}, terms={}, task_walltime_s=60, walltime_s=600,
        max_blocks=1, nodes=1, workers_per_node=1, drain_period_s=60, max_idletime_s=60, deadline=time.time() + 3600,
        at_deadline="drain", envelope_id=None, job_id=None, block_request=1)
    return CID


async def _still_up(session: Core, on: str) -> list[Elsewhere]:
    """What a stop of `on` names on the session's other facilities."""
    return (await session.call(facility=on).stop_endpoint()).elsewhere


async def test_a_check_still_queued_after_a_stop_is_named():
    """The endpoint can start a block for it."""
    session, bound = _facilities("anvil", "delta")
    queued = _FakeRunner("ep-anvil", None, canary_result=CanaryResult(ok=False, error="timeout"))
    bound["anvil"].shapes.clear()
    session.app.runner_factory = lambda eid, user_endpoint_config=None, **_kw: queued
    await session.call(facility="anvil").ensure_endpoint_up(confirm_spend=True)
    assert (await session.call(facility="anvil").stop_endpoint()).status == "draining"
    (kept,) = await _still_up(session, "delta")
    assert (kept.facility, kept.block_state) == ("anvil", "provisioning"), kept


async def test_a_batch_row_the_service_may_have_queued_is_named(monkeypatch):
    session, bound = _facilities("anvil", "delta")
    bound["anvil"].shapes.clear()
    led = ledger_session.ledger_of(session.app)
    bid = _batch(session.app, "anvil")
    (row,) = led.reserve(bid, ledger_session.owner_of(session.app), 1, uec_hash="h")
    assert led.settle(bid, row.index, row.attempt, "submit_unknown", unknown_since=time.time())
    led.update_batch(bid, state="needs_confirmation")
    _scripted_login(monkeypatch)
    (kept,) = await _still_up(session, "delta")
    assert (kept.facility, kept.block_state) == ("anvil", "provisioning"), kept


def _behind(app: AppCtx) -> _PendingFuture:
    """A block let go of on `app`'s facility that is still counted: the work it may queue behind is out. Returns that
    work's future."""
    fut = _PendingFuture()
    app.left_behind.append(LeftBehind(
        since=time.monotonic(), nodes=1, endpoint_id=app.state.endpoint_id, job="4242",
        work=[TaskHandle(future=fut, shape="compute", session_id="default", command="sleep 60",
                         submitted_at=time.monotonic(), ceiling_s=60)]))
    return fut


async def test_a_block_still_counted_after_its_endpoint_was_torn_down_is_named():
    session, bound = _facilities("anvil", "delta")
    anvil = session.app.on(bound["anvil"])
    work = _behind(anvil)
    assert (await session.call(facility="anvil").teardown_endpoint()).status == "down"
    assert anvil.state.endpoint_id is None and anvil.left_behind
    st = await session.call(facility="delta").stop_endpoint()
    (kept,) = st.elsewhere
    assert (kept.facility, kept.block_state, kept.block_job_id) == ("anvil", "warm", "4242"), kept
    assert "scancel 4242" in kept.stop and "stop_endpoint" not in kept.stop, kept      # no stop of ours reaches it
    work.finish(_Res(0, "", ""))
    assert "elsewhere" not in (await session.call(facility="delta").stop_endpoint()).model_dump()


async def test_an_answer_says_why_the_spend_grows_whichever_facility_it_grows_on():
    session, bound = _facilities("anvil", "delta")
    work = _behind(session.app.on(bound["anvil"]))
    out = await session.call(facility="delta").run_shell("hostname")
    assert "is counted from its confirmation" in out.notice and "facility='anvil'" in out.notice, out.notice
    here = await session.call(facility="anvil").run_shell("hostname")
    assert "is counted from its confirmation" in here.notice and "facility=" not in here.notice, here.notice
    work.finish(_Res(0, "", ""))
    assert "counted from" not in ((await session.call(facility="delta").run_shell("hostname")).notice or "")


async def test_a_ledger_that_is_busy_never_fails_what_names_the_other_facilities(monkeypatch):
    session, bound = _facilities("anvil", "delta")
    bound["anvil"].shapes["compute"].block.job = "4242"

    def busy(self, *_a, **_kw):
        raise LedgerBusy("database is locked")

    assert ledger_session.ledger_of(session.app) is not None
    for read in ("swarms", "campaigns", "batches", "open_blocks"):
        monkeypatch.setattr(Ledger, read, busy)
    delta = session.app.on(bound["delta"])
    st = elsewhere.name_on(delta, EndpointStatus(status="down", block_state="cold"))
    assert [(k.facility, k.block_job_id) for k in st.elsewhere] == [("anvil", "4242")]
    assert "anvil stays connected" in elsewhere.kept_words(delta)[0]


async def test_a_stop_names_a_swarm_on_another_facility(tmp_path, monkeypatch):
    """To its coordinator. Every other agent of this server is refused as a worker while the swarm is open, on whichever
    facility it asks, and is told how the swarm ends."""
    w = pbs_world(tmp_path)
    sid = (await _open(w, _fake_globus(monkeypatch))).swarm.swarm_id
    other = w.app.facility_manager.bind(FacilityContext(facility=FakeFacility(), machine="other"), default=False)
    other.state.endpoint_id = "ep-other"
    _scripted_login(monkeypatch)
    st = await Core(w.app).call(Agent("stranger", root="another-conversation"), "other").stop_endpoint()
    assert (st.status, st.reason) == ("refused", "swarm_worker") and f"`hpc-bridge close {sid}`" in st.notice, st
    st = await Core(w.app).call(Agent(COORD), "other").stop_endpoint()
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
    led = ledger_session.ledger_of(w.app)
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
    other = await session.call(facility="delta").poll_task(sent.task_id)    # one that is not where the task is
    assert other.phase == "refused" and "is on anvil, not on delta" in other.notice, other
    polled = await session.call().poll_task(sent.task_id)                   # the default is delta
    assert (polled.phase, polled.stdout) == ("complete", "slept\n")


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
    led = ledger_session.ledger_of(session.app)
    led.record_itask(UUID, endpoint_id="ep-anvil", shape="compute", session_id="default", result_key=None,
                     state_dir=None, handle="compute-1")
    assert core._home_of(session.app, UUID) is bound["anvil"]
    row = str(uuid.uuid4())
    led.add_batch("batch-0123456789ab", command="true", rows=[{"i": 1}], task_walltime_s=60, capacity=1,
                  results_dir="r", idempotent=False, endpoint_id="ep-anvil", uec_hash=None, session_id="default",
                  owner=ledger_session.owner_of(session.app), facility="anvil")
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


async def test_an_id_with_another_facility_named_is_refused_and_changes_nothing():
    """The call had run on the facility named: it took the batch's lease there (one process, one lease), ran it a second
    time, and wrote its CANCELLED marker to the wrong login node."""
    session, bound = _facilities("anvil", "delta")
    led = ledger_session.ledger_of(session.app)
    bid, cid = _batch(session.app, "anvil"), _campaign(session.app, "anvil")
    before = (led.batch(bid), led.campaign(cid), led.counts(bid))

    def wrong():
        return session.call(facility="delta")

    said = [await wrong().cancel(bid, "abort"), await wrong().run_batch(batch_id=bid, confirm_spend=True),
            await wrong().cancel(cid, "abort"), await wrong().open_campaign(campaign_id=cid, confirm_spend=True),
            await wrong().run_batch("true", [{"i": 1}], task_walltime_s=5, campaign_id=cid)]
    for out in said:
        assert "refused" in (getattr(out, "phase", None), getattr(out, "status", None)), out
        assert "is on anvil, not on delta" in out.notice and "facility='anvil'" in out.notice, out
    assert (led.batch(bid), led.campaign(cid), led.counts(bid)) == before
    assert not bound["delta"].batches and not bound["delta"].campaigns
    # with its own facility named, or none, the call is made
    assert (await session.call(facility="anvil").cancel(bid)).status == "down" and list(bound["anvil"].batches) == [bid]


async def test_a_batch_is_run_on_its_own_facility_only():
    """Its facility not connected (a server that started again, on another): it is read, never taken over."""
    session, bound = _facilities("anvil", "delta")
    led = ledger_session.ledger_of(session.app)
    bid = _batch(session.app, "polaris")
    before = led.batch(bid)
    seen = await session.call().status(bid)
    assert seen.phase == "admitting" and "connect_facility('polaris')" in seen.notice, seen
    stopped = await session.call().cancel(bid, "abort")
    again = await session.call().run_batch(batch_id=bid, confirm_spend=True)
    for out, answer in ((stopped, stopped.status), (again, again.phase)):
        assert answer == "refused" and "connect_facility('polaris')" in out.notice, out
    assert led.batch(bid) == before and not any(c.batches for c in bound.values())


async def test_a_batch_whose_endpoint_was_torn_down_keeps_its_one_run():
    session, bound = _facilities("anvil", "delta")
    bid = _batch(session.app, "anvil")
    await session.call(facility="anvil").status(bid)
    run = bound["anvil"].batches[bid]
    bound["anvil"].state.endpoint_id = None                                   # torn down; delta is the default
    await session.call().status(bid)
    assert bound["anvil"].batches[bid] is run and not bound["delta"].batches
    # …and one whose facility has another name now is still found by who runs it
    bound["anvil"].machine = "anvil-by-another-name"
    await session.call().status(bid)
    assert bound["anvil"].batches[bid] is run and not bound["delta"].batches
    assert work_queue._adopt(session.app.on(bound["delta"]), bid) is None


async def test_a_batch_taken_up_with_nothing_connected_goes_to_its_facility_once_it_is(monkeypatch):
    """A server that started again, asked for the batch before any connect: it collects what came back. The first
    connect takes that place in the session, and is not always the batch's facility."""
    session = _registry(monkeypatch)
    app, manager = session.app, session.app.facility_manager
    bid = _batch(app, "anvil")
    assert (await session.call().status(bid)).phase == "needs_confirmation" and bid in app.batches
    assert (await session.call().connect_facility("delta")).phase == "needs_account"
    assert not manager.facilities["delta"].batches
    assert (await session.call().connect_facility("anvil")).phase == "needs_account"
    await session.call().status(bid)
    assert [key for key, c in manager.facilities.items() if bid in c.batches] == ["anvil"]


async def test_a_campaign_has_one_live_record_on_its_own_facility():
    session, bound = _facilities("anvil", "delta")
    cid = _campaign(session.app, "anvil")
    anvil, delta = (session.app.on(c) for c in bound.values())
    # asked on another facility: refused before anything is made there
    out = await work_queue._resume_campaign(delta, cid, confirm_spend=True)
    assert (out.phase, out.reason) == ("refused", "elsewhere") and not delta.campaigns, out
    # read there while its own was not connected: it moves home, and is one record still
    camp = ledger_session.ledger_of(session.app).campaign(cid)
    read = work_queue._live(delta, camp)
    assert work_queue._live(anvil, camp) is read and cid in anvil.campaigns and not delta.campaigns
    assert work_queue._live(delta, camp) is read and not delta.campaigns


async def test_a_swarm_node_s_handle_takes_its_calls_to_the_swarm_s_facility(tmp_path, monkeypatch):
    """They ran there already, but the answer was said of the default facility: its headline and its block."""
    w = pbs_world(tmp_path)
    sid = (await _open(w, _fake_globus(monkeypatch))).swarm.swarm_id
    home = w.app.here
    other = w.app.facility_manager.bind(FacilityContext(facility=FakeFacility(), machine="other"))   # the default now
    other.state.endpoint_id = "ep-other"
    w.app.default_of.clear()
    session, coordinator = Core(w.app), Agent(COORD)
    given = await session.call(coordinator).assign_node(sid, "w1")
    assert given.phase == "assigned", given
    assert core.current_call().app.here is home and COORD not in w.app.default_of
    calls = [("run_shell", ("hostname",), {"node": given.handle}), ("poll_task", (f"{given.handle}.1",), {}),
             ("assign_node", (sid, "w2"), {}), ("cancel", (given.handle,), {})]
    for tool, args, more in calls:
        await getattr(session.call(coordinator), tool)(*args, **more)
        assert core.current_call().app.here is home, tool
        wrong = await getattr(session.call(coordinator, "other"), tool)(*args, **more)
        assert "refused" in (getattr(wrong, "phase", None), getattr(wrong, "status", None)), (tool, wrong)
        assert "not on other, so nothing ran" in wrong.notice, (tool, wrong)


async def test_only_a_call_that_ran_there_keeps_an_agent_on_a_facility(monkeypatch):
    """An agent's calls stay on the facility they ran on when another agent connects one. A sign-in, a connect that
    bound nothing and an answer about a task elsewhere ran on none: they had kept it on whatever was the default."""
    session, bound = _facilities("anvil", "delta")
    mine, connects = Agent("mine"), session.app.facility_manager.bind
    pending = _FakeRunner("ep-anvil", None, pending=True)
    _shape_runtime(session.app.on(bound["anvil"]), "compute").runner = pending
    tid = (await session.call(facility="anvil").run_shell("sleep 60")).task_id

    async def answers(result, *_a, **_kw):
        return result

    signed_in, unknown = LoginStatus(phase="logged_in"), ConnectFacilityResult(phase="needs_facility_details", facility="x")
    monkeypatch.setattr(login_gate, "_authenticate", functools.partial(answers, signed_in))
    monkeypatch.setattr(login_gate, "_complete_login", functools.partial(answers, signed_in))
    monkeypatch.setattr(core, "_connect_facility", functools.partial(answers, unknown))
    for tool, args in (("authenticate", ()), ("complete_login", ("code",)), ("complete_preauth", ("123456",)),
                       ("connect_facility", ("x",)), ("poll_task", (tid,)), ("status", (tid,))):
        await getattr(session.call(mine), tool)(*args)
        assert not session.app.default_of, tool
    connects(bound["anvil"])                                                  # what another agent's connect does
    assert session.call(mine).app.here is bound["anvil"]
    await session.call(mine).login_shell("hostname")
    connects(bound["delta"])
    assert session.call(mine).app.here is bound["anvil"] and session.call(Agent("new")).app.here is bound["delta"]


async def test_a_listing_of_one_facility_says_what_runs_on_its_login_node(monkeypatch):
    session, bound = _facilities("anvil", "delta")
    read = []

    async def footprint(app, out, **_kw):
        read.append(app.here)
        return out

    monkeypatch.setattr("hpc_bridge.commands._with_footprint", footprint)
    for facility, on in (("anvil", "anvil"), (None, "delta"), ("not-connected", None)):
        await session.call().status(facility=facility)
        assert read == ([bound[on]] if on else []), facility
        read.clear()


async def test_a_batch_this_server_runs_on_another_facility_never_looks_abandoned():
    session, bound = _facilities("anvil", "delta")
    led, anvil = ledger_session.ledger_of(session.app), session.app.on(bound["anvil"])
    bid = _batch(session.app, "anvil")
    led.retire("ep-anvil", "h", why="stopped")
    (listed,) = ledger_listing.listing(session.app).entries
    assert "retired" in listed.stale                                          # no server runs it
    work_queue._adopt(anvil, bid)
    (listed,) = ledger_listing.listing(session.app).entries
    assert listed.stale is None, listed


async def test_another_login_leaves_no_runner_on_the_old_one():
    """The login runners a swarm's own endpoint was reached with, its facility not connected here."""
    session, bound = _facilities("anvil", "delta")
    runners = [_FakeRunner("ep-far", None), _FakeRunner("ep-anvil", None)]
    session.app.swarm_logins["ep-far"], bound["anvil"].env_runner = runners
    warmth._forget_identity_verdicts(session.app)
    assert [r.closed for r in runners] == [True, True] and not session.app.swarm_logins
    assert bound["anvil"].env_runner is None


def test_a_stop_with_no_endpoint_here_goes_to_no_other_connected_facility():
    session, bound = _facilities("anvil", "delta")
    bound["anvil"].state.endpoint_id = None          # torn down: its stop is for what earlier servers left, by record
    led = ledger_session.ledger_of(session.app)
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
