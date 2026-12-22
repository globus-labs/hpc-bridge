"""The facilities a session is bound to (hpc_bridge.facility_manager), the view a call takes of one of them
(context.AppCtx), and what calls on two facilities at once must never share."""
from __future__ import annotations

from types import SimpleNamespace

import pytest

from hpc_bridge import core, login_gate
from hpc_bridge.context import AppCtx, PendingPreauth, ask_preauth, preauths
from hpc_bridge.facility.base import ssh_of
from hpc_bridge.facility.mep import MEPFacility
from hpc_bridge.facility.remote import SshTarget
from hpc_bridge.facility_manager import FacilityContext, FacilityManager
from hpc_bridge.profile import Profile
from tests.fakes import FakeFacility, fake_mep_entry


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
    assert app.facility_manager.others(b) == [a]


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
    return SshTarget(host=host, user="u", control_dir="/tmp/cm")  # noqa: S108 - never opened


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
