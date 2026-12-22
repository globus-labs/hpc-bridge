"""One sign-in for a rebuild on a passcode facility (Polaris personal route, 0.1.35, 2026-12-15).

The report: a rebuild (teardown_endpoint, then connect_facility) asked for TWO MFA passcodes. The teardown runs on the
endpoint's pinned login node — a HostName override on the user's alias (here its address) — so the user opened that
target's shared connection; the teardown removed the endpoint's record, pin included, and the bring-up that followed
built its target from the alias alone. OpenSSH's ControlPath `%C` hashes the HostName, so that is another socket, and
the user was asked to sign in again. Now the teardown's gate remembers the pinned connection it rode
(`AppCtx.pinned_masters`), and the bring-up rides it while it is still open (`connect._ride_pinned_master`) — never a
new login, the same alias, user and socket directory only."""
from __future__ import annotations

from types import SimpleNamespace

from hpc_bridge import binding, connect, server, warmth
from hpc_bridge.context import AppCtx
from hpc_bridge.facility.remote import SshTarget
from hpc_bridge.profile import Profile
from tests.fakes import FakeFacility, fake_entry

_ALIAS = "polaris.alcf.anl.gov"
_PIN = "140.221.112.12"


def _alias_target(user="u"):
    return SshTarget(host=_ALIAS, user=user, control_dir="/tmp/cm")


def _pinned_target(user="u"):
    return SshTarget(host=_PIN, user=user, control_dir="/tmp/cm", ssh_alias=_ALIAS, host_key_alias=_ALIAS)


def test_the_pinned_and_the_alias_targets_are_two_sockets():
    # the cause: %C hashes the HostName, which the pin overrides — two ControlMasters for one facility
    a, p = _alias_target(), _pinned_target()
    assert "HostName=140.221.112.12" in " ".join(p.control_argv("check"))
    assert "HostName=" not in " ".join(a.control_argv("check"))


async def test_the_teardown_gate_keeps_the_pinned_connection_it_rides(monkeypatch):
    app = AppCtx(facility=FakeFacility(), profile=Profile())
    fac = SimpleNamespace(cli=SimpleNamespace(target=_pinned_target()), auth_method="mfa-otp")
    monkeypatch.setattr(connect, "_master_alive", lambda target: target == _pinned_target())
    assert await server._login_gate(app, fac, "polaris") is None        # open: the teardown rides it
    assert app.pinned_masters == {_ALIAS: _pinned_target()}


async def test_the_teardown_gate_keeps_nothing_for_an_unpinned_alias(monkeypatch):
    app = AppCtx(facility=FakeFacility(), profile=Profile())
    fac = SimpleNamespace(cli=SimpleNamespace(target=_alias_target()), auth_method="mfa-otp")
    monkeypatch.setattr(connect, "_master_alive", lambda target: True)
    assert await server._login_gate(app, fac, "polaris") is None
    assert app.pinned_masters == {}


async def _bring_up(monkeypatch, app, *, alive):
    """connect_facility on a passcode entry whose alias has no shared connection and no endpoint online; `alive` says
    which targets have an open ControlMaster. Returns the answer, the facility and the shapes provisioned."""
    class _CLI:
        target = _alias_target()

    fac = FakeFacility()
    fac.cli = _CLI()
    fac.profile = SimpleNamespace(endpoint_name="hpc-bridge-polaris-personal")

    async def find_online_endpoint(name):
        return None

    fac.find_online_endpoint = find_online_endpoint
    entry = fake_entry(id="polaris", facility_key="alcf")
    entry.ssh_host = _ALIAS
    entry.auth_method = "mfa-otp"
    entry.allocation = None

    class _Cat:
        async def get(self, fid):
            return entry if fid == "polaris" else None

    monkeypatch.setattr(binding, "make_catalog", lambda: _Cat())
    monkeypatch.setattr(binding, "_facility_from_entry", lambda e, *, account, **_: fac)
    monkeypatch.setattr(connect, "_master_alive", lambda target: alive(target))
    provisioned = []

    async def provision(app, shape, **kw):
        provisioned.append((shape, fac.cli.target))
        return "warm"

    monkeypatch.setattr(warmth, "_provision", provision)
    app.login_flow = None

    async def _no_login(*a, **k):
        raise AssertionError("unused")

    res = await connect._connect_facility(app, "polaris", run_login=_no_login)
    return res, fac, provisioned


async def test_a_bring_up_after_the_teardown_rides_the_pinned_connection_without_a_second_sign_in(monkeypatch):
    app = AppCtx(facility=FakeFacility(), profile=Profile())
    app.pinned_masters[_ALIAS] = _pinned_target()
    res, _fac, provisioned = await _bring_up(monkeypatch, app, alive=lambda t: t == _pinned_target())
    assert res.phase != "needs_preauth" and not app.pending_preauth, res
    assert provisioned == [("login", _pinned_target())]                  # the bring-up went over it


async def test_a_closed_pinned_connection_is_forgotten_and_the_user_asked_as_before(monkeypatch):
    app = AppCtx(facility=FakeFacility(), profile=Profile())
    app.pinned_masters[_ALIAS] = _pinned_target()
    res, _fac, provisioned = await _bring_up(monkeypatch, app, alive=lambda t: False)
    assert res.phase == "needs_preauth" and provisioned == [] and app.pinned_masters == {}


async def test_another_users_pinned_connection_is_never_ridden(monkeypatch):
    app = AppCtx(facility=FakeFacility(), profile=Profile())
    app.pinned_masters[_ALIAS] = _pinned_target(user="someone-else")
    res, _fac, provisioned = await _bring_up(monkeypatch, app, alive=lambda t: t.user != "u")
    assert res.phase == "needs_preauth" and provisioned == []
