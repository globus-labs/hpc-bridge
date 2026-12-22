"""Security review 2026-09-04 — the fixes, pinned. Findings A1-A4/B-01..B-06/C-1..C-8 in the vault's
Reference/Security review 2026-09-04.md. Every test here is a regression guard for one of them."""
from __future__ import annotations

import asyncio
import json
import os
import shlex
import stat
import subprocess
import time

import pytest

from hpc_bridge import config
from hpc_bridge.catalog.entry import CatalogEntry
from hpc_bridge.facility import remote
from hpc_bridge.facility.remote import RemoteEndpointCLI, SshTarget
from hpc_bridge.models import FacilityDetails, validate_host
from hpc_bridge.notices.connect import _explain_provision_error, _first_contact_note


def _seed_entry():
    import yaml

    with open("src/hpc_bridge/catalog/seed/anvil.yaml") as fh:
        doc = yaml.safe_load(fh)
    return doc[0] if isinstance(doc, list) else doc


# ---- host string: the one input that reaches ssh's argv (A3 / C-2) --------------------------------------------

BAD_HOSTS = ["-oProxyCommand=touch /tmp/pwned", "-F/etc/passwd", "host name", "host;id", "h$(id)", "", "a\nb"]
OPTION_SHAPED = {"-oProxyCommand=touch /tmp/pwned", "-F/etc/passwd", "host name", "", "a\nb"}  # what argv itself must refuse
GOOD_HOSTS = ["globus1", "anvil.rcac.purdue.edu", "login-4.rcc.uchicago.edu", "10.0.0.7", "my_alias"]


@pytest.mark.parametrize("bad", BAD_HOSTS)
def test_bad_hosts_are_rejected_everywhere(bad):
    with pytest.raises(ValueError):
        validate_host(bad)  # the model boundary rejects every shape
    if bad in OPTION_SHAPED:  # argv is exec'd (no shell): the target itself only has to refuse option/whitespace shapes
        with pytest.raises(ValueError):
            SshTarget(host=bad)
    with pytest.raises(Exception):  # noqa: B017 - pydantic ValidationError wraps the ValueError
        FacilityDetails(ssh_host=bad, interface="ib0", scheduler="slurm", scratch_root="/scratch",
                        env_setup="true", default_partition="main")


@pytest.mark.parametrize("good", GOOD_HOSTS)
def test_good_hosts_pass(good):
    assert validate_host(good) == good
    assert SshTarget(host=good).argv("true")[-2] == good


def test_argv_never_lets_the_destination_be_read_as_an_option():
    argv = SshTarget(host="globus1").argv("true")
    assert argv[argv.index("--") + 1] == "globus1"
    assert not any(o.startswith("StrictHostKeyChecking") for o in argv)  # your ssh's trust decides, not ours


def test_registry_entry_with_a_bad_host_or_slug_is_refused():
    seed = _seed_entry()
    CatalogEntry.model_validate(seed)  # the real seed is fine
    for field, bad in (("ssh_host", "-oProxyCommand=x"), ("id", "x;$(id)"), ("facility_key", "a b")):
        with pytest.raises(Exception):  # noqa: B017 - ValidationError
            CatalogEntry.model_validate({**seed, field: bad})


# ---- pinned login node: the key is checked against the alias the user trusted (A10) ----------------------------

def test_rebind_to_a_pinned_node_keeps_the_trusted_name_as_host_key_alias(monkeypatch):
    # known_hosts is keyed by the RESOLVED HostName: an ssh-config alias resolves through `ssh -G` (live 2026-09-04)
    monkeypatch.setattr(remote, "_ssh_config", lambda h: {"hostname": "anvil.rcac.purdue.edu"} if h == "anvil" else {})
    cli = RemoteEndpointCLI(SshTarget(host="anvil", user="u"), "true")
    cli.rebind("login04.anvil.rcac.purdue.edu")
    argv = cli.target.argv("true")
    assert cli.target.host == "login04.anvil.rcac.purdue.edu"
    assert "HostKeyAlias=anvil.rcac.purdue.edu" in argv
    cli.rebind("login05.anvil.rcac.purdue.edu")  # a second pin still verifies against the ORIGINAL trusted name
    assert "HostKeyAlias=anvil.rcac.purdue.edu" in cli.target.argv("true")


@pytest.mark.client_view   # the real `ssh -G` reader, its subprocess failing
def test_ssh_route_falls_back_to_the_name_itself(monkeypatch):
    import subprocess

    monkeypatch.setattr(subprocess, "run", lambda *a, **k: (_ for _ in ()).throw(FileNotFoundError("no ssh")))
    route = remote._ssh_route("anvil")
    assert (route.hostname, route.port, route.proxied) == ("anvil", 22, False)   # as ssh would: the name, port 22


# ---- the user's paste-and-run line is quoted (A4 / C-9) --------------------------------------------------------

def test_preauth_command_is_shell_safe():
    cmd = SshTarget(host="mid.way", user="gu s", control_dir="/tmp/c m").preauth_command()
    tokens = shlex.split(cmd)  # round-trips: every token quoted, nothing is a shell metacharacter
    assert tokens[-1] == "gu s@mid.way" and "--" in tokens and "ControlPath=/tmp/c m/%C" in tokens


# ---- unknown / changed host key is explained, not swallowed as CANNOT REACH -----------------------------------

def test_unknown_host_key_is_explained_with_the_user_terminal_remedy():
    exc = RuntimeError("remote list failed: Host key verification failed.")
    msg = _explain_provision_error(exc, host="new.host.edu", user="me")
    assert msg.startswith("UNKNOWN HOST KEY for new.host.edu")
    assert "ssh me@new.host.edu" in msg and "Nothing was started" in msg
    assert ".." not in msg  # OpenSSH's line ends with a full stop already (live 2026-09-04)


def test_changed_host_key_says_changed():
    exc = RuntimeError("seed storage.db (mkdir) failed: @@@ WARNING: REMOTE HOST IDENTIFICATION HAS CHANGED! @@@")
    msg = _explain_provision_error(exc, host="anvil.rcac.purdue.edu")
    assert msg.startswith("UNKNOWN HOST KEY") and "CHANGED" in msg


# ---- first contact is visible in the transcript (A2 / C-1) ---------------------------------------------------

def test_first_contact_note_names_user_host_and_env_setup(monkeypatch):
    class _Fac:
        cli = RemoteEndpointCLI(SshTarget(host="anvil.rcac.purdue.edu", user="alice"), "module load python; . ~/v/bin/activate")

    monkeypatch.delenv("HPC_BRIDGE_SSH_HOST", raising=False)
    note = _first_contact_note(_Fac())
    assert note.startswith("first contact over SSH: alice@anvil.rcac.purdue.edu")
    assert "module load python" in note and "pinned" not in note
    monkeypatch.setenv("HPC_BRIDGE_SSH_HOST", "anvil.rcac.purdue.edu")
    assert "pinned by HPC_BRIDGE_SSH_HOST" in _first_contact_note(_Fac())


def test_first_contact_note_is_empty_for_a_facility_without_ssh():
    assert _first_contact_note(object()) == ""


# ---- connect_facility refuses a bad ssh_host before any ssh (A3 / C-2) -----------------------------------------

async def test_connect_facility_refuses_a_bad_ssh_host_without_touching_ssh(monkeypatch):
    from hpc_bridge import connect
    from hpc_bridge.context import AppCtx

    calls = []

    async def spy(*a, **k):
        calls.append(a)
        return (0, "", "")

    monkeypatch.setattr(remote, "ssh_exec", spy)
    from hpc_bridge.profile import Profile
    from tests.fakes import FakeFacility

    app = AppCtx(facility=FakeFacility(), profile=Profile())
    app.login_flow = None

    async def _no_login(*a, **k):
        raise AssertionError("login must not run")

    res = await connect._connect_facility(app, "x", ssh_host="-oProxyCommand=touch /tmp/p", run_login=_no_login)
    assert res.phase == "failed" and "invalid login host" in (res.notice or "")
    assert calls == []


# ---- the /tmp ControlMaster fallback does not follow a planted symlink (B-04) ---------------------------------

def test_control_dir_fallback_skips_a_symlink_squat(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "_CONTROL_PATH_BUDGET", 60)
    home = tmp_path / "h"
    (home / ".hpc-bridge").mkdir(parents=True)
    victim = tmp_path / "elsewhere"
    victim.mkdir()
    os.symlink(victim, home / ".hpc-bridge" / "cm")  # the attacker's symlink at our predictable name
    monkeypatch.setattr(config.Path, "home", staticmethod(lambda: home))
    chosen = config._short_control_dir("x" * 200)
    assert chosen != str(home / ".hpc-bridge" / "cm")
    assert not (os.path.lexists(chosen) and stat.S_ISLNK(os.lstat(chosen).st_mode))


# ---- registry cache: a definitive miss forgets; only a transport failure serves the offline copy (C-3) ---------

class _NotFound(Exception):
    http_status = 404


class _Client:
    def __init__(self, subject=None, search=None, fail=None):
        self.subject, self.search, self.fail = subject, search, fail

    def get_subject(self, index, subject):
        if self.fail:
            raise self.fail
        if self.subject is None:
            raise _NotFound("404")
        return {"entries": [{"content": self.subject}]}

    def post_search(self, index, q):
        if self.fail:
            raise self.fail
        return {"gmeta": self.search or []}




async def test_registry_404_forgets_the_cached_copy(tmp_path):
    from hpc_bridge.catalog.search import SearchCatalog

    cat = SearchCatalog("idx", _Client(subject=_seed_entry()), tmp_path)
    assert (await cat.get("anvil")) is not None  # live hit: cached under every name it was asked by
    assert any(tmp_path.iterdir())
    for f in tmp_path.iterdir():
        assert (f.stat().st_mode & 0o077) == 0  # 0600
    cat._client = _Client(subject=None)  # the curator retracts it: a clean 404
    assert (await cat.get("anvil")) is None  # not served from the cache…
    assert not (tmp_path / "anvil.json").exists()  # …and the copy is gone


async def test_registry_outage_still_serves_the_cached_copy(tmp_path):
    from hpc_bridge.catalog.search import SearchCatalog

    cat = SearchCatalog("idx", _Client(subject=_seed_entry()), tmp_path)
    assert (await cat.get("anvil")) is not None
    cat._client = _Client(fail=ConnectionError("network down"))
    assert (await cat.get("anvil")) is not None  # offline copy: the one legitimate use of the cache


# ---- supply chain: the server runs against the lockfile; the remote install is pinned (C-6) -------------------

def test_mcp_launch_is_locked():
    c = json.loads(open(".mcp.json").read())  # noqa: SIM115
    args = c["mcpServers"]["endpoint"]["args"]
    assert args[:2] == ["run", "--locked"]


def test_remote_endpoint_install_is_pinned_to_the_sdk_version():
    # the venv hpc-bridge builds on the login node carries this client's endpoint version (keyed path + install pin)
    from importlib.metadata import version

    from hpc_bridge import discovery
    from hpc_bridge.facility import endpoint_venv

    gce = version("globus-compute-sdk")
    assert f"-endpoint-{gce}-py" in discovery._UV_ENV_SETUP
    mv = endpoint_venv.managed_venv(discovery._UV_ENV_SETUP.replace("{venv}", "/home/u/hpc-bridge/gce-venv"))
    assert mv is not None and mv.gce == gce
    script = endpoint_venv.build_script(mv, token="t", method="uv", gce=mv.gce, python=mv.python,
                                        sdk=endpoint_venv.client_sdk())
    assert f"'globus-compute-endpoint=={gce}'" in script and f"'globus-sdk=={version('globus-sdk')}'" in script


# ---- the identity that landed is named (B-02) -------------------------------------------------------------------

async def test_logged_in_notice_names_the_identity(monkeypatch):
    from hpc_bridge import login_gate

    monkeypatch.setattr(login_gate, "globus_identity_label", lambda: "alice@uni.edu")
    assert await login_gate._as_identity() == " as alice@uni.edu"
    monkeypatch.setattr(login_gate, "globus_identity_label", lambda: (_ for _ in ()).throw(RuntimeError("offline")))
    assert await login_gate._as_identity() == ""


def test_sync_helpers_are_importable():  # keeps `asyncio`/`subprocess` imports honest for the async tests above
    assert asyncio and subprocess


# ---- teardown wipes ONLY the token store hpc-bridge seeded (B-03, refined) ------------------------------------

def _bootstrap_parts(tmp_path, monkeypatch, *, remote_db_present):
    from hpc_bridge.facility.remote import SlurmFacility
    from hpc_bridge.state import LoginNodeStore
    from tests.test_remote_facility import _BootstrapCLI, _no_endpoints, _profile

    cli = _BootstrapCLI(status=None, remote_db_present=remote_db_present)
    wiped = []

    async def _wipe(name=None):
        wiped.append(True)
        return True

    cli.wipe_storage_db = _wipe
    made = tmp_path / "trimmed.db"
    made.write_bytes(b"db")
    monkeypatch.setattr(remote, "build_minimal_storage_db", lambda **kw: made)
    store = LoginNodeStore(tmp_path / "endpoints.json")
    fac = SlurmFacility(_profile(), cli=cli, client_factory=_no_endpoints, store=store, alias="anvil.rcac.purdue.edu")
    return fac, cli, store, wiped


async def test_teardown_wipes_the_store_hpc_bridge_seeded(tmp_path, monkeypatch):
    from hpc_bridge.profile import Profile

    fac, cli, store, wiped = _bootstrap_parts(tmp_path, monkeypatch, remote_db_present=False)
    handle = await fac.bootstrap(Profile(mode="interactive"))
    assert cli.seeded is not None  # we placed it…
    assert store.get(alias="anvil.rcac.purdue.edu", name=fac.profile.endpoint_name).seeded_credentials is True
    await fac.teardown(handle.endpoint_id, wipe_credentials=True)
    assert wiped == [True]  # …so teardown removes it


async def test_teardown_never_wipes_a_store_that_was_already_there(tmp_path, monkeypatch):
    from hpc_bridge.profile import Profile

    fac, cli, _store, wiped = _bootstrap_parts(tmp_path, monkeypatch, remote_db_present=True)
    handle = await fac.bootstrap(Profile(mode="interactive"))
    assert cli.seeded is None  # the login node could already authenticate: not ours
    await fac.teardown(handle.endpoint_id, wipe_credentials=True)
    assert wiped == []  # a shared account's credential survives our teardown


async def test_teardown_in_a_later_session_reads_the_record(tmp_path, monkeypatch):
    from hpc_bridge.facility.remote import SlurmFacility
    from hpc_bridge.profile import Profile
    from tests.test_remote_facility import _BootstrapCLI, _no_endpoints, _profile

    fac, _cli, store, _ = _bootstrap_parts(tmp_path, monkeypatch, remote_db_present=False)
    handle = await fac.bootstrap(Profile(mode="interactive"))
    # a new process: no in-memory flag, only the endpoint record
    cli2 = _BootstrapCLI(status="running", remote_db_present=True)
    wiped = []

    async def _wipe(name=None):
        wiped.append(True)
        return True

    cli2.wipe_storage_db = _wipe
    fac2 = SlurmFacility(_profile(), cli=cli2, client_factory=_no_endpoints, store=store, alias="anvil.rcac.purdue.edu")
    await fac2.teardown(handle.endpoint_id, wipe_credentials=True)
    assert wiped == [True]


def test_old_endpoint_records_load_without_the_new_field(tmp_path):
    import json

    from hpc_bridge.state import LoginNodeStore

    p = tmp_path / "endpoints.json"
    p.write_text(json.dumps({"a::n": {"endpoint_id": "e", "login_host": "h", "alias": "a", "user": None,
                                       "key_path": None, "name": "n", "provisioned_at": "t"}}))
    rec = LoginNodeStore(p).get(alias="a", name="n")
    assert rec is not None and rec.seeded_credentials is False  # unknown ⇒ never wipe


# ---- consent is per conversation; a fresh bootstrap is proven and is not a "reuse" (live 2026-09-04) ----------

def _app():
    from hpc_bridge.context import AppCtx
    from hpc_bridge.profile import Profile
    from tests.fakes import FakeFacility

    return AppCtx(facility=FakeFacility(), profile=Profile())


def test_proven_commit_counts_an_endpoint_this_session_bootstrapped(monkeypatch, tmp_path):
    from hpc_bridge import binding, connect
    from hpc_bridge.models import FacilityDetails
    from hpc_bridge.state import FacilityStore

    store = FacilityStore(tmp_path / "facilities.json")
    monkeypatch.setattr(binding, "_facility_store", lambda: store)
    details = FacilityDetails(ssh_host="h.example.edu", interface="ib0", env_setup="true",
                              scratch_root="/s/{user}", partition="main").model_dump(mode="json")
    app = _app()
    app.state.reused, app.state.endpoint_id = True, "eid-A"  # the just-started endpoint, re-found online next connect
    app.bootstrapped_endpoints["eid-A"] = "byo"  # …but THIS session started it, for this facility
    app.pending_facility_cache["byo"] = ("h.example.edu", details)
    connect._commit_proven_facility(app, "byo")
    assert store.get("h.example.edu") is not None  # proven: the canary ran on these details
    app2 = _app()
    app2.state.reused = True  # reattached to an endpoint from BEFORE this session: proves nothing
    app2.pending_facility_cache["x"] = ("other.example.edu", details)
    connect._commit_proven_facility(app2, "x")
    assert store.get("other.example.edu") is None


def test_reuse_note_distinguishes_our_own_fresh_start_from_a_real_reuse():
    from hpc_bridge import connect

    app = _app()
    app.state.endpoint_id = "eid-A"
    assert connect._reuse_note(app, True, object()).startswith("reused the already-online endpoint")
    app.bootstrapped_endpoints["eid-A"] = "f"
    assert connect._reuse_note(app, True, object()).startswith("reconnected to the endpoint this session started")
    assert connect._reuse_note(app, False, object()) == ""  # no cli on a bare object: no first-contact note


async def test_proposal_notice_forbids_reprobing_and_remembered_consent(monkeypatch):
    from hpc_bridge import connect
    from hpc_bridge.models import FacilityDetails

    draft = FacilityDetails(ssh_host="h.example.edu", interface="ib0", env_setup="true",
                            scratch_root="/s/{user}", partition="main")

    async def fake_discover(target):
        return draft, ["interface: guessed"]

    monkeypatch.setattr(connect, "discover_facility_details", fake_discover)
    res = await connect._propose_or_ask("f", "h.example.edu", "ask")
    assert res.phase == "proposed_facility_details"
    assert "do NOT re-probe" in res.notice and "THIS conversation" in res.notice


async def test_silent_login_path_names_the_identity(monkeypatch):
    from hpc_bridge import binding, connect, login_gate, warmth
    from tests.fakes import FakeFacility

    class _Flow:
        error = None

        def login_required(self):
            return True

    async def landed(flow, mode=None):
        return object(), "done"

    async def ident():
        return " as alice@uni.edu"

    monkeypatch.setattr(login_gate, "_start_login_and_wait", landed)
    monkeypatch.setattr(login_gate, "_as_identity", ident)
    f = FakeFacility()
    monkeypatch.setattr(binding, "_facility_from_entry", lambda entry, *, account, **_: f)

    async def provision(app, shape, **kw):
        return "provisioning"

    monkeypatch.setattr(warmth, "_provision", provision)
    from hpc_bridge.models import FacilityDetails

    details = FacilityDetails(ssh_host="h.example.edu", interface="ib0", env_setup="true",
                              scratch_root="/s/{user}", partition="main")
    app = _app()
    app.login_flow = _Flow()

    async def _no_login_runner(*a, **k):
        raise AssertionError("not reached")

    res = await connect._connect_facility(app, "byo", details=details, run_login=_no_login_runner)
    assert res.notice.startswith("Globus login landed as alice@uni.edu. "), res.notice


# ---- teardown really deletes, and the tool reports what happened (live 2026-09-04) ------------------------------

async def test_teardown_deletes_the_endpoint_and_its_worker_dirs_and_reports(tmp_path, monkeypatch):
    from hpc_bridge.facility.remote import SlurmFacility
    from hpc_bridge.state import EndpointRecord, LoginNodeStore
    from tests.test_remote_facility import _FakeRemoteCLI, _kinds, _profile

    cli = _FakeRemoteCLI()
    store = LoginNodeStore(tmp_path / "e.json")
    store.put(EndpointRecord(endpoint_id="eid-1", login_host=None, alias="a", user="u", key_path=None,
                             name="hpc-bridge", provisioned_at="t", seeded_credentials=True))
    fac = SlurmFacility(_profile(), cli=cli, store=store, alias="a")
    report = await fac.teardown("eid-1", wipe_credentials=True)
    kinds = _kinds(cli)
    assert kinds.index("stop") < kinds.index("delete") and ("delete", "hpc-bridge") in cli.calls
    assert ("remove_uep_dirs", "eid-1") in cli.calls and ("wipe", "hpc-bridge") in cli.calls
    assert report == {"stopped": True, "deleted": True, "credentials_wiped": True, "ssh_kept": "",
                      "ssh_failed": False, "error": "", "delete_error": ""}  # every word measured (fake: stop rc 0, wipe ok)
    # the shared SSH connection is never closed: the user's terminal, another session or a sweep may ride it (2026-12-11)
    assert ("close",) not in cli.calls
    assert store.get(alias="a", name="hpc-bridge") is None  # the record goes with the endpoint


async def test_bootstrap_persists_the_seeded_flag_even_without_a_routable_pin(tmp_path, monkeypatch):
    from hpc_bridge.facility.remote import SlurmFacility
    from hpc_bridge.profile import Profile
    from hpc_bridge.state import LoginNodeStore
    from tests.test_remote_facility import _BootstrapCLI, _no_endpoints, _profile

    class _NoPinCLI(_BootstrapCLI):
        async def start(self, name):
            self.calls.append(("start", name))
            return ("fake-eid", None, None)  # e.g. `hostname -f` is a single label: nothing routable to pin

    cli = _NoPinCLI(status=None, remote_db_present=False)
    made = tmp_path / "trimmed.db"
    made.write_bytes(b"db")
    monkeypatch.setattr(remote, "build_minimal_storage_db", lambda **kw: made)
    store = LoginNodeStore(tmp_path / "e.json")
    fac = SlurmFacility(_profile(), cli=cli, client_factory=_no_endpoints, store=store, alias="globus1")
    await fac.bootstrap(Profile(mode="interactive"))
    rec = store.get(alias="globus1", name=fac.profile.endpoint_name)
    assert rec is not None and rec.login_host is None and rec.seeded_credentials is True
    # a NEW facility object (connect rebuilds one per call) still knows we seeded it
    fac2 = SlurmFacility(_profile(), cli=_BootstrapCLI(status="running", remote_db_present=True),
                         client_factory=_no_endpoints, store=store, alias="globus1")
    assert fac2._seeded_by_us() is True


async def test_teardown_tool_notice_reflects_the_report(monkeypatch):
    from hpc_bridge import server
    from hpc_bridge.context import AppCtx, ShapeRuntime
    from hpc_bridge.lifecycle import EndpointState
    from hpc_bridge.models import ShellOutcome
    from hpc_bridge.profile import Profile
    from tests.fakes import FakeFacility

    async def fake_run_shell(a, command, session_id="default", shape="compute"):
        return ShellOutcome(phase="complete", exit_code=0, stdout="released 1\n", block_state="warm")

    monkeypatch.setattr("hpc_bridge.commands._run_shell", fake_run_shell)

    for report, expect in (({"deleted": True, "credentials_wiped": True}, ("deleted", "removed")),
                           ({"deleted": False, "credentials_wiped": False}, ("DELETE FAILED", "no token store of ours")),
                           # the connection the teardown used is left open, never closed (2026-12-11): the notice
                           # says so, with how to close it now
                           ({"deleted": True, "credentials_wiped": True, "ssh_kept": "ssh -O exit -- h.example.edu"},
                            # the command is the user's: an agent that ran it would end the user's sign-in (review)
                            ("deleted", "shared SSH connection was left open", "never close it yourself",
                             "they run `ssh -O exit -- h.example.edu` in their own terminal"))):
        class _F(FakeFacility):
            async def teardown(self, eid, *, wipe_credentials=False, _r=report):
                return _r

        app = AppCtx(facility=_F(), profile=Profile(), state=EndpointState(endpoint_id="eid-1"))
        app.shapes["login"] = ShapeRuntime(user_endpoint_config={"provider_type": "LocalProvider"})
        res = await server._teardown_endpoint(app)
        assert all(e in (res.notice or "") for e in expect), res.notice
        assert "was closed" not in (res.notice or "")   # never claim a close: there is none
        if not report.get("ssh_kept"):
            assert "SSH connection" not in (res.notice or "")  # no shared connection (multiplexing off): nothing said


def test_bootstrap_timeout_is_explained_not_bare():
    # Expanse live 2026-09-04: the first connect's toolchain install exceeded the ssh timeout and the agent saw
    # "hpc-bridge error: TimeoutError: " — nothing to act on.
    msg = _explain_provision_error(TimeoutError(), host="login.expanse.sdsc.edu")
    assert msg.startswith("TIMED OUT waiting for the login node login.expanse.sdsc.edu")
    assert "endpoint venv is stopped and never takes the venv's place" in msg and "connect_facility again" in msg


async def test_bootstrap_steps_use_the_long_ssh_timeout(monkeypatch):
    from tests.test_remote_facility import LONG_NAME, WIDE_LIST

    seen = []

    async def fake(target, cmd, **kw):
        seen.append((cmd.split("globus-compute-endpoint ")[-1][:12], kw.get("timeout")))
        return (0, WIDE_LIST if "endpoint list" in cmd else "HPCB_HOST=h\n", "")

    monkeypatch.setattr(remote, "ssh_exec", fake)
    cli = RemoteEndpointCLI(SshTarget("h", "u", "k"), "true")
    await cli.whoami()
    await cli.configure(LONG_NAME)
    await cli.start(LONG_NAME)
    long = [t for c, t in seen if c.startswith(("whoami", "configure", "start"))]
    assert long and all(t == remote._BOOTSTRAP_SSH_S for t in long), seen
    assert [t for c, t in seen if c.startswith("list")] and all(t != remote._BOOTSTRAP_SSH_S for c, t in seen if c.startswith("list"))


# ---- teardown/delete + seed record hardening (Expanse live, 2026-09-04) ----------------------------------------

async def test_delete_waits_for_stop_to_land_then_forces(monkeypatch):
    from tests.test_remote_facility import LONG_NAME, WIDE_LIST

    calls = []
    state = {"running": 2}  # `status` reads running twice, then stopped

    async def fake(target, cmd, **kw):
        calls.append(cmd)
        if "endpoint list" in cmd:
            if state["running"] > 0:
                state["running"] -= 1
                return (0, WIDE_LIST, "")
            return (0, "No endpoints configured!\n", "")
        if "delete --yes" in cmd and state["running"] > 0:
            return (1, "", "WARNING … Endpoint 3ef7 is currently running.  To proceed with deletion, first stop the endpoint")
        return (0, "> Endpoint deleted", "")

    async def no_sleep(s):
        pass

    monkeypatch.setattr(remote, "ssh_exec", fake)
    monkeypatch.setattr(remote, "_sleep", no_sleep)
    cli = RemoteEndpointCLI(SshTarget("h", "u", "k"), "true")
    assert await cli.delete(LONG_NAME) is True
    deletes = [c for c in calls if "delete --yes" in c]
    assert len(deletes) == 2 and "--force" not in deletes[-1]  # the daemon exited: no force needed


async def test_delete_forces_when_the_daemon_never_exits(monkeypatch):
    from tests.test_remote_facility import LONG_NAME, WIDE_LIST

    calls = []

    async def fake(target, cmd, **kw):
        calls.append(cmd)
        if "endpoint list" in cmd:
            return (0, WIDE_LIST, "")
        if "--force" in cmd:
            return (0, "deleted", "")
        return (1, "", "Endpoint is currently running.")

    async def no_sleep(s):
        pass

    monkeypatch.setattr(remote, "ssh_exec", fake)
    monkeypatch.setattr(remote, "_sleep", no_sleep)
    cli = RemoteEndpointCLI(SshTarget("h", "u", "k"), "true")
    assert await cli.delete(LONG_NAME) is True
    assert any("--yes --force" in c for c in calls)


async def test_seed_is_recorded_before_provision_so_an_aborted_bootstrap_cannot_orphan_it(tmp_path, monkeypatch):
    from hpc_bridge.facility.remote import SlurmFacility
    from hpc_bridge.profile import Profile
    from hpc_bridge.state import LoginNodeStore
    from tests.test_remote_facility import _BootstrapCLI, _no_endpoints, _profile

    class _DiesAfterSeed(_BootstrapCLI):
        async def configure(self, name, multi_user=False):
            raise TimeoutError()  # the first-connect toolchain install outran the ssh timeout

    cli = _DiesAfterSeed(status=None, remote_db_present=False)
    made = tmp_path / "t.db"
    made.write_bytes(b"db")
    monkeypatch.setattr(remote, "build_minimal_storage_db", lambda **kw: made)
    store = LoginNodeStore(tmp_path / "e.json")
    fac = SlurmFacility(_profile(), cli=cli, client_factory=_no_endpoints, store=store, alias="login.expanse.sdsc.edu")
    with pytest.raises(TimeoutError):
        await fac.bootstrap(Profile(mode="interactive"))
    rec = store.get(alias="login.expanse.sdsc.edu", name=fac.profile.endpoint_name)
    assert rec is not None and rec.seeded_credentials is True and rec.endpoint_id == ""
    # the NEXT run finds the store present (whoami ok) yet still knows it is ours
    fac2 = SlurmFacility(_profile(), cli=_BootstrapCLI(status="running", remote_db_present=True),
                         client_factory=_no_endpoints, store=store, alias="login.expanse.sdsc.edu")
    await fac2.bootstrap(Profile(mode="interactive"))
    assert fac2._seeded_by_us() is True


# ---- #219: the store a failed first bring-up seeded, removed by a teardown with no endpoint id ------------------------

def _login_node_shell(home):
    """ssh_exec as the login node runs it: the script in a local sh, `home` as $HOME (the shared home)."""
    async def fake(target, script, *, login=False, stdin=None, timeout=120.0):
        p = subprocess.run(["/bin/sh", "-c", script], env={"HOME": str(home), "PATH": os.environ.get("PATH", "")},
                           capture_output=True, text=True)
        return p.returncode, p.stdout, p.stderr
    return fake


@pytest.mark.skipif(os.name == "nt", reason="the login node is a POSIX shell")
@pytest.mark.parametrize("linked", [False, True])
@pytest.mark.parametrize("owner", ["hpc-bridge-x", "hpc-bridge-other"])
async def test_the_left_store_is_removed_only_while_no_endpoint_in_that_home_has_a_pid_file(tmp_path, monkeypatch,
                                                                                           owner, linked):
    # the store is the home's, shared by every endpoint there: a manager of ANY name may run on it (review round 1, #3).
    # `linked`: ~/.globus_compute a symlink to project space (a small home quota) — `find` does not descend into a
    # symlinked starting point unless told to, and saw no pid file there (review round 3, #2)
    home = tmp_path / "home"
    gc = (tmp_path / "project" / "globus_compute") if linked else home / ".globus_compute"
    home.mkdir()
    if linked:
        gc.mkdir(parents=True)
        (home / ".globus_compute").symlink_to(gc)
    (gc / "hpc-bridge-x").mkdir(parents=True, exist_ok=True)
    (gc / owner).mkdir(exist_ok=True)
    db = gc / "storage.db"
    db.write_text("the store hpc-bridge placed")
    monkeypatch.setattr(remote, "ssh_exec", _login_node_shell(home))
    cli = RemoteEndpointCLI(SshTarget("login.example.edu", "u", None), "true")
    (gc / owner / "daemon.pid").write_text("4242")   # a manager may run there, on that store: touched just now
    verdict, said = await cli.wipe_storage_db_if_stopped("hpc-bridge-x")
    assert verdict == "manager" and db.exists(), said
    assert said == f"~/.globus_compute/{owner}/daemon.pid was touched within the last 3 minutes", said
    (gc / owner / "daemon.pid").unlink()
    assert await cli.wipe_storage_db_if_stopped("hpc-bridge-x") == ("removed", "")
    assert not db.exists()
    assert await cli.wipe_storage_db_if_stopped("hpc-bridge-x") == ("removed", "")   # nothing there: rm -f, still ok
    with pytest.raises(ValueError):
        await cli.wipe_storage_db_if_stopped("x; rm -rf ~")


@pytest.mark.skipif(os.name == "nt", reason="the login node is a POSIX shell")
async def test_a_stale_pid_file_a_killed_worker_left_never_keeps_the_store_for_good(tmp_path, monkeypatch):
    # review round 2, #2: a uep.*/daemon.pid a force-killed worker left (#37: `clean_uep_pidfiles`), of an endpoint long
    # deleted, refused every teardown, and the way out it named did not apply. A live instance touches its pid file
    # every 15 s (globus-compute counts one stale after three heartbeats, 90 s by default): one untouched for 3 minutes
    # is stale, and ignored; a fresher one refuses, naming the file and the manual step.
    from hpc_bridge import connect, server
    from hpc_bridge.context import AppCtx
    from hpc_bridge.facility.remote import SlurmFacility
    from hpc_bridge.profile import Profile
    from hpc_bridge.state import EndpointRecord, LoginNodeStore
    from tests.test_remote_facility import _profile

    home = tmp_path / "home"
    gc = home / ".globus_compute"
    pid = gc / "uep.0b6e5c1a-1111-2222-3333-444455556666.abcdef" / "daemon.pid"
    pid.parent.mkdir(parents=True)
    pid.write_text("99999")
    db = gc / "storage.db"
    db.write_text("store")
    monkeypatch.setattr(remote, "ssh_exec", _login_node_shell(home))
    monkeypatch.setattr(connect, "_master_alive", lambda t: True)
    store = LoginNodeStore(tmp_path / "e.json")
    store.put(EndpointRecord(endpoint_id="", login_host=None, alias="login.example.edu", user="u", key_path=None,
                             name="hpc-bridge", provisioned_at="t", seeded_credentials=True))
    fac = SlurmFacility(_profile(), cli=RemoteEndpointCLI(SshTarget("login.example.edu", "u", None), "true"),
                        store=store, alias="login.example.edu")
    app = AppCtx(facility=fac, profile=Profile())
    fresh = await server._teardown_endpoint(app)   # touched just now: it may be a live one
    assert db.exists() and "was NOT removed: ~/.globus_compute/uep.0b6e5c1a" in fresh.notice, fresh.notice
    assert ("If no globus-compute process runs there (a stale pid file a killed worker left), remove that file, then "
            "call teardown_endpoint again.") in fresh.notice, fresh.notice
    old = time.time() - 3600
    os.utime(pid, (old, old))   # untouched for an hour: no live instance's
    gone = await server._teardown_endpoint(app)
    assert not db.exists() and "was removed" in gone.notice, gone.notice


async def test_a_teardown_with_no_endpoint_removes_only_the_store_the_record_says_it_seeded(tmp_path, monkeypatch):
    from dataclasses import replace

    from hpc_bridge.facility.base import ConfigStepFailed
    from hpc_bridge.facility.remote import SlurmFacility
    from hpc_bridge.profile import Profile
    from hpc_bridge.state import LoginNodeStore
    from tests.test_remote_facility import _BootstrapCLI, _no_endpoints, _profile

    class _SeedsThenFails(_BootstrapCLI):
        def __init__(self):
            super().__init__(status=None, remote_db_present=False)
            self.wiped: list[str] = []

        async def configure(self, name, multi_user=False):
            raise ConfigStepFailed("remote configure failed: Lmod: the module(s) are unknown")

        async def wipe_storage_db_if_stopped(self, name):
            self.wiped.append(name)
            return "removed", ""

    made = tmp_path / "t.db"
    made.write_bytes(b"db")
    monkeypatch.setattr(remote, "build_minimal_storage_db", lambda **kw: made)
    store = LoginNodeStore(tmp_path / "e.json")
    cli = _SeedsThenFails()
    fac = SlurmFacility(_profile(), cli=cli, client_factory=_no_endpoints, store=store, alias="login.example.edu")
    with pytest.raises(ConfigStepFailed):
        await fac.bootstrap(Profile(mode="interactive"))
    assert fac.seeded_store() is True   # the seed was recorded before provision failed
    # a facility object built afresh (connect rebuilds it): the record alone says the store is ours
    fresh = SlurmFacility(_profile(), cli=cli, client_factory=_no_endpoints, store=store, alias="login.example.edu")
    report = await fresh.remove_seeded_store()
    assert report is not None and report["removed"] is True and cli.wiped == ["hpc-bridge"], report
    rec = store.get(alias="login.example.edu", name="hpc-bridge")
    assert rec is not None and rec.seeded_credentials is False   # the record says it is gone
    assert await fresh.remove_seeded_store() is None and cli.wiped == ["hpc-bridge"]   # a second call: nothing, no ssh
    # never a store the record does not say hpc-bridge placed: none recorded, not seeded, or seeded for another login
    store.put(replace(rec, seeded_credentials=True, user="someone-else"))
    assert fresh.seeded_store() is False and await fresh.remove_seeded_store() is None
    store.remove(alias="login.example.edu", name="hpc-bridge")
    assert await fresh.remove_seeded_store() is None and cli.wiped == ["hpc-bridge"]
    # a record that cannot be read is never "not ours": it raises, and the caller says it is not known
    (tmp_path / "e.json").write_text("{not json")
    with pytest.raises(OSError):
        await fresh.remove_seeded_store()


async def test_a_left_store_a_manager_may_use_is_kept_and_the_record_still_says_it_is_ours(tmp_path):
    from hpc_bridge.facility.remote import SlurmFacility
    from hpc_bridge.state import EndpointRecord, LoginNodeStore
    from tests.test_remote_facility import _BootstrapCLI, _profile

    class _ManagerThere(_BootstrapCLI):
        async def wipe_storage_db_if_stopped(self, name):
            return "manager", f"$HOME/.globus_compute/{name}/daemon.pid is there"

    store = LoginNodeStore(tmp_path / "e.json")
    cli = _ManagerThere()
    store.put(EndpointRecord(endpoint_id="", login_host=None, alias="login.example.edu", user=cli.target.user,
                             key_path=None, name="hpc-bridge", provisioned_at="t", seeded_credentials=True))
    report = await SlurmFacility(_profile(), cli=cli, store=store, alias="login.example.edu").remove_seeded_store()
    assert report is not None and report["removed"] is False and report["manager"] is True, report
    assert store.get(alias="login.example.edu", name="hpc-bridge").seeded_credentials is True   # kept: still ours


def test_allocating_notice_hints_at_rejection_on_a_facility_mep_after_five_minutes():
    from hpc_bridge.notices.block import _allocating_notice

    assert _allocating_notice("gpu-debug", 60, facility_mep=True) == "allocating nodes on 'gpu-debug'…"
    late = _allocating_notice("gpu-debug", 480, facility_mep=True)
    assert "Still allocating after 480s" in late and "missing resource request" in late
    assert "Still allocating" not in _allocating_notice("main", 480, facility_mep=False)  # SSH facilities can read squeue


def test_expanse_seed_validates_as_an_mfa_ssh_entry():
    import yaml

    from hpc_bridge.catalog.entry import CatalogEntry

    with open("src/hpc_bridge/catalog/seed/sdsc-expanse.yaml") as fh:
        (doc,) = yaml.safe_load(fh)
    e = CatalogEntry.model_validate(doc)
    assert e.ssh_host == "login.expanse.sdsc.edu" and e.auth_method == "mfa-otp" and e.compute_mep_uuid is None
    assert "astral.sh" in e.compute.env_setup and "{venv}" in e.compute.env_setup and e.account_required

