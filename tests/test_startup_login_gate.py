# tests/test_startup_login_gate.py — a session no connect_facility gated never reaches the Globus Compute SDK's own
# login. With no stored Globus login, building the SDK's Client (or an Executor, which builds one) runs its command-line
# login, whose input() reads stdin: in an MCP server that is the protocol channel, so the server stalls or the stream is
# corrupted. connect_facility gates on the stored login first; a startup pin (HPC_BRIDGE_MACHINE) or a local-dev
# endpoint (HPC_BRIDGE_ENDPOINT_ID) went straight to ensure_endpoint_up / run_shell, which ran no gate (found in the
# facility-routes review, 2026-12-08: a reviewer ran the real lifespan with an empty store and reached the prompt).
#
# Hermetic: the session is the real lifespan's, its Globus login a fake with none stored (the way tests/test_login*.py
# model it); every way into the SDK's login — its Client, its Executor, its command-line login flow, input() — records
# itself and raises, and so does any HTTP request or subprocess (no network, no SSH).
import asyncio
import subprocess
import uuid

import pytest
import requests

from hpc_bridge import binding, login, server, warmth
from hpc_bridge.context import AppCtx
from hpc_bridge.profile import Profile
from tests.fakes import FakeCatalog, fake_entry, fake_mep_entry
from tests.test_login_expired import _flow, _StoredApp, _ToolCtx

LINK = "Give the USER this link to open: https://auth.globus.org/"


@pytest.fixture
def sdk_login(monkeypatch, tmp_path):
    """The Globus Compute SDK on a machine with no stored login: every way into its interactive login records itself
    in the list this returns, and raises. No HTTP request and no subprocess either (no network, no SSH), and no token
    store: a LoginFlow built with the real app factory sees a fake app with no login."""
    import builtins

    import globus_compute_sdk
    from globus_sdk.login_flows import CommandLineLoginFlowManager

    reached: list[str] = []

    def trap(what):
        def _reached(*a, **k):
            reached.append(what)
            raise AssertionError(f"reached {what}: the Globus Compute SDK's interactive login, or the outside world")
        return _reached

    class _Client:  # its constructor's version check is an authenticated call: with no login, the SDK's own login
        def __init__(self, *a, **k):
            trap("Client()")()

    class _Executor:  # builds a Client of its own
        def __init__(self, *a, **k):
            trap("Executor()")()

    monkeypatch.setattr(globus_compute_sdk, "Client", _Client)
    monkeypatch.setattr(globus_compute_sdk, "Executor", _Executor)
    monkeypatch.setattr(CommandLineLoginFlowManager, "run_login_flow", trap("the command-line login"))
    monkeypatch.setattr(builtins, "input", trap("input()"))
    monkeypatch.setattr(requests.Session, "send", trap("an HTTP request"))
    monkeypatch.setattr(asyncio, "create_subprocess_exec", trap("a subprocess"))
    monkeypatch.setattr(subprocess, "Popen", trap("a subprocess"))
    monkeypatch.setattr(login, "_default_app_factory", lambda manager: _StoredApp(required=True))
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    return reached


def _no_login_flow():
    """The server's login flow on a machine with no stored login (paste mode: no browser is opened)."""
    return _flow(_StoredApp(required=True))


def _start(monkeypatch, route: str):
    """The environment of a server started on `route`, no Globus login stored: a facility endpoint pinned
    (HPC_BRIDGE_MACHINE of a registry entry with a compute_mep_uuid), an SSH facility pinned, or local dev
    (HPC_BRIDGE_ENDPOINT_ID alone: an endpoint the user runs). The shape a first call would ask for there."""
    for v in ("HPC_BRIDGE_MACHINE", "HPC_BRIDGE_ROUTE", "HPC_BRIDGE_SSH_HOST", "HPC_BRIDGE_PARTITION",
              "HPC_BRIDGE_ENDPOINT_ID", "HPC_BRIDGE_ACCOUNT"):
        monkeypatch.delenv(v, raising=False)
    monkeypatch.setattr(server, "LoginFlow", _no_login_flow)
    if route == "local-dev":
        monkeypatch.setenv("HPC_BRIDGE_ENDPOINT_ID", str(uuid.uuid4()))
        return "login"
    entry = fake_mep_entry() if route == "facility-endpoint" else fake_entry(id="anvil", facility_key="purdue")
    monkeypatch.setattr(binding, "make_catalog", lambda: FakeCatalog([entry]))
    monkeypatch.setenv("HPC_BRIDGE_MACHINE", entry.id)
    monkeypatch.setenv("HPC_BRIDGE_SSH_USER", "x-u")
    monkeypatch.setenv("HPC_BRIDGE_ACCOUNT", "abc123456")
    return "compute" if route == "facility-endpoint" else "login"


ROUTES = ["facility-endpoint", "ssh", "local-dev"]


@pytest.mark.parametrize("route", ROUTES)
async def test_a_first_ensure_endpoint_up_asks_for_the_login_and_never_reaches_the_sdk(sdk_login, monkeypatch, route):
    shape = _start(monkeypatch, route)
    async with server.lifespan(server.mcp) as app:
        eid = app.state.endpoint_id   # local dev: the user's own endpoint; a pin: none yet
        st = await server._ensure_endpoint_up(app, shape=shape, confirm_spend=True)
        assert sdk_login == [], sdk_login
        assert st.status == "down" and LINK in st.notice and "complete_login(code)" in st.notice, st
        assert "Nothing was sent or started" in st.notice and app.state.endpoint_id == eid
        assert app.login_flow.status() == "waiting"   # the login is armed: the link is live
        assert not any(rt.spend_confirmed for rt in app.shapes.values())   # nothing set by the refused call


@pytest.mark.parametrize("route", ROUTES)
async def test_a_first_run_shell_asks_for_the_login_and_never_reaches_the_sdk(sdk_login, monkeypatch, route):
    shape = _start(monkeypatch, route)
    async with server.lifespan(server.mcp) as app:
        if shape == "compute":   # a block the user already said yes to: run_shell goes straight to the endpoint
            warmth._shape_runtime(app, shape).spend_confirmed = True
        out = await server.run_shell("echo hi", _ToolCtx(app), shape=shape)
        assert sdk_login == [], sdk_login
        assert out.phase == "failed" and out.exit_code is None and LINK in out.notice, out
        assert "Nothing was sent or started" in out.notice
        assert app.login_flow.status() == "waiting"


async def test_the_link_names_the_pinned_facility_and_how_to_carry_on(sdk_login, monkeypatch):
    _start(monkeypatch, "facility-endpoint")
    async with server.lifespan(server.mcp) as app:
        st = await server._ensure_endpoint_up(app, confirm_spend=True)
    assert "A Globus login is needed before 'globus1' can be reached (first use" in st.notice
    assert "connect_facility" not in st.notice   # nothing to connect: the call itself carries on after the login


def test_a_browser_login_says_to_make_the_call_again():
    from hpc_bridge.login import LoginStart
    from hpc_bridge.notices.connect import _login_notice

    start = LoginStart(login_url="https://auth.globus.org/x", mode="browser", expires_at=0.0)
    gate = _login_notice(start, None, waited_s=90, resume=None)
    assert "just make this call again — nothing to paste" in gate and "the next call issues a fresh one" in gate
    assert "connect_facility" not in gate
    connect = _login_notice(start, None, waited_s=90)   # connect_facility's own words, unchanged
    assert "just call connect_facility again — nothing to paste" in connect
    assert "a new connect_facility issues a fresh one" in connect


async def test_a_pasted_code_says_to_make_the_call_that_asked_again(monkeypatch):
    from hpc_bridge import login_gate

    flow = _no_login_flow()
    monkeypatch.setattr(flow, "complete_with_code", lambda code: None)
    monkeypatch.setattr(login_gate, "globus_identity_label", lambda: "alice@uni.edu")
    app = AppCtx(facility=None, profile=Profile())
    app.login_flow = flow
    st = await login_gate._complete_login(app, "one-time-code")
    assert st.phase == "logged_in" and st.notice.startswith("Globus login complete as alice@uni.edu. Continue: ")
    assert "ensure_endpoint_up / run_shell whose notice carried the link" in st.notice


def _fake_session(flow):
    """A bound facility whose endpoint answers (no SDK behind it), with `flow` as its Globus login."""
    from tests.fakes import FakeFacility
    from tests.test_server import _FakeRunner, _Res

    fac = FakeFacility()
    fac.workers = 1
    app = AppCtx(facility=fac, profile=Profile())
    app.login_flow = flow
    app.runner_factory = lambda eid, user_endpoint_config=None, **_kw: _FakeRunner(eid, _Res(0, "hi\n", ""))
    return app


def _lands(monkeypatch):
    """No login stored, and the browser login the gate arms lands while the call waits (as alice@uni.edu)."""
    from hpc_bridge import login_gate

    store = _Store(present=False)

    async def landed(flow, mode=None):
        store.present = True
        return object(), "done"

    monkeypatch.setattr(login_gate, "_start_login_and_wait", landed)
    monkeypatch.setattr(login_gate, "globus_identity_label", lambda: "alice@uni.edu")
    return _flow(store)


async def test_a_login_that_lands_while_the_call_waits_carries_on_and_names_the_identity(sdk_login, monkeypatch):
    from tests.test_server import _FakeRunner, _Res

    app = _fake_session(_lands(monkeypatch))
    rt = warmth._shape_runtime(app, "login")
    old = rt.runner = _FakeRunner("fake-eid", _Res(0, "", ""))   # built on a token from before the login
    rt.runner_stale = False
    st = await server._ensure_endpoint_up(app, shape="login")
    assert st.status == "up" and st.notice.startswith("Globus login landed as alice@uni.edu. "), st
    assert rt.runner is not old   # a new login may be another identity: the runner built on the old token is not used
    again = await server._ensure_endpoint_up(app, shape="login")
    assert "Globus login landed" not in (again.notice or "")   # said once
    out = await server.run_shell("echo hi", _ToolCtx(app), shape="login")
    assert out.phase == "complete" and "Globus login landed" not in (out.notice or ""), out
    assert sdk_login == []


async def test_run_shell_says_a_login_that_landed_in_its_own_wait(sdk_login, monkeypatch):
    app = _fake_session(_lands(monkeypatch))
    out = await server.run_shell("echo hi", _ToolCtx(app), shape="login")
    assert out.phase == "complete" and out.notice.startswith("Globus login landed as alice@uni.edu. "), out
    assert sdk_login == []


class _Store(_StoredApp):
    """The non-prompting app over a store whose login can leave (a logout mid-process): `present` is read each time."""

    def __init__(self, present=True):
        super().__init__()
        self.present, self.reads = present, 0

    def login_required(self):
        self.reads += 1
        return not self.present


async def test_a_stored_login_is_read_at_each_call_that_reaches_globus_and_the_calls_go_on(sdk_login):
    store = _Store()
    app = _fake_session(_flow(store))
    for _ in range(3):
        st = await server._ensure_endpoint_up(app, shape="login")
        assert st.status == "up" and "Globus login" not in (st.notice or ""), st
        out = await server.run_shell("echo hi", _ToolCtx(app), shape="login")
        assert out.phase == "complete" and "Globus login" not in (out.notice or ""), out
    assert store.reads == 6   # never cached: a local SQLite read (under a millisecond) at each call
    assert app.login_flow.status() == "idle" and sdk_login == []


# ---- the login leaves mid-process (review round 1, item 1: a cached "present" went stale) ------------------------

async def test_a_login_that_leaves_mid_process_is_asked_for_again_at_the_next_call(sdk_login):
    store = _Store()
    app = _fake_session(_flow(store))
    assert (await server._ensure_endpoint_up(app, shape="login")).status == "up"
    store.present = False   # a logout (or the store replaced) while the server runs
    st = await server._ensure_endpoint_up(app, shape="login")
    assert st.status == "down" and LINK in st.notice and "Nothing was sent or started" in st.notice, st
    out = await server.run_shell("echo hi", _ToolCtx(app), shape="login")
    assert out.phase == "failed" and LINK in out.notice and "fix the config" not in out.notice, out
    assert app.login_flow.status() == "waiting" and sdk_login == []


class _LoginGoneRunner:
    """A runner whose Executor cannot be built: the login left between the gate's read and the Client's
    (login.require_stored_login raised in GlobusRunner._default_factory)."""

    def __init__(self, eid, user_endpoint_config=None, **_kw):
        self.endpoint_id, self.walltime, self.timeout = eid, 1780.0, 1.0

    async def canary(self, timeout=8.0):
        raise login.LoginNeededError(login.NO_LOGIN)


@pytest.mark.parametrize("tool", ["ensure_endpoint_up", "run_shell"])
async def test_a_client_builder_that_finds_no_login_is_answered_with_the_link_never_provisioning(sdk_login, tool):
    store = _Store()
    app = _fake_session(_flow(store))
    app.runner_factory = _LoginGoneRunner

    async def gone(*a, **k):   # the gate passed; then the store emptied before the Client was built
        store.present = False
        return True

    app.facility.manager_online = gone
    if tool == "ensure_endpoint_up":
        st = await server._ensure_endpoint_up(app, shape="login")
        assert st.status == "down" and LINK in st.notice, st
    else:
        st = await server.run_shell("echo hi", _ToolCtx(app), shape="login")
        assert st.phase == "failed" and LINK in st.notice and "provisioning" not in st.notice, st
    assert "LoginNeededError" not in st.notice and "fix the config" not in st.notice
    assert sdk_login == []


async def test_the_sdk_facing_reads_let_a_missing_login_out():
    """Below the gate, a Client builder's LoginNeededError is not a status hiccup (MEPFacility.manager_online read
    any error as "online"), a failed check (GlobusRunner.canary) or a web error to probe past over SSH
    (online_endpoint_named): each lets it out, for the caller to ask for a login."""
    from hpc_bridge.facility.mep import MEPFacility
    from hpc_bridge.facility.remote import online_endpoint_named
    from hpc_bridge.runner import GlobusRunner
    from tests.fakes import fake_mep_entry as _entry

    def refuse():
        raise login.LoginNeededError(login.NO_LOGIN)

    with pytest.raises(login.LoginNeededError):
        await MEPFacility.from_entry(_entry(), client_factory=refuse).manager_online("eid")
    with pytest.raises(login.LoginNeededError):
        await GlobusRunner("eid", executor_factory=refuse).canary()
    with pytest.raises(login.LoginNeededError):
        await online_endpoint_named("hpc-bridge-x", refuse)


# ---- the price comes first (review round 1, item 2: the maintainer's call) ---------------------------------------

@pytest.mark.parametrize("tool", ["ensure_endpoint_up", "run_shell", "reset_session"])
@pytest.mark.parametrize("route", ROUTES)
async def test_a_spend_question_needs_no_login(sdk_login, monkeypatch, route, tool):
    """With no login stored, a billed block's first call without confirm_spend answers needs_confirmation with the
    block's terms, as it always did: it starts nothing and reaches no Globus, so no login is armed or waited for."""
    _start(monkeypatch, route)
    async with server.lifespan(server.mcp) as app:
        ctx = _ToolCtx(app)
        if tool == "ensure_endpoint_up":
            st = await server.ensure_endpoint_up(ctx, shape="compute")
            phase = st.status
        elif tool == "run_shell":
            st = await server.run_shell("echo hi", ctx, shape="compute")
            phase = st.phase
        else:
            st = await server.reset_session(ctx, shape="compute")
            phase = st.phase
        assert phase == "needs_confirmation" and st.block is not None and "Globus login" not in (st.notice or ""), st
        assert app.login_flow.status() == "idle"   # no login armed, no browser opened, no wait
    assert sdk_login == []


# ---- stop_endpoint with no login (review round 1, item 3) --------------------------------------------------------

async def test_a_stop_with_no_login_answers_in_structure(sdk_login, monkeypatch):
    _start(monkeypatch, "local-dev")
    async with server.lifespan(server.mcp) as app:
        st = await server.stop_endpoint(_ToolCtx(app))
    assert st.status == "draining" and st.spend_stopped is not True, st
    assert st.notice.startswith("The stop could not run: no Globus login is stored") and "authenticate()" in st.notice
    assert "nothing on endpoint " in st.notice and "call stop_endpoint again" in st.notice
    assert sdk_login == []


async def test_a_stop_whose_step_meets_no_login_answers_in_structure(sdk_login, monkeypatch):
    app = _fake_session(_flow(_Store()))
    assert (await server._ensure_endpoint_up(app, shape="login")).status == "up"

    async def step(*a, **k):   # the stop's own check passed; the login left before one of its steps reached Globus
        raise login.LoginNeededError(login.NO_LOGIN)

    monkeypatch.setattr(server, "_stop_once", step)
    st = await server._stop_endpoint(app)
    assert st.status == "draining" and st.notice.startswith("The stop could not run"), st
    assert st.endpoint_id == app.state.endpoint_id and sdk_login == []


# ---- the words (review round 1, item 4) ----------------------------------------------------------------------------

async def test_a_teardown_with_no_login_says_it_once_with_no_double_stop(sdk_login, monkeypatch):
    _start(monkeypatch, "local-dev")
    async with server.lifespan(server.mcp) as app:
        st = await server.teardown_endpoint(_ToolCtx(app))
    assert st.notice.count("No Globus login is stored") == 1 and ".." not in st.notice, st.notice
    assert "LoginNeededError" not in st.notice and "Then call teardown_endpoint again" in st.notice
    assert sdk_login == []


def test_a_failed_dispatch_that_ends_its_own_sentence_is_not_ended_twice():
    from hpc_bridge.notices.block import _dispatch_error_suffix
    from hpc_bridge.runner import CanaryResult

    suffix = _dispatch_error_suffix(CanaryResult(ok=False, error="RuntimeError: the endpoint said no."))
    assert "said no. Not a queue wait" in suffix and ".." not in suffix


async def test_authenticates_browser_wait_says_to_call_authenticate_again(monkeypatch):
    from hpc_bridge import login_gate
    from hpc_bridge.login import LoginStart

    async def waiting(flow, mode=None):
        return LoginStart(login_url="https://auth.globus.org/x", mode="browser", expires_at=0.0), "waiting"

    monkeypatch.setattr(login_gate, "_start_login_and_wait", waiting)
    app = AppCtx(facility=None, profile=Profile())
    app.login_flow = _no_login_flow()
    st = await login_gate._authenticate(app)
    assert st.phase == "needs_login" and "just call authenticate again" in st.notice, st.notice
    assert "connect_facility" not in st.notice   # a pinned or local-dev session never had a connect


# ---- a landed login is said by the call that waited (review round 1, item 5) ---------------------------------------

async def test_a_login_that_lands_in_run_batchs_ensure_is_said_by_run_batch(sdk_login, monkeypatch):
    """run_batch's and submit_job's own ensure-ups (say_env=False) leave the landed login's words for their tools'
    answers, which `_say_env` closes: said by the call that waited, not by some later answer."""
    from hpc_bridge.models import BatchStatus, JobStatus

    app = _fake_session(_lands(monkeypatch))
    st = await server._ensure_endpoint_up(app, shape="login", say_env=False)   # as run_batch's ensure_up calls it
    assert st.status == "up" and "Globus login landed" not in (st.notice or "")
    out = server._say_env(app, BatchStatus(phase="admitting", notice="Admitted 1 row."))
    assert out.notice == "Globus login landed as alice@uni.edu. Admitted 1 row."
    assert server._say_env(app, JobStatus(phase="queued")).notice in (None, "")   # once
    assert sdk_login == []


async def test_an_unbound_session_is_told_to_connect_not_to_log_in(sdk_login):
    from hpc_bridge.binding import _default_local_facility

    app = AppCtx(facility=_default_local_facility(), profile=Profile())
    app.login_flow = _no_login_flow()
    st = await server._ensure_endpoint_up(app)
    out = await server.run_shell("echo hi", _ToolCtx(app))
    for notice in (st.notice, out.notice):
        assert "No facility connected" in notice and "Globus login" not in notice, notice
    assert app.login_flow.status() == "idle" and sdk_login == []


# ---- below the tools: no Compute Client is ever built on a store with no login -------------------------------------

def _builders():
    from hpc_bridge import connect
    from hpc_bridge.facility.local import LocalFacility
    from hpc_bridge.facility.mep import MEPFacility
    from hpc_bridge.facility.remote import SlurmFacility
    from hpc_bridge.runner import GlobusRunner

    return {
        "facility endpoint": lambda: MEPFacility._default_client(),
        "ssh facility": lambda: SlurmFacility._default_client(None),
        "local dev": lambda: asyncio.run(LocalFacility(cli=None).manager_online("eid")),
        "connect's reuse check": lambda: connect._endpoint_client(),
        "a runner's Executor": lambda: GlobusRunner("eid").executor(),
    }


@pytest.mark.parametrize("name", list(_builders()))
def test_no_compute_client_is_built_with_no_stored_login(sdk_login, name):
    """Every Compute SDK Client the server builds (the facilities' status and template reads, connect's reuse check, a
    runner's Executor) is refused when no login is stored — a path no tool gate covers says so, never prompts."""
    with pytest.raises(login.LoginNeededError, match="authenticate"):
        _builders()[name]()
    assert sdk_login == []


@pytest.mark.parametrize("name", list(_builders()))
def test_with_a_stored_login_the_client_is_built_as_before(sdk_login, monkeypatch, name):
    import globus_compute_sdk

    built = []

    class _Client:
        def __init__(self, *a, **k):
            built.append(("Client", a, k))

        def get_endpoint_status(self, eid):
            return {"status": "online"}

    class _Executor(_Client):
        def __init__(self, *a, **k):
            built.append(("Executor", a, k))

    monkeypatch.setattr(login, "_default_app_factory", lambda manager: _StoredApp())
    monkeypatch.setattr(globus_compute_sdk, "Client", _Client)
    monkeypatch.setattr(globus_compute_sdk, "Executor", _Executor)
    _builders()[name]()
    assert len(built) == 1 and built[0][1] == () and set(built[0][2]) <= {"endpoint_id", "user_endpoint_config"}


async def test_a_bootstrap_with_no_stored_login_makes_no_ssh(sdk_login):
    """warmth._provision's gate before a bootstrap: a MISSING login stops it too (check_stored_login says only
    'unchecked' for one), so nothing is copied to the login node and no reuse check builds a Client."""
    from tests.test_login_expired import _BootstrapFacility

    app = AppCtx(facility=_BootstrapFacility(), profile=Profile())
    app.login_flow = _no_login_flow()
    with pytest.raises(login.LoginNeededError):
        await warmth._provision(app, "login")
    assert app.facility.bootstraps == 0 and sdk_login == []


def test_a_needed_login_is_its_own_answer():
    from hpc_bridge.notices.phrases import _hpc_bridge_error

    notice = _hpc_bridge_error(login.LoginNeededError(login.NO_LOGIN))
    assert notice.startswith("No Globus login is stored") and "authenticate()" in notice
    assert "nothing was sent" in notice and "LoginNeededError" not in notice
