import asyncio
import base64
import json
from pathlib import Path

import jinja2
import jinja2.sandbox
import jsonschema
import pytest
import yaml as _yaml

from hpc_bridge.facility import remote
from hpc_bridge.facility.base import EndpointHandle, Facility
from hpc_bridge.facility.remote import (
    NeedsPreauth,
    RemoteEndpointCLI,
    SlurmFacility,
    SshTarget,
    is_interactive_auth_failure,
)
from hpc_bridge.profile import Profile
from hpc_bridge.shapes import BUILD_UEC_KEY, LOGIN_WORKERS, plain_login_config, shape_config


def _profile():
    return remote.MachineProfile(
        name="testmachine",
        endpoint_name="hpc-bridge",
        display_name="HPC-Bridge Test",
        env_setup="module load x && source /home/x-u/gce-venv/bin/activate",
        interface="ib0",
        partition="debug",
        account="ACC",
        worker_init="module load x && source /home/x-u/gce-venv/bin/activate",
        scratch_root="/scratch/x-u/.hpc-bridge",
    )


def _pbs_profile():
    return remote.MachineProfile(
        name="polaris", endpoint_name="hpc-bridge-polaris",
        display_name="Polaris",
        env_setup="module load conda && source /home/u/gce/bin/activate",
        interface="hsn0", partition="debug", account="ACC",
        worker_init="module load conda && source /home/u/gce/bin/activate",
        scratch_root="/home/u/.hpc-bridge",
        scheduler="pbs", cpus_per_node=32,
        scheduler_options="#PBS -l filesystems=home:eagle",
    )


async def test_ssh_exec_kills_child_on_timeout(monkeypatch):
    # A connected ssh session that wedges mid-command must not leak: on timeout the child is
    # killed and reaped (else process + 3 pipe FDs leak per stuck control-plane call).
    state = {"killed": False, "waited": False}

    class _HangingProc:
        returncode = None

        async def communicate(self, payload=None):
            await asyncio.sleep(30)  # never returns within the test timeout

        def kill(self):
            state["killed"] = True
            self.returncode = -9

        async def wait(self):
            state["waited"] = True
            return -9

    async def _fake_create(*_a, **_k):
        return _HangingProc()

    monkeypatch.setattr(remote.asyncio, "create_subprocess_exec", _fake_create)
    with pytest.raises(TimeoutError):
        await remote.ssh_exec(SshTarget("h", "u", "/k"), "hang", timeout=0.05)
    assert state["killed"] and state["waited"]  # child killed + reaped, not abandoned


def _sanitize_user_json(opts):
    """Mirror the endpoint manager's `_sanitize_user_json`: json.dumps every string (its
    YAML-injection guard), which QUOTES strings ("x" -> '"x"'). Tests MUST apply this or
    they miss the whole class of bug where a quoted string breaks an in-template compare or
    gets double-encoded by `| tojson` (both shipped to Anvil before being caught)."""

    def inner(v):
        if isinstance(v, dict):
            return {k: inner(x) for k, x in v.items()}
        if isinstance(v, list):
            return [inner(x) for x in v]
        if isinstance(v, str):
            return json.dumps(v)
        if isinstance(v, (int, float)):  # bool is an int -> passes through unchanged
            return v
        if v is None:
            return "null"
        return v

    return inner(opts)


def _render(template_str, user_opts):
    # Faithfully mirror render_config_user_template: sanitize user_opts (json.dumps strings)
    # THEN render with StrictUndefined, exactly as the endpoint manager does.
    env = jinja2.sandbox.SandboxedEnvironment(undefined=jinja2.StrictUndefined)
    return _yaml.safe_load(env.from_string(template_str).render(**_sanitize_user_json(user_opts)))


# ---- the endpoint's template: the login shape, on the login node, and nothing else ----------------------------------

def test_the_module_holds_one_template_and_names_no_compute_block():
    # hpc-bridge submits a personal endpoint's compute itself (counterpart_driver, counterpart_pool): a second template,
    # or a scheduler's provider in this one, would be a second way to spend
    import ast

    tree = ast.parse(Path(remote.__file__).read_text())
    texts = [n for n in ast.walk(tree) if isinstance(n, ast.Constant) and isinstance(n.value, str)]
    banned = ("SlurmProvider", "PBSProProvider", "SrunLauncher", "SimpleLauncher", "SingleNodeLauncher",
              "nodes_per_block:", "walltime:")
    said = [f"line {n.lineno}: {word}" for n in texts for word in banned if word in n.value]
    assert said == []
    templates = [n.lineno for n in texts if "\nengine:\n" in "\n" + n.value]
    assert len(templates) == 1, templates


@pytest.mark.parametrize("mode", ["batch", "interactive"])
def test_slurm_and_pbs_endpoints_get_the_same_template(mode):
    # the site's own values aside (its interface, its env_setup), which are not the scheduler's
    from dataclasses import replace as _dc_replace

    slurm = _profile()
    pbs = _dc_replace(slurm, scheduler="pbs", cpus_per_node=32, scheduler_options="#PBS -l filesystems=home",
                      partition="other", account="", walltime="02:00:00", max_blocks=4, nodes_per_block=3,
                      available_accelerators=4, max_workers_per_node=9)
    one, two = (SlurmFacility(p, cli=None).config_template(Profile(mode=mode))[0] for p in (slurm, pbs))
    assert one == two and "@@" not in one


def _login_configs(defaults):
    """What each runner of the login shape sends: the session's, an env build's, and the bare one (`plain_login_config`)."""
    return {"session": ({**defaults, **shape_config("login")}, LOGIN_WORKERS),
            "build": ({**defaults, **shape_config("login"), BUILD_UEC_KEY: True, "max_workers_per_node": 1}, 1),
            "plain": (plain_login_config(), 1)}


@pytest.mark.parametrize("profile", [_profile, _pbs_profile], ids=["slurm", "pbs"])
@pytest.mark.parametrize("runner", ["session", "build", "plain"])
def test_the_template_renders_the_login_shape_for_every_runner(profile, runner):
    prof = profile()
    fac = SlurmFacility(prof, cli=None)
    tmpl, defaults = fac.config_template(Profile(mode="batch", max_idletime_s=300))
    uec, workers = _login_configs(defaults)[runner]
    assert _render(tmpl, fac.dispatch_uec(uec)) == {"engine": {
        "type": "GlobusComputeEngine", "run_in_sandbox": True, "max_workers_per_node": workers,
        "address": {"type": "address_by_interface", "ifname": prof.interface},
        "job_status_kwargs": {"max_idletime": 300.0, "strategy_period": 5},
        "provider": {"type": "LocalProvider", "init_blocks": 1, "min_blocks": 0, "max_blocks": 1}}}


def test_a_config_that_says_no_worker_count_gets_the_login_shapes():
    tmpl, _ = SlurmFacility(_profile(), cli=None).config_template(Profile())
    engine = _render(tmpl, {})["engine"]
    assert engine["max_workers_per_node"] == LOGIN_WORKERS and engine["address"]["ifname"] == "ib0"
    assert isinstance(engine["job_status_kwargs"]["max_idletime"], float)


OLDER = Path(__file__).parent / "pool_fixtures"   # what hpc-bridge 0.1.27 wrote: a compute branch for each scheduler


@pytest.mark.parametrize("profile,older", [(_profile, "slurm-template-0.1.27.yaml.j2"),
                                           (_pbs_profile, "pbs-template-0.1.27.yaml.j2")], ids=["slurm", "pbs"])
@pytest.mark.parametrize("runner", ["session", "build", "plain"])
def test_an_endpoint_an_older_hpc_bridge_configured_still_serves_the_login_shape(profile, older, runner):
    # its template asks for a scheduler's block unless the config says `compute: False` and names the LocalProvider
    fac = SlurmFacility(profile(), cli=None)
    _tmpl, defaults = fac.config_template(Profile())
    uec, workers = _login_configs(defaults)[runner]
    engine = _render((OLDER / older).read_text(), fac.dispatch_uec(uec))["engine"]
    assert engine["provider"] == {"type": "LocalProvider", "init_blocks": 1, "min_blocks": 0, "max_blocks": 1}
    assert engine["max_workers_per_node"] == workers


# An endpoint is shared by every computer of the user's: an hpc-bridge from before the blocks became jobs of our own
# still asks this endpoint for them, and the template, which reads none of its keys, ran its commands on the login node.

# what such an hpc-bridge sends for a compute block (the last three: from before its first release), and for its login
OLDER_COMPUTE = {"released": {"compute": True, "hpcb_block": 1}, "compute": {"compute": True},
                 "slurm": {"provider_type": "SlurmProvider"}, "pbs": {"provider_type": "PBSProProvider"},
                 "is_slurm": {"is_slurm": True}}
OLDER_LOGIN = {"released": {"provider_type": "LocalProvider", "max_workers_per_node": 1, "compute": False},
               "is_slurm": {"provider_type": "LocalProvider", "is_slurm": False}, "empty": {}}


@pytest.fixture
async def written(monkeypatch):
    """The files `write_config` leaves in the endpoint's directory, by name, with the facility's own template."""
    files = {}

    async def fake_ssh_exec(target, cmd, *, stdin=None, **kw):
        files[cmd.rstrip('"').rpartition("/")[2]] = stdin
        return (0, "", "")

    monkeypatch.setattr(remote, "ssh_exec", fake_ssh_exec)
    template, _ = SlurmFacility(_profile(), cli=None).config_template(Profile())
    await RemoteEndpointCLI(SshTarget("h", "u", "k"), "true").write_config("hpc-bridge", "display_name: x\n", template)
    return files


async def test_write_config_writes_the_schema_beside_the_template(written):
    assert set(written) == {"config.yaml", "user_config_template.yaml.j2", "user_config_schema.json"}
    schema = json.loads(written["user_config_schema.json"])
    jsonschema.validators.validator_for(schema).check_schema(schema)
    assert schema["additionalProperties"] is True   # a config carries the facility's defaults too


@pytest.mark.parametrize("profile", [_profile, _pbs_profile], ids=["slurm", "pbs"])
@pytest.mark.parametrize("login", ["session", "build", "plain", *(f"older-{k}" for k in OLDER_LOGIN)])
async def test_every_login_config_passes_the_schema_and_the_template(written, profile, login):
    fac = SlurmFacility(profile(), cli=None)
    defaults = fac.config_template(Profile())[1]
    older = login.removeprefix("older-")
    uec = {**defaults, **OLDER_LOGIN[older]} if older != login else _login_configs(defaults)[login][0]
    for config in (fac.dispatch_uec(uec), OLDER_LOGIN.get(older, uec)):   # with the facility's defaults, and without
        jsonschema.validate(config, json.loads(written["user_config_schema.json"]))
        assert _render(written["user_config_template.yaml.j2"], config)["engine"]["provider"]["type"] == "LocalProvider"


@pytest.mark.parametrize("older", OLDER_COMPUTE)
async def test_an_older_hpc_bridges_compute_config_is_refused_with_what_to_do(written, older):
    fac = SlurmFacility(_profile(), cli=None)
    uec = {**fac.config_template(Profile())[1], **OLDER_COMPUTE[older]}
    with pytest.raises(jsonschema.ValidationError) as refused:
        jsonschema.validate(uec, json.loads(written["user_config_schema.json"]))
    # as that hpc-bridge shows it to its user: the endpoint's notice, its lines joined, cut to 600 characters
    said = " ".join(f"TaskExecutionFailed: Unable to start user endpoint process for {'u' * 32} [exit code: 73; "
                    f"(ValidationError) {refused.value}]".split())[:600].replace("' '", "")
    assert "This endpoint runs login-node commands only" in said and "upgrade hpc-bridge on the computer" in said
    assert "connect to the facility by name" in said, said   # (one of today's, bound to it by its id, is told that too)
    # the template alone refuses it too, where the schema file is gone or not read
    with pytest.raises(jinja2.UndefinedError, match="compute_blocks_require_newer_hpc_bridge"):
        _render(written["user_config_template.yaml.j2"], uec)


async def test_the_guard_leaves_no_trace_in_the_rendered_login_config(written):
    template = written["user_config_template.yaml.j2"]
    assert len(template.splitlines()) <= 20
    text = jinja2.Environment(undefined=jinja2.StrictUndefined).from_string(template).render()
    assert text.startswith("# hpc-bridge env_setup: ") and text.splitlines()[1] == "engine:"
    assert remote.configured_worker_init(template) == _profile().worker_init


def test_the_real_endpoint_builds_the_login_shape_from_the_template(tmp_path):
    # globus-compute-endpoint itself (Linux CI): its renderer, then its loader, which builds the engine and provider
    from dataclasses import replace as _dc_replace
    from types import SimpleNamespace

    utils = pytest.importorskip("globus_compute_endpoint.endpoint.config.utils")
    me = SimpleNamespace(pw_name="u", pw_uid=1, pw_gid=1, pw_gecos="", pw_dir="/home/u", pw_shell="/bin/bash")
    who = SimpleNamespace(local_user_record=me, matched_identity="", globus_identity_candidates=[])
    prof = _dc_replace(_profile(), interface="lo", worker_init="module load x # {{ 7*7 }} {% raw %}")
    fac = SlurmFacility(prof, cli=None)
    tmpl, defaults = fac.config_template(Profile())
    for uec, workers in _login_configs(defaults).values():
        if "interface" not in uec:
            uec = {**uec, "interface": "lo"}
        text = utils.render_config_user_template(None, tmpl, tmp_path / "t.yaml.j2", who,
                                                 user_config_schema=json.loads(remote._LOGIN_SCHEMA),
                                                 user_opts=fac.dispatch_uec(uec))
        config = utils.load_config_yaml(text)
        try:
            executor = config.engine.executor
            assert type(executor.provider).__name__ == "LocalProvider" and executor.provider.max_blocks == 1
            assert executor.max_workers_per_node == workers
        finally:
            config.engine.shutdown()


def test_slurm_facility_satisfies_protocol():
    assert isinstance(SlurmFacility(_profile(), cli=None), Facility)


class _FakeRemoteCLI:
    def __init__(self, status=None):
        self.calls = []
        self.written = {}
        self._status = status

    async def status(self, name):
        self.calls.append(("status", name))
        return self._status

    async def configure(self, name, multi_user=False):
        self.calls.append(("configure", name, multi_user))

    async def write_config(self, name, manager_yaml, uep_yaml):
        self.written = {"name": name, "manager": manager_yaml, "uep": uep_yaml}

    async def start(self, name):
        self.calls.append(("start", name))
        return ("fake-eid", "login03.anvil.rcac.purdue.edu", None)

    async def stop(self, name):
        self.calls.append(("stop", name))
        return (0, "")

    async def clean_uep_pidfiles(self, endpoint_id):
        self.calls.append(("clean_uep_pidfiles", endpoint_id))

    async def endpoint_id(self, name):
        return "running-eid"

    async def login_exec(self, command):
        self.calls.append(("login_exec", command))
        return (0, "OUT", "")

    async def wipe_storage_db(self, name=None):
        self.calls.append(("wipe", "hpc-bridge"))
        return True

    async def delete(self, name):
        self.calls.append(("delete", name))
        return True

    async def end_login_worker(self, endpoint_id):
        return False

    async def remove_uep_dirs(self, endpoint_id, name=None):
        self.calls.append(("remove_uep_dirs", endpoint_id))

    def rebind(self, host):
        self.calls.append(("rebind", host))

    async def close(self):
        self.calls.append(("close",))
        return True


def _kinds(cli):
    return [c[0] for c in cli.calls]


class _FakeGCClient:
    """Stand-in for the Globus Compute web Client (get_endpoints / get_endpoint_status)."""

    def __init__(self, endpoints=(), statuses=None, raises=False):
        self._endpoints = list(endpoints)
        self._statuses = statuses or {}
        self._raises = raises

    def get_endpoints(self, role=None):
        if self._raises:
            raise RuntimeError("web boom")
        return self._endpoints

    def get_endpoint_status(self, eid):
        return {"status": self._statuses.get(eid, "offline")}


def _no_endpoints():
    """client_factory that reports no reusable endpoint -> bootstrap takes the SSH path."""
    return _FakeGCClient()


class _BootstrapCLI(_FakeRemoteCLI):
    def __init__(self, status=None, remote_db_present=False):
        super().__init__(status=status)
        self.remote_db_present = remote_db_present
        self.seeded = None
        self.fqdn = "login03.anvil.rcac.purdue.edu"
        self.target = SshTarget("anvil.rcac.purdue.edu", "x-u", "/tmp/k")

    async def whoami(self):
        return self.remote_db_present

    async def seed_storage_db(self, local_db, *, replace_ours=False):
        self.seeded = local_db
        self.replaced_ours = replace_ours
        self.remote_db_present = True

    async def hostname_fqdn(self):
        return self.fqdn


async def test_bootstrap_seeds_when_remote_db_absent(monkeypatch, tmp_path):
    cli = _BootstrapCLI(status=None, remote_db_present=False)
    fac = SlurmFacility(_profile(), cli=cli, client_factory=_no_endpoints)
    made = tmp_path / "trimmed.db"
    made.write_bytes(b"db")
    monkeypatch.setattr(remote, "build_minimal_storage_db", lambda **kw: made)
    handle = await fac.bootstrap(Profile(mode="interactive"))
    assert cli.seeded == made  # creds shipped because remote db was absent
    assert handle.login_host == "login03.anvil.rcac.purdue.edu"
    assert handle.reused is False  # #20: fresh SSH bootstrap, not a reuse
    assert ("start", "hpc-bridge") in cli.calls


async def test_bootstrap_skips_seed_when_remote_db_present(monkeypatch, tmp_path):
    cli = _BootstrapCLI(status="running", remote_db_present=True)
    fac = SlurmFacility(_profile(), cli=cli, client_factory=_no_endpoints)
    monkeypatch.setattr(remote, "build_minimal_storage_db", lambda **kw: tmp_path / "x.db")
    handle = await fac.bootstrap(Profile(mode="interactive"))
    assert cli.seeded is None  # already had creds -> no reseed
    assert handle.login_host is None  # reused (already-running) endpoint isn't re-probed for its node
    assert handle.reused is True  # #20: status=running is a reuse


async def test_bootstrap_records_login_node_in_store(monkeypatch, tmp_path):
    from hpc_bridge.state import LoginNodeStore

    cli = _BootstrapCLI(status=None, remote_db_present=True)  # present -> no seed needed
    store = LoginNodeStore(tmp_path / "endpoints.json")
    fac = SlurmFacility(
        _profile(), cli=cli, store=store, alias="anvil.rcac.purdue.edu", client_factory=_no_endpoints
    )
    await fac.bootstrap(Profile(mode="interactive"))
    rec = store.get(alias="anvil.rcac.purdue.edu", name="hpc-bridge")
    assert rec is not None and rec.login_host == "login03.anvil.rcac.purdue.edu"
    assert rec.user == "x-u" and rec.key_path == "/tmp/k"


# --- SSH-once: reuse an already-online endpoint over the web, no SSH -------------------------


async def test_find_online_endpoint_returns_uuid_when_owned_and_online():
    # Reuse is gated on manager_online ALONE — no liveness probe. A probe can't tell a dead ghost
    # from a just-started cold worker, so probe-gating false-rejects a fresh endpoint (#37); a dead
    # 'online' ghost is handled downstream by the robust canary (-> provisioning -> teardown).
    client = _FakeGCClient(
        endpoints=[{"name": "other", "uuid": "x"}, {"name": "hpc-bridge", "uuid": "ours"}],
        statuses={"ours": "online"},
    )
    f = SlurmFacility(_profile(), cli=None, client_factory=lambda: client)
    assert await f.find_online_endpoint("hpc-bridge") == "ours"


async def test_find_online_endpoint_none_when_offline_or_name_mismatch():
    offline = SlurmFacility(
        _profile(), cli=None,
        client_factory=lambda: _FakeGCClient([{"name": "hpc-bridge", "uuid": "ep"}], {"ep": "offline"}),
    )
    assert await offline.find_online_endpoint("hpc-bridge") is None  # registered but not online
    mismatch = SlurmFacility(
        _profile(), cli=None,
        client_factory=lambda: _FakeGCClient([{"name": "other", "uuid": "ep"}], {"ep": "online"}),
    )
    assert await mismatch.find_online_endpoint("hpc-bridge") is None  # not ours by name


async def test_find_online_endpoint_swallows_web_error():
    # A web/auth failure must not crash provisioning — return None and let the SSH path run.
    f = SlurmFacility(_profile(), cli=None, client_factory=lambda: _FakeGCClient(raises=True))
    assert await f.find_online_endpoint("hpc-bridge") is None


async def test_bootstrap_reuses_online_endpoint_without_any_ssh():
    # The SSH-once keystone: a web-online endpoint we own is reused over AMQP and NOT a single SSH
    # op (status/configure/start/whoami/seed) runs.
    cli = _BootstrapCLI(status=None, remote_db_present=False)
    client = _FakeGCClient([{"name": "hpc-bridge", "uuid": "reused-eid"}], {"reused-eid": "online"})
    fac = SlurmFacility(_profile(), cli=cli, client_factory=lambda: client)
    handle = await fac.bootstrap(Profile(mode="interactive"))
    assert handle.endpoint_id == "reused-eid"
    assert handle.reused is True  # #20: surfaced as a reuse, not a fresh bootstrap
    assert cli.calls == []  # zero SSH: no status/configure/start/login_exec
    assert cli.seeded is None  # and no credential seeding


async def test_provision_fresh_configures_writes_and_starts():
    cli = _FakeRemoteCLI(status=None)  # not configured yet
    handle = await SlurmFacility(_profile(), cli=cli).provision(Profile(mode="interactive"))
    assert isinstance(handle, EndpointHandle) and handle.endpoint_id == "fake-eid"
    assert handle.reused is False  # #20: fresh provision
    assert ("configure", "hpc-bridge", False) in cli.calls  # forced single-user
    assert ("start", "hpc-bridge") in cli.calls
    assert "amqp_port: 443" in cli.written["manager"]  # firewall-friendly AMQP in manager cfg
    assert "HPC-Bridge Test" in cli.written["manager"]  # human display_name, not the dir name
    assert "type: LocalProvider" in cli.written["uep"]  # the login shape: compute runs as jobs of hpc-bridge's own
    assert "run_in_sandbox: true" in cli.written["uep"]  # ShellFunctions expect a sandbox (per-task dir)


async def test_provision_skips_configure_when_already_configured():
    cli = _FakeRemoteCLI(status="configured")  # Initialized/Stopped from a prior run
    handle = await SlurmFacility(_profile(), cli=cli).provision(Profile(mode="interactive"))
    assert handle.endpoint_id == "fake-eid"
    assert "configure" not in _kinds(cli)  # re-configuring raises ConfigExists — must skip
    assert cli.written and ("start", "hpc-bridge") in cli.calls  # config rewritten, then started


async def test_provision_reuses_running_endpoint():
    # A locally-"Running" endpoint is re-adopted WITHOUT a liveness probe: cold-start and a genuine
    # hang are indistinguishable by a probe (and a slow facility must be allowed to warm), so provision
    # does not declare "wedged" here — the canary flow reports 'provisioning' until a worker answers (#37).
    cli = _FakeRemoteCLI(status="running")
    handle = await SlurmFacility(_profile(), cli=cli).provision(Profile(mode="interactive"))
    assert handle.endpoint_id == "running-eid"
    assert handle.reused is True
    assert "configure" not in _kinds(cli) and "start" not in _kinds(cli)  # reuse, don't restart
    assert "stop" not in _kinds(cli) and "rebind" not in _kinds(cli)  # untouched -> stay on the current host


async def test_provision_clears_stale_uep_pidfiles_before_restart():
    # #37 (live 9c056131): a stopped/configured endpoint being re-started may carry stale per-UEP
    # daemon.pid files from force-killed workers; provision clears them (scoped to the UUID) BEFORE
    # start so the fresh worker doesn't exit 73 ("Another instance is running"). The real "won't warm" fix.
    cli = _FakeRemoteCLI(status="configured")
    await SlurmFacility(_profile(), cli=cli).provision(Profile(mode="interactive"))
    kinds = _kinds(cli)
    assert ("clean_uep_pidfiles", "running-eid") in cli.calls  # cleared for THIS endpoint's UUID
    assert kinds.index("clean_uep_pidfiles") < kinds.index("start")  # BEFORE the fresh start


# --- interactive auth (password / MFA): detect, hand off, never handle the secret --------------


def test_is_interactive_auth_failure_detects_interactive_offer():
    assert is_interactive_auth_failure(255, "Permission denied (publickey,password,keyboard-interactive).")
    assert is_interactive_auth_failure(255, "Permission denied (keyboard-interactive).")
    assert not is_interactive_auth_failure(255, "Permission denied (publickey).")  # no interactive fallback
    assert not is_interactive_auth_failure(255, "ssh: connect to host h port 22: Connection refused")
    assert not is_interactive_auth_failure(0, "")  # success


def test_preauth_command_opens_a_shareable_master_without_batchmode():
    cmd = SshTarget(host="midway", user="user", control_dir="/tmp/cm").preauth_command()
    assert cmd.startswith("ssh -fN ")
    assert "ControlMaster=yes" in cmd
    assert "ControlPath=/tmp/cm/%C" in cmd  # the SAME %C path argv() uses -> ControlMaster=auto joins it
    assert "BatchMode" not in cmd            # must prompt interactively (the USER types the secret)
    assert cmd.endswith("user@midway")


async def test_discover_raises_needs_preauth_on_interactive_auth_failure(monkeypatch):
    from hpc_bridge import discovery

    async def fake_ssh_exec(target, cmd, **kw):
        return 255, "", "Permission denied (publickey,password,keyboard-interactive)."

    monkeypatch.setattr(discovery, "ssh_exec", fake_ssh_exec)
    with pytest.raises(NeedsPreauth):
        await discovery.discover_facility_details(SshTarget(host="midway", user="g", control_dir="/tmp/cm"))


async def test_discover_raises_runtimeerror_on_unreachable_host(monkeypatch):
    from hpc_bridge import discovery

    async def fake_ssh_exec(target, cmd, **kw):
        return 255, "", "ssh: connect to host midway port 22: Connection refused"

    monkeypatch.setattr(discovery, "ssh_exec", fake_ssh_exec)
    with pytest.raises(RuntimeError):
        await discovery.discover_facility_details(SshTarget(host="midway", control_dir="/tmp/cm"))


def _pin_via_a_standard_alias():
    """`_routable_pin` on a direct port-22 alias (the route `ssh -G` reads; every host answers in the unit tier)."""
    from functools import partial

    from hpc_bridge.facility.remote import SshRoute, _routable_pin
    return partial(_routable_pin, route=SshRoute("anvil.rcac.purdue.edu"))


def test_routable_pin_drops_internal_hostnames():
    _routable_pin = _pin_via_a_standard_alias()
    yes, no = (lambda h: True), (lambda h: False)
    assert _routable_pin("login03.anvil.rcac.purdue.edu", resolves=yes) == "login03.anvil.rcac.purdue.edu"  # external FQDN kept
    assert _routable_pin("beagle3-tbd1.rcc.local", resolves=yes) is None  # internal .local dropped (Midway, seen live)
    assert _routable_pin("login01", resolves=yes) is None                 # single-label dropped
    assert _routable_pin("node.internal", resolves=yes) is None
    # a plain-looking name the client's DNS does not know is just as useless (fake `internal` profile, 2026-09-06)
    assert _routable_pin("login01.int.hpcb.test", resolves=no) is None
    # …unless the bootstrap connection's own server address is known: pin THAT (still key-checked against the alias)
    assert _routable_pin("login01.int.hpcb.test", "172.20.0.8", resolves=no) == "172.20.0.8"
    assert _routable_pin("beagle3-tbd1.rcc.local", "10.50.1.7", resolves=yes) == "10.50.1.7"
    assert _routable_pin("login03.anvil.rcac.purdue.edu", "1.2.3.4", resolves=yes) == "login03.anvil.rcac.purdue.edu"  # name first
    assert _routable_pin(None, "127.0.0.1") is None and _routable_pin(None, "garbage") is None and _routable_pin(None, "") is None
    assert _routable_pin(None) is None and _routable_pin("") is None


def test_routable_pin_drops_management_plane_hostnames():
    # ALCF Aurora's `hostname -f` is a management-plane name (seen live) whose `hostmgmt.cm` infix isn't
    # routable through the bastion — pinning it would break teardown/reconnect. Drop it -> fall back to
    # the alias (which the user pins to a specific UAN in ~/.ssh/config).
    _routable_pin = _pin_via_a_standard_alias()
    assert _routable_pin("aurora-uan-0009.hostmgmt.cm.aurora.alcf.anl.gov") is None  # Aurora, seen live
    assert _routable_pin("x.cm.polaris.alcf.anl.gov") is None                        # ALCF cluster-mgmt plane
    assert _routable_pin("n01.mgmt.example.gov") is None
    # whole-label match only — legit external names that merely CONTAIN those substrings are kept
    assert _routable_pin("cms.web.cern.ch") == "cms.web.cern.ch"                     # 'cms' != 'cm' label
    assert _routable_pin("mgmtnode.hpc.example.edu") == "mgmtnode.hpc.example.edu"   # 'mgmtnode' != 'mgmt'


async def test_provision_rebinds_cli_to_the_node_the_daemon_landed_on():
    # After `start` captures the manager's real login node, the live CLI must repoint
    # there so later control-plane ops (esp. teardown) reach THIS node instead of the
    # round-robin alias — otherwise stop hits the wrong node and orphans the daemon.
    cli = _FakeRemoteCLI(status=None)
    handle = await SlurmFacility(_profile(), cli=cli).provision(Profile(mode="interactive"))
    assert ("rebind", "login03.anvil.rcac.purdue.edu") in cli.calls
    assert _kinds(cli).index("rebind") > _kinds(cli).index("start")  # rebind AFTER start
    assert handle.login_host == "login03.anvil.rcac.purdue.edu"


async def test_teardown_stops_endpoint():
    cli = _FakeRemoteCLI()
    await SlurmFacility(_profile(), cli=cli).teardown("fake-eid")
    assert ("stop", "hpc-bridge") in cli.calls


async def test_clean_uep_pidfiles_scopes_to_uuid_and_refuses_non_uuid(monkeypatch):
    # The cleanup globs a remote path built from endpoint_id, so only run it for a real UUID — never
    # build a shell command from arbitrary text.
    calls = []

    async def _fake_ssh_exec(target, cmd, **kw):
        calls.append(cmd)
        return (0, "", "")

    monkeypatch.setattr(remote, "ssh_exec", _fake_ssh_exec)
    cli = remote.RemoteEndpointCLI(SshTarget("h", "u", "k"), "env")
    await cli.clean_uep_pidfiles("a42e6169-55f3-4dc4-be72-8ae2cfda721d")
    assert len(calls) == 1 and "uep.a42e6169-55f3-4dc4-be72-8ae2cfda721d.*/daemon.pid" in calls[0]
    calls.clear()
    await cli.clean_uep_pidfiles("; rm -rf ~ #")  # not a UUID -> refused, no SSH built from it
    assert calls == []


async def test_manager_online_uses_injected_client():
    class _Client:
        def get_endpoint_status(self, eid):
            return {"status": "online"}

    f = SlurmFacility(_profile(), cli=None, client_factory=lambda: _Client())
    assert await f.manager_online("fake-eid") is True


async def test_endpoint_id_parses_list_and_picks_named_row(monkeypatch):
    sample = (
        "| Endpoint ID | Status | Endpoint Name |\n"
        "| 358c89fb-2774-4a5c-8dc5-da2406ccdc9c | Running | hpc-bridge |\n"
        "| c5fd7ad7-0b92-4b50-83e1-56f7b9c1f91d | Disconnected | default |\n"
    )

    async def fake_ssh_exec(target, cmd, **kw):
        return (0, sample, "")

    monkeypatch.setattr(remote, "ssh_exec", fake_ssh_exec)
    cli = RemoteEndpointCLI(SshTarget("h", "u", "k"), "true")
    assert await cli.endpoint_id("hpc-bridge") == "358c89fb-2774-4a5c-8dc5-da2406ccdc9c"
    with pytest.raises(RuntimeError, match="could not find"):
        await cli.endpoint_id("nope")


async def test_list_parse_fails_loud_on_unrecognized_format(monkeypatch):
    # A gce version/format change away from the pipe table must NOT read as "no endpoints"
    # (silent mis-provision); it must raise a clear, actionable error (issue #8).
    borderless = (
        "Endpoint ID                           Status   Endpoint Name\n"
        "358c89fb-2774-4a5c-8dc5-da2406ccdc9c  Running  hpc-bridge\n"
    )

    async def fake_ssh_exec(target, cmd, **kw):
        return (0, borderless, "")

    monkeypatch.setattr(remote, "ssh_exec", fake_ssh_exec)
    cli = RemoteEndpointCLI(SshTarget("h", "u", "k"), "true")
    with pytest.raises(RuntimeError, match="could not parse"):
        await cli.status("hpc-bridge")
    with pytest.raises(RuntimeError, match="could not parse"):
        await cli.endpoint_id("hpc-bridge")


async def test_list_no_endpoints_is_not_a_parse_error(monkeypatch):
    # The legitimate "nothing configured" message must stay quiet: status -> None,
    # endpoint_id -> the normal "could not find", NOT the parse-error path.
    empty = "No endpoints configured!\n\n (Hint: globus-compute-endpoint configure)\n"

    async def fake_ssh_exec(target, cmd, **kw):
        return (0, empty, "")

    monkeypatch.setattr(remote, "ssh_exec", fake_ssh_exec)
    cli = RemoteEndpointCLI(SshTarget("h", "u", "k"), "true")
    assert await cli.status("hpc-bridge") is None
    with pytest.raises(RuntimeError, match="could not find"):
        await cli.endpoint_id("hpc-bridge")


async def test_write_file_lets_remote_expand_home(monkeypatch):
    # Regression: shlex.quote single-quoted the path, so `~`/$HOME never expanded
    # remotely and the write hit a literal path → "No such file or directory".
    captured = {}

    async def fake_ssh_exec(target, cmd, *, stdin=None, **kw):
        captured["cmd"] = cmd
        captured["stdin"] = stdin
        return (0, "", "")

    monkeypatch.setattr(remote, "ssh_exec", fake_ssh_exec)
    cli = RemoteEndpointCLI(SshTarget("h", "u", "k"), "true")
    await cli._write_file("$HOME/.globus_compute/hpc-bridge/config.yaml", "display_name: x")
    assert captured["stdin"] == "display_name: x"
    assert "$HOME" in captured["cmd"] and "'$HOME" not in captured["cmd"]  # not single-quoted


async def test_configure_tolerates_already_configured(monkeypatch):
    async def fake_ssh_exec(target, cmd, **kw):
        return (1, "", "Endpoint hpc-bridge is already configured")

    monkeypatch.setattr(remote, "ssh_exec", fake_ssh_exec)
    cli = RemoteEndpointCLI(SshTarget("h", "u", "k"), "true")
    await cli.configure("hpc-bridge")  # must not raise — re-provision overwrites the config


async def test_configure_raises_on_real_error(monkeypatch):
    async def fake_ssh_exec(target, cmd, **kw):
        return (1, "", "globus-compute-endpoint: command not found")

    monkeypatch.setattr(remote, "ssh_exec", fake_ssh_exec)
    cli = RemoteEndpointCLI(SshTarget("h", "u", "k"), "true")
    with pytest.raises(RuntimeError, match="configure failed"):
        await cli.configure("hpc-bridge")


async def test_status_parses_running_configured_absent(monkeypatch):
    out = {"v": ""}

    async def fake_ssh_exec(target, cmd, **kw):
        return (0, out["v"], "")

    monkeypatch.setattr(remote, "ssh_exec", fake_ssh_exec)
    cli = RemoteEndpointCLI(SshTarget("h", "u", "k"), "true")
    out["v"] = "| 358c89fb-... | Running | hpc-bridge |\n"
    assert await cli.status("hpc-bridge") == "running"
    out["v"] = "| None | Initialized | hpc-bridge |\n"  # the exact state we hit on Anvil
    assert await cli.status("hpc-bridge") == "configured"
    out["v"] = "| 358c89fb-... | Running | anvil-dev |\n"  # different endpoint only
    assert await cli.status("hpc-bridge") is None


async def test_status_and_endpoint_id_match_name_exactly_not_substring(monkeypatch):
    # Regression (caught live on Anvil): a pre-existing 'hpc-bridge-login' row contains
    # the substring 'hpc-bridge', so a naive `name in line` mis-identified it as ours and
    # skipped configure. status()/endpoint_id() must match the Endpoint Name column exactly.
    listing = (
        "+--------------------------------------+---------+------------------+\n"
        "|             Endpoint ID              | Status  |  Endpoint Name   |\n"
        "+======================================+=========+==================+\n"
        "| c76765f0-fcf7-4fce-afa9-2dda47677fcc | Stopped | hpc-bridge-login |\n"
        "+--------------------------------------+---------+------------------+\n"
    )

    async def fake_ssh_exec(target, cmd, **kw):
        return (0, listing, "")

    monkeypatch.setattr(remote, "ssh_exec", fake_ssh_exec)
    cli = RemoteEndpointCLI(SshTarget("h", "u", "k"), "true")
    assert await cli.status("hpc-bridge") is None  # must NOT match hpc-bridge-login
    assert await cli.status("hpc-bridge-login") == "configured"  # exact match works
    with pytest.raises(RuntimeError, match="could not find"):
        await cli.endpoint_id("hpc-bridge")  # no exact 'hpc-bridge' row


async def test_remote_cli_login_exec_runs_bash_lc_over_ssh(monkeypatch):
    captured = {}

    async def fake_ssh_exec(target, cmd, **kw):
        captured["cmd"], captured["login"] = cmd, kw.get("login")
        return (0, "shared*|up|infinite|250|128|257400|226/12/12/250\n", "")

    monkeypatch.setattr(remote, "ssh_exec", fake_ssh_exec)
    cli = RemoteEndpointCLI(SshTarget("h", "u", "k"), "true")
    rc, out, _ = await cli.login_exec("sinfo -h")
    assert rc == 0 and "shared" in out
    assert captured == {"cmd": "sinfo -h", "login": True}  # a login bash, no venv


async def test_slurm_facility_login_exec_delegates_to_cli():
    cli = _FakeRemoteCLI()
    rc, out, _ = await SlurmFacility(_profile(), cli=cli).login_exec("sinfo -h")
    assert rc == 0 and out == "OUT"
    assert ("login_exec", "sinfo -h") in cli.calls  # discovery routed through the SSH CLI, not _gce


async def test_seed_storage_db_streams_b64_and_locks_permissions(monkeypatch, tmp_path):
    db = tmp_path / "storage.db"
    db.write_bytes(b"\x00sqlite-bytes\xff")
    cmds = []

    async def fake_ssh_exec(target, cmd, *, stdin=None, **kw):
        cmds.append((cmd, stdin))
        return (0, "", "")

    monkeypatch.setattr(remote, "ssh_exec", fake_ssh_exec)
    cli = RemoteEndpointCLI(SshTarget("h", "u", "k"), "true")
    await cli.seed_storage_db(db)

    mkdir_i = next(i for i, (c, _) in enumerate(cmds) if "mkdir -p" in c)
    write_i = next(i for i, (c, _) in enumerate(cmds) if "base64 -d" in c)
    chmod_file_i = next(i for i, (c, _) in enumerate(cmds) if "chmod 600" in c)
    # dir created, then file written, then file locked
    assert mkdir_i < write_i < chmod_file_i
    assert any("chmod 700" in c for c, _ in cmds)  # dir locked to user-only
    # the base64 payload round-trips to the original bytes
    payload = next(s for c, s in cmds if "base64 -d" in c)
    assert base64.b64decode(payload) == b"\x00sqlite-bytes\xff"


async def test_seed_storage_db_raises_on_remote_failure(monkeypatch, tmp_path):
    db = tmp_path / "storage.db"
    db.write_bytes(b"x")

    async def fake_ssh_exec(target, cmd, *, stdin=None, **kw):
        return (1, "", "Permission denied")

    monkeypatch.setattr(remote, "ssh_exec", fake_ssh_exec)
    cli = RemoteEndpointCLI(SshTarget("h", "u", "k"), "true")
    with pytest.raises(RuntimeError, match="seed storage.db"):  # noqa: RUF043
        await cli.seed_storage_db(db)




def test_rebind_points_cli_at_a_specific_host():
    cli = RemoteEndpointCLI(SshTarget("anvil.rcac.purdue.edu", "u", "k"), "true")
    cli.rebind("login03.anvil.rcac.purdue.edu")
    assert cli.target.host == "login03.anvil.rcac.purdue.edu"
    assert cli.target.user == "u"
    assert cli.target.key_path == "k"  # other fields preserved


async def test_wipe_storage_db_removes_remote_credential(monkeypatch):
    wiped = {}

    async def fake_ssh_exec(target, cmd, **kw):
        if "rm -f" in cmd and "storage.db" in cmd:
            wiped["yes"] = True
        return (0, "", "")

    monkeypatch.setattr(remote, "ssh_exec", fake_ssh_exec)
    cli = RemoteEndpointCLI(SshTarget("h", "u", "k"), "true")
    await cli.wipe_storage_db()
    assert wiped.get("yes") is True


async def test_teardown_keeps_credentials_by_default():
    cli = _FakeRemoteCLI()
    await SlurmFacility(_profile(), cli=cli).teardown("fake-eid")
    assert ("stop", "hpc-bridge") in cli.calls
    assert ("wipe", ) not in [(c[0],) for c in cli.calls]  # default keeps creds for reconnect


async def test_teardown_wipes_credentials_only_when_hpc_bridge_seeded_them():
    # the store hpc-bridge placed goes with the endpoint…
    cli = _FakeRemoteCLI()
    fac = SlurmFacility(_profile(), cli=cli)
    fac._seeded_credentials = True
    await fac.teardown("fake-eid", wipe_credentials=True)
    assert ("wipe", "hpc-bridge") in cli.calls
    # …a store that was already there (a shared account, say) is never ours to delete (2026-09-04)
    cli2 = _FakeRemoteCLI()
    await SlurmFacility(_profile(), cli=cli2).teardown("fake-eid", wipe_credentials=True)
    assert ("wipe", "hpc-bridge") not in cli2.calls


# --- Persistent SSH (ControlMaster multiplexing) --------------------------------------------


def test_argv_unchanged_without_control_dir():
    # No multiplexing configured -> argv is byte-identical to the pre-ControlMaster baseline.
    assert SshTarget("h", "u", "/k").argv("CMD") == [
        "ssh", "-i", "/k",
        "-o", "IdentitiesOnly=yes",
        "-o", "BatchMode=yes",
        "-o", "ConnectTimeout=20",
        "--", "u@h", "CMD",  # no StrictHostKeyChecking override: your ssh's trust decides (review 2026-09-04)
    ]


def test_argv_adds_controlmaster_when_control_dir_set():
    argv = SshTarget("h", "u", "/k", control_dir="/cm", control_persist=45).argv("CMD")
    assert argv[:9] == [  # base options unchanged...
        "ssh", "-i", "/k",
        "-o", "IdentitiesOnly=yes",
        "-o", "BatchMode=yes",
        "-o", "ConnectTimeout=20",
    ]
    assert argv[-9:] == [  # ...then the three multiplexing options (%C-keyed), then the target
        "-o", "ControlMaster=auto",
        "-o", "ControlPath=/cm/%C",
        "-o", "ControlPersist=45",
        "--", "u@h", "CMD",
    ]


def test_control_argv_builds_exit_request():
    argv = SshTarget("h", "u", "/k", control_dir="/cm").control_argv("exit")
    assert argv == ["ssh", "-O", "exit", "-o", "ControlPath=/cm/%C", "--", "u@h"]


async def test_teardown_never_closes_the_shared_ssh_master_and_says_how_to():
    # hpc-bridge borrows the ControlMaster: the user's terminal, another session or a sweep may ride the same socket
    # (an ALCF alias's ControlPath is hpc-bridge's cm dir on purpose). Closing it ended the user's MFA sign-in (Crux,
    # 2026-12-10); ControlPersist closes it once idle. The CLI has no close at all; the report carries the command.
    assert not hasattr(RemoteEndpointCLI, "close")
    cli = _FakeRemoteCLI()
    report = await SlurmFacility(_profile(), cli=cli).teardown("fake-eid")
    assert ("close",) not in cli.calls and report["stopped"] is True
    assert report["ssh_kept"] == ""   # the fake has no shared connection (no control dir): nothing to say
    cli.target = SshTarget("h", "u", "k", control_dir="/cm")   # multiplexed: the notice gets the command to close it
    report = await SlurmFacility(_profile(), cli=cli).teardown("fake-eid")
    assert ("close",) not in cli.calls and report["ssh_kept"] == "ssh -O exit -o ControlPath=/cm/%C -- u@h"


def test_rebind_preserves_control_settings():
    cli = RemoteEndpointCLI(SshTarget("alias", "u", "k", control_dir="/cm", control_persist=30), "true")
    cli.rebind("login03")
    assert cli.target.host == "login03"  # %C re-derives a fresh socket for the pinned node
    assert cli.target.control_dir == "/cm" and cli.target.control_persist == 30  # preserved


def test_argv_defers_to_ssh_config_when_user_and_key_absent():
    # No explicit user/key -> bare host, no -i / IdentitiesOnly, so OpenSSH resolves User +
    # IdentityFile from ~/.ssh/config (read live — no boot-env var the running server can't see).
    assert SshTarget("globus1").argv("CMD") == [
        "ssh",
        "-o", "BatchMode=yes",
        "-o", "ConnectTimeout=20",
        "--", "globus1", "CMD",
    ]


def test_argv_user_without_key_defers_identity():
    argv = SshTarget("h", user="u").argv("CMD")  # explicit user, key deferred to config
    assert "-i" not in argv and "IdentitiesOnly=yes" not in argv  # no key pinned
    assert argv[-2:] == ["u@h", "CMD"]


def test_control_argv_bare_host_when_user_absent():
    assert SshTarget("globus1", control_dir="/cm").control_argv("exit") == [
        "ssh", "-O", "exit", "-o", "ControlPath=/cm/%C", "--", "globus1",
    ]


# ---- issue #39: the "registration lag" was a WRAPPED `list` table (+ a real ~3.6 s lag) ------------------------
LONG_NAME = "hpc-bridge-globus1-1788535474-99999"  # 34 chars: the harness's per-run shape; hpc-bridge-<fqdn> too
WRAPPED_LIST = (  # captured verbatim on globus1 (gce 4.13, no TTY, COLUMNS unset)
    "+--------------------------------------+---------+-----------------------------+\n"
    "|             Endpoint ID              | Status  |        Endpoint Name        |\n"
    "+======================================+=========+=============================+\n"
    "| ec844b37-fba8-4053-bbbf-e8f1848964d3 | Running | hpc-bridge-                 |\n"
    "|                                      |         | globus1-1788535474-99999    |\n"
    "+--------------------------------------+---------+-----------------------------+\n"
)
WIDE_LIST = (  # the same listing with COLUMNS=300
    "| ec844b37-fba8-4053-bbbf-e8f1848964d3 | Running | hpc-bridge-globus1-1788535474-99999    |\n"
)


def _gce_fake(list_for_call):
    """ssh_exec fake: `list` output chosen per (call index, cmd); everything else succeeds silently."""
    calls: list[str] = []

    async def fake(target, cmd, **kw):
        calls.append(cmd)
        if "endpoint list" in cmd:
            return (0, list_for_call(sum("endpoint list" in c for c in calls) - 1, cmd), "")
        return (0, "HPCB_HOST=login1.example\nHPCB_ADDR=10.0.0.5\n", "")

    return fake, calls


async def test_39_list_runs_with_a_wide_columns_so_long_names_do_not_wrap(monkeypatch):
    fake, calls = _gce_fake(lambda n, cmd: WIDE_LIST if "COLUMNS=" in cmd else WRAPPED_LIST)
    monkeypatch.setattr(remote, "ssh_exec", fake)
    cli = RemoteEndpointCLI(SshTarget("h", "u", "k"), "true")
    assert await cli.status(LONG_NAME) == "running"
    assert await cli.endpoint_id(LONG_NAME) == "ec844b37-fba8-4053-bbbf-e8f1848964d3"
    assert all("export COLUMNS=" in c for c in calls)


async def test_39_without_the_wide_render_the_wrapped_row_never_matches(monkeypatch):
    # the pre-fix behaviour, kept as the explanation: per-line parsing sees the name cell as "hpc-bridge-"
    rows = RemoteEndpointCLI._list_rows(WRAPPED_LIST)
    data = [r for r in rows if r[0].startswith("ec844b37")]
    assert data and data[0][-1] == "hpc-bridge-"  # the continuation row has 1 cell and is dropped


async def test_39_start_waits_for_the_uuid_to_register(monkeypatch):
    fake, calls = _gce_fake(lambda n, cmd: "No endpoints configured!\n" if n == 0 else WIDE_LIST)
    monkeypatch.setattr(remote, "ssh_exec", fake)
    slept: list[float] = []

    async def no_sleep(s):
        slept.append(s)

    monkeypatch.setattr(remote, "_sleep", no_sleep)
    cli = RemoteEndpointCLI(SshTarget("h", "u", "k"), "true")
    eid, host, _addr = await cli.start(LONG_NAME)
    assert eid == "ec844b37-fba8-4053-bbbf-e8f1848964d3" and host == "login1.example"
    assert sum("endpoint list" in c for c in calls) == 2 and slept == [remote._START_REGISTER_POLL_S]


async def test_39_start_gives_up_after_the_bounded_wait(monkeypatch):
    fake, calls = _gce_fake(lambda n, cmd: "No endpoints configured!\n")
    monkeypatch.setattr(remote, "ssh_exec", fake)
    clock = {"t": 0.0}

    async def no_sleep(s):
        clock["t"] += s

    monkeypatch.setattr(remote, "_sleep", no_sleep)
    monkeypatch.setattr(remote.time, "monotonic", lambda: clock["t"])
    cli = RemoteEndpointCLI(SshTarget("h", "u", "k"), "true")
    with pytest.raises(RuntimeError, match="could not find endpoint"):
        await cli.start(LONG_NAME)
    n = sum("endpoint list" in c for c in calls)
    assert 2 <= n <= int(remote._START_REGISTER_WAIT_S / remote._START_REGISTER_POLL_S) + 2


@pytest.mark.parametrize("refusal", [
    (73, "", ""),  # gce 4.13 live: exit 73, nothing on either stream
    (1, "", "Another instance of this endpoint is running. Refusing to start."),  # the documented text
])
async def test_39_start_adopts_an_already_running_manager(monkeypatch, refusal):
    calls: list[str] = []

    async def fake(target, cmd, **kw):
        calls.append(cmd)
        if "endpoint list" in cmd:
            return (0, WIDE_LIST, "")  # the manager IS running
        return refusal

    monkeypatch.setattr(remote, "ssh_exec", fake)
    cli = RemoteEndpointCLI(SshTarget("h", "u", "k"), "true")
    eid, host, _addr = await cli.start(LONG_NAME)  # no raise: the running manager is the endpoint we want
    assert eid == "ec844b37-fba8-4053-bbbf-e8f1848964d3" and host is None


async def test_39_start_still_fails_on_a_real_start_error(monkeypatch):
    async def fake(target, cmd, **kw):
        return (1, "", "ModuleNotFoundError: No module named 'parsl'")

    monkeypatch.setattr(remote, "ssh_exec", fake)
    cli = RemoteEndpointCLI(SshTarget("h", "u", "k"), "true")
    with pytest.raises(RuntimeError, match=r"remote start failed \(rc=1\)") as e:
        await cli.start(LONG_NAME)
    # the start's own words come LAST (after `list`'s, which failed here too): a notice's cut never reaches them
    assert str(e.value).endswith("): ModuleNotFoundError: No module named 'parsl'"), str(e.value)


async def test_39_refused_start_with_no_running_manager_is_a_real_failure(monkeypatch):
    async def fake(target, cmd, **kw):
        if "endpoint list" in cmd:
            return (0, "No endpoints configured!\n", "")  # nothing running -> not an adopt
        return (73, "", "")

    monkeypatch.setattr(remote, "ssh_exec", fake)
    cli = RemoteEndpointCLI(SshTarget("h", "u", "k"), "true")
    with pytest.raises(RuntimeError, match=r"rc=73.*no output"):
        await cli.start(LONG_NAME)


async def test_gce_and_start_tolerate_an_empty_env_setup(monkeypatch):
    # An entry with no env_setup used to produce `export COLUMNS=…;  && globus-compute-endpoint …` — a shell
    # syntax error (Expanse, live 2026-09-04).
    cmds: list[str] = []

    async def fake(target, cmd, **kw):
        cmds.append(cmd)
        return (0, WIDE_LIST if "endpoint list" in cmd else "HPCB_HOST=h\n", "")

    monkeypatch.setattr(remote, "ssh_exec", fake)
    cli = RemoteEndpointCLI(SshTarget("h", "u", "k"), "")
    await cli.status(LONG_NAME)
    await cli.start(LONG_NAME)
    assert cmds and all("&& globus-compute-endpoint" not in c and " && " not in c.split("globus-compute-endpoint")[0] for c in cmds)
    assert any("export COLUMNS=400; globus-compute-endpoint list" in c for c in cmds)
    cli2 = RemoteEndpointCLI(SshTarget("h", "u", "k"), "module load python")
    cmds.clear()
    await cli2.status(LONG_NAME)
    assert any("module load python && globus-compute-endpoint list" in c for c in cmds)


# ---- teardown reports what was MEASURED (review 2026-09-05, Fix-now #1) ------------------------------------------

async def test_teardown_aborts_when_ssh_itself_fails_and_keeps_the_record(tmp_path):
    # A one-time-code facility whose shared connection expired (or any host that refuses our key): `stop`
    # never ran on the login node. NOTHING else may be attempted, the report must say so, and the record
    # (pin + seeded-flag) must survive so a later teardown can still wipe the token copy.
    from hpc_bridge.state import EndpointRecord, LoginNodeStore

    class _Denied(_FakeRemoteCLI):
        async def stop(self, name):
            self.calls.append(("stop", name))
            return (255, "u@login02: Permission denied (gssapi-with-mic,keyboard-interactive,hostbased).")

    cli = _Denied()
    store = LoginNodeStore(tmp_path / "e.json")
    store.put(EndpointRecord(endpoint_id="eid-1", login_host="login02", alias="a", user="u", key_path=None,
                             name="hpc-bridge", provisioned_at="t", seeded_credentials=True))
    fac = SlurmFacility(_profile(), cli=cli, store=store, alias="a")
    report = await fac.teardown("eid-1", wipe_credentials=True)
    assert report["ssh_failed"] and not report["stopped"] and not report["deleted"] and not report["credentials_wiped"]
    assert "keyboard-interactive" in report["error"]
    assert _kinds(cli) == ["stop"]  # no delete, no wipe, no close: nothing pretended
    assert store.get(alias="a", name="hpc-bridge").seeded_credentials is True  # the record stays


def _test_clock(monkeypatch) -> dict:
    """The teardown's waits on the test's clock: each `_sleep` moves it on, nothing really sleeps, and the teardown's
    real-time bound reads it (`time.monotonic`; the event loop keeps the real one: conftest)."""
    clock = {"t": 0.0}

    async def advance(s):
        clock["t"] += s

    monkeypatch.setattr(remote, "_sleep", advance)
    monkeypatch.setattr(remote.time, "monotonic", lambda: clock["t"])
    return clock


async def test_teardown_treats_a_gce_stop_error_as_stopped_only_if_the_daemon_is_gone(monkeypatch):
    class _Traceback(_FakeRemoteCLI):
        async def stop(self, name):
            self.calls.append(("stop", name))
            return (1, "Traceback … psutil.NoSuchProcess")

    clock = _test_clock(monkeypatch)
    cli = _Traceback(status="configured")  # the daemon did die on the way out
    assert (await SlurmFacility(_profile(), cli=cli).teardown("eid-1"))["stopped"] is True
    assert clock["t"] == 0   # read once: gone, no wait
    cli2 = _Traceback(status="running")  # it did not, all the while the teardown watched
    report = await SlurmFacility(_profile(), cli=cli2).teardown("eid-1")
    assert report["stopped"] is False and report["stop_waited"] == remote._STOP_SETTLE_S
    assert report["shutting_down"] is False   # the stop never said it signalled the manager: it failed


# gce 4.12's `stop`, live on Anvil 2026-12-12: it signals the manager, waits 10 s for it (psutil), and exits non-zero
# with this traceback when the manager is not gone by then — the manager finished its shutdown half a second later
GCE_STOP_GAVE_UP = ('Traceback (most recent call last):\n  File ".../psutil/_psposix.py", line 123, in sleep\n'
                    '    raise TimeoutExpired(timeout, pid=pid, name=proc_name)\n'
                    'psutil.TimeoutExpired: timeout after 10 seconds (pid=4242)')


class _SlowManager(_FakeRemoteCLI):
    """A manager whose own shutdown takes `exits_after` seconds (the test's clock) after `stop`, which gives up waiting
    for it (GCE_STOP_GAVE_UP); `list` says running until then."""

    def __init__(self, clock: dict, exits_after: float) -> None:
        super().__init__()
        self.clock, self.exits_after, self.stopped_at = clock, exits_after, None

    async def stop(self, name):
        self.calls.append(("stop", name))
        self.stopped_at = self.clock["t"]
        return (1, GCE_STOP_GAVE_UP)

    async def status(self, name):
        self.calls.append(("status", name))
        gone = self.stopped_at is not None and self.clock["t"] - self.stopped_at >= self.exits_after
        return "configured" if gone else "running"


async def test_teardown_waits_out_a_manager_still_shutting_down_after_its_stop(monkeypatch):
    clock = _test_clock(monkeypatch)
    cli = _SlowManager(clock, exits_after=4.0)
    report = await SlurmFacility(_profile(), cli=cli).teardown("eid-1", wipe_credentials=True)
    assert report["stopped"] is True and report["deleted"] is True and report["error"] == "", report
    assert 4.0 <= clock["t"] <= 4.0 + remote._STOP_SETTLE_POLL_S   # waited it out, read every poll interval
    assert _kinds(cli)[:2] == ["stop", "status"] and _kinds(cli).index("delete") > _kinds(cli).index("stop")


async def test_teardown_judges_a_manager_still_running_only_after_its_bounded_wait(monkeypatch):
    clock = _test_clock(monkeypatch)
    cli = _SlowManager(clock, exits_after=1e9)
    report = await SlurmFacility(_profile(), cli=cli).teardown("eid-1", wipe_credentials=True)
    assert report["stopped"] is False and not report["deleted"] and not report["credentials_wiped"], report
    assert clock["t"] == remote._STOP_SETTLE_S == report["stop_waited"]   # bounded: never past it
    assert report["shutting_down"] is True and "TimeoutExpired" in report["error"]   # signalled, and still exiting
    assert _kinds(cli).count("status") == int(remote._STOP_SETTLE_S / remote._STOP_SETTLE_POLL_S) + 1
    assert "delete" not in _kinds(cli) and "wipe" not in _kinds(cli)   # nothing removed from under a live manager


# gce 4.18's `stop` ends both ways with `sys.exit(-1)`, which a shell reads as 255: ssh's own code for no connection
GCE_4_18_GONE = "Endpoint <hpc-bridge> could not be terminated\nAttempting Endpoint <hpc-bridge> cleanup"
GCE_4_18_GAVE_UP = ("Encountered timeout attempting to stop endpoint hpc-bridge, Please try deleting the endpoint again "
                    "with the --force flag")


@pytest.mark.parametrize("said,after,stopped,shutting_down", [
    (GCE_4_18_GONE, "Stopped", True, False), (GCE_4_18_GAVE_UP, "Stopped", True, False),
    (GCE_4_18_GAVE_UP, "Running", False, True)], ids=["exited as it was signalled", "exited late", "still exiting"])
async def test_a_gce_stop_that_exits_minus_one_is_not_read_as_ssh_failing(tmp_path, monkeypatch, said, after, stopped,
                                                                          shutting_down):
    """Live on Crux, 2026-12-25: the manager had shut down, and the teardown said that it was STILL RUNNING and had
    removed nothing. The CLI's real command lines, run by bash with a stand-in `globus-compute-endpoint`."""
    _test_clock(monkeypatch)
    ran = tmp_path / "ran"
    gce = tmp_path / "bin" / "globus-compute-endpoint"
    gce.parent.mkdir()
    row = f"| 11111111-1111-1111-1111-111111111111 | {after} | hpc-bridge |"
    gce.write_text(f"#!/bin/sh\necho \"$1\" >> '{ran}'\ncase $1 in\nstop) echo '{said}' >&2; exit 255;;\n"
                   f"list) echo '| Endpoint ID | Status | Endpoint Name |'; echo '{row}';;\nesac\n")
    gce.chmod(0o755)

    async def here(target, script, *, login=False, stdin=None, timeout=120.0):
        p = await asyncio.create_subprocess_exec(
            "bash", "-c", script, stdin=asyncio.subprocess.DEVNULL, stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE, env={"PATH": f"{gce.parent}:/usr/bin:/bin", "HOME": str(tmp_path)})
        out, err = await p.communicate()
        return p.returncode, out.decode(), err.decode()

    monkeypatch.setattr(remote, "ssh_exec", here)
    cli = RemoteEndpointCLI(SshTarget("h", "u", "k"), "true")
    monkeypatch.setattr(cli, "use_working_venv", None)
    report = await SlurmFacility(_profile(), cli=cli).teardown("eid-1")
    assert (report["ssh_failed"], report["stopped"], report["deleted"]) == (False, stopped, stopped), report
    assert report.get("shutting_down", False) is shutting_down and ("delete" in ran.read_text().split()) is stopped

    async def refused(target, script, **_kw):   # ssh's own 255 still means that nothing ran there
        return 255, "", "ssh: connect to host h port 22: Connection refused"

    monkeypatch.setattr(remote, "ssh_exec", refused)
    assert (await SlurmFacility(_profile(), cli=cli).teardown("eid-1"))["ssh_failed"] is True


async def test_a_manager_read_running_then_a_list_that_times_out_is_never_removed_from_under(monkeypatch):
    # review round 1, #1: a "running" read, then a `list` that timed out, made the stop "unconfirmed" (None), and the
    # delete, the uep dirs' rm and the token store's wipe all ran with the manager last measured running
    class _RunningThenSlow(_SlowManager):
        async def status(self, name):
            if "status" in _kinds(self):
                self.calls.append(("status", name))
                raise TimeoutError()
            return await super().status(name)

    clock = _test_clock(monkeypatch)
    cli = _RunningThenSlow(clock, exits_after=1e9)
    fac = SlurmFacility(_profile(), cli=cli)
    fac._seeded_credentials = True
    report = await fac.teardown("eid-1", wipe_credentials=True)
    assert report["stopped"] is False and report["stop_waited"] == 0.0 and report["shutting_down"] is True, report
    assert not {"delete", "remove_uep_dirs", "wipe"} & set(_kinds(cli)), _kinds(cli)
    # a FIRST read that times out measured nothing: unconfirmed, as before (a slow filesystem)
    class _SlowFirst(_SlowManager):
        async def status(self, name):
            raise TimeoutError()

    assert (await SlurmFacility(_profile(), cli=_SlowFirst(clock, 1e9)).teardown("eid-1"))["stopped"] is None


async def test_the_wait_for_a_manager_is_bounded_in_real_time_and_says_how_long_it_watched(monkeypatch):
    # review round 1, #6: the bound counted only the sleeps, and each `list` had `_gce`'s 120 s — a slow login node
    # made the wait 30 s + 7 slow lists while the answer said 30 s
    clock = _test_clock(monkeypatch)

    class _SlowList(_SlowManager):
        async def status(self, name):
            clock["t"] += 12.0   # each `list` takes 12 s on this login node
            return await super().status(name)

    report = await SlurmFacility(_profile(), cli=_SlowList(clock, exits_after=1e9)).teardown("eid-1")
    assert report["stopped"] is False and clock["t"] < remote._STOP_SETTLE_S + 12.0 + remote._STOP_SETTLE_POLL_S
    assert report["stop_waited"] == clock["t"]   # what it said is how long it watched, the lists included


async def test_a_list_that_times_out_during_the_wait_is_not_known_and_removes_nothing(monkeypatch):
    # review round 2, #1: a read that timed out (its own `_gce` timeout) may have been about to say "running": it is
    # not known, and not known removes nothing
    class _TimesOut(_SlowManager):
        async def status(self, name):
            raise TimeoutError()

    cli = _TimesOut(_test_clock(monkeypatch), 1e9)
    fac = SlurmFacility(_profile(), cli=cli)
    fac._seeded_credentials = True
    report = await fac.teardown("eid-1", wipe_credentials=True)
    assert report["stopped"] is None and "timed out" in report["error"], report   # unconfirmed: nothing measured
    assert not {"delete", "remove_uep_dirs", "wipe"} & set(_kinds(cli)), _kinds(cli)
    assert not report["deleted"] and not report["credentials_wiped"]


async def test_a_slow_stop_that_worked_is_torn_down_its_slow_list_is_waited_for(monkeypatch):
    # review round 3, #1: on a uniformly slow login node (Expanse) the stop's ssh timed out and its `list` re-check took
    # longer than 30 s and said "configured". f0d38fd waited for that `list` (its own 120 s) and tore down; a cut at the
    # teardown's 30 s made every retry NOT CONFIRMED. Each read has its own timeout again; the wait's real-time bound
    # caps the rest, and may be overrun by one read.
    import asyncio

    monkeypatch.setattr(remote, "_TEARDOWN_SSH_S", 0.05)   # stands for 30 s; the `list` below for 30-120 s

    class _SlowButGone(_FakeRemoteCLI):
        async def stop(self, name):
            self.calls.append(("stop", name))
            raise TimeoutError()   # the stop's ssh timed out; it went through on the login node

        async def status(self, name):
            self.calls.append(("status", name))
            await asyncio.sleep(0.3)   # slower than 30 s, inside `_gce`'s own 120 s
            return "configured"

    cli = _SlowButGone()
    fac = SlurmFacility(_profile(), cli=cli)
    fac._seeded_credentials = True
    report = await fac.teardown("eid-1", wipe_credentials=True)
    assert report["stopped"] is True and report["deleted"] and report["credentials_wiped"], report


async def test_an_unconfirmed_stop_removes_nothing_only_a_read_that_says_stopped_does(monkeypatch):
    # review round 2, #1: the stop timed out and so did its re-check — before, "unconfirmed" went on to delete
    class _AllSlow(_FakeRemoteCLI):
        async def stop(self, name):
            self.calls.append(("stop", name))
            raise TimeoutError()

        async def status(self, name):
            self.calls.append(("status", name))
            raise TimeoutError()

    cli = _AllSlow()
    fac = SlurmFacility(_profile(), cli=cli)
    fac._seeded_credentials = True
    report = await fac.teardown("eid-1", wipe_credentials=True)
    assert report["stopped"] is None and _kinds(cli) == ["stop", "status"], _kinds(cli)
    assert not report["deleted"] and not report["credentials_wiped"]


async def test_a_list_that_fails_after_the_stop_says_the_manager_is_not_known_never_shutting_down(monkeypatch):
    # review round 1, #5: a failed `list` (status None) read as "still shutting down 0 s after"
    clock = _test_clock(monkeypatch)

    class _ListBroke(_SlowManager):
        async def status(self, name):   # None, with the failure kept, as RemoteEndpointCLI.status reads a failed `list`
            self.calls.append(("status", name))
            self.last_list_error = "AttributeError: 'Texttable' object has no attribute '_width'"

    cli = _ListBroke(clock, exits_after=1e9)
    report = await SlurmFacility(_profile(), cli=cli).teardown("eid-1", wipe_credentials=True)
    assert report["stopped"] is False and report["shutting_down"] is False, report
    assert "Texttable" in report["state_unknown"] and "delete" not in _kinds(cli)
    assert "no login node is recorded" in report["error"]   # the hint stays: nothing says gce reached the manager

    class _NotListed(_SlowManager):   # `list` answered, without this endpoint: its manager was not measured either
        async def status(self, name):
            """None, and no failure kept."""

    report = await SlurmFacility(_profile(), cli=_NotListed(clock, 1e9)).teardown("eid-1")
    assert report["stopped"] is False and report["shutting_down"] is False, report
    assert report["state_unknown"] == "`globus-compute-endpoint list` did not show the endpoint after the stop"


async def test_a_manager_that_outlives_the_wait_twice_is_stuck_not_shutting_down(monkeypatch):
    # review round 1, #4: one that ignores the stop was "still shutting down" on every call, forever
    cli = _SlowManager(_test_clock(monkeypatch), exits_after=1e9)
    fac = SlurmFacility(_profile(), cli=cli)
    first = await fac.teardown("eid-1")
    second = await fac.teardown("eid-1")
    assert first["shutting_down"] is True and not first.get("stuck"), first
    assert second["shutting_down"] is False and second["stuck"] is True, second
    assert (await fac.teardown("eid-2"))["shutting_down"] is True   # another endpoint starts its own count


class _Moody(_SlowManager):
    """A manager that is either hung (it ignores the stop) or stops at once, as `mode` says."""

    mode = "hung"

    async def stop(self, name):
        self.calls.append(("stop", name))
        return (0, "") if self.mode == "clean" else (1, GCE_STOP_GAVE_UP)

    async def status(self, name):
        self.calls.append(("status", name))
        return "running" if self.mode == "hung" else "configured"


@pytest.mark.parametrize("between", ["a teardown that stopped it", "a new start of its manager"])
async def test_a_later_life_of_the_same_endpoint_starts_its_own_count(monkeypatch, between):
    # review round 2, #3: the count was never cleared, so a later manager of the same id (re-adopted after a failed
    # delete, or started again by a bring-up) was "stuck" on its first slow stop
    cli = _Moody(_test_clock(monkeypatch), 1e9)
    fac = SlurmFacility(_profile(), cli=cli)
    assert (await fac.teardown("fake-eid"))["shutting_down"] is True
    cli.mode = "clean"
    if between == "a teardown that stopped it":
        assert (await fac.teardown("fake-eid"))["stopped"] is True
    else:
        assert (await fac.provision(Profile(mode="interactive"))).endpoint_id == "fake-eid"   # `start`: a new manager
    cli.mode = "hung"
    later = await fac.teardown("fake-eid")
    assert later["shutting_down"] is True and not later.get("stuck"), later


async def test_teardown_keeps_the_record_when_delete_failed(tmp_path):
    from hpc_bridge.state import EndpointRecord, LoginNodeStore

    class _NoDelete(_FakeRemoteCLI):
        async def delete(self, name):
            self.calls.append(("delete", name))
            return False

    store = LoginNodeStore(tmp_path / "e.json")
    store.put(EndpointRecord(endpoint_id="eid-1", login_host="login02", alias="a", user="u", key_path=None,
                             name="hpc-bridge", provisioned_at="t", seeded_credentials=True))
    report = await SlurmFacility(_profile(), cli=_NoDelete(), store=store, alias="a").teardown("eid-1")
    assert report["stopped"] and not report["deleted"]
    assert store.get(alias="a", name="hpc-bridge") is not None  # the directory is still there: so is our record


async def test_teardown_credentials_wiped_is_measured():
    class _WipeFails(_FakeRemoteCLI):
        async def wipe_storage_db(self, name=None):
            self.calls.append(("wipe", "hpc-bridge"))
            return False

    fac = SlurmFacility(_profile(), cli=_WipeFails())
    fac._seeded_credentials = True
    report = await fac.teardown("eid-1", wipe_credentials=True)
    assert report["credentials_wiped"] is False  # rm failed: never claim the token copy is gone


def test_the_facilitys_defaults_say_what_a_block_asks_for():
    # `config_template`'s second half: what a new runtime's config starts with, which hpc-bridge's own job reads
    import dataclasses

    slurm = dataclasses.replace(_profile(), exclusive=False, max_blocks=4, nodes_per_block=3,
                                scheduler_options="#SBATCH --constraint=A100", available_accelerators=4)
    d = SlurmFacility(slurm, cli=None).config_template(Profile())[1]
    assert (d["partition"], d["account"], d["walltime"]) == ("debug", "ACC", slurm.walltime)
    assert (d["nodes_per_block"], d["max_blocks"], d["exclusive"]) == (3, 4, False)
    assert (d["scheduler_options"], d["available_accelerators"]) == ("#SBATCH --constraint=A100", 4)
    # unset: no key, so a slice or a whole node is decided by the partition (Expanse `shared`: 2026-10-06)
    plain = SlurmFacility(_profile(), cli=None).config_template(Profile())[1]
    assert not {"exclusive", "scheduler_options", "available_accelerators", "cpus_per_node"} & set(plain)
    # PBS has cores of its own to ask for, and no `exclusive`
    pbs = dataclasses.replace(_pbs_profile(), exclusive=False, select_options="system=polaris")
    d = SlurmFacility(pbs, cli=None).config_template(Profile())[1]
    assert (d["cpus_per_node"], d["select_options"]) == (32, "system=polaris") and "exclusive" not in d


def test_the_expanse_entry_asks_for_a_non_exclusive_block():
    from hpc_bridge.catalog.bundled import BundledCatalog
    from hpc_bridge.facility.remote import profile_from_catalog_entry

    seeds = Path(remote.__file__).resolve().parents[1] / "catalog" / "seed"
    entry = next(e for e in BundledCatalog(seeds / "sdsc-expanse.yaml").entries() if e.id == "expanse")
    assert entry.defaults.exclusive is False
    assert profile_from_catalog_entry(entry, user="u", account="abc123").exclusive is False
