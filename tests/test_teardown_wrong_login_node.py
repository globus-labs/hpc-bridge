"""Teardown on a load-balanced login pool (NERSC Perlmutter, live 2026-12-02).

`perlmutter.nersc.gov` resolves to 15 addresses, and each address is itself load-balanced over the login nodes. The user
opened an SSH ControlMaster for the alias `perlmutter`; hpc-bridge bootstrapped over it on login node login36, and pinned
the address that connection reached ($SSH_CONNECTION: 128.55.126.1). The teardown needed ssh to that pin. The user opened
a second master straight to 128.55.126.1, and it landed on ANOTHER login node. There:
- `globus-compute-endpoint stop` read the shared home's daemon.pid (pid 507618, alive on login36) and failed with
  `NoSuchProcess`, and `remove_uep_dirs` had already deleted the live endpoint's `uep.*` dirs (F-P1);
- the teardown then closed the ssh master anyway, so the retry it asked for needed a fresh MFA login (F-P3);
- the failure finished while no call waited, and the next teardown_endpoint started over and answered with an unrelated
  ssh denial, so the real failure was never seen (F-P4).

The login pool here is hermetic: two login nodes on one shared home (a temp dir). Every ssh the CLI sends runs as a local
shell command on the node its connection lands on (`uname -n` says which); a connection with no open master lands
round-robin, as through a load balancer, and on an MFA pool it is refused. A fake `globus-compute-endpoint` behaves as
the real one did live: `stop` finds the pid only on the node where the manager runs; `list` reads the shared pid file.
"""
from __future__ import annotations

import asyncio
import os
import stat
import subprocess
import sys
from pathlib import Path

import pytest

from hpc_bridge import connect, server
from hpc_bridge.context import AppCtx, ShapeRuntime
from hpc_bridge.facility import remote
from hpc_bridge.facility.remote import MachineProfile, RemoteEndpointCLI, SlurmFacility, SshTarget
from hpc_bridge.lifecycle import EndpointState
from hpc_bridge.models import ShellOutcome
from hpc_bridge.profile import Profile
from hpc_bridge.state import EndpointRecord, LoginNodeStore

pytestmark = pytest.mark.skipif(sys.platform == "win32", reason="the login nodes are POSIX shells")

ALIAS = "perlmutter"
PIN = "128.55.126.1"                 # the address the bootstrap's connection reached: load-balanced, not a node
NODE, OTHER = "login36", "login12"   # where the manager runs / where a new connection to the pin landed
PID = "507618"
NAME = "hpc-bridge-perlmutter"
EID = "0b0c2f6e-1d2a-4c55-9a77-7e8b1c2d3e4f"

FAKE_UNAME = '#!/bin/sh\n[ "$1" = -n ] && { echo "$FAKE_NODE"; exit 0; }\necho Linux\n'
FAKE_RM = '#!/bin/sh\necho "$FAKE_NODE rm $*" >> "$FAKE_LOG"\nexec /bin/rm "$@"\n'   # every rm, and the node it ran on
# globus-compute-endpoint as it behaved live: the pid file is on the SHARED home, the process on ONE node. Its `stop`
# with no pid file is gce 4.18's own: "Endpoint not active.", exit 0 (Endpoint.stop_endpoint).
FAKE_GCE = r'''#!/bin/sh
echo "$FAKE_NODE $*" >> "$FAKE_LOG"
cmd="$1"; shift
d="$HOME/.globus_compute"
running_here() { [ -f "$d/$1/daemon.pid" ] && grep -qx "$(cat "$d/$1/daemon.pid")" "$FAKE_PROCS/$FAKE_NODE"; }
case "$cmd" in
  stop)
    name="$1"; pid="$(cat "$d/$name/daemon.pid" 2>/dev/null)"
    [ -e "$d/$name/daemon.pid" ] || { echo "Endpoint not active."; exit 0; }
    if running_here "$name"; then
      grep -vx "$pid" "$FAKE_PROCS/$FAKE_NODE" > "$FAKE_PROCS/.t" || true; mv "$FAKE_PROCS/.t" "$FAKE_PROCS/$FAKE_NODE"
      rm -f "$d/$name/daemon.pid"; echo "stopped"; exit 0
    fi
    echo "psutil.NoSuchProcess: process PID not found (pid=$pid)" >&2; exit 1 ;;
  delete)
    force=""; while [ "${1#--}" != "$1" ]; do [ "$1" = --force ] && force=1; shift; done
    name="$1"
    if [ -f "$d/$name/daemon.pid" ] && [ -z "$force" ]; then echo "Endpoint $name is currently running" >&2; exit 1; fi
    rm -rf "$d/$name"; echo "deleted"; exit 0 ;;
esac
exit 2
'''


class Pool:
    """Two login nodes behind one load-balanced name, one shared home. `masters`: the ControlMasters open, keyed as
    ssh keys them (%C: the HostName a target connects to — the alias, or a pin's override) -> the node each reached."""

    def __init__(self, tmp_path: Path, *, mfa: bool, lands: tuple[str, ...] = (OTHER, NODE)) -> None:
        self.mfa = mfa
        self.home = tmp_path / "home"
        self.bin = tmp_path / "bin"
        self.procs = tmp_path / "procs"
        self.log = tmp_path / "gce.log"
        for d in (self.home, self.bin, self.procs):
            d.mkdir()
        for name, text in (("uname", FAKE_UNAME), ("globus-compute-endpoint", FAKE_GCE), ("rm", FAKE_RM)):
            p = self.bin / name
            p.write_text(text)
            p.chmod(p.stat().st_mode | stat.S_IXUSR)
        self.log.write_text("")
        (self.procs / NODE).write_text(f"{PID}\n")     # the manager's process: on login36 only
        (self.procs / OTHER).write_text("4242\n")
        gc = self.home / ".globus_compute"
        (gc / NAME).mkdir(parents=True)
        (gc / NAME / "daemon.pid").write_text(PID)
        (gc / NAME / "config.yaml").write_text("amqp_port: 443\n")
        (gc / f"uep.{EID}.0f00").mkdir()
        (gc / "storage.db").write_text("tokens")
        self.masters: dict[str, str] = {}
        self.next_node = list(lands)   # a NEW connection lands on whichever the balancer picks next
        self.sent: list[tuple[str, str]] = []   # (node, remote command) for every ssh that ran

    @staticmethod
    def key(target: SshTarget) -> str:
        return target.host

    def land(self, target: SshTarget) -> str | None:
        k = self.key(target)
        if k in self.masters:
            return self.masters[k]
        if self.mfa:
            return None        # BatchMode, no master: a second factor is needed, and nothing ran
        node = self.next_node.pop(0)
        self.next_node.append(node)
        if target.control_dir:
            self.masters[k] = node   # ControlMaster=auto: this connection stays open as the master
        return node

    async def ssh_exec(self, target, script, *, login=False, stdin=None, timeout=120.0):
        node = self.land(target)
        if node is None:
            return 255, "", f"{target.host}: Permission denied (publickey,password,keyboard-interactive)."
        self.sent.append((node, script))
        env = {"HOME": str(self.home), "PATH": f"{self.bin}{os.pathsep}{os.environ.get('PATH', '')}",
               "FAKE_NODE": node, "FAKE_PROCS": str(self.procs), "FAKE_LOG": str(self.log)}
        # bash runs the script, never as a login shell here: `bash -l` would read this machine's own login files
        p = await asyncio.to_thread(subprocess.run, ["bash", "-c", script], input=stdin, capture_output=True,
                                    text=True, env=env, timeout=60, check=False)
        return p.returncode, p.stdout, p.stderr

    # what the world looks like afterwards: every globus-compute-endpoint and rm that RAN, by node
    def gce_ran_on(self, node: str) -> list[str]:
        return [ln.split(" ", 1)[1] for ln in self.log.read_text().splitlines() if ln.split(" ", 1)[0] == node]

    def manager_runs(self) -> bool:
        return PID in (self.procs / NODE).read_text().split()

    def left(self) -> dict[str, bool]:
        gc = self.home / ".globus_compute"
        return {"endpoint dir": (gc / NAME).exists(), "uep dirs": any(gc.glob(f"uep.{EID}.*")),
                "storage.db": (gc / "storage.db").exists()}


class _Cli(RemoteEndpointCLI):
    """hpc-bridge's real CLI — its commands, its guard, its target — over the fake pool. Only what reads the scheduler
    or the endpoint's venv is answered here, and `close` / the open-master check act on the pool's masters."""

    def __init__(self, pool: Pool, target: SshTarget) -> None:
        super().__init__(target, "true")
        self.pool = pool
        self.closed: list[str] = []
        self.cancelled: list[str] = []

    async def use_working_venv(self, started=None):
        return True, ""

    async def status(self, name):   # `list`: globus-compute reads the SHARED pid file (fresh: a live manager touches it)
        d = self.pool.home / ".globus_compute" / name
        return "running" if (d / "daemon.pid").exists() else "configured" if d.exists() else None

    async def cancel_blocks(self, endpoint_id, scheduler="slurm"):
        self.cancelled.append(endpoint_id)
        return ["4711"]   # the scheduler is the cluster's: from any login node

    async def close(self):
        self.closed.append(self.target.host)
        return self.pool.masters.pop(self.pool.key(self.target), None) is not None

    async def node_over_master(self, target):   # `ssh -O check`, then `uname -n` over it: never a new connection
        return self.pool.masters.get(self.pool.key(target))


def _profile() -> MachineProfile:
    return MachineProfile(name="perlmutter", endpoint_name=NAME, env_setup="true", interface="hsn0",
                          partition="regular", account="m0000", worker_init="true")


def _world(tmp_path, monkeypatch, *, mfa: bool = True, masters: dict[str, str], node: str | None = NODE,
           multiplex: bool = True, lands: tuple[str, ...] = (OTHER, NODE)) -> tuple[Pool, SlurmFacility]:
    """Perlmutter after the bootstrap: the manager on login36, the pin an address, `masters` open. `node`: the login
    node recorded for the endpoint (None: started before hpc-bridge recorded one). `multiplex` False: no ControlMaster,
    so every ssh is a new connection, landing in `lands` order."""
    pool = Pool(tmp_path, mfa=mfa, lands=lands)
    pool.masters.update(masters)
    monkeypatch.setattr(remote, "ssh_exec", pool.ssh_exec)
    monkeypatch.setattr(connect, "_master_alive", lambda t: pool.key(t) in pool.masters)

    async def _no_wait(_s):
        return None

    monkeypatch.setattr(remote, "_sleep", _no_wait)
    cli = _Cli(pool, SshTarget(ALIAS, "user", control_dir=str(tmp_path / "cm") if multiplex else None))
    cli.rebind(PIN, remote.SshRoute(hostname="perlmutter.nersc.gov"))   # the pin, as provision set it
    cli.login_node = node            # the node the bootstrap's start reported (binding loads it from the record)
    store = LoginNodeStore(tmp_path / "endpoints.json")
    store.put(EndpointRecord(endpoint_id=EID, login_host=PIN, alias=ALIAS, user="user", key_path=None, name=NAME,
                             provisioned_at="2026-12-02T00:00:00+00:00", seeded_credentials=True))
    fac = SlurmFacility(_profile(), cli, store=store, alias=ALIAS)
    return pool, fac


async def _released(a, command, session_id="default", shape="compute"):
    await asyncio.sleep(0)
    return ShellOutcome(phase="complete", exit_code=0, stdout="released 1\n", block_state="warm")


def _app(fac, monkeypatch) -> AppCtx:
    app = AppCtx(facility=fac, profile=Profile(), state=EndpointState(endpoint_id=EID))
    app.machine = "perlmutter"
    app.shapes["login"] = ShapeRuntime(user_endpoint_config={"provider_type": "LocalProvider"})
    monkeypatch.setattr(server, "_run_shell", _released)
    return app


# ---- F-P1: every step that changes a login node's state runs only on the node the endpoint runs on --------------------

async def test_the_live_perlmutter_teardown_rides_the_master_that_lands_on_the_endpoints_node(tmp_path, monkeypatch):
    # live: the alias master (the user's) reached login36; the master to the pinned address reached another node
    pool, fac = _world(tmp_path, monkeypatch, masters={ALIAS: NODE, PIN: OTHER})
    res = await server._teardown_endpoint(_app(fac, monkeypatch))
    assert pool.gce_ran_on(OTHER) == [], f"globus-compute-endpoint ran on {OTHER}: {pool.gce_ran_on(OTHER)}"
    assert not any(node == OTHER and ("rm " in cmd or "globus-compute-endpoint" in cmd) for node, cmd in pool.sent), \
        f"a state-changing step went to {OTHER}: {[c for n, c in pool.sent if n == OTHER]}"
    assert not pool.manager_runs() and not any(pool.left().values()), pool.left()
    assert res.status == "down", res.notice


async def test_a_connection_that_lands_on_another_node_changes_nothing_there_and_says_which(tmp_path, monkeypatch):
    # only the master to the pin is open, and it reached login12: nothing hpc-bridge can ride reaches login36
    pool, fac = _world(tmp_path, monkeypatch, masters={PIN: OTHER})
    app = _app(fac, monkeypatch)
    res = await server._teardown_endpoint(app)
    assert pool.gce_ran_on(OTHER) == [], f"globus-compute-endpoint ran on {OTHER}: {pool.gce_ran_on(OTHER)}"
    assert pool.manager_runs() and all(pool.left().values()), f"removed from under the live manager: {pool.left()}"
    assert res.status == "up" and res.notice.startswith("TEARDOWN FAILED"), res.notice
    assert OTHER in res.notice and NODE in res.notice and "NoSuchProcess" not in res.notice, res.notice
    # the pinned address served another login node: it names no node, and is no longer pinned
    rec = fac.store.get(alias=ALIAS, name=NAME)
    assert rec is not None and rec.login_host is None and rec.seeded_credentials
    # the user opens a connection through the alias that lands on login36, as the answer says, and calls again
    pool.masters[ALIAS] = NODE
    again = await server._teardown_endpoint(app)
    assert again.status == "down" and not pool.manager_runs() and not any(pool.left().values()), again.notice
    assert pool.gce_ran_on(OTHER) == []


async def test_each_state_changing_step_checks_the_node_in_the_same_command(tmp_path, monkeypatch):
    # the steps themselves, each over a connection that lands on login12 (no routing in between)
    for step in ("stop", "delete", "remove_uep_dirs", "wipe_storage_db"):
        (tmp_path / step).mkdir()
        pool, fac = _world(tmp_path / step, monkeypatch, mfa=False, masters={PIN: OTHER})
        before = pool.left()
        refused = None
        try:
            if step == "stop":
                await fac.cli.stop(NAME)
            elif step == "delete":
                await fac.cli.delete(NAME)
            elif step == "remove_uep_dirs":
                await fac.cli.remove_uep_dirs(EID)
            else:
                await fac.cli.wipe_storage_db()
        except Exception as exc:  # noqa: BLE001 - the refusal is checked below, after the world
            refused = str(exc)
        assert pool.gce_ran_on(OTHER) == [] and pool.left() == before and pool.manager_runs(), (step, pool.left())
        assert refused is not None and OTHER in refused and NODE in refused, (step, refused)


async def test_the_node_check_is_plain_posix_sh_and_lets_the_right_node_through(tmp_path, monkeypatch):
    pool, fac = _world(tmp_path, monkeypatch, mfa=False, masters={PIN: NODE})
    rc, _err = await fac.cli.stop(NAME)
    await fac.cli.remove_uep_dirs(EID)
    assert rc == 0 and not pool.manager_runs() and not pool.left()["uep dirs"]
    guard = next(cmd for node, cmd in pool.sent if "rm -rf" in cmd)
    assert "uname -n" in guard and "!" not in guard   # tcsh expands `!` even inside single quotes


async def test_start_records_the_login_nodes_hostname_from_the_same_connection(tmp_path, monkeypatch):
    sent = []

    async def fake(target, cmd, *, login=False, stdin=None, timeout=120.0):
        sent.append(cmd)
        return 0, f"noise\nHPCB_HOST=login36.chn.perlmutter.nersc.gov\nHPCB_ADDR={PIN}\nHPCB_NODE={NODE}\n", ""

    monkeypatch.setattr(remote, "ssh_exec", fake)
    cli = RemoteEndpointCLI(SshTarget(ALIAS, "user"), "true")

    async def eid(name):
        return EID

    cli._await_endpoint_id = eid
    await cli.start(NAME)
    assert getattr(cli, "login_node", None) == NODE
    assert "uname -n" in sent[0] and "globus-compute-endpoint start" in sent[0]   # one connection: no second guess


async def test_the_login_node_is_recorded_with_the_endpoint_and_read_back_at_the_next_connect(tmp_path, monkeypatch):
    from hpc_bridge import binding
    from tests.test_remote_facility import _BootstrapCLI, _no_endpoints

    class _Boot(_BootstrapCLI):
        async def start(self, name):
            self.login_node = NODE
            return ("fake-eid", None, PIN)

    store_path = tmp_path / "hpc-bridge-state" / "endpoints.json"
    store = LoginNodeStore(store_path)
    monkeypatch.setattr(remote, "_routable_pin", lambda *a, **k: None)
    monkeypatch.setattr(remote, "_ssh_route", lambda alias: remote.SshRoute(hostname="perlmutter.nersc.gov"))
    fac = SlurmFacility(_profile(), cli=_Boot(status=None, remote_db_present=True), client_factory=_no_endpoints,
                        store=store, alias=ALIAS)
    await fac.bootstrap(Profile(mode="interactive"))
    rec = store.get(alias=ALIAS, name=NAME)
    assert rec is not None and getattr(rec, "login_node", None) == NODE
    again = binding._slurm_facility(_profile(), alias=ALIAS, user="user")
    assert getattr(again.cli, "login_node", None) == NODE


# ---- F-P3: a teardown that failed keeps the ssh master open, so the retry rides it -------------------------------------

async def test_a_failed_teardown_leaves_the_ssh_master_open(tmp_path, monkeypatch):
    pool, fac = _world(tmp_path, monkeypatch, masters={PIN: OTHER})
    await fac.teardown(EID, wipe_credentials=True)
    assert fac.cli.closed == [] and PIN in pool.masters


async def test_a_stop_that_fails_on_the_right_node_leaves_the_ssh_master_open_too(tmp_path, monkeypatch):
    pool, fac = _world(tmp_path, monkeypatch, masters={PIN: NODE})
    (pool.procs / NODE).write_text("")   # the manager is not where the pid file says: the stop fails, `list` says running
    report = await fac.teardown(EID, wipe_credentials=True)
    assert report["stopped"] is False and fac.cli.closed == [] and PIN in pool.masters


# ---- F-P4: the call after a failed teardown reports THAT failure -------------------------------------------------------

async def test_a_failure_that_finished_with_no_call_waiting_is_the_next_calls_answer(tmp_path, monkeypatch):
    from tests.fakes import FakeFacility

    hold = asyncio.Event()
    runs = []

    class _F(FakeFacility):
        cli = None

        async def teardown(self, eid, *, wipe_credentials=False):
            runs.append(eid)
            if len(runs) == 1:
                await hold.wait()
                return {"stopped": False, "deleted": False, "credentials_wiped": False, "ssh_kept": "",
                        "ssh_failed": False, "error": f"psutil.NoSuchProcess: process PID not found (pid={PID})"}
            # what a fresh start met live: the master was gone, and a new login needs a second factor
            return {"stopped": False, "deleted": False, "credentials_wiped": False, "ssh_kept": "",
                    "ssh_failed": True, "error": "user@128.55.126.1: Permission denied (publickey,keyboard-interactive)."}

    app = _app(_F(), monkeypatch)
    monkeypatch.setenv("HPC_BRIDGE_TEARDOWN_WAIT_S", "0.05")
    first = await server._teardown_endpoint(app)
    assert first.status == "tearing_down"
    hold.set()
    await asyncio.wait({app.teardown_task}, timeout=5)   # it fails with nobody waiting
    second = await server._teardown_endpoint(app)
    assert runs == [EID], f"a second teardown was started ({runs}) instead of reporting the first one's failure"
    assert second.status == "up" and "NoSuchProcess" in second.notice and "Permission denied" not in second.notice
    # ...once: the call after that is the retry it asked for (a failure is a request to act and call again)
    monkeypatch.delenv("HPC_BRIDGE_TEARDOWN_WAIT_S")
    third = await server._teardown_endpoint(app)
    assert runs == [EID, EID] and third.status == "up"


# ---- round 2 (the adversarial review of 02799b9) ----------------------------------------------------------------------

async def test_with_no_node_recorded_a_stop_that_failed_removes_nothing_and_says_why(tmp_path, monkeypatch):
    # an endpoint started before hpc-bridge recorded its node: nothing can check where the ssh landed. The stop failed
    # there (NoSuchProcess) and `list` still says running: nothing after it may run, or the notice would lie
    pool, fac = _world(tmp_path, monkeypatch, masters={PIN: OTHER}, node=None)
    res = await server._teardown_endpoint(_app(fac, monkeypatch))
    assert pool.manager_runs() and all(pool.left().values()), f"removed from under the live manager: {pool.left()}"
    assert [c.split()[0] for c in pool.gce_ran_on(OTHER)] == ["stop"], pool.gce_ran_on(OTHER)
    assert res.status == "up" and res.notice.startswith("TEARDOWN FAILED — nothing was removed"), res.notice
    assert "no login node is recorded" in res.notice, res.notice


async def test_a_teardown_that_reached_another_node_still_cancels_the_blocks_and_says_so(tmp_path, monkeypatch):
    pool, fac = _world(tmp_path, monkeypatch, masters={PIN: OTHER})
    res = await server._teardown_endpoint(_app(fac, monkeypatch))
    assert fac.cli.cancelled == [EID], "the scheduler cancel (cluster-wide) was skipped"
    assert "4711" in res.notice and pool.manager_runs(), res.notice


async def test_the_way_to_the_right_node_says_it_may_take_several_logins(tmp_path, monkeypatch):
    _pool, fac = _world(tmp_path, monkeypatch, masters={PIN: OTHER})
    res = await server._teardown_endpoint(_app(fac, monkeypatch))
    assert "may take several tries" in res.notice, res.notice


async def test_a_manager_stopped_by_hand_is_torn_down_from_any_login_node(tmp_path, monkeypatch):
    # the user stopped it on login36 themselves (gce 4.18's stop removes daemon.pid); the teardown lands on login12
    pool, fac = _world(tmp_path, monkeypatch, masters={PIN: OTHER})
    (pool.home / ".globus_compute" / NAME / "daemon.pid").unlink()
    (pool.procs / NODE).write_text("")
    res = await server._teardown_endpoint(_app(fac, monkeypatch))
    assert res.status == "down" and not any(pool.left().values()), (res.notice, pool.left())


async def test_riding_the_alias_master_keeps_the_pin_for_the_rest_of_the_session(tmp_path, monkeypatch):
    # a per-node pin (Midway's kind) with no master open; the alias master reaches the node: it is ridden for THIS
    # teardown only. The pin was never seen elsewhere, so the next retry or repair goes to the pinned node again
    pool, fac = _world(tmp_path, monkeypatch, masters={ALIAS: NODE})
    (pool.procs / NODE).write_text("")   # the stop fails there: the teardown ends `up`, with the session going on
    await server._teardown_endpoint(_app(fac, monkeypatch))
    assert fac.cli.target.host == PIN and fac.cli.target.ssh_alias == ALIAS, fac.cli.target
    assert fac.store.get(alias=ALIAS, name=NAME).login_host == PIN


async def test_after_down_every_shared_connection_stays_open_and_the_notice_says_how_to_close_it(tmp_path, monkeypatch):
    # the user's masters stay as they were: their terminal, another session or a sweep may ride them (2026-12-11 —
    # a teardown had closed the master the user signed in with, and the next contact needed a fresh passcode)
    pool, fac = _world(tmp_path, monkeypatch, masters={ALIAS: NODE, PIN: OTHER})
    res = await server._teardown_endpoint(_app(fac, monkeypatch))
    assert res.status == "down" and PIN in pool.masters and ALIAS in pool.masters and fac.cli.closed == []
    assert "nothing of this session stays open" not in res.notice, res.notice
    assert "shared SSH connection was left open" in res.notice and "-O exit" in res.notice, res.notice
    assert "was closed" not in res.notice, res.notice


async def test_node_over_master_never_logs_in_without_an_open_master(tmp_path, monkeypatch):
    # the real method, a fake `ssh` on PATH: with no master (`ssh -O check` 255) nothing else is sent
    log = tmp_path / "ssh.log"
    fake = tmp_path / "bin" / "ssh"
    fake.parent.mkdir()
    fake.write_text('#!/bin/sh\necho "$*" >> "$SSH_LOG"\ncase " $* " in *" -O check "*) exit "$CHECK_RC" ;; esac\n'
                    'echo login36\n')
    fake.chmod(fake.stat().st_mode | stat.S_IXUSR)
    monkeypatch.setenv("PATH", f"{fake.parent}{os.pathsep}{os.environ.get('PATH', '')}")
    monkeypatch.setenv("SSH_LOG", str(log))
    cli = RemoteEndpointCLI(SshTarget(ALIAS, "user", control_dir=str(tmp_path / "cm")), "true")
    monkeypatch.setenv("CHECK_RC", "255")
    assert await cli.node_over_master(cli.target) is None
    assert [ln for ln in log.read_text().splitlines()] == [ln for ln in log.read_text().splitlines() if "-O check" in ln]
    assert len(log.read_text().splitlines()) == 1
    monkeypatch.setenv("CHECK_RC", "0")
    assert await cli.node_over_master(cli.target) == "login36"
    assert any(ln.endswith(remote.remote_bash("uname -n")) for ln in log.read_text().splitlines())


async def test_on_a_pool_with_no_master_each_step_checks_in_the_same_command(tmp_path, monkeypatch):
    # every ssh is a new connection, landing login36 then login12: a check sent as its own ssh would pass on login36
    # and let the step itself run on login12. Nothing may run on login12.
    for step in ("stop", "delete", "remove_uep_dirs", "wipe_storage_db"):
        (tmp_path / step).mkdir()
        pool, fac = _world(tmp_path / step, monkeypatch, mfa=False, masters={}, multiplex=False, lands=(NODE, OTHER))
        try:
            if step == "stop":
                await fac.cli.stop(NAME)
            elif step == "delete":
                await fac.cli.delete(NAME)
            elif step == "remove_uep_dirs":
                await fac.cli.remove_uep_dirs(EID)
            else:
                await fac.cli.wipe_storage_db()
        except remote.WrongLoginNode:   # a refusal on login12 is fine; what ran there is checked
            pass
        assert pool.gce_ran_on(OTHER) == [], (step, pool.gce_ran_on(OTHER))


def test_a_node_name_that_is_not_a_hostname_is_never_put_in_a_command():
    cli = RemoteEndpointCLI(SshTarget(ALIAS, "user"), "true")
    cli.login_node = "login36\n"
    assert cli._node_check() == ""
