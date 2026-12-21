"""After a one-time code opens the shared SSH connection, login_shell rides it — only where it reaches the endpoint's
node (the value-study pilot, 2026-12-16, product finding 2; review round 1 of #386, S1).

What happened, in both T4 runs of arm B: `complete_preauth` opened the ControlMaster for the alias the user named
(`login`); the bring-up rode it and pinned the login node the manager started on (`login02.hpcb.test`: a HostName
override on the alias). OpenSSH keys a master's socket by `%C`, a hash that includes the HostName, so the pinned target
had ANOTHER socket: `login_shell` opened a new connection and met the second factor again ("Permission denied
(keyboard-interactive)") — the escape hatch was shut.

Round 0 gave the pin the alias's socket outright; review round 1 (S1) showed why not: the control dir is every
hpc-bridge process's, and another session's master for the alias may sit on another login node — a pinned target then
ran its steps there. Now a pinned target rides the alias's master only while that master is open AND reaches the
endpoint's own node, asked each time (`RemoteEndpointCLI.alias_master_on_node`, mux only); otherwise the pin keeps its
own socket, as before. A bring-up on a pin checks the node in each of its steps (`steps_on_node`); the teardown's
footprint read rides only a master on the node and checks it again.

The ssh here is a fake on PATH that keys masters exactly as OpenSSH does — by the expanded ControlPath, `%C` hashing the
HostName — and answers a new connection on its MFA "login node" only with a one-time code (askpass), never in BatchMode.
A new connection to the bare alias lands on FAKE_SSH_ALIAS_NODE; one with a HostName on that host, or on
FAKE_SSH_HOSTNAME_NODE where set (a load-balanced pin).
"""
from __future__ import annotations

import asyncio
import json
import os
import stat
import sys

import pytest

from hpc_bridge import preauth
from hpc_bridge.facility import remote
from hpc_bridge.facility.remote import MachineProfile, RemoteEndpointCLI, SlurmFacility, SshTarget
from hpc_bridge.profile import Profile

pytestmark = pytest.mark.skipif(sys.platform == "win32", reason="the fake ssh is a POSIX script")

ALIAS = "login"
NODE = "login02.hpcb.test"     # where the alias's round robin lands, and where the manager runs
OTHER = "login01.hpcb.test"

# A fake OpenSSH client. Its masters are files at the EXPANDED ControlPath (what a real master's socket is), `%C` a hash
# of the HostName, port and user; a master file holds the node it reaches. Every invocation is logged as JSON.
_FAKE_SSH = r'''
import hashlib, json, os, subprocess, sys

args = sys.argv[1:]
WITH_ARG = set("bcDEeFIiJLlmOopQRSWw")
opts, flags, req, dest, cmd = {}, set(), None, None, []
i = 0
while i < len(args):
    a = args[i]
    if dest is None and a == "--":
        i += 1
        dest = args[i] if i < len(args) else None
        cmd = args[i + 1:]
        break
    if dest is None and a.startswith("-") and len(a) > 1:
        letters = a[1:]
        for j, ch in enumerate(letters):
            if ch in WITH_ARG:
                val = letters[j + 1:] or args[i + 1]
                if not letters[j + 1:]:
                    i += 1
                if ch == "o":
                    k, _, v = val.partition("=")
                    opts.setdefault(k.lower(), v)
                elif ch == "O":
                    req = val
                else:
                    opts.setdefault("-" + ch, val)
                break
            flags.add(ch)
        i += 1
        continue
    dest = a
    cmd = args[i + 1:]
    break

user, _, host = (dest or "").rpartition("@")
user = user or os.environ.get("USER", "me")
hostname = opts.get("hostname") or host
port = opts.get("port") or opts.get("-p") or "22"
cp = opts.get("controlpath")
if cp and "%C" in cp:
    cp = cp.replace("%C", hashlib.sha1(f"{hostname}{port}{user}".encode()).hexdigest())
state = os.environ["FAKE_SSH_DIR"]


def log(**kw):
    with open(os.path.join(state, "log.jsonl"), "a") as fh:
        fh.write(json.dumps({**kw, "path": cp, "hostname": hostname}) + "\n")


def master():
    return open(cp).read().strip() if cp and os.path.isfile(cp) else None


if "G" in flags:
    print(f"hostname {hostname}\nuser {user}\nport {port}")
    if cp:
        print(f"controlpath {cp}")
    sys.exit(0)
if req == "check":
    log(op="check", alive=master() is not None)
    if master() is not None:
        print("Master running (pid=4242)", file=sys.stderr)
        sys.exit(0)
    print(f"Control socket connect({cp}): No such file or directory", file=sys.stderr)
    sys.exit(255)
if req == "exit":
    if cp and os.path.isfile(cp):
        os.unlink(cp)
    sys.exit(0)

node = master()
if node is None:
    if opts.get("controlmaster", "no") == "no" or opts.get("proxycommand") == "false":
        log(op="refused-no-master")
        print("Connection closed", file=sys.stderr)
        sys.exit(255)
    code_file = os.environ.get("HPCB_CODE_FILE")
    code = open(code_file).read().strip() if code_file and os.path.isfile(code_file) else ""
    if os.environ.get("FAKE_SSH_MFA") == "1" and not code:
        log(op="denied")   # BatchMode on an MFA node: the second factor is needed, nothing ran
        print(f"{user}@{hostname}: Permission denied (keyboard-interactive).", file=sys.stderr)
        sys.exit(255)
    node = (os.environ.get("FAKE_SSH_HOSTNAME_NODE") or hostname) if hostname != host \
        else os.environ["FAKE_SSH_ALIAS_NODE"]
    log(op="login", code=bool(code), node=node)
    if cp:
        os.makedirs(os.path.dirname(cp), exist_ok=True)
        with open(cp, "w") as fh:
            fh.write(node)
if "N" in flags or not cmd:
    sys.exit(0)
log(op="run", node=node)
line = " ".join(cmd)
for lead in ("bash -lc ", "bash -c "):
    if line.startswith(lead):
        line = "bash -c " + line[len(lead):]
env = {**os.environ, "FAKE_NODE": node, "PATH": os.environ["FAKE_SSH_NODE_PATH"]}
p = subprocess.run(["/bin/sh", "-c", line], env=env, capture_output=True, text=True)
sys.stdout.write(p.stdout)
sys.stderr.write(p.stderr)
sys.exit(p.returncode)
'''


@pytest.fixture
def fake_ssh(tmp_path, monkeypatch):
    """The fake `ssh` (a wrapper file of our own in tmp — never a link to a real binary), a fake `uname` for the node
    it runs a command on, and the log of every invocation."""
    bin_dir, node_bin, state = tmp_path / "bin", tmp_path / "node-bin", tmp_path / "ssh-state"
    for d in (bin_dir, node_bin, state):
        d.mkdir()
    ssh = bin_dir / "ssh"
    ssh.write_text(f"#!{sys.executable}\n{_FAKE_SSH}")
    uname = node_bin / "uname"
    uname.write_text('#!/bin/sh\necho "$FAKE_NODE"\n')
    for f in (ssh, uname):
        assert not f.is_symlink()
        f.chmod(f.stat().st_mode | stat.S_IXUSR)
    real_path = os.environ.get("PATH", "")
    monkeypatch.setenv("PATH", f"{bin_dir}{os.pathsep}{real_path}")
    monkeypatch.setenv("FAKE_SSH_NODE_PATH", f"{node_bin}{os.pathsep}{real_path}")
    monkeypatch.setenv("FAKE_SSH_DIR", str(state))
    monkeypatch.setenv("FAKE_SSH_ALIAS_NODE", NODE)
    monkeypatch.setenv("FAKE_SSH_MFA", "1")
    log = state / "log.jsonl"

    def entries(op: str | None = None) -> list[dict]:
        if not log.exists():
            return []
        rows = [json.loads(ln) for ln in log.read_text().splitlines()]
        return [r for r in rows if op is None or r["op"] == op]

    return entries


def _cli(tmp_path) -> RemoteEndpointCLI:
    cli = RemoteEndpointCLI(SshTarget(host=ALIAS, user="u", control_dir=str(tmp_path / "cm"), connect_timeout=5),
                            "true", remote_dir=str(tmp_path / "gc"))
    (tmp_path / "gc").mkdir(exist_ok=True)
    return cli


def _pin(cli: RemoteEndpointCLI) -> None:
    """The pin the bring-up makes (or binding reads back from the record): the alias with NODE's HostName, NODE known."""
    cli.rebind(NODE, remote.SshRoute(hostname=ALIAS))
    cli.login_node = NODE


async def _code(cli: RemoteEndpointCLI, tmp_path) -> None:
    """complete_preauth: the alias's master, opened with a one-time code."""
    ok, why = await asyncio.to_thread(preauth.open_master_with_code, cli._unpinned() if remote._is_pinned(cli.target)
                                      else cli.target, "262521", state_dir=tmp_path)
    assert ok, why


def _facility(cli: RemoteEndpointCLI) -> SlurmFacility:
    return SlurmFacility(MachineProfile(name="fake", endpoint_name="hpc-bridge-fake", env_setup="true",
                                        interface="eth0", partition="debug", account="a", worker_init="true"), cli,
                         alias=ALIAS)


async def test_after_the_alias_code_login_shell_to_the_pinned_node_rides_it(tmp_path, fake_ssh):
    # RED before the fix: the pinned target's own `%C` socket had no master — a new connection, the second factor
    # again (exit 255, "Permission denied (keyboard-interactive)")
    cli = _cli(tmp_path)
    await _code(cli, tmp_path)                       # the alias's master lands on NODE (the round robin's pick)
    _pin(cli)                                        # …where the bring-up started the manager
    rc, out, err = await cli.login_exec("echo hi; uname -n")
    assert rc == 0, err
    assert out.split() == ["hi", NODE]
    assert fake_ssh("denied") == [] and len(fake_ssh("login")) == 1   # one sign-in, ever
    assert all(r["op"] != "login" or r["code"] for r in fake_ssh())   # and that one the user's


async def test_another_sessions_master_on_another_node_is_never_ridden(tmp_path, fake_ssh, monkeypatch):
    # review round 1 of #386, S1 (the reviewer's shared_socket.py), on a one-time-code host: the alias's master in the
    # shared control dir reaches OTHER, the endpoint runs on NODE — the pinned target never rides it; it asks for its
    # own sign-in as before (nothing ran anywhere)
    monkeypatch.setenv("FAKE_SSH_ALIAS_NODE", OTHER)
    cli = _cli(tmp_path)
    await _code(cli, tmp_path)
    _pin(cli)
    rc, _out, err = await cli.login_exec("echo should-not-run")
    assert rc == 255 and "Permission denied" in err
    # the one thing run on OTHER is the check of which node that master reaches (`uname -n`), never the command
    assert len([r for r in fake_ssh("run") if r["node"] == OTHER]) == 1


async def test_on_a_key_host_a_pin_lands_on_its_node_beside_another_sessions_master(tmp_path, fake_ssh, monkeypatch):
    # S1 for real on a key host: another hpc-bridge session's bare-alias master sits on OTHER; this session's endpoint
    # runs on NODE. Its login_shell and its teardown's node-checked stop both run on NODE (round 0: both on OTHER, the
    # stop a WrongLoginNode)
    monkeypatch.setenv("FAKE_SSH_MFA", "0")
    monkeypatch.setenv("FAKE_SSH_ALIAS_NODE", OTHER)
    other = _cli(tmp_path)
    assert (await other.login_exec("uname -n"))[1].strip() == OTHER
    cli = _cli(tmp_path)
    _pin(cli)
    (tmp_path / "gc" / "hpc-bridge-fake").mkdir(parents=True)
    (tmp_path / "gc" / "hpc-bridge-fake" / "daemon.pid").write_text("4242\n")   # the manager runs, on NODE
    assert (await cli.login_exec("uname -n"))[1].strip() == NODE
    await cli._gce("stop", "hpc-bridge-fake", on_node="hpc-bridge-fake", timeout=20)   # no WrongLoginNode
    assert {r["node"] for r in fake_ssh("run")} == {OTHER, NODE}


async def test_a_bring_up_on_a_pin_that_lands_elsewhere_changes_nothing_there(tmp_path, fake_ssh, monkeypatch):
    # S1: a bring-up on a pinned target checks the node in each step — a load-balanced pin landing on OTHER while the
    # manager's pid file says it runs (on NODE) raises WrongLoginNode before any config is written or start runs
    monkeypatch.setenv("FAKE_SSH_MFA", "0")
    monkeypatch.setenv("FAKE_SSH_HOSTNAME_NODE", OTHER)
    cli = _cli(tmp_path)
    _pin(cli)
    cli.venv_ready = "checked"   # (the endpoint venv: not under test)
    gc = tmp_path / "gc" / "hpc-bridge-fake"
    gc.mkdir(parents=True)
    (gc / "daemon.pid").write_text("4242\n")
    fac = _facility(cli)

    async def no_venv():
        return None

    fac._ensure_venv = no_venv   # type: ignore[method-assign]
    with pytest.raises(remote.WrongLoginNode):
        await fac.provision(Profile())
    assert not (gc / "config.yaml").exists() and not (gc / "user_config_template.yaml.j2").exists()
    assert cli.steps_on_node is None
    assert (gc / "daemon.pid").read_text() == "4242\n"


async def test_the_ssh_ride_still_finds_the_alias_master_for_a_scheduler_command(tmp_path, fake_ssh):
    # a cancel's qdel/scancel is right from any login node: the ride (#372) tries the pin's master, then the alias's
    cli = _cli(tmp_path)
    await _code(cli, tmp_path)
    _pin(cli)
    got = await _facility(cli).over_open_master("echo ride", timeout=30.0)
    assert got is not None and got[1] == 0 and got[2].strip() == "ride"
    assert fake_ssh("denied") == []


@pytest.mark.slow
async def test_the_footprint_after_a_teardown_rides_only_a_master_on_the_node(tmp_path, fake_ssh, monkeypatch):
    # review round 1, F3: the teardown's read never signs in (a one-time-code host counts a failed one; fail2ban too)
    # and never reads another node's processes as this one's
    import uuid
    eid = str(uuid.uuid4())   # this test's own: another test's process tree on this machine never counts here
    cli = _cli(tmp_path)
    _pin(cli)
    assert await cli.footprint(eid) is None                       # no master open: nothing read, nothing tried
    assert fake_ssh("login") == [] and fake_ssh("denied") == []
    await _code(cli, tmp_path)                                    # the alias's master, on NODE
    fp = await cli.footprint(eid)
    assert fp is not None and fp.node == NODE and fp.processes == 0
    monkeypatch.setenv("FAKE_SSH_ALIAS_NODE", OTHER)              # …and one on OTHER instead
    for f in (tmp_path / "cm").iterdir():
        f.unlink()
    await _code(cli, tmp_path)
    assert await cli.footprint(eid) is None
