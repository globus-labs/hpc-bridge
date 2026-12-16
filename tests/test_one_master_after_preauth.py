"""After a one-time code opens the shared SSH connection, every later ssh rides it (the value-study pilot, 2026-12-16,
product finding 2; vault `Planned/Value hypotheses - pilot 2026-12.md`).

What happened, in both T4 runs of arm B: `complete_preauth` opened the ControlMaster for the alias the user named
(`login`); the bring-up rode it and pinned the login node the manager started on (`login02.hpcb.test`: a HostName
override on the alias). OpenSSH keys a master's socket by `%C`, a hash that includes the HostName, so the pinned target
had ANOTHER socket: `login_shell` opened a new connection and met the second factor again ("Permission denied
(keyboard-interactive)") — the escape hatch was shut.

Now a pinned target carries the alias's own socket (`SshTarget.control_path`, worked out by `ssh -G` when the pin is
made: `remote.alias_socket`): one master per sign-in, which `login_shell`, the bootstrap and the SSH ride all use. The
pin still decides where a NEW connection lands (its HostName override), and every step that must run on the endpoint's
node checks the node first.

The ssh here is a fake on PATH that keys masters exactly as OpenSSH does — by the expanded ControlPath, `%C` hashing the
HostName — and answers a new connection on its MFA "login node" only with a one-time code (askpass), never in BatchMode.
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
from hpc_bridge.state import EndpointRecord, LoginNodeStore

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
    node = hostname if hostname != host else os.environ["FAKE_SSH_ALIAS_NODE"]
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
    return RemoteEndpointCLI(SshTarget(host=ALIAS, user="u", control_dir=str(tmp_path / "cm"), connect_timeout=5),
                             "true")


@pytest.mark.real_alias_socket
async def test_after_the_alias_code_login_shell_to_the_pinned_node_rides_the_same_master(tmp_path, fake_ssh):
    # RED before the fix: the pinned target's `%C` hashed its HostName override — another socket, a new connection,
    # the second factor again (exit 255, "Permission denied (keyboard-interactive)")
    cli = _cli(tmp_path)
    ok, why = await asyncio.to_thread(preauth.open_master_with_code, cli.target, "262521", state_dir=tmp_path)
    assert ok, why
    assert [e["op"] for e in fake_ssh() if e["op"] != "check"] == ["login"]   # (it checks the master it opened)
    await asyncio.to_thread(cli.rebind, NODE)              # the bring-up pins the node it started the manager on
    assert cli.target.host == NODE and cli.target.ssh_alias == ALIAS
    rc, out, err = await cli.login_exec("echo hi; uname -n")
    assert rc == 0, err
    assert out.split() == ["hi", NODE]
    assert fake_ssh("denied") == [] and len(fake_ssh("login")) == 1   # one sign-in, ever
    # the pinned target's every ssh names that one socket: its check, its close, a later sign-in command
    sock = cli.target.control_path
    assert sock and "%C" not in sock and sock == fake_ssh("login")[0]["path"]
    assert await asyncio.to_thread(cli.target.master_alive)
    assert f"ControlPath={sock}" in cli.target.preauth_command()
    assert f"ControlPath={sock}" in " ".join(cli.target.control_argv("exit"))
    assert f"HostName={NODE}" in " ".join(cli.target.argv("true"))   # a NEW connection still lands on the pin


@pytest.mark.real_alias_socket
async def test_the_ssh_ride_finds_the_one_master_and_checks_it_once(tmp_path, fake_ssh):
    cli = _cli(tmp_path)
    assert (await asyncio.to_thread(preauth.open_master_with_code, cli.target, "262521", state_dir=tmp_path))[0]
    await asyncio.to_thread(cli.rebind, NODE)
    fac = SlurmFacility(MachineProfile(name="fake", endpoint_name="hpc-bridge-fake", env_setup="true",
                                       interface="eth0", partition="debug", account="a", worker_init="true"), cli, alias=ALIAS)
    before = len(fake_ssh("check"))
    got = await fac.over_open_master("echo ride; uname -n", timeout=30.0)
    assert got is not None
    _host, rc, out, _err = got
    assert rc == 0 and out.split() == ["ride", NODE]
    assert len(fake_ssh("check")) == before + 1 and fake_ssh("denied") == []   # the pin and the alias: one socket


@pytest.mark.real_alias_socket
async def test_a_key_host_bring_up_leaves_one_master_not_two(tmp_path, fake_ssh, monkeypatch):
    # no second factor: hpc-bridge's own first ssh (ControlMaster=auto) opened the alias's master; after the pin, the
    # pinned target rides it instead of opening a second connection to the node
    monkeypatch.setenv("FAKE_SSH_MFA", "0")
    cli = _cli(tmp_path)
    assert (await cli.login_exec("true"))[0] == 0
    await asyncio.to_thread(cli.rebind, NODE)
    assert (await cli.login_exec("uname -n"))[1].strip() == NODE
    assert len(fake_ssh("login")) == 1
    assert len(list((tmp_path / "cm").iterdir())) == 1


@pytest.mark.real_alias_socket
async def test_a_pin_read_back_from_its_record_shares_the_alias_socket_too(tmp_path, fake_ssh):
    # a server restart binds the pin from endpoints.json (binding.py): the user's own master for the alias — their
    # terminal's, or the sign-in hpc-bridge asked for — serves it
    cli = _cli(tmp_path)
    assert (await asyncio.to_thread(preauth.open_master_with_code, cli.target, "262521", state_dir=tmp_path))[0]
    again = _cli(tmp_path)
    await asyncio.to_thread(again.rebind, NODE, remote.SshRoute(hostname=ALIAS))
    assert (await again.login_exec("uname -n"))[1].strip() == NODE
    assert fake_ssh("denied") == []


def test_without_an_answer_from_ssh_the_pin_keeps_its_own_socket(monkeypatch):
    # `ssh -G` could not say (no ssh, a refused config): the pin's own `%C`, as before — nothing shared on a guess
    monkeypatch.setattr(remote, "alias_socket", lambda target: None)
    cli = RemoteEndpointCLI(SshTarget(host=ALIAS, user="u", control_dir="/tmp/cm"), "true")
    cli.rebind(NODE, remote.SshRoute(hostname=ALIAS))
    assert cli.target.control_path is None and "ControlPath=/tmp/cm/%C" in " ".join(cli.target.argv("true"))


def test_dropping_the_pin_drops_its_shared_socket(monkeypatch):
    monkeypatch.setattr(remote, "alias_socket", lambda target: "/tmp/cm/the-alias-socket")
    cli = RemoteEndpointCLI(SshTarget(host=ALIAS, user="u", control_dir="/tmp/cm"), "true")
    cli.rebind(NODE, remote.SshRoute(hostname=ALIAS))
    assert cli.target.control_path == "/tmp/cm/the-alias-socket"
    fac = SlurmFacility(MachineProfile(name="fake", endpoint_name="hpc-bridge-fake", env_setup="true",
                                       interface="eth0", partition="debug", account="a", worker_init="true"), cli, alias=ALIAS)
    alias = fac._alias_target()
    assert alias.control_path is None and alias.host == ALIAS and alias.ssh_alias is None


async def test_a_shared_master_on_another_node_keeps_the_pin(tmp_path, monkeypatch):
    # the one master reached another login node: it may be the alias's (the user's sign-in landed there), which says
    # nothing about the pin — the pin is kept (its HostName still lands a new connection on the node), and the
    # teardown's own node checks refuse that master as before
    monkeypatch.setattr(remote, "alias_socket", lambda target: str(tmp_path / "cm" / "alias"))
    cli = RemoteEndpointCLI(SshTarget(host=ALIAS, user="u", control_dir=str(tmp_path / "cm")), "true")
    cli.rebind(NODE, remote.SshRoute(hostname=ALIAS))
    cli.login_node = NODE
    asked: list[SshTarget] = []

    async def node_over_master(target):
        asked.append(target)
        return OTHER

    cli.node_over_master = node_over_master   # type: ignore[method-assign]
    store = LoginNodeStore(tmp_path / "endpoints.json")
    store.put(EndpointRecord(endpoint_id="eid", login_host=NODE, alias=ALIAS, user="u", key_path=None,
                             name="hpc-bridge-fake", provisioned_at="2026-12-16T00:00:00+00:00"))
    fac = SlurmFacility(MachineProfile(name="fake", endpoint_name="hpc-bridge-fake", env_setup="true",
                                       interface="eth0", partition="debug", account="a", worker_init="true"), cli, store=store,
                        alias=ALIAS)
    pinned = cli.target
    await fac.ride_master_on_node()
    assert len(asked) == 1                                  # one socket: asked once
    assert cli.target == pinned                             # nothing ridden elsewhere…
    assert store.get(alias=ALIAS, name="hpc-bridge-fake").login_host == NODE   # …and the pin kept
    words = fac._on_another_node(remote.WrongLoginNode(OTHER, NODE), [])
    assert cli.target == pinned and store.get(alias=ALIAS, name="hpc-bridge-fake").login_host == NODE
    assert f"ControlPath={tmp_path / 'cm' / 'alias'}" in words["error"]   # close the one master, sign in again
