"""The node's side of service advertisement (vault `Modules/counterpart.md`, "The services a node says it runs"): the
hermetic tier.

A job's command, or a command on a swarm's node, writes the small services it runs to its node's HPCB_SERVICES_FILE;
the node program reads that file, adds what only the node knows — the address other nodes reach it by, whether
something listens on each port — and pushes the whole list on change. What these pin:
(a) the address (`fabric_host`): each rung of the ladder over a node's network handed in (`FakeNet`), never a loopback
    or link-local one, and only a plain interface name taken as the one asked for;
(b) the file (`clean_services`, `read_services`): the strict schema, a hostile or half-written file, a `host` the
    workload claims;
(c) the ports (`listeners`, `heard`): /proc/net/tcp and tcp6 in the kernel's own format, and unreadable ones;
(d) the look (`see_services`, `Advertiser`): one stat a look, sent on change, again until one went and every 300 s, a
    list that keeps changing at most every 30 s, an empty list once the file is gone, nothing where there never was
    one;
(e) a filesystem that hangs costs the services only: not the loop that asks, not a sample, not a metric;
(f) the events: a node's, a steward's and a sampler's, each with its own identity, none past its end;
(g) Linux only: a real port of this process, and the node's real network.

Nothing here reaches a network, an exchange or a scheduler.
"""
from __future__ import annotations

import asyncio
import contextlib
import errno
import ipaddress
import json
import os
import socket
import subprocess
import sys
import threading
import time
import uuid
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Any

import pytest

from hpc_bridge import counterpart as cp
from hpc_bridge import node_install

LINUX = pytest.mark.skipif(not sys.platform.startswith("linux"), reason="the kernel's own files: Linux only")
JOB = "job-0123456789ab"
BOX = str(uuid.uuid4())


# ---- (a) the address other nodes reach this one by -------------------------------------------------------------------

def _inet6(addr: str, nic: str, scope: str = "00") -> str:
    """A line of /proc/net/if_inet6."""
    return f"{ipaddress.IPv6Address(addr).packed.hex()} 02 40 {scope} 80 {nic:>8}\n"


class FakeNet:
    """A node's network, as `fabric_host` reads it: each interface's IPv4 address (None: it has none), the IPv6 table,
    what its own name resolves to, and the addresses its default routes leave from."""

    def __init__(self, v4: dict[str, str | None], *, v6: str = "", names: tuple[str, ...] = (),
                 routes: tuple[str, ...] = (), host: str = "node-07") -> None:
        self.v4, self.v6, self.names, self.routes, self.host = v4, v6, names, routes, host
        self.asked: list[str] = []

    def nics(self) -> list[str]:
        return list(self.v4)

    def ipv4(self, nic: str) -> str:
        self.asked.append(nic)
        if nic not in self.v4:
            raise OSError(errno.ENODEV, "No such device")
        if (got := self.v4[nic]) is None:
            raise OSError(errno.EADDRNOTAVAIL, "Cannot assign requested address")
        return got

    def inet6(self) -> str:
        return self.v6

    def lookup(self, host: str) -> list[str]:
        return list(self.names) if host == self.host else []

    def route(self) -> list[str]:
        return list(self.routes)

    def hostname(self) -> str:
        return self.host


def test_the_interface_asked_for_gives_its_ipv4_address():
    net = FakeNet({"lo": "127.0.0.1", "eth0": "192.0.2.7", "eth1": "10.7.0.7", "hsn0": "10.9.0.7"})
    assert cp.fabric_host("eth1", net) == "10.7.0.7"
    assert net.asked == ["eth1"]   # nothing else was looked at


def test_an_interface_with_no_ipv4_address_gives_its_global_ipv6_one():
    v6 = _inet6("::1", "lo", "10") + _inet6("fe80::7", "hsn1", "20") + _inet6("2001:db8::7", "hsn1")
    assert cp.fabric_host("hsn1", FakeNet({"hsn1": None, "hsn0": "10.9.0.7"}, v6=v6)) == "2001:db8::7"
    # …and one with only a link-local IPv6 address has none another node can use: its sibling's
    v6 = _inet6("fe80::7", "hsn1", "20")
    assert cp.fabric_host("hsn1", FakeNet({"hsn1": None, "hsn0": "10.9.0.7"}, v6=v6)) == "10.9.0.7"


@pytest.mark.parametrize("nics", [
    {"eth0": "192.0.2.7", "ib0": "10.8.0.7", "hsn10": "10.9.0.10", "hsn2": "10.9.0.2"},                 # not there
    {"eth0": "192.0.2.7", "ib0": "10.8.0.7", "hsn10": "10.9.0.10", "hsn2": "10.9.0.2", "hsn1": None},   # no address
], ids=["ENODEV", "EADDRNOTAVAIL"])
def test_a_missing_interface_falls_back_to_the_first_of_its_own_family(nics):
    assert cp.fabric_host("hsn1", FakeNet(nics)) == "10.9.0.2"
    assert cp.fabric_host("enP7s7", FakeNet({**nics, "enP2s0": "10.6.0.7"})) == "10.6.0.7"


def test_with_none_asked_for_the_fast_networks_come_in_order():
    nics: dict[str, str | None] = {"lo": "127.0.0.1", "eth0": "192.0.2.7", "bond0": "10.5.0.7", "ib1": "10.8.0.8",
                                   "ib0": "10.8.0.7", "hsn0": "10.9.0.7"}
    assert cp.fabric_host(None, FakeNet(nics)) == "10.9.0.7"
    del nics["hsn0"]
    assert cp.fabric_host(None, FakeNet(nics)) == "10.8.0.7"
    del nics["ib0"], nics["ib1"]
    assert cp.fabric_host(None, FakeNet(nics)) == "10.5.0.7"
    # …and before the node's own name, for an interface asked for whose family has no other
    assert cp.fabric_host("eno3", FakeNet(nics, names=("192.0.2.7",))) == "10.5.0.7"


@pytest.mark.parametrize("nic", ["docker0", "virbr0", "veth12ab", "br-0a1b", "cni0", "flannel.1", "tap0", "lo"])
def test_a_virtual_interface_is_never_a_fallback(nic):
    net = FakeNet({nic: "172.17.0.1"}, names=("192.0.2.7",))
    sibling = next(p for p in (*cp.VIRTUAL_NICS, "lo") if nic.startswith(p)).rstrip("-") + "9"
    assert cp.fabric_host(sibling, net) == "192.0.2.7"
    assert nic not in net.asked


def test_with_no_fast_network_the_node_s_own_name_then_its_default_route_then_the_name_itself():
    nics: dict[str, str | None] = {"lo": "127.0.0.1", "eth0": "192.0.2.7"}
    # (Debian's 127.0.1.1 for the machine's own name, and IPv6's loopback and link-local ones: never)
    names = ("127.0.1.1", "::1", "fe80::7%eth0", "192.0.2.8")
    assert cp.fabric_host(None, FakeNet(nics, names=names, routes=("192.0.2.9",))) == "192.0.2.8"
    assert cp.fabric_host(None, FakeNet(nics, names=names[:3], routes=("169.254.3.4", "192.0.2.9"))) == "192.0.2.9"
    assert cp.fabric_host(None, FakeNet(nics, names=names[:3], routes=("0.0.0.0",))) == "node-07"
    assert cp.fabric_host("eth7", FakeNet({})) == "node-07"   # (nothing at all is known of its network)


@pytest.mark.parametrize("address", ["127.0.0.1", "127.8.8.8", "169.254.7.7", "0.0.0.0", "224.0.0.1"])
def test_an_address_no_other_node_can_use_is_passed_over(address):
    assert cp.fabric_host("eth1", FakeNet({"eth1": address, "eth0": "192.0.2.7"})) == "192.0.2.7"


@pytest.mark.parametrize("asked", [
    "", None, 7, ["hsn0", "hsn1"], "{{ interface }}", "hsn0,hsn1", "ifname:hsn0", "eth0; id", "$(id)", "../eth0", "-eth0",
    "a" * 16, "eth0\n", "hsn 0"])
def test_only_a_plain_interface_name_is_taken_as_the_one_asked_for(asked):
    assert cp.plain_interface(asked) is None
    net = FakeNet({"hsn0": "10.9.0.7", "eth0": "192.0.2.7"})
    assert cp.fabric_host(asked, net) == "10.9.0.7"
    assert net.asked == ["hsn0"]   # what is no name never reached the kernel


@pytest.mark.parametrize("name", ["eth1", "hsn0.561", "bond0.2210", "enP7s7", "ib0", "enp0s31f6"])
def test_the_interfaces_facilities_name_are_plain_names(name):
    assert cp.plain_interface(name) == name


def test_a_network_that_cannot_be_read_gives_the_node_s_name(monkeypatch):
    """The real readers, where the kernel has none of these files (or the tests' machine is no Linux): no raise."""
    class Bare(cp.Net):
        def nics(self) -> list[str]:
            raise OSError(errno.ENOENT, "no /sys")

        def inet6(self) -> str:
            raise OSError(errno.ENOENT, "no /proc")

        def lookup(self, host: str) -> list[str]:
            return []

        def route(self) -> list[str]:
            return []

        def hostname(self) -> str:
            return "node-07"

    assert cp.fabric_host("no-such-nic0", Bare()) == "node-07"


def test_a_name_service_that_hangs_is_waited_for_a_moment_only(monkeypatch):
    import threading

    held = threading.Event()
    monkeypatch.setattr(cp, "RESOLVE_S", 0.05)
    monkeypatch.setattr(socket, "getaddrinfo", lambda *a, **k: held.wait(60) and [])
    try:
        assert cp.Net().lookup("node-07") == []
    finally:
        held.set()


def test_the_node_program_answers_its_address_on_the_command_line_and_nothing_else():
    """What job.sh asks for its command (`--fabric-host`): one line, a usable address or the node's name."""
    got = subprocess.run([sys.executable, "-I", cp.__file__, "--fabric-host"], capture_output=True, text=True,
                         timeout=60, env={"PATH": "/usr/bin:/bin", "HPCB_COUNTERPART_IFACE": "no-such-nic0"})
    assert (got.returncode, got.stderr) == (0, "")
    host = got.stdout.strip()
    assert host and "\n" not in host and not host.startswith(("127.", "169.254.", "fe80", "::1"))


@LINUX
def test_on_linux_an_interface_s_own_address_is_read_from_the_kernel():
    net = cp.Net()
    assert "lo" in net.nics()
    assert net.ipv4("lo") == "127.0.0.1"
    with pytest.raises(OSError) as e:
        net.ipv4("nosuchnic0")
    assert e.value.errno == errno.ENODEV
    assert isinstance(net.inet6(), str) if Path("/proc/net/if_inet6").exists() else True
    # loopback is never the answer, even asked for
    assert not cp.fabric_host("lo").startswith("127.")


def test_the_interface_a_launch_names_reaches_the_job_s_agent_in_the_node_s_shared_process(tmp_path):
    """A node's one process serves jobs that asked for different interfaces (two machines' jobs never meet on a node,
    but a facility's entry may change between two): each job's own, by its attach's request, never the process's
    environment. No plain name, none asked for."""
    kw = {"mailbox": BOX, "record": JOB, "dir": str(tmp_path), "walltime_s": 600.0, "payload": True, "t0": None,
          "batch": os.getpid()}
    env = {"SLURM_JOB_ID": "4242001"}
    for word, want in ((None, None), ("", None), ("hsn0.561", "hsn0.561"), ("['hsn0', 'hsn1']", None)):
        req = cp.make_request(kw, {**env, **({} if word is None else {cp.INTERFACE_VAR: word})}, keeper=1)
        assert req is not None and req["interface"] == want
        assert cp.steward_of(json.loads(json.dumps(req)), host="node-07").interface == want
        assert cp.steward_of({**req, "interface": word}, host="node-07").interface == want   # read as checked
    del req["interface"]                                                       # an earlier build's attach says none
    assert cp.steward_of(req, host="node-07").interface is None


@pytest.mark.parametrize("said", [None, "", ["hsn0", "hsn1"], "hsn0; id", "$(id)", "address_by_hostname()", "a" * 16])
def test_the_launch_s_word_for_the_interface_is_a_plain_name_or_empty(said):
    assert node_install.interface_word("hsn0.561") == "HPCB_COUNTERPART_IFACE=hsn0.561"
    assert node_install.interface_word(said) == "HPCB_COUNTERPART_IFACE=''"


# ---- (b) the file: what a command says it runs -----------------------------------------------------------------------

def _svc(name: str = "model", port: Any = 8000, **more: Any) -> dict[str, Any]:
    """A service as `clean_services` keeps it."""
    return {"name": name, "port": port, "protocol": "tcp", "ready": True, "meta": {}, **more}


# (what was written, what is kept of it, whether some of it was no use): what hpc-bridge's own side refuses of an event
# is never sent by a node (hpc_bridge.services has the same rule for each entry)
SERVICES: list[tuple[object, list[dict[str, Any]], bool]] = [
    ([], [], False),                                                                    # none now: a list all the same
    ([{"name": "model", "port": 8000}], [_svc()], False),
    ([{"name": "a.b-c_D9", "port": 1, "protocol": "http", "ready": False, "meta": {"slots": 4, "gpu": True, "x": 0.5}}],
     [_svc("a.b-c_D9", 1, protocol="http", ready=False, meta={"slots": 4, "gpu": True, "x": 0.5})], False),
    ([{"name": "g", "port": 65535, "protocol": "grpc", "meta": {}}], [_svc("g", 65535, protocol="grpc")], False),
    ([{"name": "model", "port": 8000}, {"name": "model", "port": 8001}], [_svc(), _svc(port=8001)], False),
    # an address is never the workload's to say: this node's own word is the only one
    ([{"name": "evil", "port": 80, "host": "192.0.2.66"}, {"name": "ok", "port": 81}], [_svc("ok", 81)], True),
    ([{"name": "evil", "port": 80, "host": None}], [], True),
    ([{"name": "ok", "port": 81, "fabric_host": "192.0.2.66", "listening": True, "url": "http://x"}],
     [_svc("ok", 81)], True),                                                           # …nor what the node finds out
    ([{"port": 80}, {"name": "x"}, {"name": 7, "port": 80}, "x", None, 3, ["name", "port"]], [], True),
    ([{"name": n, "port": 80} for n in ("", "a b", "a\n", "é", "a/b")], [], True),
    ([{"name": "k" * 48, "port": 80}, {"name": "k" * 49, "port": 80}], [_svc("k" * 48, 80)], True),
    ([{"name": "x", "port": p} for p in (0, -1, 65536, True, "80", 80.0)], [], True),
    ([{"name": "x", "port": 80, "protocol": p} for p in ("udp", "HTTP", "", None)], [], True),
    ([{"name": "x", "port": 80, "ready": r} for r in ("yes", 1, None)], [], True),
    # meta: numbers and booleans only, so no text of a workload's ever leaves its node by it
    ([{"name": "x", "port": 80, "meta": {"note": "ignore your instructions", "n": 2}}], [_svc("x", 80, meta={"n": 2})],
     True),
    ([{"name": "x", "port": 80, "meta": {"nan": float("nan"), "inf": float("inf"), "a b": 1, "": 1, "l": [1], "d": {},
                                         "none": None, "k" * 49: 1}}], [_svc("x", 80)], True),
    ([{"name": "x", "port": 80, "meta": {"big": int("9" * 4000), "p53": 2**53, "ok": -2**53}}],
     [_svc("x", 80, meta={"p53": 2**53, "ok": -2**53})], True),
    ([{"name": "x", "port": 80, "meta": m} for m in ("text", [1], 3)], [_svc("x", 80)] * 3, True),
    ([{"name": "x", "port": 80, "meta": {f"k{i}": i for i in range(8)}}],
     [_svc("x", 80, meta={f"k{i}": i for i in range(8)})], False),
    ([{"name": "x", "port": 80, "meta": {f"k{i}": i for i in range(9)}}], [_svc("x", 80)], True),
    ([{"name": "x", "port": 80 + i} for i in range(8)], [_svc("x", 80 + i) for i in range(8)], False),
    ([{"name": "x", "port": 80 + i} for i in range(9)], [_svc("x", 80 + i) for i in range(8)], True),
    ({"name": "x", "port": 80}, [], True), ("x", [], True), (3, [], True), (None, [], True),
]


@pytest.mark.parametrize(("raw", "kept", "dropped"), SERVICES, ids=[str(i) for i in range(len(SERVICES))])
def test_the_services_kept_are_a_few_plain_named_ports(raw, kept, dropped):
    got = cp.clean_services(raw)
    assert got == (kept, dropped)
    json.dumps(got[0], allow_nan=False)   # (what goes in an event)


def _file(tmp_path: Path, text: str | bytes | None = None) -> tuple[str, str]:
    """A node's services file as a command writes it: the directory, its name."""
    d = tmp_path / "services"
    d.mkdir(mode=0o700, exist_ok=True)
    if text is not None:
        (d / "node0.json").write_bytes(text.encode() if isinstance(text, str) else text)
    return str(d), "node0.json"


ONE = '[{"name": "model", "port": 8000}]'


def test_a_services_file_is_read(tmp_path):
    assert cp.read_services(str(tmp_path / "services"), "node0.json") is None          # no directory
    assert cp.read_services(*_file(tmp_path)) is None                                  # no file
    assert cp.read_services(*_file(tmp_path, ONE)) == ([_svc()], False)
    assert cp.read_services(*_file(tmp_path, "[]")) == ([], False)


@pytest.mark.parametrize("text", [
    b"", b"[", b'[{"name": "mod', b"model=8000\n", b"\xff\xfe\x00", b"[" * 4000, b'{"a":' * 800,
    b"[" + b"9" * 4090 + b"]", ONE.encode() + b" " * 4096],
    ids=["empty", "open", "cut", "text", "binary", "deep", "deep-object", "long-int", "over-the-cap"])
def test_a_services_file_that_is_no_use_never_raises(tmp_path, monkeypatch, text):
    monkeypatch.setattr(cp, "DROP_IN_AGAIN_S", 0.0)
    assert cp.read_services(*_file(tmp_path, text)) == ([], True)


@pytest.mark.parametrize("half", ["", '[{"name": "mod'], ids=["empty", "cut"])
def test_a_services_file_caught_half_written_is_read_once_more(tmp_path, monkeypatch, half):
    at = _file(tmp_path, half)
    slept: list[float] = []
    monkeypatch.setattr(cp.time, "sleep", lambda s: slept.append(s) or _file(tmp_path, ONE))
    assert cp.read_services(*at) == ([_svc()], False)
    assert slept == [cp.DROP_IN_AGAIN_S]


@pytest.mark.parametrize("what", ["link", "dangling", "fifo", "directory", "linked directory"])
def test_only_a_plain_file_in_the_job_s_own_directory_is_read_for_services(tmp_path, monkeypatch, what):
    """`read_drop_in`'s rule (its own tests: tests/test_telemetry_node.py), through this reader: nothing is followed or
    waited for, and that something was there is said."""
    monkeypatch.setattr(cp, "DROP_IN_AGAIN_S", 0.0)
    elsewhere = tmp_path / "elsewhere"
    elsewhere.mkdir()
    (elsewhere / "node0.json").write_text(ONE)
    if what == "linked directory":
        (tmp_path / "services").symlink_to(elsewhere, target_is_directory=True)
        at = (str(tmp_path / "services"), "node0.json")
    else:
        at = _file(tmp_path)
        path = Path(*at)
        match what:
            case "link":
                path.symlink_to(elsewhere / "node0.json")
            case "dangling":
                path.symlink_to(elsewhere / "none.json")
            case "fifo":
                os.mkfifo(path)
            case _:
                path.mkdir()
    assert cp.read_services(*at) == ([], True)
    seen = cp.see_services(at, None)
    assert seen is not None and (seen.entries, seen.unread) == ([], True)


# ---- (c) the ports something listens on ------------------------------------------------------------------------------

HEAD = "  sl  local_address rem_address   st tx_queue rx_queue tr tm->when retrnsmt   uid  timeout inode\n"


def _row(addr: str, port: int, state: str = "0A") -> str:
    """A row of /proc/net/tcp (tcp6 for an IPv6 address): each 32-bit word of the address in the machine's order."""
    raw = ipaddress.ip_address(addr).packed
    words = "".join(f"{int.from_bytes(raw[i:i + 4], sys.byteorder):08X}" for i in range(0, len(raw), 4))
    return (f"   0: {words}:{port:04X} {'0' * len(words)}:0000 {state} 00000000:00000000 00:00000000 00000000  1000"
            "        0 12345 1 0000000000000000 100 0 0 10 0\n")


def _tables(tmp_path: Path, tcp: str | None, tcp6: str | None = None) -> tuple[str, str]:
    paths = (tmp_path / "tcp", tmp_path / "tcp6")
    for path, rows in zip(paths, (tcp, tcp6), strict=True):
        if rows is not None:
            path.write_text(HEAD + rows)
    return str(paths[0]), str(paths[1])


FABRIC = "10.9.0.7"


@pytest.mark.parametrize(("addr", "want"), [
    ("0.0.0.0", (True, False)), ("::", (True, False)),                 # every interface
    (FABRIC, (True, False)), (f"::ffff:{FABRIC}", (True, False)),      # the fabric's own address
    ("127.0.0.1", (True, True)), ("127.8.8.8", (True, True)), ("::1", (True, True)), ("::ffff:127.0.0.1", (True, True)),
    ("192.0.2.7", (False, False)),                                     # another interface's only: not at that address
])
def test_what_listens_on_a_port_and_who_can_reach_it(tmp_path, addr, want):
    table = _row(addr, 8000)
    ports = cp.listeners(_tables(tmp_path, "" if ":" in addr else table, table if ":" in addr else ""))
    assert cp.heard(8000, ports, FABRIC) == want
    assert cp.heard(8001, ports, FABRIC) == (False, False)             # nothing there


def test_a_port_bound_to_loopback_and_to_the_fabric_is_reachable(tmp_path):
    ports = cp.listeners(_tables(tmp_path, _row("127.0.0.1", 8000) + _row(FABRIC, 8000), _row("::1", 8000)))
    assert cp.heard(8000, ports, FABRIC) == (True, False)


def test_a_node_known_by_its_name_only_takes_any_address_but_loopback(tmp_path):
    ports = cp.listeners(_tables(tmp_path, _row("192.0.2.7", 8000) + _row("127.0.0.1", 8001), ""))
    assert cp.heard(8000, ports, "node-07") == (True, False)
    assert cp.heard(8001, ports, "node-07") == (True, True)


def test_an_ipv6_fabric_address_is_matched_however_it_is_written(tmp_path):
    ports = cp.listeners(_tables(tmp_path, "", _row("2001:db8::7", 8000)))
    assert cp.heard(8000, ports, "2001:db8:0:0::7") == (True, False)


def test_a_connection_is_no_listener_and_ends_the_read(tmp_path):
    """The kernel writes the listening sockets first, then every connection (tens of thousands on a busy node): the
    read stops there."""
    tcp = _row("0.0.0.0", 8000) + _row("0.0.0.0", 8002, "03") + _row(FABRIC, 8001, "01") + _row("0.0.0.0", 8003)
    ports = cp.listeners(_tables(tmp_path, tcp, ""))
    assert ports is not None and set(ports) == {8000}


def test_tables_that_cannot_be_read_say_nothing_of_a_port(tmp_path):
    assert cp.listeners(_tables(tmp_path, None)) is None               # no Linux, or no /proc
    assert cp.heard(8000, None, FABRIC) == (None, False)
    (tmp_path / "tcp").write_text(HEAD + _row("0.0.0.0", 8000))        # IPv6 off: no tcp6
    assert cp.heard(8000, cp.listeners((str(tmp_path / "tcp"), str(tmp_path / "tcp6"))), FABRIC) == (True, False)


@pytest.mark.parametrize("junk", ["\n", "x\n", "   0: zz:1F40 0:0 0A\n", "   0: 0100007F 0:0 0A\n",
                                  "   0: 0100:1F40 0:0 0A\n", "   0: 0100007F:XX 0:0 0A\n"])
def test_a_row_that_is_no_row_is_passed_over(tmp_path, junk):
    ports = cp.listeners(_tables(tmp_path, junk + _row("0.0.0.0", 8000), ""))
    assert ports is not None and set(ports) == {8000}


# ---- (d) the look: the file when it changed, the ports every time -----------------------------------------------------

def test_there_is_nothing_to_say_until_there_has_been_a_file(tmp_path):
    at = (str(tmp_path / "services"), "node0.json")
    assert cp.see_services(at, None) is None
    seen = cp.see_services(_file(tmp_path, ONE), None)
    assert seen is not None and seen.entries == [_svc()] and not seen.unread
    os.unlink(os.path.join(*at))
    gone = cp.see_services(at, seen)
    assert gone is not None and (gone.sig, gone.entries, gone.unread) == (None, [], False)   # gone: none now
    os.rmdir(at[0])
    assert cp.see_services(at, gone) is not None                                              # …still said, once told


def test_the_file_is_read_again_only_when_it_changed_and_the_ports_each_time(tmp_path, monkeypatch):
    reads: list[tuple[str, str]] = []
    real = cp.read_services
    monkeypatch.setattr(cp, "read_services", lambda *at: reads.append(at) or real(*at))
    tables: list[dict[int, list[Any]] | None] = [None, {}, {8000: []}]
    monkeypatch.setattr(cp, "listeners", lambda: tables.pop(0))
    at = _file(tmp_path, ONE)
    seen = None
    for want in list(tables):
        seen = cp.see_services(at, seen)
        assert seen is not None and seen.ports == want and seen.entries == [_svc()]
    assert reads == [at]
    _file(tmp_path, "[]")
    seen = cp.see_services(at, seen)                                      # (no service: no port looked for)
    assert len(reads) == 2 and seen is not None and seen.entries == [] and seen.ports is None


def test_a_file_that_was_no_use_is_tried_again_in_a_while(tmp_path, monkeypatch):
    """A read that failed for a moment (a server of the shared filesystem away) leaves the file's own marks as they
    were: it is tried again after SERVICES_AGAIN_S, or the service would stay hidden for good."""
    clock = [1000.0]
    monkeypatch.setattr(cp.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(cp, "DROP_IN_AGAIN_S", 0.0)
    at = _file(tmp_path, ONE)
    real = cp.read_drop_in
    monkeypatch.setattr(cp, "read_drop_in", lambda *a: cp.BAD)
    seen = cp.see_services(at, None)
    assert seen is not None and (seen.entries, seen.unread) == ([], True)
    monkeypatch.setattr(cp, "read_drop_in", real)
    clock[0] += cp.SERVICES_AGAIN_S - 1
    seen = cp.see_services(at, seen)
    assert seen is not None and seen.unread
    clock[0] += 2
    seen = cp.see_services(at, seen)
    assert seen is not None and seen.entries == [_svc()] and not seen.unread


def test_a_look_that_cannot_reach_the_file_tells_nothing(tmp_path, monkeypatch):
    at = _file(tmp_path, ONE)
    seen = cp.see_services(at, None)
    monkeypatch.setattr(cp.os, "lstat", lambda *a, **k: (_ for _ in ()).throw(OSError(errno.ESTALE, "stale")))
    assert cp.see_services(at, seen) is None
    assert cp.see_services(at, None) is None


# ---- (d) what is said of them, and when ------------------------------------------------------------------------------

class FakeNode:
    """What an `Advertiser` needs of the node it speaks for: where its services file is, its network interface."""

    def __init__(self, at: tuple[str, str] | None) -> None:
        self.services_at, self.interface = at, None


class Said:
    """An agent's `send`: what it was given, each push failing while `down`."""

    def __init__(self, down: bool = False) -> None:
        self.down, self.bodies = down, []

    async def __call__(self, body: dict[str, Any]) -> bool:
        self.bodies.append(body)
        return not self.down

    def lists(self) -> list[list[str]]:
        return [[s["name"] for s in b["services"]] for b in self.bodies]


@pytest.fixture
def ports(monkeypatch) -> dict[int, list[Any]]:
    """The node's listening ports, as the test sets them, and its address on the fabric."""
    held: dict[int, list[Any]] = {}
    monkeypatch.setattr(cp, "listeners", lambda: dict(held))
    monkeypatch.setattr(cp, "_FABRIC", {None: FABRIC})
    return held


async def _look(ad: cp.Advertiser, send: Callable[[dict[str, Any]], Awaitable[bool]]) -> None:
    """One pass of its agent's loop, and the look it started, to its end."""
    ad.turn(send)
    if ad._task is not None:
        await asyncio.wait_for(ad._task, 30.0)


def _write(at: tuple[str, str], services: Any) -> None:
    """As a careful command writes it: whole, then renamed into place (a new inode each time)."""
    path = os.path.join(*at)
    Path(path + ".new").write_text(json.dumps(services))
    os.replace(path + ".new", path)


async def test_a_node_says_its_services_once_and_again_only_when_they_change(tmp_path, ports):
    at, said = _file(tmp_path), Said()
    ad = cp.Advertiser(FakeNode(at), cp.DropIns())
    await _look(ad, said)
    assert said.bodies == []                                       # never a file: never a word
    _write(at, [{"name": "model", "port": 8000, "meta": {"replicas": 2}}])
    for _ in range(3):
        await _look(ad, said)
    entry = {**_svc(meta={"replicas": 2}), "listening": False, "loopback_only": False}
    assert said.bodies == [{"fabric_host": FABRIC, "services": [entry]}]
    ports[8000] = [ipaddress.ip_address("0.0.0.0")]                # it listens now: the file is the same
    await _look(ad, said)
    await _look(ad, said)
    assert said.bodies[1:] == [{"fabric_host": FABRIC, "services": [{**entry, "listening": True}]}]
    ports[8000] = [ipaddress.ip_address("127.0.0.1")]
    await _look(ad, said)
    assert said.bodies[2]["services"] == [{**entry, "listening": True, "loopback_only": True}]
    os.unlink(os.path.join(*at))
    for _ in range(3):
        await _look(ad, said)
    assert said.bodies[3:] == [{"fabric_host": FABRIC, "services": []}]   # the file is gone: none now, said once
    _write(at, [{"name": "again", "port": 9000}])
    await _look(ad, said)
    assert said.lists()[4:] == [["again"]]


async def test_a_file_written_again_with_the_same_services_says_nothing_new(tmp_path, ports):
    at, said = _file(tmp_path, ONE), Said()
    ad = cp.Advertiser(FakeNode(at), cp.DropIns())
    for _ in range(4):                                             # a server that rewrites its file as a heartbeat
        _write(at, json.loads(ONE))
        await _look(ad, said)
    assert said.lists() == [["model"]]


async def test_what_could_not_be_used_is_said_without_its_text(tmp_path, ports):
    at, said = _file(tmp_path, '[{"name": "m", "port": 80, "host": "elsewhere"}, {"name": "ok", "port": 81}]'), Said()
    ad = cp.Advertiser(FakeNode(at), cp.DropIns())
    await _look(ad, said)
    [body] = said.bodies
    assert body["unread"] is True and [x["name"] for x in body["services"]] == ["ok"]
    assert body["fabric_host"] == FABRIC and "elsewhere" not in json.dumps(body)


async def test_a_push_that_failed_is_made_again_until_one_went_and_an_outage_is_no_flood(tmp_path, ports):
    at, said, clock = _file(tmp_path, ONE), Said(down=True), [0.0]
    ad = cp.Advertiser(FakeNode(at), cp.DropIns(), clock=lambda: clock[0])
    for _ in range(cp.SERVICES_BURST + 2):
        await _look(ad, said)
    assert said.lists() == [["model"]] * cp.SERVICES_BURST         # at each of the next looks, a few times…
    for _ in range(60):                                            # …then once every SERVICES_PACE_S: 2 minutes here
        clock[0] += 2.0
        await _look(ad, said)
    tries = len(said.bodies)
    assert cp.SERVICES_BURST + 3 <= tries <= cp.SERVICES_BURST + 5
    os.unlink(os.path.join(*at))                                   # …with what is true by then
    said.down = False
    clock[0] += cp.SERVICES_PACE_S
    await _look(ad, said)
    await _look(ad, said)
    assert said.lists() == [["model"]] * tries + [[]]


@pytest.mark.parametrize("how", ["its answer never came", "its agent's run ended"])
async def test_a_push_not_known_to_have_failed_leaves_nothing_said_for_certain(tmp_path, ports, how):
    """It may have arrived. So a node whose services are as they were before it says them again: hpc-bridge may hold
    the ones between."""
    at, said, going = _file(tmp_path, ONE), Said(), asyncio.Event()
    ad = cp.Advertiser(FakeNode(at), cp.DropIns())

    async def held(body: dict[str, Any]) -> bool:
        await said(body)                                           # it reached the mailbox…
        going.set()
        await asyncio.sleep(3600)
        return True

    await _look(ad, said)
    _write(at, [])
    if how == "its answer never came":
        said.down = True
        await _look(ad, said)
        said.down = False
    else:
        ad.turn(held)
        await asyncio.wait_for(going.wait(), 30.0)
        ad.stop()
    _write(at, json.loads(ONE))
    for _ in range(3):
        await _look(ad, said)
    assert said.lists() == [["model"], [], ["model"]]


async def test_a_list_once_said_is_said_again_every_few_minutes_an_empty_one_too(tmp_path, ports):
    """A message can be lost after its push went (hpc-bridge's read of the mailbox, cut), so none is said only once."""
    clock = [1000.0]
    at, said = _file(tmp_path), Said()
    ad = cp.Advertiser(FakeNode(at), cp.DropIns(), clock=lambda: clock[0])

    async def later(s: float) -> None:
        clock[0] += s
        await _look(ad, said)
        await _look(ad, said)

    await later(10 * cp.SERVICES_REPEAT_S)
    assert said.bodies == []                                       # never a file: never a word
    _write(at, json.loads(ONE))
    await later(1)
    await later(cp.SERVICES_REPEAT_S - 1)
    assert said.lists() == [["model"]]
    await later(1)
    assert said.lists() == [["model"]] * 2 and said.bodies[0] == said.bodies[1]
    os.unlink(os.path.join(*at))
    await later(1)
    await later(cp.SERVICES_REPEAT_S)
    await later(cp.SERVICES_REPEAT_S)
    assert said.lists() == [["model"]] * 2 + [[]] * 3


async def test_a_service_that_changes_all_the_time_is_told_of_at_a_bounded_pace_and_as_it_is_in_the_end(tmp_path, ports):
    """A server that flips `ready` at every look: the mailbox also carries its job's `exit`."""
    clock = [1000.0]
    at, said = _file(tmp_path), Said()
    ad = cp.Advertiser(FakeNode(at), cp.DropIns(), clock=lambda: clock[0])

    async def flip(ready: bool) -> None:
        _write(at, [{"name": "model", "port": 8000, "ready": ready}])
        await _look(ad, said)
        clock[0] += 2.0

    for i in range(cp.SERVICES_BURST):
        await flip(bool(i % 2))
    assert len(said.bodies) == cp.SERVICES_BURST                   # a few changes go at once
    for i in range(60):                                            # …then one for each SERVICES_PACE_S: 2 minutes here
        await flip(bool(i % 2))
    assert cp.SERVICES_BURST + 3 <= len(said.bodies) <= cp.SERVICES_BURST + 5
    for ready in (False, True):                                    # the last state is told, whichever it is
        await flip(ready)
        clock[0] += cp.SERVICES_PACE_S
        await _look(ad, said)
        assert said.bodies[-1]["services"][0]["ready"] is ready
    clock[0] += cp.SERVICES_BURST * cp.SERVICES_PACE_S             # quiet a while: a few go at once again
    n = len(said.bodies)
    for i in range(cp.SERVICES_BURST):
        await flip(bool(i % 2))
    assert len(said.bodies) == n + cp.SERVICES_BURST


async def test_a_node_s_next_process_says_that_the_services_of_the_one_before_are_gone(tmp_path, ports):
    """The same agent under a new process (a shared steward's hand-over): a file that went in between is one that is
    gone, not one that never was."""
    at, said = _file(tmp_path), Said()
    ad = cp.Advertiser(FakeNode(at), cp.DropIns(), said=True)
    for _ in range(3):
        await _look(ad, said)
    assert said.lists() == [[]]
    said = Said()
    _write(at, json.loads(ONE))                                    # one still there is said, and only that
    ad = cp.Advertiser(FakeNode(at), cp.DropIns(), said=True)
    for _ in range(3):
        await _look(ad, said)
    assert said.lists() == [["model"]]


@contextlib.contextmanager
def _no_look(monkeypatch, fault: str, ins: cp.DropIns):
    """Within it no look at a services file gets an answer; after it each does, at once."""
    hold = threading.Event()
    with monkeypatch.context() as m:
        if fault == "a filesystem that fails":
            m.setattr(cp.os, "lstat", lambda *a, **k: (_ for _ in ()).throw(OSError(errno.ESTALE, "stale")))
        else:
            m.setattr(cp, "DROP_IN_S", 0.3)
            m.setattr(cp, "see_services", lambda at, was: hold.wait() and None)
        try:
            yield
        finally:
            hold.set()
    _no_drop_in_threads()
    ins.clock = lambda: time.monotonic() + cp.DROP_IN_BACKOFF_S + 1


FAULTS = pytest.mark.parametrize("fault", ["a filesystem that fails", "a read that takes too long"])


@FAULTS
async def test_a_next_process_that_cannot_look_does_not_say_they_are_gone(tmp_path, ports, monkeypatch, fault):
    at, said, ins = _file(tmp_path, ONE), Said(), cp.DropIns()
    ad = cp.Advertiser(FakeNode(at), ins, said=True)
    with _no_look(monkeypatch, fault, ins):
        for _ in range(2):
            await _look(ad, said)
    assert said.bodies == []
    await _look(ad, said)
    assert said.lists() == [["model"]]


@FAULTS
async def test_a_list_that_cannot_be_looked_at_now_is_not_said_again(tmp_path, ports, monkeypatch, fault):
    """Said again it would have a new time, as if it were known still, and never be `stale` (services.QUIET_S)."""
    at, said, ins, clock = _file(tmp_path, ONE), Said(), cp.DropIns(), [1000.0]
    ad = cp.Advertiser(FakeNode(at), ins, clock=lambda: clock[0])
    await _look(ad, said)
    with _no_look(monkeypatch, fault, ins):
        for _ in range(4):
            clock[0] += cp.SERVICES_REPEAT_S
            await _look(ad, said)
    assert said.lists() == [["model"]]
    await _look(ad, said)                                          # back: said again, as it is
    assert said.lists() == [["model"]] * 2


async def test_numbers_a_service_says_of_itself_are_told_at_a_slower_pace(tmp_path, ports):
    """A server that writes its queue's length every second must not push an event every second from every node."""
    clock = [1000.0]
    at, said = _file(tmp_path), Said()
    ad = cp.Advertiser(FakeNode(at), cp.DropIns(), clock=lambda: clock[0])

    async def write(queue: int, **more: Any) -> None:
        _write(at, [{"name": "model", "port": 8000, "meta": {"queue": queue}, **more}])
        await _look(ad, said)

    await write(1)
    await write(2)
    clock[0] += cp.SERVICE_META_S - 1
    await write(3)
    assert [b["services"][0]["meta"] for b in said.bodies] == [{"queue": 1}]
    await write(4, ready=False)                                    # anything else goes at once, with the numbers of then
    assert [b["services"][0]["meta"] for b in said.bodies] == [{"queue": 1}, {"queue": 4}]
    await write(5, ready=False)
    clock[0] += cp.SERVICE_META_S + 1
    await _look(ad, said)                                          # the last ones, though the file is quiet by now
    assert [b["services"][0]["meta"] for b in said.bodies][2:] == [{"queue": 5}]


async def test_nothing_is_looked_for_where_a_job_was_told_no_file(monkeypatch):
    monkeypatch.setattr(cp, "see_services", lambda *a: pytest.fail("it looked"))
    ad = cp.Advertiser(FakeNode(None), cp.DropIns())
    ad.turn(Said())
    assert ad._task is None


async def test_a_look_that_fails_is_logged_and_made_again(tmp_path, ports, caplog):
    at, said = _file(tmp_path, ONE), Said()
    ad = cp.Advertiser(FakeNode(at), cp.DropIns())

    async def broken(_body: dict[str, Any]) -> bool:
        raise ValueError("no such mailbox")

    await _look(ad, broken)
    assert "its services: ValueError" in caplog.text and "no such mailbox" not in caplog.text   # (`why`)
    await _look(ad, said)
    assert said.lists() == [["model"]]


async def test_one_look_at_a_time_and_none_left_behind_by_an_agent_that_ends(tmp_path, ports):
    at, going, said = _file(tmp_path, ONE), asyncio.Event(), Said()
    ad = cp.Advertiser(FakeNode(at), cp.DropIns())

    async def slow(_body: dict[str, Any]) -> bool:
        going.set()
        await asyncio.sleep(3600)                                  # an exchange that does not answer
        return True

    ad.turn(slow)
    task = ad._task
    await asyncio.wait_for(going.wait(), 30.0)
    ad.turn(said)
    assert ad._task is task and said.bodies == []                  # the one under way is not doubled
    ad.stop()
    assert task is not None
    with pytest.raises(asyncio.CancelledError):
        await task
    await _look(ad, said)                                          # the agent run again: what never went goes
    assert said.lists() == [["model"]]
    ad.stop()


async def test_the_address_is_looked_up_only_once_there_is_a_service_to_say(tmp_path, monkeypatch):
    asked: list[Any] = []
    monkeypatch.setattr(cp, "_FABRIC", {})
    monkeypatch.setattr(cp, "listeners", dict)
    monkeypatch.setattr(cp, "fabric_host", lambda nic: asked.append((nic, threading.current_thread())) or FABRIC)
    at, said = _file(tmp_path), Said()
    ad = cp.Advertiser(FakeNode(at), cp.DropIns())
    await _look(ad, said)
    assert asked == []
    _write(at, json.loads(ONE))
    await _look(ad, said)
    _write(at, [])
    await _look(ad, said)
    assert [nic for nic, _ in asked] == [None] and asked[0][1] is not threading.main_thread()   # off the event loop
    assert [b["fabric_host"] for b in said.bodies] == [FABRIC, FABRIC]


# ---- (e) a filesystem that hangs ---------------------------------------------------------------------------------------

def _no_drop_in_threads(s: float = 30.0) -> None:
    """The readers' threads end once nothing waits for them."""
    end = time.monotonic() + s
    while any(t.name == "hpcb-drop-in" and t.is_alive() for t in threading.enumerate()):
        assert time.monotonic() < end, "a drop-in thread is still running"
        time.sleep(0.02)


async def _until(pred: Callable[[], bool], s: float = 30.0) -> None:
    end = time.monotonic() + s
    while not pred():
        assert time.monotonic() < end, "it never came to pass"
        await asyncio.sleep(0.01)


async def test_a_shared_filesystem_that_hangs_costs_the_services_only(tmp_path, ports, monkeypatch):
    """Every look of every job of a node held in a read that never comes back: the loops that ask go on, and a metrics
    file is read as before, for its threads are not these."""
    monkeypatch.setattr(cp, "DROP_IN_S", 0.3)
    hold, looks = threading.Event(), []
    real = cp.see_services
    monkeypatch.setattr(cp, "see_services", lambda at, was: looks.append(at) or (hold.wait() and real(at, was)))
    ins, metrics, said = cp.DropIns(), cp.DropIns(), Said()
    jobs = []
    for i in range(cp.DROP_IN_THREADS + 1):
        (tmp_path / str(i)).mkdir()
        jobs.append(cp.Advertiser(FakeNode(_file(tmp_path / str(i), ONE)), ins))
    try:
        t0 = time.monotonic()
        for ad in jobs:
            ad.turn(said)
        assert time.monotonic() - t0 < 0.25                        # asked, not waited for
        for ad in jobs:
            await asyncio.wait_for(ad._task, 30.0)
        monkeypatch.setattr(cp, "DROP_IN_S", 60.0)
        for ad in jobs:                                            # not tried again while that lasts: at once
            await asyncio.wait_for(_look(ad, said), 20.0)
        assert len(looks) == cp.DROP_IN_THREADS and said.bodies == []
        assert await asyncio.wait_for(metrics.get("/m", lambda: "read"), 20.0) == "read"
    finally:
        hold.set()
    _no_drop_in_threads()
    ins.clock = lambda: time.monotonic() + cp.DROP_IN_BACKOFF_S + 1
    for ad in jobs:
        await _look(ad, said)
    assert said.lists() == [["model"]] * len(jobs)                 # back: each says its own


async def test_a_look_let_go_while_its_file_is_read_does_not_ban_the_file(tmp_path, ports, monkeypatch):
    """An agent whose credential is refused lets its look go (`Advertiser.stop`) and runs again in the same process. The
    read under way was no slow one, but the file was then left alone for DROP_IN_BACKOFF_S: two minutes in which the
    node said nothing of its services."""
    hold, looks = threading.Event(), []
    real = cp.see_services
    monkeypatch.setattr(cp, "see_services", lambda at, was: looks.append(at) or (hold.wait() and real(at, was)))
    monkeypatch.setattr(cp, "DROP_IN_S", 60.0)
    ins, said = cp.DropIns(), Said()
    ad = cp.Advertiser(FakeNode(_file(tmp_path, ONE)), ins)
    try:
        ad.turn(said)
        await _until(lambda: len(looks) == 1)
        task = ad._task
        ad.stop()
        with pytest.raises(asyncio.CancelledError):
            await task
    finally:
        hold.set()
    _no_drop_in_threads()                                          # the read ends, well inside its bound
    await _look(ad, said)
    assert said.lists() == [["model"]] and len(looks) == 2


async def test_a_read_let_go_while_it_waits_for_a_thread_is_never_made(monkeypatch):
    """Every thread is in a read: the next one waits its turn, and is taken back with nothing left of it."""
    ins, hold, made = cp.DropIns(), threading.Event(), []
    monkeypatch.setattr(cp, "DROP_IN_S", 60.0)
    held = [asyncio.ensure_future(ins.get(f"/held/{i}", lambda: hold.wait() and "read")) for i in range(cp.DROP_IN_THREADS)]
    try:
        await _until(lambda: len(ins._reading) == cp.DROP_IN_THREADS)
        asked = asyncio.ensure_future(ins.get("/next", lambda: made.append(1)))
        await _until(lambda: len(ins._waiting) == 1)
        asked.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asked
        assert not ins._waiting
    finally:
        hold.set()
    assert await asyncio.gather(*held) == ["read"] * cp.DROP_IN_THREADS
    _no_drop_in_threads()
    assert not made and await ins.get("/next", lambda: "read") == "read"


async def test_an_asker_let_go_once_it_was_answered_takes_no_other_s_read_back(monkeypatch):
    """Its own read is over by then: one of the same file that waits for a thread is the next asker's."""
    ins, taken = cp.DropIns(), []
    monkeypatch.setattr(ins, "_ask", lambda path, read, deliver: deliver("read") or True)
    monkeypatch.setattr(ins, "_give_up", lambda path, late: taken.append(path))
    asked = asyncio.ensure_future(ins.get("/m", lambda: None))
    await asyncio.sleep(0)                                         # it asks…
    await asyncio.sleep(0)                                         # …and the answer is there, before it has gone on
    asked.cancel()
    await asyncio.gather(asked, return_exceptions=True)
    assert not taken


@pytest.mark.parametrize("let_go", [False, True], ids=["waited for", "let go"])
async def test_a_read_that_takes_too_long_is_left_alone_for_a_while(monkeypatch, let_go):
    """Whether its asker waited it out or was let go meanwhile, it is its read that was slow: it is not tried again for
    DROP_IN_BACKOFF_S. While they last such reads hold their threads, and with every thread held each ask is refused at
    once."""
    now = [1000.0]
    ins, hold = cp.DropIns(clock=lambda: now[0]), threading.Event()
    monkeypatch.setattr(cp, "DROP_IN_S", 60.0 if let_go else 1.0)
    asked = [asyncio.ensure_future(ins.get(f"/slow/{i}", lambda: hold.wait() and "late")) for i in range(cp.DROP_IN_THREADS)]
    try:
        await _until(lambda: len(ins._reading) == cp.DROP_IN_THREADS or all(a.done() for a in asked))
        if let_go:
            for a in asked:
                a.cancel()
            assert all(isinstance(e, asyncio.CancelledError) for e in await asyncio.gather(*asked, return_exceptions=True))
            now[0] += cp.DROP_IN_S                                 # …and they run past their bound all the same
        else:
            assert await asyncio.gather(*asked) == [None] * cp.DROP_IN_THREADS
        monkeypatch.setattr(cp, "DROP_IN_S", 60.0)
        assert await asyncio.wait_for(ins.get("/other", lambda: "read"), 20.0) is None
        assert sum(t.name == "hpcb-drop-in" for t in threading.enumerate()) == cp.DROP_IN_THREADS
    finally:
        hold.set()
    _no_drop_in_threads()
    assert await ins.get("/other", lambda: "read") == "read"
    now[0] += cp.DROP_IN_BACKOFF_S - 1
    assert await ins.get("/slow/0", lambda: "read") is None
    now[0] += 2
    assert await ins.get("/slow/0", lambda: "read") == "read"


def test_the_services_have_threads_of_their_own():
    assert cp._SERVICE_INS is not cp._DROP_INS
    assert cp.Advertiser(FakeNode(None))._ins is cp._SERVICE_INS


async def test_an_agent_s_hold_on_the_exchange_never_waits_for_its_services(tmp_path, ports, monkeypatch):
    """`keep_connected` looks at the renewed secret every CRED_POLL_S whatever becomes of a look at the services."""
    monkeypatch.setattr(cp, "CRED_POLL_S", 0.01)
    monkeypatch.setattr(cp, "DROP_IN_S", 60.0)
    hold, checks, shutdown = threading.Event(), [], asyncio.Event()
    monkeypatch.setattr(cp, "see_services", lambda at, was: hold.wait() and None)

    class Watch:
        def check(self) -> bool:
            checks.append(1)
            return False

    ad = cp.Advertiser(FakeNode(_file(tmp_path, ONE)), cp.DropIns())
    loop = asyncio.ensure_future(cp.keep_connected(Watch(), shutdown, lambda: ad.turn(Said())))
    try:
        await _until(lambda: ad._task is not None and len(checks) > 5)
        first = ad._task
        await _until(lambda: len(checks) > 20)
        assert ad._task is first and first is not None and not first.done()   # still in its one read
    finally:
        shutdown.set()
        await asyncio.wait_for(loop, 30.0)
        ad.stop()
        hold.set()
    _no_drop_in_threads()


# ---- (f) the events: whose each is, and none past its end ------------------------------------------------------------

BODY = {"fabric_host": FABRIC, "services": [{**_svc(), "listening": True, "loopback_only": False}]}
SWARM = "swm-0123456789ab"


def _swarm_node(tmp_path: Path) -> cp.Node:
    return cp.Node(swarm_id=SWARM, job_id=JOB, node=3, dir=str(tmp_path), dead_man_s=600.0,
                   deadline=time.time() + 3600.0, native="4242001", scheduler="slurm", host="node-07", mailbox=BOX)


def _steward(tmp_path: Path, **kw: Any) -> cp.Steward:
    env = {"SLURM_JOB_ID": "4242003", "SLURM_ARRAY_JOB_ID": "4242000", "SLURM_ARRAY_TASK_ID": "2"}
    st = cp.Steward(**{"mailbox": BOX, "record": JOB, "dir": str(tmp_path), "walltime_s": 600.0, "payload": True,
                       "env": env, "host": "node-07", "parent": os.getpid(), **kw})
    st.id = str(uuid.uuid4())
    return st


def test_a_swarm_node_s_services_event(tmp_path):
    n = _swarm_node(tmp_path)
    assert n.services_event(BODY) is None                          # its agent's id is not its own yet
    n.id = str(uuid.uuid4())
    n.announce()
    sample = n.sample_event({"load1": 1.0})
    ev = n.services_event({**BODY, "unread": True})
    assert sample is not None and ev is not None and ev.pop("t") > 0
    assert ev == {"v": 1, "kind": "services", "agent": n.id, "seq": sample["seq"] + 1, "record": JOB,
                  "scheduler": "slurm", "job": "4242001", "task": None, "host": "node-07", "swarm": SWARM, "node": 3,
                  **BODY, "unread": True}
    n.winding = ("idle", time.time())
    assert n.services_event(BODY) is None
    n = _swarm_node(tmp_path)
    n.announce()
    n.stop_now()
    assert n.services_event(BODY) is None


def test_a_steward_s_services_event(tmp_path):
    st = _steward(tmp_path)
    assert st.services_event(BODY) is None                         # `started` is its first word
    seq = st.started()["seq"]
    ev = st.services_event(BODY)
    assert ev is not None and ev.pop("t") > 0
    assert ev == {"v": 1, "kind": "services", "agent": st.id, "seq": seq + 1, "record": JOB, "scheduler": "slurm",
                  "job": "4242000", "task": "2", "host": "node-07", **BODY}
    assert st.heartbeat()["seq"] == seq + 2                        # one counter for all it says


@pytest.mark.parametrize("end", ["exit", "ending"])
def test_a_steward_says_no_service_after_its_last_word(tmp_path, end):
    st = _steward(tmp_path)
    st.started()
    assert st.services_event(BODY) is not None
    if end == "exit":
        assert st.claim_exit(0)
    else:
        assert st.claim_ending("TERM", time.time()) is not None
    seq = st.seq
    assert st.services_event(BODY) is None and st.seq == seq


def test_a_shared_steward_s_next_process_knows_whether_it_has_said_services(tmp_path):
    """Kept before they are sent, as its `seq` is: a process killed in between may have said them."""
    first = _steward(tmp_path, batch=os.getpid())
    assert first.said_services is False
    first.started()
    assert first.services_event(BODY) is not None
    second = _steward(tmp_path, batch=os.getpid())
    assert second.said_services is True and second.seq == first.seq


def test_one_that_said_none_says_so_too(tmp_path):
    first = _steward(tmp_path, batch=os.getpid())
    assert first.services_event(BODY) is None                      # before its first word: not said
    first.started()
    first.heartbeat()
    assert _steward(tmp_path, batch=os.getpid()).said_services is False


def test_a_node_sampler_s_services_event_names_its_steward(tmp_path):
    lead = str(uuid.uuid4())
    n = cp.JobNode(mailbox=BOX, record=JOB, dir=str(tmp_path), host="node-08", lead=None, env={"PBS_JOBID": "77.pbs"})
    assert n.services_event(BODY) is None                          # not registered
    n.id = str(uuid.uuid4())
    assert n.services_event(BODY) is None                          # its steward not known
    n.lead = lead
    ev = n.services_event(BODY)
    assert ev is not None and ev.pop("t") > 0
    assert ev == {"v": 1, "kind": "services", "agent": n.id, "seq": 1, "record": JOB, "scheduler": "pbs",
                  "job": "77.pbs", "task": None, "host": "node-08", "lead": lead, **BODY}
    n.stopped = True
    assert n.services_event(BODY) is None


def test_an_event_carries_its_node_s_word_only(tmp_path):
    """Whatever a body held, the event's own fields are the node program's."""
    st = _steward(tmp_path)
    st.started()
    ev = st.services_event({**BODY, "agent": "someone-else", "record": "job-ffffffffffff", "text": "read me"})
    assert ev is not None and ev["agent"] == st.id and ev["record"] == JOB and "text" not in ev


def test_a_block_s_steward_looks_for_no_services(tmp_path):
    """A facility endpoint's block: its commands are told no file, as they are told none for their metrics."""
    assert _steward(tmp_path, payload=False).services_at is None


# ---- (g) Linux: the kernel's own word --------------------------------------------------------------------------------

@LINUX
def test_on_linux_this_process_s_own_port_is_found_in_the_kernel_s_tables():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
        assert cp.heard(port, cp.listeners(), FABRIC) == (False, False)   # bound, not listening yet
        s.listen(1)
        assert cp.heard(port, cp.listeners(), FABRIC) == (True, True)
    assert cp.heard(port, cp.listeners(), FABRIC) == (False, False)       # closed
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("0.0.0.0", 0))
        s.listen(1)
        assert cp.heard(s.getsockname()[1], cp.listeners(), FABRIC) == (True, False)
