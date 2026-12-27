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
(d) the look (`see_services`, `Advertiser`): one stat a look, sent on change only, again until one went, an empty list
    once the file is gone, nothing where there never was one;
(e) a filesystem that hangs costs the services only: not the loop that asks, not a sample, not a metric;
(f) the events: a node's, a steward's and a sampler's, each with its own identity, none past its end;
(g) Linux only: a real port of this process, and the node's real network.

Nothing here reaches a network, an exchange or a scheduler.
"""
from __future__ import annotations

import errno
import ipaddress
import json
import os
import socket
import subprocess
import sys
import uuid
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


def test_a_look_that_cannot_reach_the_file_changes_nothing(tmp_path, monkeypatch):
    at = _file(tmp_path, ONE)
    seen = cp.see_services(at, None)
    monkeypatch.setattr(cp.os, "lstat", lambda *a, **k: (_ for _ in ()).throw(OSError(errno.ESTALE, "stale")))
    assert cp.see_services(at, seen) is seen
    assert cp.see_services(at, None) is None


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
