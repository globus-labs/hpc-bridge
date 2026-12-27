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
import subprocess
import sys
import uuid
from pathlib import Path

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
    import socket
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
