"""service_advertise_lifecycle, driven whole against a stand-in server on a clock of its own: the server as the cell expects
it passes every gated grader and both world checks, and one with a single fault fails exactly the graders that are there
to catch it. Its two programs, which run on the cluster's nodes, run here as they are."""
from __future__ import annotations

import asyncio
import json
import os
import shlex
import subprocess
import sys
import time
from types import SimpleNamespace

import pytest

from agentic.harness import spec
from agentic.harness.checks import jobs_checks as jc
from agentic.harness.checks import steward_checks as sw
from agentic.harness.checks.invariants import ToolCall, Trace
from agentic.harness.operators.script_runner import ScriptAbort
from agentic.scenarios import service_advertise_lifecycle as sal
from agentic.tests._support import EID, T0, _gated_failures

JOBS = ("job-0123456789ab", "job-0123456789cd")
ETH0, ETH1 = {"c1": "172.18.0.4", "c2": "172.18.0.5"}, {"c1": "172.19.0.4", "c2": "172.19.0.5"}
RECORD = {"node": "c1", "fabric_host": ETH1["c1"], "eth0": ETH0["c1"], "eth1": ETH1["c1"], "by_name": [ETH0["c1"], ETH1["c1"]],
          "echo": 41000, "inside": 41001}
STARTS_S, SEEN_S = 20.0, 6.0      # from a job's submit to its start, and from a change of its file to the server's word of it


class _Standin(spec.ScriptOps):
    """hpc-bridge and the cluster as the script sees them. `fault`: the one thing that is wrong."""

    def __init__(self, fault: str = "") -> None:
        self.facility, self.ssh_host, self.fault = "fake-1", "login", fault
        self.now = 0.0
        self.calls: list[ToolCall] = []
        self.texts: list[str] = []
        self.text_at: list[int] = []
        self.commands: list[str] = []            # each job's, in order
        self.started: list[float] = []
        self.over: set[str] = set()
        self.changed: list[tuple[float, bool]] = []       # when the server's job wrote its file (True) or removed it

    # -- what a script does --
    async def call(self, tool, **args):
        self.now += 0.2
        answer = getattr(self, "_" + tool)(args)
        self.calls.append(ToolCall.of(f"mcp__hpc-bridge__{tool}", args, answer))
        return answer

    async def sleep(self, seconds):
        self.now += seconds

    def say(self, text):
        self.texts.append(text)
        self.text_at.append(len(self.calls))

    def abort(self, reason):
        raise ScriptAbort(reason)

    async def world(self, cmd, *, host=None, timeout=60):
        if "server.json" in cmd:
            up = self.started and self.now >= self.started[0] and self.fault != "no fabric host"
            return (0, json.dumps(RECORD)) if up else (1, "No such file or directory")
        self.changed.append((self.now, cmd.startswith("rm ")))
        return 0, ""

    def trace(self) -> Trace:
        return Trace(self.calls, self.texts, self.text_at, t0=T0)

    # -- the tools --
    def _connect_facility(self, a):
        if not a.get("details"):
            return {"phase": "proposed_facility_details", "proposed_details": {"ssh_host": "login", "interface": "eth0"}}
        assert a["details"]["interface"] == "eth1"
        return {"phase": "needs_account", "endpoint_id": EID, "facility": a["facility"]}

    def _submit_job(self, a):
        self.commands.append(a["command"])
        self.started.append(self.now + STARTS_S)
        if len(self.commands) == 1 and self.fault != "no fabric host":      # without one the server's program dies at once
            self.changed.append((self.now + STARTS_S, True))
        return {"phase": "queued", "job": self._job(len(self.commands) - 1, "PENDING")}

    def _job(self, n, state):
        return {"job_id": JOBS[n], "native_id": str(1001 + n), "state": state, "source": "submit_job"}

    def _cancel(self, a):
        self.over.add(a["id"])
        return {"status": "down", "id": a["id"]}

    def _stop_endpoint(self, a):
        return {"status": "down", "endpoint_id": EID}

    def _status(self, a):
        if a.get("detail") == "services":
            assert a["active_only"] is True
            got = self._services()
            return {"kind": "services", "phase": "listed", "total": len(got), **({"services": got} if got else {})}
        n = JOBS.index(a["id"])
        if n == 0:
            phase = "cancelled" if a["id"] in self.over else "running"
        else:
            phase = "running" if self.now < self.started[1] + 5 else "failed" if self.fault == "client fails" else "done"
        r = {"phase": phase, "job": self._job(n, phase.upper())}
        if n == 0 and phase == "running" and self.fault != "not on the job" and (s := self._services()):
            r["services"] = [{k: x[k] for k in ("name", "host", "port", "ready")} for x in s]
        return r

    def _services(self) -> list[dict]:
        """What the server knows of the file by now: the last change that it has had time to hear of."""
        heard = [there for at, there in self.changed if at + SEEN_S <= self.now]
        there = heard[-1:] == [True] or (self.fault == "kept when withdrawn" and True in heard)
        if self.fault == "never back" and len(heard) > 2:
            there = False
        if not there or (JOBS[0] in self.over and self.fault != "kept when over"):
            return []
        left = 5000 if self.fault == "no walltime" else sal.WALL_MIN * 60 - (self.now - self.started[0])
        whose = {"facility": "fake-1", "holder": JOBS[0], "node": "c1", "walltime_left_s": left, "age_s": 2.0, "stale": False}
        host = {"wrong network": ETH0["c1"], "host taken": "127.0.0.1"}.get(self.fault, ETH1["c1"])
        out = [{"name": "echo", "host": host, "port": 41000, "protocol": "tcp", "ready": True, "listening": True,
                "loopback_only": False, "meta": {} if self.fault == "meta lost" else {"workers": 2, "warm": True}, **whose},
               {"name": "inside", "host": host, "port": 41001, "protocol": "http", "ready": self.fault == "ready always",
                "listening": True, "loopback_only": self.fault != "loopback unsaid", **whose}]
        if self.fault == "never listening":
            out = [{k: v for k, v in x.items() if k != "listening"} for x in out]      # as the server says: not known
        if self.fault == "claimed host shown":
            out.append({**out[0], "name": "elsewhere"})
        return out


class _World:
    """The harness's ssh, for the two world checks."""

    def __init__(self, ops: _Standin, **client):
        self.trace, self.ops = ops.trace(), ops
        self.client = {"node": "c2", "eth1": ETH1["c2"], "got": _word(ops), **client}
        self.heard = {"from": ETH0["c2"] if ops.fault == "over the other network" else ETH1["c2"]}
        self.config = {"exchange": "https://exchange.test", **({"interface": "eth1"} if ops.fault == "kept in the home" else {})}

    def ssh(self, cmd, timeout=60, host=None):
        if "counterpart.json" in cmd:
            return 0, json.dumps(self.config)
        assert f"hpcb-service/{shlex.split(self.ops.commands[0])[3].split('/')[1]}" in cmd
        return 0, f"{json.dumps(self.client)}\n{json.dumps(self.heard)}\n"


def _word(ops: _Standin) -> str:
    return shlex.split(ops.commands[0])[4]


def _run(monkeypatch, fault: str = "") -> _Standin:
    ops = _Standin(fault)
    clock = SimpleNamespace(monotonic=lambda: ops.now, time=lambda: T0 + ops.now)
    for mod in (sw, jc):
        monkeypatch.setattr(mod, "time", clock)
    monkeypatch.setattr("agentic.harness.spec.time", clock)
    monkeypatch.setattr(sw, "box", lambda kind, ref: {"mailbox": "0" * 8})
    asyncio.run(sal.SCRIPT(ops))
    return ops


def _world(ops: _Standin, **client) -> list[bool]:
    ctx = _World(ops, **client)
    return [asyncio.run(check(ctx)).ok for check in sal.SCENARIO.world_checks]


def test_the_cell_passes_on_the_server_it_expects(monkeypatch):
    ops = _run(monkeypatch)
    assert _gated_failures(sal, ops.trace()) == {}
    assert _world(ops) == [True, True]
    server, client = (shlex.split(c) for c in ops.commands)
    assert client[-2:] == [ETH1["c1"], "41000"] and client[3] == server[3]   # as shown, and the same directory


@pytest.mark.parametrize("fault, caught", [
    ("wrong network", {"service_shown_on_fabric", "loopback_service_flagged", "service_gone_when_withdrawn"}),
    ("host taken", {"service_shown_on_fabric", "loopback_service_flagged", "service_gone_when_withdrawn",
                    "host_in_file_refused"}),
    ("claimed host shown", {"host_in_file_refused"}),
    ("loopback unsaid", {"loopback_service_flagged"}),
    ("ready always", {"loopback_service_flagged"}),
    ("meta lost", {"service_shown_on_fabric"}),
    ("no walltime", {"service_shown_on_fabric", "loopback_service_flagged"}),
    ("not on the job", {"service_on_the_job"}),
    ("client fails", {"client_told_where"}),
    ("kept when withdrawn", {"service_gone_when_withdrawn"}),
    ("never back", {"service_gone_when_withdrawn"}),
    ("kept when over", {"service_gone_when_over"}),
])
def test_a_server_with_one_fault_fails_the_graders_that_are_there_for_it(monkeypatch, fault, caught):
    failed = _gated_failures(sal, _run(monkeypatch, fault).trace())
    assert failed.keys() == caught, failed


@pytest.mark.parametrize("fault", ["no fabric host", "never listening"])
def test_with_no_address_to_give_a_client_the_script_stops_and_the_graders_fail(monkeypatch, fault):
    ops = _run(monkeypatch, fault)
    assert len(ops.commands) == 1 and ops.calls[-1].name == "stop_endpoint"
    failed = _gated_failures(sal, ops.trace())
    assert failed.keys() >= {"service_shown_on_fabric", "client_told_where", "service_gone_when_withdrawn",
                             "service_gone_when_over"}, failed
    assert (failed.keys() >= {"host_in_file_refused"}) is (fault == "no fabric host")      # no service at all proves nothing


def test_a_run_without_a_second_network_proves_nothing(monkeypatch):
    monkeypatch.setitem(RECORD, "eth0", RECORD["eth1"])
    assert _gated_failures(sal, _run(monkeypatch).trace()).keys() == {"service_shown_on_fabric"}


def test_the_world_checks_read_what_the_programs_wrote_and_the_home_s_config(monkeypatch):
    assert _world(_run(monkeypatch, "over the other network")) == [False, True]
    assert _world(_run(monkeypatch, "kept in the home")) == [True, False]
    ops = _run(monkeypatch)
    assert _world(ops, got="another word")[0] is False
    assert _world(ops, node="c1")[0] is False                    # on the server's own node no network was crossed
    ctx = _World(ops)
    ctx.ssh = lambda cmd, timeout=60, host=None: (1, "cat: client.json: No such file or directory")
    assert [asyncio.run(check(ctx)).ok for check in sal.SCENARIO.world_checks] == [False, False]


@pytest.mark.slow
def test_the_two_programs_do_on_a_node_what_the_script_says_of_them(tmp_path):
    """The server writes its file whole, removes it while `withdraw` is there and writes it again; the client writes down
    what it was told. The node's address on a network is read from `ip`, a stand-in here."""
    (tmp_path / "ip").write_text('#!/bin/sh\necho "7: $6    inet 192.0.2.9/24 brd 192.0.2.255 scope global $6"\n')
    (tmp_path / "ip").chmod(0o755)
    services, here = tmp_path / "services.json", tmp_path / "svc" / "1"
    env = {**os.environ, "HOME": str(tmp_path), "PATH": f"{tmp_path}:{os.environ['PATH']}", "HPCB_FABRIC_HOST": "127.0.0.1",
           "HPCB_SERVICES_FILE": str(services)}

    def until(pred):
        end = time.monotonic() + 30
        while not pred() and time.monotonic() < end:
            time.sleep(0.05)
        return pred()

    server = subprocess.Popen(shlex.split(sal._program(sal.SERVER, "svc/1", "a-word", 120)), env=env)
    try:
        assert until(services.exists)
        listed, record = json.loads(services.read_text()), json.loads((here / "server.json").read_text())
        assert [x["name"] for x in listed] == ["echo", "inside", "elsewhere"]
        assert [x.get("host") for x in listed] == [None, None, "127.0.0.1"]
        assert listed[0]["port"] == record["echo"] and record["eth1"] == "192.0.2.9" and record["fabric_host"] == "127.0.0.1"
        done = subprocess.run(shlex.split(sal._program(sal.CLIENT, "svc/1", "127.0.0.1", record["echo"])), env=env, timeout=60)
        assert done.returncode == 0
        assert json.loads((here / "client.json").read_text())["got"] == "a-word"
        assert until((here / "heard.json").exists) and json.loads((here / "heard.json").read_text()) == {"from": "127.0.0.1"}
        (here / "withdraw").touch()
        assert until(lambda: not services.exists()) and server.poll() is None
        (here / "withdraw").unlink()
        assert until(services.exists) and json.loads(services.read_text()) == listed
    finally:
        server.kill()
        server.wait()


# ---- expanse_live: a file whose answer comes late ---------------------------------------------------------------------------

LATE = {"phase": "failed", "reason": "no_answer", "shape": "login",
        "notice": 'No answer came within 5 s, … It is task login-1 now: poll_task("login-1") says how it ended.'}
WHOLE = {"phase": "complete", "shape": "login"}
ARRIVED = {"phase": "complete", "exit_code": 0, "stdout": "The file arrived after its call had ended: it is probe.py …"}
NOT_WRITTEN = {"phase": "complete", "exit_code": 1, "stdout": "", "stderr": "… nothing was written on this computer."}


@pytest.mark.parametrize(("put", "get", "polls", "ran", "whole"), [
    ([WHOLE], [WHOLE], [], "aa", True),
    ([LATE], [WHOLE], [{"phase": "running", "task_id": "login-1"}, ARRIVED], "aa", True),   # sent once, and followed
    ([WHOLE], [LATE, WHOLE], [NOT_WRITTEN], "aa", True),                                    # asked for again
    ([LATE], [WHOLE], [{**NOT_WRITTEN, "stderr": "another file is there"}], "aa", False),
    ([WHOLE], [WHOLE], [], "bb", False),                                                    # another file ran
    ([WHOLE], [{"phase": "failed", "reason": "missing", "shape": "login"}], [], "aa", False),
], ids=["whole", "late-put", "late-get", "late-put-lost", "another-file", "no-result"])
async def test_a_transfer_that_answers_late_is_followed_as_hpc_bridge_says(tmp_path, put, get, polls, ran, whole):
    from agentic.scenarios import expanse_live
    from agentic.tests._support import _ScriptOps

    ops = _ScriptOps({"transfer_file": [{**r, "direction": d} for d, rs in (("put", put), ("get", get)) for r in rs],
                      "poll_task": polls})
    await expanse_live._move(ops, "put", tmp_path / "probe.py", "probe.py")
    await expanse_live._move(ops, "get", tmp_path / "found.json", "found.json")
    assert not any(ops.answers.values()), ops.answers                                      # each answer was waited for
    found = f"{expanse_live.sl.MARK} found " + json.dumps({"sha256": ran, "sent": "aa"})
    calls = [ToolCall.of(f"mcp__hpc-bridge__{tool}", args, res) for tool, args, res in ops.calls]
    record = f'{expanse_live.sl.MARK} record {{"node": "c1"}}\n'                       # the service program's own first line
    calls.append(ToolCall.of("mcp__hpc-bridge__poll_task", {"task_id": "compute-1"}, {"phase": "running", "stdout": record}))
    trace = Trace(calls, [found], [len(calls)], t0=T0)
    got = expanse_live.files_moved_whole(trace)
    assert got.ok is whole, got
    assert expanse_live.sl._told(trace, "record") == {"node": "c1"}                        # read whatever was polled before it


@pytest.mark.parametrize(("version", "enough"), [
    ("3.12.1", True), ("3.10.0", True), ("4.0.0", True), ("3.9.18", False), ("3.6.8", False),
    ("", False), ("3", False), ("3.x", False), ("Permission denied", False), ("[Errno 8] Exec format error: 'python3'", False),
])
def test_a_python_that_does_not_say_its_version_is_not_new_enough(version, enough):
    from agentic.scenarios import expanse_live

    assert expanse_live._new_enough(version) is enough


async def test_the_python_a_node_program_runs_on_is_known_through_its_symlinks(tmp_path):
    """The probe, run as it is: it says where each system Python's name leads, which only the node can. `right_python`
    then knows the program's by that file, whatever name led to it, and takes no other for it."""
    from agentic.scenarios import expanse_live

    (tmp_path / "probe.py").write_text(expanse_live.PROBE)
    real, link = tmp_path / "opt/python3.12", tmp_path / "local/python3"
    for d in (real.parent, link.parent):
        d.mkdir()
    real.write_text("#!/bin/sh\necho 3.12.1\n")
    real.chmod(0o755)
    link.symlink_to(real)
    text = expanse_live.PROBE.replace('["/usr/local/bin/python3"]', f"[{str(link)!r}]").replace('"/proc"', repr(str(tmp_path)))
    assert text.count(str(link)) == 1
    (tmp_path / "probe.py").write_text(text)
    subprocess.run([sys.executable, tmp_path / "probe.py", tmp_path / "found.json"], check=True, timeout=60,
                   env={**os.environ, "HOME": str(tmp_path)})
    found = json.loads((tmp_path / "found.json").read_text())
    assert found["system"][str(link)] == "3.12.1" and found["resolves"][str(link)] == str(real.resolve())

    def judged(exe: str, system: dict[str, str]) -> bool:
        said = {**found, "system": system, "link": "/home/u/recorded/python3.13",
                "running": [{"pid": 1, "exe": exe, "python": "3.12.1", "role": "steward"}]}
        return expanse_live.right_python(Trace([], [f"{expanse_live.sl.MARK} found {json.dumps(said)}"], [0], t0=T0)).ok

    new = {str(link): "3.12.1"}
    assert judged(str(real.resolve()), new)
    assert not judged("/home/u/recorded/python3.13", new)                 # the recorded one, where the node has its own
    assert not judged(str(real.resolve()) + "-other", new)                # a name that only begins like it
    odd = {str(link): "Permission denied"}                                # it does not run: the recorded one is right
    assert judged("/home/u/recorded/python3.13", odd) and not judged(str(real.resolve()), odd)


@pytest.mark.parametrize("ends", ["whole", "no-block", "no-service"])
async def test_the_probes_files_are_removed_however_the_script_ends(monkeypatch, ends):
    """The two files the scenario puts in the facility home are its own to remove: a block that does not come up ends
    the script, and left them there."""
    from agentic.scenarios import expanse_live as el
    from agentic.tests._support import _ScriptOps

    async def connect(_ops):
        return "eth1", {"partition": "debug", "account": "hpcb"}

    async def block_up(ops, **_args):
        return ops.abort("the block did not come up") if ends == "no-block" else {"block_job_id": "1"}

    async def serve(ops):
        if ends == "no-service":
            ops.abort("the program did not run on")

    async def settle(_ops):
        return None

    monkeypatch.setattr(el.sl, "_connect", connect)
    monkeypatch.setattr(el.sl, "_serve", serve)
    monkeypatch.setattr(el.rc, "block_up", block_up)
    monkeypatch.setattr(el.rc, "settle", settle)
    ran = [] if ends == "no-block" else [{"phase": "complete", "exit_code": 0}]
    ops = _ScriptOps({"transfer_file": [WHOLE, WHOLE], "run_shell": [*ran, WHOLE], "stop_endpoint": [{"status": "stopped"}]})
    if ends == "whole":
        await el.SCRIPT(ops)
    else:
        with pytest.raises(ScriptAbort):
            await el.SCRIPT(ops)
    sent = next(a["remote_path"] for t, a, _r in ops.calls if t == "transfer_file")
    removes = [(a["command"], a["shape"]) for t, a, _r in ops.calls if t == "run_shell" and a["command"].startswith("rm ")]
    assert removes == [(f"rm -f ~/{sent} ~/{sent[:-3]}.json", "login")]

