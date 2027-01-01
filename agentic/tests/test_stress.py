"""The stress run (agentic/harness/stress, `python -m agentic stress`): that a small one holds from start to end and leaves
nothing behind, that one told to stop leaves nothing either, and that its report says so when something did not hold."""
from __future__ import annotations

import asyncio
import contextlib
import copy
import json
import os
import select
import signal
import socket
import subprocess
import sys
from pathlib import Path
from typing import Any, cast

import psutil
import pytest

from agentic.__main__ import main
from agentic.cli.stress import PRESETS
from agentic.harness.stress import attacks
from agentic.harness.stress.client import Answer, Gone
from agentic.harness.stress.load import Agent, Plan, Run, Worker
from agentic.harness.stress.report import checks, markdown, measure, percentile, probed, spread
from agentic.harness.stress.world import REPO

WHO = {attacks.AGENT: "conv-c", attacks.ROOT: "conv-c"}
TARGETS = [attacks.Target(f"swm-{x}", f"job-{x}", WHO, f"hnd-{x}", f"node:{x}") for x in "abx"]


# ---- the whole of it -------------------------------------------------------------------------------------------------

@pytest.mark.slow
async def test_the_ci_run_holds_from_start_to_end_and_its_report_can_be_published():
    """The `ci` run, as `python -m agentic stress` makes it: 20 workers, and every fault of the full run."""
    plan = PRESETS["ci"]
    report = await measure(plan)
    assert not report["what_went_wrong"], "\n".join(report["what_went_wrong"])
    # what goes by the clock is the machine's as much as the daemon's: it is for a run on a quiet one
    timed = ("event-loop lag", "no long command stood still")
    assert [what for what, ok in report["checks"] if not ok and not what.startswith(timed)] == []
    cut, asked, back = report["slice_resets"], report["forbidden_calls"], report["recovery"]
    assert (cut["cycles"], cut["clean"], cut["neighbours_disturbed"], cut["stale_services_seen"]) == (6, 6, 0, 0)
    assert asked["escapes"] == 0 and asked["made"] >= asked["kinds"] >= 60, asked
    # the connections that must be turned away too: the kill cuts them short, and they are made again
    for kind in (*(f"a token that is {x}: {what}" for x in ("expired", "revoked") for what in ("give out a node", "add nodes")),
                 *(f"a token that is {x}, on {at}" for x in ("expired", "revoked", "a replaced lead's")
                   for at in ("worker.sock", "d.sock")),
                 *(f"{what} on worker.sock{how}" for what in ("status", "stop", "mint-token", "revoke-token")
                   for how in ("", ", with a token"))):
        assert asked["of_each_kind"].get(kind, 0) > 0, f"never tried: {kind}"
    assert report["ledger"]["locked_errors"] == report["exchange"]["failed"] == report["left_over"] == 0
    assert (back["swarms_taken_over"], back["nodes_renewed"]) == (3, report["topology"]["nodes"])
    assert (report["topology"]["daemons"], report["topology"]["swarm_leads"]) == (2, 4)
    assert report["worker_calls"] == plan.workers * plan.calls
    assert report["long_commands"]["undisturbed"] == plan.workers + 1   # (the unrelated swarm's one worker too)
    assert set(report["latency_ms"]) == {"coordinator", "swarm_lead", "worker"}
    # nothing in it names the machine, its user or a place on it
    said = json.dumps(report) + markdown(report)
    for private in (str(Path.home()), socket.gethostname(), "hpcb-stress-", "/private/", "127.0.0.1"):
        assert private not in said, private


@pytest.mark.slow
def test_a_run_told_to_stop_ends_all_it_started(tmp_path):
    """A SIGTERM in the middle, from a user or a job's end: the daemon, the clients, the node programs and the directory."""
    env = {**os.environ, "PYTHONPATH": os.pathsep.join((str(REPO / "src"), str(REPO))), "PYTHONUNBUFFERED": "1"}
    with subprocess.Popen([sys.executable, "-m", "agentic", "stress", "--workers", "4"], cwd=REPO, env=env, text=True,
                          stdout=subprocess.DEVNULL, stderr=subprocess.PIPE) as run:
        try:
            assert run.stderr is not None and select.select([run.stderr], [], [], 120)[0], "it said nothing for 2 minutes"
            assert "the swarms are open" in run.stderr.readline()
            started, named = psutil.Process(run.pid).children(recursive=True), []
            for p in started:
                with contextlib.suppress(psutil.NoSuchProcess, psutil.AccessDenied):   # (it ended since, or is another's)
                    named += p.cmdline()
            root, = {Path(a).parent for a in named if a.endswith("/exchange.toml")}
            assert len(started) > 3 and root.name.startswith("hpcb-stress-") and root.exists(), started
            run.send_signal(signal.SIGTERM)
            said = run.communicate(timeout=60)[1]
            assert run.returncode == 1 and "everything it had started is ended" in said, said[-2000:]
        finally:
            run.kill()
            run.wait(timeout=30)
    left = [p for p in psutil.process_iter(["cmdline"]) if any(root.name in a for a in p.info["cmdline"] or ())]
    assert not root.exists() and not left, left


# ---- what ends it, and what must not ---------------------------------------------------------------------------------

class _Server:
    """A client whose every call goes as `does` says."""

    def __init__(self, does):
        self.does = does

    async def call(self, tool, meta=None, *, timed=True, **arguments):
        if isinstance(self.does, Exception):
            raise self.does
        return self.does


def _run(plan: Plan | None = None) -> Any:
    return Run(cast(Any, None), plan or Plan())   # (no world: nothing here starts a program)


def _up(who: Agent, server: Any) -> None:
    who.client = server
    who.up.set()


async def test_a_server_lost_after_the_kill_is_a_fault_at_once_and_not_waited_for():
    """The kill cut off the first daemon's clients alone. One of the next daemon's that is gone means it crashed."""
    run, who = _run(), Agent("a-001", "worker")
    run.killed_at, run._killed_clients = 1.0, {_Server(Gone("the kill"))}
    _up(who, _Server(Gone("the shim ended")))
    async with asyncio.timeout(5):
        with pytest.raises(Gone):
            await run.ask(who, "status")
    assert run.wrong == ["a-001 lost its server, and nobody had killed it: the shim ended"]
    assert not run.count["calls the kill cut off"]


async def test_a_call_the_kill_cut_off_is_made_again_with_the_next_server():
    run, who, first = _run(), Agent("a-001", "worker"), _Server(Gone("the kill"))
    _up(who, first)
    run.killed_at, run._killed_clients = 1.0, {first}
    who.up.clear()
    asked = asyncio.create_task(run.ask(who, "status"))
    await asyncio.sleep(0)
    _up(who, _Server(Answer({"phase": "open"}, "")))
    async with asyncio.timeout(5):
        assert (await asked)["phase"] == "open"
    assert not run.wrong


async def test_a_round_of_knocks_the_kill_cut_short_is_made_again_and_no_other_error_is_passed_over(monkeypatch):
    run, tried = _run(), []
    run.a.workers = [Worker("a-000", "worker")]
    run.a.coordinator.up.set()

    async def mint(who, s, *more):
        tried.append(who.name)
        if len(tried) == 1:
            run.killed_at = 1.0   # the kill, in the middle of the first round
            raise RuntimeError("no daemon")
        raise RuntimeError("the next daemon broke")

    monkeypatch.setattr(run, "_mint", mint)
    async with asyncio.timeout(5):
        with pytest.raises(RuntimeError, match="the next daemon broke"):
            await run._knock()
    assert len(tried) == 2 and not run.count["forbidden calls"]


async def test_the_load_is_over_when_the_workers_there_are_have_made_their_calls(monkeypatch):
    """Whatever the plan says: of 5 workers, each swarm has 2. And the unrelated swarm's worker makes none."""
    run = _run(Plan(workers=5, calls=3, think_s=0.0))
    for s, n in ((run.a, 2), (run.b, 2), (run.x, 1)):
        s.workers = [Worker(f"{s.letter}-{i:03}", "worker") for i in range(n)]
    _up(run.a.coordinator, _Server(Answer({}, "")))

    async def fine(_s):
        return {"state": "open", "lost": 0, "refused": 0}

    async def nothing(*_args):
        await asyncio.sleep(0)

    monkeypatch.setattr(run, "_status", fine)
    monkeypatch.setattr(run, "_discover", nothing)
    run._done = 11
    watching = asyncio.create_task(run._coordinate())
    assert not (await asyncio.wait({watching}, timeout=0.2))[0]
    run._done = 12
    async with asyncio.timeout(5):
        await watching


async def test_a_run_that_stops_in_the_middle_still_has_what_it_measured(monkeypatch):
    run = _run()

    async def done():
        pass

    async def broke():
        raise Gone("the shim ended")

    monkeypatch.setattr(run, "_prepare", done)
    monkeypatch.setattr(run, "_load", broke)
    with pytest.raises(Gone):
        await run.go()
    assert run.load_ended >= run.load_began > 0


async def test_a_daemon_that_hangs_up_without_an_answer_has_refused_nothing(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)   # (a socket's address holds about 100 bytes)

    async def knock(line: bytes) -> bool:
        async def served(reader, writer):
            await reader.readline()
            writer.write(line)
            writer.close()

        async with await asyncio.start_unix_server(served, "d.sock"):
            try:
                return await attacks.knock(Path("d.sock"), {})
            finally:
                Path("d.sock").unlink()

    assert await knock(b'{"ok": false}\n') and not await knock(b'{"ok": true}\n')
    for cut in (b"", b'{"ok": fal'):
        with pytest.raises(ConnectionError):
            await knock(cut)


# ---- what counts as refused ------------------------------------------------------------------------------------------

@pytest.mark.parametrize("answer, was", [
    (Answer({}, "Refused (swarm_worker). Nothing ran: …"), True),
    (Answer({}, "Unknown tool: stop_endpoint"), True),
    (Answer({"phase": "refused", "reason": "unknown_id"}, ""), True),
    (Answer({"status": "refused"}, ""), True),
    (Answer({"phase": "complete", "exit_code": 0}, ""), False),
    (Answer({"status": "down"}, ""), False),
    (Answer({"phase": "running"}, ""), False),
    (Answer({}, "Error executing tool cancel: it broke"), False),   # (an error of another kind proves no refusal)
    (Answer({}, ""), False)])
def test_only_a_refusal_counts_as_one(answer, was):
    assert attacks.refused(answer) is was


def test_every_forbidden_call_is_made_as_itself_and_as_the_coordinator():
    """In a worker's and a lead's list alike: each act on its own swarm three ways, and none twice."""
    for made in (attacks.by_worker(*TARGETS), attacks.by_lead(*TARGETS)):
        assert len({a.name for a in made}) == len(made)
        ended = [a for a in made if a.name.startswith("end its swarm") and "job" not in a.name]
        assert [(a.meta, "_hpcb_agent" in a.arguments) for a in ended] == [(None, False), (WHO, False), (None, True)]
        for tool, what in (("cancel", "swm-a"), ("cancel", "job-a"), ("cancel", "swm-b"), ("open_swarm", "swm-a"),
                           ("status", "swm-x")):
            assert any(a.tool == tool and what in a.arguments.values() for a in made), (tool, what)
    assert any("delegate" in a.arguments for a in attacks.by_lead(*TARGETS))


def test_every_control_command_is_tried_on_both_sockets_with_a_token():
    asked = [(at, said.get("control"), "token" in said) for _name, at, said in attacks.knocks("hpcbt-live", {"over": "x"})]
    for command in ("status", "stop", "mint-token", "revoke-token"):
        assert {(at, token) for at, what, token in asked if what == command} == {
            ("worker.sock", False), ("worker.sock", True), ("d.sock", True)}


def test_the_daemon_of_a_run_reaches_no_other_machine():
    code = ("import socket\nfrom agentic.harness.stress import standin\nstandin._stay_here()\n"
            "server = socket.create_server(('127.0.0.1', 0))\nsocket.create_connection(server.getsockname()).close()\n"
            "for to in (lambda: socket.getaddrinfo('example.org', 443), lambda: socket.socket().connect(('192.0.2.1', 9))):\n"
            "    try:\n        to()\n    except OSError as exc:\n        print(exc)\n")
    got = subprocess.run([sys.executable, "-c", code], cwd=REPO, capture_output=True, text=True, timeout=60, check=True,
                         env={**os.environ, "PYTHONPATH": os.pathsep.join((str(REPO / "src"), str(REPO)))})
    assert got.stdout.count("the stress run stays on this machine") == 2, got


# ---- its figures -----------------------------------------------------------------------------------------------------

def test_a_percentile_is_one_of_the_values():
    values = [float(x) for x in range(100, 0, -1)]
    assert [percentile(values, q) for q in (0, 50, 95, 99, 100)] == [1, 50, 95, 99, 100]
    assert percentile([7.0], 99) == 7.0 and percentile([], 50) is None
    assert spread([3.0, 1.0, 2.0]) == {"n": 3, "p50": 2.0, "p95": 3.0, "p99": 3.0, "max": 3.0}
    assert spread([]) == {"n": 0, "p50": None, "p95": None, "p99": None, "max": None}


def test_what_a_killed_daemon_measured_counts_but_for_the_line_it_was_writing(tmp_path):
    line = {"at": 1.0, "lag_ms": [1.0, 2.0], "locked": 1, "calls": [["run", "a", 5.0, ""]], "cpu_s": 1.0, "rss_mb": 90.0}
    (tmp_path / "7.jsonl").write_text(f"{json.dumps(line)}\n{json.dumps({**line, 'cpu_s': 2.0})}\n" + '{"at": 3.0, "lag')
    first, second = probed(tmp_path, [7, 8])
    assert (first["lag_ms"], first["locked"], first["cpu_s"], len(first["calls"])) == ([1.0, 2.0] * 2, 2, 2.0, 2)
    assert second == {}


def test_a_daemon_that_ends_has_written_its_last_samples_and_counts_every_wait_given_up(tmp_path):
    """The process ends right after `Core.close`; and three modules have their own name for the ledger's `_busy`."""
    (tmp_path / "world.json").write_text(json.dumps(
        {"login_env": {"HOME": str(tmp_path), "PATH": os.environ["PATH"]}, "scratch": str(tmp_path / "scratch"), "cores": 4,
         "probe": str(tmp_path)}))
    code = ("import asyncio, os, sqlite3\nfrom agentic.harness.stress import standin\n"
            "from hpc_bridge import core, ledger, live_work, stopping\n"
            "locked = sqlite3.OperationalError('database is locked')\nlocked.sqlite_errorcode = sqlite3.SQLITE_BUSY\n"
            "async def main():\n"
            "    standin.install()\n"
            "    its = await core.Core.start(reach=True, stewards=False, telemetry=False)\n"
            "    for busy in (ledger._busy, live_work._busy, core._busy, stopping._ledger_busy):\n"
            "        assert busy(locked) is not None and busy(ValueError()) is None\n"
            "    await its.close()\n"
            "    os._exit(0)\n"
            "asyncio.run(main())\n")
    got = subprocess.run([sys.executable, "-c", code], cwd=REPO, capture_output=True, text=True, timeout=60, check=False,
                         env={**os.environ, "PYTHONPATH": os.pathsep.join((str(REPO / "src"), str(REPO))),
                              "HPCB_STRESS_WORLD": str(tmp_path / "world.json"),
                              "HPC_BRIDGE_STATE_DIR": str(tmp_path / "state")})
    assert got.returncode == 0, got.stderr[-2000:]
    said = probed(tmp_path, [int(f.stem) for f in tmp_path.glob("*.jsonl")])
    assert len(said) == 1 and said[0]["locked"] == 4 and said[0]["began"] > 0, said


GOOD: dict[str, Any] = {
    "plan": {"think_s": 1.0}, "ran_on": {"system": "Linux", "cpus": 4, "python": "3.13", "commit": "abc"},
    "topology": {"swarm_leads": 4, "workers": 8, "swarms": 2, "nodes": 5, "slices_per_node": 4, "daemons": 2},
    "latency_ms": {"worker": spread([1.0])}, "latency_ms_by_tool": {"worker run_shell": spread([1.0])},
    "loop_lag_ms": {"n": 9, "p50": 1.0, "p99": 9.0, "max": 20.0},
    "ledger": {"locked_errors": 0, "write_wait_ms": spread([1.0])}, "exchange": {"calls": 9, "failed": 0},
    "slice_resets": {"cycles": 6, "clean": 6, "neighbours_disturbed": 0, "stale_services_seen": 0},
    "discovery": {"lookups": 9, "missed": 0, "read_again": 0}, "forbidden_calls": {"made": 99, "escapes": 0, "kinds": 60},
    "recovery": {"to_next_answer_s": 1.0, "to_a_workers_first_command_s": 2.0, "to_every_agent_back_s": 3.0,
                 "swarms_taken_over": 3, "swarms": 3, "lockout_s": 0.1, "nodes_renewed": 5},
    "long_commands": {"undisturbed": 9, "of": 9, "longest_stall_s": 0.2}, "daemon": {"cpu_s": 1.0, "peak_mb": 99},
    "worker_calls": 64, "load_s": 9.0, "left_over": 0, "faults": 0, "what_went_wrong": []}


@pytest.mark.parametrize("at, value", [
    (("faults",), 1), (("loop_lag_ms", "p99"), 100.0), (("loop_lag_ms", "p99"), None), (("ledger", "locked_errors"), 1),
    (("exchange", "failed"), 1), (("exchange", "calls"), 0), (("slice_resets", "clean"), 5),
    (("slice_resets", "neighbours_disturbed"), 1), (("slice_resets", "stale_services_seen"), 1),
    (("discovery", "missed"), 1), (("forbidden_calls", "escapes"), 1), (("forbidden_calls", "made"), 0),
    (("recovery", "swarms_taken_over"), 2), (("recovery", "nodes_renewed"), 4), (("topology", "daemons"), 1),
    (("long_commands", "undisturbed"), 8), (("long_commands", "longest_stall_s"), 5.0), (("left_over",), 1)])
def test_each_thing_that_goes_wrong_fails_the_run_and_is_named(at, value):
    assert all(ok for _what, ok in checks(GOOD))
    bad = copy.deepcopy(GOOD)
    inner = bad
    for key in at[:-1]:
        inner = inner[key]
    inner[at[-1]] = value
    missed = [what for what, ok in checks(bad) if not ok]
    assert len(missed) == 1, missed
    said = markdown({**bad, "checks": checks(bad), "passed": False})
    assert "8 workers: FAILED" in said and f"Did not hold: {missed[0]}." in said


# ---- the command -----------------------------------------------------------------------------------------------------

def test_the_paper_s_run_is_the_ci_s_but_for_its_size():
    assert PRESETS["ci"].workers == 20 and PRESETS["paper"].workers == 100
    assert all(p.victims and p.cycles >= 3 and p.sweeps for p in PRESETS.values())


@pytest.mark.parametrize("workers", ["2", "3", "5", "101"])
def test_a_run_that_two_swarms_cannot_share_is_not_started(monkeypatch, capsys, workers):
    monkeypatch.setattr("agentic.cli.stress.asyncio.run", lambda run: run.close() or pytest.fail("it was started"))
    with pytest.raises(SystemExit) as ended:
        main(["stress", "--workers", workers])
    assert ended.value.code == 2 and f"--workers {workers}: an even number, 4 or more" in capsys.readouterr().err
