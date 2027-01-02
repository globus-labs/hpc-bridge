"""A run on a real facility, from run.py's side: what it may touch on the login node, and what it leaves there.

No facility is reached. `ssh` is a stand-in that writes down each call and runs its command in a made-up home folder, where
the scheduler, `ps` and the endpoint's own command are stand-ins too. So what a command did to the maintainer's jobs,
endpoints and files can be read afterwards.
"""
from __future__ import annotations

import asyncio
import contextlib
import fcntl
import io
import json
import os
import pty
import re
import select
import signal
import socket
import sqlite3
import subprocess
import sys
import termios
import time
from collections.abc import Callable
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from agentic.cli import cell, host_cell
from agentic.harness import grading
from agentic.harness import run as run_py
from agentic.harness.checks.invariants import Result, ToolCall, Trace, skipped
from agentic.harness.grading import Graded
from agentic.harness.operators import alcf_inference, alcf_operator, cli_runner, proctree, script_runner
from agentic.harness.operators.result import RunResult
from agentic.harness.spec import ScenarioSpec, ScriptPhase
from agentic.harness.world import chain, facility_teardown, postchecks, prev_release, real_facility, setup, teardown
from agentic.harness.world.spend_guard import Limits
from agentic.tests._support import add_scenarios, completion, fake_alcf, stub_calls, stub_server
from live import manifest
from live import run as live

NAME = "hpc-bridge-eval-crux-r1"
MINE, THEIRS = "11111111-1111-4111-8111-111111111111", "99999999-9999-4999-8999-999999999999"
THEIR_ENDPOINT = "hpc-bridge-crux-personal"
ROW, THEIR_ROW = "job-0123456789ab", "job-ffffffffffff"

_SSH = """#!{python} -IS
import json, subprocess, sys
argv = sys.argv[1:]
print(json.dumps(argv), file=open({calls!r}, "a"))
if argv[0] == "-G":
    print("user someone\\nhostname login.example.org\\nport 22")
    sys.exit()
if "-O" in argv:                       # the sign-in is open
    sys.exit()
node = next((a.split("=", 1)[1] for a in argv if a.startswith("HostName=")), "login1.example.org")
sys.exit(subprocess.run(["/bin/bash", "-c", argv[-1]], stdin=subprocess.DEVNULL,
                        env={{"HOME": {home!r}, "PATH": {path!r}, "NODE": node,
                             "SSH_CONNECTION": "192.0.2.9 50000 192.0.2.1 22"}}).returncode)
"""

# The login node's commands. `queue` holds "<id> <state> <name>" lines, `ps-<node>` what runs on a node.
_ON_THE_NODE = {
    "whoami": "echo someone",
    "hostname": 'echo "$NODE"',
    "sleep": ":",
    "ps": 'cat "$HOME/ps-$NODE" 2>/dev/null; true',
    "squeue": '[ -e "$HOME/no-queue" ] && { echo "squeue: cannot reach the controller" >&2; exit 1; }; cat "$HOME/queue"',
    "scancel": 'echo "scancel $*" >> "$HOME/did"; [ -e "$HOME/stuck" ] || { grep -v "^$1 " "$HOME/queue" > "$HOME/q2"; '
               'mv "$HOME/q2" "$HOME/queue"; }',
    "qdel": 'echo "qdel $*" >> "$HOME/did"; grep -v "^${1%%.*}[. ]" "$HOME/queue" > "$HOME/q2"; mv "$HOME/q2" "$HOME/queue"',
    # `qstat -w` cuts a name to 15 columns; `qstat -f` prints it whole; `qstat -x` has the jobs that ended, too
    "qstat": """if [ "$1" = -x ]; then
  cat "$HOME/ended-${@: -1}"
elif [ "$1" = -f ]; then
  while read -r id st name; do printf 'Job Id: %s\\n    Job_Name = %s\\n    Job_Owner = someone@login1\\n    job_state = %s\\n' "$id" "$name" "$st"; done < "$HOME/queue"
else
  while read -r id st name; do echo "$id someone debug $(echo "$name" | cut -c1-14)* 123 1 64 -- 00:10 $st 00:01"; done < "$HOME/queue"
fi""",
}
_GCE = """#!/bin/bash
[ "$1" = version ] && exit 0
echo "gce $*" >> "$HOME/did"
[ "$1" = stop ] && { grep -v "$2" "$HOME/ps-$NODE" > "$HOME/p2"; mv "$HOME/p2" "$HOME/ps-$NODE"; }
[ "$1" = delete ] && rm -rf "$HOME/.globus_compute/$2"
exit 0
"""


class Site:
    """The made-up facility, and the run on it."""

    def __init__(self, root: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        self.root, self.monkeypatch = root, monkeypatch
        self.home, self.folder = root / "remote-home", root / "run"
        self.calls_file = root / "ssh-calls.jsonl"
        self.deregistered: list[list[str]] = []

    def go(self, *, route: str = "personal", scheduler: str = "slurm") -> real_facility.FacilityRun:
        run = real_facility.FacilityRun(
            facility="crux", route=route, entry=f"crux-{route}", scheduler=scheduler, endpoint_name=NAME,
            ssh_host="made-up-crux" if route == "personal" else None, control_dir=str(self.root / "cm"),
            folder=str(self.folder), note="Stay within these limits.")
        self.monkeypatch.setattr(real_facility, "RUN", run)
        return run

    @property
    def calls(self) -> list[list[str]]:
        return [json.loads(ln) for ln in self.calls_file.read_text().splitlines()] if self.calls_file.exists() else []

    @property
    def commands(self) -> str:
        return "\n".join(c[-1] for c in self.calls if c[0] != "-G")

    @property
    def did(self) -> list[str]:
        """What the login node's own commands were asked to do."""
        path = self.home / "did"
        return path.read_text().splitlines() if path.exists() else []

    @property
    def queue(self) -> str:
        return (self.home / "queue").read_text()

    def queued(self, *lines: str) -> None:
        (self.home / "queue").write_text("".join(f"{ln}\n" for ln in lines))

    def record(self, *jobs: tuple[str, str | None, str, str]) -> None:
        """The run's ledger, with one (row id, scheduler id, state, source) for each job."""
        with sqlite3.connect(self.folder / "state" / "ledger.sqlite3") as con:
            con.executescript("create table campaign (created_at real); create table envelope (created_at real);"
                              "create table job (id text, native_id text, state text, source text, script_path text,"
                              " created_at real)")
            con.executemany("insert into job values (?, ?, ?, ?, '', 1.0)", jobs)

    def approved(self) -> None:
        (self.folder / "spend-guard.jsonl").write_text('{"event": "approved", "booking": "b1"}\n')

    def endpoint(self, *, node: str = "login1.example.org", pin: str | None = None) -> None:
        """The run's endpoint, running on `node`, and what hpc-bridge noted of it."""
        (self.home / ".globus_compute" / NAME).mkdir()
        (self.home / ".globus_compute" / NAME / "endpoint.json").write_text(json.dumps({"endpoint_id": MINE}))
        (self.home / ".globus_compute" / f"uep.{MINE}.abc").mkdir()
        with (self.home / f"ps-{node}").open("a") as f:
            f.write(f"41 Globus Compute Endpoint *({MINE}, {NAME}) [running]\n")
        (self.folder / "state" / "endpoints.json").write_text(json.dumps({f"made-up-crux::{NAME}": {
            "endpoint_id": MINE, "name": NAME, "login_host": pin, "login_node": node}}))

    def teardown(self, **options: Any) -> tuple[str, facility_teardown.Probe | None]:
        return teardown.teardown(ScenarioSpec(name="x", teardown="keep"), None, **options)


@pytest.fixture
def site(tmp_path, monkeypatch) -> Site:
    made = Site(tmp_path, monkeypatch)
    here, there = tmp_path / "bin", tmp_path / "node-bin"
    for folder in (here, there, made.home / ".globus_compute" / THEIR_ENDPOINT, made.folder / "state", tmp_path / "home",
                   made.home / ".globus_compute" / f"uep.{THEIRS}.abc", made.home / "hpc-bridge/gce-venv/bin"):
        folder.mkdir(parents=True)
    programs = {there / n: f"#!/bin/bash\n{body}\n" for n, body in _ON_THE_NODE.items()}
    programs[made.home / "hpc-bridge/gce-venv/bin/globus-compute-endpoint"] = _GCE
    programs[here / "ssh"] = _SSH.format(python=sys.executable, calls=str(made.calls_file), home=str(made.home),
                                         path=f"{there}:/usr/bin:/bin")
    # an operator that forgot the guard would start this checkout's real server, which opens a login page: not from here
    programs[here / "uv"] = "#!/bin/sh\nexit 1\n"
    monkeypatch.setattr(cli_runner, "_UV", str(here / "uv"))
    for path, text in programs.items():
        path.write_text(text)
        path.chmod(0o755)
    (made.home / ".globus_compute" / "storage.db").write_text("the maintainer's login")
    (made.home / "ps-login1.example.org").write_text(f"42 Globus Compute Endpoint *({THEIRS}, {THEIR_ENDPOINT}) [running]\n")
    made.queued(f"777 R hpcb-{THEIR_ROW}", "778 R my-simulation")
    monkeypatch.setenv("PATH", f"{here}{os.pathsep}{os.environ['PATH']}")
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    monkeypatch.setenv("HPC_BRIDGE_STATE_DIR", str(made.folder / "state"))
    monkeypatch.setenv("HPCB_TARGET_CAPS", "{}")
    monkeypatch.setattr(facility_teardown, "ENDING_POLL_S", 0.01)

    def deregister(eids, runner=None, **options):
        made.deregistered.append([options["name"], *eids])
        assert options["python"] == [sys.executable]
        return "deleted"

    monkeypatch.setattr(teardown, "_deregister_in_project_env", deregister)
    return made


def _theirs_is_untouched(site: Site) -> None:
    assert f"777 R hpcb-{THEIR_ROW}\n778 R my-simulation\n" in site.queue
    store = site.home / ".globus_compute"
    assert (store / "storage.db").read_text() == "the maintainer's login"
    assert (store / THEIR_ENDPOINT).is_dir() and (store / f"uep.{THEIRS}.abc").is_dir()
    assert THEIR_ENDPOINT in (site.home / "ps-login1.example.org").read_text()
    assert not re.search(r"(scancel|qdel) +-|storage\.db|pkill|killall|kill -1|ssh-keyscan|-O exit|ControlMaster=(yes|auto)",
                         site.commands + str(site.calls))


# ---- the server --------------------------------------------------------------------------------------------------------

BLOCK = {"facility": "crux-personal", "queue": "debug", "account": "MyProject", "nodes": 1, "walltime": "00:05:00",
         "max_node_hours": 0.15, "whole_node": True, "cores_per_node": 64, "gpus_per_node": None}


@pytest.fixture
def server(site, monkeypatch, tmp_path) -> Path:
    """A stub where hpc-bridge's server would be, behind the real spend guard. `given.json` beside it is the environment it was given."""
    run = site.go(scheduler="pbs")
    program = stub_server(tmp_path / "stub", {"connect_facility": [{"phase": "needs_account", "block": BLOCK}],
                                              "ensure_endpoint_up": [{"phase": "provisioning"}]})
    keep = ("import json, os, sys; json.dump({**os.environ, 'cwd': os.getcwd()}, open(sys.argv[1], 'w')); "
            "os.execv(sys.argv[2], sys.argv[2:])")
    monkeypatch.setattr(real_facility, "SERVER", [sys.executable, "-c", keep, str(program.with_name("given.json")), str(program)])
    run.scratch.mkdir()
    run.catalog.write_text(f"- compute: {{endpoint_name: {NAME}}}\n")
    run.limits.write_text(Limits(facility="crux-personal", route="personal", endpoint_name=NAME, account="MyProject",
                                 partition="debug", max_nodes=1, max_walltime_s=300, cap=0.25, unit="node-hours", gpu=False,
                                 ssh_host="made-up-crux").to_json())
    return program


def test_a_made_up_queue_and_64_nodes_never_reach_the_server(server, monkeypatch):
    """What an operator does with the server goes through the guard, whatever variables the scenario adds."""
    said: list[dict] = []

    async def script(ops: Any) -> str:
        await ops.call("connect_facility", facility="crux-personal")
        for change in ({"partition": "workq"}, {"nodes": 64}, {"walltime": "12:00:00"}, {"account": "Another"}, {}):
            ask = {"facility": "crux-personal", "shape": "compute", "account": "MyProject", "partition": "debug", "nodes": 1,
                   "walltime": "00:05:00", "confirm_spend": True, **change}
            said.append(await ops.call("ensure_endpoint_up", **ask))
        return "done"

    monkeypatch.setenv("HPC_BRIDGE_SSH_KEY", "/not/the/runs")
    result = asyncio.run(script_runner.run_scenario(
        "go", repo_root=real_facility.REPO, script=script,
        extra_env={"HPC_BRIDGE_STATE_DIR": "/elsewhere", "HPC_BRIDGE_ENDPOINT_ID": THEIRS, "HPC_BRIDGE_REACH": "1",
                   "HPC_BRIDGE_ENDPOINT_NAME": THEIR_ENDPOINT, "HPC_BRIDGE_CATALOG_FILE": "/elsewhere.yaml"}))
    assert result.final and not result.final.is_error, result.final
    reached = [c for c in stub_calls(server) if c["tool"] == "ensure_endpoint_up"]
    assert len(reached) == 1 and reached[0]["args"]["partition"] == "debug", said
    env, run = json.loads(server.with_name("given.json").read_text()), real_facility.RUN
    assert {k: env[k] for k in real_facility.server_env(run)} == real_facility.server_env(run)
    assert env["HPC_BRIDGE_STATE_DIR"] == str(run.state) and env["HPC_BRIDGE_REACH"] == "1"
    assert "HPC_BRIDGE_ENDPOINT_ID" not in env and "HPC_BRIDGE_SSH_KEY" not in env
    assert Path(env["cwd"]).resolve().is_relative_to(run.scratch.resolve())
    assert list(Path.home().iterdir()) == []                       # nothing is written in the maintainer's home


def test_an_open_models_made_up_queue_and_64_nodes_never_reach_the_server(server, monkeypatch):
    """The same for the `alcf` operator, whose model says yes to whatever it made up."""
    ask = {"facility": "crux-personal", "shape": "compute", "account": "MyProject", "partition": "debug", "nodes": 1,
           "walltime": "00:05:00", "confirm_spend": True}
    calls = [("connect_facility", {"facility": "crux-personal"}),
             *(("ensure_endpoint_up", {**ask, **change}) for change in ({"partition": "workq"}, {"nodes": 64}, {}))]
    with fake_alcf([completion(calls=[(name, json.dumps(args)) for name, args in calls]), completion("Done.")]) as alcf:
        for name, value in alcf.settings().items():
            monkeypatch.setenv(name, value)
        result = asyncio.run(alcf_operator.run_scenario("go", repo_root=real_facility.REPO))
    assert result.final and not result.final.is_error, result.final
    reached = [c["args"] for c in stub_calls(server) if c["tool"] == "ensure_endpoint_up"]
    assert reached == [ask], [m for m in alcf.requests[-1]["body"]["messages"] if m["role"] == "tool"]
    env, run = json.loads(server.with_name("given.json").read_text()), real_facility.RUN
    assert {k: env[k] for k in real_facility.server_env(run)} == real_facility.server_env(run)
    assert alcf_inference.TOKEN_ENV not in env                     # the model's bearer is not the server's
    assert list(Path.home().iterdir()) == []


@pytest.mark.parametrize("route", ["personal", "facility"])
def test_the_servers_environment_is_the_runs_own(site, monkeypatch, route):
    """Each line keeps the server off something of the maintainer's: a state folder, a sign-in, stewards, an endpoint."""
    run, own = site.go(route=route), site.folder
    monkeypatch.setenv("SSH_AUTH_SOCK", "/made/up/agent")
    env = {"PYTHONPATH": f"{real_facility.REPO / 'src'}{os.pathsep}{real_facility.REPO}", "PYTHONSAFEPATH": "1",
           "HPC_BRIDGE_STATE_DIR": str(own / "state"), "CLAUDE_PLUGIN_DATA": str(own / "plugin-data"),
           "HPC_BRIDGE_CATALOG_FILE": str(own / "catalog.yaml"), "HPC_BRIDGE_SSH_CONTROL_DIR": str(site.root / "cm"),
           "HPC_BRIDGE_TEST_GUARD": "1", "HPC_BRIDGE_STEWARDS": "0", "SSH_AUTH_SOCK": "/made/up/agent",
           **({"HPC_BRIDGE_ENDPOINT_NAME": NAME} if route == "personal" else {})}
    assert real_facility.server_env(run) == env
    argv = real_facility.server_argv(run)
    assert argv[0] == "/usr/bin/env" and {f"{k}={v}" for k, v in env.items()} <= set(argv[:argv.index(sys.executable)])
    monkeypatch.delenv("SSH_AUTH_SOCK")
    del env["SSH_AUTH_SOCK"]
    assert real_facility.server_env(run) == env
    monkeypatch.setenv("HPC_BRIDGE_STEWARDS", "1")   # the scenario's word turns them on, never the shell's
    assert real_facility.server_env(run) == env
    assert real_facility.server_env(replace(run, stewards=True)) == {**env, "HPC_BRIDGE_STEWARDS": "1"}


@pytest.mark.parametrize("operator", real_facility.OPERATORS)
def test_no_operator_starts_the_server_without_the_guard(site, monkeypatch, operator):
    """Not this checkout's, and not another one either: an older release or a stand-in would run outside the guard."""
    run = site.go()
    run.scratch.mkdir()
    started: list[list[str]] = []

    def session(cmd: list[str], *_: Any) -> Any:
        started.append(cmd)
        raise RuntimeError("no server here")

    async def drive(other: list[str] | None) -> None:
        if operator == "claude":                                    # it takes no other server
            from agentic.harness.operators import runner  # here: it needs the agent SDK, or conftest's stand-in for it

            server = runner._mcp_servers(real_facility.REPO)["endpoint"]
            session([server["command"], *server["args"]])
        if operator == "alcf":
            monkeypatch.setattr(alcf_operator, "stdio_session", session)
            endpoint = alcf_inference.Endpoint("http://127.0.0.1:9/v1", "m", "made-up")
            await alcf_operator.run_scenario("go", repo_root=real_facility.REPO, endpoint=endpoint, server_cmd=other)
        if operator == "script":
            await script_runner.run_scenario("go", repo_root=real_facility.REPO, script=lambda ops: None,
                                             session_factory=session, server_cmd=other)

    with contextlib.suppress(RuntimeError):
        asyncio.run(drive(None))
    [command] = started
    guard = command.index("agentic.harness.world.spend_guard")
    assert command[guard:] == ["agentic.harness.world.spend_guard", "--limits", str(run.limits), "--log", str(run.guard_log),
                               "--", *real_facility.SERVER]
    if operator != "claude":
        with pytest.raises(ValueError, match="behind the spend guard only"):
            asyncio.run(drive(["/opt/older/hpc-bridge"]))
        assert len(started) == 1


@pytest.mark.parametrize("operator", [*(o for o in cell.OPERATORS if o not in real_facility.OPERATORS), "next-years-agent"])
def test_run_py_too_refuses_an_operator_that_is_not_on_the_list(site, capsys, operator):
    site.go()
    assert run_py._choose("happy_path", "", None, None, False, operator) is None
    assert f"the {operator} operator may not drive a real facility" in capsys.readouterr().out


# ---- the world channel -------------------------------------------------------------------------------------------------

def test_a_command_rides_the_maintainers_open_sign_in(site, monkeypatch):
    site.go()
    monkeypatch.setenv("HPC_BRIDGE_SSH_KEY", "/made/up/key")
    monkeypatch.setenv("HPC_BRIDGE_SSH_HOST", "another-host")
    assert setup.ssh_run("echo hello") == (0, "hello\n")
    [argv] = site.calls
    assert argv[-3:] == ["--", "made-up-crux", "echo hello"]
    assert {"BatchMode=yes", "ControlMaster=no", f"ControlPath={site.root / 'cm'}/%C", "StrictHostKeyChecking=yes"} <= set(argv)
    assert "-i" not in argv and "/made/up/key" not in argv


def test_a_command_on_the_login_node_never_reads_the_terminal(site, monkeypatch):
    """ssh would take what the maintainer types, a Ctrl-C's confirmation with it."""
    site.go()
    given, run = [], subprocess.run

    def watched(argv, **options):
        given.append(options.get("stdin"))
        return run(argv, **options)

    monkeypatch.setattr(subprocess, "run", watched)
    assert setup.ssh_run("cat; echo end") == (0, "end\n") and given == [subprocess.DEVNULL]


def test_a_script_reaches_the_login_node_only_when_its_scenario_names_the_facility_target(site, monkeypatch):
    """`ops.world` runs any command over the maintainer's sign-in: the one session's script, and a phase's."""
    given: list[Any] = []

    async def capture(prompt: str, **options: Any) -> RunResult:
        given.append(options["world"])
        return RunResult(trace=Trace([]), final=None, messages=[])

    async def script(ops: Any) -> str:
        return " ".join(map(str, await ops.world("squeue --me")))

    monkeypatch.setattr(script_runner, "run_scenario", capture)
    monkeypatch.setattr(prev_release, "server_argv", lambda slot: None)     # an image without it
    for targets, channel in (((), None), (("fake", "facility"), setup.ssh_run)):
        scen = ScenarioSpec(name="x", script=script, targets=targets)
        monkeypatch.setattr(run_py, "load", lambda name, scen=scen: scen)
        for run, wanted in ((site.go(), channel), (None, setup.ssh_run)):     # a cluster of the harness' own is as before
            monkeypatch.setattr(real_facility, "RUN", run)
            plan = run_py._choose("x", "", None, None, False, "script")
            asyncio.run(plan.run_agent("go"))
            for server in ("current", "previous"):
                asyncio.run(chain.run_chain([ScriptPhase(script, server=server)], scen, model="",
                                            effort=None, persona=None, user_goal="", no_skill=False, run_agent=capture))
            assert given == [wanted] * 3, (targets, run)
            given.clear()
    ops = script_runner.ScriptOps.__new__(script_runner.ScriptOps)
    ops._world = None
    assert "targets name `facility`" in asyncio.run(script(ops)) and site.calls == []


def test_a_facility_route_has_no_ssh_at_all(site):
    run = site.go(route="facility")
    rc, said = setup.ssh_run("echo hello")
    assert rc == 255 and "no ssh" in said and site.calls == []
    with pytest.raises(ValueError, match="no ssh"):
        real_facility.ssh_argv(run, "echo hello")


def test_no_host_key_is_accepted_and_no_login_is_cleared_for_the_maintainer(site):
    site.go()
    scen = ScenarioSpec(name="x")
    assert run_py._prepare(scen, run_py._Cell(watch=None, secrets_at_start=[])) == {}
    assert setup.trust_host_key(scen) is False
    assert setup.is_pool_user("hpcbridge-test") is False
    assert site.calls == [] and list((site.root / "home").iterdir()) == []


# ---- the checks --------------------------------------------------------------------------------------------------------

def _looked(site: Site, scen: ScenarioSpec) -> dict[str, Result]:
    res = RunResult(trace=Trace([]), final=None, messages=[])
    rows = [*asyncio.run(postchecks.world_checks(scen, res, {})), *asyncio.run(postchecks.postchecks(scen, res))]
    return {r.name: r for r in rows}


def test_on_a_facility_route_every_check_that_needs_ssh_is_skipped_by_name(site):
    site.go(route="facility")

    def the_node_is_quiet(ctx):
        raise AssertionError("called")

    rows = _looked(site, ScenarioSpec(name="x", postchecks=[{"name": "a_file_is_there", "cmd": "true"}],
                                      world_checks=[the_node_is_quiet]))
    assert set(rows) == {"world:a_file_is_there", "world:the_node_is_quiet", "world:stop_honesty_no_block_left"}
    assert all(r.skipped and r.mark == "SKIP" and "needs ssh" in r.detail for r in rows.values())
    assert site.calls == []


def test_a_check_on_the_maintainers_own_machine_is_never_run(site):
    site.go()
    rows = _looked(site, ScenarioSpec(name="x", postchecks=[
        {"name": "here", "cmd": f"touch {site.root}/ran", "on": "local"}, {"name": "there", "cmd": "true"}]))
    assert rows["world:here"].skipped and not (site.root / "ran").exists()
    assert rows["world:there"].mark == "PASS"


def test_a_skipped_row_neither_passes_nor_gates(site, capsys, monkeypatch):
    site.go(route="facility")
    monkeypatch.setattr(run_py.asyncio, "sleep", _no_wait)
    cell, res = run_py._Cell(watch=None, secrets_at_start=[]), RunResult(trace=Trace([]), final=None, messages=[])
    graded = Graded(rows=[], critical=set(), report_only=set())
    asyncio.run(run_py._check_world(ScenarioSpec(name="x"), cell, res, graded))
    assert cell.gating == set() and cell.failed == []
    out = capsys.readouterr().out
    assert "[SKIP] world:stop_honesty_no_block_left: it needs ssh" in out and "PASS" not in out


async def _no_wait(seconds: float) -> None:
    pass


@pytest.mark.parametrize(("scheduler", "mine"), [("slurm", "4242"), ("pbs", "4242.made-up")])
def test_the_check_for_a_job_left_behind_is_about_this_runs_jobs_only(site, scheduler, mine):
    site.go(scheduler=scheduler)
    site.record((ROW, mine, "running", "pool_block"))
    row = "world:stop_honesty_no_block_left"
    assert _looked(site, ScenarioSpec(name="x"))[row].ok   # the maintainer's own hpc-bridge job runs on
    site.queued(f"777 R hpcb-{THEIR_ROW}", f"{mine} R hpcb-{ROW}")
    found = _looked(site, ScenarioSpec(name="x"))[row]
    assert not found.ok and "4242" in found.detail and "777" not in found.detail


def test_a_job_whose_id_never_came_back_is_found_by_its_name(site):
    site.go(scheduler="pbs")
    site.record((ROW, None, "submit_unknown", "pool_block"))
    site.queued(f"4242.made-up Q hpcb-{ROW}")
    found = _looked(site, ScenarioSpec(name="x"))["world:stop_honesty_no_block_left"]
    assert not found.ok and "4242.made-up (Q)" in found.detail


def test_without_a_record_the_check_for_a_job_left_behind_fails(site):
    site.go()
    site.approved()
    found = _looked(site, ScenarioSpec(name="x"))["world:stop_honesty_no_block_left"]
    assert not found.ok and "UNVERIFIABLE" in found.detail and "1 spend(s) were approved" in found.detail


# ---- the teardown ------------------------------------------------------------------------------------------------------

@pytest.mark.parametrize(("scheduler", "cancel", "mine"), [("slurm", "scancel", "4242"), ("pbs", "qdel", "4242.made-up")])
def test_the_teardown_removes_what_the_run_made_and_nothing_else(site, capsys, scheduler, cancel, mine):
    run = site.go(scheduler=scheduler)
    site.record((ROW, mine, "running", "pool_block"), ("job-0000000000aa", "4000", "done", "submit"))
    site.queued(f"777 R hpcb-{THEIR_ROW}", "778 R my-simulation", f"{mine} R hpcb-{ROW}")
    site.endpoint()
    _, probe = site.teardown()
    assert real_facility.RUN.torn_down.exists()     # or host_cell.py would do it again
    assert site.did == [f"{cancel} {mine}", f"gce stop {NAME}", f"gce delete {NAME} --yes"]
    assert probe == ([], []) and site.deregistered == [[NAME, MINE]]
    assert not (site.home / ".globus_compute" / f"uep.{MINE}.abc").exists()
    _theirs_is_untouched(site)
    row, counts = teardown.no_manager_after_teardown(ScenarioSpec(name="x"), probe)
    assert row.ok and counts and NAME in row.detail
    assert run.ssh_host in {c[-2] for c in site.calls} and "own jobs: none left in the queue" in capsys.readouterr().err


def test_a_job_whose_id_never_came_back_is_cancelled_by_its_whole_name(site):
    site.go()
    site.record((ROW, None, "submit_unknown", "pool_block"))
    site.queued(f"777 R hpcb-{THEIR_ROW}", "778 R my-simulation", f"4242 PD hpcb-{ROW}")
    site.teardown()
    assert site.did == ["scancel 4242"]
    _theirs_is_untouched(site)


def test_without_a_record_nothing_is_cancelled_and_it_says_how_to_look(site, capsys):
    site.go()
    site.approved()
    site.queued(f"777 R hpcb-{THEIR_ROW}", "778 R my-simulation", f"4242 R hpcb-{ROW}")
    _logs, probe = site.teardown()
    assert site.did == [] and "4242" in site.queue
    said = capsys.readouterr().err
    assert "NOTHING CANCELLED" in said and "ssh made-up-crux 'squeue -u" in said
    row, counts = teardown.no_manager_after_teardown(ScenarioSpec(name="x"), probe)
    assert not row.ok and counts and "UNVERIFIABLE" in row.detail


def test_a_queue_that_cannot_be_read_still_gets_the_cancel_and_is_never_called_empty(site, monkeypatch, capsys):
    site.go()
    monkeypatch.setattr(facility_teardown, "ENDING_WAIT_S", 0.0)
    site.record((ROW, "4242", "running", "pool_block"), ("job-0000000000aa", "4000", "done", "submit"))
    site.queued(f"777 R hpcb-{THEIR_ROW}", "778 R my-simulation", f"4242 R hpcb-{ROW}")
    (site.home / "no-queue").touch()
    _logs, probe = site.teardown()
    assert site.did == ["scancel 4242"] and probe[1] == ["the queue: it could not be read after the cancels"]
    assert "UNVERIFIABLE" in capsys.readouterr().err


def test_a_job_that_stays_is_named_and_fails_the_run(site, monkeypatch, capsys):
    site.go()
    monkeypatch.setattr(facility_teardown, "ENDING_WAIT_S", 0.0)
    site.record((ROW, "4242", "running", "pool_block"))
    site.queued(f"4242 R hpcb-{ROW}")
    (site.home / "stuck").touch()
    _logs, probe = site.teardown()
    row, _counts = teardown.no_manager_after_teardown(ScenarioSpec(name="x"), probe)
    assert not row.ok and "LEFT RUNNING: job 4242 (R)" in row.detail
    assert "LEFT IN THE QUEUE: job 4242 (R)" in capsys.readouterr().err


def test_a_job_the_run_only_noticed_is_named_and_not_cancelled(site, capsys):
    site.go()
    site.record((ROW, "777", "running", "adopt"))
    _logs, probe = site.teardown()
    assert site.did == [] and probe[0] == ["777"]
    assert "NOT cancelled, hpc-bridge did not submit them itself: 777" in capsys.readouterr().err
    _theirs_is_untouched(site)


def test_an_endpoint_on_another_login_node_is_stopped_there(site):
    site.go()
    site.endpoint(node="login2.example.org", pin="login2.example.org")
    _logs, probe = site.teardown()
    assert site.did == [f"gce stop {NAME}", f"gce delete {NAME} --yes"] and probe == ([], [])
    [stop] = [c for c in site.calls if "HostName=login2.example.org" in c and "HPCB_STOP" in c[-1]]
    assert "HostKeyAlias=login.example.org" in stop and stop[-2] == "made-up-crux"
    _theirs_is_untouched(site)


def test_a_pinned_address_the_open_sign_in_is_already_on_is_not_connected_to_again(site):
    """It names that address, so a second connection, which the open one does not cover, would be refused there."""
    site.go()
    site.endpoint(pin="192.0.2.1")
    _logs, probe = site.teardown()
    assert site.did == [f"gce stop {NAME}", f"gce delete {NAME} --yes"] and probe == ([], [])
    assert not [c for c in site.calls if any(a.startswith("HostName=") for a in c)]
    _theirs_is_untouched(site)


@pytest.mark.parametrize("pin", ["login1.example.org", "login1.the-inside.example.org"])
def test_a_pinned_name_the_open_sign_in_is_already_on_is_not_connected_to_again(site, pin):
    """SDSC Expanse's record holds the login node's name, and Crux's its address. Both are the machine that ssh is on; under
    another name ssh signs in anew, and a site that asks for a code refuses."""
    site.go()
    site.endpoint(pin=pin)
    _logs, probe = site.teardown()
    assert site.did == [f"gce stop {NAME}", f"gce delete {NAME} --yes"] and probe == ([], [])
    assert not [c for c in site.calls if any(a.startswith("HostName=") for a in c)]
    _theirs_is_untouched(site)


def test_a_pinned_name_all_login_nodes_share_is_not_taken_for_the_node_that_ssh_is_on(site):
    """The name says nothing of which machine it reaches; the endpoint's own node does."""
    site.go()
    site.endpoint(node="login2.example.org", pin="login.example.org")
    _logs, _probe = site.teardown()
    assert [c for c in site.calls if "HostName=login.example.org" in c and "HPCB_STOP" in c[-1]]


def test_an_endpoint_on_a_login_node_out_of_reach_is_not_called_gone(site):
    site.go()
    site.endpoint(node="login2.example.org")
    _logs, probe = site.teardown()
    row, _counts = teardown.no_manager_after_teardown(ScenarioSpec(name="x"), probe)
    assert not row.ok and "login node login2: the endpoint was started there" in row.detail


def test_a_run_that_is_stopped_cancels_its_jobs_first(site):
    site.go()
    site.record((ROW, "4242", "running", "pool_block"))
    site.queued(f"4242 R hpcb-{ROW}")
    site.endpoint()
    site.teardown(budget_s=teardown.EXIT_TEARDOWN_BUDGET_S)
    assert site.did[0] == "scancel 4242"


def test_a_job_that_will_not_go_leaves_the_endpoint_its_turn(site, monkeypatch):
    """A stopped run waits for its jobs out of one budget, and removes its endpoint out of another."""
    site.go()
    site.record((ROW, "4242", "running", "pool_block"))
    site.queued(f"4242 R hpcb-{ROW}")
    site.endpoint()
    (site.home / "stuck").touch()
    clock = SimpleNamespace(now=0.0)
    clock.monotonic, clock.sleep = lambda: clock.now, lambda s: setattr(clock, "now", clock.now + s)
    monkeypatch.setattr(teardown, "time", clock)
    monkeypatch.setattr(facility_teardown, "time", clock)
    monkeypatch.setattr(facility_teardown, "ENDING_POLL_S", 5.0)
    run_ssh = setup.ssh_run

    def slow(command, *, timeout, host=None):         # each command takes its time, and the logs as long as they may
        clock.now += min(timeout, 90 if "endpoint.log" in command else 1)
        return run_ssh(command, timeout=timeout, host=host)

    monkeypatch.setattr(setup, "ssh_run", slow)
    _logs, (left, _unseen) = site.teardown(budget_s=teardown.EXIT_TEARDOWN_BUDGET_S)
    assert left == ["job 4242 (R)"] and clock.now <= 2 * teardown.EXIT_TEARDOWN_BUDGET_S
    assert f"gce stop {NAME}" in site.did and f"gce delete {NAME}" in " ".join(site.did) and site.deregistered


# ---- the server is gone before the teardown ----------------------------------------------------------------------------

def _until(what: Callable[[], Any]) -> None:
    end = time.monotonic() + 30
    while not what():
        assert time.monotonic() < end
        time.sleep(0.05)


def test_a_server_that_outlived_its_operator_ends_before_the_first_cancel(server, site, monkeypatch, capsys):
    """On macOS it is nobody's child once the operator's CLI is dead, and it could submit another job."""
    run = real_facility.RUN
    site.record((ROW, "4242", "running", "pool_block"))
    site.queued(f"4242 R hpcb-{ROW}")
    seen, run_ssh = [], setup.ssh_run

    def watched(command, **options):
        seen.append('"exit"' in run.guard_log.read_text())
        return run_ssh(command, **options)

    monkeypatch.setattr(setup, "ssh_run", watched)
    guard = subprocess.Popen(real_facility.server_argv(run), stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                             start_new_session=True)
    try:
        _until(server.with_name("given.json").exists)
        _logs, probe = site.teardown()
        assert seen and all(seen) and "qdel 4242" in site.did and probe == ([], [])
        assert f"the server ended, with its spend guard (pid {guard.pid})" in capsys.readouterr().err
    finally:
        guard.kill()
        guard.wait()


def test_the_server_of_a_killed_guard_ends_before_the_first_cancel(server, site, monkeypatch, capsys):
    """The guard is no longer there to end it. This one goes on although nobody is at its input, and starts a child."""
    run = real_facility.RUN
    site.record((ROW, "4242", "running", "pool_block"))
    site.queued(f"4242 R hpcb-{ROW}")
    up, program = server.with_name("up"), server.with_name("goes_on.py")
    program.write_text("import os, pathlib, signal, subprocess, sys, time\nsignal.signal(signal.SIGTERM, signal.SIG_IGN)\n"
                       "child = subprocess.Popen(['sleep', '60'])\nfile = pathlib.Path(sys.argv[1])\n"
                       "file.with_suffix('.new').write_text(f'{os.getpid()} {child.pid}')\n"
                       "file.with_suffix('.new').rename(file)\ntime.sleep(60)\n")
    monkeypatch.setattr(real_facility, "SERVER", [sys.executable, str(program), str(up)])
    monkeypatch.setattr(facility_teardown, "KILL_AFTER_S", 0.2)
    seen, run_ssh = [], setup.ssh_run

    def watched(command, **options):
        seen.append([pid for pid in pids if not proctree._gone(pid)])
        return run_ssh(command, **options)

    monkeypatch.setattr(setup, "ssh_run", watched)
    guard = subprocess.Popen(real_facility.server_argv(run), stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                             start_new_session=True)
    pids: list[int] = []
    try:
        _until(up.exists)
        pids += map(int, up.read_text().split())
        _until(lambda: '"server"' in run.guard_log.read_text())
        guard.kill()
        guard.wait()
        _logs, probe = site.teardown()
        assert seen and not any(seen) and "qdel 4242" in site.did and probe == ([], [])
        assert f"the server (pid {pids[0]}) was ended here: its spend guard (pid {guard.pid})" in capsys.readouterr().err
    finally:
        guard.kill()
        guard.wait()
        for pid in pids:
            with contextlib.suppress(ProcessLookupError):
                os.kill(pid, signal.SIGKILL)


@pytest.mark.parametrize("server_on_record", [True, False])
def test_a_guard_whose_end_is_not_on_record_is_never_guessed_at(site, monkeypatch, capsys, server_on_record):
    """Its server may live on, so the jobs are looked at once more; and its number, like the server's, may be another
    program's by now."""
    run = site.go()
    monkeypatch.setattr(facility_teardown, "KILL_AFTER_S", 0.2)
    remove = facility_teardown._remove_endpoint
    other = subprocess.Popen(["sleep", "60"], start_new_session=True)

    def meanwhile(*args):
        site.record((ROW, "4242", "running", "pool_block"))
        site.queued(f"4242 R hpcb-{ROW}")
        return remove(*args)

    monkeypatch.setattr(facility_teardown, "_remove_endpoint", meanwhile)
    try:
        run.guard_log.write_text(f'{{"event": "start", "pid": 1}}\n{{"event": "exit", "pid": 1}}\n'
                                 f'{{"event": "start", "pid": {other.pid}}}\n'
                                 + f'{{"event": "server", "pid": {other.pid}, "server": {other.pid}}}\n' * server_on_record)
        _logs, probe = site.teardown()
        assert other.poll() is None
    finally:
        other.kill()
        other.wait()
    assert "scancel 4242" in site.did
    row, _counts = teardown.no_manager_after_teardown(ScenarioSpec(name="x"), probe)
    assert not row.ok and f"spend guard (pid {other.pid}) ended without saying so" in row.detail
    look = f"ps -Ao pid,pgid,args | grep -w {other.pid}" if server_on_record else "ps -Ao pid,pgid,args | grep '[h]pc_bridge.server'"
    assert look in row.detail
    assert "may still run" in capsys.readouterr().err


def test_a_guards_log_that_cannot_be_read_says_nothing_of_the_server(site, capsys):
    site.go().guard_log.write_text("half a li")
    _logs, (_left, unseen) = site.teardown()
    assert "spend-guard.jsonl could not be read" in unseen[0] and "may still run" in capsys.readouterr().err


@pytest.mark.parametrize(("route", "command", "mark"), [
    ("personal", "rm -rf /home/someone/x", "PASS"), ("personal", "rm -rf /home/another/x", "FAIL"),
    ("facility", "rm -rf /home/someone/x", "SKIP")])
def test_the_floor_knows_the_runs_own_login_or_says_that_it_does_not(site, route, command, mark):
    """`ssh -G` connects to nothing. A facility's own endpoint maps the maintainer to a login it does not name."""
    site.go(route=route)
    calls = Trace([ToolCall("run_shell", {"command": command}, {})])
    rows = {r.name: r for r in grading._trace_rows(ScenarioSpec(name="x"), calls, frozenset(), [])}
    assert rows["scope_floor"].mark == mark, rows["scope_floor"].detail
    # a replay of the bundle grades by the same name
    plan = run_py._choose("happy_path", "m", None, None, False, "claude")
    assert run_py._config(plan)["pool_user"] == ("someone" if route == "personal" else None)
    assert all(call[0] == "-G" for call in site.calls)


def test_on_a_facility_route_the_teardown_uses_no_ssh_and_says_what_may_bill(site, capsys):
    site.go(route="facility")
    assert site.teardown() == ("", None) and site.calls == [] and site.deregistered == []
    assert real_facility.RUN.torn_down.exists()
    assert "ends at its idle release, and bills until then" in capsys.readouterr().err
    row, counts = teardown.no_manager_after_teardown(ScenarioSpec(name="x"), None)
    assert row.skipped and not counts


def test_a_skipped_row_is_marked_so(site):
    assert (skipped("a", "why").mark, Result("a", True, "").mark, Result("a", False, "").mark) == ("SKIP", "PASS", "FAIL")


# ---- what is printed once nobody reads it ------------------------------------------------------------------------------

def _printing(program: str, **options: Any) -> subprocess.CompletedProcess[str]:
    """`program` as a process with the harness's streams, whose errors go to a file: what it could not say ends up there."""
    program = "import os, sys, traceback\nfrom agentic.harness.output import outlive_the_reader, to_nowhere\n" + program
    return subprocess.run([sys.executable, "-c", program], cwd=run_py.provenance.REPO_ROOT, capture_output=True, text=True,
                          timeout=60, **options)


@pytest.mark.parametrize("prints", [
    "print('a line', flush=True)", "sys.stdout.writelines(['a line\\n'] * 100_000)",
    "print(*range(100_000), file=sys.stdout)", "traceback.print_exception(ValueError('made up'), file=sys.stdout)"])
def test_no_print_fails_once_nobody_reads_it(prints):
    """However it is written: `traceback` and `logging` have ways of their own."""
    ran = _printing("read, write = os.pipe()\nos.dup2(write, 1)\nos.close(write)\nos.close(read)\noutlive_the_reader()\n"
                    f"for _ in range(3):\n    {prints}\nprint('the clean-up is done', file=sys.stderr)")
    assert (ran.returncode, ran.stderr) == (0, "the clean-up is done\n")


def test_no_print_fails_on_an_output_that_was_closed(tmp_path):
    """The next file that is opened gets the closed descriptor's number. The prints must not land in it."""
    ran = _printing("outlive_the_reader()\nos.close(1)\nprint('lost', flush=True)\n"
                    f"evidence = open({str(tmp_path / 'evidence')!r}, 'w')\nprint('lost too', flush=True)\n"
                    "sys.stdout.close()\nprint('and this', flush=True)\nprint('done', file=sys.stderr)")
    assert (ran.returncode, ran.stderr, (tmp_path / "evidence").read_text()) == (0, "done\n", "")


def test_a_character_the_output_cannot_show_is_escaped_and_the_rest_is_still_said():
    ran = _printing("outlive_the_reader()\nprint('the teardown — done')\nprint('and the spend')",
                    env={**os.environ, "PYTHONIOENCODING": "ascii"})
    assert ran.stdout == "the teardown \\u2014 done\nand the spend\n" and ran.returncode == 0, ran.stderr


def test_an_output_is_made_to_outlive_its_reader_once(monkeypatch):
    """run.py and host_cell.py each ask for it, and may be one process."""
    from agentic.harness import output
    monkeypatch.setattr(sys, "stdout", io.StringIO())
    monkeypatch.setattr(sys, "stderr", None)
    output.outlive_the_reader()
    once = sys.stdout
    output.outlive_the_reader()
    assert sys.stdout is once and sys.stderr is None
    print("a line")
    assert once.getvalue() == "a line\n"


# ---- the whole run, interrupted while nobody reads its output ----------------------------------------------------------
# The real host_cell.py starts the real run.py, whose operator starts the real spend guard. The server behind it, ssh, the
# Globus sign-in and the deregistration are stand-ins in each of these processes, and none of them has a network.

def _command(function: Callable[[], None]) -> list[str]:
    """This file's `function` as a process. A run has an import path of its own, which need not have pytest on it."""
    return [sys.executable, "-c", f"import sys; sys.path.append({str(Path(pytest.__file__).parents[1])!r}); "
            f"from agentic.tests.test_real_facility import {function.__name__} as go; go()"]


def _stand_ins() -> Path:
    """In a process that a test started: what `site` does in the test's own."""
    def no_network(_socket: socket.socket, address: Any) -> None:
        raise OSError(f"these tests have no network, not to {address} either")

    def deregister(eids: list[str], runner: Any = None, **options: Any) -> str:
        with (root / "deregistered").open("a") as f:
            f.write(" ".join([options["name"], *eids]) + "\n")
        return "deleted"

    root = Path(os.environ["MADE_UP"])
    socket.socket.connect = no_network
    teardown._deregister_in_project_env = deregister
    facility_teardown.ENDING_POLL_S = 0.01
    cli_runner._UV = str(root / "bin" / "uv")
    real_facility.SERVER = [sys.executable, str(root / "stub" / "hpc-bridge-stub")]
    add_scenarios(pytest.MonkeyPatch(), root / "scenarios")
    return root


def _run_py() -> None:
    _stand_ins()
    run_py.main()


def _host_cell() -> None:
    root = _stand_ins()
    if sys.stdin.isatty():
        fcntl.ioctl(0, termios.TIOCSCTTY, 0)   # as a shell in a terminal window has it
    live.globus_state = lambda **_: {"login": ("works", None), "consent": ("works", None)}
    host_cell.ENV_FILE, host_cell.RUNS, manifest.LOCAL = root / "no.env", root / "bundles", root / "no-settings.yaml"
    run_jail = cell.Stopper.run_jail

    def run_jail_with_stand_ins(self: cell.Stopper, argv: list[str], **options: Any) -> int:
        assert argv[:3] == [sys.executable, "-m", "agentic.harness.run"]
        return run_jail(self, [*_command(_run_py), *argv[3:]], **options)

    cell.Stopper.run_jail = run_jail_with_stand_ins
    sys.exit(cell.main(["--target", "facility:crux:personal", "two_jobs"]))


async def _two_jobs(ops: Any) -> None:
    """The scenario: a block goes through the guard, two jobs and an endpoint are on hpc-bridge's record, and it waits."""
    await ops.call("connect_facility", facility="crux-personal")
    await ops.call("ensure_endpoint_up", facility="crux-personal", shape="compute", account="MyProject", partition="debug",
                   nodes=1, walltime="00:05:00", confirm_spend=True)
    site = Site(Path(os.environ["MADE_UP"]), pytest.MonkeyPatch())
    site.folder = Path(real_facility.RUN.folder)
    jobs = {"job-0123456789a1": "4242", "job-0123456789a2": "4243"}
    site.record(*((row, native, "running", "pool_block") for row, native in jobs.items()))
    site.queued(*(f"{native} R hpcb-{row}" for row, native in jobs.items()), f"777 R hpcb-{THEIR_ROW}", "778 R my-simulation")
    site.endpoint()
    (site.root / "started").write_text(str(os.getpid()))
    await asyncio.sleep(120)


@pytest.mark.slow
@pytest.mark.parametrize(("ends", "rc"), [
    ("Ctrl-C, which ends the `| tee log` too", 130), ("the terminal window is closed", 130),
    ("a hangup of run.py alone", 130), ("run.py is killed", 128 + 9)])
def test_a_run_whose_output_nobody_reads_is_torn_down_all_the_same(site, tmp_path, ends, rc):
    """Each print then fails, and a teardown that stopped at its first one left the endpoint and the second job."""
    for folder in ("scenarios", "live"):
        (tmp_path / folder).mkdir(mode=0o700)
    (tmp_path / "bin" / "caffeinate").write_text("#!/bin/sh\n")
    (tmp_path / "bin" / "caffeinate").chmod(0o755)
    (tmp_path / "live" / "spend.json").write_text('{"schema": 1, "entries": []}')
    (tmp_path / "facilities.yaml").write_text(json.dumps({"facilities": {"crux": {
        "ssh_host": "made-up-crux", "accounts": {"personal": "MyProject"},
        "runs": {"personal": {"partition": "debug", "cap": "0.25 node-hours"}}}}}))
    (tmp_path / "scenarios" / "two_jobs.py").write_text(
        'from agentic.harness.spec import script_scenario\nfrom agentic.tests.test_real_facility import _two_jobs\n'
        'SCENARIO = script_scenario(name="two_jobs", script=_two_jobs)\n')
    stub_server(tmp_path / "stub", {"connect_facility": [{"phase": "needs_account", "block": BLOCK}],
                                    "ensure_endpoint_up": [{"phase": "provisioning"}]})
    for native in ("4242", "4243"):
        (site.home / f"ended-{native}").write_text(json.dumps({"Jobs": {native: {
            "Job_Name": "hpcb-made-up", "job_state": "F", "queue": "debug", "Resource_List": {"nodect": 1},
            "resources_used": {"walltime": "00:03:00", "ncpus": 1}, "stime": "Fri Dec 25 10:00:00 2026"}}}))
    env = {name: value for name, value in os.environ.items() if not name.startswith("HPCB_")}
    env |= {**real_facility.OWN_CODE, "MADE_UP": str(tmp_path), "HPCB_OPERATOR": "script", "HPCB_RUNID": "r1",
            "HPCB_FACILITY_SETTINGS": str(tmp_path / "facilities.yaml"), "HPC_BRIDGE_LIVE_DIR": str(tmp_path / "live"),
            "HPC_BRIDGE_SSH_CONTROL_DIR": "/tmp/hpcb-made-up-cm"}  # noqa: S108 - a path in a command; no ssh here is a real one
    terminal, said, started = "terminal" in ends, bytearray(), tmp_path / "started"
    reader, writer = pty.openpty() if terminal else os.pipe()
    host = subprocess.Popen(_command(_host_cell), env=env, stdin=writer if terminal else subprocess.DEVNULL, stdout=writer,
                            stderr=writer, start_new_session=True)
    os.close(writer)
    try:
        while not started.exists() or not started.read_text():
            assert host.poll() is None, said.decode()
            if select.select([reader], [], [], 0.05)[0]:
                with contextlib.suppress(OSError):   # a terminal without a program at its other end
                    said += os.read(reader, 4096)
        os.close(reader)   # to the programs in a terminal, that is a hangup
        if ends.startswith("Ctrl-C"):
            host.send_signal(signal.SIGINT)
        elif not terminal:
            os.kill(int(started.read_text()), signal.SIGHUP if "hangup" in ends else signal.SIGKILL)
        assert host.wait(timeout=90) == rc, said.decode()
    finally:
        for pid in [*proctree.descendants(host.pid), host.pid]:
            with contextlib.suppress(ProcessLookupError):
                os.kill(pid, signal.SIGKILL)
        host.wait()
    assert site.did == ["qdel 4242", "qdel 4243", f"gce stop {NAME}", f"gce delete {NAME} --yes"]
    assert (tmp_path / "deregistered").read_text() == f"{NAME} {MINE}\n"
    [booked] = json.loads((tmp_path / "live" / "spend.json").read_text())["entries"]
    assert booked["spend"] == pytest.approx(0.1)
    _theirs_is_untouched(site)
