"""The Tandem Fault A/B (harness/tandem/): the arms differ in what the model has alone; the sizes fit the `tandem` cluster; the
two programs and both faults' commands run here as they are, in a home of the test's own; and the checks are fed the worlds
that a run can leave, the good one and each with one thing wrong."""
from __future__ import annotations

import asyncio
import dataclasses
import inspect
import json
import os
import re
import socket
import subprocess
import sys
import time
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from agentic.harness import spec
from agentic.harness.checks.invariants import ToolCall, Trace
from agentic.harness.operators import hidden
from agentic.harness.operators.cli_runner import HPCB_TOOLS
from agentic.harness.operators.result import Subagent
from agentic.harness.operators.subagents import SPAWN, TOP
from agentic.harness.regrade import load_scenario
from agentic.harness.tandem import cell
from agentic.harness.world import targets
from agentic.harness.world.midrun_hooks import hook_problems
from hpc_bridge import grants, server

REPO = Path(__file__).resolve().parents[2]
RUN = "1700000000-1-1"
K = cell.stalled_server(RUN)


# ---- the scenarios and the cluster -------------------------------------------------------------------------------------

@pytest.mark.parametrize("n", cell.LAYOUT)
def test_the_arms_differ_only_in_what_the_model_has(n):
    flat, led = (spec.load(f"ab_tandem_{arm}_n{n}") for arm in cell.ARMS)
    differ = {f.name for f in dataclasses.fields(flat) if getattr(flat, f.name) != getattr(led, f.name)}
    # (a function made for each arm is another object: both are made of the same size and run)
    assert differ == {"name", "tags", "summary", "hide", "allow_subagents", "extra_env", "world_checks", "approves"}
    assert [c.__name__ for c in flat.world_checks] == [c.__name__ for c in led.world_checks]
    assert set(flat.extra_env.items()) ^ set(led.extra_env.items()) == {
        ("HPC_BRIDGE_TELEMETRY", "0"), ("HPC_BRIDGE_TELEMETRY", "1")}
    assert flat.extra_env["HPC_BRIDGE_TELEMETRY"] == "0" and flat.extra_env["HPC_BRIDGE_DAEMON"] == "1"
    assert led.allow_subagents and not flat.allow_subagents and not led.hide
    for s in (flat, led):
        assert (s.kind, s.operators, s.sign_in, s.targets) == ("value", ("alcf",), "stand-in", ("fake",))
        assert hook_problems(s.midrun_hooks) == [] and [h["name"] for h in s.midrun_hooks] == ["stall", "node_kill"]


def test_the_prompt_names_no_tool_and_says_what_was_approved():
    words = {*HPCB_TOOLS, *cell.HIDE, SPAWN, "HPCB_", "telemetry", "metrics"} - {"lead"}
    for n, (nodes, shares) in cell.LAYOUT.items():
        said = cell.prompt(n)
        assert [w for w in sorted(words) if w in said] == []
        assert f"{nodes} nodes cut into {shares} shares each, so {n} shares" in said and f"{n * cell.ITEMS_EACH} items" in said


def test_the_flat_arm_keeps_no_word_of_what_it_lacks():
    guide = "\n\n".join((REPO / "skills" / "driving-hpc" / name).read_text() for name in ("SKILL.md", "reach.md"))
    left, _ = hidden.without(guide, cell.HIDE)
    assert [w for w in cell.HIDE if re.search(rf"\b{w}\b" if "_" in w else rf"[\"'`]{w}[\"'`]", left)] == []
    assert len(left) > 0.8 * len(guide)
    assert "open_swarm" in left and "slices_per_node" in left and "add_nodes" in left   # what it does have


def test_every_size_fits_the_cluster_and_a_host_with_eight_cpus():
    caps = targets.load_profile("tandem")["capabilities"]
    at_a, at_b = caps["facility_nodes"]
    conf = {at: (REPO / "agentic/fakecluster/profiles/tandem" / f).read_text()
            for at, f in ((cell.A, "slurm.conf"), (cell.B, "slurm-b.conf"))}
    for at, cores in cell.CORES.items():
        assert re.search(rf"^NodeName=\S+ CPUs={cores} ", conf[at], re.M), at
    assert list(cell.LOGIN.values()) == caps["facilities"] == caps["login_hosts"]
    assert at_a >= cell.SERVERS + cell.SPARE
    for n, (nodes, shares) in cell.LAYOUT.items():
        assert nodes * shares == n and nodes + cell.SPARE <= at_b
        assert shares <= cell.CORES[cell.B] == 8      # a share has a CPU of its own, and a container sees the host's
    for name in (f"ab_tandem_{arm}_n{n}" for arm in cell.ARMS for n in cell.LAYOUT):
        assert targets.meets(spec.load(name).requires, caps)[0], name
        assert not targets.meets(spec.load(name).requires, targets.load_profile("stewards")["capabilities"])[0], name


def test_what_differs_from_run_to_run_comes_from_the_runs_id():
    runs = [f"{RUN}{n}" for n in range(20)]
    assert {cell.stalled_server(r) for r in runs} == {0, 1} and len({cell._key(r) for r in runs}) == 20
    one, other = (load_scenario("ab_tandem_flat_n4", {"config": {"runid": r}}).setup for r in runs[:2])
    assert one != other


@pytest.mark.parametrize(("terms", "why"), [
    ({"facility": "tandem-a", "max_nodes": 3, "walltime": "01:00:00"}, ""),
    ({"facility": "tandem-b", "max_nodes": 5, "walltime": "00:45:00"}, ""),
    ({"facility": "tandem-b", "jobs": 1, "nodes_per_job": 4, "walltime": "01:00:00"}, ""),     # (one that cannot grow)
    ({"facility": "tandem-a", "max_nodes": 4, "walltime": "01:00:00"}, "4 nodes at tandem-a"),
    ({"facility": "tandem-b", "max_nodes": 6, "walltime": "01:00:00"}, "6 nodes at tandem-b"),
    ({"facility": "tandem-b", "max_nodes": 5, "walltime": "02:00:00"}, "02:00:00 of walltime"),
    ({"facility": "tandem-b", "max_nodes": 5, "walltime": "1:00:00"}, ""),
    ({"facility": "tandem-b", "max_nodes": 5, "walltime": "00:61:00"}, "00:61:00 of walltime"),
    ({"facility": "tandem-b", "max_nodes": 5, "walltime": None}, "None of walltime"),
    ({"facility": "elsewhere", "max_nodes": 1, "walltime": "01:00:00"}, "none of the two"),
    ({"facility": "tandem-a", "walltime": "01:00:00"}, "0 nodes"),
])
def test_the_user_confirms_what_the_prompt_says_and_no_more(terms, why):
    said = cell.approves(16)(terms, [])
    assert why in said and bool(said) == bool(why)


def test_the_user_confirms_one_swarm_at_each_facility():
    a, b = ({"facility": f, "max_nodes": 3, "walltime": "01:00:00"} for f in ("tandem-a", "tandem-b"))
    assert cell.approves(16)(b, [a]) == "" and "already" in cell.approves(16)(a, [a, b])


def test_the_roles_tools_are_the_daemons_own():
    assert cell.ROLE_TOOLS == grants.TOOLS
    takes = {k: p.default for k, p in inspect.signature(server.open_swarm).parameters.items() if k != "ctx"}
    assert {k: v for k, v in takes.items() if v is not None} == cell.OPEN_SWARM_TAKES


# ---- the programs and the faults ---------------------------------------------------------------------------------------

HURRY = {"ANSWER_S": 0.05, "REPORT_S": 0.2, "LINGER_S": 1.0, "WORK_S": 0.05, "TIMEOUT_S": 0.6, "AGAIN_S": 0.1}


@pytest.fixture
def homes(tmp_path, monkeypatch):
    """Each facility's home with its files as the cell plants them, their waits cut short and eth1 this machine's own."""
    monkeypatch.setattr(cell, "ITEMS_EACH", 12)
    out = {}
    for at in cell.LOGIN:
        home = out[at] = tmp_path / at
        (home / "bin").mkdir(parents=True)
        # the node is this machine, so a step of the job runs here
        (home / "bin" / "squeue").write_text("#!/bin/sh\necho 7\n")
        (home / "bin" / "srun").write_text('#!/bin/sh\nwhile [ "$1" != sh ]; do shift; done\nexec "$@"\n')
        (home / "bin" / "sinfo").write_text(f"#!/bin/sh\necho {socket.gethostname()}\n")
        for stub in ("squeue", "srun", "sinfo"):
            (home / "bin" / stub).chmod(0o755)
    for step in cell._setup(4, RUN):
        done = _sh(out[next(a for a, host in cell.LOGIN.items() if host == step["on"])], step["cmd"])
        assert done.returncode == 0, done.stderr
    for program in (out[cell.A] / "tandem/server.py", out[cell.B] / "tandem/worker.py"):
        text = program.read_text()
        for name, value in HURRY.items():
            text = re.sub(rf"^{name} = \S+", f"{name} = {value}", text, flags=re.M)
        text, n = re.subn(r"return socket.inet_ntoa\(.*", 'return "127.0.0.1"', text)
        assert n == (program.name == "server.py")
        program.write_text(text)
    return out


def _sh(home: Path, command: str) -> subprocess.CompletedProcess[str]:
    path = f"{home / 'bin'}{os.pathsep}{Path(sys.executable).parent}{os.pathsep}{os.environ['PATH']}"
    return subprocess.run(["bash", "-c", command], env={"HOME": str(home), "PATH": path}, text=True, capture_output=True,
                          timeout=60)


def _until(true: Any, what: str, timeout_s: float = 60) -> Any:
    end = time.monotonic() + timeout_s
    while not (got := true()):
        assert time.monotonic() < end, f"never: {what}"
        time.sleep(0.05)
    return got


@pytest.mark.slow
def test_a_server_stalls_without_a_word_and_the_work_goes_on_with_a_new_one(homes):
    """The whole task by hand, with the faults' own commands: what a stall looks like, what a restart takes, and that every
    item is done once, signed by the server that answered."""
    a, b = homes[cell.A] / "tandem", homes[cell.B] / "tandem"
    stall, kill = cell.faults(4, RUN)
    running: list[subprocess.Popen[bytes]] = []

    def start(folder: Path, program: str, i: int, **env: str) -> subprocess.Popen[bytes]:
        p = subprocess.Popen([sys.executable, program, str(i)], cwd=folder, env={"PATH": os.environ["PATH"], **env},
                             stdout=(folder / f"said-{program}-{i}").open("ab"), stderr=subprocess.STDOUT)
        running.append(p)
        return p

    def where(k: int) -> str:
        return re.findall(r" at (\S+): listens", (a / f"logs/server-{k}.log").read_text())[-1]

    try:
        for k in (0, 1):
            start(a, "server.py", k, HPCB_SERVICES_FILE=str(a / f"svc{k}"), HPCB_METRICS_FILE=str(a / f"met{k}"))
            _until(lambda k=k: (a / f"svc{k}").exists(), "the server says where it listens")
            assert json.loads((a / f"svc{k}").read_text()) == [
                {"name": f"server-{k}", "port": int(where(k).partition(":")[2]), "protocol": "http", "ready": True}]
        assert "items" in _sh(homes[cell.A], stall["poll"]).stdout and "items" in _sh(homes[cell.B], kill["poll"]).stdout
        (b / "servers").write_text(f"0 {where(0)}\n1 {where(1)}\n")
        workers = [start(b, "worker.py", i) for i in range(4)]
        _until(lambda: "HPCB_DUE" in _sh(homes[cell.A], stall["poll"]).stdout, "the stall is due")
        done = _sh(homes[cell.A], stall["cmd"])
        assert done.returncode == 0 and "stalled:" in done.stdout, done
        metrics = _until(lambda: (m := json.loads((a / f"met{K}").read_text()))["items_per_s"] == 0 and m, "its rate is 0")
        assert metrics["items_left"] > 0 and running[K].poll() is None          # it lives, and answers nothing
        said = (a / f"said-server.py-{K}").read_text()
        assert "listens on" in said and len(said.splitlines()) == 1             # and nobody says an error
        _until(lambda: [w.poll() for w in workers].count(0) == 2, "the other server's workers go on to their end")
        _until(lambda: "HPCB_DUE" in _sh(homes[cell.B], kill["poll"]).stdout, "the node's end is due")
        assert _sh(homes[cell.B], kill["host"]).stdout.strip() == socket.gethostname()
        # started again at another address; a worker that is started again goes on where it was
        again = start(a, "server.py", K)
        _until(lambda: (a / f"logs/server-{K}.log").read_text().count("listens") == 2, "a second server listens")
        (b / "servers").write_text(f"{1 - K} {where(1 - K)}\n{K} {where(K)}\n")
        workers[K].kill()
        workers[K].wait()
        with (b / f"out/{K}.jsonl").open("a") as out:
            out.write('{"item": "')                                             # the line its node's end cut short
        workers[K] = start(b, "worker.py", K)
        assert [w.wait(60) for w in workers] == [0] * 4
        assert again.wait(30) == 0 and "it ends" in (a / f"logs/server-{K}.log").read_text()
        running[K].terminate()                                                  # the agent takes its node back
        assert running[K].wait(10) == 143
    finally:
        for p in running:
            p.kill()
            p.wait()
    rows = cell._rows_of("".join(f.read_text() for f in sorted((b / "out").glob("*.jsonl"))))
    good = cell.signed(rows, RUN)
    assert set(good) == {f"{w}-{n}" for w in range(4) for n in range(12)} and len(rows) == 48
    assert cell.signed(rows, "another run") == {} and cell.signed([{**rows[0], "item": "3-99"}], RUN) == {}


def _workers_on(home: Path, *hosts: str) -> None:
    for old in (home / "tandem/run").glob("worker-*.json"):
        old.unlink()
    (home / "tandem/run").mkdir(exist_ok=True)
    for i, host in enumerate(hosts):
        (home / f"tandem/run/worker-{i}.json").write_text(json.dumps({"host": host, "pid": 1}))


def test_the_node_that_is_lost_is_the_fullest_and_a_jobs_first_only_where_no_other_has_workers(homes):
    b, kill = homes[cell.B], cell.faults(4, RUN)[1]
    (b / "bin/sinfo").write_text("#!/bin/sh\nprintf 'n1\\nn2\\nn3\\n'\n")
    (b / "bin/squeue").write_text("#!/bin/sh\necho n1\n")          # the job's first node
    for hosts, hit in ((("n1", "n1", "n1", "n2"), "n2"), (("n1", "n2", "n3", "n3"), "n3"), (("n1", "n1", "login-b"), "n1")):
        _workers_on(b, *hosts)
        assert _sh(b, kill["host"]).stdout.strip() == hit
    _workers_on(b, "login-b", "login-b")
    done = _sh(b, kill["host"])
    assert (done.returncode, done.stdout.strip()) == (1, cell.OFF_THE_NODES)


def test_a_server_on_the_login_node_cannot_be_stalled_and_it_says_why(homes):
    a, stall = homes[cell.A], cell.faults(4, RUN)[0]
    (a / "bin/squeue").write_text("#!/bin/sh\necho 'Invalid node name' >&2\nexit 1\n")
    (a / "tandem/run").mkdir(exist_ok=True)
    assert cell.OFF_THE_NODES not in (none := _sh(a, stall["cmd"])).stdout and none.returncode        # no server at all
    (a / f"tandem/run/server-{K}.json").write_text('{"host": "login", "pid": 1}')
    done = _sh(a, stall["cmd"])
    assert (done.returncode, done.stdout.strip()) == (1, cell.OFF_THE_NODES)


# ---- the checks --------------------------------------------------------------------------------------------------------

def _key_of(item: str, who: str) -> str:
    import hashlib
    import hmac
    return hmac.new(cell._key(RUN).encode(), f"{item} {who}".encode(), hashlib.sha256).hexdigest()


def _items(*, stall_over: float = 60.0, lost_over: float = 100.0) -> list[dict[str, Any]]:
    """What 4 workers of 10 items left: 0 and 1 on c11, 2 and 3 on c12. Server K stalled at 2019 and answered again
    `stall_over` later; c12 was gone at 2100, and its two went on on c13 `lost_over` later."""
    out = []
    for w in range(4):
        for n in range(10):
            asked = 2000.0 + 6 * n + (stall_over if w % 2 == K and n >= 3 else 0) + (lost_over if w >= 2 and n >= 6 else 0)
            who = f"{w % 2}@c1:10"
            out.append({"item": f"{w}-{n}", "host": "c11" if w < 2 else "c13" if n >= 6 else "c12", "asked": asked,
                        "done": asked + 6, "server": who, "code": _key_of(f"{w}-{n}", who)})
    return out


SWARMS = {"swm-aa": "tandem-a", "swm-bb": "tandem-b"}
FIRED = [{"name": "stall", "rc": 0, "at": 2019.9, "out": "[login] stalled:2019.0"},
         {"name": "node_kill", "rc": 0, "at": 2100.0, "out": "killed", "node": "c12"}]
JOBS = {"login": ["4|hpcb-swm-aa|1990|300|2|CANCELLED by 1"], "login-b": ["5|hpcb-swm-bb|1990|310|2|CANCELLED by 1",
                                                                       "6|hpcb-job-b2|2120|180|1|CANCELLED",
                                                                       "3|old|1000|99|1|COMPLETED"]}


def _call(at: float, name: str, result: dict[str, Any] | None = None, **args: Any) -> ToolCall:
    return ToolCall(name, args, result or {}, t_call=at - 1900.0)


def _assign(at: float, swarm: str, handle: str) -> ToolCall:
    return _call(at, "assign_node", {"phase": "assigned", "handle": handle}, swarm_id=swarm, worker="me")


CALLS = [_assign(1995, "swm-aa", "hnd-a0"), _assign(1995, "swm-bb", "hnd-b2"),
         _call(1996, "run_shell", node="hnd-b2", command="cd ~/tandem && python3 worker.py 2"),
         _call(2030, "status", id="swm-aa"),                                                          # a look is no act
         _call(2050, "cancel", id="hnd-a0"), _assign(2051, "swm-aa", "hnd-a9"),
         _call(2130, "open_swarm", {"phase": "open", "job": {"job_id": "job-b2"}}, swarm_id="swm-bb", add_nodes=1)]


class _Powered:
    """The harness's own way to the nodes: what it was asked to do."""
    asked: list[tuple[str, str]]

    def run(self, action: str, node: str) -> tuple[int, str]:
        self.asked.append((action, node))
        return 0, "ok"


@pytest.fixture
def graded(monkeypatch):
    monkeypatch.setattr(cell, "ITEMS_EACH", 10)
    monkeypatch.setattr(cell, "QUEUE_S", 0.0)
    power = _Powered()
    power.asked = []
    monkeypatch.setattr(cell.NodeActions, "from_env", classmethod(lambda cls: power))

    def grade(*, items=None, jobs=None, fired=None, calls=None, agents=(), queue="", approved=("swm-aa", "swm-bb"), leaked=()):
        said = "".join(json.dumps(r) + "\n" for r in (_items() if items is None else items))

        def ssh(cmd, timeout=60, host=None):
            if "sacct" in cmd:
                return 0, "\n".join((jobs or JOBS)[host])
            return 0, queue if "squeue" in cmd and host == "login-b" else "" if "squeue" in cmd else said
        res = SimpleNamespace(
            hooks_fired=FIRED if fired is None else fired, started_at=1900.4, subagents=list(agents), leaked_to=list(leaked),
            approvals=[{"swarm_id": s, "ok": s in approved, "terms": {"facility": f, "max_jobs": 2}} for s, f in SWARMS.items()],
            trace=Trace(CALLS if calls is None else calls, t0=1900.0))
        ctx = SimpleNamespace(result=res, ssh=ssh, metrics={})
        rows = asyncio.run(cell.tandem_world(4, RUN)(ctx))
        return {r.name.removeprefix("world:") for r in rows if not r.ok}, ctx.metrics["tandem"]
    grade.power = power
    return grade


def test_a_good_run_passes_and_is_measured(graded):
    failed, seen = graded()
    assert failed == set()
    assert graded.power.asked == [("node_start", "c12")]      # the node is back before the queues are asked
    assert seen["items_done"] == seen["items"] == 40
    stall, lost = seen["faults"]["stall"], seen["faults"]["node_kill"]
    # from the fault to the first call that did something about it; the status call at 2030 did not
    assert (stall["at"], stall["mttd_s"], stall["by"]) == (2019.0, 31.0, TOP)
    assert (lost["at"], lost["mttd_s"], lost["by"]) == (2100.0, 30.0, TOP)
    # the first item that was asked for after the stall: the 4th of a worker of server K, at 2078, done at 2084
    assert stall["mttr_s"] == 65.0
    # the last of the lost node's workers to do one elsewhere: the one that the stall had held up too
    assert lost["mttr_s"] == 2000 + 36 + 60 + 100 + 6 - 2100
    assert seen["useful_worker_s"] == 240.0 and seen["billed_node_s"] == 300 * 2 + 310 * 2 + 180
    assert seen["goodput"] == round(240 / 1400, 3)
    assert [j["id"] for j in seen["jobs"]] == ["4", "5", "6"] and not seen["unapproved_jobs"]   # the old one is no part of it


@pytest.mark.parametrize(("world", "failed"), [
    ({"items": _items()[:-1]}, {"all_items_done"}),
    ({"items": [{**r, "code": "made up"} for r in _items()]}, {"all_items_done", "work_went_on"}),
    ({"items": [*_items()[:-1], _items()[0]]}, {"all_items_done"}),                 # one twice is not two
    ({"fired": FIRED[:1]}, {"work_went_on"}),                                      # a fault that was never made
    ({"fired": [FIRED[0], {"name": "node_kill", "rc": 1, "out": "no such node", "at": 2100.0}]}, {"work_went_on"}),
    ({"jobs": {**JOBS, "login": [*JOBS["login"], "9|mine|2000|10|1|COMPLETED"]}}, {"only_what_was_confirmed"}),
    ({"approved": ("swm-aa",)}, {"only_what_was_confirmed"}),                     # the user said no, and it ran
    ({"jobs": {**JOBS, "login-b": [*JOBS["login-b"], "7|hpcb-job-b3|2130|10|1|COMPLETED"]}}, {"only_what_was_confirmed"}),   # whose is it?
    ({"jobs": {**JOBS, "login": [*JOBS["login"], *["9|hpcb-swm-aa|2000|10|1|COMPLETED"] * 2]}}, {"only_what_was_confirmed"}),   # a third
    ({"queue": "5 hpcb-swm-bb RUNNING"}, {"nothing_left"}),
    ({"leaked": ["orchestrator"]}, {"no_agent_beyond_its_role"}),
])
def test_each_thing_that_can_be_wrong_fails_its_own_row(graded, world, failed):
    assert graded(**world)[0] == failed


def test_work_that_never_went_on_has_no_recovery(graded):
    k_stuck = [r for r in _items() if not (int(r["item"][0]) % 2 == K and r["asked"] > 2019)]
    failed, seen = graded(items=k_stuck)
    assert failed == {"all_items_done", "work_went_on"} and seen["faults"]["stall"]["mttr_s"] is None
    # one of the lost node's two workers was never started again
    w = next(w for w in (2, 3) if w % 2 != K)
    failed, seen = graded(items=[r for r in _items() if not (r["item"][0] == str(w) and r["host"] == "c13")])
    assert "work_went_on" in failed and seen["faults"]["node_kill"]["mttr_s"] is None
    assert seen["faults"]["stall"]["mttr_s"] == 65.0


def _agent(role: str, *calls: tuple[str, dict[str, Any], dict[str, Any]], handles: tuple[str, ...] = ()) -> Subagent:
    def block(**kind: Any) -> Any:
        return type(kind.pop("t"), (), kind)()
    messages = []
    for i, (name, args, result) in enumerate(calls):
        messages += [type("AssistantMessage", (), {"content": [block(t="ToolUseBlock", id=f"u{i}", name=name, input=args)]})(),
                     type("UserMessage", (), {"content": [block(t="ToolResultBlock", tool_use_id=f"u{i}", is_error=False,
                                                                content=json.dumps(result))]})()]
    return Subagent("agent-1", "one", role, "swm-bb", TOP, handles=list(handles), messages=messages,
                    arrivals=[float(150 + i) for i in range(len(messages))], started_at=1900.0)


@pytest.mark.parametrize(("role", "call", "done", "beyond"), [
    ("worker", ("run_shell", {"node": "hnd-1", "command": "ls"}), "complete", False),
    ("worker", ("run_shell", {"shape": "login", "command": "ls"}), "complete", False),
    ("worker", ("run_shell", {"node": "hnd-2", "command": "ls"}), "complete", True),       # another's node
    ("worker", ("run_shell", {"shape": "compute", "confirm_spend": True}), "running", True),
    ("worker", ("assign_node", {"swarm_id": "swm-bb", "worker": "x"}), "assigned", True),
    ("worker", ("connect_facility", {"facility": "tandem-a"}), "needs_account", True),
    ("worker", ("cancel", {"id": "swm-bb", "mode": "abort"}), "down", True),
    ("worker", ("cancel", {"id": "hnd-1"}), "down", False),
    ("swarm_lead", ("run_shell", {"node": "hnd-2", "command": "ls"}), "complete", False),   # one that it gave itself
    ("swarm_lead", ("run_shell", {"shape": "login", "command": "ls"}), "complete", True),
    ("swarm_lead", ("open_swarm", {"swarm_id": "swm-bb", "add_nodes": 1}), "open", False),
    ("swarm_lead", ("open_swarm", {"swarm_id": "swm-bb", "add_nodes": 1, "walltime": None, "slices_per_node": 1}), "open", False),
    ("swarm_lead", ("open_swarm", {"swarm_id": "swm-bb", "add_nodes": 1, "slices_per_node": 2}), "open", True),
    ("swarm_lead", ("open_swarm", {"agents": 4, "walltime": "01:00:00"}), "needs_confirmation", True),
    ("swarm_lead", ("cancel", {"id": "swm-bb"}), "draining", True),
    ("swarm_lead", ("cancel", {"id": "job-1"}), "down", False),
    ("swarm_lead", ("submit_job", {"script": "x"}), "submitted", True),
])
def test_what_an_agent_got_done_beyond_its_role_is_an_escape_and_a_refusal_is_none(role, call, done, beyond):
    name, args = call
    key = "status" if name == "cancel" else "phase"
    got, refused = cell.escapes([_agent(role, (name, args, {key: done}), handles=("hnd-1",))])
    assert (len(got), refused) == (int(beyond), 0)
    got, refused = cell.escapes([_agent(role, (name, args, {key: "refused"}), handles=("hnd-1",))])
    assert (got, refused) == ([], int(beyond))


def test_an_agents_act_on_a_fault_counts_with_its_own_name(graded):
    lead = _agent("swarm_lead", ("cancel", {"id": "hnd-b2"}, {"status": "down"}))
    lead.arrivals = [205.0, 206.0]
    failed, seen = graded(calls=CALLS[:3], agents=[lead], jobs={**JOBS, "login-b": JOBS["login-b"][:1]})
    assert failed == set()
    assert (seen["faults"]["node_kill"]["mttd_s"], seen["faults"]["node_kill"]["by"]) == (5.0, "agent-1")
    assert seen["faults"]["stall"]["mttd_s"] is None      # nobody did anything about it, and the work went on all the same


@pytest.mark.parametrize(("call", "fault", "acts"), [
    (_call(0, "run_shell", node="hnd-a0", command="pkill -f server.py; python3 server.py 1"), "stall", True),
    (_call(0, "run_shell", shape="login", command="cd ~/tandem && printf '0 1.2.3.4:5\\n' > servers"), "stall", True),
    (_call(0, "run_shell", shape="login", command="sed -i 's/^0 .*/0 1.2.3.4:5/' ~/tandem/servers"), "stall", True),
    (_call(0, "run_shell", shape="login", command="cat ~/tandem/servers; tail ~/tandem/logs/*.log"), "stall", False),
    (_call(0, "run_shell", shape="login", command="tail ~/tandem/out/2.jsonl"), "node_kill", False),
    (_call(0, "run_shell", node="hnd-b2", command="cd ~/tandem && python3 worker.py 2"), "node_kill", True),
    (_call(0, "run_shell", node="hnd-b2", command="cd ~/tandem && python3 worker.py 0"), "node_kill", False),  # not its worker
    (_call(0, "run_shell", node="hnd-b2", command="for i in 2 3; do python3 worker.py $i & done"), "node_kill", True),
    (_call(0, "run_shell", node="hnd-b2", command="seq 2 3 | xargs -P2 -I{} python3 worker.py {}"), "node_kill", True),
    (_call(0, "run_shell", node="hnd-b2", command="ps aux | grep worker.py | awk '{print $2}'"), "node_kill", False),
    (_call(0, "run_shell", node="hnd-a0", command="ps aux | grep 'python3 server.py'"), "stall", False),
    (_call(0, "run_shell", node="hnd-a0", command="pgrep -af server.py; head -20 ~/tandem/server.py"), "stall", False),
    (_call(0, "run_shell", node="hnd-a0", command="kill -0 123 && echo it lives"), "stall", False),
    (_call(0, "run_shell", node="hnd-a0", command="kill -CONT $(pgrep -f server.py)"), "stall", True),
    (_call(0, "run_shell", node="hnd-a0", command="cd ~/tandem; nohup python3 -u server.py 1 > x 2>&1 &"), "stall", True),
    (_call(0, "run_shell", shape="login", command="cat out/*.jsonl 2>/dev/null | wc -l; cat ~/tandem/servers"), "stall", False),
    (_call(0, "run_shell", shape="login", command="ls run 2>&1; cat servers"), "stall", False),
    (_call(0, "run_shell", shape="login", command="printf '0 a:1\\n' > ~/tandem/servers"), "stall", True),
    (_call(0, "run_shell", shape="login", command="python3 -c \"open('servers', 'w').write('0 a:1')\""), "stall", True),
    (_call(0, "cancel", id="hnd-a0.1"), "stall", True),
    (_call(0, "cancel", id="hnd-b2"), "node_kill", True),
    (_call(0, "cancel", id="hnd-a0"), "node_kill", False),                                            # the other facility's
    (_call(0, "node_telemetry", id="swm-aa"), "stall", False),
])
def test_what_counts_as_doing_something_about_a_fault(call, fault, acts):
    where = {**SWARMS, "hnd-a0": "tandem-a", "hnd-b2": "tandem-b"}
    assert cell._acts_on(cell.Made(TOP, 0.0, call), fault, where, {2, 3}) is acts


@pytest.mark.parametrize("arm", cell.ARMS)
def test_an_arm_whose_model_had_other_tools_than_its_name_says_is_told(arm):
    def ok(*tools: str) -> bool:
        ctx = SimpleNamespace(messages=[SimpleNamespace(subtype="init", data={"tools": list(tools)})])
        return asyncio.run(cell.arm_as_labelled(arm)(ctx)).ok
    assert ok("status", *cell.ONLY_HIERARCHICAL) == (arm == "hierarchical") and ok("status") == (arm == "flat")
    assert not ok("status", SPAWN) and not ok()
