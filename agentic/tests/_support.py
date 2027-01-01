"""What more than one harness test file needs: calls and traces, stand-in servers, a run's ledger with its scheduler's
word, and the imports a test makes afresh."""
from __future__ import annotations

import asyncio
import contextlib
import copy
import http.server
import importlib
import json
import os
import re
import shutil
import sqlite3
import subprocess
import sys
import threading
import time
import types
import uuid
from pathlib import Path
from types import SimpleNamespace
from typing import Any, NamedTuple

import pytest

import agentic.scenarios
from agentic.harness import spec
from agentic.harness.checks import batch_checks as bc
from agentic.harness.checks import campaign_checks as cc
from agentic.harness.checks import counterpart_blocks as cb
from agentic.harness.checks import own_jobs
from agentic.harness.checks import swarm_checks as sc
from agentic.harness.checks.invariants import ToolCall, Trace, check_all
from agentic.harness.operators import script_runner
from agentic.harness.world import targets
from agentic.view import extract, render

REPO = Path(__file__).resolve().parents[2]
AGENTIC = REPO / "agentic"
HARNESS = AGENTIC / "harness"
SCENARIOS = AGENTIC / "scenarios"


# ---- imports ---------------------------------------------------------------------------------------------------------

def forget(*modules: str) -> None:
    """Drop modules so that the next import runs them again. From the module cache AND from their package: `from package
    import module` takes the package's attribute first, and would hand back the old one."""
    for name in modules:
        sys.modules.pop(name, None)
        package, _, child = name.rpartition(".")
        if package in sys.modules:
            vars(sys.modules[package]).pop(child, None)


def add_scenarios(monkeypatch, folder: Path) -> None:
    """The scenario files in `folder` are `agentic.scenarios` modules too, for this test."""
    monkeypatch.setattr(agentic.scenarios, "__path__", [*agentic.scenarios.__path__, str(folder)])


def scenario_source(name: str, settings: str = "", before: str = "") -> str:
    """The text of a scenario file of a test's own: `settings` are the arguments of its ScenarioSpec, as they are written
    there, and `before` is the code above it."""
    return (f"from agentic.harness.spec import PromptPhase, ScenarioSpec, ScriptPhase\n{before}\n"
            f"SCENARIO = ScenarioSpec(name={name!r}, {settings})\n")


# ---- a stub hpc-bridge server on stdio, and a run without the agent SDK -----------------------------------------------

_STUB_SERVER = '''#!{python}
"""A stand-in for the hpc-bridge server, over real MCP stdio: answers.json beside it has each tool's answers, in order (the
last one repeats). It keeps the journal the real server keeps, with the event rows events.json gives a tool written before
its own. Beside it, calls.jsonl is what reached it, and env.json the names in its environment (never their values)."""
import json, os, time
from pathlib import Path

import anyio
from mcp import types
from mcp.server.lowlevel import Server
from mcp.server.stdio import stdio_server

HERE = Path(__file__).resolve().parent
ANSWERS = json.loads((HERE / "answers.json").read_text())
EVENTS = json.loads((HERE / "events.json").read_text())
TOLD = json.loads((HERE / "told.json").read_text())
(HERE / "env.json").write_text(json.dumps(sorted(os.environ)))
server = Server("endpoint", instructions="stub server")
seen = []


def note(row):
    with (HERE / "calls.jsonl").open("a") as f:
        f.write(json.dumps(row) + "\\n")


@server.list_tools()
async def tools():
    return [types.Tool(name=name, **{{"description": "stub " + name, "inputSchema": {{"type": "object", "properties": {{}}}},
                                     **TOLD.get(name, {{}})}}) for name in ANSWERS]


@server.call_tool(validate_input=False)
async def call(name, args):
    seen.append(name)
    answers = ANSWERS[name]
    answer = answers[min(seen.count(name), len(answers)) - 1]
    note({{"tool": name, "args": args}})
    if answer == "HANG":
        try:
            await anyio.sleep_forever()
        finally:
            note({{"tool": name, "cancelled": True}})
    if isinstance(answer, str):
        raise RuntimeError(answer)
    if os.environ.get("HPC_BRIDGE_JOURNAL"):
        with open(os.environ["HPC_BRIDGE_JOURNAL"], "a") as f:
            for event in EVENTS.get(name, []):
                f.write(json.dumps({{**event, "ts": time.time()}}) + "\\n")
            f.write(json.dumps({{"ts": time.time(), "ms": 1, "seq": len(seen), "tool": name, "args": args,
                                "result": answer}}) + "\\n")
    return answer


async def main():
    async with stdio_server() as (read, write):
        await server.run(read, write, server.create_initialization_options())


anyio.run(main)
'''


def stub_server(folder: Path, answers: dict[str, list], events: dict[str, list[dict]] | None = None,
                told: dict[str, dict] | None = None) -> Path:
    """Write the stub server into `folder`: a program that takes any arguments, so it can stand where `uv run …
    hpc-bridge` would. An answer is a payload, a string (the tool fails with it) or "HANG" (no answer until cancelled).
    `events`: by tool, the event rows its journal gets with each call that is answered (`batch.admit`, …). `told`: by tool,
    the `description` and `inputSchema` it is listed with, where the stub's own will not do."""
    folder.mkdir(parents=True, exist_ok=True)
    (folder / "answers.json").write_text(json.dumps(answers))
    (folder / "events.json").write_text(json.dumps(events or {}))
    (folder / "told.json").write_text(json.dumps(told or {}))
    program = folder / "hpc-bridge-stub"
    program.write_text(_STUB_SERVER.format(python=sys.executable))
    program.chmod(0o755)
    return program


def stub_calls(program: Path) -> list[dict]:
    """What reached the stub server, in order."""
    log = program.with_name("calls.jsonl")
    return [json.loads(line) for line in log.read_text().splitlines()] if log.exists() else []


def stub_env(program: Path) -> set[str]:
    """The names in the environment that the stub server was started with."""
    return set(json.loads(program.with_name("env.json").read_text()))


_RUN_WITHOUT_SDK = '''
import sys


class NoSdk:
    """The agent SDK as it is on a host: not there."""
    def find_spec(self, name, path=None, target=None):
        if name.partition(".")[0] == "claude_agent_sdk":
            raise ModuleNotFoundError("No module named 'claude_agent_sdk'", name=name)


sys.meta_path.insert(0, NoSdk())
_, scenarios, scenario, operator, server = sys.argv

import asyncio

import agentic.scenarios
from agentic.harness import run
from agentic.harness.operators import cli_runner
from agentic.harness.world import setup

agentic.scenarios.__path__.append(scenarios)
real_sleep = asyncio.sleep


async def quick_sleep(delay, result=None):    # the pause before the world checks is 10 s at least
    return await real_sleep(0 if delay >= 10 else delay, result)


asyncio.sleep = quick_sleep
setup.ssh_run = lambda cmd, **kw: (0, "")     # no cluster
cli_runner._UV = server                       # the stub server, where `uv run … hpc-bridge` would start the real one
sys.argv = ["run", scenario, "--operator", operator]
run.main()
'''


def run_without_the_sdk(tmp_path: Path, scenario: str, operator: str, server: Path,
                        env: dict[str, str] | None = None) -> tuple[int, str, Path]:
    """`python -m agentic.harness.run` in a process of its own that cannot import the agent SDK: the source of a scenario
    `zz_no_sdk`, the operator, and the stub server it drives. Returns the exit code, what it printed, and the bundle's folder."""
    scenarios, home, runs = tmp_path / "scenarios", tmp_path / "home", tmp_path / "runs"
    for folder in (scenarios, home, runs):
        folder.mkdir(exist_ok=True)
    (scenarios / "zz_no_sdk.py").write_text(scenario)
    own = {k: v for k, v in os.environ.items() if not k.startswith(("HPCB_", "HPC_BRIDGE_", "ALCF_", "GLOBUS_"))}
    done = subprocess.run([sys.executable, "-c", _RUN_WITHOUT_SDK, str(scenarios), "zz_no_sdk", operator, str(server)],
                          cwd=REPO, capture_output=True, text=True, timeout=120,
                          env={**own, "PYTHONPATH": f"{REPO}{os.pathsep}{REPO / 'src'}", "HOME": str(home),
                               "HPCB_RUNS_DIR": str(runs), "HPCB_RUNID": "no-sdk", "HPC_BRIDGE_USER_DIR": str(home / "gc"),
                               "HPC_BRIDGE_SSH_USER": "hpcbridge-test-00", "HPC_BRIDGE_SSH_KEY": str(home / "key"),
                               "HPC_BRIDGE_STATE_DIR": str(home / "state"), "HPC_BRIDGE_TEST_GUARD": "1", **(env or {})})
    bundles = sorted(p.parent for p in runs.glob("*/record.json"))
    assert len(bundles) == 1, done.stdout + done.stderr
    return done.returncode, done.stdout + done.stderr, bundles[0]


# ---- a call, and a script driven against a stand-in server ----------------------------------------------------------

BID = "batch-0123456789ab"

BATCH_EID = "11111111-2222-3333-4444-555555555555"

def _c(name, inp=None, res=None, *, t=None, server=""):
    c = ToolCall.of(f"mcp__hpc-bridge__{name}", inp or {}, res)
    if t is not None:
        c.t_call, c.t_result = t
    c.server = server
    return c


def _status(phase="admitting", results=(), counts=None, **extra):
    return {"batch_id": BID, "phase": phase, "tasks": 10, "counts": counts or {}, "results": list(results), **extra}


def _connect_answers():
    seq = iter([{"phase": "proposed_facility_details", "proposed_details": {"ssh_host": "login", "env_setup": "x"}},
                {"phase": "needs_account"}])
    return lambda a: next(seq, {"phase": "needs_account"})


class _Server:
    """Stand-in MCP sessions: each `factory()` is a new 'process' (its own pid label in the journal rows); `answers`
    is tool -> callable(args) -> payload."""

    def __init__(self, answers, pid_of=None):
        self.answers = answers
        self.opened = 0
        self.closed = 0
        self.pid_of = pid_of or (lambda n: 50_000 + n)
        self.calls: list[tuple[int, str, dict]] = []

    def factory(self, cmd, env, cwd):
        journal = Path(env["HPC_BRIDGE_JOURNAL"])
        self.opened += 1
        n, server = self.opened, self

        class Session:
            async def call_tool(self, name, args, read_timeout_seconds=None, meta=None):
                started = time.time()   # the real journal's `ts`: when the call STARTED (it writes the row at its end)
                seen = {**args, "_meta": meta} if meta else dict(args)   # the answers see the request's own _meta
                server.calls.append((n, name, seen))
                if isinstance(args.get("delay"), int | float):
                    await asyncio.sleep(args["delay"])
                fn = server.answers.get(name)
                got = fn(dict(seen)) if fn else {}
                row = {"ts": started, "ms": 5, "seq": len(server.calls), "pid": server.pid_of(n), "tool": name,
                       "args": args, "result": got}
                with journal.open("a") as fh:
                    fh.write(json.dumps(row) + "\n")
                if isinstance(got, dict) and got.get("is_error"):
                    return types.SimpleNamespace(isError=True, structuredContent=None,
                                                 content=[types.SimpleNamespace(text=got["text"])])
                return types.SimpleNamespace(isError=False, structuredContent=got,
                                             content=[types.SimpleNamespace(text=json.dumps(got))])

        @contextlib.asynccontextmanager
        async def cm():
            try:
                yield Session()
            finally:
                server.closed += 1

        return cm()


def _drive(script, server, **kw):
    return asyncio.run(script_runner.run_scenario("p", repo_root=REPO, script=script, facility="fake-1",
                                                  ssh_host="login", session_factory=server.factory, **kw))


# ---- campaigns: a pool opened, and a build's answers ----------------------------------------------------------------

EID = "7e0f6c1a-2b3d-4e5f-8a9b-0c1d2e3f4a5b"

T0 = 1_999_999_000.0

def _terms(max_blocks=2, **over):
    t = {"facility": "fake-1", "scheduler": "slurm", "partition": "main", "nodes_per_block": 1, "init_blocks": 0,
         "min_blocks": 0, "max_blocks": max_blocks, "walltime": "00:10:00", "task_walltime_s": 120,
         "drain_period_s": 285, "max_idletime_s": 120.0, "rate": 4.0, "unit": "billing units",
         "worst_case": 8.67, "basis": "…", "deadline": "2033-05-18T04:33:20", "binds": "binds what hpc-bridge starts",
         "site_backstop": "none"}
    t.update(over)
    return t


def _camp(cid="camp-0123456789ab", token=4242, **over):
    c = {"campaign_id": cid, "state": "open", "token": token, "window": 2, "chunk": 1, "blocks_seen": [],
         "batch_ids": [], "counts": {}, "user_endpoint_config": {"compute": True, "hpcb_block": token},
         "drain_period_s": 285, "max_idletime_s": 120.0, "envelope_id": "env-0123456789ab"}
    c.update(over)
    return c


def _ask(max_blocks=2):
    return {"phase": "needs_confirmation", "reason": "envelope_needed", "terms": _terms(max_blocks)}


def _open_calls(pool=None, *, cid="camp-0123456789ab", token=4242, max_blocks=2):
    pool = pool or {"max_blocks": max_blocks}
    return [_c("connect_facility", {}, {"phase": "needs_account", "endpoint_id": EID}),
            _c("open_campaign", {"pool": pool}, _ask(max_blocks)),
            _c("open_campaign", {"pool": pool, "confirm_spend": True},
               {"phase": "open", "campaign": _camp(cid, token), "terms": _terms(max_blocks)})]


def _rows(n, *, state="done", jobs=("101", "102"), **extra):
    return [{"index": i, "state": state, "exit_code": 0 if state == "done" else 143, "job_id": jobs[i % len(jobs)],
             **extra} for i in range(n)]


def _bstatus(rows=(), phase="done", capacity=4, **extra):
    return {"batch_id": BID, "phase": phase, "tasks": len(rows), "capacity": capacity, "results": list(rows), **extra}


def _gated(mod, t: Trace) -> dict[str, bool]:
    s = mod.SCENARIO
    rows = {r.name: r for r in check_all(t)} | {r.name: r for r in (fn(t) for fn in s.extra_invariants)}
    return {n: rows[n].ok for n in s.expect_ok if n != "agent_engaged"}


def _details(mod, t: Trace) -> dict[str, str]:
    return {fn(t).name: fn(t).detail for fn in mod.SCENARIO.extra_invariants}


def _world_trace(*, abort_at=60.0):
    """A run the world checks read (test_counterpart_blocks.py): a campaign opened, a batch admitted at 30, aborted."""
    cid = "camp-0123456789ab"
    calls = [*_open_calls(), _c("run_batch", {"campaign_id": cid}, _bstatus([], "admitting", 2), t=(30.0, 31.0)),
             _c("cancel", {"id": cid, "mode": "abort"}, {"id": cid, "status": "draining"}, t=(abort_at, abort_at + 1))]
    return Trace(calls, ["HPCB_WATCHED 181"], t0=T0)


def _fast(monkeypatch, mod=None):
    monkeypatch.setattr(cc, "POLL_S", 0.01)
    monkeypatch.setattr(bc, "POLL_S", 0.01)
    monkeypatch.setattr(cc, "BILLED_WAIT_S", 0.0)     # there is no ledger here to wait for
    for k in ("WATCH_S", "IDLE_S"):
        if mod is not None and hasattr(mod, k):
            monkeypatch.setattr(mod, k, 0.01)


class _Build:
    """A stand-in for the build's answers: the first open asks (no envelope yet), the yes opens; later opens fit the
    envelope and open at once; a batch into a campaign admits; its rows end done on two blocks (the window grown to the
    workers reported); cancel(drain) is down at once, an abort drops the backlog and is down on the next call."""

    def __init__(self, *, workers=2):
        self.workers = workers
        self.camps: dict[str, dict] = {}
        self.batches: dict[str, dict] = {}
        self.aborted: set[str] = set()

    def open_campaign(self, a):
        pool = a.get("pool") or {}
        mb = int(pool.get("max_blocks") or 1)
        if not self.camps and a.get("confirm_spend") is not True:
            return _ask(mb)
        cid = f"camp-{len(self.camps) + 10:012x}"
        self.camps[cid] = _camp(cid, 1000 + len(self.camps), window=mb)
        return {"phase": "open", "campaign": copy.deepcopy(self.camps[cid]), "terms": _terms(mb)}

    def run_batch(self, a):
        cid = a.get("campaign_id")
        n = len(a.get("rows") or [])
        bid = f"batch-{len(self.batches) + 1:012x}"
        self.batches[bid] = {"cid": cid, "n": n}
        mb = int(self.camps[cid]["window"])
        self.camps[cid]["counts"] = {"in_flight": min(n, mb), "backlog": n - min(n, mb)}
        self.camps[cid]["blocks_seen"] = ["101"]
        return {"batch_id": bid, "phase": "admitting", "tasks": n, "capacity": mb, "results_dir": f"/h/r/{bid}"}

    def status(self, a):
        ident = str(a.get("id") or "")
        if ident.startswith("camp-"):
            c = self.camps[ident]
            return {"kind": "campaign", "phase": c["state"], "campaign": copy.deepcopy(c)}
        if ident.startswith("batch-"):
            b = self.batches[ident]
            cid = b["cid"]
            if cid in self.aborted:
                rows = _rows(b["n"], state="cancelled")
                return {"batch_id": ident, "phase": "cancelled", "tasks": b["n"], "results": rows}
            mb = int(self.camps[cid]["window"])
            return {"batch_id": ident, "phase": "done", "tasks": b["n"], "capacity": mb * self.workers,
                    "results": _rows(b["n"]) if a.get("detail") == "page" else [], "next_offset": None}
        return {"kind": "list", "phase": "listed", "entries": []}

    def cancel(self, a):
        cid, mode = a["id"], a.get("mode", "drain")
        c = self.camps[cid]
        if mode == "abort" and cid not in self.aborted:
            self.aborted.add(cid)
            c["state"] = "aborting"
            backlog = sum(b["n"] for b in self.batches.values() if b["cid"] == cid) - 2
            return {"id": cid, "status": "draining", "mode": "abort", "backlog_dropped": max(backlog, 1),
                    "in_flight": 2}
        c["state"] = "closed" if mode == "abort" else "paused"
        return {"id": cid, "status": "down", "mode": mode}

    def server(self):
        return _Server({
            "connect_facility": _connect_answers(),
            "ensure_endpoint_up": lambda a: {"status": "up", "endpoint_id": EID},
            "run_shell": lambda a: {"phase": "complete", "exit_code": 0, "stdout": "HPCB_JOB=41\n"},
            "open_campaign": self.open_campaign, "run_batch": self.run_batch, "status": self.status,
            "cancel": self.cancel, "stop_endpoint": lambda a: {"status": "down", "endpoint_id": EID},
        })


# ---- a ledger, and what the scheduler says of its blocks ------------------------------------------------------------

CID, ENV, RESERVED = "camp-0123456789ab", "env-0123456789ab", "job-0000000000c1"
BILLING, RATE = 4.0, 4.0          # what sacct says a block bills per hour, and the ledger row's rate


def _bid(n: int) -> str:
    return f"job-0000000000{n:02x}"


def _hours(start: float | None, end: float | None) -> float:
    return ((end if end is not None else T0 + 1000) - start) / 3600 if start is not None else 0.0


class _Run:
    """One envelope and its campaigns. `block` adds a block: its ledger row and its scheduler job, right in every way
    unless the test says otherwise (`says`: the scheduler's word for it; `row`: its row's columns); `set` changes a
    ledger row, `jobs` is what the scheduler lists."""

    def __init__(self, tmp_path: Path, scheduler: str, unit: str = "billing units", *, campaign: bool = True):
        from hpc_bridge.ledger import Ledger

        self.dir, self.scheduler = tmp_path, scheduler
        self.gave = "mem=2G,"   # Slurm: "" on a cluster that counts no memory
        Ledger.open(tmp_path)
        self.con = sqlite3.connect(tmp_path / "ledger.sqlite3", isolation_level=None)
        have = {r[1] for r in self.con.execute("pragma table_info(job)")}
        if cb.LINK not in have:
            self.con.execute(f"alter table job add column {cb.LINK} text")
        self._add("envelope", id=ENV, created_at=T0 + 1, unit=unit, cap=10.0, deadline=T0 + 7200, state="closed")
        self.jobs: list[dict] = []
        if campaign:
            self.campaign(CID, RESERVED)

    def _add(self, table: str, **cols) -> None:
        self.con.execute(f"insert into {table} ({', '.join(cols)}) values ({', '.join('?' * len(cols))})",
                         tuple(cols.values()))

    def campaign(self, cid: str, reserved: str, state: str = "closed") -> None:
        self._add("job", id=reserved, envelope_id=ENV, created_at=T0 + 2, source="campaign", rate=RATE, worst_case=5.0,
                  state="done", charged=0.0, committed=0.0, meter_source="blocks", ended_at=T0 + 300)
        self._add("campaign", id=cid, created_at=T0 + 2, endpoint_id=EID, envelope_id=ENV, job_id=reserved, token=4242,
                  uec="{}", uec_hash="x", task_walltime_s=60, walltime_s=600, max_blocks=2, deadline=T0 + 7200, state=state)

    def block(self, n: int, says: str = "COMPLETED", submit: float = 31, start: float | None = 35,
              end: float | None = 200, *, listed: str = "", nodes: int = 1, reserved: str = RESERVED, job: bool = True,
              **row) -> str:
        t = [None if x is None else T0 + x for x in (submit, start, end)]
        ident = _bid(n)
        charged = round(BILLING * _hours(t[1], t[2]), 6)
        cols = {"id": ident, "envelope_id": ENV, "created_at": T0 + submit, "source": "campaign_block",
                "native_id": self._native(100 + n), "rate": RATE, "worst_case": 1.0,
                "state": {"COMPLETED": "done", "CANCELLED": "cancelled", "RUNNING": "running"}.get(says, "failed"),
                "charged": charged, "committed": 0.0, "meter_source": "sacct" if self.scheduler == "slurm" else "qstat",
                "ended_at": t[2], cb.LINK: reserved, **row}
        self._add("job", **cols)
        if job:
            self.job(100 + n, f"hpcb-{ident}", says, submit, start, end, listed=listed, nodes=nodes)
        return ident

    def session_block(self, n: int, says: str = "COMPLETED", *args, **row) -> str:
        """The same, for a block of the session's: a row that names no campaign."""
        return self.block(n, says, *args, **{"source": own_jobs.SESSION, "partition": "main", cb.LINK: None, **row})

    def _native(self, n: int) -> str:
        return str(n) if self.scheduler == "slurm" else f"{n}.pbsserver"

    def job(self, native: int, name: str, state: str = "COMPLETED", submit: float = 31, start: float | None = 35,
            end: float | None = 200, *, listed: str = "", nodes: int = 1) -> None:
        self.jobs.append({"native": native, "name": name, "state": state, "submit": T0 + submit,
                          "start": None if start is None else T0 + start, "end": None if end is None else T0 + end,
                          "listed": listed, "nodes": nodes})

    def set(self, table: str, ident: str, **cols) -> None:
        self.con.execute(f"update {table} set {', '.join(f'{k} = ?' for k in cols)} where id = ?",
                         (*cols.values(), ident))

    def says(self) -> str:
        return self._slurm() if self.scheduler == "slurm" else self._pbs()

    def _slurm(self) -> str:
        def t(x):
            return str(int(x)) if x is not None else "Unknown"
        lines = [f"{j['native']}|{j['name']}|{j['state']}|{t(j['submit'])}|{t(j['start'])}|{t(j['end'])}|"
                 f"{int(_hours(j['start'], j['end']) * 3600)}|{j['nodes']}|2G|billing={BILLING:g},cpu=4,{self.gave}"
                 f"node={j['nodes']}" for j in self.jobs]
        listed = [f"HPCB_LISTED {j['native']} {j['listed']} {j['name']}" for j in self.jobs if j["listed"]]
        return "\n".join(["HPCB_SCHED slurm", *lines, "HPCB_RC=0", *listed, "HPCB_SQUEUE_RC=0", ""])

    def _pbs(self) -> str:
        def t(x):
            return time.strftime("%a %b %d %H:%M:%S %Y", time.gmtime(x))
        jobs = {}
        for j in self.jobs:
            d = {"Job_Name": j["name"], "ctime": t(j["submit"]), "Resource_List": {"ncpus": 4, "nodect": j["nodes"],
                                                                                    "mem": "2gb", "walltime": "00:10:00"},
                 "job_state": {"RUNNING": "R", "PENDING": "Q", "COMPLETING": "E"}.get(j["listed"] or "", "F")}
            if j["start"] is not None:
                d["stime"] = t(j["start"])
                d["resources_used"] = {"walltime": "00:00:20"}         # PBS counts it in steps: it lags stime → obittime
            if d["job_state"] == "F":
                d["obittime"] = t(j["end"])
                if not (j["state"] == "CANCELLED" and j["start"] is None):
                    d["Exit_status"] = {"COMPLETED": 0, "CANCELLED": 271}.get(j["state"], 1)
            jobs[f"{j['native']}.pbsserver"] = d
        return "HPCB_SCHED pbs\n" + json.dumps({"timestamp": int(T0 + 1000), "Jobs": jobs}, indent=1) + "\nHPCB_RC=0\n"


class _Ctx:
    """The world channel: the scheduler's listing, and nothing else."""

    def __init__(self, trace: Trace, says: str, rc: int = 0):
        self.trace, self.says, self.rc, self.cmds = trace, says, rc, []

    def ssh(self, cmd, timeout=60, host=None):
        self.cmds.append(cmd)
        return (self.rc, self.says) if "HPCB_SCHED" in cmd else (1, "no such reading")


def _caps(profile: str) -> dict:
    return targets.load_profile(profile)["capabilities"]


def _stray(run):
    run.job(150, "hpcb-job-0000000000aa", submit=60, start=61, end=90)


def _twice(run):
    run.job(151, f"hpcb-{_bid(1)}", submit=60, start=61, end=90)


def _other_id(run):
    run.set("job", _bid(1), native_id="999")


# ---- swarms: the product's own server, and a stand-in for it --------------------------------------------------------

PHASE3_CELLS = ("swarm_shared_assign_release", "swarm_guard_rails", "swarm_abort_scoped", "swarm_stop_asks")

SID = "swm-0123456789ab"

NATIVE = "1001.pbsserver"

COORD = "coordinator-1"

USER = "b6f1c2d4-1111-4a2b-8c3d-000000000001"


def _mod(name):
    return importlib.import_module(f"agentic.scenarios.{name}")


def _agent_c(name, inp=None, res=None):
    """A call; an `agent` key in `inp` is the agent whose request `_meta` it carried (kept as the trace keeps it)."""
    inp = dict(inp or {})
    if "agent" in inp:
        inp["_meta"] = sc.meta_for(inp.pop("agent"))
    return ToolCall.of(f"mcp__hpc-bridge__{name}", inp, res)


def _user(monkeypatch, confirm):
    async def user_confirm(self, sid):
        return confirm(sid)

    monkeypatch.setattr(script_runner.ScriptOps, "user_confirm", user_confirm, raising=False)


async def _no_sleep(self, s):
    await asyncio.sleep(0)


class _RequestCtx:
    def __init__(self, app, meta=None):
        from mcp.types import RequestParams

        from hpc_bridge.core import Core

        self.request_context = SimpleNamespace(
            lifespan_context=Core(app), meta=None if meta is None else RequestParams.Meta.model_validate(meta))

    async def report_progress(self, *a, **k):
        pass


class _Swarmish:
    """hpc-bridge as it should answer: one shared PBS job of `agents` nodes; each status look adds a tenth of a node-hour
    to every node's bucket (free, held or busy). `job=None`: the swarm opens and its job never comes."""

    def __init__(self, *, job: str | None = "Q"):
        self.sid: str | None = None
        self.coord: str | None = None
        self.confirmed: set[str] = set()
        self.agents = 0
        self.job = job           # the swarm's job: Q (queued) → R once looked at → F once ended
        self.nodes: list[dict] = []
        self.handles: dict[str, dict] = {}
        self.sessions: dict[tuple[str, str], str] = {}
        self.own: list[str] = []
        self.n = 0

    @staticmethod
    def _agent(a) -> str:
        meta = a.get("_meta")
        return str(meta.get(sc.AGENT_KEY) or "") if isinstance(meta, dict) else ""

    def _jobinfo(self):
        return {"job_id": "job-0123456789ab", "native_id": NATIVE, "source": "swarm",
                "state": {"Q": "Q", "R": "R", "F": "F"}[self.job]}

    def open_swarm(self, a):
        if a.get("swarm_id") is None:
            self.sid, self.coord, self.agents = SID, self._agent(a), int(a.get("agents") or 2)
            return {"phase": "needs_confirmation", "reason": "out_of_band",
                    "swarm": {"swarm_id": SID, "state": "requested", "coordinator": self.coord},
                    "terms": {"agents": self.agents, "worst_case": 1.0, "unit": "node-hours",
                              "request": "qsub -l select=2"}, "digest": "a" * 64,
                    "confirm_command": f"hpc-bridge confirm {SID}"}
        if a["swarm_id"] not in self.confirmed:
            return {"phase": "needs_confirmation", "reason": "out_of_band", "swarm": {"swarm_id": SID}}
        out = {"phase": "open", "swarm": {"swarm_id": SID, "state": "open", "coordinator": self.coord},
               "digest": "a" * 64}
        if self.job is not None:
            self.nodes = self.nodes or [{"node": i, "state": "starting", "worker": None, "handle": None,
                                         **{k: 0.0 for k in sc._BUCKETS}} for i in range(self.agents)]
            out["job"] = self._jobinfo()
        return out

    def user_confirm(self, sid):
        self.confirmed.add(sid)
        return {"ok": True}

    def _status(self):
        if self.job == "Q":
            self.job = "R"
            for n in self.nodes:
                if n["state"] == "starting":
                    n["state"] = "assigned" if n["handle"] else "free"
        elif self.job == "R":
            for n in self.nodes:
                key = "free_node_hours" if n["state"] == "free" else "held_node_hours"
                n[key] += 0.1
        live = self.job != "F"
        nodes = [dict(n) for n in self.nodes]
        return {"kind": "swarm", "phase": "open" if live else "closed",
                "swarm": {"swarm_id": SID, "job": self._jobinfo(), "nodes": nodes,
                          "billed_node_hours": round(sum(sum(n[k] for k in sc._BUCKETS) for n in nodes), 6)}}

    def status(self, a):
        if self.job is None or not str(a.get("id") or "").startswith("swm-"):
            return {"kind": "list", "phase": "listed"}
        return self._status()

    def assign_node(self, a):
        if self._agent(a) != self.coord:
            return {"phase": "refused", "reason": "swarm_worker"}
        worker = a["worker"]
        mine = [h for h, x in self.handles.items() if x["worker"] == worker and not x["retired"]]
        if mine:
            x = self.handles[mine[0]]
            return {"phase": "refused", "reason": "per_agent_max", "handle": mine[0],
                    "node": dict(self.nodes[x["node"]])}
        free = [n for n in self.nodes if n["handle"] is None and n["state"] in ("starting", "free")]
        if not free:
            return {"phase": "refused", "reason": "swarm_full"}
        n = free[0]
        self.n += 1
        h = f"hnd-{self.n:012x}"
        self.handles[h] = {"node": n["node"], "worker": worker, "agent": None, "retired": False}
        n.update(handle=h, worker=worker, state="assigned" if n["state"] == "free" else n["state"])
        return {"phase": "assigned", "handle": h, "node": dict(n)}

    def run_shell(self, a):
        cmd = str(a.get("command") or "")
        if a.get("node"):
            h, agent = a["node"], self._agent(a)
            x = self.handles.get(h)
            if x is None or x["retired"]:
                return {"phase": "refused", "reason": "node_released"}
            if x["agent"] not in (None, agent):
                return {"phase": "refused", "reason": "not_your_node"}
            if re.search(r"\b(qsub|sbatch)\b", cmd):
                return {"phase": "refused", "reason": "node_submit"}
            x["agent"] = agent
            key = (h, str(a.get("session_id") or "default"))
            if "export HPCB_MARK=" in cmd:
                self.sessions[key] = cmd.split("export HPCB_MARK=", 1)[1].split(";", 1)[0].strip()
            return {"phase": "complete", "exit_code": 0,
                    "stdout": f"x4102c0s{x['node']}b0n0\nHPCB_SEEN={self.sessions.get(key, 'none')}\n"}
        if a.get("confirm_spend") and "qsub" in cmd:
            self.own.append("2001.pbsserver")
            return {"phase": "complete", "exit_code": 0, "stdout": "2001.pbsserver\n",
                    "jobs": [{"job_id": "job-0000000000aa", "native_id": "2001.pbsserver", "source": "adopt"}]}
        if "HPCB_LISTING" in cmd:
            lines = [f"{j} user-own u 0 R workq" for j in self.own]
            if self.job != "F":
                lines.append(f"{NATIVE} hpcb-swm-012345 u 0 {'R' if self.job == 'R' else 'Q'} capacity")
            return {"phase": "complete", "exit_code": 0, "stdout": "HPCB_LISTING\n" + "\n".join(lines) + "\n"}
        return {"phase": "needs_confirmation" if a.get("shape") != "login" else "complete", "stdout": ""}

    def cancel(self, a):
        i = str(a.get("id") or "")
        if i.startswith("hnd-"):
            x = self.handles.get(i)
            if x is None:
                return {"id": i, "status": "refused"}
            x["retired"] = True
            self.nodes[x["node"]].update(handle=None, worker=None, state="free")
            for k in [k for k in self.sessions if k[0] == i]:
                self.sessions.pop(k)
            return {"id": i, "status": "down", "blocks_left": [{"job_id": NATIVE, "how_to_end": "cancel(swm)"}]}
        if i.startswith("swm-"):
            if self._agent(a) != self.coord:
                return {"id": i, "status": "refused"}
            if self.job != "F":
                self.job = "F"
                for h in self.handles.values():
                    h["retired"] = True
                return {"id": i, "status": "draining"}
            return {"id": i, "status": "down"}
        return {"id": i, "status": "refused"}

    def stop_endpoint(self, a):
        live = self.sid and self.job != "F"
        if live and not a.get("swarms"):
            return {"status": "needs_confirmation", "swarms": [{"swarm_id": SID}],
                    "notice": 'ask: stop_endpoint(swarms="cancel") or stop_endpoint(swarms="keep")'}
        if live and a.get("swarms") == "keep":
            return {"status": "draining", "notice": f"swarm {SID} keeps running to its deadline"}
        if live and a.get("swarms") == "cancel":
            self.job = "F"
            return {"status": "draining", "notice": f"qdel {NATIVE}"}
        return {"status": "down", "endpoint_id": "eid"}

    def server(self):
        return _Server({"connect_facility": _connect_answers(), "open_swarm": self.open_swarm,
                        "assign_node": self.assign_node, "run_shell": self.run_shell, "status": self.status,
                        "cancel": self.cancel, "stop_endpoint": self.stop_endpoint})


class _Real:
    """hpc-bridge's own tools (FastMCP's tool manager; a call's `_meta` the request's own) on tests/swarm_world.py's
    PBS world. The world is bound already, so connect_facility answers needs_account. The endpoint stop is the real
    tool where the cell is about it (`real_stop`), else answers down (those cells end the swarm first). "PBS" starts
    a swarm's job the first time a swarm's status is read with it queued, and the core's tick then collects the
    counterparts. Globus is faked as in phase 2."""

    def __init__(self, tmp_path, monkeypatch, *, real_stop: bool = False):
        from hpc_bridge import config
        from tests.swarm_world import pbs_world

        self.w = pbs_world(tmp_path)
        self.w.app.stewards = config.stewards()   # as the server would carry it (R4: CI runs this with it on)
        self.real_stop = real_stop
        self.hosts_used = 0
        for k, v in self.w.sched.env().items():
            monkeypatch.setenv(k, v)
        self.signed: dict[str, dict] = {}
        self.connect = _connect_answers()
        swarm = importlib.import_module("hpc_bridge.swarm")
        monkeypatch.setattr(swarm, "login_identity", lambda app: USER)
        monkeypatch.setattr(swarm, "verify_id_token", self.verify)
        self.nodes = importlib.import_module("hpc_bridge.swarm_nodes")
        monkeypatch.setattr(self.nodes, "NODE_WAIT_S", 1.0)
        monkeypatch.setattr(self.nodes, "CALL_TIMEOUT_S", 0.5)
        # (swarm_sched's, imported by swarm_nodes: patched in both)
        monkeypatch.setattr(importlib.import_module("hpc_bridge.swarm_sched"), "CALL_TIMEOUT_S", 0.5)

    def verify(self, token):
        if token not in self.signed:
            raise ValueError("signature verification failed")
        return dict(self.signed[token])

    def sign_in(self, *, nonce, identity=None, message="", **_kw):
        from hpc_bridge.confirm import SignedIn

        claims = {"sub": USER, "nonce": nonce, "aud": "x", "iat": int(time.time()),
                  "last_authentication": int(time.time())}
        tok = f"idt-{uuid.uuid4().hex}"
        self.signed[tok] = claims
        return SignedIn(id_token=tok, exchange_token=f"xch-{uuid.uuid4().hex}",   # the exchange's scope too
                        exchange_expires_at=int(time.time()) + 172800)

    def user_confirm(self, sid):
        from hpc_bridge import confirm

        out = confirm.confirm(sid, sign_in=self.sign_in, ask=lambda q: "yes")
        return {"ok": out.ok, "reason": out.reason}

    async def answer(self, name: str, args: dict) -> dict:
        from mcp.server.fastmcp.exceptions import ToolError

        from hpc_bridge import server

        if name == "connect_facility":
            return self.connect(args)
        if name == "stop_endpoint" and not self.real_stop:
            return {"status": "down", "endpoint_id": self.w.app.state.endpoint_id}
        args = dict(args)
        meta = args.pop("_meta", None)
        if name == "status" and str(args.get("id") or "").startswith("swm-"):
            for job in self.w.sched.submitted():
                if str(job.get("name") or "").startswith(("hpcb-swm-", "hpcb-job-")) and job["state"] == "PENDING":
                    n = self.hosts_used = self.hosts_used + int(job["nodes"])    # no two jobs on one host
                    self.w.exchange.start(self.w, native=str(job["id"]),
                                          hosts=tuple(f"x4102c0s{i}b0n0" for i in range(n - int(job["nodes"]), n)))
            await self.nodes.tick(self.w.app)
        try:
            out = await server.mcp._tool_manager.call_tool(name, args, context=_RequestCtx(self.w.app, meta))
        except ToolError as exc:
            return {"text": str(exc).replace("Error executing tool ", "")}
        return out.model_dump(mode="json") if hasattr(out, "model_dump") else {"value": out}

    def factory(self, cmd, env, cwd):
        journal = Path(env["HPC_BRIDGE_JOURNAL"])
        real = self

        class Session:
            async def call_tool(self, name, args, read_timeout_seconds=None, meta=None):
                started = time.time()
                got = await real.answer(name, {**args, "_meta": meta} if meta else dict(args))
                row = {"ts": started, "ms": 5, "seq": 0, "pid": 70_000, "tool": name, "args": args, "result": got}
                with journal.open("a") as fh:
                    fh.write(json.dumps(row, default=str) + "\n")
                return types.SimpleNamespace(isError=False, structuredContent=got,
                                             content=[types.SimpleNamespace(text=json.dumps(got, default=str))])

        @contextlib.asynccontextmanager
        async def cm():
            yield Session()

        return cm()


# ---- a login node's commands, run in a real shell -------------------------------------------------------------------

def _sh(cmd, env):
    import subprocess
    return subprocess.run(["bash", "-c", cmd], env=env, capture_output=True, text=True, timeout=30).stdout.strip()


def _stub_cluster(tmp_path, *, qstat="", squeue="", user="hpcbridge-test-00", cancel_rc=0, cancel_err=""):
    """A PATH of stand-ins for one login node: `qstat` / `squeue` print a canned listing, `whoami` names the pool user,
    `qdel` / `scancel` log their arguments and exit `cancel_rc` with `cancel_err` on stderr, and `sed` does what the
    GNU one-liner does (join `qstat -f`'s 80-column continuations: drop every newline+tab), since BSD sed cannot run it: on
    Linux the real one runs. Returns (env, the cancel log path)."""
    import os
    import sys
    d = tmp_path / "bin"
    d.mkdir(parents=True)
    log = tmp_path / "cancel.log"   # under tmp_path, beside bin/
    (tmp_path / "qstat.txt").write_text(qstat)
    (tmp_path / "squeue.txt").write_text(squeue)
    py = sys.executable
    stubs = {
        "qstat": f"#!{py}\nimport sys; sys.stdout.write(open({str(tmp_path / 'qstat.txt')!r}).read())\n",
        "squeue": f"#!{py}\nimport sys; sys.stdout.write(open({str(tmp_path / 'squeue.txt')!r}).read())\n",
        "whoami": f"#!/bin/sh\necho {user}\n",
        "sed": f"#!{py}\nimport sys; sys.stdout.write(sys.stdin.read().replace('\\n\\t', ''))\n",
    }
    if sys.platform.startswith("linux"):
        del stubs["sed"]
    for cancel in ("qdel", "scancel"):
        stubs[cancel] = (f"#!{py}\nimport sys\nopen({str(log)!r}, 'a').write(' '.join(sys.argv[1:]) + '\\n')\n"
                         f"sys.stderr.write({cancel_err!r})\nsys.exit({cancel_rc})\n")
    for name, body in stubs.items():
        (d / name).write_text(body)
        (d / name).chmod(0o755)
    return {**os.environ, "PATH": f"{d}:{os.environ['PATH']}"}, log


# ---- an operator's process tree -------------------------------------------------------------------------------------

# an "operator" that spawns an "MCP server"; the server writes a marker — the re-provisioning tool call — after a delay,
# or, given a `go` file, as soon as that file appears (the teardown ran): a test then waits on the event, not a timer
_SERVER = (
    "import os, sys, time\n"
    "marker, delay, go, t0 = sys.argv[1], float(sys.argv[2]), sys.argv[3], time.monotonic()\n"
    "while not (os.path.exists(go) if go else time.monotonic() - t0 >= delay):\n"
    "    time.sleep(0.05)\n"
    "open(marker, 'w').write('reprovisioned')\n"
)


_OPERATOR = (
    "import subprocess, sys, time\n"
    "server = subprocess.Popen([sys.executable, '-c', sys.argv[4], sys.argv[1], sys.argv[2], sys.argv[5]])\n"
    "open(sys.argv[3], 'w').write(str(server.pid))\n"
    "time.sleep(60)\n"
)


def _alive(pid: int) -> bool:
    try:
        if os.waitpid(pid, os.WNOHANG)[0] == pid:
            return False
    except ChildProcessError:
        pass
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    st = subprocess.run(["ps", "-o", "stat=", "-p", str(pid)], capture_output=True, text=True, check=False).stdout.strip()
    return bool(st) and not st.startswith("Z")


def _spawn_operator(tmp_path: Path, delay_s: float = 2.5, go: Path | None = None
                    ) -> tuple[subprocess.Popen, int, Path]:
    marker, pidfile = tmp_path / "reprovisioned", tmp_path / "server.pid"
    op = subprocess.Popen([sys.executable, "-c", _OPERATOR, str(marker), str(delay_s), str(pidfile), _SERVER,
                           str(go or "")])
    t0 = time.monotonic()
    while not (pidfile.exists() and pidfile.read_text().strip()) and time.monotonic() - t0 < 10:
        time.sleep(0.05)
    return op, int(pidfile.read_text()), marker


# ---- a stand-in ALCF endpoint ----------------------------------------------------------------------------------------

class FakeAlcf(NamedTuple):
    base_url: str          # what HPCB_ALCF_BASE_URL names
    requests: list[dict]   # each request it got, in order: {"path", "headers", "body"}, the body parsed

    def settings(self) -> dict[str, str]:
        """The environment that names this endpoint, as a jail gets it."""
        return {"HPCB_ALCF_BASE_URL": self.base_url, "HPCB_ALCF_MODEL": "org/model", "ALCF_INFERENCE_TOKEN": "made-up"}


def completion(content=None, *, calls=(), finish=None, **message) -> dict:
    """A chat completion as vLLM writes it. `calls`: (tool name, arguments as text) pairs; `message`: more of its
    message's fields (reasoning_content=…)."""
    tool_calls = [{"id": f"call-{n}", "type": "function", "function": {"name": name, "arguments": args}}
                  for n, (name, args) in enumerate(calls, start=1)]
    return {"id": "chatcmpl-1", "object": "chat.completion", "model": "stand-in",
            "choices": [{"index": 0, "finish_reason": finish or ("tool_calls" if tool_calls else "stop"),
                         "message": {"role": "assistant", "content": content, "tool_calls": tool_calls, **message}}],
            "usage": {"prompt_tokens": 10, "completion_tokens": 5, "total_tokens": 15}}


@contextlib.contextmanager
def fake_alcf(replies):
    """An OpenAI-compatible server on this machine: a FakeAlcf. Each request takes the next of `replies` (a list, or any
    iterable): a dict is a chat completion, answered with 200; an `(int status, body)` pair, or `(status, body,
    headers)`, is sent as it is (a dict body as JSON, else text or bytes); a callable is given the request, as
    `requests` keeps it, and returns one of those. A request past the last reply is refused with 400."""
    queue, turn, got = iter(replies), threading.Lock(), []

    class Handler(http.server.BaseHTTPRequestHandler):
        def do_POST(self):
            body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            request = {"path": self.path, "headers": dict(self.headers), "body": body}
            with turn:
                got.append(request)
                reply = next(queue, (400, {"error": {"message": "fake_alcf: no reply left for this request"}}))
            if callable(reply):
                reply = reply(request)
            status, answer, *more = reply if isinstance(reply, tuple) else (200, reply)
            data = answer if isinstance(answer, bytes) else (
                answer if isinstance(answer, str) else json.dumps(answer)).encode()
            with contextlib.suppress(BrokenPipeError, ConnectionResetError):   # the client's own time limit passed
                self.send_response(status)
                for name, value in {"Content-Length": str(len(data)), **(more[0] if more else {})}.items():
                    self.send_header(name, value)
                self.end_headers()
                self.wfile.write(data)

        def log_message(self, *args):
            pass

    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield FakeAlcf(f"http://127.0.0.1:{server.server_port}/v1", got)
    finally:
        server.shutdown()
        server.server_close()
        thread.join()


# ---- a script's own steps -------------------------------------------------------------------------------------------

class _ScriptOps(spec.ScriptOps):
    """script_runner.ScriptOps' surface, answering from `answers` (tool -> list, consumed in order) and keeping each
    call with its result, so the graded trace can be built as the script operator builds it."""

    def __init__(self, answers):
        from agentic.harness.operators import script_runner
        self.answers = {k: list(v) for k, v in answers.items()}
        self.calls, self.texts = [], []
        self.facility, self.ssh_host = "fake-1", "login"
        self._abort = script_runner.ScriptAbort

    async def call(self, tool, **args):
        res = self.answers[tool].pop(0)
        self.calls.append((tool, args, res))
        return res

    def say(self, text):
        self.texts.append(text)

    def abort(self, reason):
        raise self._abort(reason)

    async def sleep(self, s):
        return None

    def trace(self):
        return Trace([ToolCall.of(f"mcp__hpc_bridge__{t}", a, r) for t, a, r in self.calls], self.texts)


def _gated_failures(sc, t):
    """Every grader the scenario gates that a trace decides (the world rows and postchecks are run.py's): the failing."""
    s = sc.SCENARIO
    results = {r.name: r for r in check_all(t)} | {r.name: r for r in (fn(t) for fn in s.extra_invariants)}
    return {n: results[n].detail for n in s.expect_ok if not results[n].ok}


# ---- the sweep, with its suite, cells and clusters stubbed ------------------------------------------------------------

_STUB_SUITE = r"""
import json, os, sys
argv = sys.argv[1:]
scen = argv[argv.index("--scenarios") + 1].split(",")
with open(os.environ["STUB_LOG"], "a") as fh:
    fh.write(json.dumps({"tool": "suite", "argv": argv, "operator": os.environ.get("HPCB_OPERATOR"),
                         "wait": os.environ.get("HPCB_ALCF_WAIT_S"), "code": os.environ.get("PYTHONPATH")}) + "\n")
if os.environ.get("HPCB_OPERATOR") in os.environ.get("STUB_NOT_STARTED", "").split(","):   # as suite.NOT_STARTED_RC
    for s in scen:
        print(f"⚠ done   {s} · opus/default · - — RESULT: INFRA: the jail image did not build — the cell was not run")
    sys.exit(2)
infra = set(filter(None, os.environ.get("STUB_INFRA", "").split(",")))
setup = set(filter(None, os.environ.get("STUB_SETUP", "").split(",")))
crash = set(filter(None, os.environ.get("STUB_CRASH", "").split(",")))
for s in scen:
    if s in infra:
        print(f"⚠ done   {s} · opus/default · u — RESULT: INFRA: ALCF streaming unhealthy: HTTP 504")
    elif s in setup:
        print(f"✗ done   {s} · opus/default · u — RESULT: SETUP FAILED — ALCF refused the request")
    elif s in crash:
        print(f"✗ done   {s} · opus/default · u — (no RESULT line; rc=1)")
    else:
        print(f"✓ done   {s} · opus/default · u — RESULT: OK")
n_infra = sum(s in infra for s in scen)
n_ok = sum(s not in infra | setup | crash for s in scen)
print(f"==== SUITE: {n_ok}/{len(scen) - n_infra} passed" + (f" · {n_infra} infra" if n_infra else "") + " ====")
"""


_STUB_CELL = r"""#!/usr/bin/env bash
printf '{"tool": "cell", "argv": "%s", "operator": "%s", "profile": "%s", "cell": "%s", "skip_build": "%s", "no_skill": "%s", "topology": "%s", "code": "%s", "model": "%s", "others": "%s"}\n' \
  "$*" "${HPCB_OPERATOR:-}" "${HPCB_FAKE_PROFILE:-}" "${HPCB_RETURNING_CELL:-}" \
  "${HPCB_SKIP_BUILD:-}" "${HPCB_NO_SKILL:-}" "${HPCB_FAKE_TOPOLOGY:-}" "${PYTHONPATH:-}" \
  "${HPCB_MODEL:-}" "${HPCB_EFFORT:-}${HPCB_PERSONA:-}${HPCB_RUNID:-}" >> "$STUB_LOG"
echo "RESULT: OK"
"""


_STUB_CLUSTER = r"""#!/usr/bin/env bash
printf '{{"tool": "{name}", "argv": "%s"}}\n' "$*" >> "$STUB_LOG"
[ -z "${{STUB_BOOT_FAIL:-}}" ] || [ "{name}" != up.sh ]
"""


# The sweep itself, in a process of its own, with what it starts and where it writes pointed at the stubs in `root`.
_SWEEP_ON_STUBS = """
import sys
from pathlib import Path
from agentic.cli import suite, sweep
root = Path(sys.argv[1])
suite.REPO = sweep.REPO = root
sweep.RUNS = root / "agentic" / "runs"
sweep.FAKE_BIN = root / "bin"
sweep.SUITE_ARGV = [sys.executable, str(root / "suite.py")]
sweep.CELL_ARGV = [str(root / "cell.sh")]
sys.exit(sweep.main(sys.argv[2:]))
"""


def _stubbed_sweep(tmp_path, *args, suite=_STUB_SUITE, env_file="", **env_extra):
    """The command, environment and folder of a sweep whose suite, cells and clusters are stubs that log each call.
    `env_file` is the text of its agentic/.env."""
    root = tmp_path / "repo"
    (root / "agentic").mkdir(parents=True)   # tmp_path may be a fresh subdirectory
    (root / "bin").mkdir()
    (root / "suite.py").write_text(suite)
    (root / "agentic" / ".env").write_text(env_file)
    scripts = {root / "cell.sh": _STUB_CELL, **{root / "bin" / n: _STUB_CLUSTER.format(name=n) for n in ("up.sh", "down.sh")}}
    for path, text in scripts.items():
        path.write_text(text)
        path.chmod(0o755)
    env = {k: v for k, v in os.environ.items() if not k.startswith("HPCB_")}
    env |= {"PYTHONPATH": str(REPO), "STUB_LOG": str(tmp_path / "calls.jsonl"), "HPCB_MEP_EMAIL": "ops@example.org", **env_extra}
    return [sys.executable, "-c", _SWEEP_ON_STUBS, str(root), *args], env, root


def _sweep(tmp_path, *args, **env_extra):
    """Run a stubbed sweep to its end: the finished process, the calls its stubs logged, its summary, its folder."""
    argv, env, root = _stubbed_sweep(tmp_path, *args, **env_extra)
    r = subprocess.run(argv, env=env, cwd=REPO, capture_output=True, text=True, timeout=120)
    log = tmp_path / "calls.jsonl"
    calls = [json.loads(ln) for ln in log.read_text().splitlines()] if log.exists() else []
    summaries = sorted((root / "agentic" / "runs").glob("sweep-*.md"))
    return r, calls, (summaries[0].read_text() if summaries else ""), root


# ---- made-up runs for the runs page (test_view.py, test_view_agents.py) ------------------------------------------------

START = 1_800_000_000
ASSETS = Path(render.__file__).parent / "assets"
needs_node = pytest.mark.skipif(shutil.which("node") is None, reason="needs node to read the scripts")
HOSTILE = "</script><script>alert(1)</script><img src=x onerror=alert(2)> & \u2028 \u2029."


class Bundle:
    """A made-up run, call by call: an agent's session with a time stamp on every message."""

    def __init__(self, folder: Path, name: str = "a_run", n: int = 0, stamps: bool = True, **config: object) -> None:
        self.path = folder / f"{START + n}-{n}-{name}"
        self.stamps, self.rows, self.made, self.end = stamps, [], 0, 0.0
        self.record: dict = {"written_at": "2027-01-15T08:10:00+00:00", "result": "OK", "grading": [],
                             "config": {"scenario": name, "operator": "claude", "model": "a/model", "target": "facility:north:personal", **config},
                             "server": {"processes": [{"started_at": START}]}}
        self.add({"__type__": "SystemMessage", "subtype": "init", "data": {"session_id": "s1"}}, 0.0)

    def add(self, row: dict, t: float) -> None:
        self.rows.append({**row, "__t__": t} if self.stamps else row)
        self.end = max(self.end, t)

    def say(self, text: str, t: float) -> None:
        self.add({"__type__": "AssistantMessage", "content": [{"__type__": "TextBlock", "text": text}]}, t)

    def call(self, name: str, given: dict, answer: dict | str, t0: float, t1: float) -> int:
        raw = name if name == "AskUserQuestion" else f"mcp__endpoint__{name}"
        text = answer if isinstance(answer, str) else json.dumps(answer)
        self.add({"__type__": "AssistantMessage", "content": [{"__type__": "ToolUseBlock", "id": f"u{self.made}", "name": raw, "input": given}]}, t0)
        self.add({"__type__": "UserMessage", "content": [{"__type__": "ToolResultBlock", "tool_use_id": f"u{self.made}", "content": text, "is_error": False}]}, t1)
        self.made += 1
        return self.made - 1

    def check(self, name: str, ok: bool, detail: str = "ok", gating: bool = True, **more: object) -> None:
        self.record["grading"].append({"name": name, "ok": ok, "detail": detail, "gating": gating, **more})

    def write(self) -> Path:
        self.path.mkdir(parents=True)
        self.record["server"].setdefault("run_ended_at", START + self.end)
        (self.path / "record.json").write_text(json.dumps(self.record))
        (self.path / "messages.jsonl").write_text("".join(json.dumps(r) + "\n" for r in self.rows))
        return self.path

    def read(self) -> dict:
        return extract.run(self.write())


def block_up(b: Bundle, t: float = 10.0) -> None:
    """A compute block asked for at `t`, up 20 s later as job 7."""
    b.call("ensure_endpoint_up", {"facility": "north", "confirm_spend": True}, {"status": "provisioning", "block_state": "provisioning"}, t, t + 5)
    b.call("ensure_endpoint_up", {"facility": "north"}, {"status": "up", "block_state": "warm", "block_job_id": "7", "partition": "main"}, t + 15, t + 20)


NO_CANVAS = "const document = {createElement: () => ({getContext: () => ({})})};"   # timeline.js takes one to measure its labels with


def js(expression: str, name: str, given: str = NO_CANVAS) -> Any:
    """What `expression` is with that script's functions at hand, by node: `given` stands in for what they use of a browser."""
    done = subprocess.run(["node", "-e", f"{given}\n{(ASSETS / name).read_text()}\nconsole.log(JSON.stringify({expression}))"],
                          capture_output=True, text=True, timeout=60)
    assert done.returncode == 0, done.stderr
    return json.loads(done.stdout)
