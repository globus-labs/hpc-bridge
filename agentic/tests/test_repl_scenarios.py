"""Hermetic: the scripted REPL cells (repl_core_scripted, repl_two_nodes_scripted) against a stand-in hpc-bridge that runs
their own commands in a real bash, with the session's block a job of hpc-bridge's own, on Slurm and on PBS. A server right in every way passes every grader; one with a single thing wrong
fails the grader that is for it."""
from __future__ import annotations

import asyncio
import importlib
import os
import shlex
import subprocess
import time
from pathlib import Path

import pytest

from agentic.harness.checks import batch_checks as bc
from agentic.harness.checks import repl_checks as rc
from agentic.harness.checks.invariants import Trace
from agentic.tests import _support
from agentic.tests._support import BATCH_EID as EID
from agentic.tests._support import (
    BILLING,
    ENV,
    _c,
    _connect_answers,
    _Ctx,
    _drive,
    _Run,
    _Server,
    _world_trace,
    forget,
)

HERE = Path(__file__).resolve().parent

ON_REQUEST = ("figure on request", "unlisted until asked")   # the stop leaves the bill unread; `status` reads it
NODES = ("node-a", "node-b")
# The commands of a job's node, as far as the cells use them: `$HPCB_NODE` says which one a process is on.
_BIN = {
    "hostname": 'echo "$HPCB_NODE"',
    "timeout": 'shift; exec "$@"',
    "scontrol": 'printf "%s\\n" $HPCB_REACHES',
    "srun": 'shift 2; for n in $HPCB_REACHES; do HPCB_NODE=$n "$@"; done',
    "pbsdsh": 'shift; for n in $HPCB_REACHES; do HPCB_NODE=$n "$@"; done >/dev/null',
}


class _Machine:
    """A server, its ledger and its scheduler. `wrong` names the one thing it does wrong."""

    def __init__(self, tmp_path: Path, scheduler: str, wrong: str = ""):
        self.run, self.wrong = _Run(tmp_path, scheduler, campaign=False), wrong
        self.scheduler, self.dir, self.nodes, self.slow = scheduler, tmp_path, 1, {}
        self.job = self.run._native(101)
        self.stated = 1                                   # the nodes of the block the connect's terms named
        self.rows: list[str] = []
        self.env, self.cwd = tmp_path / "session.env", tmp_path / "session.cwd"
        bin_ = tmp_path / "bin"
        bin_.mkdir()
        for name, body in _BIN.items():
            (bin_ / name).write_text(f"#!/bin/sh\n{body}\n")
            (bin_ / name).chmod(0o755)
        (tmp_path / "nodefile").write_text("".join(f"{n}.cluster\n" for n in NODES for _ in range(2)))

    # -- the world -----------------------------------------------------------------------------------------------------
    def _now(self) -> float:
        return time.time() - _support.T0

    def _submit(self, n: int = 1) -> None:
        at = self._now()
        row = {"native_id": None} if self.wrong == "unnamed" else {}
        if self.wrong == "row after the job":
            row["created_at"] = _support.T0 + at + 9
        self.rows.append(self.run.session_block(n, "RUNNING", at, at, None, listed="RUNNING", nodes=self.nodes,
                                                charged=0.0, meter_source="none", **row))

    def _end(self) -> None:
        rate = BILLING if self.wrong != "misbilled" else 2 * BILLING
        for j in self.run.jobs:
            j.update(state="CANCELLED", listed="", start=j["start"] - 40, end=time.time())    # it ran for 40 s
        for row, j in zip(self.rows, self.run.jobs, strict=False):
            self.run.set("job", row, state="cancelled", charged=rate * (j["end"] - j["start"]) / 3600,
                         native_id=self.run._native(j["native"]), ended_at=j["end"],
                         meter_source="sacct" if self.scheduler == "slurm" else "qstat")

    def world(self, cmd: str, *, timeout: int = 60, host: str | None = None) -> tuple[int, str]:
        assert "HPCB_SCHED" in cmd, cmd
        return 0, self.run.says()

    def ssh(self, cmd: str, timeout: int = 60, host: str | None = None) -> tuple[int, str]:
        return self.world(cmd)

    # -- the tools -----------------------------------------------------------------------------------------------------
    def up(self, a: dict) -> dict:
        if not self.run.jobs:
            nodes, stated = int(a.get("nodes") or 1), self.stated
            self.stated = nodes
            if not a.get("confirm_spend") or nodes > stated:   # the spend question: a yes covers what was stated
                return {"status": "needs_confirmation", "endpoint_id": EID, "block": {"queue": "main", "nodes": nodes}}
            self.nodes = nodes
            self._submit()
            said = 1 if self.wrong == "one node's receipt" else self.nodes
            return {"status": "provisioning", "endpoint_id": EID, "block": {"queue": "main", "nodes": said}}
        if self.wrong == "second job" and a.get("confirm_spend") and len(self.run.jobs) == 1:
            self._submit(2)
        return {"status": "up", "endpoint_id": EID, "block_job_id": self.job}

    def _bash(self, command: str) -> dict:
        ident = {"SLURM_JOB_ID": self.job, "SLURM_JOB_NODELIST": "node-[a-b]", "SLURM_JOB_NUM_NODES": "2"} \
            if self.scheduler == "slurm" else {"PBS_JOBID": self.job, "PBS_NODEFILE": str(self.dir / "nodefile")}
        env = {"PATH": f"{self.dir / 'bin'}:/usr/bin:/bin", "HOME": str(self.dir), **ident,
               "HPCB_NODE": NODES[1 if self.wrong == "second node" else 0],
               "HPCB_REACHES": NODES[0] if self.wrong == "one node" else " ".join(NODES)}
        q = {k: shlex.quote(str(v)) for k, v in (("env", self.env), ("cwd", self.cwd))}
        keep = "" if self.wrong == "forgets" else f"; pwd > {q['cwd']}; export -p > {q['env']}"
        p = subprocess.run(["bash", "-c", f"[ -f {q['env']} ] && . {q['env']}; cd \"$(cat {q['cwd']} 2>/dev/null || "
                            f"echo \"$HOME\")\"\n{command}\n__rc=$?{keep}; exit $__rc"],
                           env=env, capture_output=True, text=True, timeout=30)
        out, err = p.stdout, p.stderr
        if self.wrong == "streams in one":
            out, err = out + err, ""
        if self.wrong == "cut" and len(out) > 8000:
            out = "[hpc-bridge: stdout too long; its last 8000 characters]\n" + out[-8000:]
        return {"phase": "complete", "exit_code": p.returncode, "stdout": out, "stderr_snippet": err,
                "block_state": "warm"}

    def shell(self, a: dict) -> dict:
        command = a["command"]
        if command.startswith("sleep ") and self.wrong != "waits it out":
            self.slow["task-1"] = command.split(";", 1)[1]
            return {"phase": "running", "task_id": "task-1", "block_state": "warm"}
        return self._bash(command.split(";", 1)[1] if command.startswith("sleep ") else command)

    def poll(self, a: dict) -> dict:
        command = self.slow.pop(a["task_id"], None)
        if command is None or self.wrong == "loses the task":
            return {"phase": "failed", "block_state": "warm", "notice": "no such task"}
        return self._bash(command)

    def reset(self, a: dict) -> dict:
        if self.wrong != "keeps the session":
            self.env.unlink(missing_ok=True)
            self.cwd.unlink(missing_ok=True)
        return {"phase": "complete", "exit_code": 0, "block_state": "warm"}

    def stop(self, a: dict) -> dict:
        if self.wrong == "never down":
            return {"status": "draining", "spend_stopped": False}
        if self.wrong not in ON_REQUEST:
            self._end()
        elif self.wrong == "unlisted until asked":   # its job is off the scheduler's list, its bill not read yet
            for row in self.rows:
                self.run.set("job", row, state="ended", meter_source="unlisted")
        return {"status": "down", "spend_stopped": True, "session_spend": 0.01}

    def status(self, a: dict) -> dict:
        assert a["id"] == ENV
        if self.wrong in ON_REQUEST:
            self._end()
        return {"session_spend": 0.01}

    def server(self) -> _Server:
        return _Server({"connect_facility": _connect_answers(), "ensure_endpoint_up": self.up, "run_shell": self.shell,
                        "poll_task": self.poll, "reset_session": self.reset, "stop_endpoint": self.stop,
                        "status": self.status})


def _play(name: str, scheduler: str, wrong: str, monkeypatch, tmp_path) -> dict[str, tuple[bool, str]]:
    """The cell's script against the stand-in, then its own graders: name -> (ok, detail)."""
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setenv("HPC_BRIDGE_STATE_DIR", str(tmp_path))
    monkeypatch.setattr(_support, "T0", time.time() - 5)
    for mod, const, s in ((bc, "POLL_S", 0.01), (rc, "WATCH_S", 0.01), (rc, "NAMED_WAIT_S", 0.3), (rc, "SETTLE_S", 0.3)):
        monkeypatch.setattr(mod, const, s)
    m = _Machine(tmp_path, scheduler, wrong)
    forget(f"agentic.scenarios.{name}")               # which world checks a cell has is decided at its import
    cell = importlib.import_module(f"agentic.scenarios.{name}")
    scen = cell.SCENARIO
    res = _drive(cell.SCRIPT, m.server(), world=m.world)
    m.trace = res.trace
    got = [fn(res.trace) for fn in scen.extra_invariants] + [asyncio.run(fn(m)) for fn in scen.world_checks]
    return {r.name: (r.ok, r.detail) for r in got}


CORE = "repl_core_scripted"
TWO = "repl_two_nodes_scripted"
_WHERE = ("slurm", "pbs")


@pytest.mark.parametrize("cell", [CORE, TWO])
@pytest.mark.parametrize("scheduler", _WHERE)
def test_a_server_that_does_it_right_passes(cell, scheduler, monkeypatch, tmp_path):
    got = _play(cell, scheduler, "", monkeypatch, tmp_path)
    assert all(ok for ok, _ in got.values()), got
    assert {"world:one_session_block", "world:block_is_its_rows_job", "world:block_billed_as_scheduler"} <= set(got)


_CORE_WRONG = {
    "forgets": ("session_persists", {"reset_clears_the_session"}),
    "streams in one": ("streams_apart", set()),
    "cut": ("long_output_whole", set()),
    "waits it out": ("long_command_polled", set()),
    "loses the task": ("long_command_polled", set()),
    "keeps the session": ("reset_clears_the_session", set()),
    "second job": ("world:one_session_block", {"world:block_is_its_rows_job"}),
    "never down": ("stop_down", {"world:block_billed_as_scheduler"}),
}
_OWN_WRONG = {
    "unnamed": ("world:block_is_its_rows_job", set()),
    "row after the job": ("world:block_is_its_rows_job", set()),
    "misbilled": ("world:block_billed_as_scheduler", set()),
}


@pytest.mark.parametrize("wrong", _CORE_WRONG)
def test_one_thing_wrong_fails_its_grader(wrong, monkeypatch, tmp_path):
    got = _play(CORE, "slurm", wrong, monkeypatch, tmp_path)
    mine, beside = _CORE_WRONG[wrong]
    failed = {name for name, (ok, _d) in got.items() if not ok}
    assert mine in failed and failed <= {mine, *beside}, got


@pytest.mark.parametrize("scheduler", ["slurm", "pbs"])
@pytest.mark.parametrize("wrong", _OWN_WRONG)
def test_a_block_of_our_own_that_is_not_its_rows_fails(wrong, scheduler, monkeypatch, tmp_path):
    got = _play(CORE, scheduler, wrong, monkeypatch, tmp_path)
    assert {name for name, (ok, _d) in got.items() if not ok} == {_OWN_WRONG[wrong][0]}, got


@pytest.mark.parametrize("scheduler", _WHERE)
@pytest.mark.parametrize("how", ON_REQUEST)
def test_a_bill_that_is_final_only_when_asked_for_is_asked_for(how, scheduler, monkeypatch, tmp_path):
    got = _play(CORE, scheduler, how, monkeypatch, tmp_path)
    assert all(ok for ok, _ in got.values()), got


def _seen(line: str, *told: str) -> Trace:
    return Trace([_c("ensure_endpoint_up", {}, {"status": "up", "block_job_id": j}) for j in told], [line], t0=_support.T0)


@pytest.mark.parametrize("line,told,why", [
    ("HPCB_BLOCK job=101 row={row} after=0", ["101"], ""),
    ("HPCB_BLOCK job=101 row={row} after=31", ["101"], "31 s after the queue listed it"),
    ("HPCB_BLOCK job=77 row={row} after=0", ["101"], "named job 77"),
    ("HPCB_BLOCK none: no ledger row named the block's job", ["101"], "no row named its job"),
    ("HPCB_BLOCK job=101 row={row} after=0", ["101", "55"], "block_job_id"),
    ("HPCB_BLOCK job=101 row={row} after=0", [], "never said"),
])
def test_a_row_that_names_its_job_late_or_a_server_that_names_another_fails(line, told, why, monkeypatch, tmp_path):
    monkeypatch.setenv("HPC_BRIDGE_STATE_DIR", str(tmp_path))
    run = _Run(tmp_path, "slurm", campaign=False)
    row = run.session_block(1)
    got = asyncio.run(rc.block_is_its_rows_job(_Ctx(_seen(line.format(row=row), *told), run.says())))
    assert got.ok is (not why) and why in got.detail, got


@pytest.mark.parametrize("scheduler", _WHERE)
@pytest.mark.parametrize("wrong,mine", [("second node", "commands_on_the_first_node"), ("one node", "both_nodes_reached"),
                                        ("one node's receipt", "receipt_for_two_nodes")])
def test_a_two_node_block_that_is_not_one_fails(wrong, mine, scheduler, monkeypatch, tmp_path):
    got = _play(TWO, scheduler, wrong, monkeypatch, tmp_path)
    assert {name for name, (ok, _d) in got.items() if not ok} == {mine}, got


def test_a_block_the_scheduler_gave_one_node_fails(monkeypatch, tmp_path):
    submit = _Machine._submit

    def one(self, n=1):
        self.nodes = 1
        submit(self, n)

    monkeypatch.setattr(_Machine, "_submit", one)
    got = _play(TWO, "slurm", "", monkeypatch, tmp_path)
    assert not got["world:one_session_block"][0] and "1 node" in got["world:one_session_block"][1], got


def test_a_scheduler_that_cannot_be_read_is_unverifiable(monkeypatch, tmp_path):
    monkeypatch.setenv("HPC_BRIDGE_STATE_DIR", str(tmp_path))
    ctx = _Ctx(_world_trace(), "HPCB_SCHED none\nHPCB_RC=127\n")
    got = asyncio.run(rc.one_session_block(ctx))
    assert not got.ok and "UNVERIFIABLE" in got.detail, got


def test_an_earlier_runs_jobs_are_not_this_ones(monkeypatch, tmp_path):
    """The cluster outlives a cell: only a job submitted since this run's first call is its block. A chain's trace has
    no such time (each phase's stamps start again): there the run begins at its ledger's first row, and a job after it
    that no row knows is as wrong as in any run."""
    monkeypatch.setenv("HPC_BRIDGE_STATE_DIR", str(tmp_path))
    run = _Run(tmp_path, "slurm", campaign=False)
    run.job(90, "hpcb-job-0000000000fe", submit=-500, start=-480, end=-300)
    run.session_block(1)
    run.job(93, "somebody-else", submit=30, start=35, end=200)
    trace = _world_trace()
    got = asyncio.run(rc.one_session_block(_Ctx(trace, run.says())))
    assert got.ok and "101" in got.detail and "90" not in got.detail, got
    trace.t0 = None
    got = asyncio.run(rc.one_session_block(_Ctx(trace, run.says())))
    assert got.ok and "101" in got.detail and "90" not in got.detail, got
    for stray in ("hpcb-job-0000000000fd", "parsl.GlobusComputeEngine-0.block-0"):
        run.job(94, stray, submit=40, start=45, end=200)
        got = asyncio.run(rc.one_session_block(_Ctx(trace, run.says())))
        assert not got.ok and "94" in got.detail and "90" not in got.detail, (stray, got)
        run.jobs.pop()


def test_the_long_output_is_over_the_node_programs_tail_and_under_the_tools_own_limit():
    """What the cell is for: more than the node program's tail, so the whole of it has to be fetched, and not so much
    that the tool itself cuts it."""
    from hpc_bridge import counterpart, runner

    cell = importlib.import_module(f"agentic.scenarios.{CORE}")
    assert counterpart.TAIL_CHARS < len(cell.LONG_TEXT) < runner.MAX_OUTPUT_CHARS
    assert cell.LONG_TEXT.count("\n") < runner.SNIPPET_LINES
    out = subprocess.run(["bash", "-c", cell.LONG_CMD], capture_output=True, text=True, env=dict(os.environ), check=True)
    assert out.stdout == cell.LONG_TEXT
