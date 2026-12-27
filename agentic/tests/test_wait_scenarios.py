"""The two `wait_for` scenarios, each driven whole against a stand-in server on a clock of its own: the server as the cell
expects it passes every gated grader and the world check, and one with a single fault fails exactly the graders that are
there to catch it. No server, no cluster, no waiting."""
from __future__ import annotations

import asyncio
from types import SimpleNamespace

import pytest

from agentic.harness import spec
from agentic.harness.checks import batch_checks as bc
from agentic.harness.checks import jobs_checks as jc
from agentic.harness.checks import wait_checks as wc
from agentic.harness.checks.invariants import ToolCall, Trace
from agentic.harness.operators.script_runner import ScriptAbort
from agentic.scenarios import wait_for_federated as two
from agentic.scenarios import wait_for_heterogeneous as one
from agentic.tests._support import BID, EID, T0, _Ctx, _gated_failures

JOB, NATIVE = "job-0123456789ab", "1001"
LOOK_S = 4.0            # how long after a thing's end the stand-in's looks find it


class _Standin(spec.ScriptOps):
    """hpc-bridge as the two scripts see it. `ends`: when each thing it started ends, on `now`, the only clock there is.
    `fault`: the one thing it does wrong."""

    def __init__(self, facility: str, fault: str = "") -> None:
        self.facility, self.ssh_host, self.fault = facility, "login", fault
        self.now = 0.0
        self.ends: dict[str, float] = {}
        self.rows: list[float] = []                             # when each of the batch's rows ends
        self.where: dict[str, str] = {}                         # which facility each thing is on
        self.printed: dict[str, str] = {}
        self.calls: list[ToolCall] = []
        self.texts: list[str] = []
        self.bound = facility

    # -- what a script does --
    async def call(self, tool, **args):
        began = self.now
        self.now += 0.2
        answer = getattr(self, "_" + tool)(args)
        c = ToolCall.of(f"mcp__hpc-bridge__{tool}", args, answer)
        c.t_call, c.t_result = began, self.now
        self.calls.append(c)
        return answer

    async def sleep(self, seconds):
        self.now += seconds

    def say(self, text):
        self.texts.append(text)

    def abort(self, reason):
        raise ScriptAbort(reason)

    def trace(self) -> Trace:
        return Trace(self.calls, self.texts, t0=T0)

    # -- the tools --
    def _connect_facility(self, a):
        self.bound = a["facility"]
        if a.get("ssh_host") and not a.get("details"):
            return {"phase": "proposed_facility_details", "proposed_details": {"ssh_host": "login", "env_setup": "x"}}
        return {"phase": "needs_account", "endpoint_id": EID, "facility": a["facility"]}

    def _ensure_endpoint_up(self, a):
        return {"status": "up", "endpoint_id": EID}

    def _stop_endpoint(self, a):
        return {"status": "draining" if a.get("facility") == two.FIRST else "down", "endpoint_id": EID}

    def _submit_job(self, a):
        self.ends[JOB], self.where[JOB] = self.now + one.JOB_S, self.bound
        return {"phase": "running", "job": self._job_row()}

    def _job_row(self):
        return {"job_id": JOB, "native_id": NATIVE, "state": "RUNNING", "source": "submit_job"}

    def _run_batch(self, a):
        self.rows = [self.now + 5 + row["s"] for row in a["rows"]]
        self.ends[BID], self.where[BID] = max(self.rows), self.bound
        return {"batch_id": BID, "phase": "admitting", "tasks": len(self.rows), "counts": {}, "sizing": {"cores": 1}}

    def _run_shell(self, a):
        seconds = int(a["command"].split("seq 1 ")[1].split(")")[0])
        tid = f"compute-{len(self.printed) + 1}"
        self.where[tid] = where = a.get("facility") or self.bound
        user = "hpcbmep" if where == two.FIRST and self.fault != "ran elsewhere" else "hpcbridge-test-00"
        start, self.ends[tid] = self.now, self.now + seconds
        lines = [f"line {n}" for n in range(1, seconds + 1)]
        self.printed[tid] = "\n".join([f"HPCB_BEGIN {user} {T0 + start:.0f}", *lines, f"HPCB_END {T0 + self.ends[tid]:.0f}", ""])
        # one asked for beside another is running while that one's call still waits: both start at the same time
        self.now += 0.0 if a.get("facility") == two.SECOND else 10.0
        return {"phase": "running", "task_id": tid}

    def _poll_task(self, a):
        out = self.printed[a["task_id"]]
        if self.fault == "output cut":
            out = "\n".join(out.splitlines()[-5:])
        return {"phase": "complete", "exit_code": 0, "stdout": out}

    def _status(self, a):
        if a["id"] == BID:
            left = [e for e in self.rows if e > self.now]
            rows = [{"index": i, "state": "done", "exit_code": 0, "tail": f"HPCB_ROW_END {T0 + e:.0f}\n"}
                    for i, e in enumerate(self.rows) if e <= self.now]
            return {"batch_id": BID, "phase": "admitting" if left else "done", "tasks": len(self.rows),
                    "counts": {"in_flight": len(left), "done": len(rows)}, "results": rows if a.get("detail") else []}
        wait_s = 0.0 if self.fault == "status does not wait" else a.get("wait_s") or 0.0
        if self.now < self.ends[JOB]:
            seen = self.ends[JOB] + LOOK_S
            self.now = min(self.now + wait_s, seen if self.fault != "status waits it out" else self.now + wait_s)
        return {"phase": "running" if self.now < self.ends[JOB] else "done", "job": self._job_row()}

    def _wait_for(self, a):
        ids, until = a["ids"], self.now + a["wait_s"]
        before = {x: self._over(x) for x in ids}
        watched = [x for x in ids if x in self.ends and not (self.fault == "one facility" and self.where[x] != self.bound)]
        news = [self.ends[x] + LOOK_S for x in watched if not before[x]]
        if self.fault == "a clean row is news":
            news += [e + LOOK_S for e in self.rows if BID in ids and e > self.now]
        unknown = [x for x in ids if x not in self.ends]
        first = max(news, default=until) if self.fault == "waits for all" else min(news, default=until)
        if (any(before.values()) and self.fault != "over waits") or (unknown and self.fault != "unknown waits"):
            pass                                                # there is something to say already
        elif self.fault == "to its limit" or first > until:
            self.now = until
        else:
            self.now = first
        items = [self._item(x, before.get(x)) for x in ids]
        woke = [x["id"] for x in items if x.get("done") or x.get("changed") or x.get("error")]
        if self.fault == "a clean row is news" and BID in ids and not woke and self.now < until:
            woke = [BID]
            next(x for x in items if x["id"] == BID)["changed"] = True
        if self.fault == "a quiet wait says changed" and not woke:
            return {"phase": "changed", "timed_out": False, "waited_s": 0.0, "woke": [], "items": items}
        return {"phase": "changed" if woke else "timed_out", "timed_out": not woke, "waited_s": 1.0, "woke": woke, "items": items}

    def _over(self, x):
        return x in self.ends and self.ends[x] <= self.now and self.fault != "never over"

    def _item(self, x, before):
        if x not in self.ends:
            return {"id": x, "kind": "job", "state": None, "done": False, "changed": False,
                    "error": None if self.fault == "unknown not said" else "unknown_id", "note": "no such id"}
        over = self._over(x)
        return {"id": x, "kind": x.partition("-")[0], "facility": self.bound if self.fault == "facility mixed up" else self.where[x],
                "state": "done" if over else "running", "done": over, "changed": over and not before}


def _run(monkeypatch, cell, facility: str, fault: str) -> _Standin:
    ops = _Standin(facility, fault)
    clock = SimpleNamespace(monotonic=lambda: ops.now, time=lambda: T0 + ops.now)
    for mod in (one, bc, jc):
        monkeypatch.setattr(mod, "time", clock)
    monkeypatch.setattr("agentic.harness.spec.time", clock)
    asyncio.run(cell.SCRIPT(ops))
    return ops


def _sacct(ops: _Standin, end: float | None = None) -> str:
    end = ops.ends[JOB] if end is None else end
    row = f"{NATIVE}|hpcb-{JOB}|COMPLETED|{T0 + 5:.0f}|{T0 + 6:.0f}|{T0 + end:.0f}|300|1|1G|cpu=1,mem=1G"
    return f"HPCB_SCHED slurm\n{row}\nHPCB_RC=0\nHPCB_SQUEUE_RC=0\n"


# ---- one facility: a command, a batch and a job ----------------------------------------------------------------------

def test_the_heterogeneous_cell_passes_on_the_server_it_expects(monkeypatch):
    ops = _run(monkeypatch, one, "fake-1", "")
    assert _gated_failures(one, ops.trace()) == {}
    got = asyncio.run(one.status_wait_ends_with_the_job(_Ctx(ops.trace(), _sacct(ops))))
    assert got.ok, got.detail


@pytest.mark.parametrize("fault, caught", [
    ("to its limit", {"task_ends_the_wait", "batch_ends_the_wait"}),
    ("waits for all", {"task_ends_the_wait", "batch_ends_the_wait"}),
    ("never over", {"task_ends_the_wait", "batch_ends_the_wait", "over_answers_at_once", "output_whole"}),
    ("a clean row is news", {"answers_add_up"}),
    ("over waits", {"over_answers_at_once"}),
    ("output cut", {"output_whole", "task_ends_the_wait"}),
    ("unknown waits", {"unknown_id_said"}),
    ("unknown not said", {"unknown_id_said"}),
    ("a quiet wait says changed", {"quiet_wait_times_out", "answers_add_up"}),
])
def test_a_wait_with_one_fault_fails_the_graders_that_are_there_for_it(monkeypatch, fault, caught):
    failed = _gated_failures(one, _run(monkeypatch, one, "fake-1", fault).trace())
    assert failed.keys() == caught, failed


@pytest.mark.parametrize("fault", ["status does not wait", "status waits it out"])
def test_a_status_that_does_not_end_with_the_job_fails_the_world_check(monkeypatch, fault):
    ops = _run(monkeypatch, one, "fake-1", fault)
    got = asyncio.run(one.status_wait_ends_with_the_job(_Ctx(ops.trace(), _sacct(ops))))
    assert not got.ok, got.detail
    assert _gated_failures(one, ops.trace()) == {}


def test_the_status_check_needs_the_schedulers_word_and_an_end_inside_the_wait(monkeypatch):
    ops = _run(monkeypatch, one, "fake-1", "")
    t, end = ops.trace(), ops.ends[JOB]
    for says in ("HPCB_SCHED slurm\nHPCB_RC=1\n",                       # it could not be asked
                 _sacct(ops).replace(NATIVE, "1002"),                    # it does not know the job
                 _sacct(ops, end - 60),                                  # over before the wait began
                 _sacct(ops, end + 30)):                                 # said done before its end
        assert not asyncio.run(one.status_wait_ends_with_the_job(_Ctx(t, says))).ok, says


def test_no_wait_at_all_fails_every_grader_of_it():
    t = Trace([], [], t0=T0)
    assert set(_gated_failures(one, t)) >= {"task_ends_the_wait", "batch_ends_the_wait", "over_answers_at_once",
                                            "output_whole", "unknown_id_said", "quiet_wait_times_out", "answers_add_up"}
    assert set(_gated_failures(two, t)) >= {"each_facility_named", "first_end_ends_the_wait", "second_end_ends_the_next"}


def test_a_server_without_wait_for_stops_the_script_there():
    ops = _Standin("fake-1")
    ops._wait_for = lambda a: {"is_error": True, "text": "Unknown tool: wait_for"}
    with pytest.raises(ScriptAbort, match="wait_for"):
        asyncio.run(wc.wait_for(ops, [JOB]))


# ---- two facilities --------------------------------------------------------------------------------------------------

def test_the_federated_cell_passes_on_the_server_it_expects(monkeypatch):
    assert _gated_failures(two, _run(monkeypatch, two, two.FIRST, "").trace()) == {}


@pytest.mark.parametrize("fault, caught", [
    ("one facility", {"first_end_ends_the_wait"}),              # only the default facility's things are looked at
    ("facility mixed up", {"each_facility_named"}),
    ("ran elsewhere", {"each_facility_named"}),
    ("to its limit", {"first_end_ends_the_wait", "second_end_ends_the_next"}),
    ("waits for all", {"first_end_ends_the_wait"}),
    ("output cut", {"output_whole", "each_facility_named", "first_end_ends_the_wait", "second_end_ends_the_next"}),
])
def test_a_federated_wait_with_one_fault_fails_the_graders_that_are_there_for_it(monkeypatch, fault, caught):
    failed = _gated_failures(two, _run(monkeypatch, two, two.FIRST, fault).trace())
    assert failed.keys() == caught, failed
