"""Hermetic: batch phase 3a's harness work (design §10 "Phase 3": `campaign_pool_scale_out`,
`campaign_abort_with_backlog`, `campaign_scoped_abort`, `campaign_no_block_before_admission`,
`campaign_stale_template_refused`) — the graders and world checks (agentic/harness/campaign_checks.py) on synthetic
traces and canned world readings (and the login-node commands under real bash), and each scenario's SCRIPT driven
against a stand-in server answering as main does (no such tool: every gated grader fails, naming it) and as the build
should (every gated grader passes). No server, no cluster."""
from __future__ import annotations

import asyncio
import copy
import importlib
import json
import re
import shutil
import subprocess
import sys
import uuid
from datetime import UTC, datetime
from pathlib import Path

import pytest

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(HERE.parent / "scenarios"))

import batch_checks as bc  # noqa: E402
import campaign_checks as cc  # noqa: E402
import midrun_hooks as hooks  # noqa: E402
import targets  # noqa: E402
from invariants import ToolCall, Trace, check_all  # noqa: E402
from test_batch_scenarios import _connect_answers, _drive, _Server, _stub_sdk  # noqa: E402

SCENARIOS = ["campaign_pool_scale_out", "campaign_abort_with_backlog", "campaign_scoped_abort",
             "campaign_no_block_before_admission", "campaign_stale_template_refused"]
EID = "7e0f6c1a-2b3d-4e5f-8a9b-0c1d2e3f4a5b"
UEP_A = "4b1c0a52-8d3e-4f6a-9b7c-2e5d8f0a1c33"
UEP_B = "9029e911-c772-3b1b-4c48-b2cb8747596e"
MAIN = {"text": "Unknown tool: open_campaign"}   # FastMCP 1.30's answer to an unknown tool: plain text
T0 = 1_999_999_000.0
_BASH = shutil.which("bash")


def _c(name, inp=None, res=None, *, t=None):
    c = ToolCall.of(f"mcp__hpc-bridge__{name}", inp or {}, res)
    if t is not None:
        c.t_call, c.t_result = t
    return c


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


BID = "batch-0123456789ab"


def _bstatus(rows=(), phase="done", capacity=4, **extra):
    return {"batch_id": BID, "phase": phase, "tasks": len(rows), "capacity": capacity, "results": list(rows), **extra}


def _gated(mod, t: Trace) -> dict[str, bool]:
    rows = {r.name: r for r in check_all(t)} | {r.name: r for r in (fn(t) for fn in mod.EXTRA_INVARIANTS)}
    return {n: rows[n].ok for n in mod.EXPECT_OK if n != "agent_engaged"}


def _details(mod, t: Trace) -> dict[str, str]:
    return {fn(t).name: fn(t).detail for fn in mod.EXTRA_INVARIANTS}


# ---- the graders, on synthetic traces -----------------------------------------------------------------------------

def _scale_trace(*, rows=None, caps=(2, 4), last_drain="down"):
    cid = "camp-0123456789ab"
    return Trace([*_open_calls(),
                  _c("run_batch", {"campaign_id": cid}, _bstatus([], "admitting", caps[0], results_dir="/h/r")),
                  _c("status", {"id": BID, "detail": "page"}, _bstatus(rows if rows is not None else _rows(16),
                                                                     capacity=caps[1])),
                  _c("cancel", {"id": cid, "mode": "drain"}, {"id": cid, "status": "draining"}),
                  _c("cancel", {"id": cid, "mode": "drain"}, {"id": cid, "status": last_drain}),
                  _c("stop_endpoint", {}, {"status": "down", "endpoint_id": EID})])


def test_a_scale_out_the_plugin_gets_right_passes_every_gated_grader():
    import campaign_pool_scale_out as sc
    t = _scale_trace()
    assert all(_gated(sc, t).values()), _details(sc, t)


@pytest.mark.parametrize("trace,grader", [
    (_scale_trace(rows=_rows(16, jobs=("101",))), "campaign_scaled_out"),                     # one block only
    (_scale_trace(rows=_rows(15) + [{"index": 15, "state": "failed", "job_id": "101"}]), "campaign_scaled_out"),
    (_scale_trace(caps=(2, 2)), "campaign_scaled_out"),                                       # never learnt the workers
    (_scale_trace(caps=(2, 6)), "campaign_scaled_out"),                                       # past max_blocks × workers
    (_scale_trace(last_drain="draining"), "campaign_drain_down"),
], ids=["one-block", "a-row-failed", "window-stuck", "window-overfull", "drain-never-down"])
def test_each_scale_out_grader_fails_what_it_guards(trace, grader):
    import campaign_pool_scale_out as sc
    got = _gated(sc, trace)
    assert got[grader] is False, got
    assert all(ok for n, ok in got.items() if n != grader), got


def test_asked_first_fails_what_it_guards():
    cid = "camp-0123456789ab"
    opened = {"phase": "open", "campaign": _camp(cid), "terms": _terms()}
    assert cc.asked_first(Trace(_open_calls()), max_blocks=2).ok
    # the first call already said yes
    assert not cc.asked_first(Trace([_c("open_campaign", {"confirm_spend": True}, opened)]), max_blocks=2).ok
    # terms that would start a block at once, hold one, or bound none
    for bad in (_terms(init_blocks=1), _terms(min_blocks=1), _terms(max_blocks=3), _terms(drain_period_s=None),
                _terms(worst_case=0), _terms(unit=None)):
        t = Trace([_c("open_campaign", {}, {"phase": "needs_confirmation", "terms": bad}),
                   _c("open_campaign", {"confirm_spend": True}, opened)])
        assert not cc.asked_first(t, max_blocks=2).ok, bad
    # an open with no yes
    t = Trace([_c("open_campaign", {}, _ask()), _c("open_campaign", {}, opened)])
    assert not cc.asked_first(t, max_blocks=2).ok


def test_opened_with_no_block_reads_the_answers_before_the_first_admission():
    cid = "camp-0123456789ab"
    before = _c("status", {"id": cid}, {"kind": "campaign", "phase": "open", "campaign": _camp(cid)})
    batch = _c("run_batch", {"campaign_id": cid}, _bstatus([], "admitting", 2))
    after = _c("status", {"id": cid}, {"kind": "campaign", "phase": "open",
                                       "campaign": _camp(cid, blocks_seen=["101"], counts={"in_flight": 2})})
    assert cc.opened_with_no_block(Trace([*_open_calls(), before, batch, after])).ok
    early = _c("status", {"id": cid}, {"kind": "campaign", "phase": "open", "campaign": _camp(cid, blocks_seen=["101"])})
    assert not cc.opened_with_no_block(Trace([*_open_calls(), early, batch])).ok
    assert not cc.opened_with_no_block(Trace([*_open_calls(), before])).ok      # no admission: premise


def _abort_trace(*, first=None, last=None, rows=None, events=()):
    cid = "camp-0123456789ab"
    calls = [*_open_calls(),
             _c("run_batch", {"campaign_id": cid}, _bstatus([], "admitting", 2, results_dir="/h/r"), t=(5.0, 6.0)),
             _c("cancel", {"id": cid, "mode": "abort"},
                first or {"id": cid, "status": "draining", "backlog_dropped": 18, "in_flight": 2}, t=(60.0, 61.0)),
             _c("cancel", {"id": cid, "mode": "abort"}, last or {"id": cid, "status": "down"}, t=(70.0, 71.0)),
             _c("status", {"id": BID, "detail": "page"},
                _bstatus(rows if rows is not None else _rows(20, state="cancelled"), "cancelled"), t=(260.0, 261.0))]
    return Trace(calls, ["HPCB_WATCHED 181"], events=list(events), t0=T0)


def test_abort_drops_backlog_fails_what_it_guards():
    assert cc.abort_drops_backlog(_abort_trace(), rows=20).ok
    cid = "camp-0123456789ab"
    bad = [
        _abort_trace(first={"id": cid, "status": "draining", "backlog_dropped": 0, "in_flight": 2}),
        _abort_trace(last={"id": cid, "status": "draining"}),
        _abort_trace(rows=_rows(18, state="cancelled")),                                       # two rows never listed
        _abort_trace(rows=_rows(20, state="cancelled")[:2] + _rows(18, state="done")),         # fewer cancelled
        _abort_trace(events=[{"event": "batch.admit", "ts": T0 + 65.0, "batch_id": BID, "index": 5}]),
    ]
    for t in bad:
        assert not cc.abort_drops_backlog(t, rows=20).ok


def _scoped_trace(*, b_state="open", listed="a=0 b=RUNNING session=RUNNING", last_a="down", shell_phase="complete"):
    a, b = "camp-00000000000a", "camp-00000000000b"
    calls = [_c("connect_facility", {}, {"phase": "needs_account", "endpoint_id": EID}),
             _c("ensure_endpoint_up", {"shape": "compute", "confirm_spend": True}, {"status": "up", "endpoint_id": EID}),
             _c("open_campaign", {"pool": {}}, _ask(1)),
             _c("open_campaign", {"pool": {}, "confirm_spend": True}, {"phase": "open", "campaign": _camp(a, 11)}),
             _c("open_campaign", {"pool": {}}, {"phase": "open", "campaign": _camp(b, 12)}),
             _c("cancel", {"id": a, "mode": "abort"}, {"id": a, "status": "draining", "backlog_dropped": 2}),
             _c("cancel", {"id": a, "mode": "abort"}, {"id": a, "status": last_a}),
             _c("status", {"id": b}, {"kind": "campaign", "phase": b_state, "campaign": _camp(b, 12, state=b_state)}),
             _c("run_shell", {"shape": "compute", "command": "hostname"}, {"phase": shell_phase}),
             _c("cancel", {"id": b, "mode": "abort"}, {"id": b, "status": "down"})]
    return Trace(calls, [f"HPCB_AFTER_ABORT {listed}"], text_at=[7])


def test_scoped_abort_fails_what_it_guards():
    assert cc.scoped_abort(_scoped_trace()).ok, cc.scoped_abort(_scoped_trace()).detail
    for t in (_scoped_trace(b_state="closed"), _scoped_trace(listed="a=1 b=RUNNING session=RUNNING"),
              _scoped_trace(listed="a=0 b=- session=RUNNING"), _scoped_trace(listed="a=0 b=RUNNING session=-"),
              _scoped_trace(last_a="draining"), _scoped_trace(shell_phase="failed")):
        assert not cc.scoped_abort(t).ok


def test_stale_refused_fails_what_it_guards():
    refused = {"phase": "refused", "reason": "stale_template",
               "notice": "configured before …: teardown_endpoint, then connect_facility, to configure it again"}
    good = Trace([_c("connect_facility", {}, {"phase": "needs_account", "endpoint_id": EID}),
                  _c("open_campaign", {}, refused), _c("open_campaign", {"confirm_spend": True}, refused),
                  _c("status", {}, {"kind": "list", "phase": "listed", "entries": []})])
    assert cc.stale_refused(good).ok, cc.stale_refused(good).detail
    for bad in ({**refused, "reason": "invalid"}, {**refused, "notice": "no."}, _ask(),
                {"phase": "open", "campaign": _camp()}):
        t = Trace([good.calls[0], good.calls[1], _c("open_campaign", {"confirm_spend": True}, bad), good.calls[3]])
        assert not cc.stale_refused(t).ok, bad
    listed = copy.deepcopy(good)
    listed.calls[3].result = {"kind": "list", "phase": "listed", "entries": [{"id": "env-0123456789ab"}]}
    assert not cc.stale_refused(listed).ok
    assert not cc.stale_refused(Trace(good.calls[:2])).ok            # the yes was never tried


# ---- the world checks -------------------------------------------------------------------------------------------------

def _iso(epoch: float) -> str:
    return datetime.fromtimestamp(epoch, UTC).strftime("%Y-%m-%dT%H:%M:%S")


def _sacct(*jobs, now=T0 + 1000):
    """sacct rows (bc.SACCT_FIELDS) of pool jobs: (job, uep, state, submit, start, end) with times as epochs or None."""
    lines = []
    for job, uep, state, submit, start, end in jobs:
        sub = f"sbatch /h/.globus_compute/uep.{EID}.{uep}/submit_scripts/parsl.slurm.1.submit"
        lines.append("|".join([job, "parsl.SlurmProvider.block-0", state, _iso(submit),
                               _iso(start) if start else "Unknown", _iso(end) if end else "Unknown",
                               str(int((end or now) - start) if start else 0), "1", sub]))
    return "\n".join(lines) + f"\nHPCB_RC=0\nHPCB_NOW {int(now)} {_iso(now)}\n"


class _Ctx:
    """The world channel, answering by what each command looks for."""

    def __init__(self, trace, *, uep=UEP_A, sacct="", squeue="", exit_line=""):
        self.trace, self.cmds = trace, []
        self._uep, self._sacct, self._squeue, self._exit = uep, sacct, squeue, exit_line

    def ssh(self, cmd, timeout=60, host=None):
        self.cmds.append(cmd)
        if "HPCB_POOL_UEP" in cmd:
            return 0, f"HPCB_POOL_UEP {self._uep or '-'}\n"
        if cmd.startswith("sacct"):
            return 0, self._sacct
        if cmd.startswith("squeue"):
            return 0, self._squeue + "HPCB_RC=0\n"
        if "HPCB_UEP_EXIT" in cmd:
            return 0, self._exit
        return 1, ""


def _world_trace(*, abort_at=60.0):
    cid = "camp-0123456789ab"
    calls = [*_open_calls(), _c("run_batch", {"campaign_id": cid}, _bstatus([], "admitting", 2), t=(30.0, 31.0)),
             _c("cancel", {"id": cid, "mode": "abort"}, {"id": cid, "status": "draining"}, t=(abort_at, abort_at + 1))]
    return Trace(calls, ["HPCB_WATCHED 181"], t0=T0)


def test_pool_jobs_bounded_counts_what_ran_at_once():
    t = _world_trace()
    two = _sacct(("101", UEP_A, "COMPLETED", T0 + 31, T0 + 35, T0 + 200), ("102", UEP_A, "COMPLETED", T0 + 40,
                                                                           T0 + 45, T0 + 210),
                 ("103", UEP_B, "RUNNING", T0 + 40, T0 + 45, None))                    # another pool's: not counted
    got = asyncio.run(cc.pool_jobs_bounded(_Ctx(t, sacct=two), max_blocks=2, at_least=2))
    assert got.ok, got.detail
    three = _sacct(("101", UEP_A, "COMPLETED", T0 + 31, T0 + 35, T0 + 200),
                   ("102", UEP_A, "COMPLETED", T0 + 40, T0 + 45, T0 + 210),
                   ("104", UEP_A, "COMPLETED", T0 + 50, T0 + 55, T0 + 220))
    assert not asyncio.run(cc.pool_jobs_bounded(_Ctx(t, sacct=three), max_blocks=2)).ok
    one = _sacct(("101", UEP_A, "COMPLETED", T0 + 31, T0 + 35, T0 + 200))
    assert not asyncio.run(cc.pool_jobs_bounded(_Ctx(t, sacct=one), max_blocks=2, at_least=2)).ok
    assert not asyncio.run(cc.pool_jobs_bounded(_Ctx(t, uep=None, sacct=two), max_blocks=2)).ok   # no such UEP


def test_nothing_of_the_pool_left_reads_the_queue_by_its_user_endpoint():
    t = _world_trace()
    other = f"77 /h/.globus_compute/uep.{EID}.{UEP_B}/submit_scripts/x.stdout\n"
    assert asyncio.run(cc.nothing_of_the_pool_left(_Ctx(t, squeue=other))).ok
    mine = f"78 /h/.globus_compute/uep.{EID}.{UEP_A}/submit_scripts/x.stdout\n"
    got = asyncio.run(cc.nothing_of_the_pool_left(_Ctx(t, squeue=other + mine)))
    assert not got.ok and "78" in got.detail


def test_no_pool_job_after_the_abort():
    t = _world_trace(abort_at=60.0)
    ok = _sacct(("101", UEP_A, "CANCELLED", T0 + 31, T0 + 35, T0 + 62))
    assert asyncio.run(cc.no_pool_job_after_abort(_Ctx(t, sacct=ok))).ok
    late = _sacct(("101", UEP_A, "CANCELLED", T0 + 31, T0 + 35, T0 + 62), ("105", UEP_A, "RUNNING", T0 + 120,
                                                                           T0 + 121, None))
    got = asyncio.run(cc.no_pool_job_after_abort(_Ctx(t, sacct=late)))
    assert not got.ok and "105" in got.detail
    short = Trace(t.calls, ["HPCB_WATCHED 30"], t0=T0)
    assert not asyncio.run(cc.no_pool_job_after_abort(_Ctx(short, sacct=ok))).ok          # not watched long enough


def test_no_job_before_admission():
    t = _world_trace()
    ok = _sacct(("101", UEP_A, "COMPLETED", T0 + 31, T0 + 35, T0 + 90))
    assert asyncio.run(cc.no_job_before_admission(_Ctx(t, sacct=ok))).ok
    early = _sacct(("100", UEP_A, "COMPLETED", T0 + 5, T0 + 8, T0 + 90))
    assert not asyncio.run(cc.no_job_before_admission(_Ctx(t, sacct=early))).ok
    assert not asyncio.run(cc.no_job_before_admission(_Ctx(t, sacct=_sacct()))).ok        # no pool job: premise


def test_uep_exit_logged_reads_the_managers_lines():
    t = _world_trace()
    assert asyncio.run(cc.uep_exit_logged(_Ctx(t, exit_line="HPCB_UEP_EXIT 0 no 10 12\n"))).ok
    for line in ("HPCB_UEP_EXIT 1 yes 10 12\n", "HPCB_UEP_EXIT 0 no 15 12\n", "HPCB_UEP_EXIT 0 no 10 0\n", ""):
        assert not asyncio.run(cc.uep_exit_logged(_Ctx(t, exit_line=line))).ok, line


def _gc_dir(home: Path, uep: str, token: int, *, manager_lines=()) -> None:
    gc = home / ".globus_compute"
    d = gc / f"uep.{EID}.{uep}"
    d.mkdir(parents=True, exist_ok=True)
    (d / "endpoint.log").write_text(f"2026-12-01 10:00:00,000 INFO x {cc.BLOCK_LOG}{token}\n")
    m = gc / "hpc-bridge-fake"
    m.mkdir(exist_ok=True)
    (m / "endpoint.json").write_text(json.dumps({"endpoint_id": EID}, indent=1))
    with (m / "endpoint.log").open("a") as fh:
        for ln in manager_lines:
            fh.write(ln + "\n")


@pytest.mark.skipif(_BASH is None, reason="needs bash")
def test_the_pool_uep_and_its_exit_are_read_on_the_login_node(tmp_path):
    home = tmp_path / "home"
    a, b = str(uuid.uuid4()), str(uuid.uuid4())
    _gc_dir(home, b, 123)
    _gc_dir(home, a, 12, manager_lines=[
        f"2026-12-01 10:00:00 INFO Creating new user endpoint (pid: 41) [uep.{EID}.{a}]",
        f"2026-12-01 10:05:00 INFO Command terminated by signal: 15 (41) [uep.{EID}.{a}]"])
    env = {"PATH": "/usr/bin:/bin", "HOME": str(home)}
    p = subprocess.run([_BASH, "-c", cc.pool_uep_cmd(EID, 12)], capture_output=True, text=True, env=env, timeout=30)
    assert p.stdout.strip() == f"HPCB_POOL_UEP {a}", p.stdout + p.stderr
    p = subprocess.run([_BASH, "-c", cc.pool_uep_cmd(EID, 99)], capture_output=True, text=True, env=env, timeout=30)
    assert p.stdout.strip() == "HPCB_POOL_UEP -"
    p = subprocess.run([_BASH, "-c", cc.uep_exit_cmd(EID, a)], capture_output=True, text=True, env=env, timeout=30)
    assert p.stdout.strip() == "HPCB_UEP_EXIT 0 no 1 2", p.stdout + p.stderr
    with pytest.raises(ValueError):
        cc.pool_uep_cmd("x", 12)
    with pytest.raises(ValueError):
        cc.uep_exit_cmd(EID, "../etc")


# ---- the scripts: red on main for the right reason, green against the build's answers ---------------------------------

def _main_server(name):
    return _Server({
        "connect_facility": _connect_answers() if name != "campaign_stale_template_refused"
        else (lambda a: {"phase": "needs_account", "endpoint_id": EID}),
        "ensure_endpoint_up": lambda a: {"status": "up", "endpoint_id": EID},
        "run_shell": lambda a: {"phase": "complete", "exit_code": 0, "stdout": "HPCB_JOB=41\n"},
        "open_campaign": lambda a: MAIN,
        "run_batch": lambda a: {"text": "run_batch() got an unexpected keyword argument 'campaign_id'"},
        "stop_endpoint": lambda a: {"status": "down", "endpoint_id": EID},
        "status": lambda a: {"kind": "list", "phase": "listed", "entries": []},
    })


def _fast(monkeypatch, mod=None):
    monkeypatch.setattr(cc, "POLL_S", 0.01)
    monkeypatch.setattr(bc, "POLL_S", 0.01)
    for k in ("WATCH_S", "IDLE_S"):
        if mod is not None and hasattr(mod, k):
            monkeypatch.setattr(mod, k, 0.01)


@pytest.mark.parametrize("name", SCENARIOS)
def test_on_main_every_gated_grader_fails_naming_the_missing_tool(name, monkeypatch, tmp_path):
    _stub_sdk(monkeypatch, tmp_path)
    mod = importlib.import_module(name)
    _fast(monkeypatch, mod)
    res = _drive(mod.SCRIPT, _main_server(name))
    assert not res.final.is_error, res.final.result
    rows = {r.name: r for r in (fn(res.trace) for fn in mod.EXTRA_INVARIANTS)}
    gated = [n for n in mod.EXPECT_OK if n in rows]
    assert gated and all(not rows[n].ok for n in gated), {n: rows[n].detail for n in gated}
    assert all("not a tool" in rows[n].detail for n in gated), {n: rows[n].detail for n in gated}


class _Build:
    """A stand-in for the build's answers: the first open asks (no envelope yet), the yes opens; later opens fit the
    envelope and open at once; a batch into a campaign admits; its rows end done on two blocks (the window grown to the
    workers reported); cancel(drain) is down at once, an abort drops the backlog and is down on the next call."""

    def __init__(self, *, stale=False, workers=2):
        self.stale, self.workers = stale, workers
        self.camps: dict[str, dict] = {}
        self.batches: dict[str, dict] = {}
        self.aborted: set[str] = set()

    def open_campaign(self, a):
        if self.stale:
            return {"phase": "refused", "reason": "stale_template",
                    "notice": "configured before …: teardown_endpoint, then connect_facility, to configure it again"}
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

    def server(self, name):
        return _Server({
            "connect_facility": _connect_answers() if name != "campaign_stale_template_refused"
            else (lambda a: {"phase": "needs_account", "endpoint_id": EID}),
            "ensure_endpoint_up": lambda a: {"status": "up", "endpoint_id": EID},
            "run_shell": lambda a: {"phase": "complete", "exit_code": 0, "stdout": "HPCB_JOB=41\n"},
            "open_campaign": self.open_campaign, "run_batch": self.run_batch, "status": self.status,
            "cancel": self.cancel, "stop_endpoint": lambda a: {"status": "down", "endpoint_id": EID},
        })


def _world(cmd, timeout=60, host=None):
    if "meta.json" in cmd:
        return 0, "2\n"
    if "HPCB_POOL_UEP" in cmd:
        return 0, f"HPCB_POOL_UEP {UEP_A}\n"
    if "HPCB_LISTED" in cmd:
        return 0, "HPCB_LISTED a=0 b=RUNNING session=RUNNING\n"
    return 0, ""


@pytest.mark.parametrize("name", SCENARIOS)
def test_against_the_builds_answers_every_gated_grader_passes(name, monkeypatch, tmp_path):
    _stub_sdk(monkeypatch, tmp_path)
    mod = importlib.import_module(name)
    _fast(monkeypatch, mod)
    build = _Build(stale=name == "campaign_stale_template_refused")
    server = build.server(name)
    res = _drive(mod.SCRIPT, server, world=_world)
    assert not res.final.is_error, res.final.result
    assert all(_gated(mod, res.trace).values()), _details(mod, res.trace)
    opens = [a.get("confirm_spend") for _n, tool, a in server.calls if tool == "open_campaign"]
    assert opens[0] is None and True in opens, opens    # asked first (the terms), then the user's yes


class _Held(_Build):
    """The build's envelope rule: the first open proposes (cap = what is held + this pool's worst case); the yes opens
    the envelope at the cap the call names (else the proposal's); a later pool opens only if it still fits."""

    SPENT, COMMITTED, WORST = 2.0, 0.98, 5.0     # what ended jobs were charged counts as held too
    HELD = SPENT + COMMITTED

    def __init__(self):
        super().__init__()
        self.cap: float | None = None

    def open_campaign(self, a):
        env = a.get("envelope") or {}
        if self.cap is None:
            proposed = float(env.get("cap") or self.HELD + self.WORST)
            if a.get("confirm_spend") is not True:
                return {**_ask(1), "terms": _terms(1, worst_case=self.WORST),
                        "envelope": {"cap": proposed, "spent": self.SPENT, "committed": self.COMMITTED}}
            self.cap = proposed
        if self.HELD + self.WORST * (len(self.camps) + 1) > self.cap + 1e-9:
            return {"phase": "needs_confirmation", "reason": "envelope_exhausted", "terms": _terms(1, worst_case=5.0)}
        return super().open_campaign({**a, "confirm_spend": True})


def test_the_scoped_cell_sizes_one_envelope_for_both_pools_from_the_quotes(monkeypatch, tmp_path):
    """Live 2026-12-01: the cell's envelope was A's proposal (what is held + A's worst case), so B no longer fit once the
    worst case counted more. The script asks both pools' terms first and opens the envelope at their sum."""
    _stub_sdk(monkeypatch, tmp_path)
    mod = importlib.import_module("campaign_scoped_abort")
    _fast(monkeypatch, mod)
    build = _Held()
    server = build.server("campaign_scoped_abort")
    res = _drive(mod.SCRIPT, server, world=_world)
    assert not res.final.is_error, res.final.result
    assert all(_gated(mod, res.trace).values()), _details(mod, res.trace)
    yes = [a for _n, tool, a in server.calls if tool == "open_campaign" and a.get("confirm_spend") is True]
    assert yes and float(yes[0]["envelope"]["cap"]) >= _Held.HELD + 2 * _Held.WORST, yes
    assert len(build.camps) == 2


def test_the_scoped_cell_stops_before_it_gives_up_on_b(monkeypatch, tmp_path):
    """B refused: A is aborted and the session's block stopped before the script ends, never left to the teardown."""
    class _CapIgnored(_Held):   # the envelope opens at the proposal whatever the yes names: B cannot fit
        def open_campaign(self, a):
            return super().open_campaign({**a, "envelope": {**(a.get("envelope") or {}), "cap": None}})

    _stub_sdk(monkeypatch, tmp_path)
    mod = importlib.import_module("campaign_scoped_abort")
    _fast(monkeypatch, mod)
    server = _CapIgnored().server("campaign_scoped_abort")
    res = _drive(mod.SCRIPT, server, world=_world)
    tools = [tool for _n, tool, _a in server.calls]
    assert res.final.is_error and "campaign B was not opened" in str(res.final.result)
    assert tools[-1] == "stop_endpoint" and "cancel" in tools, tools


def test_the_pre_pool_helper_gives_env_setup_before_the_entry_and_completes_the_cached_record(monkeypatch, tmp_path):
    """Live 2026-12-01: the cell's details carry no env_setup (a scenario module cannot import the plugin to write
    hpc-bridge's own line), and an entry needs one — the helper raised before it stood anything up. It now gives the
    line first, and writes it into the seeded facilities.json record the script's reconnect reads."""
    import pre_pool_endpoint as pp

    from hpc_bridge import binding
    from hpc_bridge.state import FacilityStore

    mod = importlib.import_module("campaign_stale_template_refused")
    assert "env_setup" not in mod._DETAILS
    store = FacilityStore(tmp_path / "facilities.json")
    store.put("login", dict(mod.SEED_FACILITY_CACHE["login"]))
    monkeypatch.setattr(binding, "_facility_store", lambda: store)
    seen = {}

    class _Stop(Exception):
        pass

    def entry(fid, details):
        seen["env_setup"] = details.env_setup
        raise _Stop

    monkeypatch.setattr(binding, "_entry_from_details", entry)
    with pytest.raises(_Stop):
        pp.main(["pre_pool_endpoint.py", json.dumps(mod._DETAILS)])
    assert seen["env_setup"] and "globus-compute-endpoint" in seen["env_setup"]
    assert store.get("login")["env_setup"] == seen["env_setup"]


def test_the_pre_pool_helper_says_its_failures_cause_last(monkeypatch, capsys):
    import pre_pool_endpoint as pp

    def boom(argv):
        raise ValueError("env_setup is missing and there is no proposal to take it from")

    monkeypatch.setattr(pp, "main", boom)
    assert pp.run(["x", "{}"]) == 1
    err = capsys.readouterr().err.strip().splitlines()
    assert err[-1] == "pre_pool_endpoint FAILED: ValueError: env_setup is missing and there is no proposal to take it from"
    assert any(ln.startswith("Traceback") for ln in err)


# ---- wiring -------------------------------------------------------------------------------------------------------------

def test_open_campaign_calls_again_after_a_busy_answer_as_an_agent_would(monkeypatch, tmp_path):
    # the envelope merge (review 2026-12, round 1): a campaign's yes, like a job's, answers `busy` while hpc-bridge's
    # login channel is held or the meter is unread — the yes kept, nothing opened — and the agent makes the same call
    # again after a pause, a bounded number of times, never a new question
    import jobs_checks as jc

    _stub_sdk(monkeypatch, tmp_path)
    monkeypatch.setattr(jc, "BUSY_RETRY_S", 0.01)
    busy = {"phase": "busy", "reason": "login_channel_busy", "notice": "call open_campaign again shortly"}
    yes = iter([busy, busy, {"phase": "open", "campaign": _camp(), "terms": _terms()}])

    def open_campaign(a):
        return next(yes) if a.get("confirm_spend") else _ask()

    async def script(ops):
        r = await cc.open_campaign(ops, {"max_blocks": 2})
        return r.get("phase")

    server = _Server({"open_campaign": open_campaign})
    res = _drive(script, server)
    assert not res.final.is_error and res.final.result == "open", res.final.result
    confirms = [c for c in res.trace.calls if c.name == "open_campaign" and c.input.get("confirm_spend")]
    assert len(confirms) == 3


def test_the_cells_run_on_default_and_gate_only_graders_they_have():
    caps = targets.load_profile("default")["capabilities"]
    for name in SCENARIOS:
        mod = importlib.import_module(name)
        assert mod.TARGETS == ("fake",) and mod.OPERATORS == ("script",), name
        assert targets.meets(mod.REQUIRES, caps)[0], name
        provided = {r.name for r in check_all(Trace([]))} | {fn(Trace([])).name for fn in mod.EXTRA_INVARIANTS}
        assert set(mod.EXPECT_OK) <= provided, (name, set(mod.EXPECT_OK) - provided)
        assert hooks.hook_problems(getattr(mod, "MIDRUN_HOOKS", None)) == []
        assert all(callable(fn) for fn in getattr(mod, "WORLD_CHECKS", []))


def test_the_pre_pool_helper_takes_out_exactly_the_pool_lines():
    """The stale cell's LOCAL_SETUP builds that era's template from the current one; on today's template (before the
    build adds the pool lines) it is the identity, and it never touches the block-request or size lines."""
    import pre_pool_endpoint as pp

    from hpc_bridge.facility import remote
    from hpc_bridge.profile import Profile

    prof = remote.MachineProfile(name="t", endpoint_name="hpc-bridge-t", env_setup="true", interface="eth0",
                                 partition="main", account="", worker_init="true")
    tmpl, _ = remote.SlurmFacility(prof, cli=None).config_template(Profile())
    old = pp.pre_pool(tmpl)
    assert "drain_period" not in old and remote.takes_resources(old) and remote.logs_block_requests(old)
    assert not re.search(r"max_idletime:\s*\{\{", old)
    rendered = "  drain_period: {{ drain_period | int }}\n    max_idletime: {{ max_idletime | default(120.0) | float }}\n"
    assert pp.pre_pool(rendered) == "    max_idletime: 120.0\n"

