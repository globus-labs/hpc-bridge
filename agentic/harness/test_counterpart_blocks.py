"""Hermetic: the campaign graders' second way to find a pool's blocks (counterpart_blocks.py), for a run whose servers
have HPC_BRIDGE_COUNTERPART_POOL on: the scheduler's jobs named `hpcb-job-<12 hex>`, joined to the ledger's
`campaign_block` rows. Every ledger here is the product's own schema with rows written by the test; what the scheduler
says is canned, as Slurm's sacct + squeue and as PBS's qstat JSON. Each world check has a pass and each failure, on both
schedulers. The first way (a pool on a user endpoint) is test_campaign_scenarios.py's. A session's
block, read from the same two records: test_own_jobs.py."""
from __future__ import annotations

import asyncio
import importlib
import json
import shutil
import sqlite3
import subprocess
import sys
import time
from pathlib import Path

import pytest

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(HERE.parent / "scenarios"))

import batch_checks as bc  # noqa: E402
import campaign_checks as cc  # noqa: E402
import counterpart_blocks as cb  # noqa: E402
import jobs_checks as jc  # noqa: E402
import own_jobs  # noqa: E402
import targets  # noqa: E402
from invariants import Trace  # noqa: E402
from test_batch_scenarios import _drive, _Server, _stub_sdk  # noqa: E402
from test_campaign_scenarios import (  # noqa: E402
    EID,
    T0,
    _ask,
    _Build,
    _c,
    _camp,
    _details,
    _fast,
    _gated,
    _open_calls,
    _terms,
    _world_trace,
)

CID, ENV, RESERVED = "camp-0123456789ab", "env-0123456789ab", "job-0000000000c1"
CID_B, RESERVED_B = "camp-00000000000b", "job-0000000000c2"
BILLING, RATE = 4.0, 4.0          # what sacct says a block bills per hour, and the ledger row's rate
_BASH = shutil.which("bash")


# ---- one run: its ledger, and what the scheduler says -------------------------------------------------------------------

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
    """The world channel: the scheduler's listing, and nothing else — the second way reads no user endpoint."""

    def __init__(self, trace: Trace, says: str, rc: int = 0):
        self.trace, self.says, self.rc, self.cmds = trace, says, rc, []

    def ssh(self, cmd, timeout=60, host=None):
        self.cmds.append(cmd)
        return (self.rc, self.says) if "HPCB_SCHED" in cmd else (1, "no such reading under the flag")


@pytest.fixture(params=["slurm", "pbs"])
def run(request, tmp_path, monkeypatch) -> _Run:
    monkeypatch.setenv("HPC_BRIDGE_STATE_DIR", str(tmp_path))
    monkeypatch.setenv("HPCB_COUNTERPART_POOL", "1")
    monkeypatch.setenv("HPCB_TARGET_CAPS", json.dumps(_caps("stewards" if request.param == "slurm" else "stewards_pbs")))
    return _Run(tmp_path, request.param)


def _caps(profile: str) -> dict:
    return targets.load_profile(profile)["capabilities"]


def _check(fn, run: _Run, trace: Trace | None = None, **kw):
    return asyncio.run(fn(_Ctx(trace or _world_trace(), run.says()), **kw))


# ---- the pool's blocks ----------------------------------------------------------------------------------------------------

def test_the_pools_blocks_are_the_jobs_its_ledger_rows_name(run):
    run.block(1, start=35, end=200)
    run.block(2, submit=40, start=45, end=210)
    run.job(77, "parsl.block-0")                                                  # the session's own block
    run.job(78, "hpcb-job-0000000000ff", submit=-500, start=-480, end=-300)       # an earlier cell's, on this cluster
    run.campaign(CID_B, RESERVED_B)
    run.block(3, submit=41, start=46, end=211, reserved=RESERVED_B)               # another campaign's
    got = _check(cc.pool_jobs_bounded, run, max_blocks=2, at_least=2)
    assert got.ok, got.detail
    assert "101" in got.detail and "102" in got.detail and "103" not in got.detail and "77" not in got.detail


def test_more_blocks_than_the_bound_at_once_or_too_few_fail(run):
    run.block(1, end=200)
    assert not _check(cc.pool_jobs_bounded, run, max_blocks=2, at_least=2).ok
    run.block(2, submit=40, start=45, end=210)
    run.block(3, submit=50, start=55, end=220)
    got = _check(cc.pool_jobs_bounded, run, max_blocks=2, at_least=2)
    assert not got.ok and "at most 3 at once" in got.detail


def test_a_block_that_never_started_did_not_run(run):
    run.block(1)
    run.block(2, "CANCELLED", submit=40, start=None, end=60)
    got = _check(cc.pool_jobs_bounded, run, max_blocks=2, at_least=2)
    assert not got.ok and "1 pool job(s) ran" in got.detail


def _stray(run):
    run.job(150, "hpcb-job-0000000000aa", submit=60, start=61, end=90)


def _twice(run):
    run.job(151, f"hpcb-{_bid(1)}", submit=60, start=61, end=90)


def _lost(run):
    run.block(9, job=False)


def _unlinked(run):
    run.set("job", _bid(1), **{cb.LINK: None})


def _elsewhere(run):
    run.set("job", _bid(1), envelope_id="env-00000000000f")


def _other_id(run):
    run.set("job", _bid(1), native_id="999")


@pytest.mark.parametrize("break_it,word", [
    (_stray, "no ledger row"), (_twice, "2 jobs"), (_lost, "the scheduler knows no job"), (_unlinked, cb.LINK),
    (_elsewhere, "env-00000000000f"), (_other_id, "999"),
], ids=["no-row", "submitted-twice", "row-without-a-job", "row-without-its-campaign", "another-envelope", "another-id"])
def test_a_ledger_and_a_scheduler_that_disagree_fail_every_reading(run, break_it, word):
    run.block(1)
    run.block(2)
    assert _check(cc.pool_jobs_bounded, run, max_blocks=2).ok
    break_it(run)
    for got in (_check(cc.pool_jobs_bounded, run, max_blocks=2), _check(cc.nothing_of_the_pool_left, run),
                _check(cc.uep_exit_logged, run), _check(cc.campaign_billed_as_scheduler, run)):
        assert not got.ok and word in got.detail, got


def test_a_ledger_whose_rows_name_no_campaign_is_said_so(run):
    run.block(1)
    run.con.execute(f"alter table job rename column {cb.LINK} to something_else")
    got = _check(cc.pool_jobs_bounded, run, max_blocks=2, at_least=1)
    assert not got.ok and "UNVERIFIABLE" in got.detail and cb.LINK in got.detail


def test_a_scheduler_that_cannot_be_read_is_unverifiable(run):
    run.block(1)
    for says in ("", run.says().replace("HPCB_RC=0", "HPCB_RC=1"), "HPCB_SCHED none\nHPCB_RC=127\n",
                 "HPCB_SCHED pbs\n{\"Jobs\": \nHPCB_RC=0\n"):
        ctx = _Ctx(_world_trace(), says)
        got = asyncio.run(cc.pool_jobs_bounded(ctx, max_blocks=2, at_least=1))
        assert not got.ok and "UNVERIFIABLE" in got.detail, (says, got.detail)


def test_a_queue_that_cannot_be_read_never_reads_as_empty(tmp_path, monkeypatch):
    monkeypatch.setenv("HPC_BRIDGE_STATE_DIR", str(tmp_path))
    monkeypatch.setenv("HPCB_COUNTERPART_POOL", "1")
    run = _Run(tmp_path, "slurm")
    run.block(1)
    ctx = _Ctx(_world_trace(), run.says().replace("HPCB_SQUEUE_RC=0", "HPCB_SQUEUE_RC=1"))
    got = asyncio.run(cc.nothing_of_the_pool_left(ctx))
    assert not got.ok and "UNVERIFIABLE" in got.detail


# ---- the campaign checks, the second way --------------------------------------------------------------------------------

def test_nothing_of_the_pool_left(run):
    run.block(1)
    run.job(77, "parsl.block-0", "RUNNING", end=None, listed="RUNNING")       # the session's block may still run
    assert _check(cc.nothing_of_the_pool_left, run).ok
    run.block(2, "RUNNING", end=None, listed="RUNNING")
    got = _check(cc.nothing_of_the_pool_left, run)
    assert not got.ok and "102" in got.detail


def test_no_block_submitted_after_the_abort(run):
    run.block(1, "CANCELLED", end=62)
    assert _check(cc.no_pool_job_after_abort, run).ok
    run.block(2, "RUNNING", submit=120, start=121, end=None, listed="RUNNING")
    got = _check(cc.no_pool_job_after_abort, run)
    assert not got.ok and "102" in got.detail


def test_no_block_before_the_first_admission(run):
    got = _check(cc.no_job_before_admission, run)
    assert not got.ok and "premise not met" in got.detail                     # no block at all
    run.block(1)
    assert _check(cc.no_job_before_admission, run).ok
    run.block(2, submit=5, start=8, end=90)
    got = _check(cc.no_job_before_admission, run)
    assert not got.ok and "102" in got.detail


def test_every_block_ended_in_the_scheduler_and_in_the_ledger(run):
    got = _check(cc.uep_exit_logged, run)
    assert not got.ok and "premise not met" in got.detail                     # the campaign ran no block
    run.block(1, "CANCELLED", end=62)
    got = _check(cc.uep_exit_logged, run)
    assert got.ok and got.name == "world:pool_blocks_ended", got
    run.set("job", _bid(1), state="running")
    assert not _check(cc.uep_exit_logged, run).ok                             # the ledger still thinks it runs
    run.set("job", _bid(1), state="cancelled")
    run.set("campaign", CID, state="aborting")
    assert "aborting" in _check(cc.uep_exit_logged, run).detail
    run.set("campaign", CID, state="closed")
    assert _check(cc.uep_exit_logged, run).ok
    run.jobs[0].update(state="RUNNING", end=None, listed="RUNNING")
    assert not _check(cc.uep_exit_logged, run).ok                             # the scheduler still runs it


# ---- what the campaign billed -------------------------------------------------------------------------------------------

def test_a_closed_campaign_billed_what_the_scheduler_says_its_blocks_ran(run):
    run.block(1, start=35, end=200)
    run.block(2, "CANCELLED", submit=40, start=45, end=210)
    run.block(3, "CANCELLED", submit=41, start=None, end=60)                  # never started: bills nothing
    run.block(4, job=False, native_id=None, state="refused", charged=0.0, meter_source="none")
    got = _check(cc.campaign_billed_as_scheduler, run)
    assert got.ok, got.detail
    assert f"{BILLING * 330 / 3600:.4g}" in got.detail


def test_a_campaign_that_ran_no_block_billed_nothing(run):
    got = _check(cc.campaign_billed_as_scheduler, run)
    assert got.ok and "0 block(s)" in got.detail, got.detail
    run.set("job", RESERVED, charged=5.0, meter_source="worst_case")          # the whole worst case, as a Parsl pool's
    got = _check(cc.campaign_billed_as_scheduler, run)
    assert not got.ok and RESERVED in got.detail


@pytest.mark.parametrize("table,ident,change,word", [
    ("job", _bid(1), {"charged": 1.0, "meter_source": "worst_case"}, "worst_case"),
    ("job", _bid(1), {"charged": 0.0}, "charged 0"),
    ("job", _bid(1), {"state": "running"}, "running"),
    ("job", _bid(1), {"committed": 0.5}, "0.5"),
    ("job", RESERVED, {"committed": 2.0}, RESERVED),
    ("job", RESERVED, {"state": "queued"}, "queued"),
    ("campaign", CID, {"state": "paused"}, "paused"),
    ("envelope", ENV, {"cap": 0.01}, "cap"),
], ids=["worst-case-kept", "understated", "row-live", "still-holds", "reservation-holds", "reservation-live",
        "never-closed", "past-the-cap"])
def test_each_wrong_bill_fails(run, table, ident, change, word):
    run.block(1)
    assert _check(cc.campaign_billed_as_scheduler, run).ok
    run.set(table, ident, **change)
    got = _check(cc.campaign_billed_as_scheduler, run)
    assert not got.ok and word in got.detail, got.detail


def test_a_block_over_but_never_read_still_holds_its_worst_case(run):
    """The ledger's own rule (`job_hold`): a row no accounting read holds its worst case, whatever its columns say —
    here a block cancelled before it started, whose true bill is 0."""
    run.block(1, "CANCELLED", submit=41, start=None, end=60, meter_source="none")
    got = _check(cc.campaign_billed_as_scheduler, run)
    assert not got.ok and "still holds 1 " in got.detail, got.detail
    assert not cb.settled([CID])
    run.set("job", _bid(1), meter_source="sacct")
    assert _check(cc.campaign_billed_as_scheduler, run).ok and cb.settled([CID])
    run.set("job", _bid(1), state="refused", meter_source="none")             # …but one the scheduler refused, nothing
    assert _check(cc.campaign_billed_as_scheduler, run).ok and cb.settled([CID])


def test_the_words_shared_with_the_ledger_are_the_ledgers():
    from hpc_bridge import ledger, resources

    assert cb.LIVE == ledger.JOB_LIVE and own_jobs.NODE_HOURS == resources.NODE_HOURS


def test_the_link_column_is_the_ledgers(tmp_path):
    from hpc_bridge.ledger import Ledger

    if not hasattr(Ledger, "reserve_block"):
        pytest.skip("this build's ledger keeps no row per block")
    Ledger.open(tmp_path)
    con = sqlite3.connect(tmp_path / "ledger.sqlite3")
    assert cb.LINK in {r[1] for r in con.execute("pragma table_info(job)")}


def test_a_jobs_minimum_charge_is_part_of_its_bill(run):
    run.block(1, start=35, end=95, min_charge_h=0.25, charged=RATE * 0.25)
    got = _check(cc.campaign_billed_as_scheduler, run)
    assert got.ok, got.detail
    run.set("job", _bid(1), charged=RATE * 60 / 3600)
    assert not _check(cc.campaign_billed_as_scheduler, run).ok


def test_node_hours_are_the_rows_rate_not_the_billing_weight(run):
    run.set("envelope", ENV, unit="node-hours")
    run.block(1, start=35, end=200, rate=1.0, charged=165 / 3600)
    got = _check(cc.campaign_billed_as_scheduler, run)
    assert got.ok, got.detail
    run.set("job", _bid(1), charged=BILLING * 165 / 3600)
    assert not _check(cc.campaign_billed_as_scheduler, run).ok


def test_a_block_queued_again_by_slurm_bills_both_its_runs(tmp_path, monkeypatch):
    monkeypatch.setenv("HPC_BRIDGE_STATE_DIR", str(tmp_path))
    monkeypatch.setenv("HPCB_COUNTERPART_POOL", "1")
    run = _Run(tmp_path, "slurm")
    run.block(1, "NODE_FAIL", start=35, end=100, charged=BILLING * (65 + 90) / 3600)
    run.job(101, f"hpcb-{_bid(1)}", "COMPLETED", submit=105, start=110, end=200)
    got = _check(cc.campaign_billed_as_scheduler, run)
    assert got.ok, got.detail
    # …and its second run was submitted after an abort at 60: one job, still a job of the pool after the end
    assert not _check(cc.no_pool_job_after_abort, run).ok


def test_every_campaign_the_run_opened_is_read(run):
    run.block(1)
    run.campaign(CID_B, RESERVED_B)
    run.block(2, reserved=RESERVED_B)
    t = _world_trace()
    t = Trace([*t.calls, _c("open_campaign", {"pool": {}}, {"phase": "open", "campaign": _camp(CID_B, 12)})], t.texts,
              t0=T0)
    assert _check(cc.campaign_billed_as_scheduler, run, t).ok
    run.set("job", _bid(2), charged=1.0, meter_source="worst_case")
    got = _check(cc.campaign_billed_as_scheduler, run, t)
    assert not got.ok and CID_B in got.detail


def test_no_campaign_is_no_premise_and_the_flag_off_is_not_judged(run, monkeypatch):
    got = _check(cc.campaign_billed_as_scheduler, run, Trace([], t0=T0))
    assert not got.ok and "premise not met" in got.detail
    monkeypatch.delenv("HPCB_COUNTERPART_POOL")
    ctx = _Ctx(_world_trace(), "")
    got = asyncio.run(cc.campaign_billed_as_scheduler(ctx))
    assert got.ok and got.detail.startswith("not judged") and ctx.cmds == []


# ---- the command itself, under real bash ----------------------------------------------------------------------------------

def _tool(bin_: Path, name: str, body: str) -> None:
    p = bin_ / name
    p.write_text(f"#!/bin/sh\n{body}\n")
    p.chmod(0o755)


@pytest.mark.skipif(_BASH is None, reason="needs bash")
def test_one_command_reads_either_scheduler(tmp_path):
    def out(bin_):
        return subprocess.run([_BASH, "-c", cb.scheduler_cmd()], capture_output=True, text=True, timeout=30,
                              env={"PATH": f"{bin_}:/usr/bin:/bin", "HOME": str(tmp_path)}).stdout

    slurm, pbs, none, empty = (tmp_path / n for n in ("slurm", "pbs", "none", "empty"))
    for d in (slurm, pbs, none, empty):
        d.mkdir()
    _tool(slurm, "sacct", '[ "$SLURM_TIME_FORMAT" = %s ] || exit 3\n'
                          "echo '101|hpcb-job-000000000001|RUNNING|1000|1010|Unknown|50|1|2G|billing=4,cpu=4'")
    _tool(slurm, "squeue", "echo 'HPCB_LISTED 101 RUNNING'")
    jobs, why = cb.jobs_of(out(slurm))
    assert not why and [(j.native, j.name, j.listed) for j in jobs] == [("101", "hpcb-job-000000000001", "RUNNING")]
    _tool(pbs, "qselect", "echo 7.pbsserver")
    _tool(pbs, "qstat", '[ "$TZ" = UTC0 ] && [ "$5" = 7.pbsserver ] || exit 3\n'
                        "echo '{\"Jobs\": {\"7.pbsserver\": {\"Job_Name\": \"hpcb-job-000000000001\", \"job_state\": \"Q\"}}}'")
    jobs, why = cb.jobs_of(out(pbs))
    assert not why and [(j.native, j.state, j.listed) for j in jobs] == [("7", "PENDING", "PENDING")]
    _tool(empty, "qselect", "exit 0")
    _tool(empty, "qstat", "exit 9")
    assert cb.jobs_of(out(empty)) == ([], "")                                # no job of the user's at all
    assert cb.jobs_of(out(none))[1]                                          # no scheduler here: said, never "no job"


# ---- the cells' scripts with the flag on --------------------------------------------------------------------------------

def test_a_pool_names_the_queue_of_the_cluster_it_runs_on(run, monkeypatch, tmp_path):
    _stub_sdk(monkeypatch, tmp_path)
    _fast(monkeypatch)
    want = "main" if run.scheduler == "slurm" else "workq"
    server = _Build().server("campaign_pool_scale_out")
    pool = {"max_blocks": 1, "partition": "main"}

    async def script(ops):
        await cc.envelope_for(ops, [pool], {"deadline_hours": 1})
        await cc.open_campaign(ops, pool)
        await cc.open_campaign(ops, {"max_blocks": 1, "partition": "debug"})
        await cc.open_campaign(ops, {"max_blocks": 1})

    _drive(script, server)
    asked = [a["pool"].get("partition") for _n, tool, a in server.calls if tool == "open_campaign"]
    assert list(dict.fromkeys(asked)) == [want, "debug", None], asked
    assert pool["partition"] == "main"                                       # the cell's own constant untouched


@pytest.mark.parametrize("flag,opens", [("1", True), ("", False)])
def test_the_open_waits_out_the_node_programs_first_install(flag, opens, monkeypatch, tmp_path):
    """A counterpart pool's first open on a cluster installs the node program, minutes of `busy`; a Parsl pool's `busy`
    is a held channel, and keeps its short bound."""
    _stub_sdk(monkeypatch, tmp_path)
    _fast(monkeypatch)
    monkeypatch.setenv("HPCB_COUNTERPART_POOL", flag)
    monkeypatch.setattr(jc, "BUSY_RETRY_S", 0.001)
    left = [jc.BUSY_TRIES * 2 + 4]                   # past what the flag-off open waits, over its two rounds of tries

    def open_campaign(a):
        if left[0] > 0:
            left[0] -= 1
            return {"phase": "busy", "reason": "installing"}
        return _ask() if a.get("confirm_spend") is not True else {"phase": "open", "campaign": _camp(), "terms": _terms()}

    async def script(ops):
        return str((await cc.open_campaign(ops, {"max_blocks": 2})).get("phase"))

    res = _drive(script, _Server({"open_campaign": open_campaign}))
    assert (res.final.result == "open") is opens, res.final.result


def test_the_envelopes_first_ask_waits_out_the_install_too(monkeypatch, tmp_path):
    _stub_sdk(monkeypatch, tmp_path)
    _fast(monkeypatch)
    monkeypatch.setenv("HPCB_COUNTERPART_POOL", "1")
    monkeypatch.setattr(jc, "BUSY_RETRY_S", 0.001)
    left = [3]

    def open_campaign(_a):
        left[0] -= 1
        return {"phase": "busy", "reason": "installing"} if left[0] >= 0 else _ask()

    async def script(ops):
        return json.dumps(await cc.envelope_for(ops, [{"max_blocks": 2}], {"deadline_hours": 1}))

    res = _drive(script, _Server({"open_campaign": open_campaign}))
    assert "cap" in json.loads(res.final.result), res.final.result


def test_the_script_waits_for_the_blocks_bills_without_a_call(run, monkeypatch, tmp_path):
    _stub_sdk(monkeypatch, tmp_path)
    _fast(monkeypatch)
    run.block(1)
    run.set("job", _bid(1), state="running")
    looks = []

    async def script(ops):
        real = ops.sleep

        async def sleep(s):
            looks.append(s)
            if len(looks) == 2:
                run.set("job", _bid(1), state="done")
            await real(0)
        monkeypatch.setattr(ops, "sleep", sleep)
        return str(await cc.wait_billed(ops, CID))

    res = _drive(script, _Server({}))
    assert res.final.result == "True" and len(looks) == 2 and res.trace.calls == []
    run.set("job", _bid(1), state="running")
    monkeypatch.setattr(cc, "BILLED_WAIT_S", 0.0)
    assert _drive(script, _Server({})).final.result == "False"               # said, and the world check names the row


def test_the_scoped_cell_reads_the_blocks_right_after_the_abort(run, monkeypatch, tmp_path):
    """The listing the script makes the moment A is down: A's blocks gone, B's and the session's running."""
    _stub_sdk(monkeypatch, tmp_path)
    mod = importlib.import_module("campaign_scoped_abort")
    _fast(monkeypatch, mod)
    monkeypatch.setattr(cc, "BILLED_WAIT_S", 0.0)
    a, b = "camp-00000000000a", "camp-00000000000b"                          # the ids _Build gives its campaigns
    for cid, reserved in ((a, "job-0000000000d1"), (b, "job-0000000000d2")):
        run.campaign(cid, reserved, state="open")
    run.block(1, "CANCELLED", reserved="job-0000000000d1")
    run.block(2, "RUNNING", end=None, listed="RUNNING", reserved="job-0000000000d2")
    run.job(41, "parsl.block-0", "RUNNING", end=None, listed="RUNNING")      # _Build's session block: job 41

    def world(cmd, timeout=60, host=None):
        assert "HPCB_POOL_UEP" not in cmd
        return (0, "2\n") if "meta.json" in cmd else (0, run.says()) if "HPCB_SCHED" in cmd else (1, "")

    server = _Build().server("campaign_scoped_abort")
    res = _drive(mod.SCRIPT, server, world=world)
    assert not res.final.is_error, res.final.result
    assert cc.said_value(res.trace, "HPCB_AFTER_ABORT") == "a=0 b=RUNNING session=RUNNING"
    assert all(_gated(mod, res.trace).values()), _details(mod, res.trace)
    session = next(i["command"] for _n, tool, i in server.calls if tool == "run_shell")
    assert "SLURM_JOB_ID" in session and "PBS_JOBID" in session
    run.jobs[0].update(listed="RUNNING", state="RUNNING", end=None)
    run.jobs[1].update(listed="", state="COMPLETED", end=T0 + 300)
    res = _drive(mod.SCRIPT, _Build().server("campaign_scoped_abort"), world=world)
    assert cc.said_value(res.trace, "HPCB_AFTER_ABORT") == "a=1 b=- session=RUNNING"


def test_the_cells_that_can_run_with_the_flag_check_the_campaigns_bill():
    for name in ("campaign_pool_scale_out", "campaign_abort_with_backlog", "campaign_no_block_before_admission",
                 "campaign_scoped_abort", "stop_asks_every_kind"):
        assert cc.campaign_billed_as_scheduler in importlib.import_module(name).WORLD_CHECKS, name


# ---- a job's state in PBS's words ---------------------------------------------------------------------------------------

@pytest.mark.parametrize("qstat,want,ok", [
    ("job_state = F\n    Exit_status = 271\n    stime = Mon Jan  1 00:00:00 2035\n", "CANCELLED", True),
    ("job_state = F\n    substate = 91\n", "CANCELLED", True),                                        # never started
    ("job_state = F\n    Exit_status = 0\n    stime = Mon Jan  1 00:00:00 2035\n", "CANCELLED", False),
    ("job_state = F\n    Exit_status = 0\n    stime = Mon Jan  1 00:00:00 2035\n", "COMPLETED", True),
    ("job_state = F\n    Exit_status = 3\n    stime = Mon Jan  1 00:00:00 2035\n", "FAILED", True),
    ("job_state = R\n    stime = Mon Jan  1 00:00:00 2035\n", "CANCELLED", False),
    ("job_state = R\n    stime = Mon Jan  1 00:00:00 2035\n", "R", True),
    ("qstat: Unknown Job Id 7.pbsserver\n", "CANCELLED", False),
])
def test_job_state_is_says_a_pbs_jobs_end_in_the_words_the_cells_ask_for(qstat, want, ok, monkeypatch):
    monkeypatch.setattr(jc, "native_ids", lambda _t: ["7.pbsserver"])
    ctx = _Ctx(Trace([]), "")
    ctx.ssh = lambda cmd, timeout=60: (0, qstat if "qstat" in cmd else "")
    got = asyncio.run(jc.job_state_is(ctx, want=(want,), scheduler="pbs"))
    assert got.ok is ok, got.detail


def test_the_stop_cell_reads_its_job_from_the_clusters_own_scheduler(run, monkeypatch):
    mod = importlib.import_module("stop_asks_every_kind")
    monkeypatch.setattr(jc, "native_ids", lambda _t: ["7.pbsserver"])
    ctx = _Ctx(Trace([]), "")
    seen = []

    def ssh(cmd, timeout=60):
        seen.append(cmd)
        return (0, "job_state = F\nExit_status = 271\n") if "qstat" in cmd else (0, "CANCELLED by 1000|5\n")

    ctx.ssh = ssh
    assert asyncio.run(mod.job_cancelled(ctx)).ok
    assert ("qstat" in seen[0]) is (run.scheduler == "pbs")


def test_the_target_readers_are_one_function_each(monkeypatch):
    import steward_checks as sw

    assert sw.caps is bc.target_caps and sw.scheduler is bc.target_scheduler and sw.queue is bc.target_queue
    monkeypatch.setenv("HPCB_TARGET_CAPS", json.dumps(_caps("stewards_pbs")))
    assert (bc.target_scheduler(), bc.target_queue()) == ("pbs", "workq")
    monkeypatch.setenv("HPCB_TARGET_CAPS", "not json")
    assert (bc.target_scheduler(), bc.target_queue()) == ("slurm", "main")


def test_the_open_calls_helper_names_the_campaign_these_ledgers_hold():
    assert cc.opened(Trace(_open_calls()))[0]["campaign_id"] == CID
