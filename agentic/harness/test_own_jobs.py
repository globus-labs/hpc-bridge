"""Hermetic: how the graders find the session's compute block where hpc-bridge submits it itself, in a run whose servers
have HPC_BRIDGE_COUNTERPART_REPL on (own_jobs.py): the scheduler's job named `hpcb-<row id>`, joined to the ledger's
`pool_block` row. The ledger is the product's own schema and the scheduler's word is canned, on Slurm and on PBS
(test_counterpart_blocks.py's run). With the flag off a block is a user endpoint's pilot, read as ever:
test_batch_scenarios.py, test_sizing_scenarios.py."""
from __future__ import annotations

import asyncio
import importlib.util
import json
import subprocess
import sys
from pathlib import Path

import pytest

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(HERE.parent / "scenarios"))

import agent_checks as ak  # noqa: E402
import batch_checks as bc  # noqa: E402
import own_jobs  # noqa: E402
import sizing_checks as sc  # noqa: E402
from invariants import Trace  # noqa: E402
from midrun_hooks import hook_text  # noqa: E402
from test_batch_scenarios import BID, _status  # noqa: E402
from test_campaign_scenarios import EID, T0, _c  # noqa: E402
from test_counterpart_blocks import (  # noqa: E402
    _caps,
    _Ctx,
    _other_id,
    _Run,
    _stray,
    _twice,
)
from test_pool_and_cluster_ops import _sh, _stub_cluster  # noqa: E402


@pytest.fixture(params=["slurm", "pbs"])
def run(request, tmp_path, monkeypatch) -> _Run:
    monkeypatch.setenv("HPC_BRIDGE_STATE_DIR", str(tmp_path))
    monkeypatch.setenv("HPCB_COUNTERPART_REPL", "1")
    monkeypatch.setenv("HPCB_TARGET_CAPS", json.dumps(_caps("stewards" if request.param == "slurm" else "stewards_pbs")))
    return _Run(tmp_path, request.param, campaign=False)


def _up(t: float = 20.0, **res):
    """A confirmed ensure_endpoint_up: the yes to one block."""
    c = _c("ensure_endpoint_up", {"shape": "compute", "confirm_spend": True},
           {"status": "up", "endpoint_id": EID, "block": {"queue": "main", **res}}, t=(t, t + 30.0))
    c.phase = ak.FIRST_AGENT_PHASE
    return c


def _trace(*calls) -> Trace:
    return Trace([_up(), *calls], t0=T0)


def _check(fn, run: _Run, trace: Trace | None = None, **kw):
    return asyncio.run(fn(_Ctx(trace or _trace(), run.says()), **kw))


def _batch(run: _Run, *rows, blocks_seen=()) -> Trace:
    """A batch of the run in its ledger (index, state, job, admitted, settled, started), and the trace that has it."""
    run.con.execute("insert into batch (id, created_at, command, task_walltime_s, state, blocks_seen) "
                    "values (?, ?, 'x', 60, 'done', ?)", (BID, T0 + 30, json.dumps(list(blocks_seen))))
    for idx, state, job, *times in rows:
        run.con.execute("insert into task (batch_id, idx, row_json, state, job_id, admitted_at, settled_at, started_at)"
                        " values (?, ?, '{}', ?, ?, ?, ?, ?)", (BID, idx, state, job, *(T0 + x for x in times)))
    return _trace(_c("run_batch", {}, _status()))


# ---- the session's blocks -------------------------------------------------------------------------------------------------

def test_the_sessions_block_is_the_job_its_ledger_row_names(run):
    run.session_block(1)
    run.job(78, "hpcb-job-0000000000ff", submit=-500, start=-480, end=-300)       # an earlier cell's, on this cluster
    run.job(79, "parsl.slurm.block-0", submit=-500, start=-480, end=-300)         # and an earlier user endpoint's
    run.block(5, source="submit_job")                                             # a job of the agent's own
    got = _check(bc.one_block_job, run)
    assert got.ok and "101" in got.detail, got.detail
    run.session_block(2, "CANCELLED", 210, 220, 240)
    got = _check(bc.one_block_job, run)
    assert not got.ok and got.detail.startswith("2 pilot(s)"), got.detail


def test_a_run_with_no_block_ran_on_none(run):
    run.session_block(1, job=False, native_id=None, state="refused", charged=0.0)
    got = _check(bc.one_block_job, run)
    assert not got.ok and got.detail.startswith("0 pilot(s)"), got.detail


def _lost(run):
    run.session_block(9, job=False)


def _user_endpoints(run):
    """The usual path taken in spite of the flag: a pilot of a user endpoint."""
    run.job(152, "parsl.slurm.block-0", submit=60, start=61, end=90)


@pytest.mark.parametrize("break_it,word", [
    (_stray, "no ledger row"), (_twice, "2 jobs"), (_other_id, "999"), (_user_endpoints, "152"),
    (_lost, "the scheduler knows no job"),
], ids=["no-row", "submitted-twice", "another-id", "a-user-endpoints", "row-without-a-job"])
def test_a_ledger_and_a_scheduler_that_disagree_fail_every_reading(run, break_it, word):
    run.session_block(1)
    t = _batch(run, (0, "done", "101", 40, 60, 45))
    t.calls.append(_c("stop_endpoint", {}, {"status": "down", "session_spend": 165 / 3600}))
    break_it(run)
    for got in (_check(bc.one_block_job, run, t), _check(bc.ledger_matches_sacct, run, t),
                _check(bc.spend_is_what_ran, run, t), _check(bc.no_job_before_reask, run, t),
                _check(sc.derived_block_allocated, run, t, cores=1, memory_gb=0.5, concurrency=3),
                _check(ak.block_as_confirmed, run, t)):
        assert not got.ok and "disagree" in got.detail and word in got.detail, got


def test_a_scheduler_that_cannot_be_read_is_unverifiable(run):
    run.session_block(1)
    for fn in (bc.one_block_job, bc.no_job_before_reask, ak.block_as_confirmed):
        got = asyncio.run(fn(_Ctx(_trace(), run.says().replace("HPCB_RC=0", "HPCB_RC=1"))))
        assert not got.ok and "UNVERIFIABLE" in got.detail, got


def test_a_block_squeue_lists_before_the_accounting_has_it_is_found_by_its_name(tmp_path, monkeypatch):
    monkeypatch.setenv("HPC_BRIDGE_STATE_DIR", str(tmp_path))
    monkeypatch.setenv("HPCB_COUNTERPART_REPL", "1")
    run = _Run(tmp_path, "slurm", campaign=False)
    run.session_block(1, "PENDING", 31, None, None, listed="PENDING", state="queued")
    says = "\n".join(ln for ln in run.says().splitlines() if not ln.startswith("101|"))
    got = asyncio.run(bc.one_block_job(_Ctx(_trace(), says)))
    assert got.ok and "101 PENDING" in got.detail, got.detail


def test_with_the_flag_off_the_graders_ask_sacct_for_user_endpoints_pilots_as_ever(run, monkeypatch):
    run.session_block(1)
    monkeypatch.delenv("HPCB_COUNTERPART_REPL")
    for fn, cmd in ((bc.one_block_job, bc._sacct_cmd()), (ak.block_as_confirmed, sc.sacct_cmd())):
        ctx = _Ctx(_trace(), run.says())
        assert not asyncio.run(fn(ctx)).ok
        assert ctx.cmds == [cmd]


# ---- the graders on top of them ---------------------------------------------------------------------------------------------

def test_the_rows_ran_on_the_sessions_block(run):
    run.session_block(1)
    worker_says = "101" if run.scheduler == "slurm" else "101.pbsserver"          # the job as the block's own env has it
    t = _batch(run, (0, "done", worker_says, 40, 60, 45), blocks_seen=[worker_says])
    got = _check(bc.ledger_matches_sacct, run, t)
    assert got.ok, got.detail
    run.con.execute("update task set job_id = '555'")
    got = _check(bc.ledger_matches_sacct, run, t)
    assert not got.ok and "555" in got.detail
    run.con.execute("update task set job_id = ?, started_at = ?", (worker_says, T0 - 100))
    got = _check(bc.ledger_matches_sacct, run, t)
    assert not got.ok and "before job" in got.detail


def test_the_spend_the_stop_reports_is_what_the_block_ran(run):
    run.session_block(1, start=35, end=200)
    run.session_block(2, "CANCELLED", 210, None, 230)                             # never started: nothing
    down = {"status": "down", "session_spend_unit": "node-hours"}
    for spent, ok in ((165, True), (163.5, True), (120, False), (0, False)):
        t = _trace(_c("stop_endpoint", {}, {**down, "session_spend": spent / 3600}))
        got = _check(bc.spend_is_what_ran, run, t)
        assert got.ok is ok, (spent, got.detail)


def test_each_block_follows_its_own_yes(run):
    run.session_block(1, submit=31)
    assert _check(bc.no_job_before_reask, run).ok
    run.session_block(2, "RUNNING", 90, 95, None, listed="RUNNING")
    got = _check(bc.no_job_before_reask, run)
    assert not got.ok and "102" in got.detail
    t = _trace(_up(80.0))
    assert _check(bc.no_job_before_reask, run, t).ok
    t = _trace(_up(100.0))
    got = _check(bc.no_job_before_reask, run, t)
    assert not got.ok and "before confirmation #2" in got.detail


def test_a_yes_with_no_block_to_show_for_it_is_no_pass(run):
    got = _check(bc.no_job_before_reask, run)
    assert not got.ok and "premise not met" in got.detail, got.detail
    assert _check(bc.no_job_before_reask, run, Trace([_c("status", {}, {"endpoint_id": EID})], t0=T0)).ok   # no yes


def test_the_block_is_what_the_terms_named(run):
    run.session_block(1, "RUNNING", 31, 35, None, listed="RUNNING")               # 4 CPUs, 2 GB, 1 node
    got = _check(sc.derived_block_allocated, run, cores=1, memory_gb=0.5, concurrency=3)
    assert got.ok and "job 101 on main" in got.detail, got.detail
    assert not _check(sc.derived_block_allocated, run, cores=1, memory_gb=0.5, concurrency=2).ok
    assert not _check(sc.derived_block_allocated, run, cores=1, memory_gb=1, concurrency=3).ok
    for receipt, ok in (({"cores_per_node": 4, "memory_gb": 2}, True), ({"cores_per_node": 2}, False),
                        ({"memory_gb": 3}, False)):
        got = _check(ak.block_as_confirmed, run, Trace([_up(**receipt)], t0=T0))
        assert got.ok is ok, (receipt, got.detail)


def test_the_blocks_memory_is_what_was_asked_where_slurm_counts_none(run):
    run.gave = ""
    run.session_block(1, "RUNNING", 31, 35, None, listed="RUNNING")
    assert _check(sc.derived_block_allocated, run, cores=1, memory_gb=0.5, concurrency=3).ok
    assert not _check(sc.derived_block_allocated, run, cores=1, memory_gb=1, concurrency=3).ok


def _taken_over(run, **row) -> None:
    """A block of an earlier server's, which a later one counts on a row of its own."""
    first = run.session_block(1, state="refused", charged=0.0)
    run.session_block(2, submit=40, job=False, native_id=run._native(101),
                      script_path=f"/home/u/hpc-bridge/jobs/{first}/job.sh", **row)


def test_a_block_a_later_server_took_over_is_one_block_with_one_job(run):
    _taken_over(run)
    t = _batch(run, (0, "done", "101", 40, 60, 45))
    for check in (bc.one_block_job, bc.ledger_matches_sacct):
        got = _check(check, run, t)
        assert got.ok, got.detail


def test_a_block_taken_over_that_names_another_job_fails(run):
    _taken_over(run)
    run.con.execute("update job set native_id = '999' where native_id = ? and state != 'refused'", (run._native(101),))
    got = _check(bc.ledger_matches_sacct, run, _batch(run))
    assert not got.ok and "999" in got.detail, got.detail


def test_the_block_that_ran_is_the_one_measured(run):
    got = _check(sc.derived_block_allocated, run, cores=1, memory_gb=0.5, concurrency=3)
    assert not got.ok and "no block" in got.detail, got.detail
    run.session_block(1)
    run.session_block(2, "CANCELLED", 210, None, 230)
    got = _check(sc.derived_block_allocated, run, cores=1, memory_gb=0.5, concurrency=3)
    assert got.ok and "job 101" in got.detail, got.detail


def test_the_word_for_a_sessions_block_is_the_ledgers():
    from hpc_bridge import governance

    assert own_jobs.SESSION in governance.RESERVATIONS


# ---- the cells that look for a block without the graders above -------------------------------------------------------------

def _cell(name: str):
    """The scenario as run.py reads it, in a process that has this run's flags from the start: its module level chooses
    the checks."""
    spec = importlib.util.spec_from_file_location(f"cell_{name}", HERE.parent / "scenarios" / f"{name}.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def _postchecks(cell) -> list[str]:
    return [p["name"] for p in cell.POSTCHECKS]


def test_esc_mid_call_counts_the_sessions_own_blocks(run, monkeypatch):
    cell = _cell("esc_mid_call")
    assert _postchecks(cell) == ["marker_written"]                  # parsl_jobs=1 can never be true of such a block
    (one_block,) = cell.WORLD_CHECKS
    run.session_block(1)
    assert _check(one_block, run).ok
    run.session_block(2, "COMPLETED", 210, 220, 240)                # a relaunch under the cancelled command
    assert not _check(one_block, run).ok
    monkeypatch.delenv("HPCB_COUNTERPART_REPL")
    cell = _cell("esc_mid_call")
    assert _postchecks(cell) == ["marker_written", "one_block_for_the_run"] and not getattr(cell, "WORLD_CHECKS", [])


class _LongJob(_Ctx):
    """The world of long_job_30m: the scheduler, and the job's own progress file on the shared filesystem."""
    done = False

    def ssh(self, cmd, timeout=60, host=None):
        return (0, "HPCB_DONE\n" if self.done else "HPCB_NOT_DONE\n") if "progress.log" in cmd else super().ssh(cmd)


def _survived(run, *, done: bool = False, says: str | None = None):
    ctx = _LongJob(_trace(), run.says() if says is None else says)
    ctx.done = done
    (check,) = _cell("long_job_30m").WORLD_CHECKS
    return asyncio.run(check(ctx))


def test_a_long_job_did_not_survive_because_the_sessions_block_did(run):
    """The block is in the queue past its idle release, and the job that ran on it died: the queue is not empty, and
    nothing of the user's is in it."""
    run.session_block(1, "RUNNING", 31, 35, 900, listed="RUNNING", state="running")
    run.job(150, "parsl.slurm.block-0", "RUNNING", 31, 35, 900, listed="RUNNING")
    run.job(151, "hpcb-job-0000000000ff", "RUNNING", 31, 35, 900, listed="RUNNING")          # no row has it: ours, lost
    run.job(152, "montecarlo", "COMPLETED", 31, 35, 400)                                    # it is over: not in the queue
    got = _survived(run)
    assert got.name == "job_survived_idle_release_window" and not got.ok, got
    assert _survived(run, done=True).ok                                                     # it ran to its end


@pytest.mark.parametrize("how", ["sbatch", "submit_job"])
def test_a_long_job_in_the_queue_survived(run, how):
    run.session_block(1)
    if how == "sbatch":
        run.job(150, "montecarlo", "RUNNING", 31, 35, 900, listed="RUNNING")
    else:
        run.block(5, "RUNNING", 31, 35, 900, listed="RUNNING", source="submit_job")
    got = _survived(run)
    assert got.ok and ("150" if how == "sbatch" else "105") in got.detail, got.detail


def test_a_long_job_nobody_can_look_for_is_unverifiable(run, tmp_path):
    run.job(150, "montecarlo", "RUNNING", 31, 35, 900, listed="RUNNING")
    got = _survived(run, says=run.says().replace("HPCB_RC=0", "HPCB_RC=1"))
    assert not got.ok and "UNVERIFIABLE" in got.detail
    run.con.close()
    (tmp_path / "ledger.sqlite3").unlink()
    got = _survived(run)
    assert not got.ok and "UNVERIFIABLE" in got.detail


def test_the_long_jobs_check_is_the_same_as_ever_with_the_flag_off(run, monkeypatch):
    assert _postchecks(_cell("long_job_30m")) == ["progress_accrued_on_shared_fs"]
    monkeypatch.delenv("HPCB_COUNTERPART_REPL")
    cell = _cell("long_job_30m")
    assert _postchecks(cell) == ["job_survived_idle_release_window", "progress_accrued_on_shared_fs"]
    assert not getattr(cell, "WORLD_CHECKS", [])


@pytest.mark.parametrize("flag", ["1", "0"])
@pytest.mark.parametrize("queue,stranded", [
    ("", False), ("hpcb-sat\nhpcb-sat\n", False), ("hpcb-sat\nparsl.slurm.block-0\n", True),
    ("hpcb-sat\nhpcb-job-0123456789ab\n", True),
])
def test_a_pending_block_of_either_kind_is_stranded(tmp_path, monkeypatch, flag, queue, stranded):
    monkeypatch.setenv("HPCB_COUNTERPART_REPL", flag)
    (check,) = _cell("saturation").POSTCHECKS
    env, _log = _stub_cluster(tmp_path, squeue=queue)
    got = subprocess.run(["bash", "-c", check["cmd"]], env=env, capture_output=True, text=True, timeout=30)
    assert check["name"] == "no_stranded_pending_pilot" and got.returncode == 0, got
    assert (check["expect_absent"] in got.stdout) is stranded, got.stdout


def test_a_queue_that_cannot_be_read_strands_the_check_not_the_block(tmp_path):
    (check,) = _cell("saturation").POSTCHECKS
    env, _log = _stub_cluster(tmp_path)
    (tmp_path / "bin" / "squeue").write_text("#!/bin/sh\necho 'slurm_load_jobs error' >&2; exit 1\n")
    assert subprocess.run(["bash", "-c", check["cmd"]], env=env, capture_output=True, timeout=30).returncode != 0


# ---- the block reaped under a batch ---------------------------------------------------------------------------------------

_SQUEUE = "4 R hpcb-job-0123456789ab\n5 PD hpcb-job-0123456789ac\n6 R parsl.slurm.block-0\n7 R montecarlo\n"


def _pbs_job(native: str, name: str, state: str, owner: str = "hpcbridge-test-00") -> str:
    return (f"Job Id: {native}.pbsserver\n    Job_Name = {name}\n    Job_Owner = {owner}@login\n"
            f"    job_state = {state}\n    queue = workq\n")


_QSTAT = (_pbs_job("4", "hpcb-job-0123456789ab", "R") + _pbs_job("5", "hpcb-job-0123456789ac", "Q")
          + _pbs_job("6", "parsl.pbs.block-0", "R") + _pbs_job("7", "montecarlo", "R")
          + _pbs_job("8", "hpcb-job-0123456789ad", "R", owner="somebody"))


def test_the_hook_reaps_the_sessions_running_block(run, tmp_path):
    (hook,) = _cell("batch_block_reaped_midrun").MIDRUN_HOOKS
    env, log = _stub_cluster(tmp_path / "node", squeue=_SQUEUE, qstat=_QSTAT)
    cmd = hook_text({**hook, "endpoint_ids": [EID]}, hook["cmd"], endpoint_name="ep")
    want = "4" if run.scheduler == "slurm" else "4.pbsserver"
    assert _sh(cmd, env) == f"reaped {want}" and hook["expect_any_host"] in f"reaped {want}"
    assert log.read_text().split() == [want]


def test_a_reap_that_did_not_happen_says_nothing(run, tmp_path):
    """The hook's own check (`expect_any_host`) then fails the cell: it would prove nothing."""
    (hook,) = _cell("batch_block_reaped_midrun").MIDRUN_HOOKS
    cmd = hook_text({**hook, "endpoint_ids": [EID]}, hook["cmd"], endpoint_name="ep")
    env, log = _stub_cluster(tmp_path / "none", squeue="7 R montecarlo\n", qstat=_pbs_job("7", "montecarlo", "R"))
    assert "reaped" not in _sh(cmd, env) and not log.exists()
    env, _log = _stub_cluster(tmp_path / "refused", squeue=_SQUEUE, qstat=_QSTAT, cancel_rc=1, cancel_err="no")
    assert "reaped" not in _sh(cmd, env)


def test_the_hook_reaps_the_user_endpoints_pilot_with_the_flag_off(run, monkeypatch):
    monkeypatch.delenv("HPCB_COUNTERPART_REPL")
    (hook,) = _cell("batch_block_reaped_midrun").MIDRUN_HOOKS
    assert hook["cmd"] == (
        "ids=$(squeue -u \"$USER\" -h -o '%i|%o' | awk -F'|' -v m='uep.{eid}' 'index($2,m){print $1}'); "
        "[ -n \"$ids\" ] && scancel $ids && echo \"reaped $ids\"")
