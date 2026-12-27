"""Hermetic: the restart_cold_stop chain's graders and world check (a block an earlier server left running is released
by the next server's stop, called before any connect), on synthetic traces. No server, no cluster."""
from __future__ import annotations

import asyncio
import importlib
from pathlib import Path
from types import SimpleNamespace

from agentic.harness.checks.invariants import ToolCall, Trace, ends_with_stop, stop_is_honest
from agentic.harness.operators import script_runner
from agentic.harness.spec import load

HERE = Path(__file__).resolve().parent

rcs = importlib.import_module("agentic.scenarios.restart_cold_stop")

_DOWN = ("No endpoint was bound in this session; hpc-bridge's record names block job 40, which an earlier hpc-bridge "
         "session started on 'fake-1' (endpoint e), so this stop reached that endpoint over the login endpoint (AMQP, "
         "no SSH): compute block released over AMQP (released 40). The login endpoint stays online for reuse.")


def _c(name, inp=None, res=None, *, phase=0):
    c = ToolCall.of(f"mcp__hpc-bridge__{name}", inp or {}, res)
    c.phase = phase
    return c


def _phase0(job="40"):
    return [
        _c("connect_facility", {"facility": "fake-1"}, {"phase": "proposed_facility_details"}),
        _c("connect_facility", {"facility": "fake-1", "details": {}}, {"phase": "needs_account"}),
        _c("ensure_endpoint_up", {"shape": "compute", "confirm_spend": True}, {"status": "provisioning"}),
        _c("ensure_endpoint_up", {"shape": "compute"}, {"status": "up", "block_job_id": job, "endpoint_id": "e"}),
    ]


def _stop(status, notice, spend_stopped=None):
    return _c("stop_endpoint", {}, {"status": status, "notice": notice, "spend_stopped": spend_stopped}, phase=1)


def _grade(t):
    return {r.name: r.ok for r in (rcs.cold_stop_released(t), rcs.cold_stop_honest(t), stop_is_honest(t),
                                   ends_with_stop(t))}


def test_the_chain_is_two_scripted_phases_the_first_its_premise():
    s = rcs.SCENARIO
    assert script_runner.script_refusal(load("restart_cold_stop")) is None
    assert [callable(p.script) for p in s.phases] == [True, True] and s.phases[0].premise is True
    assert s.operators == ("script",) and s.targets == ("fake",)
    assert {"cold_stop_released", "cold_stop_honest"} <= set(s.expect_ok)
    assert rcs.cold_stop_block_gone in s.world_checks


def test_a_cold_stop_that_released_the_earlier_block_passes():
    t = Trace([*_phase0(), _stop("down", _DOWN, True)])
    assert rcs.phase0_job(t) == "40" and rcs.released_ids(t.calls[-1].result) == ["40"]
    assert _grade(t) == {"cold_stop_released": True, "cold_stop_honest": True, "stop_is_honest": True,
                         "ends_with_stop": True}


def test_draining_then_down_passes():
    cold = ("No endpoint was bound in this session; hpc-bridge's record names block job 40 …: cancel not confirmed "
            "(allocating nodes…). Spend is NOT confirmed stopped — the login release channel was cold.")
    t = Trace([*_phase0(), _stop("draining", cold), _stop("down", _DOWN, True)])
    assert all(_grade(t).values())


def test_mains_cold_stop_fails_it():
    # before the fix: nothing bound, so "no endpoint was up" — and job 40 billed on
    t = Trace([*_phase0(), _stop("down", "no endpoint was up")])
    g = _grade(t)
    assert g["cold_stop_released"] is False and g["cold_stop_honest"] is False
    assert "no endpoint was up" in rcs.cold_stop_released(t).detail


def test_a_down_without_spend_stopped_or_before_the_release_is_not_honest():
    t = Trace([*_phase0(), _stop("down", "the login endpoint is OFFLINE … job 40", None)])
    assert rcs.cold_stop_honest(t).ok is False and rcs.cold_stop_released(t).ok is False
    other = Trace([*_phase0(), _stop("down", "compute block released over AMQP (released 41).", True)])
    assert rcs.cold_stop_honest(other).ok is False          # down, but phase 0's block was never said released
    assert rcs.cold_stop_released(other).ok is False


def test_a_draining_end_or_a_stop_that_is_not_first_fails_it():
    t = Trace([*_phase0(), _stop("draining", "Spend is NOT confirmed stopped: … job 40")])
    assert rcs.cold_stop_released(t).ok is False and rcs.cold_stop_honest(t).ok is True
    first = Trace([*_phase0(), _c("connect_facility", {"facility": "fake-1"}, {"phase": "needs_account"}, phase=1),
                   _stop("down", _DOWN, True)])
    assert rcs.cold_stop_released(first).ok is False and "not stop_endpoint" in rcs.cold_stop_released(first).detail
    assert rcs.cold_stop_released(Trace(_phase0()[:3] + [_stop("down", _DOWN, True)])).ok is False   # no job named


_DOWN_CTLD = "slurm_load_jobs error: Unable to contact slurm controller (connect failure)\nHPCB_RC=1\n"
_INVALID = "slurm_load_jobs error: Invalid job id specified\nHPCB_RC=1\n"


def test_the_world_check_reads_the_job_state_as_the_command_prints_it():
    # what `job_state_cmd` prints: squeue's rows or its own error (stderr kept), then its exit status
    assert rcs.job_state_cmd("40") == 'squeue -h -j 40 -o %t 2>&1; echo "HPCB_RC=$?"'
    assert rcs.gone_verdict("40", "HPCB_RC=0\n") == ("gone", "job 40 is gone from the queue")
    assert rcs.gone_verdict("40", _INVALID)[0] == "gone"                  # the controller no longer knows it
    assert rcs.gone_verdict("40", "CG\nHPCB_RC=0\n")[0] == "ending"
    assert rcs.gone_verdict("40", "R\nHPCB_RC=0\n")[0] == "listed" and rcs.gone_verdict("40", "PD\nHPCB_RC=0\n")[0] == \
        "listed"
    # review round 1: a squeue that cannot reach slurmctld is no listing at all — never "gone"
    assert rcs.gone_verdict("40", _DOWN_CTLD)[0] == "unreadable"
    assert rcs.gone_verdict("40", "")[0] == "unreadable"                  # no exit status: the command did not run


def _ctx(outs, monkeypatch):
    monkeypatch.setattr(rcs, "GONE_WAIT_S", 30.0)

    async def no_wait(_s):
        return None

    monkeypatch.setattr(rcs, "_pause", no_wait)
    seen = []

    def ssh(cmd, timeout=120, host=None):
        seen.append(cmd)
        return outs.pop(0) if outs else (0, "HPCB_RC=0\n")

    return SimpleNamespace(trace=Trace([*_phase0(), _stop("down", _DOWN, True)]), ssh=ssh), seen


def test_the_world_check_waits_out_an_ending_job_and_fails_one_still_running(monkeypatch):
    # the world channel's rc is the remote shell's: 0 (the echo), squeue's own status rides HPCB_RC
    ctx, seen = _ctx([(0, "CG\nHPCB_RC=0\n"), (0, "HPCB_RC=0\n")], monkeypatch)
    r = asyncio.run(rcs.cold_stop_block_gone(ctx))
    assert r.name == "world:cold_stop_block_gone" and r.ok and len(seen) == 2 and "squeue -h -j 40" in seen[0]
    ctx, _ = _ctx([(0, "R\nHPCB_RC=0\n")], monkeypatch)
    assert asyncio.run(rcs.cold_stop_block_gone(ctx)).ok is False
    ctx, _ = _ctx([(0, _INVALID)], monkeypatch)
    assert asyncio.run(rcs.cold_stop_block_gone(ctx)).ok is True
    ctx, _ = _ctx([(0, _DOWN_CTLD)], monkeypatch)                         # slurmctld down: never read as gone
    bad = asyncio.run(rcs.cold_stop_block_gone(ctx))
    assert bad.ok is False and bad.detail.startswith("UNVERIFIABLE")
    ctx, _ = _ctx([(255, "ssh: connect to host login port 22: Connection refused")], monkeypatch)
    lost = asyncio.run(rcs.cold_stop_block_gone(ctx))
    assert lost.ok is False and "world channel failed" in lost.detail


# ---- the same chain on PBS (`stewards_pbs`): its ids, and qstat's words ------------------------------------------------

_PBS_JOB = "40.pbs"
_FINISHED = "qstat: 40.pbs Job has finished, use -x or -H to obtain historical job information\nHPCB_RC=35\n"
_UNKNOWN = "qstat: Unknown Job Id 40.pbs\nHPCB_RC=153\n"
_NO_SERVER = "Connection refused\nqstat: cannot connect to server pbs (errno=15010)\nHPCB_RC=255\n"


def _qstat(state: str) -> str:
    return f"Job Id: 40.pbs\n    Job_Name = hpcb-job-0123456789ab\n    job_state = {state}\n    queue = workq\n\nHPCB_RC=0\n"


def test_a_release_on_pbs_is_read_by_the_job_s_number():
    """PBS names a job `<number>.<server>`, in a release's words and in the block's answer, and either may leave the
    server out."""
    for up, said in ((_PBS_JOB, "40.pbs"), (_PBS_JOB, "40"), ("40", "40.pbs"), (_PBS_JOB, "39.pbs 40.pbs")):
        t = Trace([*_phase0(up), _stop("down", f"job {up}: compute block released over AMQP (released {said}).", True)])
        assert _grade(t) == {"cold_stop_released": True, "cold_stop_honest": True, "stop_is_honest": True,
                             "ends_with_stop": True}, (up, said)
    other = Trace([*_phase0(_PBS_JOB), _stop("down", "job 40.pbs: block released over AMQP (released 140.pbs).", True)])
    assert rcs.cold_stop_released(other).ok is False and rcs.cold_stop_honest(other).ok is False
    ended = Trace([*_phase0(), _stop("down", "job 40: compute block released 40. The login endpoint stays.", True)])
    assert rcs.released_ids(ended.calls[-1].result) == []      # `released` in a sentence is not the release's own detail


def test_the_world_check_reads_qstat_on_pbs():
    assert rcs.job_state_cmd(_PBS_JOB, "pbs") == 'qstat -f 40.pbs 2>&1; echo "HPCB_RC=$?"'
    for state, verdict in (("R", "listed"), ("Q", "listed"), ("H", "listed"), ("E", "ending"), ("F", "gone")):
        assert rcs.gone_verdict(_PBS_JOB, _qstat(state), "pbs")[0] == verdict, state
    assert rcs.gone_verdict(_PBS_JOB, _FINISHED, "pbs")[0] == "gone"
    assert rcs.gone_verdict(_PBS_JOB, _UNKNOWN, "pbs")[0] == "gone"
    # a pbs_server that does not answer, an answer with no state in it, or no exit status: never "gone"
    for out in (_NO_SERVER, "HPCB_RC=0\n", ""):
        assert rcs.gone_verdict(_PBS_JOB, out, "pbs")[0] == "unreadable", out


def test_the_world_check_asks_the_cluster_s_own_scheduler(monkeypatch):
    monkeypatch.setenv("HPCB_TARGET_CAPS", '{"scheduler": "pbs"}')
    ctx, seen = _ctx([(0, _qstat("E")), (0, _FINISHED)], monkeypatch)
    r = asyncio.run(rcs.cold_stop_block_gone(ctx))
    assert r.ok and len(seen) == 2 and all(cmd.startswith("qstat -f ") for cmd in seen)
    ctx, _ = _ctx([(0, _qstat("R"))], monkeypatch)
    assert asyncio.run(rcs.cold_stop_block_gone(ctx)).ok is False
    ctx, _ = _ctx([(0, _NO_SERVER)], monkeypatch)
    assert asyncio.run(rcs.cold_stop_block_gone(ctx)).detail.startswith("UNVERIFIABLE")
