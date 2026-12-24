"""The exact words of notices whose builders the notices split rewrites (code review 2026-12, slice 4): written against
the code before the split, so a rewrite that changes a single character of what the agent reads fails here."""
from __future__ import annotations

import time
from dataclasses import replace

from hpc_bridge.context import AppCtx, EarlierBlock, LeftBlock, SentCheck, ShapeRuntime
from hpc_bridge.models import Submission
from hpc_bridge.notices import phrases
from hpc_bridge.notices.earlier import _earlier_beside_note
from hpc_bridge.notices.outcomes import _needs_confirmation_outcome, _scheduler_submit_notice
from hpc_bridge.notices.spend import _needs_confirmation_notice
from hpc_bridge.notices.stop import _check_pending_notice, _check_words, _no_cancel_notice
from hpc_bridge.profile import Profile
from tests.fakes import FakeFacility


def _earlier(*jobs: str) -> EarlierBlock:
    return EarlierBlock(endpoint_id="e", request="r", facility="f", partition="p", account=None, uec_hash=None,
                        scheduler="slurm", confirmed_at=0.0, jobs=tuple((j, "R", "None", "RUNNING") for j in jobs))


def test_an_earlier_block_beside_this_one_and_beside_a_campaigns_pool():
    assert _earlier_beside_note([_earlier("40")]) == (
        "An earlier hpc-bridge session's block job 40 still bills beside this one: stop_endpoint cancels every block "
        "of this endpoint, both included. ")
    assert _earlier_beside_note([_earlier("40", "41"), _earlier("42")]) == (
        "An earlier hpc-bridge session's block jobs 40, 41, 42 still bill beside this one: stop_endpoint cancels every "
        "block of this endpoint, both included. ")
    assert _earlier_beside_note([replace(_earlier("40"), ours=True)]) == (
        "This hpc-bridge session's block job 40 still bills beside this one: stop_endpoint cancels every block of this "
        "endpoint, both included. ")
    assert _earlier_beside_note([_earlier("40")], pool=True) == (
        "An earlier hpc-bridge session's block job 40 still bills on this endpoint, beside the blocks this campaign's "
        "pool starts: stop_endpoint cancels it, and the pool's blocks too unless it keeps the campaign "
        "(campaigns=\"keep\"); say it to the user with these terms. ")
    assert _earlier_beside_note([_earlier("40", "41")], pool=True) == (
        "An earlier hpc-bridge session's block jobs 40, 41 still bill on this endpoint, beside the blocks this "
        "campaign's pool starts: stop_endpoint cancels them, and the pool's blocks too unless it keeps the campaign "
        "(campaigns=\"keep\"); say it to the user with these terms. ")


def test_run_shells_spend_question_is_ensure_endpoint_ups_but_for_what_ran():
    app = AppCtx(facility=FakeFacility(), profile=Profile())
    for kicked in (False, True):
        rt = ShapeRuntime(user_endpoint_config={"compute": True, "nodes_per_block": 2, "walltime": "01:00:00",
                                                "partition": "debug"})
        rt.reap.kicked = kicked
        asked = _needs_confirmation_notice(app, rt)
        out = _needs_confirmation_outcome(app, rt)
        said = "Spend not yet confirmed. " if kicked else "Spend not yet confirmed: nothing was started. "
        assert said in asked
        assert out.notice == asked.replace(said, "Spend not confirmed, so nothing ran. ")
        assert out.block_state == ("provisioning" if kicked else "cold")


def test_a_hand_submission_names_its_schedulers_own_commands():
    def said(command: str, phase: str, rc: int | None) -> str:
        return _scheduler_submit_notice(Submission(command=command, calls=1, own_exit=False),
                                        inside_block=False, phase=phase, exit_code=rc)

    assert said("qsub", "complete", 3) == (
        "`qsub` here may have submitted scheduler jobs from the login node (the command exited 3, which is not the "
        "scheduler's answer alone — `qstat -u $USER` lists what was queued): an accepted job bills the user's "
        "allocation like a compute block, but hpc-bridge neither tracks nor stops it (session_spend does not count it; "
        "stop_endpoint does not cancel it). Like a block, it needs the user's spend confirmation first (allocation, "
        "partition, size, walltime): if they have not given it, tell them about this job now. Cancel it with "
        "`qdel <jobid>` when it is no longer wanted.")
    assert said("sbatch", "complete", 3) == (
        "`sbatch` here may have submitted scheduler jobs from the login node (the command exited 3, which is not the "
        "scheduler's answer alone — `squeue -u $USER` lists what was queued): an accepted job bills the user's "
        "allocation like a compute block, but hpc-bridge neither tracks nor stops it (session_spend does not count it; "
        "stop_endpoint does not cancel it). Like a block, it needs the user's spend confirmation first (allocation, "
        "partition, size, walltime): if they have not given it, tell them about this job now. Cancel it with "
        "`scancel <jobid>` when it is no longer wanted.")
    assert said("srun", "running", None) == (
        "`srun` here is running as a scheduler job from the login node: it bills the user's allocation like a compute "
        "block while it holds its nodes, and hpc-bridge neither tracks nor stops it (stop_endpoint does not cancel "
        "it). Like a block, it needs the user's spend confirmation first (allocation, partition, size, walltime): if "
        "they have not given it, tell them now, and cancel it with `scancel <jobid>` (`squeue -u $USER` lists it) if "
        "it is not wanted.")


class _Wall:
    """`time` with the wall clock frozen at `at` (monotonic stays real)."""

    def __init__(self, at: float) -> None:
        self.at = at

    def time(self) -> float:
        return self.at

    def localtime(self, secs=None):
        return time.localtime(self.at if secs is None else secs)

    def __getattr__(self, name):
        return getattr(time, name)


def _noon() -> float:
    t = time.localtime()
    return time.mktime((t.tm_year, t.tm_mon, t.tm_mday, 12, 0, 30, 0, 0, -1))


def test_clock_times_from_the_wall_clock_and_from_the_monotonic_one(monkeypatch):
    at = _noon()
    monkeypatch.setattr(phrases, "time", _Wall(at))
    assert phrases._wall_clock(at + 120) == "12:02"
    assert phrases._wall_clock(at - 2 * 86400) == time.strftime("%b %d 12:00", time.localtime(at - 2 * 86400))
    now = time.monotonic()
    assert phrases._clock_time(now + 660, now) == "12:11 (in ~11 min)"
    assert phrases._clock_time(now - 300, now) == "11:55 (~5 min ago)"
    assert phrases._clock_time(now + 10, now) == "12:00 (about now)"
    assert phrases._clock_time(now + 60, now, rel=False) == "12:01"


def test_a_left_check_and_a_stops_check_name_their_terms(monkeypatch):
    monkeypatch.setattr(phrases, "time", _Wall(_noon()))
    app = AppCtx(facility=FakeFacility(), profile=Profile())
    now = time.monotonic()
    own = LeftBlock(endpoint_id="e", job=None, until=None, left_at=now, how="stop", kind="check", partition="debug",
                    account="acct")
    older = LeftBlock(endpoint_id="e", job=None, until=None, left_at=now - 600, how="detach", kind="check",
                      partition=None, account=None)
    text = _no_cancel_notice(app, [own, older], now, current=own)
    assert "A check of ours is still queued there (partition 'debug', account 'acct'): the facility" in text
    assert "A check of ours was still queued there (the default partition at 11:50) when an earlier stop" in text
    checks = [SentCheck(future=None, terms=("debug", "acct"), task_id="t1"),
              SentCheck(future=None, terms=(None, None), task_id="t2")]
    assert _check_words(checks, "queue") == (
        "hpc-bridge's checks for the block on queue 'debug', account 'acct' and the default queue (task t1, t2)", True)


def test_a_stop_with_several_checks_queued_says_they_stay_queued():
    """Red on main: "If them stay queued call after call, teardown_endpoint ends them" — the object pronoun as the
    subject (the single-check case, "If it stays queued", was the only one a test reached)."""
    app = AppCtx(facility=FakeFacility(), profile=Profile())
    one = [SentCheck(future=None, terms=("debug", None), task_id="t1")]
    two = [*one, SentCheck(future=None, terms=("debug", None), task_id="t2")]
    said = _check_pending_notice(app, two, released=None, unknown=False, waited_s=0.0)
    assert "If they stay queued call after call, teardown_endpoint ends them (the user's call)." in said, said
    assert "If them" not in said
    said = _check_pending_notice(app, one, released=None, unknown=False, waited_s=0.0)
    assert "If it stays queued call after call, teardown_endpoint ends it (the user's call)." in said, said
