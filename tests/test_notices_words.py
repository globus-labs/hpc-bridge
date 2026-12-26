"""The exact words of notices whose builders the notices split rewrites (code review 2026-12, slice 4): written against
the code before the split, so a rewrite that changes a single character of what the agent reads fails here."""
from __future__ import annotations

import time
from dataclasses import replace

import pytest

from hpc_bridge.context import AppCtx, EarlierBlock, LeftBlock, ShapeRuntime
from hpc_bridge.facility.mep import MEPFacility
from hpc_bridge.models import Submission
from hpc_bridge.notices import phrases
from hpc_bridge.notices.earlier import _earlier_beside_note
from hpc_bridge.notices.outcomes import _needs_confirmation_outcome, _scheduler_submit_notice
from hpc_bridge.notices.spend import _needs_confirmation_notice
from hpc_bridge.notices.stop import _no_cancel_notice
from hpc_bridge.profile import Profile
from tests.fakes import FakeFacility


def _earlier(*jobs: str) -> EarlierBlock:
    return EarlierBlock(endpoint_id="e", request="r", facility="f", partition="p", account=None, uec_hash=None,
                        scheduler="slurm", confirmed_at=0.0, jobs=tuple((j, "R", "None", "RUNNING") for j in jobs), row="r1")


def test_an_earlier_block_beside_this_one_and_beside_a_campaigns_pool():
    assert _earlier_beside_note([_earlier("40")]) == (
        "An earlier hpc-bridge session's block job 40 still bills beside this one: stop_endpoint cancels both. ")
    assert _earlier_beside_note([_earlier("40", "41"), _earlier("42")]) == (
        "An earlier hpc-bridge session's block jobs 40, 41, 42 still bill beside this one: stop_endpoint cancels them "
        "all. ")
    assert _earlier_beside_note([replace(_earlier("40"), ours=True)]) == (
        "This hpc-bridge session's block job 40 still bills beside this one: stop_endpoint cancels both. ")
    assert _earlier_beside_note([_earlier("40")], pool=True) == (
        "An earlier hpc-bridge session's block job 40 still bills on this endpoint, beside the blocks this campaign's "
        "pool starts: stop_endpoint cancels it, and the pool's blocks too unless it keeps the campaign "
        "(campaigns=\"keep\"); say it to the user with these terms. ")
    assert _earlier_beside_note([_earlier("40", "41")], pool=True) == (
        "An earlier hpc-bridge session's block jobs 40, 41 still bill on this endpoint, beside the blocks this "
        "campaign's pool starts: stop_endpoint cancels them, and the pool's blocks too unless it keeps the campaign "
        "(campaigns=\"keep\"); say it to the user with these terms. ")


def test_an_earlier_block_the_endpoint_started_is_never_said_to_end_with_a_stop():
    """No row: a facility endpoint's block, or one that an older hpc-bridge had the user's endpoint start."""
    b = replace(_earlier(), job="40", verified=False, row=None)
    assert _earlier_beside_note([b]) == (
        "An earlier hpc-bridge session's block job 40 still bills on this endpoint, beside this one: the endpoint "
        "started it, so stop_endpoint cannot end it — the user cancels it on the facility. ")
    assert _earlier_beside_note([b, replace(b, job="42")], pool=True) == (
        "An earlier hpc-bridge session's block jobs 40, 42 still bill on this endpoint, beside the blocks this "
        "campaign's pool starts: the endpoint started them, so stop_endpoint cannot end them — the user cancels them "
        "on the facility. ")
    # Beside a node job of an earlier session's, which a stop does end: each said for itself.
    assert _earlier_beside_note([b, _earlier("41")]) == _earlier_beside_note([_earlier("41")]) + _earlier_beside_note([b])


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
    zone = time.strftime("%Z", time.localtime(at))
    assert phrases._wall_clock(at + 120) == f"12:02 {zone}"
    assert phrases._wall_clock(at - 2 * 86400) == time.strftime("%b %d 12:00 %Z", time.localtime(at - 2 * 86400))
    now = time.monotonic()
    assert phrases._clock_time(now + 660, now) == f"12:11 {zone} (in ~11 min)"
    assert phrases._clock_time(now - 300, now) == f"11:55 {zone} (~5 min ago)"
    assert phrases._clock_time(now + 10, now) == f"12:00 {zone} (about now)"
    assert phrases._clock_time(now + 60, now, rel=False) == f"12:01 {zone}"


@pytest.mark.parametrize("theirs", [True, False], ids=["a facility endpoint", "an endpoint the user runs"])
def test_a_check_a_stop_leaves_queued_names_its_terms_and_who_starts_its_block(monkeypatch, theirs):
    monkeypatch.setattr(phrases, "time", _Wall(_noon()))
    app = AppCtx(facility=MEPFacility(endpoint_id="e", name="m", user_opts={}) if theirs else FakeFacility(),
                 profile=Profile())
    now = time.monotonic()
    own = LeftBlock(endpoint_id="e", job=None, until=None, left_at=now, how="stop", kind="check", partition="debug",
                    account="acct")
    older = LeftBlock(endpoint_id="e", job=None, until=None, left_at=now - 600, how="detach", kind="check",
                      partition=None, account=None)
    text = _no_cancel_notice(app, [own, older], now, current=own)
    assert ("A check of ours is still queued there (partition 'debug', account 'acct'): the "
            f"{'facility' if theirs else 'endpoint'} will start (or keep) a block for it") in text
    assert text.startswith("NO CANCEL WAS ISSUED: hpc-bridge has no cancel channel on "
                           f"{'a facility endpoint' if theirs else 'an endpoint the user runs'}.")
    zone = time.strftime("%Z", time.localtime(_noon()))
    assert f"A check of ours was still queued there (the default partition at 11:50 {zone}) when an earlier stop" in text
