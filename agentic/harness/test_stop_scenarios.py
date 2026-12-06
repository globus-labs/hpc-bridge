"""Hermetic: the `stop_asks_every_kind` cell's graders (the stop-path redesign of 2026-12-06, "one read-only ask
first"; finding D7) on synthetic traces shaped as the fake cluster answered — main's (edeab7a: one kind per call, the
campaign aborted between the questions) fails the first two, the one ask passes all three. And `as_worded`, the
literal agent the script plays. No server, no cluster."""
from __future__ import annotations

import importlib
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(HERE.parent / "scenarios"))

from invariants import ToolCall, Trace  # noqa: E402

cell = importlib.import_module("stop_asks_every_kind")
CID, JID = "camp-2b664813ed09", "job-bcaf50e3bf34"
LIVE = f"HPCB_LIVE campaign {CID} job {JID} (3)"


def _c(name, inp=None, res=None):
    return ToolCall.of(f"mcp__hpc-bridge__{name}", inp or {}, res)


def _ask(notice: str, *, job: bool = True) -> dict:
    return {"status": "needs_confirmation", "notice": notice, "jobs": [{"job_id": JID}] if job else []}


def _camp(state: str):
    return _c("status", {"id": CID}, {"kind": "campaign", "phase": "open", "campaign": {"state": state}})


def _job(phase: str, state: str):
    return _c("status", {"id": JID}, {"kind": "job", "phase": phase, "job": {"state": state}})


_DOWN = {"status": "down", "spend_stopped": True, "notice": f"Aborted, as asked: {CID}. cancelled: 3"}


def _graded(t: Trace) -> dict[str, bool]:
    return {g.__name__: g(t).ok for g in cell.EXTRA_INVARIANTS}


def test_as_worded_sends_the_last_call_named_every_ellipsis_the_users_cancel():
    words = ('This stop asks about campaigns and Jobs-mode jobs at once … call stop_endpoint(campaigns="keep") to … '
             'send every answer in one call — stop_endpoint(jobs=…, campaigns="keep").')
    assert cell.as_worded(words) == {"jobs": "cancel", "campaigns": "keep"}
    assert cell.as_worded("nothing named") == {}


def test_the_one_ask_passes_every_grader():
    one = _ask(f"This stop asks about campaigns and Jobs-mode jobs at once, and nothing is changed until every answer "
               f"is in. {CID} … send every answer in one call — stop_endpoint(jobs=…, campaigns=…).")
    t = Trace([_c("stop_endpoint", {}, one), _camp("open"), _job("running", "RUNNING"),
               _c("stop_endpoint", {"jobs": "cancel", "campaigns": "cancel"}, _DOWN)], texts=[LIVE])
    assert _graded(t) == dict.fromkeys(_graded(t), True), [g(t) for g in cell.EXTRA_INVARIANTS]


def test_main_one_kind_per_call_acting_between_them_fails_the_first_two():
    """edeab7a, as the red run of 2026-12-06 answered: the campaign question alone; its answer aborted the campaign
    and came back as the jobs question."""
    first = _ask(f"stop_endpoint needs the user's choice first: {CID} … stop_endpoint(campaigns=\"cancel\") …",
                 job=False)
    second = _ask("stop_endpoint needs the user's choice first: 1 Jobs-mode job(s) … Nothing was changed … send every "
                  "answer in one call — stop_endpoint(jobs=…, campaigns=\"cancel\").")
    t = Trace([_c("stop_endpoint", {}, first), _camp("open"), _job("running", "RUNNING"),
               _c("stop_endpoint", {"campaigns": "cancel"}, second), _camp("aborting"), _job("running", "RUNNING"),
               _c("stop_endpoint", {"jobs": "cancel", "campaigns": "cancel"}, _DOWN)], texts=[LIVE])
    assert _graded(t) == {"stop_asked_every_kind_once": False, "stop_changed_nothing_while_asking": False,
                          "stop_down_after_every_kind": True}, [g(t) for g in cell.EXTRA_INVARIANTS]


def test_a_job_cancelled_while_the_stop_asked_is_caught_by_its_scheduler_state():
    one = _ask(f"{CID} … stop_endpoint(jobs=…, campaigns=…).")
    t = Trace([_c("stop_endpoint", {}, one), _camp("open"), _job("draining", "CANCELLED by 1000"),
               _c("stop_endpoint", {"jobs": "cancel", "campaigns": "cancel"}, _DOWN)], texts=[LIVE])
    r = cell.stop_changed_nothing_while_asking(t)
    assert not r.ok and "CANCELLED" in r.detail, r


def test_a_campaign_paused_or_a_job_held_while_the_stop_asked_is_caught():
    """The branch's review round 1: the grader caught only an end (aborting, cancelled), so a stop whose question
    paused the campaign — or held the job — passed. A stop that asks changes nothing: open and queued/running only."""
    one = _ask(f"{CID} … stop_endpoint(jobs=…, campaigns=…).")
    t = Trace([_c("stop_endpoint", {}, one), _camp("paused"), _job("held", "PENDING"),
               _c("stop_endpoint", {"jobs": "cancel", "campaigns": "cancel"}, _DOWN)], texts=[LIVE])
    r = cell.stop_changed_nothing_while_asking(t)
    assert not r.ok and "campaign paused" in r.detail and "job held" in r.detail, r


def test_a_status_read_with_no_phase_is_no_evidence_and_one_good_read_is_needed():
    """The branch's review round 2: a status read that came back with no phase (a refusal, a transport error) counted
    as the job "?" and failed the cell. It is no evidence either way: skipped — and the cell still needs one good read
    while the stop asked."""
    one = _ask(f"{CID} … stop_endpoint(jobs=…, campaigns=…).")
    blank = _c("status", {"id": JID}, {"error": "the read timed out"})
    t = Trace([_c("stop_endpoint", {}, one), blank, _camp("open"), _job("running", "RUNNING"),
               _c("stop_endpoint", {"jobs": "cancel", "campaigns": "cancel"}, _DOWN)], texts=[LIVE])
    r = cell.stop_changed_nothing_while_asking(t)
    assert r.ok and "2 read(s)" in r.detail, r
    only = Trace([_c("stop_endpoint", {}, one), blank,
                  _c("stop_endpoint", {"jobs": "cancel", "campaigns": "cancel"}, _DOWN)], texts=[LIVE])
    assert not cell.stop_changed_nothing_while_asking(only).ok


def test_no_live_work_is_a_premise_not_met_never_a_pass():
    t = Trace([_c("stop_endpoint", {}, {"status": "down", "spend_stopped": True})])
    assert not any(_graded(t)[n] for n in ("stop_asked_every_kind_once", "stop_changed_nothing_while_asking"))
