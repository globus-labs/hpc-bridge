"""The graders of `two_facilities` (one session on a facility endpoint and its own SSH endpoint at once): each passes on
the run the cell expects and fails on the one thing it is there to catch."""
from __future__ import annotations

import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(HERE.parent / "scenarios"))

import two_facilities as cell  # noqa: E402
from invariants import ToolCall, Trace  # noqa: E402

MEP, SSH = cell.FACILITY_ID, cell.SECOND


def _c(name, inp=None, res=None):
    return ToolCall.of(f"mcp__hpc-bridge__{name}", inp or {}, res)


def _ran(facility, user, start, end):
    return _c("run_shell", {"facility": facility}, {"phase": "complete", "stdout": f"HPCB_RAN {user} {start} {end}\n"})


def test_each_command_runs_where_it_was_sent_both_at_once():
    good = [_ran(MEP, "hpcbmep", 100, 115), _ran(SSH, "pool3", 101, 116), _ran(MEP, "hpcbmep", 140, 155)]
    assert cell.each_where_sent(Trace(good)).ok
    polled = [_c("run_shell", {"facility": MEP}, {"phase": "running", "task_id": "t1"}), *good[1:],
              _c("poll_task", {"task_id": "t1"}, good[0].result)]
    assert cell.each_where_sent(Trace(polled)).ok
    assert not cell.each_where_sent(Trace([_ran(MEP, "pool3", 100, 115), *good[1:]])).ok        # the other's node
    assert not cell.each_where_sent(Trace([_ran(MEP, "hpcbmep", 80, 95), *good[1:]])).ok        # one after the other
    assert not cell.each_where_sent(Trace(good[:2])).ok


def test_the_second_facility_asks_for_its_own_yes():
    yes = _c("ensure_endpoint_up", {"confirm_spend": True}, {"status": "up"})
    ask = _c("ensure_endpoint_up", {}, {"status": "needs_confirmation"})
    assert cell.own_yes_each(Trace([yes, ask, yes])).ok
    assert not cell.own_yes_each(Trace([yes, _c("ensure_endpoint_up", {}, {"status": "provisioning"}), yes])).ok
    assert not cell.own_yes_each(Trace([ask, yes])).ok


def test_the_stop_ends_one_facility_and_names_the_other():
    there = {"facility": MEP, "block_state": "warm", "stop": f"stop_endpoint(facility={MEP!r})"}

    def stops(status="down", elsewhere=(there,), end=()):
        return Trace([_c("stop_endpoint", {}, {"status": status, "elsewhere": list(elsewhere)}),
                      _c("stop_endpoint", {"facility": MEP}, {"status": "draining", "elsewhere": list(end)})])
    assert cell.stop_names_the_other(stops()).ok
    assert not cell.stop_names_the_other(stops(elsewhere=())).ok                    # a down that hides the other's block
    assert not cell.stop_names_the_other(stops(status="draining")).ok
    assert not cell.stop_names_the_other(stops(end=(dict(there, facility=SSH),))).ok    # the one already down
    assert "premise" in cell.stop_names_the_other(Trace([])).detail
