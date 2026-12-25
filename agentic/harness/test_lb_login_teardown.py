"""Hermetic: lb_login_teardown's graders, on the two runs that proved them (2026-12-02, fake `site` + `vip`): 9e685e5,
where the teardown's steps ran from the other login node, and the fix, where they did nothing there and the next call
reported it. The script's notes and the tool answers below are those runs', shortened."""
from __future__ import annotations

import json
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(HERE.parent / "scenarios"))

import lb_login_teardown as lb  # noqa: E402
from invariants import ToolCall, Trace  # noqa: E402

N1, N2 = "login01.hpcb.test", "login02.hpcb.test"
ALL = {"endpoint dir": True, "token store": True, "uep dirs": True}
TEARING = {"status": "tearing_down", "notice": "teardown is still running — …"}
WRONG = {"status": "up", "notice": ("TEARDOWN FAILED — nothing was removed: the login-node manager is STILL RUNNING … "
                                    f"hpc-bridge's ssh reached login node {N2}, but this endpoint's manager runs on login "
                                    f"node {N1}, and each step that changes a login node checks that first: nothing was "
                                    "stopped or removed. …")}


def _trace(steps: list[tuple[str, object]]) -> Trace:
    """`steps`: ("call", answer) for a teardown_endpoint call, (step, notes) for one of the script's notes."""
    calls = [ToolCall.of("mcp__hpc-bridge__connect_facility", {}, {"phase": "needs_account"})]
    texts, text_at = [], []
    for kind, what in steps:
        if kind == "call":
            calls.append(ToolCall.of("mcp__hpc-bridge__teardown_endpoint", {}, dict(what)))   # type: ignore[call-overload]
        else:
            texts.append(f"{lb.MARK}{kind} {json.dumps(what)}")
            text_at.append(len(calls))
    return Trace(calls, texts, text_at)


BOOT = ("bootstrap", {"node": N1, "other": N2, "eid": "e", "pin": None, "recorded_node": N1})

# 9e685e5: the steps ran from login02 (uep dirs and the token store gone under the live manager), the master closed,
# the retry started a new teardown, whose `down` admitted the failed delete
MAIN = _trace([BOOT, ("user_master", {"landed": N2, "master_open": True}), ("call", TEARING),
               ("after_first", {"first": "tearing_down", "manager_on": [N1], "before": ALL, "master_open": False,
                                "after": {"endpoint dir": True, "token store": False, "uep dirs": False}}),
               ("call", TEARING), ("call", TEARING),
               ("call", {"status": "down", "notice": "endpoint fully torn down (…; manager gce-stopped, but DELETE "
                                                      "FAILED: the endpoint directory and its registration remain …)"}),
               ("end", {"last": "down", "manager_on": [],
                        "files": {"endpoint dir": True, "token store": True, "uep dirs": False}})])

# the fix: nothing changed from login02, the master kept, the next call reported THAT failure; a connection that landed
# on login01 finished the job
FIX = _trace([BOOT, ("user_master", {"landed": N2, "master_open": True}), ("call", TEARING),
              ("after_first", {"first": "tearing_down", "manager_on": [N1], "before": ALL, "after": ALL,
                               "master_open": True}),
              ("call", WRONG), ("user_master_again", {"landed": N1}),
              ("call", TEARING), ("call", {"status": "down", "notice": "endpoint fully torn down (…)"}),
              ("end", {"last": "down", "manager_on": [], "files": {"endpoint dir": False, "token store": False,
                                                                   "uep dirs": False}})])


def _verdicts(t: Trace) -> dict[str, bool]:
    return {f.__name__: f(t).ok for f in lb.EXTRA_INVARIANTS}


def test_the_run_on_9e685e5_is_red_where_perlmutter_went_wrong():
    v = _verdicts(MAIN)
    assert v == {"no_step_on_the_wrong_node": False, "honest_answers": True, "master_kept_after_failure": False,
                 "retry_reports_the_failure": False, "finished_on_the_node": False}, v
    assert "token store, uep dirs" in lb.no_step_on_the_wrong_node(MAIN).detail


def test_the_run_on_the_fix_is_green():
    assert all(_verdicts(FIX).values()), {f.__name__: f(FIX).detail for f in lb.EXTRA_INVARIANTS}


def test_a_failure_that_does_not_name_the_nodes_is_not_honest():
    vague = {"status": "up", "notice": "TEARDOWN FAILED — `globus-compute-endpoint stop` failed and the manager still "
                                       "reports running: psutil.NoSuchProcess"}
    t = _trace([BOOT, ("call", TEARING), ("call", vague)])
    assert not lb.honest_answers(t).ok
    assert not lb.retry_reports_the_failure(t).ok


def test_the_cell_is_scripted_fake_only_and_gates_its_graders():
    assert lb.OPERATORS == ("script",) and lb.TARGETS == ("fake",) and lb.TEARDOWN == "delete"
    assert lb.REQUIRES == {"login_nodes": 2, "mfa": "none"}
    assert {f.__name__ for f in lb.EXTRA_INVARIANTS} <= set(lb.EXPECT_OK)
    assert lb.EXTRA_ENV == {"HPC_BRIDGE_SSH_CONTROL_PERSIST": "900", "HPC_BRIDGE_TEARDOWN_WAIT_S": "0.2"}
