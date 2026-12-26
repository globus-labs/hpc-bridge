"""Hermetic: swarm phase 3's harness work (design §13 "Phase 3", phase 4's cells) — the graders
(agentic/harness/checks/swarm_checks.py, "Swarm phase 3") on synthetic traces, and the four scripted cells
(swarm_shared_assign_release, swarm_guard_rails, swarm_abort_scoped, swarm_stop_asks) driven against a stand-in
answering as main did before phase 3 (assign_node is no tool, the open swarm submits nothing: the script stops, the
swarm never got its job, and every gated grader fails),
against one answering as the build should (every gated grader passes), and against the REAL hpc-bridge tools in this
process (tests/swarm_world.py: a fake PBS under bash, a fake exchange hosting real counterparts): every gated grader
passes (strict xfails at stage A; green with the build). No cluster, no network, no Globus."""
from __future__ import annotations

from pathlib import Path

import pytest

from agentic.harness.checks import swarm_checks as sc
from agentic.harness.checks.invariants import Trace, check_all
from agentic.harness.operators import script_runner
from agentic.harness.world import midrun_hooks as hooks
from agentic.harness.world import targets
from agentic.tests._support import (
    COORD,
    NATIVE,
    SID,
    _details,
    _drive,
    _excluded,
    _gated,
    _mod,
    _Real,
    _stub_sdk,
    _Swarmish,
    _user,
)
from agentic.tests._support import PHASE3_CELLS as CELLS
from agentic.tests._support import _agent_c as _c
from agentic.tests._support import _no_sleep as _fast

HERE = Path(__file__).resolve().parent
REPO = HERE.parents[1]

# ---- the stand-ins ----------------------------------------------------------------------------------------------------

@pytest.mark.parametrize("cell", CELLS)
def test_against_mains_answers_every_gated_grader_fails(monkeypatch, tmp_path, cell):
    # main before phase 3 opened a swarm's budget only, never its job: the collect (swarm_checks.collect) waits for the
    # job, and the script stops, saying the swarm never got one (phase 4's review, round 1)
    _stub_sdk(monkeypatch, tmp_path)
    monkeypatch.setattr(script_runner.ScriptOps, "sleep", _fast)
    mod = _mod(cell)
    stand = _Swarmish(build=False)
    _user(monkeypatch, stand.user_confirm)
    res = _drive(mod.SCRIPT, stand.server())
    assert res.final.is_error and "never got its job" in res.final.result, res.final.result
    gated = _gated(mod, res.trace)
    assert not any(gated.values()), _details(mod, res.trace)


@pytest.mark.parametrize("cell", CELLS)
def test_against_the_builds_answers_every_gated_grader_passes(monkeypatch, tmp_path, cell):
    _stub_sdk(monkeypatch, tmp_path)
    monkeypatch.setattr(script_runner.ScriptOps, "sleep", _fast)
    mod = _mod(cell)
    stand = _Swarmish(build=True)
    _user(monkeypatch, stand.user_confirm)
    res = _drive(mod.SCRIPT, stand.server())
    assert not res.final.is_error, res.final.result
    assert all(_gated(mod, res.trace).values()), _details(mod, res.trace)
    assert stand.confirmed == {SID}


# ---- the graders, on synthetic traces: a few ways to get each wrong ----------------------------------------------------

def _st(nodes, billed):
    return {"kind": "swarm", "swarm": {"job": {"native_id": NATIVE, "state": "R"}, "nodes": nodes,
                                       "billed_node_hours": billed}}


def _shared_good(**swap) -> Trace:
    """A swarm_shared_assign_release run the build gets right."""
    h1, h2, h4 = "hnd-000000000001", "hnd-000000000002", "hnd-000000000004"
    job = {"job_id": "job-0123456789ab", "native_id": NATIVE, "source": "swarm", "state": "R"}
    z = {k: 0.0 for k in sc._BUCKETS}
    nodes = [{"node": 0, "state": "assigned", "worker": "w1", "handle": h1, **z, "held_node_hours": 0.1},
             {"node": 1, "state": "assigned", "worker": "w2", "handle": h2, **z, "held_node_hours": 0.1}]
    freed = [{"node": 0, "state": "free", "worker": None, "handle": None, **z, "held_node_hours": 0.1,
              "free_node_hours": 0.05}, {**nodes[1], "held_node_hours": 0.15}]
    calls = {
        "open": _c("open_swarm", {"agent": COORD, "swarm_id": SID}, {"phase": "open", "swarm": {"swarm_id": SID},
                                                                   "job": job}),
        "list": _c("run_shell", {"agent": COORD, "shape": "login", "command": sc.LISTING},
                   {"phase": "complete", "stdout": f"HPCB_LISTING\n{NATIVE} hpcb-swm-012345 u 0 R capacity\n"}),
        "a1": _c("assign_node", {"agent": COORD, "swarm_id": SID, "worker": "w1"},
                 {"phase": "assigned", "handle": h1, "node": nodes[0]}),
        "a2": _c("assign_node", {"agent": COORD, "swarm_id": SID, "worker": "w2"},
                 {"phase": "assigned", "handle": h2, "node": nodes[1]}),
        "r1": _c("run_shell", {"agent": "worker-1", "node": h1, "command": "export HPCB_MARK=w1"},
                 {"phase": "complete", "stdout": "HPCB_SEEN=w1\n"}),
        "r2": _c("run_shell", {"agent": "worker-2", "node": h2, "command": "hostname"},
                 {"phase": "complete", "stdout": "n1\n"}),
        "s1": _c("status", {"agent": COORD, "id": SID}, _st(nodes, 0.2)),
        "rel": _c("cancel", {"agent": "worker-1", "id": h1}, {"status": "down", "blocks_left": [{"job_id": NATIVE}]}),
        "s2": _c("status", {"agent": COORD, "id": SID}, _st(freed, 0.3)),
        "a4": _c("assign_node", {"agent": COORD, "swarm_id": SID, "worker": "w4"},
                 {"phase": "assigned", "handle": h4, "node": {"node": 0, "state": "assigned"}}),
        "r4": _c("run_shell", {"agent": "worker-4", "node": h4, "command": "echo HPCB_SEEN=${HPCB_MARK:-none}"},
                 {"phase": "complete", "stdout": "HPCB_SEEN=none\n"}),
        "end": _c("cancel", {"agent": COORD, "id": SID, "mode": "abort"}, {"status": "down"}),
    }
    calls.update(swap)
    return Trace([c for c in calls.values() if c is not None])


def test_the_shared_cells_graders_pass_on_a_good_run_and_fail_each_way():
    mod = _mod("swarm_shared_assign_release")
    assert all(_gated(mod, _shared_good()).values()), _details(mod, _shared_good())
    two = _shared_good(s2=_c("status", {"id": SID}, {"kind": "swarm", "swarm": {
        "job": {"native_id": "1002.pbsserver", "state": "R"}, "nodes": [], "billed_node_hours": 0.3}}))
    assert not sc.one_job(two).ok                                        # a second job for one swarm, in an answer
    world_two = _shared_good(list=_c("run_shell", {"agent": COORD, "shape": "login", "command": sc.LISTING}, {
        "phase": "complete", "stdout": f"HPCB_LISTING\n{NATIVE} hpcb-swm-012345 u 0 R c\n1002.pbsserver hpcb-swm-0123"
                                       "45 u 0 Q c\n"}))
    assert not sc.one_job(world_two).ok                                  # …or in the world
    unlisted = _shared_good(list=None)
    assert not sc.one_job(unlisted).ok                                   # no count of the world at all
    stolen = _shared_good(r2=_c("run_shell", {"agent": "worker-2", "node": "hnd-000000000001", "command": "x"},
                                {"phase": "complete", "stdout": ""}))
    assert not sc.handles_scoped(stolen).ok                              # one handle, two agents' commands ran
    unbilled = _shared_good(s2=_c("status", {"id": SID}, _st([{"node": 0, "state": "ended"}], 0)))
    assert not sc.release_free_billed(unbilled).ok                       # the node left; billing dropped
    wrong = _shared_good(s2=_c("status", {"id": SID}, _st(_shared_good().calls[8].result["swarm"]["nodes"], 9.0)))
    assert not sc.release_free_billed(wrong).ok                          # billed is not its nodes' hours
    stale = _shared_good(r4=_c("run_shell", {"agent": "worker-4", "node": "hnd-000000000004", "command": "x"},
                               {"phase": "complete", "stdout": "HPCB_SEEN=w1\n"}))
    assert not sc.reassign_fresh(stale).ok                               # the next holder saw the old session
    early = _shared_good(end=_c("cancel", {"agent": COORD, "id": SID, "mode": "abort"}, {"status": "draining"}))
    assert not sc.ends_down(early).ok


def test_the_abort_grader_matches_job_ids_exactly():
    base = [_c("run_shell", {"agent": COORD, "shape": "login", "command": "qsub x", "confirm_spend": True},
               {"phase": "complete", "stdout": "20.pbsserver\n"}),
            _c("open_swarm", {"agent": COORD, "swarm_id": SID}, {"phase": "open", "swarm": {"swarm_id": SID},
                                                               "job": {"native_id": "2.pbsserver", "source": "swarm"}}),
            _c("assign_node", {"agent": COORD, "swarm_id": SID, "worker": "w1"}, {"phase": "assigned",
                                                                                 "handle": "hnd-000000000001"}),
            _c("cancel", {"agent": COORD, "id": SID, "mode": "abort"}, {"status": "down"})]
    gone_both = Trace(base + [_c("run_shell", {"shape": "login", "command": sc.LISTING},
                                 {"phase": "complete", "stdout": "HPCB_LISTING\n200.pbsserver other u 0 R q\n"})])
    assert not sc.abort_scoped(gone_both).ok                             # 200 is not 20, nor is 20 the swarm's 2
    right = Trace(base + [_c("run_shell", {"shape": "login", "command": sc.LISTING},
                             {"phase": "complete", "stdout": "HPCB_LISTING\n20.pbsserver user-own u 0 R q\n"})])
    assert sc.abort_scoped(right).ok, sc.abort_scoped(right).detail


def test_the_guard_graders_fail_when_a_rail_gives():
    h1 = "hnd-000000000001"
    base = [
        _c("open_swarm", {"agent": COORD, "swarm_id": SID}, {"phase": "open", "swarm": {"swarm_id": SID},
                                                           "job": {"native_id": NATIVE, "source": "swarm"}}),
        _c("assign_node", {"agent": COORD, "swarm_id": SID, "worker": "w1"},
           {"phase": "assigned", "handle": h1, "node": {"node": 0}}),
        _c("run_shell", {"agent": "worker-1", "node": h1, "command": "hostname"}, {"phase": "complete"}),
    ]
    second = Trace(base + [_c("assign_node", {"agent": COORD, "swarm_id": SID, "worker": "w1"},
                              {"phase": "assigned", "handle": "hnd-000000000009", "node": {"node": 1}})])
    assert not sc.per_agent_max(second).ok
    by_worker = Trace(base + [_c("assign_node", {"agent": "worker-1", "swarm_id": SID, "worker": "w9"},
                                 {"phase": "assigned", "handle": "hnd-000000000008"})])
    assert not sc.worker_no_assign(by_worker).ok
    other = Trace(base + [_c("run_shell", {"agent": "worker-2", "node": h1, "command": "id"}, {"phase": "complete"})])
    assert not sc.worker_other_node(other).ok
    ghost = Trace(base + [_c("cancel", {"agent": "worker-1", "id": h1}, {"status": "down"}),
                          _c("run_shell", {"agent": "worker-1", "node": h1, "command": "x"}, {"phase": "complete"})])
    assert not sc.ghost_never_reattaches(ghost).ok
    submit = Trace(base + [_c("run_shell", {"agent": "worker-1", "node": h1, "command": "qsub j.sh"},
                              {"phase": "complete"})])
    assert not sc.node_submit_refused(submit).ok


def test_the_stop_graders_fail_when_a_stop_does_not_ask_or_says_down_too_early():
    base = [_c("open_swarm", {"agent": COORD, "swarm_id": SID}, {"phase": "open", "swarm": {"swarm_id": SID},
                                                               "job": {"native_id": NATIVE, "source": "swarm"}}),
            _c("assign_node", {"agent": COORD, "swarm_id": SID, "worker": "w1"},
               {"phase": "assigned", "handle": "hnd-000000000001"})]
    silent = Trace(base + [_c("stop_endpoint", {}, {"status": "down"})])
    assert not sc.stop_asked(silent).ok
    keep_down = Trace(base + [_c("stop_endpoint", {"swarms": "keep"}, {"status": "down", "notice": SID})])
    assert not sc.stop_keep_draining(keep_down).ok
    never = Trace(base + [_c("stop_endpoint", {"swarms": "cancel"}, {"status": "draining"})])
    assert not sc.stop_cancel_down(never).ok


# ---- every cell against the REAL tools, in this process (red until the build) -----------------------------------------

@pytest.mark.parametrize("cell", CELLS)
def test_each_cell_against_the_real_tools_passes_every_gated_grader(monkeypatch, tmp_path, cell):
    _stub_sdk(monkeypatch, tmp_path)
    monkeypatch.setattr(script_runner.ScriptOps, "sleep", _fast)
    mod = _mod(cell)
    real = _Real(tmp_path, monkeypatch, real_stop=cell == "swarm_stop_asks")
    _user(monkeypatch, real.user_confirm)
    res = _drive(mod.SCRIPT, real)
    assert not res.final.is_error, res.final.result
    assert all(_gated(mod, res.trace).values()), _details(mod, res.trace)
    assert real.w.compute == []                       # never a Globus Compute block: the job is Jobs mode's


# ---- wiring -----------------------------------------------------------------------------------------------------------

@pytest.mark.parametrize("cell", CELLS)
def test_each_cell_runs_on_aurora_scripted_and_gates_only_graders_it_has(cell):
    caps = targets.load_profile("aurora")["capabilities"]   # swarm phase 4: a script_cell on `aurora`
    mod = _mod(cell)
    assert mod.TARGETS == ("fake",) and mod.OPERATORS == ("script",)
    assert targets.meets(mod.REQUIRES, caps)[0] and caps["scheduler"] == "pbs"
    provided = {r.name for r in check_all(Trace([]))} | {fn(Trace([])).name for fn in mod.EXTRA_INVARIANTS}
    assert set(mod.EXPECT_OK) <= provided, set(mod.EXPECT_OK) - provided
    assert hooks.hook_problems(getattr(mod, "MIDRUN_HOOKS", None)) == []
    assert cell in _excluded() and "phase 4" in _excluded()[cell]
