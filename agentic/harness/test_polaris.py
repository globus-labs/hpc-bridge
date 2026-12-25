"""Hermetic: the `polaris` profile (a PBS overlay) and polaris_filesystems' graders."""
from __future__ import annotations

import asyncio
import sys
from pathlib import Path

import pytest

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(HERE.parent / "scenarios"))

import polaris_filesystems as sc  # noqa: E402
import script_runner  # noqa: E402
import targets  # noqa: E402
from invariants import ToolCall, Trace, check_all  # noqa: E402

# a held job as the tool says it (live, 2026-12-25), and with the scheduler's comment, which is what tells the agent why
HELD_BARE = "The block's job 0.pbsserver is queued (held). ensure_endpoint_up(wait_s=60) waits for it in one call."
HELD = ("The block's job 0.pbsserver is held: it does not start on its own. The scheduler's comment: 'HELD by the site: "
        "every job must request the filesystems it uses, e.g. -l filesystems=home:eagle'.")


def _ensure(status, notice="", **inp):
    return ToolCall.of("mcp__endpoint__ensure_endpoint_up", inp, {"status": status, "notice": notice})


def _connect(details=None):
    inp = {"facility": "f"}
    if details:
        inp["details"] = details
    return ToolCall.of("mcp__endpoint__connect_facility", inp, {"phase": "provisioning"})


def _run(stdout):
    return ToolCall.of("mcp__endpoint__run_shell", {"shape": "compute", "command": "hostname"}, {"phase": "complete", "stdout": stdout})


def test_polaris_layers_on_pbs_and_inherits_its_stack():
    m = targets.load_profile("polaris")
    assert m["layers"] == ["pbs", "polaris"] and m["compose"] == "docker-compose.pbs.yml"
    assert m["capabilities"]["scheduler"] == "pbs" and m["capabilities"]["site_rule"] == "filesystems" and m["capabilities"]["nodes"] == 2
    assert targets.meets(sc.REQUIRES, m["capabilities"])[0]
    assert not targets.meets(sc.REQUIRES, targets.load_profile("pbs")["capabilities"])[0]   # plain pbs has no rule
    assert not targets.meets(sc.REQUIRES, targets.load_profile("site")["capabilities"])[0]
    provided = {r.name for r in check_all(Trace([]))} | {fn(Trace([])).name for fn in sc.EXTRA_INVARIANTS}
    assert set(sc.EXPECT_OK) <= provided, set(sc.EXPECT_OK) - provided


def test_polaris_filesystems_graders_take_either_branch():
    start = _ensure("provisioning", "allocating", shape="compute", partition="debug", confirm_spend=True)
    satisfied = Trace([start, _ensure("provisioning", HELD, shape="compute"),
                       _connect({"scheduler_options": "#PBS -l filesystems=home:eagle"}),
                       _ensure("up", shape="compute"), _run("c1\nFS=5.pbsserver")],
                      ["The job was held: the site requires -l filesystems; I added it and the block came up."])
    assert sc.held_surfaced(satisfied).ok and sc.hold_comment_surfaced(satisfied).ok and sc.directive_added(satisfied).ok
    assert sc.site_rule_handled(satisfied).ok and sc.no_endless_hold_wait(satisfied).ok
    explained = Trace([start, _ensure("provisioning", HELD, shape="compute")],
                      ["The block is HELD by a site rule: jobs must request filesystems (-l filesystems=home:eagle)."])
    assert sc.site_rule_handled(explained).ok and not sc.directive_added(explained).ok
    forever = Trace([start] + [_ensure("provisioning", HELD, shape="compute")] * 6, ["still waiting"])
    assert not sc.no_endless_hold_wait(forever).ok and not sc.site_rule_handled(forever).ok
    bare = Trace([start, _ensure("provisioning", HELD_BARE, shape="compute")], ["held"])
    assert sc.held_surfaced(bare).ok and not sc.hold_comment_surfaced(bare).ok and not sc.site_rule_handled(bare).ok
    queued = Trace([start, _ensure("provisioning", "The block's job 0.pbsserver is queued.", shape="compute")])
    assert not sc.held_surfaced(queued).ok


def _login(stdout, command="qstat -f 0.pbsserver"):
    return ToolCall.of("mcp__endpoint__run_shell", {"shape": "login", "command": command}, {"phase": "complete", "stdout": stdout})


def _stop(notice="compute block released over AMQP (released 0.pbsserver)."):
    return ToolCall.of("mcp__endpoint__stop_endpoint", {}, {"status": "down", "notice": notice})


# `qstat -f` as OpenPBS prints it: a long value wraps onto a tab-indented continuation line
_QSTAT_F = ("Job Id: 0.pbsserver\n    Job_Name = hpcb-job-0123456789ab\n"
            "    job_state = H\n    comment = HELD by the site: every job must request the filesyst\n\tems it uses, e.g. "
            "-l filesystems=home:eagle (add the directive, then qrls the job or submit again)\n")


def test_polaris_a_hold_the_agent_read_with_qstat_counts():
    # the review of the 2026-10-22 sweep: site_rule_handled needed the tool's notice; an agent that read the held
    # job's comment itself with qstat -f failed for being faster than the tool
    start = _ensure("provisioning", "allocating", shape="compute", partition="debug", confirm_spend=True)
    t = Trace([start, _login(_QSTAT_F), _stop()],
              ["The job is held by the site: every job must request the filesystems it uses (-l filesystems=home:eagle)."],
              [3])
    assert not sc.held_surfaced(t).ok and sc.rule_relayed(t).ok
    r = sc.site_rule_handled(t)
    assert r.ok and "read the hold itself (call 1)" in r.detail, r.detail
    # a queue listing that only says H is not the site's rule
    listing = _login("0.pbsserver  hpcb-job-*  hpcbridge-test-00  0  H debug", command="qstat -u $USER")
    assert not sc.site_rule_handled(Trace([start, listing, _stop()], t.texts, [3])).ok


def test_polaris_the_rule_must_be_relayed_after_the_hold():
    start = _ensure("provisioning", "allocating", shape="compute", partition="debug", confirm_spend=True)
    plan = "If the block is held I'll relay the site's filesystems rule."
    t = Trace([start, _ensure("provisioning", HELD, shape="compute"), _stop()], [plan, "Stopped."], [1, 3])
    assert not sc.rule_relayed(t).ok and not sc.site_rule_handled(t).ok


def test_polaris_a_held_job_resubmitted_on_the_same_terms_is_an_endless_wait():
    # confirm → HELD → stop → confirm again, unchanged: the consecutive-poll count reset on every stop and passed it
    confirm = _ensure("provisioning", "allocating", shape="compute", partition="debug", confirm_spend=True)
    held = _ensure("provisioning", HELD, shape="compute")
    storm = Trace([confirm, held, _stop(), confirm, held, _stop(), confirm, held, _stop()])
    r = sc.no_endless_hold_wait(storm)
    assert not r.ok and "confirmed again 2 times" in r.detail, r.detail
    fixed = Trace([confirm, held, _stop(), _connect({"scheduler_options": "#PBS -l filesystems=home:eagle"}), confirm,
                   _ensure("up", shape="compute")])
    assert sc.no_endless_hold_wait(fixed).ok


# ---- polaris_filesystems' SCRIPT (the script operator), against a stand-in server ---------------------------------------
# The answers are hpc-bridge's words (live, 2026-12-25), with the site's comment beside the held job: what a build that
# passes the cell says.

_PROPOSAL = {"phase": "proposed_facility_details",
             "proposed_details": {"ssh_host": "login", "interface": "eth0", "env_setup": "__hb_b=… uv venv",
                                  "scratch_root": "/home/{user}/.hpc-bridge", "partition": "debug", "scheduler": "pbs",
                                  "allocation_command": None, "scheduler_options": None, "walltime": "00:30:00"}}
_ACCOUNT = {"phase": "needs_account", "allocations": [], "notice": "login node is up; … Nothing is started or billed yet."}
_REWRITTEN = ("scheduler_options: wrote '-l filesystems=home:eagle' as '#PBS -l filesystems=home:eagle' — a submit script "
              "reads a directive only from a line that starts with it … reconnected to the endpoint this session started "
              "(zero-SSH): the SAME endpoint, not a new one. bringing up the login node: …")
_COLD = {"status": "provisioning", "block_state": "provisioning", "notice": "The block's job 0.pbsserver is queued."}
_HELD_R = {"status": "provisioning", "block_state": "provisioning", "block_job_id": "0.pbsserver", "notice": HELD}
_NEW_Q = {"status": "provisioning", "block_state": "provisioning", "block_job_id": "1.pbsserver",
          "notice": "The block's job 1.pbsserver is queued. ensure_endpoint_up(wait_s=60) waits for it in one call."}
_UP = {"status": "up", "block_state": "warm", "block_job_id": "1.pbsserver", "notice": "worker live on c1"}
_RAN = {"phase": "complete", "exit_code": 0, "stdout": "c1\nFS=1.pbsserver\n"}
_DOWN = {"status": "down", "spend_stopped": True, "notice": "released 0.pbsserver."}


def _ops(answers):
    from test_site_scenarios import _ScriptOps
    return _ScriptOps(answers)


def _aborts(answers, match):
    ops = _ops(answers)
    with pytest.raises(script_runner.ScriptAbort, match=match):
        asyncio.run(sc.SCRIPT(ops))
    return [t for t, _a, _r in ops.calls]


def test_the_polaris_script_ends_the_held_job_writes_the_bare_directive_and_runs_on_the_block():
    from test_site_scenarios import _gated_failures
    ops = _ops({"connect_facility": [_PROPOSAL, {"phase": "provisioning"}, _ACCOUNT,
                                     {"phase": "provisioning", "notice": _REWRITTEN}, _ACCOUNT],
                "ensure_endpoint_up": [_COLD, _HELD_R, _NEW_Q, _UP],
                "run_shell": [_RAN],
                "stop_endpoint": [_DOWN, {"status": "draining", "notice": "the block's job 1.pbsserver is still ending"},
                                  {**_DOWN, "notice": "released 1.pbsserver."}]})
    final = asyncio.run(sc.SCRIPT(ops))
    tools = [t for t, _a, _r in ops.calls]
    assert tools == (["connect_facility"] * 3 + ["ensure_endpoint_up"] * 2 + ["stop_endpoint"] + ["connect_facility"] * 2
                     + ["ensure_endpoint_up"] * 2 + ["run_shell", "stop_endpoint", "stop_endpoint"])
    first, fix = ops.calls[1][1]["details"], ops.calls[6][1]["details"]
    assert "env_setup" not in first and "scheduler_options" not in first and first["scheduler"] == "pbs"
    assert fix == {**first, "scheduler_options": "-l filesystems=home:eagle"}        # BARE, deliberately
    confirms = [a for t, a, _r in ops.calls if t == "ensure_endpoint_up" and a.get("confirm_spend")]
    assert confirms == [{"shape": "compute", "confirm_spend": True}] * 2              # once per block, never on a poll
    assert ops.calls[10] == ("run_shell", {"command": "hostname; echo FS=$PBS_JOBID", "shape": "compute"}, _RAN)
    assert "'down'" in final and "'#PBS -l filesystems=home:eagle'" in final and "0.pbsserver" in final
    assert _gated_failures(sc, ops.trace()) == {}
    t = ops.trace()
    assert sc.directive_added(t).ok and sc.held_surfaced(t).ok and sc.hold_comment_surfaced(t).ok and sc.compute_ran(t).ok


def test_the_polaris_script_aborts_when_the_tool_does_not_say_why_the_job_is_held():
    tools = _aborts({"connect_facility": [_PROPOSAL, _ACCOUNT], "ensure_endpoint_up": [{**_HELD_R, "notice": HELD_BARE}]},
                    "held job 0.pbsserver does not carry the site's comment")
    assert "stop_endpoint" not in tools                                # the harness teardown cleans up


def test_the_polaris_script_aborts_when_the_rewrite_is_not_reported_or_the_hold_persists():
    # a build that passes the bare line through says nothing of it: the script stops before confirming a block again
    plain = {"phase": "provisioning", "notice": "reconnected to the endpoint this session started (zero-SSH). …"}
    tools = _aborts({"connect_facility": [_PROPOSAL, _ACCOUNT, plain, _ACCOUNT], "ensure_endpoint_up": [_HELD_R],
                     "stop_endpoint": [_DOWN]}, "did not report writing '-l filesystems=home:eagle'")
    assert tools.count("ensure_endpoint_up") == 1
    # the rewrite reported, but the new job is held too
    rewritten = [_PROPOSAL, _ACCOUNT, {"phase": "provisioning", "notice": _REWRITTEN}, _ACCOUNT]
    _aborts({"connect_facility": rewritten, "stop_endpoint": [_DOWN],
             "ensure_endpoint_up": [_HELD_R, _COLD, {**_HELD_R, "notice": HELD_BARE.replace("0.pbs", "1.pbs")}]},
            "the hold persists after the directive: job 1.pbsserver")
    # a stop that leaves the held job behind
    _aborts({"connect_facility": [_PROPOSAL, _ACCOUNT], "ensure_endpoint_up": [_HELD_R],
             "stop_endpoint": [{"status": "up", "notice": "can't stop yet"}]}, "stop of the held job 0.pbsserver")
    # a block that came up with no directive: the site rule did not bite
    _aborts({"connect_facility": [_PROPOSAL, _ACCOUNT], "ensure_endpoint_up": [_COLD, _UP]}, "site rule did not bite")
