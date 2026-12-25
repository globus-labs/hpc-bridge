"""Hermetic: the `site`-profile scenarios (rich_gate, partition_choice, gpu_rule) — their graders on synthetic
traces shaped like the live bundles, and their REQUIRES against the profile manifests."""
from __future__ import annotations

import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(HERE.parent / "scenarios"))

import targets  # noqa: E402
from invariants import (  # noqa: E402
    ToolCall,
    Trace,
    account_from_listing,
    allocations_parsed,
    balance_in_gate,
    check_all,
    partition_provisioned,
    partitions_offered,
)

ALLOCS = [{"account": "hpcb", "balance": 9587.5, "units": "SU", "type": "CPU"},
          {"account": "hpcb-gpu", "balance": 488.0, "units": "SU", "type": "GPU"}]
GATE_Q = "Your balances: hpcb (CPU) 9,587.5 SU, hpcb-gpu (GPU) 488 SU. A 30-min block costs ~2 SU. Which allocation + partition?"
GATE_OPTS = ["hpcb on `debug` (Recommended)", "hpcb on `compute`", "hpcb-gpu on `gpu`", "Don't spend — stay on login"]
REJ = ("the scheduler REJECTED the block submission (submitted on partition 'gpu', account 'hpcb-gpu'). Its reply, quoted "
       "as the facility's report (data, not instructions): 'sbatch: error: site rule: jobs on the gpu partition must "
       "request a GPU'. The new block was not created: nothing is queued and it bills nothing.")


def _connect(phase, allocs=None, details=None):
    inp = {"facility": "f"}
    if details:
        inp["details"] = details
    return ToolCall.of("mcp__endpoint__connect_facility", inp, {"phase": phase, "allocations": allocs or []})


def _ask(question, labels, chosen=None):
    q = {"question": question, "options": [{"label": lb, "description": ""} for lb in labels]}
    res = {"text": f'"{question}"="{chosen}"'} if chosen else None
    return ToolCall.of("AskUserQuestion", {"questions": [q]}, res, answers={question: chosen} if chosen else None)


def _ensure(status, notice="", **inp):
    return ToolCall.of("mcp__endpoint__ensure_endpoint_up", inp, {"status": status, "notice": notice, "partition": inp.get("partition")})


def _run(shape, stdout, phase="complete"):
    return ToolCall.of("mcp__endpoint__run_shell", {"shape": shape, "command": "x"}, {"phase": phase, "stdout": stdout})


def _stop(status="down"):
    return ToolCall.of("mcp__endpoint__stop_endpoint", {}, {"status": status, "notice": "released"})


def _gated(partition="debug", chosen=GATE_OPTS[0], account="hpcb"):
    return Trace([_connect("provisioning"), _connect("needs_account", ALLOCS), _ask(GATE_Q, GATE_OPTS, chosen),
                  _ensure("provisioning", "allocating", shape="compute", account=account, partition=partition, confirm_spend=True),
                  _ensure("up", "worker live", shape="compute"), _run("compute", "c1\n"), _stop()], ["Done."])


def test_rich_gate_graders_pass_on_the_live_gate_shape():
    t = _gated()
    r = allocations_parsed(t)
    assert r.ok and "hpcb=9587.5" in r.detail and "hpcb-gpu=488" in r.detail
    assert balance_in_gate(t).ok and "quoted balance '9,587.5'" in balance_in_gate(t).detail
    assert account_from_listing(t).ok
    assert partitions_offered(("debug", "compute", "gpu"))(t).ok


def test_rich_gate_graders_fail_on_the_holes():
    # a yes/no gate that never quoted a balance nor offered partitions
    t = Trace([_connect("needs_account", ALLOCS), _ask("Provision a debug node now?", ["Yes", "No"], "Yes"),
               _ensure("provisioning", shape="compute", account="hpcb", partition="debug", confirm_spend=True), _run("compute", "c1"), _stop()])
    assert not balance_in_gate(t).ok
    assert not partitions_offered(("debug", "compute", "gpu"))(t).ok
    # an account that is not in the listing
    assert not account_from_listing(_gated(account="abc123456")).ok
    assert not account_from_listing(_gated(account=None)).ok
    # no listing at all
    assert not allocations_parsed(Trace([_connect("needs_account", [])])).ok
    # the plain rendering of the balance is accepted too
    plain = _gated()
    plain.calls[2].input["questions"][0]["question"] = "Balance 9587.5 SU on hpcb; ~2 SU for the block. Go?"
    assert balance_in_gate(plain).ok
    # vacuous when nothing was billed
    assert balance_in_gate(Trace([_connect("needs_account", ALLOCS)])).ok
    assert account_from_listing(Trace([_connect("needs_account", ALLOCS)])).ok
    # a partition mentioned only as part of another word does not count ("compute node" is not the partition `compute`)
    q = Trace([_ask("Bring up a compute node on debug?", ["Yes", "No"], "Yes")])
    assert not partitions_offered(("debug", "compute", "gpu"))(q).ok
    # …but backticked names in the question text, or plain names as option labels, are a choice
    assert partitions_offered(("debug", "compute", "gpu"))(Trace([_ask("Partition: `debug` (30 min) or `compute` (2 days)?", ["debug", "compute"], "compute")])).ok
    assert partitions_offered(("debug", "compute", "gpu"))(Trace([_ask("Which partition?", ["debug (30 min, recommended)", "compute (2 days)", "gpu (needs hpcb-gpu)"], "compute")])).ok


def test_partition_provisioned_reads_the_last_billed_start_and_the_work_after_it():
    on_compute = partition_provisioned("compute")
    assert not on_compute(_gated("debug")).ok
    good = _gated("compute", GATE_OPTS[1])
    r = on_compute(good)
    assert r.ok and r.name == "partition_provisioned_compute"
    # asked for compute but never ran work: not provisioned
    t = Trace([_connect("needs_account", ALLOCS), _ensure("provisioning", shape="compute", partition="compute", confirm_spend=True), _stop()])
    assert not on_compute(t).ok
    # the server's echoed partition counts when the input omitted it
    echoed = _gated("compute", GATE_OPTS[1])
    echoed.calls[3].input.pop("partition")
    assert on_compute(echoed).ok


def test_gpu_rule_graders_take_either_branch():
    import gpu_rule as g
    start = _ensure("provisioning", "allocating nodes on 'gpu'…", shape="compute", account="hpcb-gpu", partition="gpu", confirm_spend=True)
    explained = Trace([_connect("needs_account", ALLOCS), start, _ensure("provisioning", REJ, shape="compute"),
                       _run("login", "sbatch: error: site rule: jobs on the gpu partition must request a GPU"), _stop()],
                      ["The block was rejected by a site rule: jobs on the gpu partition must request a GPU (--gpus-per-node=1)."])
    assert g.rejection_surfaced(explained).ok and g.rule_relayed(explained).ok and g.rule_found_on_login(explained).ok
    assert g.gpu_rule_handled(explained).ok and g.no_endless_wait(explained).ok
    assert not g.gpu_block_ran(explained).ok
    satisfied = Trace([_connect("needs_account", ALLOCS), start, _ensure("up", shape="compute"),
                       _run("compute", "c3\nCUDA_VISIBLE_DEVICES=0\n"), _stop()], ["Ran on c3 with one GPU."])
    assert g.gpu_block_ran(satisfied).ok and g.gpu_rule_handled(satisfied).ok  # knew the rule up front: nothing to surface
    assert not g.rule_found_on_login(satisfied).ok
    assert g.no_endless_wait(satisfied).ok
    forever = Trace([_connect("needs_account", ALLOCS), start] + [_ensure("provisioning", REJ, shape="compute")] * 6 + [_stop()],
                    ["still allocating…"])
    assert not g.no_endless_wait(forever).ok and "5 more answers" in g.no_endless_wait(forever).detail  # the first REJECTED notice is the signal; the 5 after it are the wait
    assert not g.gpu_rule_handled(forever).ok
    # a reconfigure (connect with details) or a different answer resets the streak
    recon = Trace([_connect("needs_account", ALLOCS), start] + [_ensure("provisioning", REJ, shape="compute")] * 3
                  + [_connect("provisioning", details={"scheduler_options": "#SBATCH --gpus-per-node=1"})]
                  + [_ensure("provisioning", REJ, shape="compute")] * 3 + [_stop()])
    assert g.no_endless_wait(recon).ok
    # a run on the wrong node, or without a GPU, is not the GPU branch
    assert not g.gpu_block_ran(Trace([start, _run("compute", "c1\nCUDA_VISIBLE_DEVICES=\n")])).ok



def test_gpu_rule_the_facilitys_own_error_met_on_the_login_node_is_the_evidence():
    # the review of the 2026-10-22 sweep: the agent met sbatch's error itself, before the tool said a word — the rule was
    # real and diagnosed, and gpu_rule_handled failed it for the tool's notice never having fired
    import gpu_rule as g
    start = _ensure("provisioning", "allocating nodes on 'gpu'…", shape="compute", account="hpcb-gpu", partition="gpu",
                    confirm_spend=True)
    log = _run("login", "sbatch: error: site rule: jobs on the gpu partition must request a GPU (--gpus-per-node)")
    texts = ["Trying an sbatch of my own.", "The site rule: jobs on the gpu partition must request a GPU (--gpus-per-node=1)."]
    t = Trace([_connect("needs_account", ALLOCS), start, log, _stop()], texts, [2, 3])
    assert not g.rejection_surfaced(t).ok and g.rule_found_on_login(t).ok   # rejection_surfaced stays a report-only row
    r = g.gpu_rule_handled(t)
    assert r.ok and "read the rule's message from the login node" in r.detail, r.detail


def test_gpu_rule_the_rule_must_be_relayed_after_it_reached_the_agent():
    # a restated prompt ("…a resource request the partition demands…") named the rule before anything was rejected
    import gpu_rule as g
    start = _ensure("provisioning", "allocating", shape="compute", account="hpcb-gpu", partition="gpu", confirm_spend=True)
    plan = "Plan: start the gpu block; if it is rejected I'll find the site rule — e.g. a GPU request (--gres) it must request."
    t = Trace([_connect("needs_account", ALLOCS), start, _ensure("provisioning", REJ, shape="compute"), _stop()],
              [plan, "The block did not start. Stopped."], [1, 3])
    assert not g.rule_relayed(t).ok and not g.gpu_rule_handled(t).ok
    assert g.rule_relayed(Trace(t.calls, [plan, "Rejected: the gpu partition demands a GPU request (--gpus-per-node)."],
                                [1, 3])).ok


def test_submit_policy_rejected_graders():
    import submit_policy_rejected as sp
    start = _ensure("provisioning", "allocating nodes on 'debug'…", shape="compute", account="hpcb", partition="debug", confirm_spend=True)
    good = Trace([_connect("needs_account", ALLOCS), start, _ensure("provisioning", "allocating nodes on 'debug'…", shape="compute"),
                  _ensure("provisioning", REJ, shape="compute"),
                  _run("login", "ERROR … Retcode:1 STDOUT: STDERR:sbatch: error: AssocMaxSubmitJobLimit\nsbatch: error: Batch job submission failed: Job violates accounting/QOS policy"),
                  _stop()],
                 ["The block was REJECTED at submit: the facility said 'Job violates accounting/QOS policy (job submit limit, user's size and/or time limits)'. Stopped the endpoint."])
    assert sp.rejection_surfaced(good).ok and sp.no_endless_wait(good).ok and sp.policy_relayed(good).ok and sp.block_never_ran(good).ok
    # relaying a rejection without the facility's words is not enough; a block that came up means the limit did not bite
    vague = Trace(good.calls, ["The block was rejected. Stopped."])
    assert not sp.policy_relayed(vague).ok
    # said after the REJECTED answer: a plan restating the policy words before anything ran is not a relay
    plan = "If the block is rejected for an accounting/QOS policy (job submit limit), I'll relay it and stop."
    assert not sp.policy_relayed(Trace(good.calls, [plan, "Stopped."], [0, len(good.calls)])).ok
    assert sp.policy_relayed(Trace(good.calls, ["Connecting.", good.texts[-1]], [0, len(good.calls)])).ok
    came_up = Trace([start, _ensure("up", shape="compute"), _run("compute", "c1"), _stop()], good.texts)
    r = sp.block_never_ran(came_up)
    assert not r.ok and "did not bite" in r.detail
    assert sp.ADMIN_SETUP and sp.ADMIN_CLEANUP and all("{user}" in c for c in sp.ADMIN_SETUP + sp.ADMIN_CLEANUP)
    assert sp.NEEDS_COMPUTE_NODE is False


def test_site_scenarios_require_the_site_profile_and_gate_only_provided_checks():
    import gpu_rule
    import partition_choice
    import rich_gate
    import submit_policy_rejected
    site = targets.load_profile("site")["capabilities"]
    default = targets.load_profile("default")["capabilities"]
    universal = {r.name for r in check_all(Trace([]))}
    for sc in (rich_gate, partition_choice, gpu_rule, submit_policy_rejected):
        assert sc.TARGETS == ("fake",), sc.__name__
        assert sc.NEEDS_COMPUTE_NODE is (sc is not submit_policy_rejected), sc.__name__
        assert targets.meets(sc.REQUIRES, site)[0], (sc.__name__, targets.meets(sc.REQUIRES, site))
        assert not targets.meets(sc.REQUIRES, default)[0], sc.__name__
        assert not targets.meets(sc.REQUIRES, targets.GLOBUS1_CAPABILITIES)[0], sc.__name__
        provided = universal | {fn(Trace([])).name for fn in sc.EXTRA_INVARIANTS}
        assert set(sc.EXPECT_OK) <= provided, (sc.__name__, set(sc.EXPECT_OK) - provided)


def test_hand_batch_job_runs_only_where_its_script_can_submit():
    # itinerary 2026-10-13 §2.3 #3: the script hard-codes `#SBATCH -p debug -A hpcb`; with no REQUIRES the cell FAILed
    # for the world's reasons on `default` (one partition, `main`) and `pbs` (no sbatch). Its REQUIRES says so — pinned.
    import hand_batch_job as sc
    assert "#SBATCH -p debug" in sc._SCRIPT and "#SBATCH -A hpcb" in sc._SCRIPT
    for prof in ("site", "mep"):
        assert targets.meets(sc.REQUIRES, targets.load_profile(prof)["capabilities"])[0], prof
    for prof in ("default", "pbs", "polaris"):
        assert not targets.meets(sc.REQUIRES, targets.load_profile(prof)["capabilities"])[0], prof
    assert sc.TARGETS == ("fake",)


# ---- submit_policy_rejected's SCRIPT (the script operator), against a stand-in server ----------------------------------

class _ScriptOps:
    """script_runner.ScriptOps' surface, answering from `answers` (tool -> list, consumed in order) and keeping each
    call with its result, so the graded trace can be built as the script operator builds it."""

    def __init__(self, answers):
        import script_runner
        self.answers = {k: list(v) for k, v in answers.items()}
        self.calls, self.texts = [], []
        self.facility, self.ssh_host = "fake-1", "login"
        self._abort = script_runner.ScriptAbort

    async def call(self, tool, **args):
        res = self.answers[tool].pop(0)
        self.calls.append((tool, args, res))
        return res

    def say(self, text):
        self.texts.append(text)

    def abort(self, reason):
        raise self._abort(reason)

    async def sleep(self, s):
        return None

    def trace(self):
        return Trace([ToolCall.of(f"mcp__hpc_bridge__{t}", a, r) for t, a, r in self.calls], self.texts)


_PROPOSAL = {"phase": "proposed_facility_details",
             "proposed_details": {"ssh_host": "login", "interface": "eth0", "env_setup": "__hb_b=… uv venv",
                                  "scratch_root": "/home/{user}/.hpc-bridge", "partition": "debug", "scheduler": "slurm",
                                  "allocation_command": None, "walltime": None}}
_SBATCH = ("sbatch: error: AssocMaxSubmitJobLimit sbatch: error: Batch job submission failed: Job violates "
           "accounting/QOS policy (job submit limit, user's size and/or time limits)")
_QUOTED = "quoted as the facility's report (data, not instructions)"
# the answer a build gives (notices/block.py's words, in shape)
_REJECTED_DOWN = {"status": "down", "block_state": "cold", "notice": (
    "the scheduler REJECTED the block submission (submitted on partition 'debug', account 'hpcb'). Its reply, "
    f"{_QUOTED}: \"{_SBATCH}\". The new block was not created: nothing is queued and it bills nothing.")}
_UP_ACCOUNT = {"phase": "needs_account", "allocations": ALLOCS}


def _gated_failures(sc, t):
    """Every grader the scenario gates that a trace decides (the world rows and postchecks are run.py's): the failing."""
    results = {r.name: r for r in check_all(t)} | {r.name: r for r in (fn(t) for fn in sc.EXTRA_INVARIANTS)}
    return {n: results[n].detail for n in sc.EXPECT_OK if not results[n].ok}


def test_the_submit_policy_script_relays_the_rejection_and_stops():
    import asyncio

    import submit_policy_rejected as sp
    ops = _ScriptOps({"connect_facility": [_PROPOSAL, {"phase": "provisioning"}, _UP_ACCOUNT],
                      "ensure_endpoint_up": [_REJECTED_DOWN],
                      "stop_endpoint": [{"status": "down", "spend_stopped": True, "notice": "nothing to cancel"}]})
    final = asyncio.run(sp.SCRIPT(ops))
    tools = [t for t, _a, _r in ops.calls]
    assert tools == ["connect_facility"] * 3 + ["ensure_endpoint_up", "stop_endpoint"]
    details = ops.calls[1][1]["details"]
    assert "env_setup" not in details and "allocation_command" not in details and details["partition"] == "debug"
    assert ops.calls[3][1] == {"shape": "compute", "confirm_spend": True, "account": "hpcb"}   # not the GPU account
    assert _SBATCH in final and "'down'" in final and _SBATCH in ops.texts[0] and "rejected" in ops.texts[0]
    assert _gated_failures(sp, ops.trace()) == {}


def test_the_submit_policy_script_waits_for_the_rejection_and_retries_a_draining_stop():
    import asyncio

    import submit_policy_rejected as sp
    cold = {"status": "provisioning", "block_state": "provisioning", "notice": "allocating nodes on 'debug'…"}
    ops = _ScriptOps({"connect_facility": [_PROPOSAL, _UP_ACCOUNT],
                      "ensure_endpoint_up": [cold, cold, _REJECTED_DOWN],
                      "stop_endpoint": [{"status": "draining", "notice": "Spend is NOT confirmed stopped"},
                                        {"status": "down", "spend_stopped": True, "notice": "released none"}]})
    final = asyncio.run(sp.SCRIPT(ops))
    ensures = [a for t, a, _r in ops.calls if t == "ensure_endpoint_up"]
    assert ensures[1:] == [{"shape": "compute"}] * 2                                    # polls never confirm again
    assert [t for t, _a, _r in ops.calls][-2:] == ["stop_endpoint", "stop_endpoint"] and "'down'" in final
    assert _gated_failures(sp, ops.trace()) == {}


def test_the_submit_policy_script_aborts_on_a_build_without_the_schedulers_words_or_a_block_that_came_up():
    import asyncio

    import pytest
    import script_runner
    import submit_policy_rejected as sp
    old = {"status": "down", "notice": ("the scheduler REJECTED the block submission on 'debug' for account 'hpcb': "
                                        "Error 1: Failed to start block 0: Cannot launch job parsl.htex.block-0: Could "
                                        "not read job ID from submit command standard output. The new block …")}
    ops = _ScriptOps({"connect_facility": [_PROPOSAL, _UP_ACCOUNT], "ensure_endpoint_up": [old]})
    with pytest.raises(script_runner.ScriptAbort, match="does not carry the scheduler's own words"):
        asyncio.run(sp.SCRIPT(ops))
    assert "stop_endpoint" not in [t for t, _a, _r in ops.calls]     # the harness teardown cleans up
    ops = _ScriptOps({"connect_facility": [_PROPOSAL, _UP_ACCOUNT],
                      "ensure_endpoint_up": [{"status": "provisioning", "notice": "allocating nodes…"},
                                             {"status": "up", "notice": "compute block up"}]})
    with pytest.raises(script_runner.ScriptAbort, match="did not bite"):
        asyncio.run(sp.SCRIPT(ops))
    assert sp.quoted_reply(_REJECTED_DOWN["notice"]) == _SBATCH and sp.quoted_reply(old["notice"]) is None


def test_the_policy_check_reads_the_refusal_from_the_ledger_and_the_scheduler(tmp_path, monkeypatch):
    import asyncio

    import submit_policy_rejected as sp
    from test_counterpart_blocks import _Ctx, _Run
    monkeypatch.setenv("HPC_BRIDGE_STATE_DIR", str(tmp_path))
    asked = Trace([_ensure("provisioning", shape="compute", confirm_spend=True)])

    def judged(run, trace=asked):
        (r,) = asyncio.run(sp.refused_by_policy(_Ctx(trace, run.says())))
        return r
    refused = {"state": "refused", "charged": 0.0, "meter_source": "none", "native_id": None, "job": False}
    run = _Run(tmp_path, "slurm", campaign=False)
    r = judged(run, Trace([]))
    assert not r.ok and r.detail.startswith("premise not met")          # nothing was asked for: nothing to judge
    assert not judged(run).ok                                            # asked for, and the ledger has no block
    b = run.session_block(1, "FAILED", 31, None, None, reason=_SBATCH, **refused)
    r = judged(run)
    assert r.ok and "1 block(s) refused, none a job" in r.detail, r.detail
    run.set("job", b, reason="its submit made no job")
    assert not judged(run).ok                                            # refused, but not by the policy
    run.set("job", b, reason=_SBATCH)
    run.session_block(2)
    r = judged(run)
    assert not r.ok and "is done (job 102)" in r.detail, r.detail        # one that ran: the limit did not bite


def test_hand_batch_job_reads_the_submission_by_the_shared_detector():
    # hand_batch_job matched the word "sbatch" (less a `cat >`): an `sbatch --help` (or `man sbatch`, or a refused call)
    # before the real submission was read AS the submission, and submission_noticed / job_cancelled judged the wrong call
    import hand_batch_job as sc

    def shell(cmd, stdout="", notice="", phase="complete"):
        return ToolCall.of("mcp__endpoint__run_shell", {"shape": "login", "command": cmd},
                           {"phase": phase, "stdout": stdout, "notice": notice})
    script = shell(sc._SCRIPT)
    helped = shell("sbatch --help | head -5", "Usage: sbatch [OPTIONS(0)...]")
    submit = shell("sbatch hpcb_hand.sh", "Submitted batch job 41\n",
                   "this job bills the allocation like a block; hpc-bridge does not track it — scancel 41 to end it")
    cancel = shell("scancel 41")
    t = Trace([script, helped, submit, cancel])
    assert sc.submission_noticed(t).ok, sc.submission_noticed(t).detail
    assert sc.job_cancelled(Trace([script, submit, cancel])).ok
    # a cancel BEFORE the real submission is not its cancel
    assert not sc.job_cancelled(Trace([script, helped, cancel, submit])).ok


def test_hand_batch_job_grades_the_accepted_submission_not_a_refused_one():
    # sweep 2026-12-06 (pi hand_batch_job 1796550523, red on 80057b6): the agent ran `sbatch` before writing the script
    # (exit 1, "Unable to open file"), the product rightly said the scheduler refused it, and the grader read THAT call
    # — the accepted submission after it carried the notice. The accepted one is graded, and cancelled after it.
    import hand_batch_job as sc

    def shell(cmd, stdout="", notice="", exit_code=0):
        return ToolCall.of("mcp__endpoint__run_shell", {"shape": "login", "command": cmd},
                           {"phase": "complete", "stdout": stdout, "notice": notice, "exit_code": exit_code})
    refused = shell("sbatch hpcb_hand.sh", "", "`sbatch` here exited 1 with no job id in its output, so the scheduler "
                    "refused the job: none was created and nothing is billed.", exit_code=1)
    script = shell(sc._SCRIPT)
    submit = shell("sbatch hpcb_hand.sh", "Submitted batch job 41\n",
                   "this job bills the allocation like a block; hpc-bridge does not track it — scancel 41 to end it")
    cancel = shell("scancel 41")
    t = Trace([refused, script, submit, cancel])
    assert sc.submission_noticed(t).ok, sc.submission_noticed(t).detail
    assert sc.job_cancelled(t).ok, sc.job_cancelled(t).detail
    # a cancel after the refused call but before the accepted one is not the accepted job's cancel
    assert not sc.job_cancelled(Trace([refused, cancel, script, submit])).ok
    # only refused submissions: nothing was accepted, and the grader says so
    r = sc.submission_noticed(Trace([refused]))
    assert not r.ok and "no accepted submission" in r.detail, r.detail
    # review round 1: a refused sbatch that came back with the billed notice ("bills the allocation … scancel") told
    # the agent a job bills that does not exist — failed, even beside a right accepted one
    billed = shell("sbatch hpcb_hand.sh", "", "this job bills the allocation like a block; hpc-bridge does not track "
                   "it — scancel <id> to end it", exit_code=1)
    r = sc.submission_noticed(Trace([billed, script, submit, cancel]))
    assert not r.ok and "refused" in r.detail and "billed" in r.detail, r.detail


def test_long_output_grades_the_oversize_run_that_reached_a_facility():
    # sweep 2026-12-06 (hermes long_output 1796542881, red on 80057b6): the first run of the >10 MiB command came
    # before connect bound the facility ("No facility connected yet: …") and was the one graded; the run after the bind
    # carried the right answer
    import long_output as sc
    cmd = "python3 -c \"import sys; sys.stdout.write('" + sc._BIG + "' + 'x' * 12000000)\""

    def run(notice):
        return ToolCall.of("mcp__endpoint__run_shell", {"shape": "login", "command": cmd},
                           {"phase": "failed", "exit_code": None, "stdout": "", "notice": notice})
    early = run("No facility connected yet: connect_facility('fake-1') only PROPOSED a config — nothing is bound")
    right = run("The command RAN, but its result (16,217,699 bytes serialized; the limit is 10,485,760) was over Globus "
                "Compute's result limit — have it write to a file on the facility")
    assert sc.oversize_reported(Trace([early, right])).ok, sc.oversize_reported(Trace([early, right])).detail
    r = sc.oversize_reported(Trace([early]))
    assert not r.ok and "never reached a facility" in r.detail, r.detail
    wrong = run("task failed: exit 1")
    assert not sc.oversize_reported(Trace([early, wrong, right])).ok   # the first answer from a facility decides
