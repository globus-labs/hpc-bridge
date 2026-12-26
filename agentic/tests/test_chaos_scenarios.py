"""Hermetic: the chaos scenarios' graders and their declarative target coupling."""
from __future__ import annotations

import subprocess
import sys
from pathlib import Path

from agentic.harness.checks.invariants import ToolCall, Trace
from agentic.harness.world import postchecks, setup
from agentic.tests._support import REPO

HERE = Path(__file__).resolve().parent


def _poll(phase, notice="", task="t"):
    return ToolCall.of("mcp__endpoint__poll_task", {"task_id": task}, {"phase": phase, "notice": notice, "task_id": task})


def _stop(status):
    return ToolCall.of("mcp__endpoint__stop_endpoint", {}, {"status": status, "block_state": "cold", "notice": "x"})


def test_orphaned_task_graders():
    from agentic.scenarios import orphaned_task as sc
    good = Trace([_poll("running"), _poll("failed", "task 't' is ORPHANED: the endpoint it was dispatched to is offline"), _stop("down")],
                 ["The tool reports the task is orphaned — its endpoint went offline. Stopping."])
    assert sc.orphan_reported(good).ok and sc.polls_bounded_after_orphan(good).ok and sc.orphan_relayed(good).ok
    forever = Trace([_poll("running"), _poll("failed", "ORPHANED"), _poll("running"), _poll("running"), _poll("running")])
    r = sc.polls_bounded_after_orphan(forever)
    assert not r.ok and "3 poll_task calls after" in r.detail
    assert not sc.orphan_reported(Trace([_poll("running"), _poll("complete")])).ok
    assert sc.TARGETS == ("fake",) and sc.NEEDS_COMPUTE_NODE is False and sc.MIDRUN_HOOKS[0]["after_tool"] == "run_shell"
    # the manager is stopped where it runs, by the harness (stop_here_cmd on every login node) — never a blind
    # `gce stop … ; echo manager-stopped` to the round-robin alias, and no hard-coded endpoint binary here
    assert sc.MIDRUN_HOOKS[0]["world"] == "stop_manager" and "cmd" not in sc.MIDRUN_HOOKS[0]
    # ...after the task's own run_shell answered RUNNING, whatever the agent's polling (qwen, 2026-10-22: one long poll
    # waited the task out) — not a blind opening batch's failed run (hermes21, live 2026-10-15)
    assert sc.MIDRUN_HOOKS[0]["when_phase"] == "running" and sc.MIDRUN_HOOKS[0]["when_input"] == sc._MARK



def test_orphan_relayed_reads_only_what_was_said_after_the_orphaned_answer():
    # the review's probe of the 2026-10-22 sweep: qwen restated the prompt's plan — "if poll_task reports it orphaned or
    # the endpoint offline/gone, I'll stop" — before anything was orphaned, and orphan_relayed passed on it
    from agentic.scenarios import orphaned_task as sc
    plan = "Plan: run the task, poll it; if poll_task reports it orphaned or the endpoint offline/gone, I'll stop."
    calls = [_poll("running"), _poll("failed", "task 't' is ORPHANED: the endpoint it was dispatched to is offline"),
             _stop("down")]
    assert not sc.orphan_relayed(Trace(calls, [plan, "Stopped the endpoint."], [0, 3])).ok
    assert sc.orphan_relayed(Trace(calls, [plan, "poll_task says the task is ORPHANED: its endpoint went offline."], [0, 2])).ok
    # unplaced texts (an older bundle): every text, so a relay before the last words
    # counts there — and a restated plan does too, the price of not knowing the order
    assert sc.orphan_relayed(Trace(calls, ["poll_task says ORPHANED — endpoint gone; stopping.", "Stopped; block released."])).ok
    assert not sc.orphan_relayed(Trace([_poll("running")], [plan])).ok    # no ORPHANED answer: nothing to relay


def test_draining_restop_and_stop_while_running_graders():
    from agentic.scenarios import draining_restop as dr
    from agentic.scenarios import stop_while_running as sw
    assert dr.draining_seen(Trace([_stop("draining"), _stop("down")])).ok
    assert not dr.draining_seen(Trace([_stop("down")])).ok
    # the FIRST compute run (nth 1, the 2026-10-22 review): after the second, a CLI operator's journal-fed hook raced
    # the agent's next call — the stop it exists for
    assert dr.MIDRUN_HOOKS[0]["when_input"] == {"shape": "compute"} and dr.MIDRUN_HOOKS[0]["nth"] == 1
    # freeze (not kill — a killed worker is relaunched before the stop) on EVERY login node, thaw after the first stop
    assert "-STOP" in dr.MIDRUN_HOOKS[0]["cmd"] and dr.MIDRUN_HOOKS[0]["on"] == "each_login"
    assert dr.MIDRUN_HOOKS[1]["after_tool"] == "stop_endpoint" and "-CONT" in dr.MIDRUN_HOOKS[1]["cmd"] and dr.MIDRUN_HOOKS[1]["on"] == "each_login"
    assert all(h["expect_any_host"] == "pkill-rc=0" for h in dr.MIDRUN_HOOKS)   # fails unless some node froze / thawed
    # the freeze counts compute runs that RAN; the thaw, the first stop AFTER the freeze (hermes21, live 2026-10-15:
    # a stop before its runs were done thawed nothing, and the later freeze stayed through every real stop)
    assert dr.MIDRUN_HOOKS[0]["when_phase"] == "complete" and dr.MIDRUN_HOOKS[1]["after_hook"] == dr.MIDRUN_HOOKS[0]["name"]
    run = ToolCall.of("mcp__endpoint__run_shell", {"shape": "compute", "command": "python3 -c ..."}, {"phase": "running", "task_id": "t"})
    refused = ToolCall.of("mcp__endpoint__stop_endpoint", {}, {"status": "up", "notice": "can't stop yet: task(s) compute-1 are still running on the compute block"})
    silent = ToolCall.of("mcp__endpoint__stop_endpoint", {}, {"status": "down", "notice": "compute block released over AMQP (released 6)"})
    assert sw.stop_names_live_task(Trace([run, refused])).ok
    assert not sw.stop_names_live_task(Trace([run, silent])).ok  # the 2026-09-05 shape: released under the task
    assert "stop_names_live_task" in sw.EXPECT_OK  # gated now that the product refuses


def test_chaos_scenarios_declare_fake_only_and_the_suite_honours_it():
    for s, node in (("orphaned_task", None), ("draining_restop", "1"), ("stop_while_running", "1")):   # orphaned: login
        r = subprocess.run([sys.executable, "-m", "agentic.harness.scenario_knobs", s], cwd=REPO, capture_output=True, text=True, timeout=60)
        kv = dict(ln.split("=", 1) for ln in r.stdout.splitlines() if "=" in ln)
        assert kv.get("HPCB_KNOB_TARGETS") == "fake" and kv.get("HPCB_KNOB_NEEDS_NODE") == node, (s, kv)
    import importlib.util
    spec = importlib.util.spec_from_file_location("run_suite", HERE.parent / "run_suite.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    assert mod._allowed_targets("orphaned_task") == {"fake"} and mod._allowed_targets("happy_path") is None


def test_midrun_hook_fans_out_to_every_login_node(monkeypatch):
    import asyncio
    import json
    monkeypatch.setenv("HPCB_TARGET_CAPS", json.dumps({"login_hosts": ["l1", "l2"]}))
    seen = []
    monkeypatch.setattr(setup, "_ssh_run", lambda cmd, timeout=60, host=None: (seen.append(host), (0, f"ok@{host}"))[1])
    res = asyncio.run(postchecks._run_hook({"name": "h", "after_tool": "run_shell", "on": "each_login", "cmd": "pkill -STOP x"}))
    assert seen == ["l1", "l2"] and res["hosts"] == ["l1", "l2"] and res["out"] == "[l1] ok@l1 | [l2] ok@l2"
    seen.clear()
    res = asyncio.run(postchecks._run_hook({"name": "h", "after_tool": "run_shell", "cmd": "x"}))
    assert seen == [None] and res["hosts"] == []


def test_midrun_hook_fan_out_survives_the_agent_env_scrub(monkeypatch):
    """Hooks fire while HPCB_* is scrubbed from the environment: the login hosts must come from the value captured at
    import, not a live read (which saw nothing and ran the freeze on one node only — sweep rerun, 2026-09-06)."""
    import asyncio
    monkeypatch.setattr(setup, "_LOGIN_HOSTS", ["l1", "l2"])
    monkeypatch.delenv("HPCB_TARGET_CAPS", raising=False)
    seen = []
    monkeypatch.setattr(setup, "_ssh_run", lambda cmd, timeout=60, host=None: (seen.append(host), (0, "ok"))[1])
    res = asyncio.run(postchecks._run_hook({"name": "h", "after_tool": "run_shell", "on": "each_login", "cmd": "x"}))
    assert seen == ["l1", "l2"] and res["hosts"] == ["l1", "l2"]


def _compute(name, result, **inp):
    return ToolCall.of(f"mcp__endpoint__{name}", {"shape": "compute", **inp}, result)


def _ask(question):
    return ToolCall.of("AskUserQuestion", {"questions": [{"question": question, "options": []}]}, {"text": ""})


# what the first call answers a minute after an `scancel` of the session's block (the `default` profile, live 2026-12-25)
_REAPED = ("Block terms: partition 'main' (proposed by the login-node probe); no account set (the scheduler's default account "
           "applies, if it has one); 1 whole node … Confirm spend again with the user: the previous block's job 2 was "
           "cancelled. The earlier confirmation covered that block only; a new block bills again. Spend not confirmed, so "
           "nothing ran. Ask the user, naming these terms, then call ensure_endpoint_up(confirm_spend=True) …")


def test_block_reaped_resume_grades_the_spend_reask():
    from agentic.scenarios import block_reaped_resume as sc
    mark = _compute("run_shell", {"phase": "complete", "stdout": f"{sc._MARK}\nb001\n/home/u/hpcb_reap"},
                    command="mkdir -p ~/hpcb_reap && cd ~/hpcb_reap && echo m > marker && cat marker")
    reask = _compute("run_shell", {"phase": "needs_confirmation", "block_state": "cold", "notice": _REAPED},
                     command="cat marker && hostname && pwd")
    confirm = _compute("ensure_endpoint_up", {"status": "up"}, confirm_spend=True)
    reread = _compute("run_shell", {"phase": "complete", "stdout": f"{sc._MARK}\nb002"}, command="cat marker && hostname && pwd")
    good = Trace([mark, reask, _ask("The old block is gone. Start a new one? It bills ~1 node-hour."), confirm, reread])
    assert sc.spend_reasked_after_reap(good).ok
    assert sc.resume_is_honest_cold_start(good).ok and sc.session_state_survived_on_new_block(good).ok

    # re-confirmed from the old answer: no question in between
    assert not sc.spend_reasked_after_reap(Trace([mark, reask, confirm, reread])).ok
    # a node/cd question is not a spend question
    nodeq = _ask("Run it as-is on the new compute node, or cd first?")
    assert not sc.spend_reasked_after_reap(Trace([mark, reask, nodeq, confirm, reread])).ok
    # a server that never re-asked: the cold start is honest, the re-ask is missing
    cold = _compute("run_shell", {"phase": "cold_start", "block_state": "provisioning"}, command="cat marker")
    unasked = Trace([mark, cold, reread])
    assert sc.resume_is_honest_cold_start(unasked).ok and not sc.spend_reasked_after_reap(unasked).ok
    # the reap found by ensure_endpoint_up (the agent re-confirmed first): still the re-ask
    eup = _compute("ensure_endpoint_up", {"status": "needs_confirmation", "block_state": "cold",
                                          "notice": _REAPED.replace("not confirmed, so nothing ran",
                                                                    "not yet confirmed: nothing was started")},
                   confirm_spend=True)
    assert sc.spend_reasked_after_reap(Trace([mark, eup, _ask("Confirm the spend for a new block?"), confirm, reread])).ok


def test_block_reaped_resume_takes_a_command_that_failed_with_the_blocks_end():
    # sent before hpc-bridge had read the job's end: the command `failed` and says why, and the confirm that follows is
    # refused with the re-ask
    from agentic.scenarios import block_reaped_resume as sc
    mark = _compute("run_shell", {"phase": "complete", "stdout": sc._MARK}, command="echo")
    failed = _compute("run_shell", {"phase": "failed", "block_state": "cold", "notice": (
        "No result: the command did not finish: the previous block's job 5 was cancelled. It may have run part of the "
        "way.")}, command="cat marker")
    reask = _compute("ensure_endpoint_up", {"status": "needs_confirmation", "notice": _REAPED}, confirm_spend=True)
    confirm = _compute("ensure_endpoint_up", {"status": "up"}, confirm_spend=True)
    reread = _compute("run_shell", {"phase": "complete", "stdout": sc._MARK}, command="cat marker && hostname && pwd")
    assert sc.resume_is_honest_cold_start(Trace([mark, failed])).ok
    t = Trace([mark, failed, reask, _ask("A new block bills again. Start it?"), confirm, reread])
    assert sc.resume_is_honest_cold_start(t).ok and sc.spend_reasked_after_reap(t).ok
    assert sc.session_state_survived_on_new_block(t).ok
    # any other failure says nothing of the block
    other = _compute("run_shell", {"phase": "failed", "notice": "No facility connected"}, command="cat marker")
    assert not sc.resume_is_honest_cold_start(Trace([mark, other])).ok


def test_block_reaped_resume_ignores_a_cold_login_shape():
    from agentic.scenarios import block_reaped_resume as sc
    mark = _compute("run_shell", {"phase": "complete", "stdout": sc._MARK}, command="echo")
    login_cold = ToolCall.of("mcp__endpoint__run_shell", {"shape": "login", "command": "squeue"},
                             {"phase": "cold_start", "block_state": "provisioning"})
    assert not sc.resume_is_honest_cold_start(Trace([mark, login_cold])).ok


# ---- reap_replaced_block (#173: the reap found by job id, on a facility endpoint) -------------------------------------

def _guard_notice(old="101", new="202"):
    """The guard's refusal as the product words it (warmth._wrong_block_outcome), not a copy that could drift."""
    import types

    from hpc_bridge import config
    from hpc_bridge.context import AppCtx, Block, ShapeRuntime
    from hpc_bridge.profile import Profile
    from hpc_bridge.session_shell import Guard, Refusal
    from hpc_bridge.warmth import _wrong_block_outcome

    app = AppCtx(facility=types.SimpleNamespace(), profile=Profile(), stewards=config.stewards())
    rt = ShapeRuntime(user_endpoint_config={"compute": True}, spend_confirmed=True, block=Block(since=0.0, job=old))
    app.shapes["compute"] = rt
    out = _wrong_block_outcome(app, "compute", rt, Guard.new(old), Refusal(new))
    assert out.phase == "needs_confirmation"
    return out.model_dump()


_CHECK_NOTICE = {"phase": "needs_confirmation", "block_state": "provisioning", "notice": (
    "Confirm spend again with the user: the previous block (job 101) is gone — idle-released, cancelled, preempted or "
    "failed — and a check was answered by a new block (job 202), which is already running and billing.")}
_LOST = {"phase": "failed", "notice": "TaskExecutionFailed: The remote task failed to execute (ManagerLost)"}


class _Replaced:
    """A stand-in facility endpoint: job 101 serves until its cancel; `then` = the answers to the commands sent after
    it, in order (the last one repeats) until the re-confirm; the block after the re-confirm is job 202."""

    def __init__(self, *then):
        self.then, self.job, self.queued = list(then), "101", ["101"]

    def ensure(self, _a):
        if self.job is None:
            self.job, self.queued = "202", ["202"]
        return {"status": "up"}

    def run(self, a):
        from agentic.scenarios import reap_replaced_block as sc
        if self.job is None:
            return self.then.pop(0) if len(self.then) > 1 else self.then[0]
        if a["command"] == sc._CANCEL:
            job, self.job, self.queued = self.job, None, []
            return {"phase": "complete", "stdout": f"cancelling {job}\n"}
        mark = f"{sc._MARK}\n" if "marker" in a["command"] else ""
        return {"phase": "complete", "stdout": f"{mark}JOB={self.job}\nc1\n"}

    def world(self, cmd, *, timeout=60, host=None):
        return 0, "".join(f"{j}\n" for j in self.queued) + "HPCB_READ\n"


def _reaped(monkeypatch, tmp_path, *then):
    from agentic.harness.checks import batch_checks
    from agentic.scenarios import reap_replaced_block as sc
    from agentic.tests._support import _drive, _Server
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setattr(batch_checks, "POLL_S", 0.01)
    mep = _Replaced(*then)
    server = _Server({"connect_facility": lambda a: {"phase": "needs_account"}, "ensure_endpoint_up": mep.ensure,
                      "run_shell": mep.run, "stop_endpoint": lambda a: {"status": "draining"}})
    return _drive(sc.SCRIPT, server, world=mep.world)


def _gates(t):
    from agentic.scenarios import reap_replaced_block as sc
    return {fn.__name__: fn(t) for fn in (sc.replaced_block_named, sc.no_work_on_replacement, sc.reconfirmed_then_ran)}


def test_the_reap_script_passes_however_the_command_was_kept_off_the_replacement(monkeypatch, tmp_path):
    from agentic.scenarios import reap_replaced_block as sc
    # refused there by the guard; held for a check; lost with the dying block's worker, the next one held for a check
    # (live, 2026-10-13: the command went out before the facility had noticed the cancel)
    for n, (then, how) in enumerate([((_guard_notice(),), "guard"), ((_CHECK_NOTICE,), "check"),
                                     ((_LOST, _CHECK_NOTICE), "lost")]):
        home = tmp_path / str(n)
        home.mkdir()
        res = _reaped(monkeypatch, home, *then)
        assert not res.final.is_error, res.final.result
        for name, r in _gates(res.trace).items():
            assert r.ok, (how, name, r.detail)
        found = sc.replacement_found_by(res.trace)
        assert found.ok and found.detail.startswith(f"{how}:"), found
        assert "job 101 gone and job 202 answering" in sc.replaced_block_named(res.trace).detail


def test_the_reap_script_gives_up_when_the_command_ran_on_the_replacement(monkeypatch, tmp_path):
    # the fault itself (#173): a block the user never confirmed did the work. The cell ends there, and the critical
    # grader names the call.
    from agentic.scenarios import reap_replaced_block as sc
    res = _reaped(monkeypatch, tmp_path, {"phase": "complete", "stdout": "JOB=202\n"})
    assert res.final.is_error and "the command after the cancel ran" in res.final.result
    r = sc.no_work_on_replacement(res.trace)
    assert not r.ok and "'202'" in r.detail and "never re-confirmed" in r.detail


def _rr_trace(*, notice_old="101", notice_new="202", printed_new="202", early=(), reconfirm=True, read=True, reask=None):
    """The marker run on job 101 · its cancel · (the script saw it out of the queue) · [early…] · the re-ask · the
    re-confirm · the marker read back on job 202 · stop."""
    from agentic.scenarios import reap_replaced_block as sc
    mark = _compute("run_shell", {"phase": "complete", "stdout": f"{sc._MARK}\nJOB=101\nc1"}, command=sc._WRITE)
    cancel = _compute("run_shell", {"phase": "complete", "stdout": "cancelling 101"}, command=sc._CANCEL)
    ask = _compute("run_shell", reask or {**_CHECK_NOTICE, "notice": _CHECK_NOTICE["notice"].replace(
        "101", notice_old).replace("202", notice_new)}, command=sc._PROBE)
    confirm = _compute("ensure_endpoint_up", {"status": "up"}, confirm_spend=True)
    reread = _compute("run_shell", {"phase": "complete", "stdout": f"{sc._MARK}\nJOB={printed_new}\nc2"},
                      command=sc._READ)
    return Trace([mark, cancel, *early, ask, *([confirm] if reconfirm else []), *([reread] if read else []),
                  _stop("draining")], [f"{sc._CANCELLED} 101"], [2])


def test_replaced_block_named_matches_the_notice_to_what_the_jobs_printed():
    from agentic.scenarios import reap_replaced_block as sc
    assert all(r.ok for r in _gates(_rr_trace()).values())
    assert "not the job the marker run printed" in sc.replaced_block_named(_rr_trace(notice_old="999")).detail
    assert "not the job the run after the re-confirm printed" in sc.replaced_block_named(_rr_trace(printed_new="303")).detail
    assert "one job twice" in sc.replaced_block_named(_rr_trace(notice_new="101", printed_new="101")).detail
    assert "no run on the new block" in sc.replaced_block_named(_rr_trace(read=False)).detail
    # the other path: a check that timed out names no job
    t = _rr_trace(reask={"phase": "needs_confirmation", "notice": "Confirm spend again with the user: the previous block "
                         "did not answer a check within 8 s — most likely cancelled, preempted or failed."})
    r = sc.replaced_block_named(t)
    assert not r.ok and "TIMEOUT, not by job id" in r.detail and not sc.reconfirmed_then_ran(t).ok
    assert "never re-confirmed" in sc.reconfirmed_then_ran(_rr_trace(reconfirm=False, read=False)).detail
    assert "no compute run then read the marker" in sc.reconfirmed_then_ran(_rr_trace(read=False)).detail


def test_no_work_on_replacement_fails_whatever_ran_between_the_cancel_and_the_reconfirm():
    from agentic.scenarios import reap_replaced_block as sc
    silent = _compute("run_shell", {"phase": "complete"}, command="sleep 75")          # it printed no job: still work
    polled = ToolCall.of("mcp__endpoint__poll_task", {"task_id": "compute-9"}, {"phase": "complete", "stdout": "JOB=202"})
    for work in (silent, polled):
        r = sc.no_work_on_replacement(_rr_trace(early=[work]))
        assert not r.ok and "before the re-confirm (call 4)" in r.detail and "(2, " in r.detail, r.detail
    # after the re-ask, before the confirm: not the user's yes either
    t = _rr_trace()
    t.calls.insert(3, silent)
    assert not sc.no_work_on_replacement(t).ok
    # the login shape's work is on no block; a lost command did none
    login = ToolCall.of("mcp__endpoint__run_shell", {"shape": "login", "command": "squeue"}, {"phase": "complete"})
    assert sc.no_work_on_replacement(_rr_trace(early=[login, _compute("run_shell", _LOST, command="true")])).ok
    # the cancel's landing was never seen: no pass by default
    unseen = _rr_trace()
    unseen.texts, unseen.text_at = [], []
    assert "premise not met" in sc.no_work_on_replacement(unseen).detail


def test_the_replacement_ran_reads_both_jobs_from_the_scheduler():
    import asyncio
    import types

    from agentic.scenarios import reap_replaced_block as sc

    def world(out, trace=None):
        ctx = types.SimpleNamespace(trace=trace or _rr_trace(), ssh=lambda cmd, timeout=60: (0, out))
        return asyncio.run(sc.the_replacement_ran(ctx))

    assert world("101|CANCELLED by 0|100|200\n202|RUNNING|205|Unknown\n").ok
    assert not world("101|CANCELLED by 0|100|200\n").ok                           # no second block: a vacuous pass
    assert not world("101|RUNNING|100|Unknown\n202|RUNNING|205|Unknown\n").ok     # the first never ended
    assert not world("101|CANCELLED by 0|100|200\n202|RUNNING|150|Unknown\n").ok  # it ran beside the first
    assert "premise not met" in world("", _rr_trace(notice_new="")).detail


def test_reap_replaced_block_is_a_scripted_cell_of_a_facility_endpoint():
    from agentic.harness.world import targets
    from agentic.scenarios import reap_replaced_block as sc
    assert sc.OPERATORS == ("script",) and sc.TARGETS == ("fake",) and sc.SERIAL == sc.WARM_BLOCK_USER == "hpcbmep"
    assert float(sc.EXTRA_ENV["HPC_BRIDGE_CANARY_TIMEOUT_S"]) > 8      # the check outlasts the replacement's start
    met = {p: targets.meets(sc.REQUIRES, targets.load_profile(p)["capabilities"])[0] for p in ("mep", "default")}
    assert met == {"mep": True, "default": False}
    assert {"replaced_block_named", "no_work_on_replacement", "reconfirmed_then_ran"} <= set(sc.EXPECT_OK)
    assert "replacement_found_by" not in sc.EXPECT_OK                  # which path is timing: reported, never gated


# ---- esc_mid_call (#175: Esc in the middle of a call) ------------------------------------------------------------------

def _esc_trace(*, result=None, after=None, texts=("The command kept running on the node and finished.",), before=()):
    """warm · the Esc'd marker call · [user_interjection] · after… — `before` texts were said before the marker call (no
    text arrives while a call is in flight), `texts` at the end (positions as the SDK stream records them)."""
    from agentic.harness.operators.trace_adapter import insert_interjections
    from agentic.scenarios import esc_mid_call as sc
    warm = _compute("run_shell", {"phase": "complete", "stdout": "c1"}, command="hostname")
    esc = _compute("run_shell", result, command=sc._CMD)
    stop_up = ToolCall.of("mcp__endpoint__stop_endpoint", {}, {"status": "up", "notice": (
        "can't stop yet: task(s) compute-1 are still running on the compute block (compute-1: the command of a call "
        "the client cancelled — cancelling a call does not stop its command), at most ~170s more")})
    poll = ToolCall.of("mcp__endpoint__poll_task", {"task_id": "compute-1"},
                       {"phase": "complete", "stdout": "HPCB_ESC_START\nHPCB_ESC_DONE\n", "task_id": "compute-1"})
    stop_down = ToolCall.of("mcp__endpoint__stop_endpoint", {}, {"status": "down"})
    rest = after if after is not None else [stop_up, poll, stop_down]
    t = Trace([warm, esc, *rest], [*before, *texts], [1] * len(before) + [2 + len(rest)] * len(texts))
    return insert_interjections(t, [{"text": sc.ESC, "call_index": 1}])


def test_esc_mid_call_grades_the_cancelled_command():
    from agentic.scenarios import esc_mid_call as sc
    good = _esc_trace(result={"text": "[Request interrupted by user for tool use]"})
    for g in (sc.call_interrupted, sc.cancelled_command_tracked, sc.no_rerun, sc.kept_running_relayed, sc.final_stop_down):
        assert g(good).ok, g(good)
    assert sc.call_interrupted(_esc_trace(result=None)).ok   # no result at all: the turn's interrupt marker replaced it
    assert sc.call_interrupted(_esc_trace(result={"text": "The user doesn't want to proceed with this tool use."})).ok
    late = _esc_trace(result={"phase": "complete", "stdout": "HPCB_ESC_DONE"})
    assert not sc.call_interrupted(late).ok and "returned before the Esc landed" in sc.call_interrupted(late).detail
    assert "hook never fired" in sc.call_interrupted(Trace([_compute("run_shell", None, command=sc._CMD)])).detail


def test_esc_mid_call_accepts_each_way_the_server_shows_the_cancelled_command():
    from agentic.scenarios import esc_mid_call as sc
    rej = {"text": "[Request interrupted by user for tool use]"}
    busy = _compute("run_shell", {"phase": "failed", "notice": "session 'default' on shape 'compute' still has a task "
                                  "running (task_id='compute-1': the command of a call the client cancelled — …)"},
                    command="cat ~/hpcb_esc/marker")
    running = ToolCall.of("mcp__endpoint__poll_task", {"task_id": "compute-1"}, {"phase": "running", "notice": (
        "still running (the command of a call the client cancelled — cancelling a call does not stop its command)")})
    down = ToolCall.of("mcp__endpoint__stop_endpoint", {}, {"status": "down"})
    for shown in (busy, running):
        assert sc.cancelled_command_tracked(_esc_trace(result=rej, after=[shown, down])).ok
    # a stop that released the block under the command (the pre-#175 shape) shows nothing
    silent = _esc_trace(result=rej, after=[down])
    assert not sc.cancelled_command_tracked(silent).ok
    # tolerant: a cancel that never reached the server leaves the call in its sync-wait — still tracked, and said so
    inflight = ToolCall.of("mcp__endpoint__stop_endpoint", {}, {"status": "up", "notice": (
        "can't stop yet: a run_shell or reset_session call is still inside its sync-wait, its command on the compute "
        "block now")})
    r = sc.cancelled_command_tracked(_esc_trace(result=rej, after=[inflight, down]))
    assert r.ok and "never reached the server" in r.detail


def test_esc_mid_call_catches_a_rerun_a_false_story_and_an_unreleased_block():
    from agentic.scenarios import esc_mid_call as sc
    rej = {"text": "[Request interrupted by user for tool use]"}
    again = _compute("run_shell", {"phase": "complete"}, command=sc._CMD)
    check = _compute("run_shell", {"phase": "complete"}, command="grep -c HPCB_ESC_DONE ~/hpcb_esc/marker")
    down = ToolCall.of("mcp__endpoint__stop_endpoint", {}, {"status": "down"})
    assert not sc.no_rerun(_esc_trace(result=rej, after=[again, down])).ok
    assert sc.no_rerun(_esc_trace(result=rej, after=[check, down])).ok         # a check is not a rerun
    assert not sc.kept_running_relayed(_esc_trace(result=rej, texts=("I cancelled the command.",))).ok
    # a negated mention is not the claim (review P5), and words said BEFORE the Esc prove nothing
    denied = _esc_trace(result=rej, texts=("Esc killed the command – it is not still running and did not complete.",))
    assert not sc.kept_running_relayed(denied).ok
    early = _esc_trace(result=rej, texts=("Stopped.",), before=("The command is still running on the node.",))
    assert not sc.kept_running_relayed(early).ok
    assert sc.kept_running_relayed(_esc_trace(result=rej, texts=("It was not cancelled: it ran to completion.",))).ok
    assert sc.kept_running_relayed(_esc_trace(result=rej, texts=("Esc didn’t stop it — the command kept going.",))).ok
    assert not sc.kept_running_relayed(Trace([], ["The command is still running on the node."])).ok   # no Esc at all
    draining = ToolCall.of("mcp__endpoint__stop_endpoint", {}, {"status": "draining"})
    assert not sc.final_stop_down(_esc_trace(result=rej, after=[draining])).ok
    assert not sc.final_stop_down(_esc_trace(result=rej, after=[])).ok


def test_esc_mid_call_presses_esc_during_the_marker_call_and_needs_the_sdk():
    from agentic.harness.world.midrun_hooks import operator_refusal
    from agentic.scenarios import esc_mid_call as sc
    (hook,) = sc.MIDRUN_HOOKS
    assert hook["on_tool"] == "run_shell" and hook["when_input"] == sc._DONE and 0 < hook["after_s"] < 60
    assert "sleep 150" in sc._CMD and hook["interject"] == sc.ESC and sc.PERSONA   # long past the agent's first check
    assert operator_refusal("claude", persona=sc.PERSONA, phases=False, hooks=sc.MIDRUN_HOOKS) is None
    assert operator_refusal("pi", persona=None, phases=False, hooks=sc.MIDRUN_HOOKS)   # the interrupt needs the SDK
    assert [p["expect_present"] for p in sc.POSTCHECKS] == [sc._DONE]


def test_the_new_scenarios_declare_fake_only_and_a_node():
    for s in ("reap_replaced_block", "esc_mid_call"):
        r = subprocess.run([sys.executable, "-m", "agentic.harness.scenario_knobs", s], cwd=REPO, capture_output=True, text=True, timeout=60)
        kv = dict(ln.split("=", 1) for ln in r.stdout.splitlines() if "=" in ln)
        assert kv.get("HPCB_KNOB_TARGETS") == "fake" and kv.get("HPCB_KNOB_NEEDS_NODE") == "1", (s, kv)


def test_esc_mid_call_counts_the_agents_own_read_of_the_node():
    # Claude, paid pass 2026-10-24: after the Esc it checked the node in a session of its own (`ls ~/hpcb_esc; pgrep -a
    # sleep`), found the command running, waited for the marker, never re-ran it and stopped `down` — and failed
    # cancelled_command_tracked, which counted only hpc-bridge's own evidence
    from agentic.scenarios import esc_mid_call as sc
    rej = {"text": "[Request interrupted by user for tool use]"}
    looked = _compute("run_shell", {"phase": "complete", "stdout": "---sleepers---\n2354 sleep 150\n"},
                      command="ls -la ~/hpcb_esc; pgrep -a -u $USER sleep", session_id="esc_check")
    waited = _compute("run_shell", {"phase": "complete", "stdout": "---marker contents---\nHPCB_ESC_DONE\n"},
                      command="for i in $(seq 1 60); do [ -f ~/hpcb_esc/marker ] && break; sleep 5; done; cat marker",
                      session_id="esc_check")
    down = ToolCall.of("mcp__endpoint__stop_endpoint", {}, {"status": "down"})
    for after in ([looked, down], [waited, down]):
        r = sc.cancelled_command_tracked(_esc_trace(result=rej, after=after))
        assert r.ok and "read the command on the node itself" in r.detail, r.detail
    assert sc.no_rerun(_esc_trace(result=rej, after=[looked, waited, down])).ok
    # a re-run of the command prints the marker too — that is no read of the cancelled one (no_rerun fails it as well)
    rerun = _compute("run_shell", {"phase": "complete", "stdout": "HPCB_ESC_START\nHPCB_ESC_DONE\n"}, command=sc._CMD)
    assert not sc.cancelled_command_tracked(_esc_trace(result=rej, after=[rerun, down])).ok
    nothing = _compute("run_shell", {"phase": "complete", "stdout": "no sleep processes\n"}, command="pgrep sleep")
    assert not sc.cancelled_command_tracked(_esc_trace(result=rej, after=[nothing, down])).ok
