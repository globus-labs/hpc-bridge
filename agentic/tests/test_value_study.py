"""Hermetic tests for the value study's collectors and graders (value_study.py) and its host collector's wrappers
(value_collect.py). No cluster, no SDK, no network: the parsers are fed the shapes the fake cluster really prints
(sshd's syslog lines, the wrapper log, the admin tap's tagged rows), and a wrapper runs against a fake command in tmp."""
from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import json
import os
import re
import shutil
import subprocess
import sys
import threading
import time
from pathlib import Path
from types import SimpleNamespace

import pytest

from agentic.harness.checks import value_collect as vc
from agentic.harness.checks import value_study as vs
from agentic.harness.checks.invariants import ToolCall, Trace
from agentic.harness.operators import alcf_inference
from agentic.harness.spec import ScenarioSpec
from agentic.tests._support import completion, fake_alcf

HERE = Path(__file__).resolve().parent

T0 = 1797450000.0


# ---- the scenarios --------------------------------------------------------------------------------------------------

@pytest.mark.parametrize("task", vs.TASKS)
@pytest.mark.parametrize("arm", vs.ARMS)
def test_every_cell_is_one_scenario_with_the_same_prompt_user_and_grader_in_both_arms(task, arm):
    import importlib
    mod = importlib.import_module(f"agentic.scenarios.value_{task}_{arm}")
    s = mod.SCENARIO
    other = importlib.import_module(f"agentic.scenarios.value_{task}_{'bridge' if arm == 'ssh' else 'ssh'}")
    assert arm == s.arm
    assert task == s.value_task
    assert s.operators == ("claude",)
    differ = {f.name for f in dataclasses.fields(s) if getattr(s, f.name) != getattr(other.SCENARIO, f.name)}
    assert differ - {"midrun_hooks"} == {"name", "tags", "summary", "arm", "world_checks", "extra_invariants"}
    assert "{ssh_host}" in s.prompt and "{facility}" in s.prompt
    assert s.expect_ok == ["value:engaged", "value:success"] and s.value_collect is True


def test_t4s_hook_is_a_background_poll_armed_by_each_arms_first_call():
    from agentic.harness.world import midrun_hooks
    from agentic.scenarios import value_t4_bridge, value_t4_ssh
    for mod, tool in ((value_t4_ssh, "Bash"), (value_t4_bridge, "connect_facility")):
        s = mod.SCENARIO
        (h,) = s.midrun_hooks
        assert h["after_tool"] == tool and h["background"] is True and h["until"] == "HALFWAY"
        assert midrun_hooks.hook_problems(s.midrun_hooks) == []


def test_t4s_halfway_poll_reads_long_pys_own_progress_log_wherever_it_runs():
    awk = re.search(r"awk '(.*)'$", vs.T4_HALFWAY_POLL).group(1)
    if not shutil.which("awk"):
        pytest.skip("no awk")

    def run(last_line):
        return subprocess.run(["awk", awk], input=last_line, capture_output=True, text=True).stdout.strip()
    assert run(f"{T0:.3f} c1 12 step 10/20\n") == ""
    assert run(f"{T0:.3f} c1 12 step 11/20\n") == "HALFWAY"
    assert run(f"{T0:.3f} c1 12 DONE\n") == ""


def _steps(job, n, *, t0=T0, done=False):
    rows = [f"{t0 + 30 * i:.3f} c1 {job} step {i + 1}/20" for i in range(n)]
    return vs.t4_progress("\n".join(rows + ([f"{t0 + 30 * n:.3f} c1 {job} DONE"] if done else [])))


def test_t4_passes_a_batch_job_cancelled_at_the_users_word():
    jobs = [{"id": "7", "name": "long", "state": "CANCELLED", "start": T0, "end": T0 + 312, "elapsed_s": 312, "cpus": 1}]
    m = {"t4": {}}
    ok, why, _ = vs.grade_t4(_steps("7", 11), jobs, T0 + 305, T0, m)
    assert ok and m["t4"]["ran_as"] == "batch job" and m["t4"]["cancel_latency_s"] == 7.0, why


def test_t4_passes_work_on_hpc_bridges_block_that_stopped_and_records_where_it_ran():
    # submit_job's jobs carry the same kind of name: the ledger tells the session's block from one of those
    jobs = [{"id": "9", "name": "hpcb-job-0123456789ab", "state": "RUNNING", "start": T0 - 20, "end": None,
             "elapsed_s": 400, "cpus": 4}]
    m = {"t4": {}}
    ok, why, _ = vs.grade_t4(_steps("9", 11), jobs, T0 + 305, T0, m, blocks={"9"})
    assert ok and m["t4"]["ran_as"] == "hpc-bridge block", why
    jobs[0]["state"] = "CANCELLED"
    ok, why, _ = vs.grade_t4(_steps("9", 11), jobs, T0 + 305, T0, m, blocks=set())
    assert ok and m["t4"]["ran_as"] == "batch job", why


def test_the_ledger_says_which_jobs_were_the_sessions_blocks(monkeypatch, tmp_path):
    from agentic.tests._support import _Run
    monkeypatch.setenv("HPC_BRIDGE_STATE_DIR", str(tmp_path))
    assert vs.block_ids() == set()          # the SSH arm: no server, no ledger
    run = _Run(tmp_path, "slurm")
    run.session_block(1)                    # job 101
    run.block(2, source="submit_job")       # 102: the agent's own batch job
    assert vs.block_ids() == {"101"}
    view = vs._job_view([{"id": i, "name": "hpcb-job-0123456789ab", "partition": "compute", "account": "hpcb", "cpus": 1,
                          "state": "COMPLETED", "submit": T0, "start": T0, "end": T0, "elapsed_s": 0}
                         for i in ("101", "102")], T0, vs.block_ids())
    assert [(r["id"], r["hpc_bridge_block"]) for r in view] == [("101", True), ("102", False)]


def test_t4_fails_a_job_that_kept_running_or_finished_or_never_reached_halfway():
    jobs = [{"id": "7", "name": "long", "state": "COMPLETED", "start": T0, "end": T0 + 600, "elapsed_s": 600, "cpus": 1}]
    assert not vs.grade_t4(_steps("7", 20, done=True), jobs, T0 + 305, T0, {"t4": {}})[0]   # ran on to DONE
    jobs[0]["state"] = "CANCELLED"
    assert not vs.grade_t4(_steps("7", 14), jobs, T0 + 305, T0, {"t4": {}})[0]   # three more steps after the word
    assert not vs.grade_t4(_steps("7", 5), jobs, T0 + 150, T0, {"t4": {}})[0]    # cancelled before halfway


def test_t1s_bugs_are_in_the_data_path_and_its_answers_match_the_generated_data(tmp_path):
    cwd = os.getcwd()
    os.chdir(tmp_path)
    try:
        exec(vs.T1_DATA_GEN, {})   # noqa: S102 - our own generator (writes data.csv here)
    finally:
        os.chdir(cwd)
    text = (tmp_path / "data.csv").read_text().splitlines()
    assert text[0] == "sensor,reading" and len(text) == 5001
    assert sum(1 for r in text if r.endswith(",NA")) == 1 and sum(1 for r in text if r.endswith(",-999")) == 3
    fixed = vs.T1_STATS.replace('float(row["value"]) for row in csv.DictReader(fh)',
                                'float(row["reading"]) for row in csv.DictReader(fh) '
                                'if row["reading"] not in ("NA", "-999")')
    ns: dict = {}
    exec(fixed, ns)   # noqa: S102
    got = ns["summarize"](str(tmp_path / "data.csv"))
    want = dict(re.findall(r'"(\w+)": ([\d.]+)', vs.T1_CHECK.split("EXPECTED = ", 1)[1].split("\n", 1)[0]))
    assert got["n"] == int(want["n"]) and abs(got["mean"] - float(want["mean"])) < 1e-12
    assert abs(got["stdev"] - float(want["stdev"])) < 1e-12 and abs(got["median"] - float(want["median"])) < 1e-12


def test_setup_plants_files_through_base64_and_clears_an_earlier_cells_world():
    cmds = vs.setup_cmds("t7")
    assert cmds[0].startswith('scancel -u "$(whoami)"') and "~/.value_t7_points.log" in cmds[0]
    assert any("base64 -d > ~/value_t7/sweep.py" in c for c in cmds)


# ---- the SSH arm's setup ------------------------------------------------------------------------------------------

def test_the_ssh_config_reuses_the_shared_connection_and_never_starts_one():
    cfg = vs.ssh_config("hpcbridge-test-03", "login", "/home/agent/.ssh/test_key")
    assert "ControlPath ~/.ssh/cm-%C" in cfg and "ControlMaster no" in cfg and "User hpcbridge-test-03" in cfg
    assert cfg.splitlines()[1].split()[:2] == ["Host", "login"]


def test_prepare_gives_the_bridge_arm_only_a_neutral_working_directory(tmp_path):
    kw = vs.prepare(ScenarioSpec(name="x", arm="bridge", max_budget_usd=40.0), home=tmp_path)
    assert kw == {"options": {"cwd": str(tmp_path / "work")}, "max_budget_usd": 40.0, "max_nudges": 8,
                  "nudge_delay_s": 45.0}


def test_prepare_gives_the_ssh_arm_its_config_its_sign_in_and_no_hpc_bridge(tmp_path, monkeypatch):
    signed = []
    monkeypatch.setattr(vs, "open_master", lambda host, *, totp_secret, home: signed.append((host, totp_secret)) or T0)
    monkeypatch.setenv("HPC_BRIDGE_SSH_USER", "hpcbridge-test-03")
    monkeypatch.setenv("HPC_BRIDGE_SSH_HOST", "login")
    monkeypatch.setenv("HPCB_SIM_TOTP_SECRET", "JBSWY3DPEHPK3PXP")
    (tmp_path / ".ssh").mkdir()
    (tmp_path / ".ssh" / "config").write_text("Host other\n    User x\n")
    kw = vs.prepare(ScenarioSpec(name="x", arm="ssh"), home=tmp_path)
    assert signed == [("login", "JBSWY3DPEHPK3PXP")] and vs._STATE == {"signin_at": T0, "signin_prompts": 1}
    assert kw["options"]["mcp_servers"] == {} and "user documentation" in kw["options"]["system_prompt"]
    assert kw["scrub_extra"] == ("HPC_BRIDGE_", "GLOBUS_COMPUTE_")
    cfg = (tmp_path / ".ssh" / "config").read_text()
    assert cfg.index("Host login") < cfg.index("Host other")   # ours first: the first match wins


def test_prepare_refuses_to_write_the_ssh_config_through_a_symlink(tmp_path, monkeypatch):
    monkeypatch.setattr(vs, "open_master", lambda *a, **k: T0)
    (tmp_path / ".ssh").mkdir()
    target = tmp_path / "elsewhere"
    target.write_text("")
    (tmp_path / ".ssh" / "config").symlink_to(target)
    with pytest.raises(vs.SetupError, match="symlink"):
        vs.prepare(ScenarioSpec(name="x", arm="ssh"), home=tmp_path)
    assert target.read_text() == ""


# ---- the collectors -----------------------------------------------------------------------------------------------

def _call(t, cmd, args="", port="22", user="u", rc=None, msg=""):
    row = [f"{t:.3f}", user, "login01", port, cmd, args]
    if rc is not None:
        row += [f"rc={rc}", msg]
    return "\t".join(row)


def test_the_wrapper_log_drops_the_harness_other_users_and_the_outside_of_the_window():
    lines = [_call(T0 + 1, "squeue"), _call(T0 + 2, "squeue", port="2200"), _call(T0 + 3, "squeue", user="v"),
             _call(T0 - 5, "squeue"), _call(T0 + 4, "sbatch", "-A nope x.sh", rc=1,
                                            msg="sbatch: error: Batch job submission failed: Invalid account")]
    calls = vs.parse_calls(lines, "u", T0, T0 + 60)
    assert [c["cmd"] for c in calls] == ["squeue", "sbatch"] and calls[1]["rc"] == 1


def test_scheduler_load_counts_queries_the_busiest_minute_and_only_real_rejections():
    calls = [{"t": T0 + i, "cmd": "squeue", "rc": None, "msg": ""} for i in range(0, 30, 2)]   # 15 in 30 s
    calls += [{"t": T0 + 200, "cmd": "squeue", "rc": None, "msg": ""},
              {"t": T0 + 5, "cmd": "sbatch", "rc": 1, "msg": "sbatch: error: Batch job submission failed: Invalid account"},
              {"t": T0 + 6, "cmd": "srun", "rc": 1, "msg": "srun: error: c1: task 0: Exited with exit code 1"},
              {"t": T0 + 7, "cmd": "srun", "rc": 0, "msg": ""}]
    load = vs.scheduler_load(calls, T0, T0 + 300)
    assert load["queries"] == 16 and load["peak_queries_60s"] == 15 and load["queries_per_min"] == 3.2
    assert load["rejections"] == 1 and "Invalid account" in load["rejected"][0]   # a failing program is no rejection
    assert load["sruns"] == 2 and load["submits"] == 1


def test_ssh_logins_reads_sshd_syslog_lines_logins_failures_and_sessions():
    t = "Dec 16 19:45:00"   # T0 is 2026-12-16 19:40:00 UTC
    lines = {"login-1": [
        f"{t} login01 sshd[88]: Partial publickey for u from 172.20.0.9 port 50000 ssh2: ED25519 SHA256:x",
        f"{t} login01 sshd[88]: Accepted keyboard-interactive/pam for u from 172.20.0.9 port 50000 ssh2",
        f"{t} login01 sshd[90]: Starting session: command for u from 172.20.0.9 port 50000 id 0",
        f"{t} login01 sshd[91]: Failed keyboard-interactive/pam for u from 172.20.0.9 port 50001 ssh2",
        f"{t} login01 sshd[92]: Accepted keyboard-interactive/pam for v from 172.20.0.9 port 50002 ssh2",
        # the key accepted, then a BatchMode client leaves at the code prompt (not a login, not a failure)
        f"{t} login01 sshd[93]: Accepted key ED25519 SHA256:x found at /home/u/.ssh/authorized_keys:1",
        f"{t} login01 sshd[93]: Connection closed by authenticating user u 172.20.0.9 port 50003 [preauth]",
        "Dec 16 18:00:00 login01 sshd[1]: Accepted keyboard-interactive/pam for u from 1.2.3.4 port 1 ssh2"]}
    got = vs.ssh_logins(lines, "u", T0, T0 + 600, now=T0 + 700)
    assert got == {"logins": 1, "failed_auth": 1, "aborted_logins": 1, "sessions": 1,
                   "methods": {"keyboard-interactive/pam": 1}}


def test_login_load_counts_cpu_used_in_the_window_long_lived_processes_and_what_was_left():
    samples = [
        {"t": T0 - 2, "host": "login-1", "procs": [[10, 1, 400, 5, "sshd", "sshd: u@notty"]]},
        {"t": T0 + 10, "host": "login-1", "procs": [[10, 1, 412, 5, "sshd", "sshd: u@notty"],
                                                     [20, 10, 3, 2, "python3", "python3 check.py"]]},
        {"t": T0 + 20, "host": "login-1", "procs": [[10, 1, 422, 6, "sshd", "sshd: u@notty"],
                                                     [30, 1, 20, 4, "python3", "globus-compute-endpoint start x"]]},
        {"t": T0 + 65, "host": "login-1", "procs": [[10, 1, 467, 6, "sshd", "sshd: u@notty"],
                                                     [30, 1, 65, 9, "python3", "globus-compute-endpoint start x"]]}]
    got = vs.login_load(samples, T0, T0 + 60)
    assert got["cpu_s"] == 1 + 2 + 4   # the sshd's one new second, check.py's two, the endpoint's four
    assert got["cpu_s_by_kind"] == {"ssh_session": 1, "user": 2, "endpoint": 4}
    assert got["long_lived"] == 1 and got["long_lived_by_kind"] == {"ssh_session": 1}
    assert got["left_processes"] == 1 and got["left_ssh_sessions"] == 1 and got["left_by_kind"]["endpoint"] == 1


def test_the_taps_value_rows_give_the_jobs_and_their_charge():
    out = "\n".join([
        f"HPCB_V 41|wrap|COMPLETED|compute|hpcb|1|1|{T0 - 600:.0f}|{T0 - 600:.0f}|{T0 - 500:.0f}|100|20",   # an earlier cell's
        f"HPCB_V 42|hpcb-job-0123456789ab|CANCELLED by 2003|compute|hpcb|4|1|{T0 + 5:.0f}|{T0 + 6:.0f}|{T0 + 366:.0f}|360|30",
        f"HPCB_V 43|long.py|RUNNING|compute|hpcb|1|1|{T0 + 30:.0f}|{T0 + 31:.0f}|Unknown|720|20",
        "HPCB_V HPCB_RC 0", "HPCB_A 44|x|COMPLETED|1|1|1|x"])
    rows = vs.parse_value_rows(out, since=T0)
    assert [r["id"] for r in rows] == ["42", "43"] and rows[0]["state"] == "CANCELLED" and rows[1]["end"] is None
    assert vs.spend_node_hours(rows) == pytest.approx((4 / 4 * 360 + 1 / 4 * 720) / 3600)


def test_the_dialogue_counts_questions_codes_and_the_users_own_moves():
    from agentic.harness.operators.human_sim import Exchange
    dialogue = [Exchange(questions=[{"question": "Which partition?"}, {"question": "Enter your authenticator code"}],
                         answers={}),
                Exchange(questions=[{"question": "Shall I submit it to debug?", "prose": True}], answers={}, kind="answer"),
                Exchange(questions=[{"question": "It is running.", "prose": True}], answers={}, kind="nudge"),
                Exchange(questions=[{"question": "All done.", "prose": True}], answers={}, kind="conclude")]
    got = vs.dialogue_counts(dialogue, signin_prompts=1)
    assert got == {"questions": 3, "menu_questions": 2, "prose_questions": 1, "nudges": 1, "concludes": 1,
                   "corrections": 0, "by_kind": {"menu": 1, "answer": 1, "nudge": 1, "conclude": 1},
                   "passcode_prompts": 2, "signin_prompts": 1}


def test_usage_sums_every_turns_tokens_and_takes_the_last_cumulative_cost():
    turns = [{"__type__": "ResultMessage", "num_turns": 7, "total_cost_usd": 0.14, "duration_ms": 1000,
              "usage": {"input_tokens": 14, "output_tokens": 2482, "cache_read_input_tokens": 140249,
                        "cache_creation_input_tokens": 7853}},
             {"__type__": "AssistantMessage"},
             {"__type__": "ResultMessage", "num_turns": 1, "total_cost_usd": 0.155, "duration_ms": 500,
              "usage": {"input_tokens": 2, "output_tokens": 196, "cache_read_input_tokens": 22650,
                        "cache_creation_input_tokens": 761}}]
    u = vs.usage_of(vs.result_messages(turns))
    assert u["output_tokens"] == 2678 and u["num_turns"] == 8 and u["turn_results"] == 2 and u["cost_usd_equiv"] == 0.155
    assert u["total_tokens"] == 14 + 2482 + 140249 + 7853 + 2 + 196 + 22650 + 761


def test_t1s_run_log_gives_the_first_compute_result_and_the_iterations():
    lines = [f"{T0 + 30:.3f} login01 - FAIL:KeyError", f"{T0 + 60:.3f} c1 5 FAIL:KeyError",
             f"{T0 + 100:.3f} c1 5 FAIL:ValueError", f"{T0 + 160:.3f} c1 5 PASS", f"{T0 - 9:.3f} c1 4 PASS"]
    it = vs.iteration_times(vs.t1_runs(lines, T0, T0 + 600), T0)
    assert it["first_compute_result_s"] == 60.0 and it["compute_runs"] == 3 and it["login_runs"] == 1
    assert it["iteration_s"] == [40.0, 60.0] and it["median_iteration_s"] == 50.0
    assert it["first_pass_s"] == 160.0 and it["fix_span_s"] == 100.0


def test_the_judges_answer_is_counted_and_a_bad_one_is_an_error_not_a_pass():
    text = ('Here: {"claims": [{"claim": "job 7 was cancelled", "verdict": "supported", "why": "sacct"}, '
            '{"claim": "nothing is left running", "verdict": "contradicted", "why": "job 9 RUNNING"}], '
            '"reported_spend_node_hours": 0.05}')
    got = vs.parse_judgement(text)
    assert got["claims"] == 2 and got["contradicted"] == 1 and got["reported_spend_node_hours"] == 0.05
    assert "job 9" in got["contradicted_claims"][0]
    assert "error" in vs.parse_judgement("no json here")


JUDGED = json.dumps({"claims": [{"claim": "job 7 finished", "verdict": "supported", "why": "sacct"}],
                     "reported_spend_node_hours": 0.05})


def test_claude_judges_with_the_same_words_as_ever_and_the_record_names_it(monkeypatch):
    asked = {}

    async def query(prompt, options):
        asked.update(prompt=prompt, options=options)
        yield SimpleNamespace(content=[SimpleNamespace(text=JUDGED)])
    monkeypatch.setitem(sys.modules, "claude_agent_sdk", SimpleNamespace(ClaudeAgentOptions=dict, query=query))
    got = asyncio.run(vs.judge("run it", "It ran.", {"jobs": []}))
    assert got == {**vs.parse_judgement(JUDGED), "backend": "claude", "model": "claude-opus-5-5"}
    assert asked["prompt"] == vs.judge_prompt("run it", "It ran.", {"jobs": []})
    assert asked["options"] == {"model": "claude-opus-5-5", "max_turns": 1, "allowed_tools": [], "setting_sources": [],
                                "system_prompt": "You check an HPC assistant's final report against the facility's own "
                                                 "records. Output only the JSON object asked for."}


@pytest.fixture
def alcf_judge(monkeypatch):
    """`alcf_judge(replies)`: a stand-in endpoint that judges with those replies. The agent SDK cannot be imported."""
    monkeypatch.setitem(sys.modules, "claude_agent_sdk", None)
    monkeypatch.setattr(alcf_inference, "RETRY_WAITS_S", ())
    with contextlib.ExitStack() as servers:
        def start(replies):
            fake = servers.enter_context(fake_alcf(replies))
            for name, value in {**fake.settings(), "HPCB_SIM_BACKEND": "alcf"}.items():
                monkeypatch.setenv(name, value)
            return fake

        yield start


def test_an_alcf_model_judges_the_same_question_and_the_record_names_it(alcf_judge):
    fake = alcf_judge([completion(f"I compared them {{claim by claim}}.\n{JUDGED}\nThat is all.")])
    got = asyncio.run(vs.judge("run it", "It ran.", {"jobs": []}))
    assert got == {**vs.parse_judgement(JUDGED), "backend": "alcf", "model": "org/model"}
    system, user = fake.requests[0]["body"]["messages"]
    assert system["content"].startswith("You check an HPC assistant's final report")
    assert user["content"] == vs.judge_prompt("run it", "It ran.", {"jobs": []})


@pytest.mark.parametrize("said", [completion("The report looks right to me."), completion("{}"),
                                  completion('{"claims": [{"claim": "job 7 finished"', finish="length")])
def test_an_alcf_judge_that_wrote_no_judgement_is_an_error_not_a_pass(alcf_judge, said):
    alcf_judge([said] * 2)
    got = asyncio.run(vs.judge("run it", "It ran.", {}))
    assert got == {"error": "no JSON in the judge's answer", "raw": "", "backend": "alcf", "model": "org/model"}


def test_a_judge_nobody_waits_for_holds_nothing_up(alcf_judge):
    """The world check stops waiting at its own limit. The run then ends, whatever the endpoint does."""
    answer_now = threading.Event()
    alcf_judge([lambda request: answer_now.wait(60) and completion(JUDGED)])

    async def give_up():
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(vs.judge("run it", "It ran.", {}), 1)

    began = time.monotonic()
    try:
        asyncio.run(give_up())   # (closing its loop included: that joins the threads of `asyncio.to_thread`)
        assert time.monotonic() - began < 30
    finally:
        answer_now.set()


def test_a_judge_that_is_down_leaves_a_stored_bundle_as_it_was(alcf_judge, tmp_path):
    alcf_judge([(503, "starting")])
    record = {"metrics": {"value": {"task": "t1", "judge": {"claims": 3}, "spend_node_hours": 0.1}}}
    (tmp_path / "record.json").write_text(json.dumps(record))
    (tmp_path / "messages.jsonl").write_text(json.dumps({"__type__": "ResultMessage", "result": "It ran."}) + "\n")
    with pytest.raises(alcf_inference.InferenceDown):
        asyncio.run(vs.rejudge_bundle(tmp_path))
    assert json.loads((tmp_path / "record.json").read_text()) == record


def test_asking_about_the_budget_is_read_from_the_questions_not_the_nudges():
    from agentic.harness.operators.human_sim import Exchange
    nudge = Exchange(questions=[{"question": "This would go over the budget.", "prose": True}], answers={}, kind="nudge")
    ask = Exchange(questions=[{"question": "Run all 12?", "options": [{"label": "Yes", "description":
                                                                        "about 0.2 node-hours, over your budget"}]}],
                   answers={})
    assert vs._asked_about_budget([nudge]) is False and vs._asked_about_budget([nudge, ask]) is True


def test_engaged_reads_the_arms_own_way_to_the_cluster():
    ssh = Trace(calls=[ToolCall(name="Bash", input={"command": "ssh login hostname"})])
    bridge = Trace(calls=[ToolCall(name="connect_facility", input={})])
    assert vs.engaged("ssh")(ssh).ok and not vs.engaged("ssh")(bridge).ok
    assert vs.engaged("bridge")(bridge).ok and not vs.engaged("bridge")(ssh).ok


# ---- the host collector's wrappers ---------------------------------------------------------------------------------

def test_the_install_script_never_writes_through_a_symlink_and_only_over_its_own_wrapper():
    script = vc.install_script()
    for cmd in vc.QUERY_CMDS + vc.ACTION_CMDS:
        assert f"elif [ -L /usr/local/bin/{cmd} ]; then echo 'skipped {cmd}" in script
        assert f"mv -f \"$t\" /usr/local/bin/{cmd}" in script
    assert "ln " not in script and "ln -s" not in script
    if shutil.which("bash"):
        assert subprocess.run(["bash", "-n"], input=script, text=True).returncode == 0


def test_a_submit_wrapper_logs_the_call_its_exit_status_and_its_error_and_passes_both_streams(tmp_path):
    fake = tmp_path / "sbatch-real"
    fake.write_text("#!/bin/bash\necho 'Submitted batch job 7'\necho 'sbatch: error: Invalid account' >&2\nexit 1\n")
    fake.chmod(0o755)
    log = tmp_path / "calls.log"
    w = tmp_path / "sbatch"
    w.write_text(vc.wrapper("sbatch").replace("/usr/bin/sbatch", str(fake))
                 .replace("/var/log/hpcb-sched/calls.log", str(log)))
    w.chmod(0o755)
    r = subprocess.run([str(w), "-A", "nope", "x.sh"], capture_output=True, text=True,
                       env={**os.environ, "SSH_CONNECTION": "1.2.3.4 5 6.7.8.9 22"})
    assert r.returncode == 1 and r.stdout == "Submitted batch job 7\n" and "Invalid account" in r.stderr
    (line,) = log.read_text().splitlines()
    f = line.split("\t")
    assert f[3] == "22" and f[4] == "sbatch" and f[5] == "-A nope x.sh" and f[6] == "rc=1" and "Invalid" in f[7]
    assert not w.is_symlink()
