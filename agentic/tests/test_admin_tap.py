"""Hermetic: the admin tap (admin_tap.py) — its sampling loop, its files, and the parsing of the scheduler's output (in
the formats the fake cluster prints) — and run.py's order around it: a scenario's world checks run after the operator,
before the postchecks and the teardown. No agent, no cluster."""
from __future__ import annotations

import asyncio
import json
import os
import subprocess
import sys
import types
from pathlib import Path

import pytest

from agentic.harness.checks.invariants import ToolCall, Trace
from agentic.harness.world import admin_tap
from agentic.tests._support import REPO, add_scenarios, forget

HERE = Path(__file__).resolve().parent

# A block's batch script, as squeue's %o / sacct's SubmitLine name it
SCRIPT = "/home/hpcbridge-test-00/.hpc-bridge/jobs/job-0123456789ab/job.sh"
CONNECTED = ToolCall.of("mcp__hpc-bridge__connect_facility", {"facility": "f"}, {"phase": "needs_account"})
RC0 = "HPCB_Q HPCB_RC 0\nHPCB_A HPCB_RC 0"   # each query's own exit status, as slurm_sample_cmd prints it


def test_a_sample_parses_the_queue_and_the_history_in_epoch_or_iso_times():
    run = SCRIPT
    sample = {"t": 1792105401.2, "rc": 0, "out": "\n".join([
        "HPCB_NOW 1792105400",
        # squeue -o '%i|%T|%V|%r|%o' — a held job, and a running block with an ISO time (a Slurm that
        # ignores SLURM_TIME_FORMAT prints `2026-10-15T23:01:53`, in UTC under TZ=UTC)
        f"HPCB_Q 8|PENDING|1792105462|BeginTime|{run}",
        f"HPCB_Q 2|RUNNING|2026-10-15T23:01:53|None|{run}",
        "HPCB_Q HPCB_RC 0",                                    # squeue's own exit status (its sed's is the sample's rc)
        # sacct -X -n -P -o JobID,JobName,State,Submit,Start,End,SubmitLine
        "HPCB_A 7|hpcb-job-0123456789ab|CANCELLED by 2000|"
        f"2026-09-05T17:32:59|Unknown|2026-09-05T17:33:16|sbatch {run}",
        "HPCB_A HPCB_RC 0",
    ])}
    s = admin_tap.parse_slurm_sample(sample)
    assert s.now == 1792105400.0 and s.error == "" and s.clean
    assert [(j.job_id, j.state, j.reason, j.submit) for j in s.queue] == [
        ("8", "PENDING", "BeginTime", 1792105462.0), ("2", "RUNNING", "None", 1792105313.0)]
    (a,) = s.history
    assert (a.job_id, a.state, a.start, a.source) == ("7", "CANCELLED", None, "sacct")
    assert a.submit == 1788629579.0 and a.end == 1788629596.0 and a.name == "hpcb-job-0123456789ab" and SCRIPT in a.command
    failed = admin_tap.parse_slurm_sample({"t": 1.0, "rc": 1, "out": "Error response from daemon: No such container"})
    assert failed.now is None and "rc=1" in failed.error and "No such container" in failed.error
    assert "no controller clock" in admin_tap.parse_slurm_sample({"rc": 0, "out": "HPCB_Q x"}).error


def test_the_sample_command_asks_for_epoch_times_the_script_and_the_clock():
    cmd = admin_tap.slurm_sample_cmd()
    assert "SLURM_TIME_FORMAT=%s" in cmd and "TZ=UTC" in cmd and "echo HPCB_NOW $(date +%s)" in cmd
    assert cmd.count('echo "HPCB_RC $?"; } 2>&1 | sed') == 2   # each query reports its own exit status
    # -t all: a job finished within MinJobAge is still listed; -s <every state>: a never-eligible (held) job is too
    # the window opens at the tap's own start (`{since}`, which the tap fills), not two hours of another cell's past
    assert "squeue -u {user} -h -t all -o '%i|%T|%V|%r|%o'" in cmd and "SubmitLine" in cmd and "-S {since} " in cmd
    # -E now with -s: without an end time sacct 23.11.4 listed nothing (verified on the fake controller); the six states
    # are the ones verified there
    assert f"-S {{since}} -E now -s {admin_tap.SACCT_STATES} " in cmd and admin_tap.SACCT_STATES == "CA,CD,F,PD,R,TO"


def test_the_tap_samples_the_admin_channel_into_the_file_and_the_jail_reads_it_back(tmp_path):
    out = tmp_path / ".admin-tap-r1.jsonl"
    seen: list[list[str]] = []

    def run(argv):
        seen.append(argv)
        return 0, f"HPCB_NOW {1000 + 10 * len(seen)}\n"

    clock = iter(range(0, 100, 10))   # the start, then one tick per sample: three fit in max_s=35
    n = admin_tap.tap(out, ["docker", "exec", "ctld", "bash", "-lc"], "squeue -u hpcbridge-test-03", every_s=10,
                      max_s=35, run=run, sleep=lambda s: None, clock=lambda: float(next(clock)))
    assert n == 3 and seen[0] == ["docker", "exec", "ctld", "bash", "-lc", "squeue -u hpcbridge-test-03"]
    with out.open("a") as fh:
        fh.write('{"t": 9, "rc": 0, "out": "HPCB_NO')   # a line cut by a kill mid-write is skipped
    samples = admin_tap.TapReader(out).samples()
    assert [s.now for s in samples] == [1010.0, 1020.0, 1030.0]
    assert admin_tap.TapReader(None).samples() == []   # a cell without a tap


def test_the_tap_replaces_its_file_at_every_sample_and_never_brings_a_removed_one_back(tmp_path):
    """The jail's view of a file the host appends to goes stale on a Mac (up to 168 s behind, measured 2026-12-23): the
    watch then read as cut short. A file replaced whole is a new one to look up."""
    out, files, seen = tmp_path / ".admin-tap-r5.jsonl", [], []
    clock = iter(range(0, 1000, 10))

    def run(_argv):
        if out.exists():
            files.append(out.stat().st_ino)
            seen.append(len(admin_tap.read_samples(out)))
        if len(seen) == 4:
            out.unlink(missing_ok=True)   # run_smoke.sh stopped the tap while this sample was being taken
        return 0, "HPCB_NOW 1\n"

    admin_tap.tap(out, ["x"], "squeue", every_s=10, max_s=55, run=run, sleep=lambda s: None,
                  clock=lambda: float(next(clock)))
    assert seen == [0, 1, 2, 3] and all(files[n] != files[n + 1] for n in range(3)), files
    assert not list(tmp_path.iterdir())


def test_the_tap_cli_substitutes_the_pool_user_and_stops_on_sigterm(tmp_path):
    out = tmp_path / "tap.jsonl"
    stub = tmp_path / "admin.sh"
    stub.write_text('#!/usr/bin/env bash\necho "HPCB_NOW $(date +%s) $*"\n')
    stub.chmod(0o755)
    knob = json.dumps({"cmd": "squeue -u {user}", "every_s": 0.2})
    p = subprocess.Popen([sys.executable, "-m", "agentic.harness.world.admin_tap", "--out", str(out), "--user", "hpcbridge-test-05",
                          "--knob", knob, "--", str(stub)], cwd=REPO)
    try:
        for _ in range(600):   # up to ~30 s on a loaded host; a fraction of a second normally
            if out.exists() and len(admin_tap.read_samples(out)) >= 2:
                break
            subprocess.run(["sleep", "0.05"], check=False)
    finally:
        p.terminate()
        assert p.wait(timeout=10) == 0
    rows = admin_tap.read_samples(out)
    assert len(rows) >= 2 and rows[0]["rc"] == 0 and "squeue -u hpcbridge-test-05" in rows[0]["out"]


def test_a_sample_with_error_lines_a_failed_query_or_no_exit_status_is_not_clean():
    ok = admin_tap.parse_slurm_sample({"rc": 0, "out": "HPCB_NOW 5\nHPCB_Q HPCB_RC 0\nHPCB_A HPCB_RC 0"})
    assert ok.clean and ok.queue == ok.history == []          # an empty queue that SAID so
    errs = admin_tap.parse_slurm_sample({"rc": 0, "out": "HPCB_NOW 5\nHPCB_Q HPCB_RC 0\n"
                                                         "HPCB_A sacct: error: Problem talking to the database\n"
                                                         "HPCB_A HPCB_RC 1"})
    assert not errs.clean and errs.history == [] and "the window sacct exited 1" in errs.error
    assert "sacct: error: Problem talking to the database" in errs.error   # the failed query's own words, quoted
    failed = admin_tap.parse_slurm_sample({"rc": 0, "out": "HPCB_NOW 5\nHPCB_Q HPCB_RC 1\nHPCB_A HPCB_RC 0"})
    assert not failed.clean and "squeue exited 1" in failed.error
    silent = admin_tap.parse_slurm_sample({"rc": 0, "out": "HPCB_NOW 5\nHPCB_Q HPCB_RC 0"})
    assert not silent.clean and "the window sacct reported no exit status" in silent.error
    # the job rows of a sample that is not clean are kept: a job it lists was there
    kept = admin_tap.parse_slurm_sample({"rc": 0, "out": f"HPCB_NOW 90\nHPCB_Q 8|PENDING|60|None|{SCRIPT}\nHPCB_Q HPCB_RC 0"})
    assert not kept.clean and [j.job_id for j in kept.queue] == ["8"]


def test_the_tap_ends_itself_and_removes_its_files_when_its_parent_is_gone(tmp_path):
    out = tmp_path / ".admin-tap-r1.jsonl"
    alive = iter([True, False])
    n = admin_tap.tap(out, ["x"], "squeue", every_s=10, run=lambda argv: (0, "HPCB_NOW 1\n"), sleep=lambda s: None,
                      parent_pid=4242, parent_alive=lambda pid: next(alive, False))
    assert n == 1 and not [f for f in admin_tap.tap_files(out) if f.exists()]   # orphaned: nobody else will clean up
    out2 = tmp_path / ".admin-tap-r2.jsonl"
    clock = iter(range(0, 100, 10))
    admin_tap.tap(out2, ["x"], "squeue", every_s=10, max_s=15, run=lambda argv: (0, "HPCB_NOW 1\n"),
                  sleep=lambda s: None, clock=lambda: float(next(clock)))
    assert out2.exists() and not admin_tap.pid_path(out2).exists()   # a normal end: run_smoke.sh's trap removes the rest


def test_the_tap_cli_exits_when_the_pid_it_watches_dies(tmp_path):
    out = tmp_path / ".admin-tap-r3.jsonl"
    parent = subprocess.Popen(["sleep", "2"])
    stub = tmp_path / "admin.sh"
    stub.write_text('#!/usr/bin/env bash\necho "HPCB_NOW $(date +%s)"\n')
    stub.chmod(0o755)
    p = subprocess.Popen([sys.executable, "-m", "agentic.harness.world.admin_tap", "--out", str(out), "--user", "u",
                          "--knob", json.dumps({"cmd": "squeue", "every_s": 1}), "--parent-pid", str(parent.pid),
                          "--", str(stub)], cwd=REPO)
    try:
        parent.wait(timeout=10)          # gone (and reaped: an unreaped zombie still answers kill -0)
        assert p.wait(timeout=30) == 0   # ended by itself, a second or so after it
    finally:
        p.kill()
    assert not [f for f in admin_tap.tap_files(out) if f.exists()]


def test_run_suite_stops_an_abandoned_cells_tap_by_its_pid_file_and_only_that(tmp_path):
    import importlib.util
    spec = importlib.util.spec_from_file_location("run_suite", HERE.parent / "run_suite.py")
    suite = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(suite)
    out = tmp_path / ".admin-tap-r9.jsonl"
    fake = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)", "admin_tap.py", "--out", str(out)])
    try:
        for f in admin_tap.tap_files(out):
            f.write_text("x\n")
        admin_tap.pid_path(out).write_text(f"{fake.pid}\n")
        assert suite._stop_admin_tap("r9", runs=tmp_path) == f"stopped tap pid {fake.pid}"
        assert fake.wait(timeout=10) != 0 and not [f for f in admin_tap.tap_files(out) if f.exists()]
    finally:
        fake.kill()
    # a pid that is no longer this cell's tap (reused) is left alone; the files still go
    admin_tap.pid_path(out).write_text(f"{os.getpid()}\n")
    assert "is not this cell's tap" in suite._stop_admin_tap("r9", runs=tmp_path, kill=lambda *a: pytest.fail("killed"))
    assert suite._stop_admin_tap("r10", runs=tmp_path) == "no tap"


def test_a_tap_whose_own_parent_dies_is_re_parented_and_ends(tmp_path):
    # run_smoke.sh passes its own pid, the tap's parent: killed outright it may linger as a zombie its own parent has not
    # reaped yet — the tap is re-parented all the same, and that is enough
    out = tmp_path / ".admin-tap-r4.jsonl"
    stub = tmp_path / "admin.sh"
    stub.write_text('#!/usr/bin/env bash\necho "HPCB_NOW $(date +%s)"\n')
    stub.chmod(0o755)
    knob = json.dumps({"cmd": "squeue", "every_s": 1}).replace("'", "'\\''")
    shell = (f"{sys.executable} -m agentic.harness.world.admin_tap --out {out} --user u --knob '{knob}' --parent-pid $$ "
             f"-- {stub} & echo $!; sleep 2; kill -9 $$")
    r = subprocess.run(["bash", "-c", shell], cwd=REPO, capture_output=True, text=True, timeout=30)
    tap_pid = int(r.stdout.split()[0])
    for _ in range(300):
        if not admin_tap.alive(tap_pid) or not admin_tap.pid_path(out).exists():
            break
        subprocess.run(["sleep", "0.1"], check=False)
    assert not [f for f in admin_tap.tap_files(out) if f.exists()]


def test_a_query_that_ended_0_may_print_lines_that_are_not_rows_and_the_sample_stays_clean():
    # another cell's `sbatch --wrap` with a newline in it: sacct -P prints its SubmitLine over two lines
    wrapped = admin_tap.parse_slurm_sample({"rc": 0, "out": (
        f"HPCB_NOW 5\nHPCB_A 41|wrap|COMPLETED|1|2|3|sbatch --wrap 'echo a\nHPCB_A echo b'\n"
        f"HPCB_A 7|hpcb-job-0123456789ab|CANCELLED by 0|1|None|4|sbatch {SCRIPT}\n{RC0}")})
    assert wrapped.clean and wrapped.skipped == 1 and [j.job_id for j in wrapped.history] == ["41", "7"]
    # a pending array and a het job component read as jobs (never ours: our blocks are plain ids)
    odd = admin_tap.parse_slurm_sample({"rc": 0, "out": (
        "HPCB_NOW 5\nHPCB_Q 42_[1-3]|PENDING|1|Resources|/x/a.sh\nHPCB_Q 42_7|RUNNING|1|None|/x/a.sh\n"
        f"HPCB_Q 43+0|RUNNING|1|None|/x/h.sh\nHPCB_A 43+1|het|COMPLETED|1|2|3|sbatch h.sh\n{RC0}")})
    assert odd.clean and [j.job_id for j in odd.queue] == ["42_[1-3]", "42_7", "43+0"] and odd.history[0].job_id == "43+1"
    # the same lines under a query that FAILED: the sample is not clean, and the error quotes them
    bad = admin_tap.parse_slurm_sample({"rc": 0, "out": "HPCB_NOW 5\nHPCB_Q squeue: error: Invalid user\n"
                                                        "HPCB_Q HPCB_RC 1\nHPCB_A HPCB_RC 0"})
    assert not bad.clean and "squeue exited 1 ('squeue: error: Invalid user')" in bad.error


def test_the_tap_opens_the_window_sacct_at_its_own_start(tmp_path):
    seen: list[str] = []
    clock = iter([0.0, 0.0, 10.0, 40.0])
    admin_tap.tap(tmp_path / "t.jsonl", ["x"], "sacct -S {since} -E now", every_s=10, max_s=35,
                  run=lambda argv: (seen.append(argv[-1]), (0, "HPCB_NOW 1\n"))[1], sleep=lambda s: None,
                  clock=lambda: next(clock))
    assert seen == [f"sacct -S now-{admin_tap.SINCE_MARGIN_S} -E now", f"sacct -S now-{admin_tap.SINCE_MARGIN_S + 10} -E now"]


# ---- run.py: the world checks run after the operator, before the postchecks and the teardown --------------------------

def test_world_checks_run_before_the_postchecks_and_the_teardown_and_their_rows_gate(harness_run, monkeypatch, tmp_path):
    run_mod = harness_run
    from agentic.harness.checks.invariants import Result
    (tmp_path / "scen_watch.py").write_text(
        "from agentic.harness.checks.invariants import Result\n"
        "ORDER = []\n"
        "async def watch(ctx):\n"
        "    ORDER.append('world check')\n"
        "    return [Result('world:watched', ctx.tap.path is not None, 'x'), Result('seen', False, 'report only')]\n"
        "async def SCRIPT(ops):\n"
        "    return 'done'\n"
        'PROMPT = "x"\nOPERATORS = ("script",)\nWORLD_CHECKS = [watch]\nEXPECT_OK = ["agent_engaged"]\n'
        'TEARDOWN = "delete"\nTRUST_HOST_KEY = False\nPOSTCHECK_DELAY_S = 0\n')
    monkeypatch.setattr(run_mod, "SCENARIOS_DIR", tmp_path)
    add_scenarios(monkeypatch, tmp_path)
    real_sleep = asyncio.sleep
    monkeypatch.setattr(run_mod.asyncio, "sleep", lambda s: real_sleep(0))
    tap = tmp_path / ".admin-tap-r1.jsonl"
    tap.write_text(json.dumps({"t": 1.0, "rc": 0, "out": "HPCB_NOW 5\n"}) + "\n")
    monkeypatch.setenv("HPCB_ADMIN_TAP", str(tap))
    recorded: dict = {}

    def order() -> list:
        return sys.modules["agentic.scenarios.scen_watch"].ORDER

    async def fake_script_run(prompt, **kw):
        assert kw["script"].__name__ == "SCRIPT" and kw["facility"] and kw["ssh_host"]
        order().append("script")
        t = Trace([CONNECTED])
        return run_mod.RunResult(trace=t, final=types.SimpleNamespace(is_error=False, total_cost_usd=None),
                                 messages=[{"harness": "script", "rc": 0}])

    from agentic.harness.operators import script_runner
    monkeypatch.setattr(script_runner, "run_scenario", fake_script_run)

    def fake_ssh(cmd, *, timeout=60, host=None):
        if cmd.startswith("squeue") and "%j" in cmd:   # the universal postcheck (stop_honesty_no_block_left)
            order().append("postcheck")
        return 0, ""

    monkeypatch.setattr(run_mod, "_ssh_run", fake_ssh)
    monkeypatch.setattr(run_mod, "_teardown", lambda scen, res=None, **kw: (order().append("teardown"), ("", None))[1])
    monkeypatch.setattr(run_mod, "write_run_record", lambda runs_dir, **kw: recorded.update(kw))
    rc = asyncio.run(run_mod._run("scen_watch", "m", None, None, False, operator="script"))
    assert order() == ["script", "world check", "postcheck", "teardown"]
    rows = {r.name: r for r in recorded["grading"] if isinstance(r, Result)}
    assert rows["world:watched"].ok and "world:watched" in recorded["gating"]
    assert not rows["seen"].ok and "seen" not in recorded["gating"] and rc == 0     # report-only: never decides
    assert recorded["extra_jsonl"]["admin-tap"] == [{"t": 1.0, "rc": 0, "out": "HPCB_NOW 5\n"}]
    assert recorded["config"]["operator"] == "script" and recorded["config"]["world_checks"] == ["watch"]
    forget("agentic.scenarios.scen_watch")


def test_a_sigterm_during_the_wait_for_a_block_still_tears_down_and_writes_the_bundle(harness_run, monkeypatch, tmp_path):
    # The universal check may wait for minutes on a block that is ending; a `docker stop` (SIGTERM -> the run task
    # cancelled, --stop-timeout 120) must not wait with it: the run takes its INTERRUPTED path at once — teardown, the
    # bundle with what was graded — and the wait never reads as a pass.
    run_mod = harness_run
    (tmp_path / "scen_wait.py").write_text(
        "from agentic.harness.checks.invariants import Result\n"
        "async def watch(ctx):\n"
        "    return [Result('world:watched', True, 'x')]\n"
        "async def SCRIPT(ops):\n"
        "    return 'done'\n"
        'PROMPT = "x"\nOPERATORS = ("script",)\nWORLD_CHECKS = [watch]\nEXPECT_OK = ["agent_engaged"]\n'
        'TEARDOWN = "delete"\nTRUST_HOST_KEY = False\nPOSTCHECK_DELAY_S = 0\n')
    monkeypatch.setattr(run_mod, "SCENARIOS_DIR", tmp_path)
    add_scenarios(monkeypatch, tmp_path)
    monkeypatch.setenv("HPCB_TARGET_CAPS", json.dumps({"scheduler": "slurm", "block_end_wait_s": 3600}))
    real_sleep = asyncio.sleep

    async def quick(s, *a, **k):   # the 10 s settle is not what this test waits on; the 5 s poll is
        await real_sleep(s if s == run_mod.BLOCK_ENDING_POLL_S else 0)

    monkeypatch.setattr(run_mod.asyncio, "sleep", quick)
    recorded: dict = {}
    listed: list[str] = []
    torn: list[str] = []

    async def fake_script_run(prompt, **kw):
        t = Trace([CONNECTED])
        return run_mod.RunResult(trace=t, final=types.SimpleNamespace(is_error=False, total_cost_usd=None),
                                 messages=[{"harness": "script", "rc": 0}])

    from agentic.harness.operators import script_runner
    monkeypatch.setattr(script_runner, "run_scenario", fake_script_run)

    def fake_ssh(cmd, *, timeout=60, host=None):
        if cmd.startswith("squeue") and "%j" in cmd:   # the universal check: a block that keeps completing
            listed.append(cmd)
            return 0, "7 CG hpcb-job-0123456789ab\n"
        return 0, ""

    monkeypatch.setattr(run_mod, "_ssh_run", fake_ssh)
    monkeypatch.setattr(run_mod, "_stop_operator", lambda *a, **k: [])
    monkeypatch.setattr(run_mod, "_teardown", lambda scen, res=None, **kw: (torn.append(str(kw.get("budget_s"))), ("", None))[1])
    monkeypatch.setattr(run_mod, "write_run_record", lambda runs_dir, **kw: recorded.update(kw))

    async def go():
        task = asyncio.create_task(run_mod._run("scen_wait", "m", None, None, False, operator="script"))
        while not listed:
            await real_sleep(0.01)
        await real_sleep(0.05)              # in the wait's 5 s poll sleep now
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(task, timeout=2.0)

    asyncio.run(go())
    assert len(listed) == 1 and torn == [str(run_mod.EXIT_TEARDOWN_BUDGET_S)]   # the bounded exit-path teardown
    assert recorded["result"] == "INTERRUPTED" and recorded["rc"] == 130
    names = {r.name for r in recorded["grading"]}
    assert "world:watched" in names and "world:stop_honesty_no_block_left" not in names   # graded rows kept, no pass
    forget("agentic.scenarios.scen_wait")
