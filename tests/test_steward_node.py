"""The steward role of the node program (vault `Planned/Stewards.md` §2, §3; `Modules/counterpart.md`): the hermetic
tier. The steward build's step 3a, written failing first.

A steward is the node program run as `--role steward`: one line of a job script hpc-bridge writes starts it beside the
payload, as a direct child of the batch shell, never as a Globus Compute task. It witnesses its job: it pushes events
into the record's mailbox on the exchange (`started`, `heartbeat`, `exit`, `ending`) and answers three actions through
the one `call` action the swarm role answers too: `status()`, `checkpoint(sig)` and `end()` (its own job's cancel,
and only its own). It has no command shell and no dead-man switch.

`counterpart.Steward` is the role's whole behaviour, driven here as `counterpart.Node` is: a fake clock, a fake
environment, a stub `scancel`/`qdel` on PATH. What it pins:
(a) its job's identity from the environment: Slurm, PBS, an array task (Slurm's own cancel id `<array>_<task>`), and
    none (no job to witness);
(b) its job's end time: `SLURM_JOB_END_TIME`, else the job script's start (`--t0`) or its own, plus `--walltime-s`;
(c) the §3 events, field for field, with one `seq` per steward: 1 for `started`, then +1 for each event;
(d) the four reasons for `ending` (`end`, `walltime`, `signal`, `script_exited`), and one terminal event only;
(e) the payload's `exit_code` watch (an array task's own file; an unreadable code is null; a file already there at
    its start is a requeued run's, not its payload's);
(f) `checkpoint`'s fixed signal set, and its targets: the payload's processes — past job.sh's `( eval … )` subshell,
    stopping at a process that handles the signal itself — never the job script, never itself (review round 1);
(g) `end()` answers first, then runs `scancel <its cancel id>` or `qdel <its PBS_JOBID>` 0.2 s later, nothing else —
    and not at all when the payload exited in between (review round 1);
(h) no dead-man switch: an hour without a call and it is still up; every swarm action is refused;
(i) the credential: one others can read is refused, a rewrite is read again into the very headers dict the exchange
    client holds (A7), and a 403 on the hosted exchange never starts a Globus login on the node;
(j) the #347 log filter; no log line ever holds the token (`why`, `Redact`: review round 1); PR_SET_PDEATHSIG fails
    soft off Linux; the shipped file with no job exits at once;
(k) the steward is a role of `role_of`, with its own arguments (Stewards.md §7's job.sh line).
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
import shutil
import signal
import subprocess
import sys
import time
import types
from pathlib import Path

import pytest

SRC = Path(__file__).resolve().parents[1] / "src" / "hpc_bridge"
MAILBOX = "0b7c9a52-1d3e-4f60-8a71-92b3c4d5e6f7"
SLURM = {"SLURM_JOB_ID": "4242", "SLURM_JOB_END_TIME": "1800003600"}
PBS = {"PBS_JOBID": "99.pbs01"}
NO_PARENT = 4_194_305   # past Linux's largest pid_max (and a Mac's 99999): a "job script" with no children, ever —
#                         a test steward's real parent is pytest's (under xdist, the controller: every worker its child)


class Clock:
    def __init__(self, t: float = 1_800_000_000.0) -> None:
        self.t = t

    def __call__(self) -> float:
        return self.t


def _steward(tmp_path: Path, env: dict[str, str] | None = None, *, payload: bool = True, clock: Clock | None = None,
             **kw):
    from hpc_bridge import counterpart

    d = tmp_path / "job"
    d.mkdir(exist_ok=True)
    later: list = []
    kw.setdefault("parent", NO_PARENT)
    st = counterpart.Steward(mailbox=MAILBOX, record="job-0123456789ab", dir=str(d), walltime_s=3600.0,
                             payload=payload, env=SLURM if env is None else env, host="node7",
                             clock=clock or Clock(), later=kw.pop("later", lambda s, fn: later.append((s, fn))),
                             **kw)
    st.later_calls = later   # what end() scheduled (its delay, its function)
    return st


# ---- (a) identity ------------------------------------------------------------------------------------------------------

def test_its_job_is_read_from_the_environment_slurm_pbs_an_array_task_or_none():
    from hpc_bridge import counterpart

    ident = counterpart.job_identity
    assert ident({"SLURM_JOB_ID": "4242"}) == {"scheduler": "slurm", "job": "4242", "task": None, "cancel_id": "4242",
                                               "end_time": None}
    assert ident(SLURM)["end_time"] == 1800003600.0
    assert ident(PBS) == {"scheduler": "pbs", "job": "99.pbs01", "task": None, "cancel_id": "99.pbs01",
                          "end_time": None}
    # a Slurm array task: its own SLURM_JOB_ID is a number of its own; the job is the array's, its cancel id <array>_<t>
    assert ident({"SLURM_JOB_ID": "1005", "SLURM_ARRAY_JOB_ID": "1001", "SLURM_ARRAY_TASK_ID": "3"}) == {
        "scheduler": "slurm", "job": "1001", "task": "3", "cancel_id": "1001_3", "end_time": None}
    # a PBS subjob: the job is the array's (PBS_ARRAY_ID), its own cancel id is its PBS_JOBID
    assert ident({"PBS_JOBID": "77[3].pbs01", "PBS_ARRAY_ID": "77[].pbs01", "PBS_ARRAY_INDEX": "3"}) == {
        "scheduler": "pbs", "job": "77[].pbs01", "task": "3", "cancel_id": "77[3].pbs01", "end_time": None}
    assert ident({}) is None and ident({"HOME": "/home/u", "PBS_JOBID": ""}) is None   # no job to witness
    assert ident({"SLURM_JOB_ID": "4242", "SLURM_JOB_END_TIME": "soon"})["end_time"] is None


# ---- (b) the end time --------------------------------------------------------------------------------------------------

def test_its_end_time_is_slurms_else_the_job_scripts_start_plus_the_walltime(tmp_path):
    clock = Clock(1_800_000_000.0)
    assert _steward(tmp_path, SLURM, clock=clock).end_time == 1800003600.0             # SLURM_JOB_END_TIME
    assert _steward(tmp_path, PBS, clock=clock, t0=1_799_999_990.5).end_time == 1_799_999_990.5 + 3600
    assert _steward(tmp_path, PBS, clock=clock).end_time == 1_800_000_000.0 + 3600     # no t0 (a block): its own start
    st = _steward(tmp_path, PBS, clock=clock)
    clock.t += 600
    got = st.act("status", {})
    assert got["remaining_s"] == 3000.0 and got["uptime_s"] == 600.0 and got["t"] == clock.t, got


# ---- (c) the events ----------------------------------------------------------------------------------------------------

COMMON = {"v", "kind", "agent", "seq", "t", "record", "scheduler", "job", "task", "host"}


def test_the_events_carry_the_schema_and_one_seq_per_steward(tmp_path):
    clock = Clock()
    st = _steward(tmp_path, SLURM, clock=clock, t0=clock.t - 0.25)
    st.registered("agent-uuid-1")
    first = st.started()
    assert set(first) == COMMON | {"end_time", "timings"}, first
    assert first["v"] == 1 and first["kind"] == "started" and first["seq"] == 1 and first["agent"] == "agent-uuid-1"
    assert (first["record"], first["scheduler"], first["job"], first["task"], first["host"]) == (
        "job-0123456789ab", "slurm", "4242", None, "node7")
    assert first["end_time"] == 1800003600.0 and first["t"] == clock.t
    assert set(first["timings"]) == {"t0", "t_proc", "t_imported", "t_registered", "t_running"}
    assert first["timings"]["t0"] == clock.t - 0.25 and first["timings"]["t_registered"] == clock.t
    clock.t += 30
    hb = st.heartbeat()
    assert set(hb) == COMMON and (hb["kind"], hb["seq"], hb["t"]) == ("heartbeat", 2, clock.t), hb
    assert st.heartbeat()["seq"] == 3
    assert st.claim_exit(3)
    assert st.heartbeat() is None                                       # none after its exit is claimed
    ex = st.exit_event()
    assert set(ex) == COMMON | {"rc"} and (ex["kind"], ex["seq"], ex["rc"]) == ("exit", 4, 3), ex
    assert all(json.loads(json.dumps(e)) == e for e in (first, hb, ex))                  # JSON as it is sent
    assert st.act("status", {})["seq"] == 4


def test_an_ending_carries_its_reason_the_signal_and_when(tmp_path):
    clock = Clock()
    st = _steward(tmp_path, SLURM, clock=clock)
    st.registered("agent-uuid-1")
    st.started()
    assert st.claim_ending("TERM", clock.t) == "signal"
    ev = st.ending_event()
    assert set(ev) == COMMON | {"reason", "signal", "t_signal"}, ev
    assert (ev["kind"], ev["seq"], ev["reason"], ev["signal"], ev["t_signal"]) == ("ending", 2, "signal", "TERM",
                                                                                    clock.t)
    assert st.heartbeat() is None                                       # none after its ending is claimed


# ---- (d) the four reasons ----------------------------------------------------------------------------------------------

def test_the_four_reasons_for_ending(tmp_path):
    end = 1800003600.0
    # walltime: a SIGTERM at or after the end time less 5 s
    assert _steward(tmp_path).claim_ending("TERM", end - 5) == "walltime"
    assert _steward(tmp_path).claim_ending("TERM", end + 30) == "walltime"
    # signal: any other SIGTERM (the user's scancel, hpc-bridge's, a block's idle release)
    assert _steward(tmp_path).claim_ending("TERM", end - 5.01) == "signal"
    # end: its own end() cancelled the job, so the SIGTERM that follows is its own, whenever it comes
    st = _steward(tmp_path)
    assert "cancelling" in st.act("end", {})
    assert st.claim_ending("TERM", end + 60) == "end"
    # script_exited: the kernel's SIGUSR2 (PR_SET_PDEATHSIG) once the job script is gone — its parent is not its own
    assert _steward(tmp_path, parent=NO_PARENT).claim_ending("USR2", end - 600) == "script_exited"
    # a SIGUSR2 while the job script lives is someone else's (a user's signal): no ending
    alive = _steward(tmp_path, parent=os.getppid())
    assert alive.claim_ending("USR2", end - 600) is None and alive.reason is None


def test_one_terminal_event_only_an_exit_or_an_ending(tmp_path):
    st = _steward(tmp_path)
    assert st.claim_ending("TERM", 1.0) == "signal"
    assert st.claim_ending("TERM", 2.0) is None                     # a second SIGTERM: nothing more to say
    assert not st.claim_exit(0)                                       # an ending said: its exit is not reported
    st2 = _steward(tmp_path)
    assert st2.claim_exit(3) and not st2.claim_exit(3)
    assert st2.claim_ending("TERM", 1.0) is None                    # the exit was reported: no ending after it
    assert st2.claim_ending("USR2", 1.0) is None


# ---- (e) the exit_code watch -------------------------------------------------------------------------------------------

def test_the_exit_code_watch(tmp_path):
    clock = Clock()
    st = _steward(tmp_path, clock=clock)
    f = tmp_path / "job" / "exit_code"
    assert st.payload_exit() == (False, None)
    f.write_text("3\n")
    assert st.payload_exit() == (True, 3)
    f.write_text("garbage\n")
    assert st.payload_exit() == (True, None)                        # unreadable as a number: null
    # an array task's own file
    task = _steward(tmp_path, {"SLURM_JOB_ID": "1005", "SLURM_ARRAY_JOB_ID": "1001", "SLURM_ARRAY_TASK_ID": "7"})
    assert task.payload_exit() == (False, None)                     # exit_code (another's) is not its own
    (tmp_path / "job" / "exit_code.7").write_text("0\n")
    assert task.payload_exit() == (True, 0)
    # an empty file is a write in progress, for up to 2 s; then null
    (tmp_path / "job" / "exit_code.7").unlink()
    f.unlink()
    empty = _steward(tmp_path, clock=clock)
    f.write_text("")
    assert empty.payload_exit() == (False, None)
    clock.t += 1.0
    assert empty.payload_exit() == (False, None)
    clock.t += 1.5
    assert empty.payload_exit() == (True, None)
    # no payload (a block): nothing to watch
    assert _steward(tmp_path, payload=False).payload_exit() == (False, None)


def test_an_exit_code_already_there_at_its_start_is_a_requeued_runs_not_its_payloads(tmp_path):
    (tmp_path / "job").mkdir()
    f = tmp_path / "job" / "exit_code"
    f.write_text("0\n")
    os.utime(f, (time.time() - 100, time.time() - 100))
    st = _steward(tmp_path)
    assert st.payload_exit() == (False, None)
    f.write_text("2\n")                                               # this run's payload exits
    assert st.payload_exit() == (True, 2)


# ---- (f) checkpoint ----------------------------------------------------------------------------------------------------

def test_checkpoint_takes_only_the_fixed_signal_set(tmp_path):
    st = _steward(tmp_path)                                           # a parent with no children: nothing signalled
    for sig in ("USR1", "USR2", "TERM", "INT", "CONT", "STOP", "SIGUSR1", "usr2"):
        got = st.act("checkpoint", {"sig": sig})
        assert "refused" not in got and got["signalled"] == [], (sig, got)
        assert got["signal"] == sig.upper().removeprefix("SIG")
    for sig in ("KILL", "HUP", "9", "", None, 10):
        assert "refused" in st.act("checkpoint", {"sig": sig}), sig
    assert "refused" in st.act("checkpoint", {})                     # it names its signal
    block = _steward(tmp_path, payload=False)
    got = block.act("checkpoint", {"sig": "USR1"})
    assert "refused" in got and "no payload" in got["refused"], got   # a block has no payload of its own


def test_checkpoint_goes_to_the_payloads_processes_never_a_wrapper_the_job_script_or_itself():
    """`payload_targets` on a fake process tree. The job script (100) has two children: this steward (101, running
    its scancel, 150) and job.sh's `( eval … )` subshell (102)."""
    from hpc_bridge import counterpart

    def targets(tree, handling=()):
        return counterpart.payload_targets(100, signal.SIGUSR1, 101, tree, lambda pid, _s: pid in handling)

    job = {100: [101, 102], 101: [150], 102: [103]}                    # `cd …; python train.py`
    assert targets(job) == [103]                                       # the wrapper subshell: not signalled
    assert targets(job, handling={103}) == [103]
    assert targets(job, handling={102}) == [102, 103]                 # a trap in the payload's shell (or bash's
    #                                                                    SIGINT handler while it waits): it too
    workers = {100: [101, 102], 102: [103], 103: [104, 105]}          # a python main and its two workers
    assert targets(workers) == [103, 104, 105]                         # every one, whoever handles it
    assert targets(workers, handling={104}) == [103, 104, 105]
    exec_d = {100: [101, 120], 101: [150]}                            # a payload that replaced the subshell (exec)
    assert targets(exec_d) == [120]                                    # no children: it is the payload
    mpi = {100: [101, 102], 102: [110], 110: [111, 112]}              # mpirun and its ranks
    assert targets(mpi) == [110, 111, 112]
    for tree in (job, workers, exec_d, mpi):
        for handling in ((), {100, 101, 150}):
            got = targets(tree, handling)
            assert not {100, 101, 150} & set(got), got                # never the job script, itself or its own
    assert targets({100: [101]}) == [] and targets({}) == []           # no payload running: nobody


def _job_sh(tmp_path: Path, payload: str) -> tuple[Path, Path]:
    """A job script shaped as sched_jobs.job_script writes it: the payload in a subshell, its exit code written after."""
    import base64

    job = tmp_path / "job"
    job.mkdir(exist_ok=True)
    b64 = base64.b64encode(payload.encode()).decode()
    script = tmp_path / "job.sh"
    script.write_text("#!/bin/bash\n"
                      f'( eval "$(printf %s {b64} | base64 --decode)" )\n'
                      "__hpcb_rc=$?\n"
                      f'echo "$__hpcb_rc" > "{job}/exit_code"\n')
    return script, job


def _run_and_checkpoint(tmp_path: Path, payload: str, sig: str = "USR1") -> tuple[dict, str, Path]:
    script, job = _job_sh(tmp_path, payload)
    proc = subprocess.Popen([shutil.which("bash") or "/bin/bash", str(script)], stdout=subprocess.DEVNULL,
                            stderr=subprocess.DEVNULL)
    try:
        end = time.monotonic() + 15
        while not (job / "ready").exists():
            assert time.monotonic() < end, "the payload never started"
            time.sleep(0.05)
        st = _steward(tmp_path, parent=proc.pid)
        got = st.act("checkpoint", {"sig": sig})
        proc.wait(timeout=20)
        return got, (job / "exit_code").read_text().strip(), job
    finally:
        if proc.poll() is None:
            from hpc_bridge import counterpart

            for pid in counterpart.payload_targets(proc.pid, signal.SIGKILL, os.getpid(), counterpart.process_tree()):
                os.kill(pid, signal.SIGKILL)
            proc.kill()


# how a python payload that handles the signal says it is up: a file left to Python to close can swallow the sys.exit of a
# handler that runs as it is written (a `with` has to start a line of its own)
_READY = "\nwith open('ready','w') as f: f.write('y')\n"


@pytest.mark.skipif(shutil.which("bash") is None, reason="needs bash")
def test_checkpoint_reaches_a_payload_behind_job_shs_subshell_and_its_exit_is_its_own(tmp_path):
    """The review's probe: a payload that checkpoints on USR1, behind a command (`cd …; python …`), so job.sh's
    subshell stays its parent. Signalled, the subshell would die (job.sh records 158) and orphan the payload."""
    payload = (f"cd {tmp_path / 'job'}; {sys.executable} -c \"import signal,sys,time; "
               "signal.signal(signal.SIGUSR1, lambda *a: (open('checkpointed','w').write('y'), sys.exit(5))); "
               f"{_READY}time.sleep(20)\"")
    got, rc, job = _run_and_checkpoint(tmp_path, payload)
    assert (job / "checkpointed").exists(), (got, rc)
    assert rc == "5", (got, rc)                                        # the payload's own exit, not 158
    assert len(got["signalled"]) == 1, got


@pytest.mark.skipif(not sys.platform.startswith("linux"), reason="what a process handles is read from /proc (Linux)")
def test_checkpoint_goes_to_a_payload_shell_that_traps_it(tmp_path):
    """A payload whose own shell traps USR1 (it runs in job.sh's subshell): that shell gets the signal and its trap
    runs (and the command it waits on gets it too: every process of the payload's). The trap waits for that command to
    die of its own signal: ended by the trap, it could be gone before the steward reached it (CI, Linux)."""
    payload = (f"cd {tmp_path / 'job'}; trap 'echo y > checkpointed; wait $c; exit 7' USR1; "
               "sleep 30 & c=$!; echo y > ready; wait")
    got, rc, job = _run_and_checkpoint(tmp_path, payload)
    assert (job / "checkpointed").exists() and rc == "7", (got, rc)
    assert len(got["signalled"]) == 2, got                             # the payload's shell, and its sleep


# A python main that handles the signal (it notes it, ends its workers and exits 5) with two workers of its own
_MAIN = ("cd {job}; {py} -c \"import signal,subprocess,sys,time; "
         "ws=[subprocess.Popen(['sleep','30']) for _ in range(2)]; "
         "open('workers','w').write(' '.join(str(w.pid) for w in ws)); "
         "signal.signal(signal.SIG{sig}, lambda *a: (open('got','w').write('y'), time.sleep(1), "
         "[w.kill() for w in ws], sys.exit(5))); " + _READY + "time.sleep(30)\"")
# (its handler waits 1 s before it ends its workers: the steward signals in pid order, and a worker the main already
# ended is no longer there to be signalled — CI, Linux: the INT case lost its second worker that way)


@pytest.mark.skipif(not sys.platform.startswith("linux"), reason="what a process handles is read from /proc (Linux)")
@pytest.mark.parametrize("sig", ["INT", "TERM", "USR1"])
def test_checkpoint_reaches_a_python_main_and_its_workers_and_its_exit_is_its_own(tmp_path, sig):
    """Review round 2: INT stopped at the subshell (bash catches SIGINT while it waits), and a main with workers of
    its own was passed over. Every one of the payload's processes gets it; job.sh records the main's own exit (5)."""
    got, rc, job = _run_and_checkpoint(tmp_path, _MAIN.format(job=tmp_path / "job", py=sys.executable, sig=sig), sig)
    workers = {int(p) for p in (job / "workers").read_text().split()}
    assert (job / "got").exists() and rc == "5", (got, rc)
    assert workers <= set(got["signalled"]), (got, workers)


def _state(pid: int) -> str:
    with open(f"/proc/{pid}/stat") as fh:
        return fh.read().rsplit(")", 1)[1].split()[0]


@pytest.mark.skipif(not sys.platform.startswith("linux"), reason="a process's state is read from /proc (Linux)")
def test_checkpoint_stop_and_cont_reach_a_main_with_no_handler_and_its_workers(tmp_path):
    payload = (f"cd {tmp_path / 'job'}; {sys.executable} -c \"import os,subprocess,time; "
               "ws=[subprocess.Popen(['sleep','3']) for _ in range(2)]; "
               "open('pids','w').write(' '.join(str(p) for p in [os.getpid()] + [w.pid for w in ws])); "
               "open('ready','w').write('y'); [w.wait() for w in ws]\"")
    script, job = _job_sh(tmp_path, payload)
    proc = subprocess.Popen([shutil.which("bash") or "/bin/bash", str(script)])
    try:
        end = time.monotonic() + 15
        while not (job / "ready").exists():
            assert time.monotonic() < end, "the payload never started"
            time.sleep(0.05)
        pids = [int(p) for p in (job / "pids").read_text().split()]
        st = _steward(tmp_path, parent=proc.pid)
        got = st.act("checkpoint", {"sig": "STOP"})
        assert set(pids) <= set(got["signalled"]), (got, pids)
        time.sleep(0.3)
        assert [_state(p) for p in pids] == ["T"] * 3                  # the main and both workers stopped
        st.act("checkpoint", {"sig": "CONT"})
        proc.wait(timeout=20)
        assert (job / "exit_code").read_text().strip() == "0"           # it went on, and ended as it would have
    finally:
        if proc.poll() is None:
            from hpc_bridge import counterpart

            for pid in counterpart.payload_targets(proc.pid, signal.SIGKILL, os.getpid(), counterpart.process_tree()):
                os.kill(pid, signal.SIGKILL)
            proc.kill()


# ---- (g) end() ---------------------------------------------------------------------------------------------------------

def _stub(tmp_path: Path, name: str) -> Path:
    """A stub scheduler command on PATH: it writes its arguments, one per line, to <name>.args."""
    bin_ = tmp_path / "bin"
    bin_.mkdir(exist_ok=True)
    p = bin_ / name
    p.write_text(f'#!/bin/sh\nfor a in "$@"; do echo "$a"; done > "{tmp_path}/{name}.args"\n')
    p.chmod(0o755)
    return tmp_path / f"{name}.args"


@pytest.mark.parametrize(("env", "cmd", "own"), [
    (SLURM, "scancel", "4242"),
    (PBS, "qdel", "99.pbs01"),
    ({"SLURM_JOB_ID": "1005", "SLURM_ARRAY_JOB_ID": "1001", "SLURM_ARRAY_TASK_ID": "3"}, "scancel", "1001_3"),
    ({"PBS_JOBID": "77[3].pbs01", "PBS_ARRAY_ID": "77[].pbs01", "PBS_ARRAY_INDEX": "3"}, "qdel", "77[3].pbs01"),
])
def test_end_answers_first_then_cancels_its_own_job_only(tmp_path, monkeypatch, env, cmd, own):
    args = _stub(tmp_path, cmd)
    monkeypatch.setenv("PATH", f"{tmp_path / 'bin'}{os.pathsep}{os.environ['PATH']}")
    st = _steward(tmp_path, env)
    got = st.act("end", {})
    assert got["cancelling"] == own and got["command"] == cmd, got
    assert not args.exists()                                          # the answer first: nothing has run yet
    assert [s for s, _ in st.later_calls] == [0.2]                    # its cancel: 0.2 s after the answer
    assert st.act("status", {})["cancel"] == "pending"
    st.later_calls[0][1]()
    assert args.read_text().split("\n")[:-1] == [own]                 # its own id, and nothing else (never -u)
    assert st.end_command() == [cmd, own] and st.act("status", {})["cancel"] == "sent"
    again = st.act("end", {})                                         # a second end(): the same answer, no second run
    assert again["cancelling"] == own and len(st.later_calls) == 1, again
    assert st.act("status", {})["cancel"] == "sent"                   # and what was done stays said (review round 2)


def test_end_runs_the_stub_on_its_own_timer(tmp_path, monkeypatch):
    from hpc_bridge import counterpart

    args = _stub(tmp_path, "scancel")
    monkeypatch.setenv("PATH", f"{tmp_path / 'bin'}{os.pathsep}{os.environ['PATH']}")
    d = tmp_path / "job"
    d.mkdir()
    st = counterpart.Steward(mailbox=MAILBOX, record="job-0123456789ab", dir=str(d), walltime_s=600.0,
                             payload=True, env=SLURM, parent=NO_PARENT)
    t = time.monotonic()
    assert st.act("end", {})["cancelling"] == "4242"
    end = t + 10
    while not (args.exists() and args.read_text()):   # (there before its text is in it)
        assert time.monotonic() < end, "end() never ran its cancel"
        time.sleep(0.02)
    assert time.monotonic() - t >= 0.19 and args.read_text() == "4242\n"


def test_end_is_refused_with_no_job_or_once_the_job_ends_on_its_own(tmp_path):
    none = _steward(tmp_path, {})
    assert "refused" in none.act("end", {}) and none.later_calls == []
    exited = _steward(tmp_path)
    exited.claim_exit(0)
    got = exited.act("end", {})                 # a cancel now would turn its COMPLETED or FAILED into CANCELLED
    assert "refused" in got and exited.later_calls == [], got
    ending = _steward(tmp_path)
    ending.claim_ending("TERM", 1.0)
    assert "refused" in ending.act("end", {}) and ending.later_calls == []
    written = _steward(tmp_path)                 # its payload's exit_code is written, and not yet seen by its watch
    (tmp_path / "job" / "exit_code").write_text("0\n")
    assert "refused" in written.act("end", {}) and written.later_calls == []


def test_a_cancel_that_failed_is_not_its_own_so_the_sigterm_after_it_reads_as_what_it_is(tmp_path, monkeypatch):
    bin_ = tmp_path / "bin"
    bin_.mkdir()
    (bin_ / "scancel").write_text("#!/bin/sh\necho 'scancel: error: Kill job error on job id 4242' >&2\nexit 1\n")
    (bin_ / "scancel").chmod(0o755)
    monkeypatch.setenv("PATH", f"{bin_}{os.pathsep}{os.environ['PATH']}")
    st = _steward(tmp_path)
    assert "cancelling" in st.act("end", {})
    st.later_calls[0][1]()
    assert not st.by_end and st.act("status", {})["cancel"] == "failed"
    assert st.claim_ending("TERM", 1800003600.0) == "walltime"      # its walltime, not its own end()


def test_end_skips_its_cancel_when_the_payload_exits_between_its_answer_and_the_cancel(tmp_path, monkeypatch):
    """The review's probe: end() answers, the payload writes exit_code, then (0.2 s later) its cancel would run. A
    cancel then would turn the job's COMPLETED into CANCELLED: it is skipped, and status says so."""
    args = _stub(tmp_path, "scancel")
    monkeypatch.setenv("PATH", f"{tmp_path / 'bin'}{os.pathsep}{os.environ['PATH']}")
    st = _steward(tmp_path)
    assert st.act("end", {})["cancelling"] == "4242"
    (tmp_path / "job" / "exit_code").write_text("0\n")               # the payload ends on its own
    st.later_calls[0][1]()
    assert not args.exists()                                          # never run
    assert st.act("status", {})["cancel"] == "skipped" and not st.by_end
    assert st.claim_exit(0)                                           # its exit is still reported, as it would be
    (tmp_path / "job" / "exit_code").unlink()
    again = _steward(tmp_path)
    assert again.act("end", {})["cancelling"] == "4242"
    again.claim_ending("TERM", 1.0)                                   # someone else's SIGTERM came first
    again.later_calls[0][1]()
    assert not args.exists() and again.act("status", {})["cancel"] == "skipped"


# ---- (h) no dead-man switch; no shell ----------------------------------------------------------------------------------

def test_no_dead_man_switch_an_hour_without_a_call_and_it_is_still_up(tmp_path):
    clock = Clock()
    st = _steward(tmp_path, PBS, clock=clock)
    st.registered("agent-uuid-1")
    clock.t += 3600 + 1
    got = st.act("status", {})
    assert got["ending"] is None and got["rc"] is None and got["remaining_s"] < 0, got   # past its walltime: still up
    assert not hasattr(st, "tick") and st.reason is None and not st.exited


def test_every_swarm_action_is_refused_and_every_answer_is_json(tmp_path):
    st = _steward(tmp_path)
    for action, args in (("run", {"session": "a", "command": "echo x"}), ("poll", {"ticket": "1"}),
                         ("signal", {"sig": "TERM"}), ("reset", {}), ("renew", {}), ("nope", {})):
        got = st.act(action, args)
        assert "refused" in got and "no action" in got["refused"], (action, got)
    assert "refused" in st.act("status", ["not", "an", "object"])
    for action, args in (("status", {}), ("checkpoint", {"sig": "USR1"}), ("checkpoint", {"sig": "KILL"}),
                         ("end", {}), ("run", {})):
        got = st.act(action, args)
        assert isinstance(got, dict) and json.loads(json.dumps(got)) == got, (action, got)


def test_status_states_its_identity_clock_and_progress(tmp_path):
    clock = Clock()
    st = _steward(tmp_path, SLURM, clock=clock)
    st.registered("agent-uuid-1")
    st.started()
    got = st.act("status", {})
    assert {"agent", "record", "scheduler", "job", "task", "cancel_id", "host", "t", "uptime_s", "end_time",
            "remaining_s", "rc", "ending", "seq"} <= set(got), got
    assert (got["agent"], got["job"], got["cancel_id"], got["seq"], got["ending"]) == ("agent-uuid-1", "4242", "4242",
                                                                                       1, None)
    st.claim_exit(3)
    assert st.act("status", {})["rc"] == 3


def test_registered_writes_the_marker_job_sh_waits_on(tmp_path):
    clock = Clock()
    st = _steward(tmp_path, {"SLURM_JOB_ID": "1005", "SLURM_ARRAY_JOB_ID": "1001", "SLURM_ARRAY_TASK_ID": "7"},
                  clock=clock)
    st.registered("agent-uuid-1")
    assert json.loads((tmp_path / "job" / "steward.up.7").read_text()) == {"agent": "agent-uuid-1", "t": clock.t}
    plain = _steward(tmp_path, SLURM, clock=clock)
    plain.registered("agent-uuid-2")
    assert json.loads((tmp_path / "job" / "steward.up").read_text())["agent"] == "agent-uuid-2"


# ---- (i) the credential ------------------------------------------------------------------------------------------------

def test_the_credential_is_refused_when_loose_and_read_again_when_rewritten(tmp_path, monkeypatch):
    from hpc_bridge import counterpart

    monkeypatch.setenv("HOME", str(tmp_path))
    p = tmp_path / ".hpc-bridge" / "counterpart" / "credential"
    counterpart.write_secret(".hpc-bridge/counterpart/credential", "tok-1")
    p.chmod(0o644)
    headers: dict[str, str] = {}
    watch = counterpart.CredentialWatch(str(p), headers)
    assert headers == {}                                              # others could read it: refused, never sent
    counterpart.write_secret(".hpc-bridge/counterpart/credential", "tok-2")   # rewritten 0600
    assert watch.check() and headers == {"Authorization": "Bearer tok-2"}
    same = headers
    assert not watch.check()                                          # unchanged: nothing read again
    os.utime(p, (time.time() + 5, time.time() + 5))
    counterpart.write_secret(".hpc-bridge/counterpart/credential", "tok-3-longer")
    assert watch.check() and same is headers and headers["Authorization"] == "Bearer tok-3-longer"   # the SAME dict
    p.chmod(0o644)                                                    # loose again: refused, the last token kept
    os.utime(p, (time.time() + 10, time.time() + 10))
    assert not watch.check() and headers["Authorization"] == "Bearer tok-3-longer"


def test_the_credential_is_rewritten_whole_and_a_blank_or_missing_file_is_not_yet(tmp_path, monkeypatch, caplog):
    """Review round 2: every placement rewrote the credential in place (O_TRUNC), so a steward's 2 s look could find it
    empty and say "readable by others…: refused". It is now written beside and put in place; a blank or missing file
    (an earlier build's writer) is "not yet": the token held is kept, nothing alarming is logged."""
    from hpc_bridge import counterpart

    monkeypatch.setenv("HOME", str(tmp_path))
    p = tmp_path / ".hpc-bridge" / "counterpart" / "credential"
    counterpart.write_secret(".hpc-bridge/counterpart/credential", "tok-1")
    first = p.stat().st_ino
    counterpart.write_secret(".hpc-bridge/counterpart/credential", "tok-2")
    assert p.stat().st_ino != first and p.read_text() == "tok-2\n"   # a new file put in place, never truncated
    assert p.stat().st_mode & 0o777 == 0o600 and sorted(x.name for x in p.parent.iterdir()) == ["credential"]
    headers: dict[str, str] = {}
    watch = counterpart.CredentialWatch(str(p), headers)
    assert headers == {"Authorization": "Bearer tok-2"}
    caplog.set_level(logging.INFO, logger="hpc_bridge.steward")
    p.write_text("")                                                  # an earlier writer, between truncate and write
    assert not watch.check() and headers == {"Authorization": "Bearer tok-2"}
    p.unlink()                                                        # or a moment with no file at all
    assert not watch.check() and headers == {"Authorization": "Bearer tok-2"}
    assert "refused" not in caplog.text
    counterpart.write_secret(".hpc-bridge/counterpart/credential", "tok-3")
    assert watch.check() and headers == {"Authorization": "Bearer tok-3"}


def test_the_credential_path_is_the_facility_homes_or_the_named_file(monkeypatch, tmp_path):
    from hpc_bridge import counterpart

    monkeypatch.delenv("HPCB_COUNTERPART_CRED", raising=False)
    assert counterpart.credential_path() == os.path.join(counterpart.HOME, "credential")
    monkeypatch.setenv("HPCB_COUNTERPART_CRED", str(tmp_path / "c"))
    assert counterpart.credential_path() == str(tmp_path / "c")


def test_the_nodes_client_sends_the_watched_credential_until_it_is_refused(tmp_path):
    """The rewrite reaches the exchange through the watch alone (A7), and only once the exchange refuses what was sent:
    a request already under way, and a stream, go on with the one they began with. With none in the home it sends none
    (and never starts a login: there is nothing here that could)."""
    from hpc_bridge import counterpart

    path = tmp_path / "credential"
    path.touch(0o600)
    path.write_text("tok-1\n")
    watch = counterpart.CredentialWatch(str(path), {})
    ex = counterpart.connect({"exchange": counterpart.DEFAULT_EXCHANGE_URL}, watch)
    assert (ex.auth, ex.tls, ex.proxy) == ("Bearer tok-1", True, None)
    assert not ex.newer("Bearer tok-1")                               # refused, and nothing newer in the file
    path.write_text("tok-22\n")
    assert watch.check() and ex.auth == "Bearer tok-1"                 # read again, but not sent yet
    assert ex.newer("Bearer tok-1") and ex.auth == "Bearer tok-22"
    assert ex.newer("Bearer tok-1")                                   # another request's refusal of the old one, late
    path.write_text("tok-333\n")
    assert ex.newer("Bearer tok-22") and ex.auth == "Bearer tok-333"   # one the watch had not looked at yet
    path.write_text("tok-4444\n")
    ex.renew()                                                        # a run begins: what the watch holds
    assert ex.auth == "Bearer tok-333" and watch.check()
    ex.renew()
    assert ex.auth == "Bearer tok-4444"
    none = counterpart.connect({"exchange": "http://127.0.0.1:1"}, counterpart.CredentialWatch(str(tmp_path / "x"), {}))
    assert none.auth is None and not none.newer(None)


# ---- (j) the redaction, PDEATHSIG off Linux, no job --------------------------------------------------------------------

def test_the_redaction_never_makes_a_logging_call_raise():
    """Review round 2: a record whose message's str() raises made getMessage() fail, and the fallback str() raised out
    of the logging call. It is kept, with a fixed placeholder."""
    from hpc_bridge import counterpart

    class BadStr:
        def __str__(self) -> str:
            raise RuntimeError("no str")

    rec = logging.LogRecord("academy.x", logging.WARNING, __file__, 1, BadStr(), None, None, stack_info="frames")
    assert counterpart.Redact().filter(rec) is True
    assert rec.getMessage() == counterpart.UNLOGGABLE and rec.stack_info is None and rec.exc_info is None
    odd = logging.LogRecord("x", logging.INFO, __file__, 1, "%s %s", (1,), None)   # arguments that do not format
    assert counterpart.Redact().filter(odd) and odd.getMessage() == "%s %s"


def _agent(tmp_path: Path, monkeypatch, answers: list[bool]):
    """The steward's Academy agent, built with no runtime, its pushes taken by a stand-in: each answers the next of
    `answers` (True: sent), then True. Returns the agent, its Steward and the pushes (event, bound, when)."""
    from hpc_bridge import counterpart

    st = _steward(tmp_path)
    st.registered("agent-uuid-1")
    pushes: list[tuple[dict, float, float]] = []

    async def push(_agent, mailbox, ev, timeout=10.0):
        assert mailbox == MAILBOX
        pushes.append((ev, timeout, time.monotonic()))
        return answers.pop(0) if answers else True

    monkeypatch.setattr(counterpart, "push_event", push)
    agent = counterpart.steward_agent(st, counterpart.CredentialWatch(str(tmp_path / "none"), {}),
                                     counterpart.Slot())()
    return agent, st, pushes


async def test_started_and_exit_go_twice_with_one_seq_and_heartbeats_once(tmp_path, monkeypatch):
    """A read of the mailbox cut mid-stream loses at most one message: the events that matter go twice, the same
    event (one seq) TWICE_GAP_S apart; hpc-bridge drops a seq it has read."""
    from hpc_bridge import counterpart

    agent, st, pushes = _agent(tmp_path, monkeypatch, [])
    assert await agent._send(st.started, counterpart.RESEND_S, twice=True)
    assert [p[0]["seq"] for p in pushes] == [1, 1] and pushes[0][0] is pushes[1][0]   # the very same event
    assert pushes[1][2] - pushes[0][2] >= counterpart.TWICE_GAP_S
    await agent._beat()
    assert [(p[0]["kind"], p[0]["seq"]) for p in pushes[2:]] == [("heartbeat", 2)]   # once
    st.claim_exit(3)
    assert await agent._send(st.exit_event, counterpart.RESEND_S, twice=True)
    assert [(p[0]["kind"], p[0]["seq"]) for p in pushes[3:]] == [("exit", 3), ("exit", 3)]
    assert all(b <= counterpart.CALL_S for _, b, _t in pushes)
    await agent._beat()
    assert len(pushes) == 5                                             # none after its exit


@pytest.mark.parametrize("how", ["ending", "exit"])
async def test_an_end_that_comes_while_started_goes_is_reported_once(tmp_path, monkeypatch, how):
    """A signal, or the payload's exit, in the second between `started` and its copy: what claimed it sent the terminal
    event, and `report` found it claimed and sent another, one `seq` on (seen once a steward was up within a second)."""
    from hpc_bridge import counterpart

    agent, st, pushes = _agent(tmp_path, monkeypatch, [])
    over = asyncio.Event()
    agent.run = types.SimpleNamespace(over=over)
    monkeypatch.setattr(counterpart, "exit_within", lambda s: None)          # (never this process's end)
    monkeypatch.setattr(counterpart, "TWICE_GAP_S", 0.2)
    monkeypatch.setattr(counterpart, "EXIT_POLL_S", 0.01)
    loops = [asyncio.ensure_future(agent.report(over)), asyncio.ensure_future(agent.watch_exit(over))]
    try:
        while not pushes:
            await asyncio.sleep(0.01)
        if how == "exit":
            Path(st._exit_path).write_text("0\n")
        else:
            agent.signalled("TERM", time.time())
        await asyncio.wait_for(asyncio.gather(*loops), 10)
        await asyncio.gather(*agent._pending)
    finally:
        for t in loops:
            t.cancel()
    assert [(p[0]["kind"], p[0]["seq"]) for p in pushes] == [("started", 1)] * 2 + [(how, 2)] * 2


async def test_an_exit_never_waits_behind_a_heartbeat_in_flight(tmp_path, monkeypatch):
    """Review round 2: a heartbeat push held the send lock up to CALL_S, which could hold the exit past job.sh's 15 s
    wait. A heartbeat takes its seq under the lock and is pushed outside it; one that lands late is dropped by seq."""
    from hpc_bridge import counterpart

    agent, st, pushes = _agent(tmp_path, monkeypatch, [])
    stuck = asyncio.Event()

    async def push(_agent, mailbox, ev, timeout=10.0):
        pushes.append((ev, timeout, time.monotonic()))
        if ev["kind"] == "heartbeat":
            await stuck.wait()                                          # an exchange slow to take it
        return True

    monkeypatch.setattr(counterpart, "push_event", push)
    beat = asyncio.ensure_future(agent._beat())
    await asyncio.sleep(0.05)
    st.claim_exit(0)
    assert await asyncio.wait_for(agent._send(st.exit_event, counterpart.RESEND_S, twice=True), 5)
    assert not beat.done() and [(p[0]["kind"], p[0]["seq"]) for p in pushes] == [
        ("heartbeat", 1), ("exit", 2), ("exit", 2)]
    stuck.set()
    await beat


@pytest.mark.slow
async def test_the_copy_follows_only_a_sent_event_its_failure_changes_nothing_and_it_stays_in_the_window(
        tmp_path, monkeypatch):
    from hpc_bridge import counterpart

    agent, st, pushes = _agent(tmp_path, monkeypatch, [False, True, False])   # sent on the 2nd try; the copy fails
    assert await agent._send(st.started, counterpart.RESEND_S, twice=True)
    assert [p[0]["seq"] for p in pushes] == [1, 1, 1]                         # a try again, then the one copy
    (tmp_path / "b").mkdir()
    (tmp_path / "c").mkdir()
    agent2, st2, pushes2 = _agent(tmp_path / "b", monkeypatch, [False] * 50)   # never sent: no copy
    t = time.monotonic()
    assert not await agent2._send(st2.started, 2.5, twice=True)
    assert len(pushes2) >= 2 and time.monotonic() - t < 2.5 + 1.5
    agent3, st3, pushes3 = _agent(tmp_path / "c", monkeypatch, [False, False, True])
    assert await agent3._send(st3.started, 2.5, twice=True)                    # sent at the window's end
    assert pushes3[-1][1] == 1.0                                               # the copy: 1 s, not CALL_S


def test_why_says_an_exchange_error_by_its_type_status_and_path_only():
    from hpc_bridge import counterpart

    err = counterpart.ClientResponseError(502, "/mailbox/heartbeat")
    assert counterpart.why(err) == "ClientResponseError 502 /mailbox/heartbeat"
    assert counterpart.why(counterpart.ProxyError(407)) == "ProxyError 407"
    assert counterpart.why(ConnectionRefusedError("refused: tok-in-str")) == "ConnectionRefusedError"


# What both roles' logs go through, run as a role runs: the swarm's (no handler of its own: logging's last resort) and
# the steward's (basicConfig's handler). A credential is read, then every way a record can carry it is tried.
_LAST_LINE = r"""
import logging, sys
sys.path.insert(0, sys.argv[1])
import counterpart

class Leaky:
    def __repr__(self):
        return "RequestInfo(headers=<CIMultiDictProxy('Authorization': 'Bearer " + sys.argv[3] + "')>)"

assert counterpart.read_credential(sys.argv[2]) == sys.argv[3]
if sys.argv[4] in ("steward", "sampler"):   # the sampler logs to its own file beside job.sh (run_sampler)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s",
                        **({"filename": sys.argv[5]} if sys.argv[4] == "sampler" else {}))
counterpart.redact_logs()
log = logging.getLogger("academy.exchange.cloud.client")
log.warning("try failed (%r)", Leaky())                                        # an argument's repr
log.warning("the credential itself: " + sys.argv[3])                            # the message
log.warning("Authorization: Bearer some-other-value-0123")                       # any bearer token
try:
    raise RuntimeError("carrying " + sys.argv[3])
except RuntimeError:
    log.exception("in the traceback")                                           # exception text
log.warning("with a stack: %s", sys.argv[3], stack_info=True)                     # stack info
logging.getLogger("asyncio").error("a child logger, propagated: %s", sys.argv[3])

class BadStr:
    def __str__(self):
        raise RuntimeError("no str")

log.warning(BadStr())                                                           # it must not raise
if sys.argv[4] == "sampler":
    logging.shutdown()
    sys.stderr.write(open(sys.argv[5]).read())
print("done", file=sys.stderr)
"""


@pytest.mark.parametrize("role", ["swarm", "steward", "sampler"])
def test_no_log_line_of_either_role_holds_the_credential(tmp_path, role):
    value = "xchg-SECRET-value-0123456789abcdef"
    cred = tmp_path / "credential"
    cred.write_text(value + "\n")
    cred.chmod(0o600)
    script = tmp_path / "last_line.py"
    script.write_text(_LAST_LINE)
    proc = subprocess.run([sys.executable, "-I", str(script), str(SRC), str(cred), value, role,
                           str(tmp_path / "sampler.c2.log")],
                          capture_output=True, text=True, timeout=60, cwd=str(tmp_path))
    out = proc.stdout + proc.stderr
    assert proc.returncode == 0 and "done" in out, out
    assert value not in out and "some-other-value" not in out, out
    assert out.count("<redacted>") == 6 and "Traceback" in out and "Stack (most recent call last)" in out, out
    assert "<unloggable record>" in out and "--- Logging error ---" not in out, out


@pytest.mark.skipif(sys.platform.startswith("linux"), reason="off Linux only: on Linux it is the real thing")
def test_pdeathsig_fails_soft_off_linux():
    from hpc_bridge import counterpart

    before = signal.getsignal(signal.SIGUSR2)
    assert counterpart.die_with_parent() is False
    assert signal.getsignal(signal.SIGUSR2) == before                # nothing changed in this process


def test_the_shipped_steward_with_no_job_to_witness_exits_at_once_reading_nothing(tmp_path):
    home = tmp_path / "home"
    home.mkdir()
    env = {"HOME": str(home), "PATH": os.environ.get("PATH", "/usr/bin:/bin")}
    proc = subprocess.run([sys.executable, "-I", str(SRC / "counterpart.py"), "--role", "steward",
                           "--mailbox", MAILBOX, "--record", "job-0123456789ab", "--walltime-s", "600",
                           "--dir", str(tmp_path)], env=env, capture_output=True, text=True, timeout=60)
    assert proc.returncode == 0, (proc.stdout, proc.stderr)
    assert "no job to witness" in proc.stderr and "Traceback" not in proc.stderr, proc.stderr
    assert not any(home.iterdir()) and not (tmp_path / "steward.up").exists()


# ---- (k) the role and its arguments ------------------------------------------------------------------------------------

def test_steward_is_a_role_with_its_own_arguments():
    from hpc_bridge import counterpart

    assert list(counterpart.ROLES) == ["swarm", "steward", "sampler"]   # the sampler: tests/test_node_samplers_node.py
    argv = ["--role", "steward", "--mailbox", MAILBOX, "--record", "job-0123456789ab", "--payload",
            "--walltime-s", "300", "--t0", "1800000000.123456789", "--dir", "/x/jobs/job-0123456789ab"]
    role, rest = counterpart.role_of(argv)
    assert role == "steward" and counterpart.ROLES[role] is counterpart.run_steward
    assert counterpart.parse_steward_args(rest) == {
        "mailbox": MAILBOX, "record": "job-0123456789ab", "dir": "/x/jobs/job-0123456789ab", "walltime_s": 300.0,
        "payload": True, "t0": 1800000000.123456789, "hb_s": 30.0, "cred_wait_s": 0.0, "attach": False,
        "batch": None, "host_ok": False}
    block = counterpart.parse_steward_args(["--mailbox", MAILBOX, "--record", "blk-0123", "--walltime-s", "7200",
                                            "--dir", "/h/.hpc-bridge/counterpart/jobs/4242", "--hb-s", "10"])
    assert block["payload"] is False and block["t0"] is None and block["hb_s"] == 10.0
    assert block["cred_wait_s"] == 0.0   # read once, as before: only a facility block's steward waits for its credential
    waits = counterpart.parse_steward_args(["--mailbox", MAILBOX, "--record", "blk-0123", "--walltime-s", "300",
                                            "--cred-wait-s", "300", "--dir", "/h/.hpc-bridge/counterpart/jobs/4242"])
    assert waits["cred_wait_s"] == 300.0
    # a BSD date leaves %N as it is: the start still reads, to the second; nonsense reads as none
    assert counterpart.parse_steward_args([*rest, "--t0", "1800000000.N"])["t0"] == 1800000000.0
    assert counterpart.parse_steward_args([*rest, "--t0", "soon"])["t0"] is None
    for bad in (["--mailbox", "not-a-uuid"], ["--hb-s", "0"], ["--walltime-s", "-1"], ["--cred-wait-s", "-5"]):
        with pytest.raises(SystemExit):
            counterpart.parse_steward_args([*rest, *bad])
