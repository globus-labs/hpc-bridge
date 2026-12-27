"""The sampler role on the node: a sampler on every node of a multi-node job (#395; vault `Planned/Node telemetry.md`
§7). Written failing first: the role did not exist on main (bfab500a).

What is pinned here (the node's side; hpc-bridge's side and the local exchange are tests/test_node_samplers.py):
1. **It is a role of the node program**, `--role sampler`, its settings ids and paths only (`parse_sampler_args`).
2. **Its lifetime, as its node can tell** (`JobEnd`): the scheduler ends it with its job (its launcher's step); and,
   whatever the launcher does, it ends when the payload's exit code is written beside job.sh, when the steward reports
   its end (`steward.done`), when the steward has said nothing for LEAD_SILENT_S (`steward.state` unchanged, timed by
   this node's own clock), or once the job's walltime has passed. An earlier run's markers are not this run's.
3. **It idles, never goes early** (`idle`): on the node its job script runs on (the steward samples it), as a second
   sampler on one node (`take_node`), or when it cannot sample — until its job ends.
4. **Its samples are a steward's**, plus the steward it stands beside (`JobNode.sample_event`: `lead`), through the
   same loop as a swarm node's (`swarm_samples`); its one action is `status`.
5. (Linux) **It dies with its launcher's process** (PR_SET_PDEATHSIG), even while it idles.

Only the standard library and the node program are imported (and tests/test_telemetry_node.py's world), so the file
also runs in the fake node container (`--noconftest`), as the gate's Linux run does.
"""
from __future__ import annotations

import asyncio
import json
import os
import signal
import subprocess
import sys
import time
import uuid
from pathlib import Path

import pytest

from hpc_bridge import counterpart as cp
from tests.test_telemetry_node import JOB_PID, _world

LEAD = str(uuid.uuid4())
BOX = str(uuid.uuid4())
BODY = {"period_s": 60.0, "ncpu": 64, "mem_total_mb": 515_000.0, "job_cpu_used": 30.0, "job_cpus": 64,
        "job_mem_mb": 4096.0, "job_mem_limit_mb": None, "job_oom_kills": 0, "gpus": None, "unknown": [],
        "path": "/home/someone/secret", "cmdline": "python leak.py"}


class Clock:
    def __init__(self, t: float) -> None:
        self.t = t

    def __call__(self) -> float:
        return self.t


def _say(d: Path, name: str, text: str, ns: int) -> None:
    """A marker written whole beside job.sh (as job.sh and its steward write them), its mtime `ns`."""
    tmp = d / f"{name}.new"
    tmp.write_text(text)
    os.replace(tmp, d / name)
    os.utime(d / name, ns=(ns, ns))


def _state(d: Path, ns: int, agent: str = LEAD, task: str = "") -> None:
    _say(d, "steward.state" + (f".{task}" if task else ""), json.dumps({"agent": agent, "seq": ns}) + "\n", ns)


def _end(d: Path, task: str = "", t0: float = 1000.0, walltime_s: float = 3600.0):
    clock, mono = Clock(t0), Clock(0.0)
    return cp.JobEnd(str(d), task, t0=t0, walltime_s=walltime_s, clock=clock, mono=mono), clock, mono


# ---- 1. a role of the node program ----------------------------------------------------------------------------------

ARGS = ["--mailbox", BOX, "--record", "job-0123456789ab", "--dir", "/scratch/u/jobs/job-0123456789ab",
        "--lead", "x1000c0s0b0n0", "--walltime-s", "3600", "--t0", "1700000000.25"]


def test_the_sampler_is_a_role_of_this_build_and_takes_ids_and_paths_only():
    role, rest = cp.role_of(["--role", "sampler", *ARGS])
    assert role == "sampler" and cp.ROLES["sampler"] is cp.run_sampler
    kw = cp.parse_sampler_args(rest)
    assert kw == {"mailbox": BOX, "record": "job-0123456789ab", "dir": "/scratch/u/jobs/job-0123456789ab",
                  "lead": "x1000c0s0b0n0", "walltime_s": 3600.0, "t0": 1700000000.25, "task": "",
                  "whole_node": False}
    kw = cp.parse_sampler_args([*ARGS, "--task", "7", "--whole-node"])
    assert (kw["task"], kw["whole_node"]) == ("7", True)


@pytest.mark.parametrize("bad", [["--task", "../x"], ["--mailbox", "not-a-uuid"], ["--walltime-s", "0"]])
def test_a_sampler_refuses_settings_that_are_not_what_job_sh_passes(bad):
    argv = list(ARGS)
    if bad[0] in argv:
        argv[argv.index(bad[0]) + 1] = bad[1]
    else:
        argv += bad
    with pytest.raises(SystemExit):
        cp.parse_sampler_args(argv)


# ---- 2. its lifetime: what its node can tell of its job's end --------------------------------------------------------

def test_its_job_runs_while_its_steward_speaks_and_it_knows_whose_node_it_is(tmp_path):
    _state(tmp_path, 1)
    end, clock, mono = _end(tmp_path)
    assert end.why() is None and end.lead == LEAD
    for i in range(2, 40):                       # 38 heartbeats, 30 s apart: 19 minutes, never silent
        mono.t += 30.0
        clock.t += 30.0
        _state(tmp_path, i)
        assert end.why() is None, i
    assert end.ended is None


def test_its_job_ends_when_its_command_exits(tmp_path):
    _state(tmp_path, 1)
    end, *_ = _end(tmp_path)
    assert end.why() is None
    _say(tmp_path, "exit_code", "0\n", 5)
    assert end.why() == "its command exited"


def test_any_marker_there_at_its_start_ends_it_a_quick_payload_s_too(tmp_path):
    """job.sh removes an earlier run's exit code (and the steward's markers) before it launches the samplers, so any
    marker a sampler finds is this run's: a payload that ended before the sampler on another node had started (a
    launch and Python's start take a second) still ends it through the files (review round 1, C3, its probe)."""
    t0 = time.time()
    (tmp_path / "exit_code").write_text("0\n")          # the payload (`true`) exited at once
    (tmp_path / "steward.done").write_text(f"{t0}\n")   # and its steward reported it
    end = cp.JobEnd(str(tmp_path), "", t0=t0 - 1.0, walltime_s=3600.0)
    assert end.why() == "its command exited"
    (tmp_path / "exit_code").unlink()
    assert end.why() == "its steward reported its end"


def test_its_job_ends_when_its_steward_reports_its_end(tmp_path):
    _state(tmp_path, 1)
    end, *_ = _end(tmp_path)
    _say(tmp_path, "steward.done", "1700000000\n", 4)
    assert end.why() == "its steward reported its end"


def test_a_silent_steward_ends_it_after_lead_silent_s_by_its_own_clock(tmp_path):
    _state(tmp_path, 1)
    end, _clock, mono = _end(tmp_path)
    mono.t += cp.LEAD_SILENT_S - 1
    assert end.why() is None
    _state(tmp_path, 2)                          # it spoke: the count starts again
    assert end.why() is None
    mono.t += cp.LEAD_SILENT_S - 1
    assert end.why() is None
    mono.t += 1
    assert end.why() == f"its steward has said nothing for {int(cp.LEAD_SILENT_S)} s"
    assert cp.LEAD_SILENT_S == 300.0             # "a few minutes" (the user's direction, 2026-12-20)


def test_a_steward_that_never_speaks_ends_it_too(tmp_path):
    end, _clock, mono = _end(tmp_path)           # no steward.state: its steward never registered
    assert end.lead is None and end.why() is None
    mono.t += cp.LEAD_SILENT_S
    assert end.why() is not None and end.lead is None


def test_its_job_s_walltime_ends_it(tmp_path):
    _state(tmp_path, 1)
    end, clock, _mono = _end(tmp_path, t0=1000.0, walltime_s=600.0)
    clock.t = 1000.0 + 600.0 + cp.SAMPLER_SLACK_S - 1
    _state(tmp_path, 2)
    assert end.why() is None
    clock.t += 1
    assert end.why() == "its walltime has passed"


def test_an_array_task_reads_its_own_markers_only(tmp_path):
    _state(tmp_path, 1, task="3")
    end, *_ = _end(tmp_path, task="3")
    assert end.lead == LEAD
    _say(tmp_path, "exit_code.4", "0\n", 2)      # another task's
    _say(tmp_path, "steward.done", "0\n", 2)     # a job's with no task
    assert end.why() is None
    _say(tmp_path, "exit_code.3", "0\n", 3)
    assert end.why() == "its command exited"


def test_a_steward_state_it_cannot_read_names_no_steward(tmp_path):
    _say(tmp_path, "steward.state", "{not json", 1)
    end, *_ = _end(tmp_path)
    assert end.lead is None
    _state(tmp_path, 2, agent="not-a-uuid")
    assert end.why() is None and end.lead is None
    _state(tmp_path, 3)
    assert end.why() is None and end.lead == LEAD


# ---- 3. it idles, never goes early ----------------------------------------------------------------------------------

def test_an_idle_sampler_waits_until_its_job_ends_then_ends(tmp_path):
    _state(tmp_path, 1)
    end, _clock, mono = _end(tmp_path)
    looks: list[float] = []

    def sleep(s: float) -> None:
        looks.append(s)
        mono.t += s
        if len(looks) == 10:
            _say(tmp_path, "exit_code", "0\n", 7)

    assert cp.idle(end, "its job's steward samples this node", sleep=sleep) == 0
    assert len(looks) == 10 and set(looks) == {cp.SAMPLER_LOOK_S} and end.ended == "its command exited"


def test_one_sampler_a_node_a_second_one_there_idles(tmp_path):
    a = cp.take_node(str(tmp_path), "c1")
    assert isinstance(a, int) and a >= 0
    assert cp.take_node(str(tmp_path), "c1") is None      # a launcher that started two on one node (pbsdsh)
    b = cp.take_node(str(tmp_path), "c2")                 # another node's is its own
    t = cp.take_node(str(tmp_path), "c1", "5")            # and another array task's
    assert isinstance(b, int) and b >= 0 and isinstance(t, int) and t >= 0
    os.close(a)                                           # the first gone (its process ended): the next takes it
    c = cp.take_node(str(tmp_path), "c1")
    assert isinstance(c, int) and c >= 0
    for fd in (b, t, c):
        os.close(fd)
    assert cp.take_node(str(tmp_path / "missing"), "c1") == cp.NO_LOCK   # no lock to take: it samples


# ---- 4. its samples: a steward's, plus whose node it is ----------------------------------------------------------

def _node(**kw) -> cp.JobNode:
    env = {"SLURM_JOB_ID": "4242", "SLURM_ARRAY_JOB_ID": "4240", "SLURM_ARRAY_TASK_ID": "2"}
    n = cp.JobNode(mailbox=BOX, record="job-0123456789ab", dir=kw.pop("dir", "/scratch/u/jobs/job-0123456789ab"),
                   host="c2", lead=kw.pop("lead", LEAD),
                   env=kw.pop("env", env), **kw)
    n.id = str(uuid.uuid4())
    return n


def test_a_node_sampler_s_sample_is_a_steward_sample_naming_its_steward():
    n = _node()
    a, b = n.sample_event(BODY), n.sample_event(BODY)
    assert (a["seq"], b["seq"]) == (1, 2)
    assert {k: a[k] for k in ("v", "kind", "agent", "record", "scheduler", "job", "task", "host", "lead")} == {
        "v": 1, "kind": "sample", "agent": n.id, "record": "job-0123456789ab", "scheduler": "slurm", "job": "4240",
        "task": "2", "host": "c2", "lead": LEAD}
    assert "path" not in a and "cmdline" not in a                              # only the sample's own fields
    assert set(a) - {"v", "kind", "agent", "seq", "t", "record", "scheduler", "job", "task", "host",
                     "lead"} <= set(cp.SAMPLE_FIELDS)
    assert len(json.dumps(a)) < 2048
    assert n.parent == os.getpid() and n.whole_node is False                   # its own process's cgroup: its job's


def test_no_sample_before_it_is_registered_or_knows_its_steward_nor_once_its_job_ends():
    n = _node()
    n.id = ""
    assert n.sample_event(BODY) is None
    assert _node(lead=None).sample_event(BODY) is None
    n = _node()
    n.stopped = True
    assert n.sample_event(BODY) is None


def test_its_task_is_job_sh_s_where_the_launcher_passed_no_scheduler_variables():
    n = _node(env={"PBS_JOBID": "9000001.pbs-made-up"}, task="3", whole_node=True)
    ev = n.sample_event(BODY)
    assert (ev["scheduler"], ev["job"], ev["task"]) == ("pbs", "9000001.pbs-made-up", "3") and n.whole_node
    bare = _node(env={})                                                       # none at all: still samples
    assert bare.sample_event(BODY)["scheduler"] is None


def test_a_node_sampler_answers_status_and_nothing_else():
    n = _node()
    st = n.act("status", {})
    assert (st["host"], st["lead"], st["record"]) == ("c2", LEAD, "job-0123456789ab")
    for action in ("end", "checkpoint", "run", "signal"):
        assert "refused" in n.act(action, {}), action


def test_its_metrics_file_is_its_own_node_s_and_task_s_beside_its_steward_s():
    """A job over several nodes writes one file a node (`$HPCB_METRICS_DIR/$(uname -n).json`, its task's index in it):
    a sampler reads its own node's, never the one its job script's node was told."""
    own = "/scratch/u/jobs/job-0123456789ab/metrics"
    assert _node(env={"PBS_JOBID": "9000001.pbs-made-up"}).metrics_at == (own, "c2.json")
    assert _node().metrics_at == (own, "c2.2.json")                             # an array's task
    assert _node(env={}, task="7").metrics_at == (own, "c2.7.json")


async def test_its_samples_go_through_the_swarm_node_s_loop_with_its_steward_named(tmp_path, monkeypatch):
    monkeypatch.setattr(cp, "until_tick", lambda period, now=None: 0.02)
    s, *_ = _world(tmp_path)
    n = _node(whole_node=True, dir=str(tmp_path / "job"))
    n.parent, n.telemetry_s = JOB_PID, 60.0
    (tmp_path / "job" / "metrics").mkdir(parents=True)
    (tmp_path / "job" / "metrics" / "c2.2.json").write_text('{"step": 7}')       # its node's rank
    (tmp_path / "job" / "metrics" / "c1.2.json").write_text('{"step": 1}')       # the job script's node's
    cfg = tmp_path / "counterpart.json"
    cfg.write_text(json.dumps({"exchange": "https://exchange.example.invalid", "telemetry_s": 60.0}))
    pushed: list[dict] = []
    shutdown = asyncio.Event()

    async def push(ev: dict) -> bool:
        pushed.append(ev)
        return True

    task = asyncio.ensure_future(cp.swarm_samples(n, push, shutdown, sampler=s, path=str(cfg)))
    for _ in range(500):
        if len(pushed) >= 3:
            break
        await asyncio.sleep(0.02)
    n.stopped = True                                                           # its job ends: no sample after
    count = len(pushed)
    await asyncio.sleep(0.2)
    shutdown.set()
    await asyncio.wait_for(task, 5.0)
    assert count >= 3 and len(pushed) == count
    assert all(e["lead"] == LEAD and e["host"] == "c2" and e["period_s"] == 60.0 for e in pushed), pushed[0]
    assert pushed[0]["job_cpus"] == 5                                          # its job's cgroup, on its node
    assert all(e["custom"] == {"step": 7.0} and e["custom_age_s"] >= 0 for e in pushed), pushed[0]


# ---- 5. it dies with its launcher's process, even idle (Linux: PR_SET_PDEATHSIG) -----------------------------------

def _shipped(tmp_path: Path, telemetry_s: float | None = 60.0) -> Path:
    """The shipped file, its look every 0.2 s (its process is not this one), and a facility home under tmp_path (its
    HOME) whose counterpart.json names `telemetry_s` (None: telemetry off)."""
    text = Path(cp.__file__).read_text()
    old = "\nSAMPLER_LOOK_S = 5.0 "
    assert text.count(old) == 1
    p = tmp_path / "counterpart.py"
    p.write_text(text.replace(old, "\nSAMPLER_LOOK_S = 0.2 "))
    home = tmp_path / ".hpc-bridge" / "counterpart"
    home.mkdir(parents=True, exist_ok=True)
    (home / "counterpart.json").write_text(json.dumps({"exchange": "http://127.0.0.1:9",
                                                       **({"telemetry_s": telemetry_s} if telemetry_s else {})}))
    return p


def _alive(pid: int) -> bool:
    try:
        with open(f"/proc/{pid}/status") as fh:
            return "\nState:\tZ" not in fh.read()
    except OSError:
        return False


def test_on_its_steward_s_node_it_idles_and_ends_with_its_job_s_exit_code(tmp_path):
    """The shipped file, started as the launcher starts it on the job script's own node (`--lead` this node): it never
    registers or samples, idles, and ends within a look once job.sh writes the exit code."""
    job = tmp_path / "job"
    job.mkdir()
    argv = [sys.executable, "-I", str(_shipped(tmp_path)), "--role", "sampler", *ARGS]
    argv[argv.index("--dir") + 1] = str(job)
    argv[argv.index("--lead") + 1] = os.uname().nodename
    argv[argv.index("--t0") + 1] = f"{time.time():.3f}"
    proc = subprocess.Popen(argv, env={"HOME": str(tmp_path), "PATH": os.environ.get("PATH", "/usr/bin:/bin")},
                            stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    try:
        time.sleep(1.0)
        assert proc.poll() is None                                             # idle, never gone early
        (job / "exit_code").write_text("0\n")
        out, err = proc.communicate(timeout=10)
        assert proc.returncode == 0
        assert out == err == b""                                               # its own log only (review r1, P2)
        log = (job / f"sampler.{os.uname().nodename}.log").read_text()
        assert "idles" in log and "its command exited" in log and "Traceback" not in log, log
    finally:
        if proc.poll() is None:
            proc.kill()


@pytest.mark.parametrize("where", ["its steward's node", "a second sampler on a node", "another node"])
def test_with_telemetry_off_a_sampler_waits_unconnected_and_ends_with_its_job(tmp_path, where):
    """counterpart.json names no period: nothing to sample, and nothing to say until its job names a service on this
    node. The one on its steward's node and a node's second one idle as ever; the other waits. None loads Academy or
    looks for the exchange (nothing answers at the one named here), and each ends once its job's command has."""
    import fcntl

    job = tmp_path / "job"
    job.mkdir()
    _state(job, time.time_ns())
    argv = [sys.executable, "-I", str(_shipped(tmp_path, telemetry_s=None)), "--role", "sampler", *ARGS]
    argv[argv.index("--dir") + 1] = str(job)
    argv[argv.index("--t0") + 1] = f"{time.time():.3f}"
    if where == "its steward's node":
        argv[argv.index("--lead") + 1] = os.uname().nodename
    fd = proc = None
    if where == "a second sampler on a node":   # the first sampler on this node holds the node's lock
        fd = os.open(job / f"sampler.{os.uname().nodename}.lock", os.O_RDWR | os.O_CREAT, 0o600)
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    try:
        proc = subprocess.Popen(argv, env={"HOME": str(tmp_path), "PATH": os.environ.get("PATH", "/usr/bin:/bin")},
                                stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        time.sleep(1.0)
        assert proc.poll() is None                                             # waiting, whatever it waits for
        (job / "exit_code").write_text("0\n")
        out, err = proc.communicate(timeout=20)
        assert proc.returncode == 0 and out == err == b""
        log = (job / f"sampler.{os.uname().nodename}.log").read_text()
        assert ("telemetry is off" in log) == (where == "another node") == ("idles" not in log), log
        assert "its command exited" in log and "WARNING" not in log and "Traceback" not in log, log
    finally:
        if proc is not None and proc.poll() is None:
            proc.kill()
        if fd is not None:
            os.close(fd)


def test_its_own_errors_go_to_its_own_log_never_the_job_s_output(tmp_path):
    """Under pbsdsh a TM task's stdout and stderr are the user's .o and .e files: the sampler puts its own onto its
    log first thing (`own_output`), so even a settings error lands there (review round 1, P2)."""
    job = tmp_path / "job"
    job.mkdir()
    argv = [sys.executable, "-I", str(_shipped(tmp_path)), "--role", "sampler", *ARGS, "--bogus"]
    argv[argv.index("--dir") + 1] = str(job)
    p = subprocess.run(argv, env={"HOME": str(tmp_path), "PATH": os.environ.get("PATH", "/usr/bin:/bin")},
                       stdin=subprocess.DEVNULL, capture_output=True, timeout=20)
    assert p.returncode == 2 and p.stdout == p.stderr == b""
    assert "unrecognized arguments: --bogus" in (job / f"sampler.{os.uname().nodename}.log").read_text()


@pytest.mark.skipif(not sys.platform.startswith("linux"), reason="PR_SET_PDEATHSIG is Linux's")
def test_an_idle_sampler_dies_with_its_launcher_s_process(tmp_path):
    job = tmp_path / "job"
    job.mkdir()
    argv = [sys.executable, "-I", str(_shipped(tmp_path)), "--role", "sampler", *ARGS]
    argv[argv.index("--dir") + 1] = str(job)
    argv[argv.index("--lead") + 1] = os.uname().nodename                     # idle: nothing else would end it soon
    argv[argv.index("--t0") + 1] = f"{time.time():.3f}"
    launcher = subprocess.Popen(["sh", "-c", '"$@" & echo $!; wait', "sh", *argv], stdout=subprocess.PIPE,
                                stdin=subprocess.DEVNULL, stderr=subprocess.DEVNULL, text=True,
                                env={"HOME": str(tmp_path), "PATH": os.environ.get("PATH", "/usr/bin:/bin")})
    pid = int(launcher.stdout.readline())
    try:
        deadline = time.time() + 20
        while not (job / f"sampler.{os.uname().nodename}.log").exists() and time.time() < deadline:
            time.sleep(0.1)
        time.sleep(0.5)
        assert _alive(pid)
        launcher.send_signal(signal.SIGKILL)                                   # the launcher's process gone
        launcher.wait(timeout=10)
        deadline = time.time() + 5
        while _alive(pid) and time.time() < deadline:
            time.sleep(0.05)
        assert not _alive(pid), "the sampler outlived its launcher's process"
    finally:
        if _alive(pid):
            os.kill(pid, signal.SIGKILL)
