"""The telemetry role of the node program (vault `Planned/Node telemetry.md`; `Modules/counterpart.md`): the hermetic
tier. A prototype's tests.

The role rides the steward's own process: where counterpart.json names a period (`telemetry_s`), each steward pushes a
`sample` of its node and its job into its record's mailbox once a period. `counterpart.NodeSampler` is the whole of what
it reads; these drive it against a /proc and a cgroup tree written under tmp (v2, Slurm's job level, and v1), and an
nvidia-smi that is a callable handed in — no command is put on any PATH. What they pin:
(a) the period: absent, zero, negative, a bool or text → none; held within TELEMETRY_MIN_S (the rate limit) and
    TELEMETRY_MAX_S;
(b) the node: CPU use since the last look (primed at start), load, CPUs, memory used; shared for half a period (one
    monitor per node: a node's shared process reads the node once for every job it serves);
(c) the job's cgroup at Slurm's job level (every step under it), v2 and v1: CPU cores in use since its last look, its
    CPUs (cpuset, else its CPU quota), memory and its limit ("max" and v1's huge number are no limit), OOM kills; a path
    that climbs is refused; its CPU time unread beside numbers that were read → `cpu` unknown, never the shared
    cgroup's or the node's in its place;
(d) the GPUs: nvidia-smi's rows (N/A → none), at most GPUS_MAX; no nvidia-smi → none and NOT unknown; one that fails or
    runs past its bound → unknown, unless the node's PCI bus was read and holds no GPU, and not run again for
    GPU_BACKOFF_S; the GPUs are the job's only when its cgroup is this process's own (else `gpu` unknown);
(e) a sampler that fails says `unknown`, never raises; `sampled` is bounded by SAMPLE_S;
(f) the event: `Steward.sample_event` takes the next seq, carries the steward's identity and only the sample's fields,
    stays small, and is None once its terminal event is claimed;
(g) Linux only: the real /proc and cgroup are read;
(h) the telemetry default's readiness review: the node's own use (`NODE_WIDE`) goes only where the job's cgroup cannot
    be read (B2); one round serves every agent asking at once, the node read once, none lost (L4); a process's agents
    share its ticks; counterpart.json is read again when it changes, so an opt-out lands within a tick (B2);
(i) the numbers a job writes itself (HPCB_METRICS_FILE): which file is each job's own; a hostile, half-written or stale
    one; a filesystem that hangs — `custom` unknown, never the rest of the sample, a thread of the sampler's or a raise.

Only the standard library and the node program are imported, so the file also runs in the fake node container
(`--noconftest`), as the gate's Linux run does.
"""
from __future__ import annotations

import asyncio
import json
import os
import subprocess
import sys
import threading
import time
import uuid
from pathlib import Path

import pytest

from hpc_bridge import counterpart as cp

MAILBOX = str(uuid.uuid4())
SLURM = {"SLURM_JOB_ID": "4242"}
JOB_PID, ME = 4242, 777
V2_LINE = "0::/system.slice/slurmstepd.scope/job_4242/step_batch/user/task_0\n"


class Clock:
    def __init__(self, t: float = 1000.0) -> None:
        self.t = t

    def __call__(self) -> float:
        return self.t


def _w(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text)


def _stat(busy: float, idle: float, cpus: int = 4) -> str:
    # user nice system idle iowait irq softirq steal
    return (f"cpu  {busy} 0 0 {idle} 0 0 0 0 0 0\n" + "".join(f"cpu{i} 1 0 0 1 0 0 0 0 0 0\n" for i in range(cpus))
            + "intr 0\n")


class FakeSmi:
    """nvidia-smi as `subprocess.Popen` gives it (a callable handed in: nothing on any PATH). It answers `out` with
    `rc`; or fails to start (`raises`); or its output never comes (`stuck`: each `communicate` raises TimeoutExpired at
    its bound, as for a process in uninterruptible sleep, which a kill does not end — `poll()` says it still runs
    until `ended` is set); or (`forever`) `communicate` never returns at all, whatever its timeout — worse than any
    real Popen — until `release` is set."""

    calls: list[list[str]]

    def __init__(self, out: str = "", rc: int = 0, raises: BaseException | None = None, stuck: bool = False,
                 forever: bool = False) -> None:
        self.out, self.rc, self.raises, self.stuck, self.forever = out, rc, raises, stuck, forever
        self.calls, self.waits, self.killed = [], [], 0
        self.release, self.ended = threading.Event(), threading.Event()

    def __call__(self, argv, **kw):
        self.calls.append(list(argv))
        assert kw.get("stdin") == subprocess.DEVNULL and kw.get("stdout") == subprocess.PIPE
        if self.raises is not None:
            raise self.raises
        smi = self

        class Proc:
            returncode = None
            stdout = None

            def poll(self):
                return None if smi.stuck and not smi.ended.is_set() else smi.rc

            def communicate(self, timeout=None):
                smi.waits.append(timeout)
                assert timeout is not None and timeout <= cp.SAMPLE_CMD_S     # never a wait without a bound
                if smi.forever:
                    smi.release.wait()
                    raise OSError("released")
                if smi.stuck:
                    raise subprocess.TimeoutExpired(argv, timeout)
                self.returncode = smi.rc
                return smi.out, ""

            def kill(self):
                smi.killed += 1

        return Proc()


def _world(tmp: Path, *, me_line: str | None = None, job_line: str = V2_LINE, gpus: str | None = None,
           gpu_rc: int = 0, gpu_raises: BaseException | None = None, smi: FakeSmi | None = None,
           env: dict[str, str] | None = None):
    proc, cg = tmp / "proc", tmp / "cg"
    _w(proc / "stat", _stat(100, 900))
    _w(proc / "loadavg", "1.50 1.20 1.00 2/300 4242\n")
    _w(proc / "meminfo", "MemTotal:       16384000 kB\nMemFree:  100 kB\nMemAvailable:    8192000 kB\n")
    _w(proc / str(JOB_PID) / "cgroup", job_line)
    _w(proc / str(ME) / "cgroup", me_line if me_line is not None else "0::/user.slice/other\n")
    job = cg / "system.slice/slurmstepd.scope/job_4242"
    _w(job / "cpu.stat", "usage_usec 10000000\nuser_usec 9000000\n")
    _w(job / "memory.current", str(2 * 1024 ** 3))
    _w(job / "memory.max", str(8 * 1024 ** 3))
    _w(job / "memory.events", "low 0\nhigh 0\nmax 3\noom 1\noom_kill 1\n")
    _w(job / "cpuset.cpus.effective", "0-3,8\n")
    fake = smi or FakeSmi(gpus or "", gpu_rc, gpu_raises)
    clock = Clock()
    s = cp.NodeSampler(proc=str(proc), cgroup=str(cg), popen=fake,
                       which=lambda name: "/opt/fake/bin/nvidia-smi" if gpus is not None or gpu_rc or gpu_raises
                       or smi is not None else None, clock=clock, me=ME, env={} if env is None else env,
                       sys=str(tmp / "sys"),   # no GPU device: tests/test_telemetry_node_swarm.py writes some
                       xpu_paths=(str(tmp / "opt" / "*" / "bin" / "xpu-smi"),))   # nor xpu-smi past the PATH
    s.smi = fake
    return s, proc, job, clock, fake.calls


# ---- (a) the period ------------------------------------------------------------------------------------------------

@pytest.mark.parametrize(("value", "want"), [(None, None), (0, None), (-5, None), (True, None), ("60", None),
                                             (1, cp.TELEMETRY_MIN_S), (60, 60.0), (60.5, 60.5),
                                             (1e9, cp.TELEMETRY_MAX_S)])
def test_the_period_is_counterpart_json_s_held_within_the_rate_limit(value, want):
    cfg = {"exchange": "x"} if value is None else {"exchange": "x", cp.TELEMETRY_KEY: value}
    assert cp.telemetry_period(cfg) == want


# ---- (b) the node --------------------------------------------------------------------------------------------------

def test_the_node_s_cpu_use_is_since_the_last_look_and_its_memory_is_total_less_available(tmp_path):
    s, proc, *_ = _world(tmp_path)
    _w(proc / "stat", _stat(400, 1600))      # +300 busy of +1000: 30 %
    got = s.node(0)
    assert got == {"node_cpu_pct": 30.0, "load1": 1.5, "ncpu": 4, "mem_total_mb": 16000.0, "mem_used_mb": 8000.0}


def test_the_node_is_read_once_per_half_period_for_every_agent(tmp_path):
    s, proc, _, clock, _ = _world(tmp_path)
    _w(proc / "stat", _stat(400, 1600))
    first = s.node(30)
    _w(proc / "stat", _stat(900, 1700))       # read again, it would be 83 %
    clock.t += 10
    assert s.node(30) == first                 # within the half period: the same reading
    clock.t += 30
    assert s.node(30)["node_cpu_pct"] == pytest.approx(83.3, abs=0.1)


def test_a_node_with_no_proc_is_unknown_not_an_error(tmp_path):
    s = cp.NodeSampler(proc=str(tmp_path / "none"), cgroup=str(tmp_path / "none"), which=lambda _n: None, me=ME)
    got = s.sample(JOB_PID, 60)
    assert got["unknown"] == ["node", "cgroup"] and got["node_cpu_pct"] is None and got["gpus"] is None


# ---- (c) the job's cgroup ----------------------------------------------------------------------------------------

def test_the_job_s_cgroup_is_read_at_slurm_s_job_level(tmp_path):
    s, _, job, clock, _ = _world(tmp_path)
    assert s.job_cgroup(JOB_PID) == ("v2", {"": str(job)})
    first, read, cpu_read = s.job(JOB_PID)
    assert read and cpu_read and first["job_cpu_used"] is None   # its first look: no change to measure yet
    _w(job / "cpu.stat", "usage_usec 40000000\n")          # +30 s of CPU…
    clock.t += 10.0                                        # …in 10 s: 3 cores busy
    got, *_ = s.job(JOB_PID)
    assert got == {"job_cpu_used": 3.0, "job_cpus": 5, "job_mem_mb": 2048.0, "job_mem_limit_mb": 8192.0,
                   "job_oom_kills": 1}


def test_no_memory_limit_and_a_cpu_quota_in_place_of_a_cpuset(tmp_path):
    s, _, job, _, _ = _world(tmp_path)
    (job / "cpuset.cpus.effective").unlink()
    _w(job / "memory.max", "max\n")
    _w(job / "cpu.max", "400000 100000\n")
    got, *_ = s.job(JOB_PID)
    assert got["job_mem_limit_mb"] is None and got["job_cpus"] == 4


def test_cgroup_v1_is_read_too(tmp_path):
    lines = ("12:memory:/slurm/uid_1000/job_77/step_batch/task_0\n4:cpu,cpuacct:/slurm/uid_1000/job_77/step_batch\n"
             "7:cpuset:/slurm/uid_1000/job_77/step_batch\n1:name=systemd:/user.slice\n")
    s, _, _, clock, _ = _world(tmp_path, job_line=lines)
    cg = tmp_path / "cg"
    _w(cg / "memory/slurm/uid_1000/job_77/memory.usage_in_bytes", str(3 * 1024 ** 3))
    _w(cg / "memory/slurm/uid_1000/job_77/memory.limit_in_bytes", "9223372036854771712\n")   # no limit
    _w(cg / "memory/slurm/uid_1000/job_77/memory.oom_control", "oom_kill_disable 0\nunder_oom 0\noom_kill 2\n")
    _w(cg / "cpu,cpuacct/slurm/uid_1000/job_77/cpuacct.usage", str(5 * 10 ** 9))
    _w(cg / "cpuset/slurm/uid_1000/job_77/cpuset.cpus", "0-7\n")
    kind, dirs = s.job_cgroup(JOB_PID)
    assert kind == "v1" and dirs["memory"].endswith("memory/slurm/uid_1000/job_77")
    assert s.sample(JOB_PID, 60)["unknown"] == []          # its first look: no CPU use yet, and nothing unknown
    _w(cg / "cpu,cpuacct/slurm/uid_1000/job_77/cpuacct.usage", str(25 * 10 ** 9))
    clock.t += 10.0
    got, read, cpu_read = s.job(JOB_PID)
    assert read and cpu_read and got == {"job_cpu_used": 2.0, "job_cpus": 8, "job_mem_mb": 3072.0,
                                         "job_mem_limit_mb": None, "job_oom_kills": 2}


# a Slurm site on cgroup v1 that tracks memory, cpuset and freezer per job, its CPU accounting in the daemon's cgroup
V1_SHARED_CPU = (
    "18:freezer:/slurm/uid_1000/job_4242/step_batch\n"
    "17:devices:/slurm/uid_1000/job_4242/step_batch/task_0\n"
    "16:cpuset:/slurm/uid_1000/job_4242/step_batch\n"
    "15:cpu,cpuacct:/system.slice/slurmd.service\n"
    "14:blkio:/system.slice/slurmd.service\n"
    "13:pids:/system.slice/slurmd.service\n"
    "12:perf_event:/\n"
    "11:rdma:/\n"
    "10:hugetlb:/\n"
    "9:net_cls,net_prio:/\n"
    "3:memory:/slurm/uid_1000/job_4242/step_batch/task_0\n")


def _v1_shared_cpu(tmp_path, **kw):
    """A job of such a site: its own memory and cpuset, and the daemon's CPU time beside them, readable."""
    s, proc, _, clock, calls = _world(tmp_path, me_line=V1_SHARED_CPU, job_line=V1_SHARED_CPU, **kw)
    cg = tmp_path / "cg"
    _w(cg / "memory/slurm/uid_1000/job_4242/memory.usage_in_bytes", str(3 * 1024 ** 3))
    _w(cg / "memory/slurm/uid_1000/job_4242/memory.limit_in_bytes", str(4 * 1024 ** 3))
    _w(cg / "memory/slurm/uid_1000/job_4242/memory.oom_control", "oom_kill_disable 0\nunder_oom 0\noom_kill 0\n")
    _w(cg / "cpuset/slurm/uid_1000/job_4242/cpuset.cpus", "4-5\n")
    _w(cg / "cpu,cpuacct/system.slice/slurmd.service/cpuacct.usage", str(5 * 10 ** 9))
    return s, proc, cg, clock, calls


def test_on_v1_with_cpu_accounting_in_the_daemon_s_cgroup_the_job_s_cpu_is_unknown(tmp_path):
    """Seen on a real site: memory was sent, no CPU use, and nothing said. The daemon's CPU time is every job's on the
    node, and so is the node's: neither is sent as this job's."""
    s, proc, cg, clock, _ = _v1_shared_cpu(tmp_path)
    for _look in (1, 2):
        got = s.sample(JOB_PID, 60)
        assert got["unknown"] == ["cpu"] and got["job_cpu_used"] is None, got
        assert (got["job_mem_mb"], got["job_mem_limit_mb"], got["job_cpus"]) == (3072.0, 4096.0, 2)
        assert not set(cp.NODE_WIDE) & set(got), got
        clock.t += 60.0
        _w(cg / "cpu,cpuacct/system.slice/slurmd.service/cpuacct.usage", str(65 * 10 ** 9))
        _w(proc / "stat", _stat(400, 1600))


def test_a_job_s_cpu_time_that_cannot_be_read_is_unknown_on_v1_and_v2(tmp_path):
    line = ("12:memory:/slurm/uid_1000/job_77/step_batch\n4:cpu,cpuacct:/slurm/uid_1000/job_77/step_batch\n")
    s, *_ = _world(tmp_path / "v1", job_line=line)
    _w(tmp_path / "v1/cg/memory/slurm/uid_1000/job_77/memory.usage_in_bytes", "1048576\n")   # no cpuacct.usage
    assert s.sample(JOB_PID, 60)["unknown"] == ["cpu"]
    s, _, job, clock, _ = _world(tmp_path / "v2")
    assert s.sample(JOB_PID, 60)["unknown"] == []                          # read, with no earlier look: only not known yet
    clock.t += 60.0
    (job / "cpu.stat").unlink()
    got = s.sample(JOB_PID, 60)
    assert got["unknown"] == ["cpu"] and got["job_mem_mb"] == 2048.0 and not set(cp.NODE_WIDE) & set(got)


def test_a_job_level_cgroup_with_nothing_readable_is_cgroup_unknown_not_cpu(tmp_path):
    s, *_ = _world(tmp_path, job_line=V1_SHARED_CPU)                       # its paths named, no file of them there
    got = s.sample(JOB_PID, 60)
    assert got["unknown"] == ["cgroup"] and set(cp.NODE_WIDE) <= set(got)


@pytest.mark.parametrize("line", ["0::/system.slice/../../etc\n", "0::relative/path\n", "garbage\n", "",
                                  "0::/\n", "0::/system.slice/slurmd.service\n",
                                  "0::/user.slice/user-1000.slice/session-3.scope\n",
                                  "4:cpu,cpuacct:/\n12:memory:/user.slice\n"])
def test_a_cgroup_with_no_job_of_its_own_or_that_climbs_is_unknown(tmp_path, line):
    """Review round 1: a path with no job level (`/`, slurmd's service, a login session) is shared with other work:
    never read as the job's, its numbers and its GPUs unknown."""
    s, *_ = _world(tmp_path, job_line=line)
    assert s.job_cgroup(JOB_PID) is None
    assert "cgroup" in s.sample(JOB_PID, 60)["unknown"]


def test_on_v1_a_controller_with_no_job_level_is_left_out_and_pbs_s_job_level_is_read(tmp_path):
    lines = "12:memory:/slurm/uid_1000/job_77/step_batch\n4:cpu,cpuacct:/\n"
    s, *_ = _world(tmp_path, job_line=lines)
    kind, dirs = s.job_cgroup(JOB_PID)
    assert kind == "v1" and set(dirs) == {"memory"}                # cpuacct at `/`: shared, left out
    for line, want in (("0::/pbs_jobs.service/jobid/1234.pbs01/step\n", "/pbs_jobs.service/jobid/1234.pbs01"),
                       ("0::/pbspro/88[3].server-1\n", "/pbspro/88[3].server-1"),
                       ("0::/system.slice/1234.notpbs\n", None)):
        assert cp._job_level(line[3:].strip()) == want, line


def test_gpus_from_a_process_cgroup_with_no_job_of_its_own_are_unknown(tmp_path):
    """Both the steward and the job in `/` (no job-level cgroup): the same cgroup, but not one the job alone holds —
    the GPUs nvidia-smi lists are not shown as the job's."""
    s, _, _, _, calls = _world(tmp_path, me_line="0::/\n", job_line="0::/\n", gpus="0, GPU-a, 90, 1, 2\n")
    got = s.sample(JOB_PID, 60)
    assert got["gpus"] is None and "gpu" in got["unknown"] and calls == []


@pytest.mark.parametrize(("spec", "want"), [("0-3,8,10-11", 7), ("5", 1), ("", None), ("a-b", None), (None, None)])
def test_cpus_in_a_cpuset_list(spec, want):
    assert cp.cpus_in(spec) == want


# ---- (d) the GPUs ------------------------------------------------------------------------------------------------

def test_nvidia_smi_s_rows_are_the_job_s_gpus_where_its_cgroup_is_this_process_s(tmp_path):
    s, _, _, clock, calls = _world(tmp_path, me_line=V2_LINE, env={"CUDA_VISIBLE_DEVICES": "0,1"},
                                   gpus="0, GPU-a, 37, 1024, 40960\n1, GPU-b, [N/A], 10, 40960\n")
    got = s.sample(JOB_PID, 60)
    assert got["gpus"] == [{"util": 37.0, "mem": 1024.0, "total": 40960.0},
                           {"util": None, "mem": 10.0, "total": 40960.0}]
    assert "gpu" not in got["unknown"]
    assert calls[0][1:] == ["--query-gpu=index,uuid,utilization.gpu,memory.used,memory.total",
                            "--format=csv,noheader,nounits"]
    clock.t += 10
    s.sample(JOB_PID, 60)
    assert len(calls) == 1                                  # within the half period: run once


def test_another_job_s_view_of_the_gpus_is_not_this_job_s(tmp_path):
    s, _, _, _, calls = _world(tmp_path, gpus="0, GPU-a, 90, 1, 2\n")   # this process: another cgroup (a node's shared process)
    got = s.sample(JOB_PID, 60)
    assert got["gpus"] is None and "gpu" in got["unknown"] and calls == []


def test_no_nvidia_smi_is_no_gpu_and_nothing_unknown(tmp_path):
    s, *_ = _world(tmp_path, me_line=V2_LINE)
    got = s.sample(JOB_PID, 60)
    assert got["gpus"] is None and got["unknown"] == []


@pytest.mark.parametrize("how", ["exit", "stuck", "oserror"])
def test_an_nvidia_smi_that_fails_is_unknown_and_not_run_again_for_a_while(tmp_path, how):
    smi = {"exit": FakeSmi(rc=9), "stuck": FakeSmi(stuck=True), "oserror": FakeSmi(raises=OSError("no device"))}[how]
    s, _, _, clock, calls = _world(tmp_path, me_line=V2_LINE, smi=smi)
    assert "gpu" in s.sample(JOB_PID, 60)["unknown"]
    clock.t += cp.GPU_BACKOFF_S - 1
    assert "gpu" in s.sample(JOB_PID, 60)["unknown"] and len(calls) == 1     # backed off: not run again
    clock.t += 31                                            # past the back-off, and past the half period's reading
    s.sample(JOB_PID, 60)
    if how == "stuck":   # its output never came: killed, one bounded wait more — and, still there, none other starts
        assert len(calls) == 1 and smi.killed == 1 and smi.waits == [cp.SAMPLE_CMD_S, 1.0]
    else:
        assert len(calls) == 2


CPU_BUS = {"0000:00:00.0": ("0x8086", "0x060000"),      # Intel's, and no GPU: a host bridge
           "0000:03:00.0": ("0x102b", "0x030000"),      # the BMC's Matrox display
           "0000:17:00.0": ("0x15b3", "0x020700")}      # a network card


def _pci(tmp: Path, devices: dict[str, tuple[str, str]]) -> None:
    """A /sys whose PCI bus holds `devices` (address → vendor, class), as the kernel writes them."""
    (tmp / "sys/bus/pci/devices").mkdir(parents=True, exist_ok=True)
    for name, (vendor, cls) in devices.items():
        _w(tmp / "sys/bus/pci/devices" / name / "vendor", vendor + "\n")
        _w(tmp / "sys/bus/pci/devices" / name / "class", cls + "\n")


def _smi(how: str) -> FakeSmi:
    return {"exit": FakeSmi(rc=9), "stuck": FakeSmi(stuck=True), "oserror": FakeSmi(raises=OSError("no driver"))}[how]


@pytest.mark.parametrize("whole", [True, False], ids=["whole-node", "slice"])
@pytest.mark.parametrize("how", ["exit", "stuck", "oserror"])
def test_a_failing_nvidia_smi_on_a_node_whose_bus_holds_no_gpu_is_no_gpu(tmp_path, how, whole):
    """A shared OS image: nvidia-smi on a CPU-only node, with no driver and no GPU, and a BMC's display on its bus and
    in DRM. No GPU, nothing unknown — in the back-off too — and the back-off and the one-at-a-time rule stay."""
    s, _, _, clock, calls = _world(tmp_path, me_line=V2_LINE, smi=_smi(how))
    _pci(tmp_path, CPU_BUS)
    _w(tmp_path / "sys/class/drm/card0/device/vendor", "0x102b\n")
    for _look in (1, 2):
        got = s.sample(JOB_PID, 60, whole)
        assert got["gpus"] is None and got["unknown"] == [], got
        clock.t += cp.GPU_BACKOFF_S - 1
    assert len(calls) == 1
    clock.t += 31
    assert s.sample(JOB_PID, 60, whole)["unknown"] == []
    assert len(calls) == (1 if how == "stuck" else 2)


def test_a_probe_still_running_on_a_node_whose_bus_holds_no_gpu_is_no_gpu(tmp_path):
    s, *_ = _world(tmp_path, me_line=V2_LINE, smi=FakeSmi())
    _pci(tmp_path, CPU_BUS)
    with s._gpu_lock:                                        # another sample's nvidia-smi, not back yet
        assert s.gpus(30.0) == (None, False)


def test_another_job_s_gpus_on_a_node_whose_bus_holds_none_are_not_unknown(tmp_path):
    s, _, _, _, calls = _world(tmp_path, smi=FakeSmi(rc=9))   # this process: another cgroup
    _pci(tmp_path, CPU_BUS)
    got = s.sample(JOB_PID, 60)
    assert got["gpus"] is None and got["unknown"] == [] and calls == []


GPU_BUSES = {"nvidia-3d": {**CPU_BUS, "0000:65:00.0": ("0x10de", "0x030200")},
             "amd-accelerator": {**CPU_BUS, "0000:65:00.0": ("0x1002", "0x120000")},
             "intel-display": {**CPU_BUS, "0000:00:02.0": ("0x8086", "0x030000")},   # integrated, maybe: doubt
             "nvswitch-alone": {**CPU_BUS, "0000:65:00.0": ("0x10de", "0x068000")},   # its GPUs have left the bus
             "empty": {},
             "one-unreadable": {**CPU_BUS, "0000:65:00.0": ("", "")},
             "no-class": {"0000:03:00.0": ("0x102b", "what")}}


@pytest.mark.parametrize("bus", list(GPU_BUSES))
def test_a_failing_nvidia_smi_stays_unknown_where_the_bus_holds_a_gpu_or_cannot_tell(tmp_path, bus):
    """No DRM card in any of them: a headless NVIDIA node often has none, so DRM never says there is no GPU."""
    for at, me_line, whole in (("whole", V2_LINE, True), ("slice", V2_LINE, False), ("other-job", None, False)):
        s, *_ = _world(tmp_path / at, me_line=me_line, smi=FakeSmi(rc=9))
        _pci(tmp_path / at, GPU_BUSES[bus])
        assert s.sample(JOB_PID, 60, whole)["unknown"] == ["gpu"], at


def test_a_bus_past_its_cap_is_unknown_and_the_bus_is_read_once(tmp_path, monkeypatch):
    monkeypatch.setattr(cp, "PCI_DEVICES_MAX", len(CPU_BUS) - 1)
    s, *_ = _world(tmp_path, me_line=V2_LINE, smi=FakeSmi(rc=9))
    _pci(tmp_path, CPU_BUS)
    assert s.sample(JOB_PID, 60)["unknown"] == ["gpu"]
    monkeypatch.setattr(cp, "PCI_DEVICES_MAX", len(CPU_BUS))
    s, _, _, clock, _ = _world(tmp_path / "b", me_line=V2_LINE, smi=FakeSmi(rc=9))
    _pci(tmp_path / "b", CPU_BUS)
    assert s.sample(JOB_PID, 60)["unknown"] == []
    _pci(tmp_path / "b", GPU_BUSES["nvidia-3d"])
    clock.t += 60
    assert s.sample(JOB_PID, 60)["unknown"] == []            # a device does not come under a job: never read again


def test_nvidia_smi_s_rows_are_believed_over_the_bus_and_its_later_failure_is_unknown(tmp_path):
    """Some GPUs are not on PCI: what nvidia-smi lists is there, whatever the bus says — then, and once it fails."""
    smi = FakeSmi("0, GPU-a, 37, 1024, 40960\n")
    s, _, _, clock, _ = _world(tmp_path, me_line=V2_LINE, smi=smi)
    _pci(tmp_path, CPU_BUS)
    got = s.sample(JOB_PID, 60, True)
    assert [g["util"] for g in got["gpus"]] == [37.0] and got["unknown"] == []
    smi.rc = 9
    clock.t += 60
    assert s.sample(JOB_PID, 60, True)["unknown"] == ["gpu"]


def test_with_no_nvidia_smi_the_bus_is_not_asked_and_an_unread_gpu_stays_unknown(tmp_path):
    """Intel's compute GPUs with no nvidia-smi and no xpu-smi: DRM's word, as before."""
    s, *_ = _world(tmp_path, me_line=V2_LINE)
    _pci(tmp_path, {**CPU_BUS, "0000:18:00.0": ("0x8086", "0x038000")})
    _w(tmp_path / "sys/class/drm/card0/device/vendor", "0x8086\n")
    assert s.sample(JOB_PID, 60, True)["unknown"] == ["gpu"] and s.sample(JOB_PID, 60)["unknown"] == ["gpu"]


def test_while_an_abandoned_nvidia_smi_lives_no_other_starts_however_many_back_offs_pass(tmp_path):
    """Review round 2, F1: a wedged GPU leaves nvidia-smi in uninterruptible sleep — a kill does nothing. One was
    started a new one every back-off, each kept open with its pipe (12 an hour, the fds gone in days). Now: after
    many back-offs, exactly ONE was launched; once it has ended, the next back-off runs one again."""
    smi = FakeSmi(stuck=True)
    s, _, _, clock, calls = _world(tmp_path, me_line=V2_LINE, smi=smi)
    for _ in range(12):                                      # an hour of back-offs
        assert "gpu" in s.sample(JOB_PID, 60)["unknown"]
        clock.t += cp.GPU_BACKOFF_S + 31
    assert len(calls) == 1 and smi.killed == 1
    smi.ended.set()                                          # it finally ended
    smi.stuck = False
    s.sample(JOB_PID, 60)
    assert len(calls) == 2


@pytest.mark.skipif(sys.platform == "win32", reason="a POSIX child")
def test_a_real_child_that_a_kill_does_not_end_is_launched_once(tmp_path, monkeypatch):
    """F1 with a REAL child process (this interpreter, sleeping) whose kill is made to do nothing, as for a process
    in uninterruptible sleep: after several back-offs, one child only."""
    monkeypatch.setattr(cp, "SAMPLE_CMD_S", 0.2)
    pids: list[int] = []

    class Unkillable(subprocess.Popen):
        def kill(self):   # the signal is pending; the process does not die
            pass

    def popen(argv, **kw):
        p = Unkillable([sys.executable, "-c", "import time; time.sleep(30)"], **kw)
        pids.append(p.pid)
        return p

    s, _, _, clock, _ = _world(tmp_path, me_line=V2_LINE, smi=FakeSmi())
    s.popen = popen
    try:
        for _ in range(4):
            assert s.gpus(30.0) == (None, True)
            clock.t += cp.GPU_BACKOFF_S + 31
        assert len(pids) == 1
    finally:
        for pid in pids:
            try:
                os.kill(pid, 9)
                os.waitpid(pid, 0)
            except OSError:
                pass


def _no_sample_threads(s: float = 5.0) -> None:
    """Every sample thread an earlier test left has finished (they hold the process's SAMPLE_THREADS slots)."""
    end = time.monotonic() + s
    while any(t.name == "hpcb-sample" and t.is_alive() for t in threading.enumerate()):
        assert time.monotonic() < end, "a sample thread of an earlier test is still running"
        time.sleep(0.05)


async def test_a_sample_stuck_for_good_never_takes_the_steward_s_calls_with_it(tmp_path, monkeypatch):
    """Review round 2, F2: `sample()` itself blocks for good, call after call. A sample on the event loop's default
    executor would take its workers one by one, and the steward's calls (`serve`: status, end) wait behind them; on
    threads of their own, the default executor stays free — here a small one, two workers."""
    import concurrent.futures

    _no_sample_threads()
    s, *_ = _world(tmp_path)
    monkeypatch.setattr(cp, "SAMPLE_S", 0.2)
    hold = threading.Event()
    stuck: list[int] = []
    monkeypatch.setattr(s, "sample", lambda *_a: stuck.append(1) or hold.wait() or {})
    loop = asyncio.get_running_loop()
    loop.set_default_executor(concurrent.futures.ThreadPoolExecutor(max_workers=2))
    st = _steward(tmp_path)
    st.later = lambda _s, _f: None
    try:
        for _ in range(4):
            assert (await cp.sampled(s, st, 60.0))["unknown"] == ["sample"]
        assert len(stuck) >= 2                                            # two stuck for good, at least
        assert (await asyncio.wait_for(cp.serve(st, "status", {}), 2.0))["job"] == "4242"
        assert (await asyncio.wait_for(cp.serve(st, "end", {}), 2.0))["cancelling"] == "4242"
        assert await asyncio.wait_for(loop.run_in_executor(None, lambda: "free"), 2.0) == "free"   # (a push's
        #   name lookup runs there too: hermetic, no resolver asked)
    finally:
        hold.set()
        _no_sample_threads()


async def test_with_every_sample_thread_stuck_the_next_sample_is_unknown_at_once(tmp_path, monkeypatch):
    """Review round 2, F3: SAMPLE_THREADS samples stuck for good — the next starts no thread and says `unknown`
    at once."""
    _no_sample_threads()
    s, *_ = _world(tmp_path)
    monkeypatch.setattr(cp, "SAMPLE_S", 0.2)
    hold = threading.Event()
    started: list[int] = []
    monkeypatch.setattr(s, "sample", lambda *_a: started.append(1) or hold.wait() or {})
    st = _steward(tmp_path)
    try:
        for _ in range(cp.SAMPLE_THREADS):
            assert (await cp.sampled(s, st, 60.0))["unknown"] == ["sample"]   # each past its bound
        t0 = time.monotonic()
        assert await cp.sampled(s, st, 60.0) == {"period_s": 60.0, "unknown": ["sample"]}
        assert time.monotonic() - t0 < 0.1 and len(started) == cp.SAMPLE_THREADS   # no thread more, no wait
    finally:
        hold.set()
        _no_sample_threads()


async def test_an_nvidia_smi_that_never_returns_holds_up_nothing_else(tmp_path, monkeypatch):
    """A wedged GPU: nvidia-smi never returns, past every bound (the stub's `forever`: worse than a real Popen). The
    one thread running it is lost; every later sample says `gpu` unknown at once instead of queueing behind it; no
    more sample threads than SAMPLE_THREADS are ever running; and the event loop's default executor — the steward's
    calls (`serve`: status, end) and its exchange client's name lookups — stays free, even a small one."""
    _no_sample_threads()
    smi = FakeSmi(forever=True)
    s, _, _, clock, calls = _world(tmp_path, me_line=V2_LINE, smi=smi)
    monkeypatch.setattr(cp, "SAMPLE_S", 1.0)   # the stuck one costs it once; the rest finish in ms (margin under load)
    loop = asyncio.get_running_loop()
    import concurrent.futures

    loop.set_default_executor(concurrent.futures.ThreadPoolExecutor(max_workers=2))
    st = _steward(tmp_path)
    try:
        got = [await cp.sampled(s, st, 60.0)]
        for i in range(8):
            clock.t += 60.0 * (i + 1)                        # a period later each time: past the half-period reading
            got.append(await cp.sampled(s, st, 60.0))
        assert got[0] == {"period_s": 60.0, "unknown": ["sample"]}      # the stuck one: past its bound
        assert all("gpu" in g["unknown"] and "sample" not in g["unknown"] for g in got[1:]), got[1:]
        assert len(calls) == 1                                          # never a second nvidia-smi behind it
        # never more threads sampling than SAMPLE_THREADS: those holding a slot (one that gave its slot back is only
        # returning — counting live threads caught one finishing, seen once on CI under load)
        assert cp.rounds_of(s).serving() <= cp.SAMPLE_THREADS
        t0 = time.monotonic()
        assert (await asyncio.wait_for(cp.serve(st, "status", {}), 2.0))["job"] == "4242"   # status() answers
        st.later = lambda _s, _f: None
        assert (await asyncio.wait_for(cp.serve(st, "end", {}), 2.0))["cancelling"] == "4242"   # end() answers
        assert await asyncio.wait_for(loop.run_in_executor(None, lambda: "free"), 2.0) == "free"   # still free
        assert time.monotonic() - t0 < 2.0
    finally:
        smi.release.set()
        _no_sample_threads()


def test_at_most_gpus_max_gpus(tmp_path):
    s, *_ = _world(tmp_path, me_line=V2_LINE, gpus="".join(f"{i}, GPU-{i}, 1, 2, 3\n" for i in range(40)),
                   env={"CUDA_VISIBLE_DEVICES": ",".join(str(i) for i in range(40))})
    assert len(s.sample(JOB_PID, 60)["gpus"]) == cp.GPUS_MAX


# ---- (e) never raises, always bounded --------------------------------------------------------------------------------

def test_a_reader_that_raises_is_unknown_never_the_steward_s_end(tmp_path, monkeypatch):
    s, *_ = _world(tmp_path, me_line=V2_LINE, gpus="0, GPU-a, 1, 1, 1\n")

    def boom(*_a, **_k):
        raise RuntimeError("a reader broke")

    for name in ("node", "job", "job_cgroup"):
        monkeypatch.setattr(s, name, boom)
    got = s.sample(JOB_PID, 60)
    assert set(got["unknown"]) == {"node", "cgroup", "gpu"}


async def test_a_sample_past_its_bound_says_unknown(tmp_path, monkeypatch):
    _no_sample_threads()
    s, *_ = _world(tmp_path)
    monkeypatch.setattr(cp, "SAMPLE_S", 0.2)
    hold = threading.Event()
    monkeypatch.setattr(s, "sample", lambda *_a: hold.wait(5) or {})
    st = _steward(tmp_path)
    t0 = time.monotonic()
    try:
        got = await cp.sampled(s, st, 60.0)
        assert got == {"period_s": 60.0, "unknown": ["sample"]} and time.monotonic() - t0 < 1.5
    finally:
        hold.set()
        _no_sample_threads()


# ---- (f) the event -------------------------------------------------------------------------------------------------

def _steward(tmp_path: Path) -> cp.Steward:
    d = tmp_path / "job"
    d.mkdir(exist_ok=True)
    return cp.Steward(mailbox=MAILBOX, record="job-0123456789ab", dir=str(d), walltime_s=600.0, payload=True,
                      env=SLURM, host="node7", parent=JOB_PID, clock=Clock(), later=lambda _s, _f: None)


def test_a_sample_takes_the_next_seq_and_carries_only_its_fields(tmp_path):
    st = _steward(tmp_path)
    st.id = str(uuid.uuid4())
    st.started()
    body = {"period_s": 60.0, "node_cpu_pct": 12.5, "kind": "exit", "agent": "someone", "seq": 99, "rc": 3,
            "gpus": [{"util": 1.0, "mem": 2.0, "total": 3.0}] * cp.GPUS_MAX, "unknown": ["gpu"]}
    ev = st.sample_event(body)
    assert ev is not None and ev["kind"] == "sample" and ev["seq"] == 2 and ev["agent"] == st.id
    assert (ev["record"], ev["scheduler"], ev["job"], ev["host"]) == ("job-0123456789ab", "slurm", "4242", "node7")
    assert "rc" not in ev and ev["node_cpu_pct"] == 12.5
    assert len(json.dumps(ev)) < 2048                       # small: a heartbeat's size plus its numbers
    assert st.heartbeat()["seq"] == 3                        # one seq for every event, never reused


def test_no_sample_once_its_terminal_event_is_claimed(tmp_path):
    st = _steward(tmp_path)
    assert st.claim_exit(0)
    assert st.sample_event({"period_s": 60.0}) is None


def test_a_full_sample_of_a_gpu_node_is_small(tmp_path):
    s, *_ = _world(tmp_path, me_line=V2_LINE,
                   gpus="".join(f"{i}, GPU-{i:032x}, {i}, 40000, 81920\n" for i in range(cp.GPUS_MAX)),
                   env={"CUDA_VISIBLE_DEVICES": ",".join(str(i) for i in range(cp.GPUS_MAX))})
    st = _steward(tmp_path)
    st.id = str(uuid.uuid4())
    ev = st.sample_event(s.sample(JOB_PID, 60))
    assert ev is not None and len(json.dumps(ev)) < 2048, len(json.dumps(ev))
    # its job's cgroup read: every field but the node-wide ones (sent only where the cgroup cannot be read)
    assert set(ev) - {"v", "kind", "agent", "seq", "t", "record", "scheduler", "job", "task", "host"} == set(
        cp.SAMPLE_FIELDS) - set(cp.NODE_WIDE) - {"custom", "custom_age_s"}   # (its job wrote no numbers of its own)


# ---- review of the default: data minimisation, one round per tick, the opt-out read again ----------------------------

def test_node_wide_numbers_go_only_where_the_job_s_cgroup_cannot_be_read(tmp_path):
    """B2: on a shared node the node's CPU, load and memory used describe other users' work too: never sent beside
    the job's own numbers; sent in their place (node-wide, `cgroup` unknown) where its cgroup cannot be read. The
    node's size (CPUs, memory) describes nobody's work and always goes."""
    s, proc, *_ = _world(tmp_path)
    _w(proc / "stat", _stat(400, 1600))
    got = s.sample(JOB_PID, 60)
    assert "cgroup" not in got["unknown"] and got["job_mem_mb"] == 2048.0
    assert not set(cp.NODE_WIDE) & set(got), got
    assert got["ncpu"] == 4 and got["mem_total_mb"] == 16000.0
    s2, proc2, *_ = _world(tmp_path / "shared", job_line="0::/system.slice/slurmd.service\n")
    _w(proc2 / "stat", _stat(400, 1600))
    got = s2.sample(JOB_PID, 60)
    assert "cgroup" in got["unknown"] and got["job_mem_mb"] is None
    assert (got["node_cpu_pct"], got["load1"], got["mem_used_mb"]) == (30.0, 1.5, 8000.0)


async def test_one_round_serves_every_agent_of_the_process_and_reads_the_node_once(tmp_path, monkeypatch):
    """L4 (the review's probe_slots): 32 array tasks packed onto one node, each an agent of its shared process, all
    asking on the same tick — two sample threads a process lost 28 of 32. One round serves them all: none unknown, one
    thread, the node read once."""
    _no_sample_threads()
    s, *_ = _world(tmp_path)
    reads: list[int] = []
    real = s._cpu_times
    monkeypatch.setattr(s, "_cpu_times", lambda: reads.append(1) or real())
    sts = []
    for i in range(32):
        st = _steward(tmp_path)
        st.parent = 5000 + i
        sts.append(st)
    serving: list[int] = []
    real_sample = s.sample
    monkeypatch.setattr(s, "sample", lambda *a: serving.append(cp.rounds_of(s).serving()) or real_sample(*a))
    got = await asyncio.gather(*(cp.sampled(s, st, 60.0) for st in sts))
    assert sum(1 for g in got if "sample" in g["unknown"]) == 0, got[:3]
    assert len(reads) == 1                                     # the node, once for all 32
    assert len(serving) == 32 and max(serving) <= cp.SAMPLE_THREADS   # never more threads at it than slots
    _no_sample_threads()


def test_every_agent_of_a_process_shares_its_ticks_never_closer_than_half_a_period():
    for t in (0.0, 13.7, 59.99, 1234.5):
        w = cp.until_tick(60.0, now=t)
        assert 30.0 <= w <= 90.0
        assert (t + w - cp._PHASE) % 60.0 == pytest.approx(0.0, abs=1e-6) or (
            t + w - cp._PHASE) % 60.0 == pytest.approx(60.0, abs=1e-6)   # on the process's tick


def test_counterpart_json_is_read_again_when_it_changes_so_an_opt_out_lands_within_a_tick(tmp_path):
    """B2 (the opt-out lag): a running node process reads counterpart.json again at each tick when it changed — the
    next install leaves the period out once telemetry is off: no more samples; put back, they start again."""
    path = tmp_path / "counterpart.json"
    path.write_text(json.dumps({"exchange": "x", "telemetry_s": 60.0}))
    sw = cp.TelemetrySwitch(str(path), 60.0)
    assert sw.period() == 60.0
    path.write_text(json.dumps({"exchange": "x"}))
    os.utime(path, ns=(time.time_ns(), time.time_ns() + 1_000_000))
    assert sw.period() is None
    path.write_text("{\"exchange\": ")                             # half written: the period it had
    os.utime(path, ns=(time.time_ns(), time.time_ns() + 2_000_000))
    assert sw.period() is None
    path.write_text(json.dumps({"exchange": "x", "telemetry_s": 120.0}))
    os.utime(path, ns=(time.time_ns(), time.time_ns() + 3_000_000))
    assert sw.period() == 120.0
    path.unlink()                                                  # gone a moment: the period it had
    assert sw.period() == 120.0


def test_the_shipped_file_still_imports_only_the_standard_library_at_import(tmp_path):
    code = ("import sys; sys.path.insert(0, sys.argv[1]); import counterpart; "
            "print(sorted(m for m in sys.modules if m.split('.')[0] in ('academy', 'aiohttp', 'pydantic')))")
    p = subprocess.run([sys.executable, "-I", "-c", code, str(Path(cp.__file__).parent)], capture_output=True,
                       text=True, timeout=60)
    assert p.returncode == 0 and p.stdout.strip() == "[]", p.stderr[-2000:]


# ---- (g) Linux: the real thing ---------------------------------------------------------------------------------------

@pytest.mark.skipif(not sys.platform.startswith("linux"), reason="/proc and cgroups are Linux's")
def test_on_linux_the_real_proc_and_cgroup_are_read():
    s = cp.NodeSampler(which=lambda _n: None)
    # node CPU % is a difference of two /proc/stat readings: spin for wall time, not a count, so at least a few clock
    # ticks (10 ms each) pass between them — a 200 000-step loop took under one tick on a fast CI runner and the
    # difference was 0 (node_cpu_pct None; CI, 2026-12-20)
    x, until = 0, time.monotonic() + 0.1
    while time.monotonic() < until:
        x += 1
    got = s.sample(os.getpid(), 60)
    assert "node" not in got["unknown"], got
    assert got["ncpu"] and got["mem_total_mb"]
    if "cgroup" not in got["unknown"]:   # the job's own numbers: nothing node-wide beside them
        assert got["job_mem_mb"] is not None or got["job_cpus"] is not None
        assert not set(cp.NODE_WIDE) & set(got), got
    else:                                # node-wide, in their place
        assert got["mem_used_mb"] is not None and got["load1"] is not None and 0.0 <= got["node_cpu_pct"] <= 100.0


@pytest.mark.skipif(not sys.platform.startswith("linux"), reason="/proc and cgroups are Linux's")
def test_on_linux_sampled_runs_off_the_event_loop_and_returns_numbers(tmp_path):
    st = _steward(tmp_path)
    st.parent = os.getpid()
    got = asyncio.run(cp.sampled(cp.NodeSampler(which=lambda _n: None), st, 60.0))
    assert got["period_s"] == 60.0 and "sample" not in got["unknown"] and got["ncpu"]


# ---- review round 2: never another job's GPUs --------------------------------------------------------------------------

FOUR = "".join(f"{i}, GPU-{i:04d}, {10 * (i + 1)}, {i}, 81920\n" for i in range(4))   # a node's 4 GPUs, all listed


def _slice(tmp_path, env):
    """A job holding 2 of the node's 8 CPUs (a slice: other jobs may share the node) on a site whose nvidia-smi lists
    every GPU of the node (devices not constrained), its cgroup the steward process's own."""
    s, proc, job, *_ = _world(tmp_path, me_line=V2_LINE, gpus=FOUR, env=env)
    _w(proc / "stat", _stat(100, 900, cpus=8))
    _w(job / "cpuset.cpus.effective", "2-3\n")
    s._stat = s._cpu_times()
    return s


@pytest.mark.parametrize(("env", "want"), [
    ({"CUDA_VISIBLE_DEVICES": "1,3"}, [20.0, 40.0]),                        # by index
    ({"CUDA_VISIBLE_DEVICES": "GPU-0002"}, [30.0]),                         # by UUID
    ({"SLURM_JOB_GPUS": "0"}, [10.0]),                                      # Slurm's own, where CUDA's is unset
    ({"CUDA_VISIBLE_DEVICES": "2", "SLURM_JOB_GPUS": "0,1"}, [30.0]),       # CUDA's first
])
def test_a_slice_gets_only_the_gpus_the_scheduler_gave_its_job(tmp_path, env, want):
    got = _slice(tmp_path, env).sample(JOB_PID, 60)
    assert [g["util"] for g in got["gpus"]] == want and "gpu" not in got["unknown"]
    assert all(set(g) == {"util", "mem", "total"} for g in got["gpus"])   # its index and UUID are never sent


@pytest.mark.parametrize("env", [{}, {"CUDA_VISIBLE_DEVICES": "MIG-1c2d"}, {"CUDA_VISIBLE_DEVICES": "0,7"},
                                 # round 3 (G3): NoDevFiles is no list, never "holds none" (a busy GPU node's job
                                 # would read CPU-idle)
                                 {"CUDA_VISIBLE_DEVICES": "NoDevFiles"},
                                 # round 3 (G2): on Slurm, a bare CUDA_VISIBLE_DEVICES may be the submitter's
                                 {"SLURM_JOB_ID": "4242", "CUDA_VISIBLE_DEVICES": "1"}])
def test_a_slice_whose_devices_cannot_be_told_sends_no_gpu_and_says_unknown(tmp_path, env):
    """No device list, a MIG device, or a name no row answers to: the GPUs listed may be other jobs' — none is sent,
    and `gpu` is unknown."""
    got = _slice(tmp_path, env).sample(JOB_PID, 60)
    assert got["gpus"] is None and "gpu" in got["unknown"]


@pytest.mark.parametrize("value", ["", "-1"])
def test_a_job_given_no_gpu_sends_none_and_nothing_unknown(tmp_path, value):
    got = _slice(tmp_path, {"CUDA_VISIBLE_DEVICES": value}).sample(JOB_PID, 60)
    assert got["gpus"] is None and "gpu" not in got["unknown"]


def test_a_job_holding_every_cpu_with_no_device_list_still_sends_no_gpu(tmp_path):
    """Round 3 (G1): nothing is inferred from the job's CPUs — on cgroup v2 with cores unconstrained its cpuset is
    the parent's, every CPU of the node — so with no device list, no GPU is sent and `gpu` is unknown."""
    s, proc, job, *_ = _world(tmp_path, me_line=V2_LINE, gpus=FOUR)
    _w(proc / "stat", _stat(100, 900, cpus=8))
    _w(job / "cpuset.cpus.effective", "0-7\n")
    s._stat = s._cpu_times()
    got = s.sample(JOB_PID, 60)
    assert got["gpus"] is None and "gpu" in got["unknown"]


@pytest.mark.parametrize("corroborated", [{"SLURM_GPUS_ON_NODE": "1"}, {"SLURM_JOB_GPUS": "1"}])
def test_on_slurm_a_device_list_counts_where_slurm_gave_this_job_gpus(tmp_path, corroborated):
    """Round 3 (G2): on Slurm a list counts only with Slurm's own word for this job."""
    got = _slice(tmp_path, {"SLURM_JOB_ID": "4242", "CUDA_VISIBLE_DEVICES": "1", **corroborated}).sample(JOB_PID, 60)
    assert [g["util"] for g in got["gpus"]] == [20.0] and "gpu" not in got["unknown"]


def test_the_job_s_gpu_past_the_first_sixteen_listed_is_found(tmp_path):
    many = "".join(f"{i}, GPU-{i:04d}, {i}, 1, 2\n" for i in range(24))
    s, proc, job, *_ = _world(tmp_path, me_line=V2_LINE, gpus=many, env={"CUDA_VISIBLE_DEVICES": "20"})
    _w(proc / "stat", _stat(100, 900, cpus=8))
    _w(job / "cpuset.cpus.effective", "2-3\n")
    got = s.sample(JOB_PID, 60)
    assert [g["util"] for g in got["gpus"]] == [20.0]


# ---- #395: a whole-node job's GPUs are every GPU of its node -----------------------------------------------------------

PBS_NO_CGROUP = "0::/user.slice/user-1000.slice/session-4.scope\n"   # a PBS site without its cgroup hook: none of the job's


def test_a_whole_node_job_counts_every_gpu_of_its_node_as_its_own(tmp_path):
    """#395: Polaris's `select=5:ncpus=32` with `place=scatter:excl` names no `ngpus`, so PBS names no GPU for the job,
    and its cgroup cannot be read: the scheduler-named rule sends none (`gpu` unknown). The job holds the node alone,
    so every GPU nvidia-smi lists is its own."""
    s, _, _, _, calls = _world(tmp_path, me_line=PBS_NO_CGROUP, job_line=PBS_NO_CGROUP, gpus=FOUR,
                               env={"PBS_JOBID": "4242001.pbs01"})
    got = s.sample(JOB_PID, 60)
    assert got["gpus"] is None and "gpu" in got["unknown"] and calls == []         # a slice's rule: none
    whole = s.sample(JOB_PID, 60, whole_node=True)
    assert [g["util"] for g in whole["gpus"]] == [10.0, 20.0, 30.0, 40.0] and "gpu" not in whole["unknown"]
    assert all(set(g) == {"util", "mem", "total"} for g in whole["gpus"])          # its index and UUID never sent
    assert "cgroup" in whole["unknown"] and "load1" in whole                       # node-wide numbers, said so


def test_a_whole_node_job_on_a_node_with_no_gpu_sends_none_and_a_failing_smi_is_unknown(tmp_path):
    s, *_ = _world(tmp_path, me_line=PBS_NO_CGROUP, job_line=PBS_NO_CGROUP)        # no nvidia-smi: a CPU node
    got = s.sample(JOB_PID, 60, whole_node=True)
    assert got["gpus"] is None and "gpu" not in got["unknown"]
    s, *_ = _world(tmp_path / "b", me_line=PBS_NO_CGROUP, job_line=PBS_NO_CGROUP, gpu_rc=9)
    got = s.sample(JOB_PID, 60, whole_node=True)
    assert got["gpus"] is None and "gpu" in got["unknown"]


def test_the_whole_node_word_rides_the_attach_s_request_to_the_node_s_steward(tmp_path):
    """job.sh sets WHOLE_NODE_VAR in its attach's environment (sched_jobs.steward_lines); the request carries it to the
    node's shared process, whose agent samples with it. An environment word, so a node program from before it ignores
    it; and no word, no whole node."""
    kw = {"mailbox": MAILBOX, "record": "job-0123456789ab", "dir": str(tmp_path), "walltime_s": 600.0, "payload": True,
          "t0": None, "batch": os.getpid()}
    env = {"PBS_JOBID": "4242001.pbs01"}
    for word, want in ((None, False), ("1", True), ("0", False)):
        req = cp.make_request(kw, {**env, **({cp.WHOLE_NODE_VAR: word} if word else {})}, keeper=1)
        assert req is not None and req["whole_node"] is want
        assert cp.steward_of(json.loads(json.dumps(req)), host="x1001c0s0b0n0").whole_node is want
    assert _steward(tmp_path).whole_node is False                                  # a block's own steward: never


async def test_a_round_samples_a_whole_node_steward_s_gpus(tmp_path):
    _no_sample_threads()
    s, *_ = _world(tmp_path, me_line=PBS_NO_CGROUP, job_line=PBS_NO_CGROUP, gpus=FOUR)
    st = _steward(tmp_path)
    st.whole_node = True
    got = await cp.sampled(s, st, 60.0)
    assert len(got["gpus"]) == 4 and "gpu" not in got["unknown"]


# ---- (i) the numbers a job writes itself (HPCB_METRICS_FILE) ----------------------------------------------------------

def _drop(st: cp.Sampled, text: str | bytes, *, age: float = 0.0) -> Path:
    """What a job's own command writes: its node's metrics file, `age` seconds old."""
    at = st.metrics_at
    assert at is not None
    path = Path(at[0]) / at[1]
    path.parent.mkdir(mode=0o700, exist_ok=True)
    path.write_bytes(text.encode() if isinstance(text, str) else text)
    if age:
        os.utime(path, (time.time() - age,) * 2)
    return path


@pytest.fixture
def drop_ins(monkeypatch):
    """The process's reader of drop-in files, a new one: no other test's threads or backoffs."""
    monkeypatch.setattr(cp, "_DROP_INS", cp.DropIns())
    return cp._DROP_INS


# (what was written, what is kept of it, whether some of it was no use): hpc-bridge's side has the same rule
# (telemetry.clean_metrics), checked on the same table in tests/test_telemetry.py
METRICS: list[tuple[object, dict[str, float], bool]] = [
    ({"loss": 0.25, "step": 1200}, {"loss": 0.25, "step": 1200.0}, False),
    ({"grad": -3.5, "tiny": -1e-300}, {"grad": -3.5, "tiny": -1e-300}, False),        # a finite number, negative too
    ({"a.b-c_D9": 1, "x": "2.5"}, {"a.b-c_D9": 1.0, "x": 2.5}, False),                 # a number written as text
    ({"loss\n": 1.0, "ok": 1}, {"ok": 1.0}, True),                                     # `$` would let this one through
    ({"": 1, "9lives": 1, "_x": 1, "a b": 1, "é": 1, "a/b": 1, "<b>": 1, "k" * 49: 1}, {}, True),
    ({"k" * 48: 1}, {"k" * 48: 1.0}, False),
    ({"up": True, "down": False, "ok": 2}, {"ok": 2.0}, True),                         # a bool is an int to Python
    ({"a": float("nan"), "b": float("inf"), "c": float("-inf"), "d": "nan", "e": "1e999"}, {}, True),
    ({"huge": int("9" * 4000), "ok": 3}, {"ok": 3.0}, True),                           # float() raises OverflowError
    ({"a": None, "b": [1], "c": {"d": 1}, "e": "fast", "ok": 4}, {"ok": 4.0}, True),
    ({}, {}, True), ([1, 2], {}, True), (3, {}, True), ("x", {}, True), (None, {}, True),
    ({f"m{i}": i for i in range(24)}, {f"m{i}": float(i) for i in range(24)}, False),
    ({f"m{i}": i for i in range(25)}, {}, True),                                       # over the number of metrics
    ({f"{i:02d}".join("ab") + "k" * 40: 0.1234567890123456 for i in range(24)}, {}, True),   # over the size, as JSON
]


@pytest.mark.parametrize(("raw", "kept", "dropped"), METRICS, ids=[str(i) for i in range(len(METRICS))])
def test_a_job_s_own_metrics_are_a_few_named_finite_numbers(raw, kept, dropped):
    got = cp.clean_metrics(raw)
    assert got == (kept, dropped)
    assert all(type(v) is float for v in got[0].values())


def test_a_metrics_file_is_read_with_its_age(tmp_path):
    st = _steward(tmp_path)
    assert st.metrics_at == (str(tmp_path / "job" / "metrics"), "node7.json")
    assert cp.read_metrics(*st.metrics_at) == {}                                       # none written: nothing said
    Path(st.metrics_at[0]).mkdir()
    assert cp.read_metrics(*st.metrics_at) == {}
    _drop(st, '{"loss": 0.5, "delta": -2}')
    got = cp.read_metrics(*st.metrics_at)
    assert got["custom"] == {"loss": 0.5, "delta": -2.0} and 0 <= got["custom_age_s"] < 30 and set(got) == {
        "custom", "custom_age_s"}
    _drop(st, '{"loss": 0.5}', age=7200)                    # left by an earlier run in the same directory: its age says so
    assert 7200 <= cp.read_metrics(*st.metrics_at)["custom_age_s"] < 7300
    _drop(st, '{"loss": 0.5}', age=-3600)                   # a clock ahead of the node's: never a negative age
    assert cp.read_metrics(*st.metrics_at)["custom_age_s"] == 0.0


@pytest.mark.parametrize("text", [
    b"", b"{", b'{"loss": 0.', b"loss=0.5\n", b"[1, 2]", b"{}", b"\xff\xfe\x00", b'{"a": NaN}', b'{"a": Infinity}',
    b"[" * 4000, b'{"a":' * 800, b'{"a": ' + b"9" * 4000 + b"}", b'{"a": 1}' + b" " * 4096],
    ids=["empty", "open", "cut", "text", "list", "none", "binary", "nan", "inf", "deep", "deep-object", "long-int",
         "over-the-cap"])
def test_a_metrics_file_that_is_no_use_is_unknown_and_never_raises(tmp_path, monkeypatch, text):
    monkeypatch.setattr(cp, "DROP_IN_AGAIN_S", 0.0)
    st = _steward(tmp_path)
    _drop(st, text)
    assert cp.read_metrics(*st.metrics_at) == {"unknown": ["custom"]}


def test_one_bad_metric_is_dropped_and_named_the_others_are_kept(tmp_path):
    st = _steward(tmp_path)
    _drop(st, '{"loss": 0.5, "bad key": 1, "up": true}')
    got = cp.read_metrics(*st.metrics_at)
    assert got["custom"] == {"loss": 0.5} and got["unknown"] == ["custom"] and "custom_age_s" in got


@pytest.mark.parametrize("half", ["", '{"loss": 0.'], ids=["empty", "cut"])
def test_a_file_caught_half_written_is_read_once_more(tmp_path, monkeypatch, half):
    st = _steward(tmp_path)
    path = _drop(st, half)
    slept: list[float] = []
    monkeypatch.setattr(cp.time, "sleep", lambda s: slept.append(s) or path.write_text('{"loss": 0.5}'))
    assert cp.read_metrics(*st.metrics_at)["custom"] == {"loss": 0.5}
    assert slept == [cp.DROP_IN_AGAIN_S]                                              # once, a moment later


def test_a_drop_in_is_a_plain_file_of_this_user_s_in_a_directory_of_this_user_s(tmp_path, monkeypatch):
    """`read_drop_in`, whatever the file holds: never a link followed (the file, or its directory), never a FIFO,
    another user's or a big one."""
    d = tmp_path / "metrics"
    assert cp.read_drop_in(str(d), "a.json", 64) == cp.ABSENT                         # no directory
    d.mkdir()
    assert cp.read_drop_in(str(d), "a.json", 64) == cp.ABSENT                         # no file
    (d / "a.json").write_bytes(b"x" * 64)
    os.utime(d / "a.json", (1000.0, 1000.0))
    assert cp.read_drop_in(str(d), "a.json", 64) == (b"x" * 64, 1000.0)
    assert cp.read_drop_in(str(d), "a.json", 63) == cp.BAD                            # over its cap
    elsewhere = tmp_path / "elsewhere"
    elsewhere.mkdir()
    (elsewhere / "secret").write_text("not the job's")
    (elsewhere / "a.json").write_text("{}")
    (d / "link").symlink_to(elsewhere / "secret")
    (d / "gone").symlink_to(elsewhere / "nothing")
    (d / "sub").mkdir()
    (tmp_path / "linked").symlink_to(elsewhere, target_is_directory=True)
    assert cp.read_drop_in(str(d), "link", 64) == cp.BAD
    assert cp.read_drop_in(str(d), "gone", 64) == cp.BAD
    assert cp.read_drop_in(str(d), "sub", 64) == cp.BAD
    assert cp.read_drop_in(str(tmp_path / "linked"), "a.json", 64) == cp.BAD          # its directory is a link
    assert cp.read_drop_in(str(d / "a.json"), "a.json", 64) == cp.BAD                 # …or no directory
    for name in ("", ".", "..", "../elsewhere/a.json", "sub/x", "a\0b"):
        assert cp.read_drop_in(str(d), name, 64) == cp.BAD, name
    monkeypatch.setattr(cp.os, "getuid", lambda: os.stat(d).st_uid + 1)
    assert cp.read_drop_in(str(d), "a.json", 64) == cp.BAD                            # another user's


def test_a_drop_in_reader_leaves_no_file_open(tmp_path):
    fds = "/proc/self/fd" if os.path.isdir("/proc/self/fd") else "/dev/fd"
    d = tmp_path / "metrics"
    d.mkdir()
    (d / "a").write_text("{}")
    os.mkfifo(d / "pipe")
    before = len(os.listdir(fds))
    for _ in range(20):
        for name in ("a", "pipe", "none"):
            cp.read_drop_in(str(d), name, 1)
    assert len(os.listdir(fds)) == before


async def test_a_fifo_for_a_metrics_file_holds_up_nothing(tmp_path, drop_ins):
    """A FIFO with no writer: a plain open would block for good. Its sample says `custom` unknown, every other number
    is there, and no thread is left behind (the sampler's own slots least of all)."""
    _no_sample_threads()
    s, *_ = _world(tmp_path)
    st = _steward(tmp_path)
    assert st.metrics_at is not None
    os.mkdir(st.metrics_at[0])
    os.mkfifo(os.path.join(*st.metrics_at))
    for _ in range(4):
        got = await asyncio.wait_for(cp.sampled_whole(s, st, 60.0), 10.0)
        assert got["job_mem_mb"] == 2048.0 and got["unknown"] == ["custom"] and "custom" not in got, got
    _no_sample_threads()   # (one hands its sample over a moment before it gives its slot back)
    assert cp._SAMPLE_SLOTS._value == cp.SAMPLE_THREADS
    _no_drop_in_threads()


def _no_drop_in_threads(s: float = 5.0) -> None:
    """The reader's threads end once nothing waits for them."""
    end = time.monotonic() + s
    while any(t.name == "hpcb-drop-in" and t.is_alive() for t in threading.enumerate()):
        assert time.monotonic() < end, "a drop-in thread is still running"
        time.sleep(0.02)


async def test_a_job_s_metrics_go_with_its_sample_and_none_written_says_nothing(tmp_path, drop_ins):
    s, *_ = _world(tmp_path)
    st = _steward(tmp_path)
    st.id = str(uuid.uuid4())
    bare = await cp.sampled_whole(s, st, 60.0)
    assert bare["unknown"] == [] and not {"custom", "custom_age_s"} & set(bare)
    _drop(st, json.dumps({f"metric_{i:02d}.p99": i * 1.5 for i in range(24)}))
    ev = st.sample_event(await cp.sampled_whole(s, st, 60.0))
    assert ev is not None and len(ev["custom"]) == 24 and ev["custom"]["metric_02.p99"] == 3.0
    assert ev["custom_age_s"] >= 0 and ev["job_mem_mb"] == 2048.0 and ev["unknown"] == []


async def test_a_shared_filesystem_that_hangs_costs_the_metrics_only(tmp_path, monkeypatch, drop_ins):
    """The read of the file never comes back (Lustre, a server away): the sample goes with everything else, `custom`
    unknown; the next ones say so at once, one thread held and no more; the sampler's own threads are free."""
    _no_sample_threads()
    monkeypatch.setattr(cp, "DROP_IN_S", 0.3)
    s, *_ = _world(tmp_path)
    st = _steward(tmp_path)
    _drop(st, '{"loss": 0.5}')
    hold, reads = threading.Event(), []
    real = cp.read_metrics
    monkeypatch.setattr(cp, "read_metrics", lambda *at: reads.append(at) or (hold.wait() and real(*at)))
    try:
        for _ in range(5):
            got = await asyncio.wait_for(cp.sampled_whole(s, st, 60.0), 20.0)
            assert got["job_mem_mb"] == 2048.0 and got["unknown"] == ["custom"], got
            monkeypatch.setattr(cp, "DROP_IN_S", 60.0)                                    # not waited for again
        _no_sample_threads()                                                              # …while that read still hangs
        assert len(reads) == 1 and cp._SAMPLE_SLOTS._value == cp.SAMPLE_THREADS
    finally:
        hold.set()
    _no_drop_in_threads()
    assert (await cp.sampled_whole(s, st, 60.0))["unknown"] == ["custom"] and len(reads) == 1   # it came back late:
    drop_ins.clock = lambda: time.monotonic() + cp.DROP_IN_BACKOFF_S + 1                  # left alone for a while…
    assert (await cp.sampled_whole(s, st, 60.0))["custom"] == {"loss": 0.5}               # …then read again


async def test_a_job_s_wedged_file_never_holds_up_another_job_s(tmp_path, monkeypatch, drop_ins):
    """One node's process, several jobs: each file waits for its own read only, while a thread is free. With every
    thread in a read that does not end, the next is unknown at once."""
    hold = threading.Event()

    def wedged() -> str:
        hold.wait()
        return "late"

    try:
        for i in range(cp.DROP_IN_THREADS):
            monkeypatch.setattr(cp, "DROP_IN_S", 60.0)
            assert await drop_ins.get("/ok", lambda: "read") == "read", i             # a thread is free: read
            monkeypatch.setattr(cp, "DROP_IN_S", 0.3)
            assert await drop_ins.get(f"/wedged/{i}", wedged) is None
        monkeypatch.setattr(cp, "DROP_IN_S", 60.0)
        assert await asyncio.wait_for(drop_ins.get("/ok", lambda: "read"), 20.0) is None   # none free: at once
        assert sum(t.name == "hpcb-drop-in" for t in threading.enumerate()) == cp.DROP_IN_THREADS
    finally:
        hold.set()
    _no_drop_in_threads()
    assert await drop_ins.get("/ok", lambda: "read") == "read"                        # they came back: as before


async def test_many_jobs_of_a_node_asking_at_once_all_have_their_file_read(tmp_path, drop_ins):
    """32 array tasks packed onto one node, on the same tick (as the sampler's own round): none lost, never more than
    DROP_IN_THREADS reads at once."""
    lock, now, most = threading.Lock(), [0], [0]

    def read(i: int) -> int:
        with lock:
            now[0] += 1
            most[0] = max(most[0], now[0])
        time.sleep(0.005)
        with lock:
            now[0] -= 1
        return i

    got = await asyncio.gather(*(drop_ins.get(f"/job/{i}", lambda i=i: read(i)) for i in range(32)))
    assert got == list(range(32)) and 1 < most[0] <= cp.DROP_IN_THREADS
    _no_drop_in_threads()


async def test_a_reader_that_fails_or_cannot_start_a_thread_is_unknown_never_raised(tmp_path, monkeypatch, drop_ins):
    def broken() -> None:
        raise SystemExit("no")

    assert await drop_ins.get("/a", broken) is None
    assert await drop_ins.get("/a", lambda: "read") == "read"                         # no backoff: it was quick
    _no_drop_in_threads()
    monkeypatch.setattr(cp.threading.Thread, "start", lambda self: (_ for _ in ()).throw(RuntimeError("no threads")))
    assert await drop_ins.get("/a", lambda: "read") is None
    monkeypatch.undo()
    assert await drop_ins.get("/a", lambda: "read") == "read"


async def test_two_jobs_of_one_node_s_process_each_have_their_own_metrics(tmp_path, monkeypatch, drop_ins):
    """The node's one steward process serves both jobs, and runs in a third's environment: whose file it reads comes
    from the job's own directory, never from HPCB_METRICS_FILE."""
    s, *_ = _world(tmp_path)
    monkeypatch.setenv("HPCB_METRICS_FILE", str(tmp_path / "other.json"))
    monkeypatch.setenv("HPCB_METRICS_DIR", str(tmp_path))
    (tmp_path / "other.json").write_text('{"whose": 99}')
    (tmp_path / "n1.json").write_text('{"whose": 98}')
    sts = []
    for n, task in ((1, None), (2, None), (3, "7"), (3, "8")):
        d = tmp_path / f"job{n}"
        d.mkdir(exist_ok=True)
        kw = {"mailbox": MAILBOX, "record": f"job-00000000000{n}", "dir": str(d), "walltime_s": 600.0,
              "payload": True, "t0": None, "batch": os.getpid()}
        env = {"SLURM_JOB_ID": str(4000 + n), **({"SLURM_ARRAY_TASK_ID": task} if task else {})}
        st = cp.steward_of(json.loads(json.dumps(cp.make_request(kw, env, keeper=1))), host="n1")
        assert st.metrics_at == (str(d / "metrics"), f"n1.{task}.json" if task else "n1.json")
        _drop(st, json.dumps({"whose": n * 10 + int(task or 0)}))
        sts.append(st)
    none = tmp_path / "job9"
    none.mkdir()
    sts.append(cp.steward_of(json.loads(json.dumps(cp.make_request(
        {**kw, "dir": str(none)}, {"SLURM_JOB_ID": "4009"}, keeper=1))), host="n1"))
    got = await asyncio.gather(*(cp.sampled_whole(s, st, 60.0) for st in sts))
    assert [g.get("custom") for g in got] == [{"whose": 10.0}, {"whose": 20.0}, {"whose": 37.0}, {"whose": 38.0}, None]


async def test_a_block_s_steward_reads_no_metrics(tmp_path, drop_ins):
    """A facility endpoint's block: its commands are told no file (`stewards.snippet` is as it was), so none is
    looked for."""
    st = cp.Steward(mailbox=MAILBOX, record="blk-0123456789ab", dir=str(tmp_path), walltime_s=600.0, payload=False,
                    env=SLURM, host="node7", parent=JOB_PID, clock=Clock(), later=lambda _s, _f: None)
    assert st.metrics_at is None
    (tmp_path / "metrics").mkdir()
    (tmp_path / "metrics" / "node7.json").write_text('{"loss": 1}')
    s, *_ = _world(tmp_path)
    got = await cp.sampled_whole(s, st, 60.0)
    assert "custom" not in got and got["unknown"] == []
