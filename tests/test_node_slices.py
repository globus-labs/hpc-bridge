"""A node cut into slices (hpc_bridge.counterpart: `slice_layout`, `Slice`, and what a `Node` keeps apart for each):
fixed shares of its CPUs and GPUs, each with its own processes, files, services and holder. The node program is driven
directly, over this machine's bash; what needs /proc runs on Linux."""
from __future__ import annotations

import asyncio
import json
import os
import re
import shlex
import signal
import subprocess
import sys
import tempfile
import threading
import time
from collections.abc import Callable, Iterator, Sequence
from pathlib import Path
from typing import Any

import pytest

from hpc_bridge import counterpart as cp
from hpc_bridge import services, telemetry

linux = pytest.mark.skipif(not os.path.isdir("/proc/self"), reason="reads /proc")
FABRIC = "10.4.0.9"


@pytest.fixture(autouse=True)
def local_tmp(tmp_path, monkeypatch) -> Path:
    """The node's local disk, where its slices' TMPDIRs go: this test's own."""
    d = tmp_path / "local"
    d.mkdir()
    monkeypatch.setattr(tempfile, "tempdir", str(d))
    monkeypatch.setattr(cp, "_FABRIC", {None: FABRIC})
    return d


@pytest.fixture
def make(tmp_path) -> Iterator[Callable[..., cp.Node]]:
    made: list[cp.Node] = []

    def node(slices: int = 1, **kw: Any) -> cp.Node:
        (tmp_path / "job").mkdir(exist_ok=True)
        n = cp.Node(swarm_id="swm-0123456789ab", job_id="job-0123456789ab", node=1, dir=str(tmp_path / "job"),
                    dead_man_s=3600.0, deadline=time.time() + 86400, native="1001.pbsserver", host="h1",
                    slices_per_node=slices, **kw)
        n.announce()
        made.append(n)
        return n

    yield node
    for n in made:
        n.stop_now()


def _start(n: cp.Node, command: str, session: str = "a", **args: Any) -> str:
    got = n.act("run", {"session": session, "command": command, **args})
    assert "refused" not in got, got   # (a `busy` one has a ticket too)
    return got["ticket"]


def _out(n: cp.Node, command: str, session: str = "a", **args: Any) -> str:
    """What a command wrote, once it has ended well."""
    got = n.act("poll", {"ticket": _start(n, command, session, **args), "wait_s": 20})
    assert (got["state"], got["rc"]) == ("exited", 0), got
    return got["tail"]


def _vars(n: cp.Node, slice_idx: int, *names: str) -> dict[str, str | None]:
    """The environment of a slice's command: these variables, None for one it does not have."""
    code = f"import json, os; print(json.dumps({{k: os.environ.get(k) for k in {names!r}}}))"
    return json.loads(_out(n, f"{shlex.quote(sys.executable)} -c {shlex.quote(code)}", slice=slice_idx))


def _until(true: Callable[[], Any], what: str, s: float = 20.0) -> Any:
    end = time.monotonic() + s
    while not (got := true()):
        assert time.monotonic() < end, what
        time.sleep(0.02)
    return got


def _runs(n: cp.Node, ticket: str) -> bool:
    return n.act("poll", {"ticket": ticket})["state"] == "running"


# ---- the layout: what each slice has -------------------------------------------------------------------------------

def _sys(tmp_path: Path, cores: Sequence[str] = (), kfd: Sequence[int] = (), intel: int = 0) -> str:
    """A /sys: the CPUs of each core (as `thread_siblings_list` writes them), KFD's nodes by gpu_id, Intel's cards."""
    root = tmp_path / "sys"
    root.mkdir(exist_ok=True)
    for core in cores:
        for cpu in cp.cpu_ids(core) or ():
            d = root / f"devices/system/cpu/cpu{cpu}/topology"
            d.mkdir(parents=True)
            (d / "thread_siblings_list").write_text(core + "\n")
    for i, gpu_id in enumerate(kfd):
        d = root / f"class/kfd/kfd/topology/nodes/{i}"
        d.mkdir(parents=True)
        (d / "gpu_id").write_text(f"{gpu_id}\n")
    for i in range(intel):
        for name in (f"card{i}", f"renderD{128 + i}"):
            (root / f"class/drm/{name}/device").mkdir(parents=True)
            (root / f"class/drm/{name}/device/vendor").write_text("0x8086\n")
    return str(root)


def _dev(tmp_path: Path, *names: str) -> str:
    d = tmp_path / "dev"
    d.mkdir(exist_ok=True)
    for name in names:
        (d / name).touch()
    return str(d)


@pytest.mark.parametrize(("cores", "usable", "n", "want"), [
    (["0,4", "1,5", "2,6", "3,7"], range(8), 2, [(0, 1, 4, 5), (2, 3, 6, 7)]),
    (["0-1", "2-3", "4-5", "6-7"], range(8), 4, [(0, 1), (2, 3), (4, 5), (6, 7)]),
    (["0,4", "1,5", "2,6", "3,7"], range(8), 3, [(0, 1, 4, 5), (2, 6), (3, 7)]),        # a core over: the first's
    (["0,4", "1,5", "2,6", "3,7"], [1, 2, 3, 5, 7], 3, [(1, 5), (2,), (3, 7)]),          # the job has a part of them
    (["0,2", "1,3"], range(4), 4, [(0,), (2,), (1,), (3,)]),                             # more slices than cores
    ([], range(6), 2, [(0, 1, 2), (3, 4, 5)]),                                           # no topology to be read
    ([], [8, 9, 10], 3, [(8,), (9,), (10,)]),
])
def test_cpus_are_dealt_by_whole_cores_and_none_to_two_slices(tmp_path, cores, usable, n, want):
    got = cp.slice_cpus(n, list(usable), _sys(tmp_path, cores))
    assert got == want
    dealt = [cpu for cpus in got for cpu in cpus]
    assert sorted(dealt) == sorted(usable)   # every one, once


NVIDIA = ("nvidiactl", "nvidia-uvm", "nvidia0", "nvidia1", "nvidia2", "nvidia3")
NO_GPU = {"CUDA_VISIBLE_DEVICES": "", "ROCR_VISIBLE_DEVICES": "", "ZE_AFFINITY_MASK": "", "HIP_VISIBLE_DEVICES": None,
          "GPU_DEVICE_ORDINAL": None, "ONEAPI_DEVICE_SELECTOR": "!*:gpu"}
ROCR_ONLY = {"HIP_VISIBLE_DEVICES": None, "CUDA_VISIBLE_DEVICES": None, "GPU_DEVICE_ORDINAL": None}


@pytest.mark.parametrize(("dev", "sys_", "env", "each", "want"), [
    # NVIDIA: counted on a whole node; else as the scheduler lists them, by whatever names it has
    (NVIDIA, {}, {}, None, [{"CUDA_VISIBLE_DEVICES": "0,1"}, {"CUDA_VISIBLE_DEVICES": "2,3"}]),
    (NVIDIA, {}, {}, 1, [{"CUDA_VISIBLE_DEVICES": "0"}, {"CUDA_VISIBLE_DEVICES": "1"}]),
    (NVIDIA, {}, {"CUDA_VISIBLE_DEVICES": "GPU-a,GPU-b,GPU-b,3"}, None,
     [{"CUDA_VISIBLE_DEVICES": "GPU-a"}, {"CUDA_VISIBLE_DEVICES": "GPU-b"}]),
    (NVIDIA, {}, {"CUDA_VISIBLE_DEVICES": "NoDevFiles"}, 2,
     [{"CUDA_VISIBLE_DEVICES": "0,1"}, {"CUDA_VISIBLE_DEVICES": "2,3"}]),
    # on Slurm, a list that Slurm did not give this job is the submitter's
    (NVIDIA, {}, {"CUDA_VISIBLE_DEVICES": "7", "SLURM_JOB_ID": "1"}, None,
     [{"CUDA_VISIBLE_DEVICES": "0,1"}, {"CUDA_VISIBLE_DEVICES": "2,3"}]),
    (NVIDIA, {}, {"CUDA_VISIBLE_DEVICES": "2,3", "SLURM_JOB_ID": "1", "SLURM_GPUS_ON_NODE": "2"}, None,
     [{"CUDA_VISIBLE_DEVICES": "2"}, {"CUDA_VISIBLE_DEVICES": "3"}]),
    # AMD: ROCR_VISIBLE_DEVICES alone, since HIP would apply its own to what that left (KFD's list has the CPUs too)
    (("kfd",), {"kfd": [0, 51, 52, 53, 54]}, {}, None,
     [{"ROCR_VISIBLE_DEVICES": "0,1", **ROCR_ONLY}, {"ROCR_VISIBLE_DEVICES": "2,3", **ROCR_ONLY}]),
    (("kfd",), {"kfd": [0, 51, 52]}, {"ROCR_VISIBLE_DEVICES": "4,5", "HIP_VISIBLE_DEVICES": "0,1"}, 1,
     [{"ROCR_VISIBLE_DEVICES": "4", **ROCR_ONLY}, {"ROCR_VISIBLE_DEVICES": "5", **ROCR_ONLY}]),
    (("kfd",), {"kfd": [0, 51, 52]}, {"HIP_VISIBLE_DEVICES": "1,0"}, 1,
     [{"ROCR_VISIBLE_DEVICES": "1", **ROCR_ONLY}, {"ROCR_VISIBLE_DEVICES": "0", **ROCR_ONLY}]),
    # Intel: whole cards when counted here; the scheduler's own mask as it is
    ((), {"intel": 6}, {}, None, [{"ZE_AFFINITY_MASK": "0,1,2", "ZE_FLAT_DEVICE_HIERARCHY": "COMPOSITE"},
                                  {"ZE_AFFINITY_MASK": "3,4,5", "ZE_FLAT_DEVICE_HIERARCHY": "COMPOSITE"}]),
    ((), {"intel": 6}, {"ZE_AFFINITY_MASK": "0.0,0.1"}, None, [{"ZE_AFFINITY_MASK": "0.0"}, {"ZE_AFFINITY_MASK": "0.1"}]),
    # no GPU for a slice: every maker's variable emptied, whatever the node has
    (NVIDIA, {}, {"CUDA_VISIBLE_DEVICES": "0,1,2,3"}, 0, [NO_GPU, NO_GPU]),
    (("kfd",), {"kfd": [0, 51]}, {"HIP_VISIBLE_DEVICES": "0"}, None, [NO_GPU, NO_GPU]),   # one GPU for two slices
    (NVIDIA, {}, {"CUDA_VISIBLE_DEVICES": "-1"}, None, [NO_GPU, NO_GPU]),                 # the job was given none
    ((), {}, {}, None, [NO_GPU, NO_GPU]),
])
def test_gpus_are_dealt_whole_and_named_as_their_maker_s_driver_reads_them(tmp_path, monkeypatch, dev, sys_, env, each,
                                                                           want):
    monkeypatch.setattr(cp, "usable_cpus", lambda: [0, 1, 2, 3])
    got = cp.slice_layout(2, each, whole_node=True, env=env, sys=_sys(tmp_path, **sys_), dev=_dev(tmp_path, *dev))
    own = [{k: v for k, v in s.env.items() if k not in cp.THREAD_VARS and k != "HPCB_PORT_BASE"} for s in got]
    assert own == want
    assert not {g for g in got[0].gpus} & {g for g in got[1].gpus}
    assert not any(s.env.get("HIP_VISIBLE_DEVICES") for s in got)


def test_a_shared_node_deals_only_the_gpus_its_job_was_given(tmp_path, monkeypatch):
    monkeypatch.setattr(cp, "usable_cpus", lambda: [0, 1])
    at = {"whole_node": False, "sys": _sys(tmp_path), "dev": _dev(tmp_path, *NVIDIA)}
    assert [s.gpus for s in cp.slice_layout(2, None, env={"CUDA_VISIBLE_DEVICES": "1,3"}, **at)] == [("1",), ("3",)]
    assert [s.gpus for s in cp.slice_layout(2, None, env={}, **at)] == [(), ()]   # the others' are another job's
    with pytest.raises(ValueError, match="this job has 0 on this node"):
        cp.slice_layout(2, 1, env={}, **at)


@pytest.mark.parametrize(("n", "each", "said"), [
    (0, None, "0 slices"), (-1, None, "-1 slices"), (1, -1, "-1 GPUs"), (5, None, "5 slices need 5 CPUs"),
    (4, 2, "4 slices of 2 GPUs each: this job has 4"), (1, 5, "1 slices of 5 GPUs each: this job has 4")])
def test_a_node_that_cannot_be_cut_so_is_refused(tmp_path, monkeypatch, n, each, said):
    monkeypatch.setattr(cp, "usable_cpus", lambda: [0, 1, 2, 3])
    with pytest.raises(ValueError, match=re.escape(said)):
        cp.slice_layout(n, each, whole_node=True, env={}, sys=_sys(tmp_path), dev=_dev(tmp_path, *NVIDIA))


def test_the_job_script_s_arguments():
    base = ["--swarm", "swm-0123456789ab", "--job", "job-0123456789ab", "--node", "0", "--dir", "/x", "--dead-man-s",
            "60", "--deadline", "9e9", "--native", "1"]
    plain = cp.parse_args(base)
    assert not {"slices_per_node", "gpus_per_slice"} & plain.keys()   # `Node`'s own defaults: one slice, whole
    assert cp.parse_args([*base, "--slices", "1"]) == plain
    assert cp.parse_args([*base, "--slices", "4"]) == {**plain, "slices_per_node": 4, "gpus_per_slice": None}
    assert cp.parse_args([*base, "--gpus-per-slice", "0"]) == {**plain, "slices_per_node": 1, "gpus_per_slice": 0}
    for bad in (["--slices", "0"], ["--slices", "-2"], ["--slices", "1.5"], ["--gpus-per-slice", "-1"]):
        with pytest.raises(SystemExit):
            cp.parse_args([*base, *bad])


def test_a_node_that_cannot_be_cut_so_ends_at_once_and_says_why(tmp_path):
    home = tmp_path / ".hpc-bridge/counterpart"
    home.mkdir(parents=True)
    (home / "counterpart.json").write_text("{}")
    env = {**os.environ, "HOME": str(tmp_path)}
    got = subprocess.run([sys.executable, cp.__file__, "--swarm", "swm-0123456789ab", "--job", "job-0123456789ab",
                          "--node", "0", "--dir", str(tmp_path), "--dead-man-s", "60", "--deadline", "9e9", "--native",
                          "1", "--slices", "99999"], env=env, capture_output=True, text=True, timeout=60)
    assert got.returncode == 1 and "Traceback" not in got.stderr, got
    assert got.stderr.startswith("counterpart.py: 99999 slices need 99999 CPUs or more"), got


# ---- a node of one slice: as it always was --------------------------------------------------------------------------

def test_a_node_of_one_slice_is_as_before(make, tmp_path, monkeypatch, local_tmp):
    """Not one word of slices in what it runs, tells its commands, or answers; and nothing of the machine is read."""
    for name in ("usable_cpus", "node_gpus"):
        monkeypatch.setattr(cp, name, lambda *a, **k: pytest.fail("the node was looked at"))
    started: list[tuple[list[str], dict[str, str]]] = []
    real = cp.subprocess.Popen

    def popen(argv, **kw):
        if "env" in kw:   # (not a look of the node's own, or of Python's)
            started.append((argv, kw["env"]))
        return real(argv, **kw)

    monkeypatch.setattr(cp.subprocess, "Popen", popen)
    n = make()
    job = tmp_path / "job"
    assert n.metrics_at == (str(job / "metrics"), "node1.json") and n.services_at == (str(job / "services"), "node1.json")
    t = _start(n, "echo hi")
    got = n.act("poll", {"ticket": t, "wait_s": 20})
    assert got.keys() == {
        "ticket", "session", "request", "state", "rc", "tail", "truncated", "running", "unread"}, got
    (argv, env), = started
    assert argv == [argv[0], "-c", n._wrapper(str(job / "node1/a"), str(job / f"node1/a/{t}.sh"))]
    ours = {k: v for k, v in env.items() if os.environ.get(k) != v}
    assert ours == {"HPCB_SWARM_WORK": f"{n.id}/a", "HPCB_FABRIC_HOST": FABRIC,
                    "HPCB_METRICS_DIR": str(job / "metrics"), "HPCB_METRICS_FILE": str(job / "metrics/node1.json"),
                    "HPCB_SERVICES_DIR": str(job / "services"), "HPCB_SERVICES_FILE": str(job / "services/node1.json")}
    assert n.act("status", {}).keys() == {"node", "host", "lead", "swarm", "job", "lease_left_s", "sessions", "stopped",
                                          "winding", "running", "unread"}
    assert n.act("status", {})["sessions"] == {"a": {"running": []}}
    assert n.act("renew", {}).keys() == {"lease_until", "running", "unread"}
    assert n.started().keys() == {"kind", "swarm", "job", "node", "host", "counterpart", "lead", "seq", "began",
                                  "timings"}
    for at in (n.metrics_at, n.services_at):
        Path(*at).write_text("[]")
    assert n.act("reset", {}) == {"reset": ["a"], "killed": 0, "running": 0, "unread": 0}
    assert Path(*n.metrics_at).exists() and Path(*n.services_at).exists()   # a node's files outlive its reset
    assert list(local_tmp.iterdir()) == []


def test_a_whole_node_told_how_many_gpus_has_those_and_is_otherwise_as_before(make, monkeypatch):
    monkeypatch.setenv("CUDA_VISIBLE_DEVICES", "0,1")
    monkeypatch.delenv("OMP_NUM_THREADS", raising=False)
    n = make(gpus_per_slice=0)
    assert _vars(n, 0, "CUDA_VISIBLE_DEVICES", "OMP_NUM_THREADS", "HPCB_PORT_BASE", "HPCB_SWARM_WORK") == {
        "CUDA_VISIBLE_DEVICES": "", "OMP_NUM_THREADS": None, "HPCB_PORT_BASE": None, "HPCB_SWARM_WORK": f"{n.id}/a"}
    assert "slices" not in n.act("status", {}) and "slices" not in n.started()


def test_a_run_during_a_plain_reset_of_a_whole_node_is_taken_as_before(make, monkeypatch):
    n = make()
    monkeypatch.setattr(n, "settled_work", lambda *a: (_out(n, "echo in"), 0))
    assert n.act("reset", {})["running"] == "in\n"


# ---- a slice's commands ----------------------------------------------------------------------------------------------

def test_a_slice_s_command_is_told_its_own_share_and_its_own_files(make, tmp_path, local_tmp, monkeypatch):
    monkeypatch.setenv("CUDA_VISIBLE_DEVICES", "0,1")
    monkeypatch.setenv("OMP_NUM_THREADS", "999")
    n = make(2, gpus_per_slice=0)
    job = tmp_path / "job"
    names = ("TMPDIR", "TEMP", "TMP", "HPCB_METRICS_FILE", "HPCB_SERVICES_FILE", "HPCB_SWARM_WORK", "HPCB_PORT_BASE",
             "CUDA_VISIBLE_DEVICES", "ROCR_VISIBLE_DEVICES", "ZE_AFFINITY_MASK", "ONEAPI_DEVICE_SELECTOR", *cp.THREAD_VARS)
    tmps = []
    for i in range(2):
        got = _vars(n, i, *names)
        tmps.append(got["TMPDIR"])
        assert got == {
            **dict.fromkeys(("TMPDIR", "TEMP", "TMP"), tmps[i]), "HPCB_SWARM_WORK": f"{n.id}/{i}/a",
            "HPCB_METRICS_FILE": str(job / f"metrics/node1.slice{i}.json"),
            "HPCB_SERVICES_FILE": str(job / f"services/node1.slice{i}.json"), "HPCB_PORT_BASE": str(20000 + 100 * i),
            "CUDA_VISIBLE_DEVICES": "", "ROCR_VISIBLE_DEVICES": "", "ZE_AFFINITY_MASK": "",
            "ONEAPI_DEVICE_SELECTOR": "!*:gpu", **dict.fromkeys(cp.THREAD_VARS, str(len(n.slices[i].cpus)))}
        assert Path(tmps[i]).stat().st_mode & 0o777 == 0o700 and local_tmp in Path(tmps[i]).parents
        assert (job / f"node1/slice{i}/a/env").exists()
    assert tmps[0] != tmps[1]
    _out(n, "rm -rf \"$TMPDIR\"", slice=0)          # a command may take its own away: the next has it again
    assert _out(n, "ls -d \"$TMPDIR\"", slice=0) == tmps[0] + "\n"


def test_a_session_s_name_and_a_request_s_id_are_each_slice_s_own(make):
    n = make(2)
    first = _start(n, "export HERE=0; cd /; sleep 60", "a", slice=0, request="r1")
    assert n.act("run", {"slice": 0, "session": "a", "command": "echo x"}) == {"refused": "busy", "ticket": first}
    other = _start(n, "echo ${HERE:-none}; pwd", "a", slice=1, request="r1")   # neither busy, nor the first one's ticket
    got = n.act("poll", {"ticket": other, "wait_s": 20})
    assert (got["slice"], got["running"], got["tail"]) == (1, 0, f"none\n{n.dir}\n"), got   # its own slice's count
    assert _start(n, "echo x", "a", slice=1, request="r1") == other   # the same request again: run once
    st = n.act("status", {})
    assert (st["running"], st["slices_per_node"]) == (1, 2)
    assert st["sessions"] == {"0/a": {"running": [first]}, "1/a": {"running": []}}
    assert st["slices"] == [
        {"slice": i, "cpus": len(n.slices[i].cpus), "gpus": [], "busy": i == 0, "fence": None, "cleared": True,
         "running": int(i == 0)} for i in range(2)]
    assert n.act("renew", {"slice": 1})["slices"] == [{"slice": 0, "running": 1}, {"slice": 1, "running": 0}]
    said = n.started()
    assert said["slices_per_node"] == 2 and [s["busy"] for s in said["slices"]] == [True, False]
    assert json.loads(json.dumps(st)) == st and json.loads(json.dumps(said)) == said


@pytest.mark.parametrize("bad", [2, -1, True, "1", 1.0, [0]])
def test_a_slice_the_node_does_not_have_is_refused_and_nothing_is_done(make, bad):
    n = make(2)
    t = _start(n, "sleep 60")
    for action, args in (("run", {"session": "b", "command": "echo x"}), ("signal", {"sig": "KILL"}), ("reset", {}),
                         ("status", {}), ("renew", {})):
        assert "is not one of this node's: 0 to 1" in n.act(action, {**args, "slice": bad})["refused"]
    assert _runs(n, t) and len(n.commands) == 1
    assert n.act("end", {"slice": bad})["refused"].startswith("only the lead")   # the whole node's, whatever it names


def test_a_wrapped_command_is_a_slice_s_too(make):
    n = make(2)
    assert _out(n, 'echo "$HPCB_PORT_BASE $0"', slice=1, wrapped=True).split()[0] == "20100"


def test_a_signal_and_a_reset_reach_their_own_slice(make):
    n = make(2)
    here, there = (_start(n, "trap 'exit 7' TERM; while :; do sleep 0.05; done", slice=i) for i in range(2))
    time.sleep(0.3)   # (the traps are set)
    assert n.act("signal", {"slice": 0, "sig": "TERM"})["signalled"] == 1
    assert n.act("poll", {"ticket": here, "wait_s": 20})["rc"] == 7 and _runs(n, there)
    again = _start(n, "export KEPT=1; sleep 60", slice=0)
    left = Path(n._tmp(1), "left")
    left.touch()
    got = n.act("reset", {"slice": 0})
    assert (got["reset"], got["killed"], got["running"]) == (["a"], 1, 0), got
    assert n.act("poll", {"ticket": again})["state"] == "killed" and _runs(n, there) and left.exists()
    assert n.act("reset", {})["killed"] == 0 and _runs(n, there)   # no slice named: the first


def test_a_reset_leaves_the_next_holder_none_of_the_slice_s_files(make):
    n = make(2)
    for i in range(2):
        _out(n, 'export KEPT=1; cd /; echo "{\\"x\\": 1}" > "$HPCB_METRICS_FILE"; echo "[]" > "$HPCB_SERVICES_FILE"; '
                'mkdir -p "$TMPDIR/d/e"; echo x > "$TMPDIR/d/e/f"; ln -s "$HPCB_METRICS_DIR" "$TMPDIR/d/link"; '
                'chmod 500 "$TMPDIR/d/e" "$TMPDIR/d"', slice=i)
    n.act("reset", {"slice": 0, "session": "a"})   # a session's: the slice keeps its files
    assert Path(n._tmp(0), "d").is_dir() and Path(*n.metrics_of(0)).exists()
    n.act("reset", {"slice": 0})
    root = Path(n._tmp(0)).parent
    assert list(Path(n._tmp(0)).iterdir()) == [] and Path(n._tmp(0)).stat().st_mode & 0o777 == 0o700
    _until(lambda: {p.name for p in root.iterdir()} == {"slice0", "slice1"}, "the old one is not deleted")
    assert not Path(*n.metrics_of(0)).exists() and not Path(*n.services_of(0)).exists()
    assert _out(n, 'echo "${KEPT:-none}"; pwd', slice=0) == f"none\n{n.dir}\n"
    assert Path(n._tmp(1), "d/e/f").exists() and Path(*n.metrics_of(1)).exists() and Path(*n.services_of(1)).exists()
    assert _out(n, 'echo "$KEPT"; pwd', slice=1) == "1\n/\n"
    n.stop_now()   # the node's end takes them all
    _until(lambda: not list(root.parent.iterdir()), "a TMPDIR outlived the node")


def test_a_link_put_in_place_of_a_tmpdir_goes_alone(make, tmp_path):
    theirs = tmp_path / "project"
    (theirs / "d").mkdir(parents=True)
    (theirs / "d").chmod(0o755)
    n = make(2)
    _out(n, f'rmdir "$TMPDIR" && ln -s {shlex.quote(str(theirs))} "$TMPDIR"', slice=0)
    n.act("reset", {"slice": 0})
    tmp = Path(n._tmp(0))
    assert not tmp.is_symlink() and {p.name for p in tmp.parent.iterdir()} == {"slice0"}
    assert (theirs / "d").stat().st_mode & 0o777 == 0o755


def test_a_large_tmpdir_is_deleted_before_the_program_ends(tmp_path):
    d = tmp_path / "big"
    d.mkdir()
    for i in range(3000):
        (d / str(i)).touch()
    code = ("import sys; sys.path.insert(0, sys.argv[1]); import counterpart as cp; cp.TMP_WIPE_S = 0.0; "
            "cp.wipe(sys.argv[2])")
    subprocess.run([sys.executable, "-c", code, os.path.dirname(cp.__file__), str(d)], check=True, timeout=60)
    assert list(tmp_path.iterdir()) == [tmp_path / "local"]


def test_one_directory_that_takes_no_mode_keeps_no_other_from_being_deleted(tmp_path, monkeypatch):
    d = tmp_path / "tmpdir"
    for name in ("a", "b", "c"):
        (d / name).mkdir(parents=True)
        (d / name / "file").touch()
        (d / name).chmod(0o500)
    asked: list[str] = []
    real = os.chmod

    def chmod(path: str, mode: int) -> None:
        if os.path.basename(path) in "abc":
            asked.append(os.path.basename(path))
            if len(asked) == 1:
                raise PermissionError(1, "Operation not permitted")
        real(path, mode)

    with monkeypatch.context() as m:
        m.setattr(cp.os, "chmod", chmod)
        cp.wipe(str(d))
    assert sorted(asked) == ["a", "b", "c"]
    assert {p.parent.name for p in tmp_path.rglob("file")} <= {asked[0]}
    for p in tmp_path.glob(f"tmpdir.*/{asked[0]}"):   # (root deletes it all the same)
        p.chmod(0o700)


def test_a_reset_as_the_node_stops_leaves_no_tmpdir_behind(make, monkeypatch, local_tmp):
    n = make(2)
    _out(n, 'echo x > "$TMPDIR/left"', slice=0)
    real = cp.wipe

    def wipe(path: str) -> None:
        real(path)
        if path.endswith("slice0"):   # the reset has taken the slice's away: the node stops now
            n.stop_now()

    monkeypatch.setattr(cp, "wipe", wipe)
    n.act("reset", {"slice": 0})
    assert n.stopped and list(local_tmp.iterdir()) == []


def test_a_slice_s_tmpdir_is_in_the_job_s_directory_where_the_local_disk_takes_none(make, monkeypatch, tmp_path):
    monkeypatch.setattr(tempfile, "tempdir", str(tmp_path / "nowhere"))
    n = make(2)
    assert _vars(n, 1, "TMPDIR") == {"TMPDIR": str(tmp_path / "job/node1/.tmp/slice1")}


# ---- whose a slice is (`fence`) --------------------------------------------------------------------------------------

def test_a_late_call_of_an_earlier_holder_does_nothing(make, tmp_path):
    n = make(2)
    assert "refused" not in n.act("reset", {"slice": 0, "next_fence": "hnd-a"})
    old = _start(n, "sleep 60", slice=0, fence="hnd-a", request="r1")
    got = n.act("reset", {"slice": 0, "fence": "hnd-a", "next_fence": "hnd-b"})
    assert (got["killed"], got["running"]) == (1, 0) and not _runs(n, old)
    new = _start(n, "sleep 60", slice=0, fence="hnd-b", request="r1")   # its own request, not the last holder's
    assert new != old
    stale = {"refused": "stale_fence", "slice": 0}
    for action, args in (("run", {"session": "late", "command": "echo x"}),
                         ("run", {"session": "late", "command": "echo x", "result": "late/out"}),
                         ("run", {"session": "a", "command": "echo x", "request": "r1"}),
                         ("signal", {"sig": "KILL"}), ("reset", {}), ("reset", {"next_fence": "hnd-c"})):
        assert n.act(action, {**args, "slice": 0, "fence": "hnd-a"}) == stale, action
    assert n.act("reset", {"slice": 0, "next_fence": "hnd-a"}) == stale     # the first one, sent again
    assert n.act("signal", {"slice": 1, "sig": "KILL", "fence": "hnd-b"}) == {**stale, "slice": 1}   # never given one
    assert _runs(n, new) and not (tmp_path / "job/late").exists() and not (tmp_path / "job/node1/slice0/late").exists()
    assert [s["fence"] for s in n.act("status", {})["slices"]] == ["hnd-b", None]
    assert "hnd" not in json.dumps(n.started())
    assert n.act("signal", {"slice": 0, "sig": "KILL"})["signalled"] == 1   # a caller that names no holder: as ever


def test_a_whole_node_has_a_holder_too(make):
    n = make()
    assert not {"fence", "cleared"} & n.act("status", {}).keys()
    n.act("reset", {"next_fence": "hnd-a"})
    for at in (n.metrics_at, n.services_at):
        Path(*at).write_text("[]")
    n.act("reset", {"fence": "hnd-a"})
    assert Path(*n.metrics_at).exists()          # the same holder's: kept, as ever
    n.act("reset", {"fence": "hnd-a", "next_fence": "hnd-b"})
    assert not Path(*n.metrics_at).exists() and not Path(*n.services_at).exists()   # the next one's: none of them
    t = _start(n, "sleep 60", fence="hnd-b")
    st = n.act("status", {})
    assert (st["fence"], st["cleared"]) == ("hnd-b", True)
    assert n.act("signal", {"sig": "KILL", "fence": "hnd-0"}) == {"refused": "stale_fence", "slice": 0} and _runs(n, t)


@pytest.mark.parametrize("args", [{"fence": ""}, {"fence": 7}, {"fence": "a b"}, {"next_fence": ""},
                                  {"next_fence": "hnd-b", "session": "a"}, {"next_fence": "hnd-a"}])
def test_a_reset_with_no_use_of_a_name_is_refused_and_nothing_is_done(make, args):
    n = make(2)
    n.act("reset", {"next_fence": "hnd-a"})
    t = _start(n, "sleep 60")
    assert "refused" in n.act("reset", {"fence": "hnd-a", **args})
    assert _runs(n, t) and n.slices[0].fence == "hnd-a"


@pytest.mark.parametrize("fails", ["raises", "leaves"])
def test_a_slice_that_a_reset_did_not_clear_takes_no_command_until_one_has(make, monkeypatch, fails):
    """The reset gave it its next holder first. Whether it then failed (no thread to look with) or left a process that
    would not end, the holder starts nothing among what is left: `status` says so, and another reset clears it."""
    n = make(2)
    n.act("reset", {"slice": 0, "next_fence": "hnd-a"})
    _out(n, 'echo x > "$TMPDIR/left"; echo "{\\"x\\": 1}" > "$HPCB_METRICS_FILE"', slice=0, fence="hnd-a")
    real = n._marked

    def marked(*a, **kw):
        if fails == "raises":
            raise RuntimeError("can't start new thread")
        return cp.Scan([2**22 + 1], 0)   # (a pid no machine has)

    with monkeypatch.context() as m:
        m.setattr(n, "_marked", marked)
        m.setattr(cp, "SETTLE_S", 0.0)
        if fails == "raises":
            with pytest.raises(RuntimeError):
                n.act("reset", {"slice": 0, "fence": "hnd-a", "next_fence": "hnd-b"})
        else:
            assert n.act("reset", {"slice": 0, "fence": "hnd-a", "next_fence": "hnd-b"})["running"] == 1
    assert n._marked == real
    run = {"slice": 0, "session": "a", "command": "echo x", "fence": "hnd-b"}
    assert n.act("run", run) == {"refused": "not_cleared", "slice": 0}
    assert [(s["fence"], s["cleared"]) for s in n.act("status", {})["slices"]] == [("hnd-b", False), (None, True)]
    assert _out(n, "echo x", slice=1) == "x\n"
    assert n.act("reset", {"slice": 0, "fence": "hnd-b"})["running"] == 0
    assert _out(n, 'ls "$TMPDIR"; ls "$HPCB_METRICS_DIR"', slice=0, fence="hnd-b") == ""


def _uncleared(n: cp.Node, monkeypatch: pytest.MonkeyPatch, args: dict[str, Any]) -> None:
    """A reset that leaves a process running (a pid no machine has), whatever else this node's other threads do."""
    me, real = threading.current_thread(), n._marked
    with monkeypatch.context() as m:
        m.setattr(n, "_marked", lambda *a, **kw: cp.Scan([2**22 + 1], 0) if threading.current_thread() is me
                  else real(*a, **kw))
        m.setattr(cp, "SETTLE_S", 0.0)
        assert n.act("reset", args)["running"] == 1


@pytest.mark.parametrize("slices", [1, 2])
def test_a_reset_that_ends_after_a_newer_one_failed_does_not_open_the_slice(make, monkeypatch, slices):
    """Two hand-overs overlap: the first found nothing running and is at the slice's files when the second starts, and
    leaves a process. The first one's end says nothing of what the second left: the newest holder starts nothing."""
    n = make(slices)
    cleaning, go = threading.Event(), threading.Event()
    real = n._clean

    def clean(slice_idx: int) -> None:
        if threading.current_thread() is first:
            cleaning.set()
            assert go.wait(20)
        real(slice_idx)

    monkeypatch.setattr(n, "_clean", clean)
    said: list[dict[str, Any]] = []
    first = threading.Thread(target=lambda: said.append(n.act("reset", {"next_fence": "hnd-a"})))
    first.start()
    try:
        assert cleaning.wait(20)
        _uncleared(n, monkeypatch, {"fence": "hnd-a", "next_fence": "hnd-b"})
    finally:
        go.set()
        first.join(20)
    assert said[0]["running"] == 0 and n.slices[0].clearing == 0
    run = {"session": "a", "command": "echo x", "fence": "hnd-b"}
    assert n.act("run", run) == {"refused": "not_cleared", "slice": 0} and not n.slices[0].cleared
    assert n.act("reset", {"fence": "hnd-b"})["running"] == 0
    assert _out(n, "echo x", fence="hnd-b") == "x\n"


def test_a_whole_node_whose_hand_over_failed_is_its_holder_s_after_another_reset(make, monkeypatch):
    n = make(1)
    Path(*n.metrics_at).write_text("[]")
    _uncleared(n, monkeypatch, {"next_fence": "hnd-a"})
    no = {"refused": "not_cleared", "slice": 0}
    run = {"session": "a", "command": "echo x", "fence": "hnd-a"}
    assert n.act("run", run) == no and n.act("status", {})["cleared"] is False
    n.act("reset", {"fence": "hnd-a", "session": "a"})       # one session's says nothing of the rest
    assert n.act("run", run) == no
    assert n.act("reset", {"fence": "hnd-a"})["running"] == 0
    assert _out(n, "echo x", fence="hnd-a") == "x\n" and n.act("status", {})["cleared"] is True
    Path(*n.metrics_at).write_text("[]")
    n.act("reset", {"fence": "hnd-a"})                       # clear: the reset it always was, which keeps its files
    assert Path(*n.metrics_at).exists()


def test_a_run_refused_for_a_slice_not_cleared_makes_no_directory(make, monkeypatch, tmp_path):
    n = make(2)
    _uncleared(n, monkeypatch, {"slice": 0, "next_fence": "hnd-a"})
    got = n.act("run", {"slice": 0, "session": "a", "command": "echo x", "fence": "hnd-a", "result": "sub/dir/out"})
    assert got == {"refused": "not_cleared", "slice": 0} and not (tmp_path / "job/sub").exists()


@pytest.mark.parametrize("slices", [1, 2])
def test_a_holder_that_comes_back_does_not_find_its_earlier_requests(make, slices):
    n = make(slices)
    n.act("reset", {"next_fence": "hnd-a"})
    old = _start(n, "echo x", fence="hnd-a", request="r1")
    others = [_start(n, "echo x", slice=i, request="r1") for i in range(1, slices)]
    assert all(n.act("poll", {"ticket": ticket, "wait_s": 20})["state"] == "exited" for ticket in others)
    n.act("reset", {"fence": "hnd-a"})
    assert _start(n, "echo x", fence="hnd-a", request="r1") == old    # still its holder: the same request
    n.act("reset", {"fence": "hnd-a", "next_fence": "hnd-b"})
    n.act("reset", {"fence": "hnd-b", "next_fence": "hnd-a"})
    assert _start(n, "echo x", fence="hnd-a", request="r1") != old
    assert [_start(n, "echo x", slice=i, request="r1") for i in range(1, slices)] == others   # the other slice's stand


@pytest.mark.parametrize("sent", ["signal", "reset"])
def test_a_signal_let_in_before_the_slice_changed_hands_never_reaches_the_next_holder_s_work(make, monkeypatch, sent):
    """The race of 2026-12-08: a slow give-back's TERM found the next holder's command. The call is let in, and is held
    where it looks for what was detached until the slice is another's: what it then finds is let be."""
    n = make(2)
    n.act("reset", {"slice": 0, "next_fence": "hnd-a"})
    looking, go, found = threading.Event(), threading.Event(), []
    real = n._marked

    def slow(*a, **kw):
        if threading.current_thread() is not late:
            return real(*a, **kw)
        looking.set()
        assert go.wait(20)
        return cp.Scan(list(found), 0)

    monkeypatch.setattr(n, "_marked", slow)
    args = {"slice": 0, "fence": "hnd-a", "sig": "KILL"}
    said: list[dict[str, Any]] = []
    late = threading.Thread(target=lambda: said.append(n.act(sent, args)))
    late.start()
    assert looking.wait(20)
    if sent == "reset":   # until it is over no command starts there, its next holder's neither
        assert n.act("run", {"slice": 0, "session": "a", "command": "echo x"}) == {"refused": "not_cleared", "slice": 0}
        assert _out(n, "echo x", slice=1) == "x\n"
    n.act("reset", {"slice": 0, "fence": "hnd-a", "next_fence": "hnd-b"})
    if sent == "reset":   # cleared, but the late one has yet to take the slice's files away
        assert n.act("run", {"slice": 0, "session": "a", "command": "echo x", "fence": "hnd-b"})["refused"] == "not_cleared"
    theirs = subprocess.Popen(["sleep", "60"], start_new_session=True)   # what the next holder detached
    try:
        found.append(theirs.pid)
        monkeypatch.setattr(cp, "SETTLE_S", 0.0)
        go.set()
        late.join(20)
        assert said and theirs.poll() is None, said
        assert _out(n, "echo mine", slice=0, fence="hnd-b") == "mine\n"   # and the slice takes commands again
    finally:
        theirs.kill()
        theirs.wait()


def test_runs_sent_as_a_slice_changes_hands_are_the_last_holder_s_and_gone_or_refused(make):
    """A holder that goes on sending while its slice is given back: each run is let in before, and killed, or refused.
    None of its commands is left in the next holder's slice."""
    n = make(2)
    n.act("reset", {"slice": 0, "next_fence": "hnd-0"})
    for turn in range(5):
        mine, after = f"hnd-{turn}", f"hnd-{turn + 1}"
        said: list[dict[str, Any]] = []
        over = threading.Event()

        def send(mine: str = mine, said: list[dict[str, Any]] = said, over: threading.Event = over) -> None:
            i = 0
            while not over.is_set():
                i += 1
                said.append(n.act("run", {"slice": 0, "session": f"s{i % 3}", "command": "sleep 60", "fence": mine}))

        t = threading.Thread(target=send)
        t.start()
        _until(lambda said=said: any("ticket" in s for s in said), "nothing was let in")
        got = n.act("reset", {"slice": 0, "fence": mine, "next_fence": after})
        at = len(said)
        _until(lambda said=said, at=at: len(said) > at + 2, "it sends no more")
        over.set()
        t.join(20)
        assert got["running"] == 0 and got["killed"] >= 1, got
        assert said[-1] == {"refused": "stale_fence", "slice": 0}
        assert n.work(0) == (0, 0) and n.slices[0].fence == after


# ---- its samples and its services ------------------------------------------------------------------------------------

async def test_each_slice_s_own_numbers_are_in_the_node_s_sample(make, monkeypatch):
    n = make(3)

    async def sampled(*_: Any) -> dict[str, Any]:
        return {"period_s": 60, "unknown": ["gpu"]}

    monkeypatch.setattr(cp, "sampled", sampled)
    monkeypatch.setattr(cp, "_DROP_INS", cp.DropIns())
    sampler: Any = None
    assert await cp.sampled_whole(sampler, n, 60) == {"period_s": 60, "unknown": ["gpu"]}   # none has written any
    for i in (0, 2):
        Path(*n.metrics_of(i)).write_text(json.dumps({"loss": i + 0.5}))
    body = await cp.sampled_whole(sampler, n, 60)
    ev = n.sample_event(body)
    assert ev is not None and "custom" not in ev and ev["unknown"] == ["gpu"]
    assert [(r["slice"], r["custom"]) for r in ev["custom_slices"]] == [(0, {"loss": 0.5}), (2, {"loss": 2.5})]
    assert all(r["custom_age_s"] >= 0 for r in ev["custom_slices"])
    Path(*n.metrics_of(1)).write_text("not json")            # one's is no use: said, and the others' are there
    n.act("reset", {"slice": 0})
    body = await cp.sampled_whole(sampler, n, 60)
    assert [r["slice"] for r in body["custom_slices"]] == [2] and body["unknown"] == ["gpu", "custom"]
    monkeypatch.setattr(cp, "CUSTOM_SLICES_BYTES", 10)       # what does not fit is not sent, and said
    assert await cp.sampled_whole(sampler, n, 60) == {"period_s": 60, "unknown": ["gpu", "custom"]}


async def test_the_slices_numbers_fit_their_bound_to_the_byte(make, monkeypatch):
    n = make(3)
    monkeypatch.setattr(cp, "_DROP_INS", cp.DropIns())
    for i in range(3):
        at = Path(*n.metrics_of(i))
        at.write_text(json.dumps({"loss": i + 0.5}))
        os.utime(at, (time.time() + 3600,) * 2)              # (its age is 0.0 throughout)
    rows = (await cp.sliced_metrics(n))["custom_slices"]
    whole = len(json.dumps(rows))
    monkeypatch.setattr(cp, "CUSTOM_SLICES_BYTES", whole)
    assert await cp.sliced_metrics(n) == {"custom_slices": rows}
    monkeypatch.setattr(cp, "CUSTOM_SLICES_BYTES", whole - 1)
    assert await cp.sliced_metrics(n) == {"custom_slices": rows[:2], "unknown": ["custom"]}
    monkeypatch.setattr(cp, "CUSTOM_SLICES_BYTES", len(json.dumps(rows[:1])) - 1)
    assert await cp.sliced_metrics(n) == {"unknown": ["custom"]}


async def test_hpc_bridge_takes_a_sliced_node_s_sample_and_services_as_a_node_s(make, monkeypatch):
    """What the ledger keeps of both, as they come over the wire: a slice's own numbers and services with its slice."""
    n = make(3)
    monkeypatch.setattr(cp, "_DROP_INS", cp.DropIns())
    for i in range(3):
        Path(*n.metrics_of(i)).write_text(json.dumps({"loss": i + 0.5}))
    sent = n.sample_event({"period_s": 60, "load1": 2.5, "unknown": ["gpu"], **await cp.sliced_metrics(n)})
    assert sent is not None and len(sent["custom_slices"]) == 3
    kept = telemetry.clean_sample(json.loads(json.dumps(sent)))
    assert kept is not None and "custom" not in kept and kept["custom_slices"] == sent["custom_slices"]
    assert telemetry.own_numbers(kept)[0] == {f"slice{i}.loss": i + 0.5 for i in range(3)}
    assert telemetry.own_numbers(kept, {1})[0] == {"loss": 1.5}
    assert [kept[k] for k in ("agent", "node", "seq", "host", "load1", "unknown")] == [n.id, 1, sent["seq"], "h1", 2.5,
                                                                                       ["gpu"]]

    each = [{"name": f"m{i}{k}", "port": 20000 + 100 * i + k, "protocol": "http", "ready": True, "listening": True,
             "loopback_only": False, "slice": i} for i in range(3) for k in range(services.SERVICES_A_NODE)]
    over = {**each[0], "name": "one-more"}
    for of, unread in ((each, None), ([*each, over], True)):   # one more than it keeps of a slice: said
        event = n.services_event({"services": of, "fabric_host": FABRIC})
        assert event is not None
        got = services.clean_services(json.loads(json.dumps(event)))
        assert got is not None and (got["agent"], got["node"], got["fabric_host"]) == (n.id, 1, FABRIC)
        assert [(s["name"], s["port"], s["slice"]) for s in got["services"]] == [
            (s["name"], s["port"], s["slice"]) for s in each]
        assert got.get("unread") is unread


async def test_the_services_of_every_slice_are_one_list_and_a_reset_takes_its_own_away(make, monkeypatch):
    monkeypatch.setattr(cp, "listeners", dict)
    n, said = make(2), []

    async def send(body: dict[str, Any]) -> bool:
        said.append(n.services_event(body))
        return True

    async def look() -> None:
        ads.turn(send)
        assert ads._task is not None
        await asyncio.wait_for(ads._task, 30)

    def services() -> list[tuple[int, str, int]]:
        return [(s["slice"], s["name"], s["port"]) for s in said[-1]["services"]]

    ads = cp.Advertiser(n, cp.DropIns())
    await look()
    assert said == []                                        # never a file: never a word
    for i in range(2):
        Path(*n.services_of(i)).write_text(json.dumps([{"name": "model", "port": 20000 + 100 * i}]))
    await look()
    assert services() == [(0, "model", 20000), (1, "model", 20100)] and said[-1]["fabric_host"] == FABRIC
    await look()
    assert len(said) == 1                                    # nothing new
    real = cp.see_services
    monkeypatch.setattr(cp, "see_services", lambda at, was: None if at == n.services_of(1) else real(at, was))
    n.act("reset", {"slice": 0})
    await look()
    assert len(said) == 1                                    # the other's cannot be looked at now: the list stands
    monkeypatch.setattr(cp, "see_services", real)
    await look()
    assert services() == [(1, "model", 20100)] and len(said) == 2
    n.act("reset", {"slice": 1})
    await look()
    assert said[-1]["services"] == [] and len(said) == 3


@pytest.mark.parametrize("slices", [1, 2])
async def test_a_service_is_said_with_its_holders_name_and_never_with_the_next_ones(make, monkeypatch, slices):
    """hpc-bridge lists a service while the one it names holds the slice. A look can fall anywhere in a hand-over: what
    the last holder's file says is never said as the next one's."""
    monkeypatch.setattr(cp, "listeners", dict)
    n, real = make(slices), cp.see_services
    ads = cp.Advertiser(n, cp.DropIns())

    async def said() -> list[tuple[str | None, str]]:
        body = await ads._body()
        return [(s.get("fence"), s["name"]) for s in (body or {"services": []})["services"] if not s.get("slice")]

    def write(name: str) -> None:
        Path(*n.services_of(0)).write_text(json.dumps([{"name": name, "port": 20000}]))

    write("nobodys")
    assert await said() == [(None, "nobodys")]                  # (no holder was ever named to it)
    n.act("reset", {"slice": 0, "next_fence": "hnd-a"})
    write("of-a")
    assert await said() == [("hnd-a", "of-a")]
    during: list[Any] = []

    def clean(slice_idx: int) -> None:                          # mid-reset: hnd-b holds it, hnd-a's file is still there
        assert n.slices[0].fence == "hnd-b" and Path(*n.services_of(0)).exists()
        during.append(ads._holders())
        cp.Node._clean(n, slice_idx)

    monkeypatch.setattr(n, "_clean", clean)
    n.act("reset", {"slice": 0, "fence": "hnd-a", "next_fence": "hnd-b"})
    assert during == [{} if slices == 1 else {1: None}] and await said() == []
    monkeypatch.undo()
    monkeypatch.setattr(cp, "listeners", dict)
    write("of-b")

    def handed_over(at: tuple[str, str], was: Any) -> Any:      # …and the whole hand-over while the file is read
        got = real(at, was)
        if at == n.services_of(0) and n.slices[0].fence == "hnd-b":
            n.act("reset", {"slice": 0, "fence": "hnd-b", "next_fence": "hnd-c"})
        return got

    monkeypatch.setattr(cp, "see_services", handed_over)
    assert await said() == [("hnd-b", "of-b")]                  # its own last holder's: hnd-c is not told of it
    monkeypatch.setattr(cp, "see_services", real)
    assert await said() == []


# ---- the processes themselves, on Linux ------------------------------------------------------------------------------

def _status(pid: int, field: str) -> str:
    return next(ln.split(":", 1)[1].strip() for ln in Path(f"/proc/{pid}/status").read_text().splitlines()
                if ln.startswith(field + ":"))


def _alive(pid: int) -> bool:
    try:
        return Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()[0] not in "ZX"
    except (FileNotFoundError, ProcessLookupError):
        return False


SERVER = """
import json, os, socket
s = socket.create_server(("0.0.0.0", 0))
open(os.environ["HPCB_SERVICES_FILE"], "w").write(json.dumps([{"name": "db", "port": s.getsockname()[1]}]))
open(os.environ["HPCB_METRICS_FILE"], "w").write(json.dumps({"loss": 0.25}))
open(os.environ["TMPDIR"] + "/server", "w").write(str(os.getpid()))
while True:
    s.accept()[0].close()
"""


@linux
@pytest.mark.slow
@pytest.mark.parametrize("wrapped", [False, True])
async def test_four_slices_of_a_real_node_are_apart_and_a_reset_clears_one(make, tmp_path, monkeypatch, wrapped):
    """Live servers and detached workers in two of a node's four slices: each process on its own slice's CPUs, the first
    the kernel would kill for memory; then one slice is reset, and nothing of the other's is touched."""
    before = cp.usable_cpus()
    if len(before) < 4:
        pytest.skip("four slices need four CPUs")
    monkeypatch.setattr(cp, "_FABRIC", {None: "127.0.0.1"})
    n = make(4)
    assert [s["cpus"] for s in n.act("status", {})["slices"]] == [len(s.cpus) for s in n.slices]
    server = tmp_path / "server.py"
    server.write_text(SERVER)
    lead: dict[int, int] = {}
    worker: dict[int, int] = {}
    for i in (0, 1):
        t = _start(n, 'setsid nohup sleep 300 > /dev/null 2>&1 & echo $! > "$TMPDIR/worker"; '
                      f'exec {shlex.quote(sys.executable)} {shlex.quote(str(server))}', slice=i, wrapped=wrapped)
        tmp = Path(n._tmp(i))
        _until(lambda tmp=tmp: (tmp / "server").exists() and (tmp / "server").read_text(), "no server")
        lead[i], worker[i] = int((tmp / "server").read_text()), int((tmp / "worker").read_text())
        # (its process is there a moment before setsid gives it a session of its own)
        _until(lambda i=i: os.getsid(worker[i]) != os.getsid(lead[i]), "the worker has no session of its own")
        assert _runs(n, t)
    assert cp.usable_cpus() == before and _status(os.getpid(), "Cpus_allowed_list") != _status(lead[0], "Cpus_allowed_list")
    for i in (0, 1):
        for pid in (lead[i], worker[i]):
            assert tuple(cp.cpu_ids(_status(pid, "Cpus_allowed_list")) or ()) == n.slices[i].cpus
            score = int(Path(f"/proc/{pid}/oom_score_adj").read_text())
            assert score >= 500 or not os.access("/proc/self/oom_score_adj", os.W_OK), score
    assert not set(n.slices[0].cpus) & set(n.slices[1].cpus)
    st = n.act("status", {})
    assert st["running"] == 4 and [s["running"] for s in st["slices"]] == [2, 2, 0, 0]
    assert (n.work(0), n.work(1), n.work(2)) == ((2, 0), (2, 0), (0, 0))

    ads, said = cp.Advertiser(n, cp.DropIns()), []

    async def services() -> list[tuple[int, bool]]:
        async def send(body: dict[str, Any]) -> bool:
            said.append(body)
            return True

        ads.turn(send)
        assert ads._task is not None
        await asyncio.wait_for(ads._task, 30)
        return [(s["slice"], s["listening"]) for s in said[-1]["services"]]

    assert await services() == [(0, True), (1, True)]
    got = await asyncio.to_thread(n.act, "reset", {"slice": 0})
    assert (got["killed"], got["running"], got["unread"]) == (2, 0, 0), got
    assert not _alive(lead[0]) and not _alive(worker[0])
    assert list(Path(n._tmp(0)).iterdir()) == []
    assert not Path(*n.metrics_of(0)).exists() and not Path(*n.services_of(0)).exists()
    assert _alive(lead[1]) and _alive(worker[1])
    assert {p.name for p in Path(n._tmp(1)).iterdir()} == {"server", "worker"}
    assert json.loads(Path(*n.metrics_of(1)).read_text()) == {"loss": 0.25}
    assert await services() == [(1, True)] and n.work(1) == (2, 0)
    assert n.act("signal", {"slice": 1, "sig": "TERM"})["signalled"] == 2   # its detached one with it
    _until(lambda: not _alive(lead[1]) and not _alive(worker[1]), "a signal missed its slice's work")


@linux
@pytest.mark.slow
def test_a_reset_kills_what_a_detached_program_goes_on_starting(make):
    """One look and one kill miss a process that is started in between: five tries in ten, with this one."""
    n = make(2)
    n.act("reset", {"slice": 0, "next_fence": "hnd-0"})
    for turn in range(10):
        _out(n, "setsid bash -c 'while :; do sleep 100 & sleep 0.005; done' > /dev/null 2>&1 & sleep 0.2", slice=0,
             fence=f"hnd-{turn}")
        got = n.act("reset", {"slice": 0, "fence": f"hnd-{turn}", "next_fence": f"hnd-{turn + 1}"})
        assert (got["running"], got["unread"]) == (0, 0) and n.work(0) == (0, 0), (turn, got)


@linux
@pytest.mark.slow
def test_a_late_signal_does_not_reach_what_the_next_holder_detached(make):
    n = make(2)
    n.act("reset", {"slice": 0, "next_fence": "hnd-a"})
    n.act("reset", {"slice": 0, "fence": "hnd-a", "next_fence": "hnd-b"})
    pid = int(_out(n, "setsid sleep 300 > /dev/null 2>&1 & echo $!", slice=0, fence="hnd-b"))
    assert n.act("signal", {"slice": 0, "sig": "KILL", "fence": "hnd-a"})["refused"] == "stale_fence"
    assert n.act("signal", {"slice": 1, "sig": "KILL"})["signalled"] == 0 and n.act("reset", {"slice": 1})["killed"] == 0
    assert _alive(pid) and n.work(0) == (1, 0)
    os.kill(pid, signal.SIGKILL)


@linux
def test_a_slice_is_not_held_to_a_cpu_that_went_away_and_its_command_runs(make, monkeypatch, caplog):
    n = make(2)
    n.slices[0].cpus = (4095,)
    assert _out(n, "echo ran", slice=0) == "ran\n"
    assert "not held to its CPUs: EINVAL" in caplog.text
