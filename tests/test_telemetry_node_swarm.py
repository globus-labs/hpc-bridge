"""The node program's side of two gaps the Aurora scale scenarios found (vault `Planned/Node telemetry.md` §1, §7;
`Modules/counterpart.md`; made-up ids and hosts only):

1. **GPUs nvidia-smi cannot read are unknown, never "none".** The sampler asked only nvidia-smi, so a node with GPUs
   and no nvidia-smi — Aurora: six Intel GPUs a node — read "no GPUs, nothing unknown", and the CPU-idle rule took its
   GPUs for quiet: a job keeping its GPUs busy from a few CPU cores (one core is 0.5 % of 208) was flagged idle while
   billed. Now, with no nvidia-smi, the sampler looks for a GPU's DRM device under /sys/class/drm (its PCI vendor:
   Intel, AMD, NVIDIA): one there makes the GPU reading unknown. A node with no GPU device (a BMC's display is none)
   still reads "no GPUs". NVIDIA nodes are read as before.
2. **A swarm's counterpart samples its node**, as a steward does: at counterpart.json's period, under the same
   opt-out (an install that leaves `telemetry_s` out stops it within a tick), into the swarm's mailbox, once, never
   resent — each sample in a steward's sample's shape plus the swarm and the node's index (`Node.sample_event`,
   `counterpart.swarm_samples`), every GPU of the node the job's (a swarm holds its nodes whole). The sampler runs on
   the counterpart's event loop and never takes the Node's RLock there (review round 1 of #403, C2: an action holding
   it froze the whole loop).

Only the standard library and the node program are imported (and tests/test_telemetry_node.py's world), so the file
also runs in the fake node container (`--noconftest`), as the gate's Linux run does. /sys is a tree under tmp; no
command is put on any PATH (nvidia-smi is a callable handed in).
"""
from __future__ import annotations

import asyncio
import itertools
import json
import os
import sys
import threading
import time
import uuid
from pathlib import Path

import pytest

from hpc_bridge import counterpart as cp
from tests.test_telemetry_node import FOUR, JOB_PID, V2_LINE, _drop, _no_sample_threads, _w, _world

INTEL, AMD, NVIDIA, ASPEED, MATROX = "0x8086", "0x1002", "0x10de", "0x1a03", "0x102b"


def _drm(root: Path, cards: dict[str, str]) -> str:
    """A /sys tree whose class/drm holds `cards` (name → PCI vendor), each as the kernel lays it out (a device link
    is a directory here: what is read is its `vendor`), plus a connector beside the first card (never a device)."""
    sysfs = root / "sys"
    drm = sysfs / "class" / "drm"
    drm.mkdir(parents=True, exist_ok=True)
    for name, vendor in cards.items():
        _w(drm / name / "device" / "vendor", vendor + "\n")
    if cards:
        first = sorted(cards)[0]
        _w(drm / f"{first}-HDMI-A-1" / "device" / "vendor", NVIDIA + "\n")   # a connector: never read as a device
    (drm / "version").write_text("drm 1.1.0 20060810\n")
    return str(sysfs)


def _sampler(tmp_path: Path, cards: dict[str, str], *, smi: str | None = None, me_line: str = V2_LINE,
             env: dict[str, str] | None = None):
    """tests/test_telemetry_node.py's world (the job's cgroup this process's own unless `me_line` says otherwise) on a
    node whose DRM devices are `cards`; nvidia-smi present (answering `smi`) only when `smi` is given."""
    s, *_ = _world(tmp_path, me_line=me_line, gpus=smi, env=env)
    s.sys = _drm(tmp_path, cards)
    return s


# ---- 1. GPUs nvidia-smi cannot read ----------------------------------------------------------------------------------

AURORA = {f"card{i}": INTEL for i in range(6)} | {f"renderD{128 + i}": INTEL for i in range(6)} | {"card6": ASPEED}


def test_intel_gpus_with_no_nvidia_smi_read_unknown_never_none(tmp_path):
    s = _sampler(tmp_path, AURORA)
    assert s.which("nvidia-smi") is None
    assert s.gpu_devices() is True
    assert s.gpus(30.0) == (None, True)                                  # unknown: not "no GPUs"
    for whole in (True, False):                                          # a swarm's node, and a job's own cgroup
        got = s.sample(JOB_PID, 60.0, whole_node=whole)
        assert got["gpus"] is None and "gpu" in got["unknown"], (whole, got)


def test_another_job_s_view_of_a_node_with_intel_gpus_is_unknown_too(tmp_path):
    s = _sampler(tmp_path, AURORA, me_line="0::/user.slice/other\n")    # the node's process carried by another job
    assert "gpu" in s.sample(JOB_PID, 60.0)["unknown"]


@pytest.mark.parametrize("vendor", [AMD, NVIDIA])
def test_any_gpu_maker_s_device_with_no_reader_is_unknown(tmp_path, vendor):
    s = _sampler(tmp_path, {"card0": ASPEED, "card1": vendor})
    assert s.sample(JOB_PID, 60.0, whole_node=True)["unknown"] == ["gpu"]


@pytest.mark.parametrize("cards", [{}, {"card0": ASPEED}, {"card0": MATROX, "renderD128": "garbage"}],
                         ids=["no-drm-device", "a-bmc-display", "a-bmc-and-an-unreadable-vendor"])
def test_a_cpu_only_node_still_reads_no_gpus_and_nothing_unknown(tmp_path, cards):
    s = _sampler(tmp_path, cards)
    assert s.gpu_devices() is False
    got = s.sample(JOB_PID, 60.0, whole_node=True)
    assert got["gpus"] is None and "gpu" not in got["unknown"], got


def test_a_node_whose_sys_cannot_be_read_says_nothing_of_gpus(tmp_path):
    s = _sampler(tmp_path, {})
    s.sys = str(tmp_path / "no-such-sys")
    assert s.gpu_devices() is False and s.gpus(30.0) == (None, False)


def test_nvidia_gpus_are_still_read_by_nvidia_smi(tmp_path):
    s = _sampler(tmp_path, {f"card{i}": NVIDIA for i in range(4)}, smi=FOUR)
    got = s.sample(JOB_PID, 60.0, whole_node=True)
    assert [g["util"] for g in got["gpus"]] == [10.0, 20.0, 30.0, 40.0] and "gpu" not in got["unknown"]


def test_the_devices_are_read_once(tmp_path):
    s = _sampler(tmp_path, AURORA)
    assert s.gpu_devices() is True
    for name in AURORA:   # gone from the tree: the sampler's answer stands (devices do not come and go under a job)
        (tmp_path / "sys" / "class" / "drm" / name / "device" / "vendor").unlink()
    assert s.gpu_devices() is True


def test_at_most_drm_entries_max_are_looked_at(tmp_path, monkeypatch):
    monkeypatch.setattr(cp, "DRM_ENTRIES_MAX", 3)
    s = _sampler(tmp_path, {f"card{i}": ASPEED for i in range(3)} | {"card9": INTEL})
    assert s.gpu_devices() is False                     # the fourth (sorted) is past the bound: nothing more is read


# ---- 2. a swarm's counterpart samples its node ---------------------------------------------------------------------

BODY = {"period_s": 60.0, "ncpu": 208, "mem_total_mb": 1_100_000.0, "job_cpu_used": 1.0, "job_cpus": 208,
        "job_mem_mb": 4096.0, "job_mem_limit_mb": None, "job_oom_kills": 0, "gpus": None, "unknown": ["gpu"],
        "path": "/home/someone/secret", "cmdline": "python leak.py"}


def _node(tmp_path: Path, **kw) -> cp.Node:
    n = cp.Node(swarm_id="swm-0123456789ab", job_id="job-00000000aa01", node=kw.pop("node", 2), dir=str(tmp_path),
                dead_man_s=3600.0, deadline=kw.pop("deadline", 4e9), native="9000001.pbs-made-up", host="x9999c0s2b0n0",
                mailbox=str(uuid.uuid4()), **kw)
    n.id = str(uuid.uuid4())   # its Academy agent id (the clock loop sets it on the node)
    return n


def test_a_swarm_node_s_sample_is_a_steward_sample_keyed_to_its_job_and_node(tmp_path):
    n = _node(tmp_path)
    assert n.started()["seq"] == 1
    a, b = n.sample_event(BODY), n.sample_event(BODY)
    assert (a["seq"], b["seq"]) == (2, 3)                                # after its one `started`
    assert {k: a[k] for k in ("v", "kind", "agent", "record", "scheduler", "job", "task", "host", "swarm", "node")} == {
        "v": 1, "kind": "sample", "agent": n.id, "record": "job-00000000aa01", "scheduler": "pbs",
        "job": "9000001.pbs-made-up", "task": None, "host": "x9999c0s2b0n0", "swarm": "swm-0123456789ab", "node": 2}
    assert "path" not in a and "cmdline" not in a                        # only the sample's own fields
    assert set(a) - {"v", "kind", "agent", "seq", "t", "record", "scheduler", "job", "task", "host", "swarm",
                     "node"} <= set(cp.SAMPLE_FIELDS)
    assert len(json.dumps(a)) < 2048


def test_no_sample_once_the_counterpart_winds_down(tmp_path):
    n = _node(tmp_path)
    n.winding = ("dead_man", 1.0)
    assert n.sample_event(BODY) is None
    n.winding, n.stopped = None, True
    assert n.sample_event(BODY) is None


def test_a_swarm_node_samples_its_own_process_s_cgroup_and_holds_its_node_whole(tmp_path):
    n = _node(tmp_path)
    assert n.parent == os.getpid() and n.whole_node is True


@pytest.mark.parametrize(("argv", "utils"), [([], [10.0, 20.0, 30.0, 40.0]), (["--no-whole-node"], [20.0, 30.0])],
                         ids=["whole", "slice"])
async def test_a_node_of_a_slice_reports_the_gpus_the_scheduler_gave_its_job_and_no_other(tmp_path, argv, utils):
    """On a shared node whose nvidia-smi lists every GPU: a whole node's are all the job's; a slice's are the two the
    scheduler named, the others another job's. Its own CPU and memory are read either way."""
    kw = cp.parse_args(["--swarm", "swm-0123456789ab", "--job", "job-00000000aa01", "--node", "0", "--dir",
                        str(tmp_path), "--dead-man-s", "3600", "--deadline", "4e9", "--native", "9000001", *argv])
    n = cp.Node(**kw)
    s, *_ = _world(tmp_path, me_line=V2_LINE, gpus=FOUR, env={
        "SLURM_JOB_ID": "9000001", "SLURM_JOB_GPUS": "1,2", "SLURM_GPUS_ON_NODE": "2"})
    n.parent = JOB_PID
    _no_sample_threads()
    got = await cp.sampled(s, n, 60.0)
    assert [g["util"] for g in got["gpus"]] == utils and got["unknown"] == [], got
    assert got["job_mem_mb"] is not None and "node_cpu_pct" not in got


def _config(tmp_path: Path, period: float | None) -> Path:
    path = tmp_path / "counterpart.json"
    cfg: dict = {"exchange": "https://exchange.example.invalid"}
    if period is not None:
        cfg["telemetry_s"] = period
    path.write_text(json.dumps(cfg))
    return path


async def _loop(node: cp.Node, sampler, path: Path, *, until, timeout: float = 10.0) -> list[dict]:
    """`swarm_samples` run until `until(pushed)` holds (or `timeout`), its pushes recorded; then shut down."""
    _no_sample_threads()   # (an earlier test's sampler holds the process's slots until its threads end)
    pushed: list[dict] = []
    shutdown = asyncio.Event()

    async def push(ev: dict) -> bool:
        pushed.append(ev)
        return True

    task = asyncio.ensure_future(cp.swarm_samples(node, push, shutdown, sampler=sampler, path=str(path)))
    loop = asyncio.get_running_loop()
    end = loop.time() + timeout
    while not until(pushed) and loop.time() < end and not task.done():
        await asyncio.sleep(0.02)
    shutdown.set()
    await asyncio.wait_for(task, 5.0)
    return pushed


@pytest.fixture
def fast(monkeypatch):
    """The process's ticks a moment apart (a real period is clamped to at least TELEMETRY_MIN_S)."""
    monkeypatch.setattr(cp, "until_tick", lambda period, now=None: 0.02)
    monkeypatch.setattr(cp, "TELEMETRY_LOOK_S", 0.05)


async def test_where_counterpart_json_names_a_period_the_swarm_role_pushes_samples(tmp_path, fast):
    s = _sampler(tmp_path, AURORA)
    n = _node(tmp_path)
    n.parent = JOB_PID                                    # its job's cgroup: the world's
    n.telemetry_s = 60.0
    got = await _loop(n, s, _config(tmp_path, 60.0), until=lambda p: len(p) >= 3)
    assert len(got) >= 3
    seqs = [e["seq"] for e in got]
    assert seqs == sorted(set(seqs)) and seqs[0] == 2     # one seq each, never resent
    for e in got:
        assert e["kind"] == "sample" and e["node"] == 2 and e["record"] == "job-00000000aa01"
        assert e["period_s"] == 60.0 and e["ncpu"] and "gpu" in e["unknown"]   # Aurora's GPUs: unknown
        assert "cgroup" not in e["unknown"] and e["job_cpus"] == 5               # the job's own cgroup, read


async def test_a_node_s_samples_carry_the_numbers_its_commands_write_and_only_its_own(tmp_path, fast):
    """Each sample reads the node's own file as it is then; what a command writes there that is no use costs the
    custom part, never the sample (a node with no file: nothing, and nothing unknown)."""
    s, n, other = _sampler(tmp_path, {}), _node(tmp_path), _node(tmp_path, node=3)
    for node in (n, other):
        node.parent, node.telemetry_s = JOB_PID, 60.0
    cfg = _config(tmp_path, 60.0)
    path = _drop(n, '{"loss": -0.5, "note": "text"}')
    got = await _loop(n, s, cfg, until=lambda p: len(p) >= 2)
    assert got and all(e["custom"] == {"loss": -0.5} and "custom" in e["unknown"] for e in got), got
    path.write_text('{"loss": -0.75}')
    [e, *_] = await _loop(n, s, cfg, until=lambda p: len(p) >= 1)
    assert e["custom"] == {"loss": -0.75} and e["custom_age_s"] >= 0 and "custom" not in e["unknown"]
    path.write_text("not JSON")
    [e, *_] = await _loop(n, s, cfg, until=lambda p: len(p) >= 1)
    assert "custom" not in e and "custom_age_s" not in e and "custom" in e["unknown"] and e["job_cpus"] == 5
    [e, *_] = await _loop(other, s, cfg, until=lambda p: len(p) >= 1)
    assert e["node"] == 3 and "custom" not in e and "custom" not in e["unknown"]


async def test_with_no_period_the_swarm_role_samples_nothing_and_looks_again(tmp_path, fast):
    s = _sampler(tmp_path, {})
    n = _node(tmp_path)
    path = _config(tmp_path, None)
    got = await _loop(n, s, path, until=lambda p: False, timeout=0.4)
    assert got == []
    cfg = json.loads(path.read_text())                    # telemetry turned on by a later install: it starts
    path.write_text(json.dumps({**cfg, "telemetry_s": 60}))
    os.utime(path, ns=(1, 1))                             # (a new signature whatever the clock's grain)
    got = await _loop(n, s, path, until=lambda p: len(p) >= 1)
    assert got and got[0]["kind"] == "sample"


async def test_an_install_that_leaves_the_period_out_stops_it_within_a_tick(tmp_path, fast):
    s = _sampler(tmp_path, {})
    n = _node(tmp_path)
    n.telemetry_s = 60.0
    path = _config(tmp_path, 60.0)
    pushed: list[dict] = []
    shutdown = asyncio.Event()

    async def push(ev: dict) -> bool:
        pushed.append(ev)
        if len(pushed) == 2:   # the opt-out lands: counterpart.json rewritten without `telemetry_s`
            path.write_text(json.dumps({"exchange": "https://exchange.example.invalid"}))
            os.utime(path, ns=(2, 2))
        return True

    task = asyncio.ensure_future(cp.swarm_samples(n, push, shutdown, sampler=s, path=str(path)))
    for _ in range(1000):                                 # (a loaded runner: generous)
        if len(pushed) >= 2:
            break
        await asyncio.sleep(0.02)
    for _ in range(20):                                   # several of its ticks more
        await asyncio.sleep(0.02)
    shutdown.set()
    await asyncio.wait_for(task, 10.0)
    assert len(pushed) == 2                               # none after it


async def test_the_loop_ends_with_its_node_and_a_failing_push_is_never_resent(tmp_path, fast):
    s = _sampler(tmp_path, {})
    n = _node(tmp_path)
    n.telemetry_s = 60.0
    path = _config(tmp_path, 60.0)
    tries: list[int] = []
    shutdown = asyncio.Event()

    async def push(ev: dict) -> bool:
        tries.append(ev["seq"])
        if len(tries) == 3:
            n.stopped = True   # its dead-man switch ran: no more
        return False           # never reached the exchange

    await asyncio.wait_for(cp.swarm_samples(n, push, shutdown, sampler=s, path=str(path)), 30.0)
    assert tries == sorted(set(tries)) and len(tries) == 3   # each a new seq: the failed one is never sent again


async def test_a_sampler_that_raises_is_never_the_counterpart_s_end(tmp_path, fast, monkeypatch):
    s = _sampler(tmp_path, {})
    n = _node(tmp_path)
    n.telemetry_s = 60.0                                  # what run_swarm read from counterpart.json at its start
    path = _config(tmp_path, 60.0)

    def broken(*_a, **_kw):
        raise RuntimeError("a wedged reader")

    monkeypatch.setattr(s, "sample", broken)
    got = await _loop(n, s, path, until=lambda p: len(p) >= 2)
    assert got and all(e["unknown"] == ["sample"] for e in got)


class _Quick:
    """A stand-in sampler that answers at once: what is measured is the event loop, never the sample."""

    def sample(self, pid, period, whole_node=False):
        return {"period_s": period, "unknown": []}


async def test_a_held_node_lock_never_freezes_the_counterpart_s_event_loop(tmp_path, monkeypatch):
    """Review round 1 of #403 (C2): the sample's `seq` was taken under the Node's RLock ON THE EVENT LOOP — the lock an
    action holds while it writes the shared filesystem and starts a command (`run`), kills and waits on commands
    (`reset`, `_stop`: up to 5 s each), or scans /proc (`renew`, `status`: `running` → `_marked`, which a process in
    uninterruptible sleep can hang). While one held it, the whole loop froze — Academy's listener and heartbeat, the
    clock, every answer —, on the lead counterpart too, whose exit ends the job. The sampler now never takes that lock:
    a loop beside it keeps its beat, and samples keep coming."""
    monkeypatch.setattr(cp, "until_tick", lambda period, now=None: 0.05)
    path = _config(tmp_path, 60.0)
    n = _node(tmp_path, node=0, lead=True)
    n.telemetry_s = 60.0
    hold_s = 2.0
    held = threading.Event()

    def an_action_holding_the_lock() -> None:   # e.g. reset() waiting on a command stuck in D state
        with n._lock:
            held.set()
            time.sleep(hold_s)

    beats: list[float] = []
    shutdown = asyncio.Event()

    async def heartbeat() -> None:   # stands for Academy's listener, heartbeat and the clock loop, on the same loop
        while not shutdown.is_set():
            beats.append(time.monotonic())
            await asyncio.sleep(0.02)

    pushed: list[dict] = []

    async def push(ev: dict) -> bool:
        pushed.append(ev)
        return True

    hb = asyncio.ensure_future(heartbeat())
    threading.Thread(target=an_action_holding_the_lock, daemon=True).start()
    assert held.wait(5.0)
    task = asyncio.ensure_future(cp.swarm_samples(n, push, shutdown, sampler=_Quick(), path=str(path)))
    await asyncio.sleep(hold_s + 0.5)
    shutdown.set()
    await asyncio.wait_for(task, 10.0)
    await hb
    gaps = [b - a for a, b in itertools.pairwise(beats)]
    assert len(pushed) >= 2, pushed                       # sampling went on while the action held the lock
    assert max(gaps) < 0.5, f"the event loop froze for {max(gaps):.2f} s while an action held the node's lock"
    assert [e["seq"] for e in pushed] == list(range(2, 2 + len(pushed)))   # one seq each, still


def test_the_sample_s_seq_is_never_taken_under_the_node_s_lock(tmp_path):
    """The same rule without a clock: with the Node's RLock held by another thread, `sample_event` answers at once."""
    n = _node(tmp_path)
    held, release = threading.Event(), threading.Event()

    def hold() -> None:
        with n._lock:
            held.set()
            release.wait(10.0)

    t = threading.Thread(target=hold, daemon=True)
    t.start()
    assert held.wait(5.0)
    try:
        t0 = time.monotonic()
        ev = n.sample_event(BODY)
        assert ev is not None and time.monotonic() - t0 < 0.5
    finally:
        release.set()
        t.join(5.0)


# ---- Linux: the real thing -------------------------------------------------------------------------------------------

@pytest.mark.skipif(not sys.platform.startswith("linux"), reason="/proc and cgroups are Linux's")
async def test_on_linux_the_swarm_role_samples_the_real_node(tmp_path, fast):
    n = _node(tmp_path)
    n.telemetry_s = 60.0
    got = await _loop(n, cp.NodeSampler(which=lambda _n: None), _config(tmp_path, 60.0), until=lambda p: len(p) >= 2)
    assert len(got) >= 2
    e = got[-1]
    assert e["ncpu"] and e["mem_total_mb"] and "node" not in e["unknown"] and e["node"] == 2
    if "cgroup" in e["unknown"]:   # node-wide numbers in their place (a swarm's node is the job's alone)
        assert e["mem_used_mb"] is not None and e["load1"] is not None
    devices = Path("/sys/class/drm")
    has_gpu = devices.is_dir() and any(
        (p / "device" / "vendor").is_file() and (p / "device" / "vendor").read_text().strip() in (INTEL, AMD, NVIDIA)
        for p in devices.iterdir() if cp._DRM_DEVICE.match(p.name))
    assert ("gpu" in e["unknown"]) is has_gpu, (has_gpu, e["unknown"])
