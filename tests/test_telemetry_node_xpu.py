"""Stream C of the Aurora scale scenarios: Intel GPUs read by xpu-smi (vault `Planned/Node telemetry.md` §1, §7;
`Modules/counterpart.md`; made-up ids, paths and numbers only).

Before: a node with Intel GPUs and no nvidia-smi (Aurora: six a node, two tiles each) read its GPUs `unknown` — right
since #403, but the page could never judge whether they idled. Now, where the node has an Intel GPU device and no
nvidia-smi, the sampler finds xpu-smi — on the PATH, else the newest under Aurora's software tree (it is an environment
module there, never loaded: its absolute path works alone) — once a process, and reads every device with one
`xpu-smi dump -d -1 -m 0,18 -n 1`: utilisation % and memory used MiB a device. A dump takes about 6 s on Aurora, past
what a sample may wait, so it is NEVER waited on: a sample starts one and a later sample reads it.

What is pinned here:
- the dump's output as Intel's docs and source give it (xpu-smi 1.2.44 and 1.3.8: doc/smi_user_guide.md, the metric
  names in core/src/api/internal_dump_raw_data.cpp, the layout in cli/src/comlet_dump.cpp; 2.4.1: ial/cmn/cmd_dump.cpp
  and utility/table/table_builder.cpp) — read by place, metric 0's header name differing between versions; `N/A` is
  none, never 0; anything else a dump never prints reads as no reading. The format is checked against those, NOT yet
  against a real node: the S-run checklist carries that check;
- where xpu-smi is found, and found once;
- the read never waits: started by one read, read by a later one once it has ended; still running → no second start;
  past XPU_SMI_S → killed, unknown, and — still there — kept, none started while it lives; a dump that fails, or
  reads a GPU's utilisation N/A, is unknown and backed off GPU_BACKOFF_S; stale readings are unknown; ZE_AFFINITY_MASK
  is left out of its environment;
- whose GPUs: a dump's readings are a job's only where its job holds the node whole (a scheduler's GPU list never
  matches them); a node with no Intel GPU device never runs xpu-smi; NVIDIA nodes are read by nvidia-smi as before;
- a real process (a wrapper script under tmp, never a link to a binary) through the real Popen.

Only the standard library and the node program are imported (and the other node test files' worlds), so the file also
runs in the fake node container (`--noconftest`), as the gate's Linux run does.
"""
from __future__ import annotations

import asyncio
import os
import subprocess
import sys
import types
from pathlib import Path

import pytest

from hpc_bridge import counterpart as cp
from tests.test_telemetry_node import FOUR, JOB_PID, V2_LINE, _world
from tests.test_telemetry_node_swarm import AMD, ASPEED, AURORA, INTEL, NVIDIA, _drm

# ---- the dump's output, by Intel's docs and source (made-up numbers: six devices, as an Aurora node has) ----------
# xpu-smi 1.x prints a header — "Timestamp, DeviceId, " then each metric's name in the order asked — then one row a
# device: its cells joined by ", ", each padded on the left to 4 characters, "N/A" where the device reported none.
UTILS = (87.5, 91.25, 0.0, 3.5, 100.0, 45.0)


def _rows_1x(utils=UTILS) -> str:
    return "".join(f"06:14:46.000, {i:>4}, {u:.2f}, {30720 + i:.2f}\n" for i, u in enumerate(utils))


DUMP_1_2 = "Timestamp, DeviceId, GPU Utilization (%), GPU Memory Used (MiB)\n" + _rows_1x()           # 1.2.44
DUMP_1_3 = "Timestamp, DeviceId, Average % utilization of all GPU Engines, GPU Memory Used (MiB)\n" + _rows_1x()
# 2.4.1: "<name> (<unit>)" headers, no padding, a timestamp to the second (the numbers' own format is not in its docs)
DUMP_2_4 = ("Timestamp, DeviceId, utilization.gpu (%), memory.used (MiB)\n"
            + "".join(f"06:14:46, {i}, {u:g}, {30720 + i}\n" for i, u in enumerate(UTILS)))
WANT = [{"util": u, "mem": 30720.0 + i, "total": None} for i, u in enumerate(UTILS)]
NA_UTIL = DUMP_1_3.replace("06:14:46.000,    2, 0.00,", "06:14:46.000,    2,  N/A,")   # padded, as 1.x pads it
XPU = "/opt/fake/bin/xpu-smi"


# ---- the format ----------------------------------------------------------------------------------------------------

@pytest.mark.parametrize("out", [DUMP_1_2, DUMP_1_3, DUMP_2_4], ids=["1.2.44", "1.3.8", "2.4.1"])
def test_each_version_s_dump_reads_one_row_a_device(out):
    assert cp.xpu_rows(out) == WANT


def test_na_is_none_never_zero():
    rows = cp.xpu_rows(NA_UTIL)
    assert rows is not None and rows[2]["util"] is None and rows[2]["mem"] == 30722.0
    assert [r["util"] for r in rows[:2]] == [87.5, 91.25]


def test_lines_before_the_header_are_skipped():
    assert cp.xpu_rows("a notice of some kind\n\n" + DUMP_1_3) == WANT


@pytest.mark.parametrize("out", [
    "",
    "Error: Device not found\n",                                                        # 1.x's error line
    "Timestamp, DeviceId, GPU Utilization (%), GPU Memory Used (MiB)\n",                # no row
    "Timestamp, DeviceId, GPU Utilization (%), GPU Memory Used (MiB)\nError: Device not found\n",
    DUMP_1_3 + "Error: Level Zero went away\n",                                         # something after the rows
    "Timestamp, DeviceId, TileId, GPU Utilization (%), GPU Memory Used (MiB)\n06:14:46.000,    0,    0, 1.00, 2.00\n",
    DUMP_1_3 + "06:14:47.000,    0, 1.00, 2.00\n",                                      # a device twice
    DUMP_1_3.replace(",    3,", ",    x,"),                                             # a device id not a number
    "Timestamp  DeviceId  utilization.gpu (%)  memory.used (MiB)\n06:14:46         0  87.5  30720\n",   # 2.x on a TTY
], ids=["empty", "error", "header-only", "header-then-error", "rows-then-error", "per-tile", "device-twice",
        "bad-id", "aligned"])
def test_what_no_dump_of_ours_prints_is_no_reading(out):
    assert cp.xpu_rows(out) is None


def test_at_most_gpus_listed_rows_are_read(monkeypatch):
    monkeypatch.setattr(cp, "GPUS_LISTED", 3)
    assert cp.xpu_rows(DUMP_1_3) == WANT[:3]


# ---- where xpu-smi is found ------------------------------------------------------------------------------------------

def _tool(path: Path, executable: bool = True) -> str:
    """A file where xpu-smi would be (never run: these tests hand in their own Popen)."""
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("#!/bin/sh\nexit 0\n")
    path.chmod(0o755 if executable else 0o644)
    return str(path)


def _tree(tmp_path: Path) -> tuple[str, str]:
    """Aurora's layout under tmp (made-up releases, versions and hashes): the pattern, and the newest executable."""
    def at(release: str, ver: str, tag: str) -> Path:
        return (tmp_path / "opt" / "aurora" / release / "spack" / "unified" / "9.9.0" / "install" / "linux-x86_64"
                / f"xpu-smi-{ver}-{tag}" / "bin" / "xpu-smi")

    _tool(at("90.100.1", "1.2.39", "aaaa111"))
    _tool(at("91.200.0", "1.2.9", "bbbb222"))
    newest = _tool(at("91.200.0", "1.2.10", "cccc333"))      # 1.2.10 after 1.2.9: by numbers, not by letters
    _tool(at("91.200.0", "1.3.0", "dddd444"), executable=False)   # not executable: never chosen
    pattern = str(tmp_path / "opt" / "aurora" / "*" / "spack" / "unified" / "*" / "install" / "linux-x86_64"
                  / "xpu-smi-*" / "bin" / "xpu-smi")
    return pattern, newest


def test_xpu_smi_on_the_path_comes_first(tmp_path):
    s, *_ = _world(tmp_path)
    s.which = lambda name: XPU if name == "xpu-smi" else None
    s.xpu_paths = (_tree(tmp_path)[0],)
    assert s.xpu_smi() == XPU


def test_past_the_path_the_newest_in_aurora_s_tree_is_found_once(tmp_path):
    s, *_ = _world(tmp_path)
    pattern, newest = _tree(tmp_path)
    s.xpu_paths = (pattern,)
    assert s.xpu_smi() == newest
    os.unlink(newest)
    assert s.xpu_smi() == newest            # found once a process: it does not move under a job


def test_none_found_is_none_and_not_looked_for_again(tmp_path):
    s, *_ = _world(tmp_path)
    asked: list[str] = []
    s.which = lambda name: asked.append(name)
    assert s.xpu_smi() is None
    pattern, _newest = _tree(tmp_path)
    s.xpu_paths = (pattern,)
    assert s.xpu_smi() is None and asked == ["xpu-smi"]


def test_the_patterns_are_matched_a_bounded_number_of_times(tmp_path, monkeypatch):
    exe = _tool(tmp_path / "bin" / "xpu-smi")
    pulled: list[str] = []

    def endless(pattern):   # a tree with no end of matches: only the bound ends the look
        while True:
            pulled.append(pattern)
            yield exe

    monkeypatch.setattr(cp, "glob", types.SimpleNamespace(iglob=endless))
    s, *_ = _world(tmp_path)
    assert s.xpu_smi() == exe and len(pulled) == cp.XPU_SMI_FOUND_MAX


def test_the_default_pattern_is_aurora_s_software_tree():
    assert cp.XPU_SMI_PATHS == ("/opt/aurora/*/spack/unified/*/install/linux-x86_64/xpu-smi-*/bin/xpu-smi",)
    assert cp.XPU_SMI_ARGS == ("dump", "-d", "-1", "-m", "0,18", "-n", "1")


# ---- the read: never waited on ---------------------------------------------------------------------------------------

class Dump:
    """One xpu-smi as Popen gives it (handed in: nothing runs). It runs until the test ends it (`end`); a kill ends it
    unless `wedged` (a GPU driver call, in uninterruptible sleep, outlives a kill). Waiting on it while it runs fails
    the test: the sampler never waits on a dump."""

    def __init__(self, argv: list[str], kw: dict) -> None:
        self.argv, self.kw = argv, kw
        self.rc: int | None = None
        self.out, self.killed, self.wedged, self.waits = "", 0, False, []
        self.stdout = None

    def poll(self):
        return self.rc

    def end(self, out: str = "", rc: int = 0) -> None:
        self.out, self.rc = out, rc

    def communicate(self, timeout=None):
        assert self.rc is not None, "the sampler waited on a dump still running"
        assert timeout is not None and timeout <= 1.0
        self.waits.append(timeout)
        return self.out, ""

    def kill(self):
        self.killed += 1
        if not self.wedged:
            self.rc = -9


class Popen:
    def __init__(self) -> None:
        self.started: list[Dump] = []
        self.raises: BaseException | None = None

    def __call__(self, argv, **kw):
        assert kw.get("stdin") == subprocess.DEVNULL and kw.get("stdout") == subprocess.PIPE
        if self.raises is not None:
            raise self.raises
        d = Dump(list(argv), kw)
        self.started.append(d)
        return d


def _intel(tmp_path: Path, *, cards=None, which=None, me_line: str = V2_LINE, env=None):
    """An Aurora-like node (six Intel GPUs, no nvidia-smi) with xpu-smi on the PATH, its Popen handed in."""
    s, _proc, _job, clock, _calls = _world(tmp_path, me_line=me_line, env=env)
    s.sys = _drm(tmp_path, AURORA if cards is None else cards)
    s.which = which or (lambda name: XPU if name == "xpu-smi" else None)
    s.popen = Popen()
    return s, s.popen, clock


HALF = 30.0   # a 60 s period's half: what `sample` hands `gpus` as its max_age


def test_a_read_starts_a_dump_and_a_later_read_reads_it(tmp_path, monkeypatch):
    monkeypatch.setenv("ZE_AFFINITY_MASK", "0.0")
    s, po, clock = _intel(tmp_path)
    assert s.gpus(HALF) == (None, True)                       # nothing read yet: unknown, and nothing waited on
    [d] = po.started
    assert d.argv == [XPU, "dump", "-d", "-1", "-m", "0,18", "-n", "1"]
    assert "ZE_AFFINITY_MASK" not in d.kw["env"] and d.kw["env"].get("PATH") == os.environ.get("PATH")
    d.end(DUMP_1_3)
    clock.t += 60
    assert s.gpus(HALF) == (WANT, False)                      # the dump the read before started
    assert len(po.started) == 2 and d.waits == [1.0]          # ... and the next started


def test_a_dump_still_running_is_never_waited_on_and_never_doubled(tmp_path):
    s, po, clock = _intel(tmp_path)
    s.gpus(HALF)
    po.started[0].end(DUMP_1_3)
    clock.t += 60
    assert s.gpus(HALF) == (WANT, False)
    clock.t += 20                                             # the second dump still running, under XPU_SMI_S
    s._gpus = None                                            # (past the half-period share)
    assert s.gpus(HALF) == (WANT, False)                      # the reading still fresh: it counts
    assert len(po.started) == 2 and po.started[1].waits == [] and po.started[1].killed == 0


def test_a_dump_read_more_than_two_periods_after_it_started_is_unknown(tmp_path):
    """Rounds missed (a sample thread lost): the dump read now started long ago — it says nothing of now."""
    s, po, clock = _intel(tmp_path)
    s.gpus(HALF)
    po.started[0].end(DUMP_1_3)
    clock.t += 4 * HALF + 1                                   # two periods and a second after it started
    assert s.gpus(HALF) == (None, True)
    assert len(po.started) == 2                               # the next one started: the round after reads it
    po.started[1].end(DUMP_1_3)
    clock.t += 60
    assert s.gpus(HALF) == (WANT, False)


def test_a_dump_past_its_bound_is_killed_kept_while_it_lives_then_backed_off(tmp_path):
    s, po, clock = _intel(tmp_path)
    s.gpus(HALF)
    d = po.started[0]
    d.wedged = True
    clock.t += cp.XPU_SMI_S + 1
    assert s.gpus(HALF) == (None, True) and d.killed == 1     # killed; still there
    for _ in range(3):                                        # however many back-offs pass, none other starts
        clock.t += cp.GPU_BACKOFF_S + 1
        s._gpus = None
        assert s.gpus(HALF) == (None, True)
    assert len(po.started) == 1 and d.killed == 1 and d.waits == []
    d.rc = -9                                                 # it ends at last: its output never read, and
    clock.t += 1                                              # (like any dump that ends with no reading) backed off
    s._gpus = None
    assert s.gpus(HALF) == (None, True) and len(po.started) == 1
    clock.t += cp.GPU_BACKOFF_S
    s._gpus = None
    s.gpus(HALF)
    assert len(po.started) == 2


@pytest.mark.parametrize("how", ["exit-1", "garbage", "util-na"])
def test_a_dump_that_fails_is_unknown_and_none_starts_for_the_back_off(tmp_path, how):
    s, po, clock = _intel(tmp_path)
    s.gpus(HALF)
    po.started[0].end(*{"exit-1": (DUMP_1_3, 1), "garbage": ("Error: Device not found\n", 0),
                        "util-na": (NA_UTIL, 0)}[how])
    clock.t += 60
    assert s.gpus(HALF) == (None, True)
    clock.t += cp.GPU_BACKOFF_S - 1
    s._gpus = None
    assert s.gpus(HALF) == (None, True) and len(po.started) == 1
    clock.t += 2
    s._gpus = None
    s.gpus(HALF)
    assert len(po.started) == 2


def test_a_failed_dump_drops_the_earlier_reading(tmp_path):
    s, po, clock = _intel(tmp_path)
    s.gpus(HALF)
    po.started[0].end(DUMP_1_3)
    clock.t += 60
    assert s.gpus(HALF)[1] is False
    po.started[1].end("", 1)
    clock.t += 30
    s._gpus = None
    assert s.gpus(HALF) == (None, True)                       # never the older reading in its place


def test_a_dump_that_cannot_start_is_unknown_and_backed_off(tmp_path):
    s, po, clock = _intel(tmp_path)
    po.raises = OSError("exec format error")
    assert s.gpus(HALF) == (None, True)
    po.raises = None
    clock.t += 60
    s._gpus = None
    assert s.gpus(HALF) == (None, True) and po.started == []
    clock.t += cp.GPU_BACKOFF_S
    s._gpus = None
    s.gpus(HALF)
    assert len(po.started) == 1


def test_the_sample_never_waits_on_the_dump(tmp_path):
    """A dump that never ends (wedged): every sample still comes at once, its CPU and memory read, its GPUs unknown —
    never the whole sample past SAMPLE_S (`unknown: [sample]`)."""
    s, po, _clock = _intel(tmp_path)

    async def go():
        return [await cp.sampled(s, Whole(), 60.0) for _ in range(3)]

    got = asyncio.run(asyncio.wait_for(go(), 5.0))
    for g in got:
        assert g["unknown"] == ["gpu"] and g["job_cpus"] == 5 and g["gpus"] is None, g
    assert len(po.started) == 1 and po.started[0].waits == []


class Whole:
    parent = JOB_PID
    whole_node = True


# ---- whose GPUs ------------------------------------------------------------------------------------------------------

def _read(s, po, clock) -> None:
    s.gpus(HALF)
    po.started[-1].end(DUMP_1_3)
    clock.t += 60
    s._gpus = None


def test_a_whole_node_job_s_samples_carry_every_intel_gpu(tmp_path):
    s, po, clock = _intel(tmp_path, me_line="0::/user.slice/other\n")   # whatever its cgroup
    _read(s, po, clock)
    got = s.sample(JOB_PID, 60.0, whole_node=True)
    assert got["gpus"] == WANT and "gpu" not in got["unknown"], got


@pytest.mark.parametrize("env", [
    {}, {"SLURM_JOB_ID": "4242", "SLURM_JOB_GPUS": "0,1"}, {"SLURM_JOB_ID": "4242", "SLURM_JOB_GPUS": ""},
    {"CUDA_VISIBLE_DEVICES": "0"}, {"CUDA_VISIBLE_DEVICES": ""}, {"CUDA_VISIBLE_DEVICES": "-1"},
], ids=["none-named", "slurm-names-two", "slurm-names-none", "cuda-names", "cuda-hidden-empty", "cuda-hidden-minus-1"])
def test_a_job_sharing_an_intel_node_reads_its_gpus_unknown_and_starts_no_dump(tmp_path, env):
    """Its own cgroup, but not the node whole: a dump reads every GPU of the node by xpu-smi's own ids, which no
    scheduler's list is matched to — so its GPUs are unknown, as before xpu-smi, whatever its environment says, and no
    dump is started for a reading that could never count. Review round 1 of #411, C1: rows matched to the job's list
    took CUDA's `CUDA_VISIBLE_DEVICES` "" or "-1" for "holds none" — no GPUs, nothing unknown — on a node whose GPUs
    are Intel's, and "CPU idle while billed" could fire on a job feeding them (P4: a dump every period, thrown away)."""
    s, po, clock = _intel(tmp_path, env=env)
    first = s.sample(JOB_PID, 60.0)
    for d in po.started:                                      # (were one started, it reads six busy GPUs)
        d.end(DUMP_1_3.replace("0.00", "97.00"))
    clock.t += 60
    s._gpus = None
    got = s.sample(JOB_PID, 60.0)
    for g in (first, got):
        assert g["gpus"] is None and "gpu" in g["unknown"], g
    assert po.started == []


@pytest.mark.parametrize("cards", [{}, {"card0": ASPEED}, {"card0": ASPEED, "card1": AMD}],
                         ids=["cpu-node", "a-bmc-display", "amd-gpus"])
def test_a_node_with_no_intel_gpu_never_runs_xpu_smi(tmp_path, cards):
    s, po, _clock = _intel(tmp_path, cards=cards)
    got = s.sample(JOB_PID, 60.0, whole_node=True)
    assert po.started == []
    assert ("gpu" in got["unknown"]) is bool(cards.get("card1")), got   # AMD's: unknown, as before


def test_an_nvidia_node_is_read_by_nvidia_smi_even_with_xpu_smi_there(tmp_path):
    s, _proc, _job, _clock, calls = _world(tmp_path, gpus=FOUR)
    s.sys = _drm(tmp_path, {f"card{i}": NVIDIA for i in range(4)})
    s.which = lambda name: {"nvidia-smi": "/opt/fake/bin/nvidia-smi", "xpu-smi": XPU}.get(name)
    got = s.sample(JOB_PID, 60.0, whole_node=True)
    assert [g["util"] for g in got["gpus"]] == [10.0, 20.0, 30.0, 40.0]
    assert [c[0] for c in calls] == ["/opt/fake/bin/nvidia-smi"]


def test_with_no_xpu_smi_intel_gpus_stay_unknown(tmp_path):
    s, po, _clock = _intel(tmp_path, which=lambda name: None)
    assert s.gpus(HALF) == (None, True) and po.started == []


MIXED = {"intel+amd": {f"card{i}": INTEL for i in range(2)} | {f"card{2 + i}": AMD for i in range(2)},
         "intel+nvidia-no-smi": {f"card{i}": INTEL for i in range(2)} | {f"card{2 + i}": NVIDIA for i in range(2)}}


@pytest.mark.parametrize("cards", list(MIXED))
def test_a_node_with_another_maker_s_gpus_beside_intel_s_reads_them_unknown(tmp_path, cards):
    """Review round 2 of #411, C1-r2: xpu-smi reads Intel's GPUs only; beside another maker's (AMD's, or NVIDIA's with
    no nvidia-smi to read them) its rows were sent as the node's GPUs — the others absent, nothing unknown — and a whole
    node's job read "GPU idle while billed" while those were busy. xpu-smi is asked only where Intel is the node's one
    GPU maker; elsewhere `gpu` unknown, as before, and no dump runs."""
    s, po, clock = _intel(tmp_path, cards=MIXED[cards])
    first = s.sample(JOB_PID, 60.0, whole_node=True)
    for d in po.started:                                      # (were one started, its two Intel GPUs at rest)
        d.end("Timestamp, DeviceId, GPU Utilization (%), GPU Memory Used (MiB)\n"
              "06:14:46.000,    0, 0.00, 1.00\n06:14:46.000,    1, 0.00, 1.00\n")
    clock.t += 60
    s._gpus = None
    got = s.sample(JOB_PID, 60.0, whole_node=True)
    for g in (first, got):
        assert g["gpus"] is None and "gpu" in g["unknown"], g
    assert po.started == []


@pytest.mark.parametrize(("rows", "known"), [(6, True), (12, True), (5, False)],
                         ids=["one-a-card", "two-a-card-flat", "one-short"])
def test_a_dump_listing_fewer_gpus_than_the_node_s_intel_cards_is_unknown(tmp_path, rows, known):
    """Review round 2 of #411, P7: a dump that leaves a GPU out (a device Level Zero could not start, a narrower device
    view) would send the rest as the node's GPUs, a busy one absent. Fewer rows than the node's Intel `card<N>` entries
    (six on an Aurora-like node) is no reading: unknown, and backed off."""
    s, po, clock = _intel(tmp_path)
    s.gpus(HALF)
    po.started[0].end("Timestamp, DeviceId, GPU Utilization (%), GPU Memory Used (MiB)\n"
                      + "".join(f"06:14:46.000, {i:>4}, 50.00, 1.00\n" for i in range(rows)))
    clock.t += 60
    got = s.gpus(HALF)
    assert (got[1] is False and len(got[0]) == rows) if known else got == (None, True), got
    assert len(po.started) == (2 if known else 1)             # short: backed off, none started


# ---- a real process: a wrapper script under tmp, through the real Popen ------------------------------------------------

def _script(path: Path, body: str) -> str:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("#!/bin/sh\n" + body)
    path.chmod(0o755)
    return str(path)


@pytest.mark.skipif(not os.path.exists("/bin/sh"), reason="needs /bin/sh")
def test_a_real_dump_through_the_real_popen(tmp_path):
    out = tmp_path / "out.txt"
    out.write_text(DUMP_1_2)
    rel = tmp_path / "opt" / "aurora" / "91.200.0" / "spack" / "unified" / "9.9.0" / "install" / "linux-x86_64"
    exe = _script(rel / "xpu-smi-1.2.10-cccc333" / "bin" / "xpu-smi", f'cat "{out}"\n')
    s, _proc, _job, clock, _calls = _world(tmp_path)
    s.sys = _drm(tmp_path, AURORA)
    s.which = lambda name: None
    s.popen = subprocess.Popen
    s.xpu_paths = (str(tmp_path / "opt" / "aurora" / "*" / "spack" / "unified" / "*" / "install" / "linux-x86_64"
                       / "xpu-smi-*" / "bin" / "xpu-smi"),)
    assert s.gpus(HALF) == (None, True)
    proc, _started, _killed = s._xpu_proc
    assert proc.args == [exe, *cp.XPU_SMI_ARGS]
    proc.wait(timeout=10)                                      # the test may wait; the sampler never does
    clock.t += 60
    assert s.gpus(HALF) == (WANT, False)
    s._xpu_proc[0].wait(timeout=10)


@pytest.mark.skipif(not os.path.exists("/bin/sh"), reason="needs /bin/sh")
def test_a_real_dump_that_hangs_is_killed(tmp_path):
    exe = _script(tmp_path / "bin" / "xpu-smi", "exec sleep 600\n")
    s, _proc, _job, clock, _calls = _world(tmp_path)
    s.sys = _drm(tmp_path, AURORA)
    s.which = lambda name: exe if name == "xpu-smi" else None
    s.popen = subprocess.Popen
    s.gpus(HALF)
    proc = s._xpu_proc[0]
    try:
        clock.t += cp.XPU_SMI_S + 1
        assert s.gpus(HALF) == (None, True)
        assert proc.wait(timeout=10) != 0                      # the kill ended it
        clock.t += 1
        s._gpus = None
        assert s.gpus(HALF) == (None, True) and s._xpu_proc is None   # let go (its output never read), backed off
        clock.t += cp.GPU_BACKOFF_S
        s._gpus = None
        s.gpus(HALF)
        assert s._xpu_proc is not None and s._xpu_proc[0] is not proc   # the next one, after the back-off
    finally:
        for p in (proc, s._xpu_proc[0] if s._xpu_proc else None):
            if p is not None and p.poll() is None:
                p.kill()
                p.wait(timeout=10)


@pytest.mark.skipif(not sys.platform.startswith("linux"), reason="the counterpart's own process group: Linux's /proc")
def test_on_linux_the_dump_is_in_the_counterpart_s_own_process_group(tmp_path):
    """The marker's scan never reads the counterpart's own group (`_marked`): a dump in a GPU driver call (D state)
    must be one of them, so it never blocks a scan — no session of its own."""
    exe = _script(tmp_path / "bin" / "xpu-smi", "exec sleep 600\n")
    s, _proc, _job, _clock, _calls = _world(tmp_path)
    s.sys = _drm(tmp_path, AURORA)
    s.which = lambda name: exe if name == "xpu-smi" else None
    s.popen = subprocess.Popen
    s.gpus(HALF)
    proc = s._xpu_proc[0]
    try:
        assert os.getpgid(proc.pid) == os.getpgrp()
    finally:
        proc.kill()
        proc.wait(timeout=10)
