"""Stream C on the page: GPUs unread are "can't tell", and Intel GPUs xpu-smi reads are judged as NVIDIA's are (vault
`Planned/Node telemetry.md` §3, §4, `Modules/dashboard.md`, `Modules/telemetry.md`; made-up ids and hosts only).

Before: where a job's GPUs could not be read — Aurora's Intel GPUs with no xpu-smi, a sample naming `gpu` unknown, or a
whole-node job on a GPU partition whose samples list none (`gpus_expected`) — every node reporting, the summary line
said "nothing idle while billed now", though nothing could tell whether those GPUs idled. Now:

- the summary line says "idle while billed now: can't tell (GPUs unread on N nodes)" there, never "nothing idle while
  billed now";
  beside nodes not sampled or silent, "idle unknown: …, GPUs unread on N nodes";
- a whole-node job whose samples carry Intel GPUs (xpu-smi's: utilisation and memory used, no memory size) is
  GPU-billed as any whole-node job whose node lists GPUs (#395), and "GPU idle while billed" fires as it does for
  NVIDIA's — busy, it does not;
- its node's page says "6 GPUs" (no "× ? GB") and draws no GPU memory chart it has no size for.

The CPU part unread is said the same way: where a site counts CPU time in its daemon's own cgroup (cgroup v1), a job's
samples carry its memory and name `cpu` unknown. "CPU unread on N nodes", its cells "?", never "nothing idle while
billed now" and never "no report".
"""
from __future__ import annotations

import json
import time
import uuid

import pytest

from hpc_bridge import telemetry
from tests.test_dashboard_billing import ENV, HOUR
from tests.test_dashboard_billing import _ledger as _bled
from tests.test_dashboard_legible_r3 import NODE
from tests.test_dashboard_legible_r3 import _run_js as _page_js

pytestmark = pytest.mark.skipif(NODE is None, reason="the page's script runs under node")

REF = "job-00000000ab02"
INTEL_IDLE = [{"util": 0.0, "mem": 512.0, "total": None} for _ in range(6)]     # xpu-smi's six, at rest
INTEL_BUSY = [{"util": 80.0 + i, "mem": 30720.0, "total": None} for i in range(6)]

PROBE = """
    const win = windowOf("1h"), sums = DATA.holders.map((x) => holderSummary(x, win)), tot = fleetTotals(sums);
    return {line: summaryLine(tot, win).textContent, gpuUnread: tot.gpuUnread, cpuUnread: tot.cpuUnread,
            waste: sums.map((s) => s.wasteNow.length), gpuWaste: sums.some((s) => s.flagKeys.includes("gpu"))};"""


def _job(tmp_path, *, nodes: int = 1, node_gpus: int | None = 6, whole: bool = True, gpus: int | None = None,
         ref: str = REF, led=None, now: float | None = None):
    """A job running for an hour on `nodes` nodes (whole, of a partition whose entry says `node_gpus` a node)."""
    now = now or time.time() // 60 * 60 + 30   # mid-minute: each sample lands in its own minute
    led = led or _bled(tmp_path, now)
    led.reserve_job(ENV, ref, session="s1", worst_case=8.0, nodes=nodes, rate=float(nodes), state="running",
                    whole_node=1 if whole else 0, node_gpus=node_gpus, gpus=gpus, native_id="77" + ref[-5:],
                    partition="capacity", walltime_s=4 * HOUR, no_requeue=1, now=now - HOUR)
    led.update_job(ref, sched_state="RUNNING", meter_source="qstat", metered_at=now - 60, live_seen_at=now - 60)
    return led, now


def _samples(led, now: float, *, gpus, unknown=(), cpu: float | None = 50.0, minutes: int = 10,
             host: str = "x9999c0s0b0n0", ref: str = REF) -> None:
    """A steward of the job heard start and sampling once a minute for `minutes`, up to now: its job using `cpu` % of
    its 208 CPUs (None: not read), its GPUs `gpus` (None: none listed), `unknown` the parts it could not read."""
    agent = str(uuid.uuid4())
    if led.steward_box("job", ref) is None:
        led.add_steward_box("job", ref, mailbox=str(uuid.uuid4()), why_none=None,
                            exchange="https://exchange.example.invalid/v1", now=now - 2 * HOUR)
    led.hear("job", ref, {"v": 1, "kind": "started", "agent": agent, "seq": 1, "t": now - minutes * 60 - 30,
                          "host": host, "job": "7700002", "task": None, "scheduler": "pbs"}, now - minutes * 60 - 30)
    rows = [(telemetry.clean_sample({"v": 1, "kind": "sample", "agent": agent, "seq": 2 + i, "host": host,
                                     "t": now - (minutes - i) * 60 + 5, "period_s": 60.0,
                                     "job_cpu_used": None if cpu is None else cpu / 100 * 208, "job_cpus": 208,
                                     "job_mem_mb": 1000.0,
                                     "job_mem_limit_mb": None, "job_oom_kills": 0, "gpus": gpus,
                                     "unknown": list(unknown)}), now - (minutes - i) * 60 + 6)
            for i in range(minutes)]
    led.add_samples("job", ref, rows)
    led.read_result("job", ref, ok=True, now=now - 5)


# ---- GPUs unread: can't tell ---------------------------------------------------------------------------------------

def test_a_whole_gpu_node_whose_samples_list_no_gpu_says_can_t_tell(tmp_path):
    """Aurora before xpu-smi: its partition's entry says 6 GPUs a node, its samples list none, its CPUs busy."""
    led, now = _job(tmp_path)
    _samples(led, now, gpus=None)
    got = _page_js(telemetry.timeline(led, now), PROBE)
    assert "idle while billed now: can't tell (GPUs unread on 1 node)" in got["line"], got
    assert "nothing idle while billed now" not in got["line"] and got["gpuUnread"] == 1


def test_a_sample_that_says_its_gpus_are_unknown_says_can_t_tell(tmp_path):
    """A job that bills GPUs, on a node its steward cannot read the GPUs of (`gpu` in its samples' unknown)."""
    led, now = _job(tmp_path, node_gpus=None, whole=False, gpus=4)
    _samples(led, now, gpus=None, unknown=["gpu"])
    got = _page_js(telemetry.timeline(led, now), PROBE)
    assert "idle while billed now: can't tell (GPUs unread on 1 node)" in got["line"], got
    assert "nothing idle while billed now" not in got["line"]


@pytest.mark.parametrize(("second", "words"), [(None, "GPUs unread on 2 nodes"), (INTEL_BUSY, "GPUs unread on 1 node")],
                         ids=["both-unread", "one-read-busy"])
def test_the_headline_counts_the_nodes_whose_gpus_are_unread(tmp_path, second, words):
    """Review round 1 of #411, W2: one node unread among read ones, and every node unread, read alike without it."""
    led, now = _job(tmp_path)
    _job(tmp_path, ref="job-00000000ab03", led=led, now=now)
    _samples(led, now, gpus=None, host="x9999c0s0b0n0")
    _samples(led, now, gpus=second, host="x9999c0s0b0n1", ref="job-00000000ab03")
    got = _page_js(telemetry.timeline(led, now), PROBE)
    assert f"idle while billed now: can't tell ({words})" in got["line"], got


def test_beside_nodes_not_sampled_the_gpus_unread_are_one_of_the_unknowns(tmp_path):
    led, now = _job(tmp_path, nodes=2)                        # two nodes held, one steward: one not sampled
    _samples(led, now, gpus=None)
    got = _page_js(telemetry.timeline(led, now), PROBE)
    assert "idle unknown: 1 node not sampled, GPUs unread on 1 node" in got["line"], got
    assert "nothing idle" not in got["line"] and "can't tell" not in got["line"]


def test_the_idle_words_name_the_gpus_unread():
    got = _page_js({"T": 60, "now": time.time() // 60 * 60, "rules": telemetry.timeline_rules(), "facilities": [],
                    "kinds": [], "holders": []}, """
        return [idleUnknownWords({notSampled: 0, quiet: 0, gpuUnread: 2}),
                idleUnknownWords({notSampled: 4, quiet: 1, gpuUnread: 1}),
                idleUnknownWords({notSampled: 0, quiet: 0, gpuUnread: 0})];""")
    assert got == ["GPUs unread on 2 nodes", "4 nodes not sampled, 1 no report, GPUs unread on 1 node", ""]


def test_a_cpu_node_busy_is_still_nothing_idle(tmp_path):
    """The guard: no GPU anywhere (none expected, none unknown) and its CPUs busy — "nothing idle" stands."""
    led, now = _job(tmp_path, node_gpus=0)
    _samples(led, now, gpus=None)
    got = _page_js(telemetry.timeline(led, now), PROBE)
    assert "nothing idle while billed now" in got["line"] and got.get("gpuUnread", 0) == 0, got


# ---- the CPU unread: can't tell --------------------------------------------------------------------------------------

def test_a_node_whose_cpu_is_unread_says_can_t_tell_and_is_not_no_report(tmp_path):
    """A CPU node of a site whose daemon's cgroup holds the CPU time: its memory reads, its CPU does not. It reports
    (never "no report"), and it is neither idle while billed nor "nothing idle"."""
    led, now = _job(tmp_path, node_gpus=0)
    _samples(led, now, gpus=None, cpu=None, unknown=["cpu"])
    p = telemetry.timeline(led, now)
    [h] = [x for x in telemetry.view(led, now) if x.ref == REF]
    assert h.flags == [] and p["holders"][0]["nodes"][0]["cpuSrc"] == "job"
    got = _page_js(p, PROBE)
    assert "idle while billed now: can't tell (CPU unread on 1 node)" in got["line"], got
    assert "nothing idle" not in got["line"] and "no report" not in got["line"], got
    assert (got["cpuUnread"], got["gpuUnread"], got["waste"]) == (1, 0, [0]), got


def test_beside_nodes_not_sampled_the_cpu_unread_is_one_of_the_unknowns(tmp_path):
    led, now = _job(tmp_path, nodes=2, node_gpus=0)
    _samples(led, now, gpus=None, cpu=None, unknown=["cpu"])
    got = _page_js(telemetry.timeline(led, now), PROBE)
    assert "idle unknown: 1 node not sampled, CPU unread on 1 node" in got["line"], got
    assert "nothing idle" not in got["line"] and "no report" not in got["line"]


def test_the_idle_words_name_the_cpu_unread():
    got = _page_js({"T": 60, "now": time.time() // 60 * 60, "rules": telemetry.timeline_rules(), "facilities": [],
                    "kinds": [], "holders": []}, """
        return [idleUnknownWords({notSampled: 0, quiet: 0, gpuUnread: 0, cpuUnread: 2}),
                idleUnknownWords({notSampled: 1, quiet: 0, gpuUnread: 1, cpuUnread: 1})];""")
    assert got == ["CPU unread on 2 nodes", "1 node not sampled, GPUs unread on 1 node, CPU unread on 1 node"]


def test_gpus_read_judge_a_node_whose_cpu_is_unread(tmp_path):
    """Its GPUs tell: busy, the node is not idle, whatever its CPUs do; at rest while billed, it is GPU idle."""
    led, now = _job(tmp_path)
    _samples(led, now, gpus=INTEL_BUSY, cpu=None, unknown=["cpu"])
    got = _page_js(telemetry.timeline(led, now), PROBE)
    assert "nothing idle while billed now" in got["line"] and got["cpuUnread"] == 0, got
    led, now = _job(tmp_path / "rest")
    _samples(led, now, gpus=INTEL_IDLE, cpu=None, unknown=["cpu"])
    [h] = [x for x in telemetry.view(led, now) if x.ref == REF]
    assert [f.key for f in h.flags] == ["gpu_idle_billed"], h.flags
    got = _page_js(telemetry.timeline(led, now), PROBE)
    assert got["gpuWaste"] and got["cpuUnread"] == 0 and "can't tell" not in got["line"], got


def test_the_page_s_cells_say_the_cpu_could_not_be_read(tmp_path):
    """The overview's CPU cell is "?" as a GPU cell unread is, and the node's own chart names it: never "no report",
    which is a node that said nothing."""
    led, now = _job(tmp_path, node_gpus=0)
    _samples(led, now, gpus=None, cpu=None, unknown=["cpu"])
    got = _page_js(telemetry.timeline(led, now), f"""
        const h = DATA.holders.find((x) => x.ref === {json.dumps(REF)}), win = windowOf("1h"), nd = h.nodes[0];
        return {{cpu: holderNow(h, win).cpu, unknown: holderNow(h, win).cpuUnknown, last: nd.now.lastP === T - 1,
                 silent: nd.now.silent, flags: holderSummary(h, win).flagKeys, page: nodeDetail(nd, win).textContent}};""")
    assert got["cpu"] is None and got["unknown"] and got["last"] and not got["silent"] and got["flags"] == [], got
    assert "could not be read" in got["page"], got["page"]


# ---- Intel GPUs read: judged as NVIDIA's ---------------------------------------------------------------------------

def test_intel_gpus_at_rest_on_a_whole_node_job_are_gpu_idle_while_billed(tmp_path):
    led, now = _job(tmp_path)
    _samples(led, now, gpus=INTEL_IDLE)
    [h] = [x for x in telemetry.view(led, now) if x.ref == REF]
    assert h.bills_gpu and "gpu_idle_billed" in {f.key for f in h.flags}, (h.bills_gpu, h.flags)
    got = _page_js(telemetry.timeline(led, now), PROBE)
    assert got["gpuWaste"] and got["waste"] == [1] and got.get("gpuUnread", 0) == 0, got
    assert "idle while billed now 1" in got["line"] and "can't tell" not in got["line"], got


def test_intel_gpus_busy_are_not_idle(tmp_path):
    led, now = _job(tmp_path)
    _samples(led, now, gpus=INTEL_BUSY, cpu=0.5)              # one core of 208 feeding six busy GPUs: not idle
    [h] = [x for x in telemetry.view(led, now) if x.ref == REF]
    assert not {f.key for f in h.flags} & {"gpu_idle_billed", "cpu_idle_billed"}, h.flags
    got = _page_js(telemetry.timeline(led, now), PROBE)
    assert "nothing idle while billed now" in got["line"] and got["waste"] == [0], got


def test_the_sample_of_a_node_mixing_intel_and_amd_gpus_never_reads_gpu_idle_while_billed(tmp_path):
    """Review round 2 of #411, C1-r2, end to end: the node program's own sample of a whole node with two Intel GPUs at
    rest and two AMD GPUs (busy, read by nothing) — kept for a whole-node job — flags no GPU idle while billed."""
    from tests.test_telemetry_node_swarm import AMD, INTEL, _drm
    from tests.test_telemetry_node_xpu import Popen, _world

    s, *_rest, clock, _calls = _world(tmp_path / "node")
    s.sys = _drm(tmp_path / "node", {"card0": INTEL, "card1": INTEL, "card2": AMD, "card3": AMD})
    s.which = lambda name: "/opt/fake/bin/xpu-smi" if name == "xpu-smi" else None
    s.popen = Popen()
    s.sample(4242, 60.0, whole_node=True)
    for d in s.popen.started:
        d.end("Timestamp, DeviceId, GPU Utilization (%), GPU Memory Used (MiB)\n"
              "06:14:46.000,    0, 0.00, 1.00\n06:14:46.000,    1, 0.00, 1.00\n")
    clock.t += 60
    s._gpus = None
    sent = s.sample(4242, 60.0, whole_node=True)
    led, now = _job(tmp_path, node_gpus=4)
    _samples(led, now, gpus=sent["gpus"], unknown=sent["unknown"])
    [h] = [x for x in telemetry.view(led, now) if x.ref == REF]
    assert "gpu_idle_billed" not in {f.key for f in h.flags}, (sent, h.flags)


def test_a_node_s_page_says_six_gpus_and_draws_no_memory_chart_it_has_no_size_for(tmp_path):
    led, now = _job(tmp_path)
    _samples(led, now, gpus=INTEL_BUSY)
    got = _page_js(telemetry.timeline(led, now), f"""
        const h = DATA.holders.find((x) => x.ref === {json.dumps(REF)}), win = windowOf("1h");
        return nodeDetail(h.nodes[0], win).textContent;""")
    assert "6 GPUs" in got and "× ? GB" not in got, got
    assert "GPU 0 · utilisation %" in got and "GPU 5 · utilisation %" in got
    assert "memory, % of" not in got, got
