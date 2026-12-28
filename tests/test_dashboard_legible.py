"""The node telemetry page tells the truth about what runs, and says it plainly (#395; the maintainer's first look at a
real ledger, 2026-12-17: "it comes across very busy", "I see some jobs that seem dead / old").

What it found, and what is pinned here, on one hermetic ledger (`build`):
- a job last read RUNNING days ago, past its walltime since (governance.ran_out_at, #368's one rule), was drawn live and
  counted in "billed now": now it is "ended, not confirmed" — not live, in no figure of now, in a collapsed group that
  says when it was last read;
- a job still within its walltime but last read hours ago says so ("last read 5 h ago");
- a 5-node whole-node job with ONE steward (it runs on the job script's node) was drawn as one node: now "1 of 5
  reporting", with 4 rows "not sampled" — never silent, never idle;
- that job's node lists 4 GPUs (its sampler counts a whole node's GPUs as the job's: test_telemetry_node.py), so the
  record bills GPUs and "GPU idle while billed" can fire;
- its CPU is the node's (no cgroup read): labelled "Node CPU", never "% of the job's CPUs";
- the job's page leads with one sentence; one chart (the min / median / max line only where two nodes or more
  report); a legend of only what is on screen; the ids behind a disclosure; no table repeating the chart.

The page's own script runs under node (CI has it) for the totals; the page in jsdom where a developer has it
(`HPCB_JSDOM`; tests/test_dashboard_billing.py's `_run_page`).
"""
from __future__ import annotations

import json
import shutil
import subprocess
import time
import uuid
from pathlib import Path

import pytest

from hpc_bridge import dashboard, earlier, governance, telemetry
from hpc_bridge.ledger import Ledger, Owner

HOUR, DAY = 3600.0, 86400.0
NODE = shutil.which("node")
REFS = {"whole": "job-aaaaaaaaaaa1", "single": "job-bbbbbbbbbbb2", "dead": "job-ccccccccccc3",
        "stale": "job-ddddddddddd4"}


def _sample(agent: str, seq: int, t: float, host: str, **body) -> dict:
    return telemetry.clean_sample({"v": 1, "kind": "sample", "agent": agent, "seq": seq, "t": t, "host": host,
                                   "period_s": 60.0, **body})


def _steward(led: Ledger, ref: str, now: float, host: str, native: str, minutes: int, body) -> None:
    """One steward of job `ref` on `host`, heard start `minutes` ago and sampling once a minute since."""
    agent = str(uuid.uuid4())
    led.add_steward_box("job", ref, mailbox=str(uuid.uuid4()), why_none=None,
                        exchange="https://exchange.example.invalid/v1", now=now - minutes * 60 - 60)
    led.hear("job", ref, {"v": 1, "kind": "started", "agent": agent, "seq": 1, "t": now - minutes * 60 - 30,
                          "host": host, "job": native, "task": None, "scheduler": "pbs"}, now - minutes * 60 - 28)
    rows = [(_sample(agent, 2 + i, now - (minutes - i) * 60 + 5, host, **body(i, minutes)),
             now - (minutes - i) * 60 + 6) for i in range(minutes)]
    led.add_samples("job", ref, rows)
    led.read_result("job", ref, ok=True, now=now - 5)


def build(state: Path, now: float) -> dict[str, str]:
    """The ledger the maintainer's page showed, in small and made up: a 5-node whole-node GPU job on a PBS facility
    with one steward (its job script's node), its GPUs busy then idle for the last 12 minutes; a healthy one-node job
    with its own cgroup read; a job last read running 3 days ago, past its 6 h walltime since (no steward); and a
    2-node job within its 24 h walltime, last read 5 hours ago (no steward)."""
    led = Ledger.open(state)
    owner = Owner.here()
    for env, fac in (("env-aaaaaaaaaaa1", "fakepbs-personal"), ("env-bbbbbbbbbbb2", "fakeslurm")):
        led.add_envelope(env, facility=fac, account=None, unit="node-hours", cap=1e4, deadline=now + 30 * DAY,
                         approved_by="s1", owner=owner, now=now - 5 * DAY)
    # 1. five whole nodes, one steward heard: node-wide CPU (no cgroup), four GPUs (the whole-node rule)
    w = REFS["whole"]
    led.reserve_job("env-aaaaaaaaaaa1", w, session="s1", worst_case=5.0, nodes=5, rate=5.0, state="running",
                    native_id="4242001.pbs01", partition="debug-scaling", walltime_s=HOUR, whole_node=1,
                    no_requeue=1, session_id="main", now=now - 50 * 60)
    led.update_job(w, sched_state="RUNNING", meter_source="qstat", charged=3.5, committed=1.5, metered_at=now - 120,
                   live_seen_at=now - 120)

    def whole_body(i: int, n: int) -> dict:
        busy = i < n - 12
        return {"node_cpu_pct": 38.0 if busy else 2.0, "load1": 24.0 if busy else 0.4, "ncpu": 64,
                "mem_total_mb": 515_000.0, "mem_used_mb": 120_000.0 + 400 * i, "unknown": ["cgroup"],
                "gpus": [{"util": (85.0 - g) if busy else 0.0, "mem": 30_000.0, "total": 40_960.0} for g in range(4)]}
    _steward(led, w, now, "x1001c0s0b0n0", "4242001.pbs01", 45, whole_body)
    # 2. one node, its job's own cgroup read, busy
    s = REFS["single"]
    led.reserve_job("env-bbbbbbbbbbb2", s, session="s1", worst_case=8.0, nodes=1, rate=1.0, state="running",
                    native_id="4401", partition="cpu", walltime_s=8 * HOUR, no_requeue=1, now=now - 2 * HOUR)
    led.update_job(s, sched_state="RUNNING", meter_source="sacct", charged=1.9, committed=6.1, metered_at=now - 60,
                   live_seen_at=now - 60)
    _steward(led, s, now, "c0412", "4401", 110, lambda i, n: {
        "ncpu": 128, "mem_total_mb": 257_000.0, "job_cpu_used": 19.0 + (i % 7), "job_cpus": 32,
        "job_mem_mb": 40_000.0 + 50 * i, "job_mem_limit_mb": 64_000.0, "job_oom_kills": 0, "gpus": None,
        "unknown": []})
    # 3. last read running 3 days ago; its 6 h walltime ran out long since (no steward)
    d = REFS["dead"]
    led.reserve_job("env-bbbbbbbbbbb2", d, session="s1", worst_case=48.0, nodes=8, rate=8.0, state="running",
                    native_id="4390", partition="workq", walltime_s=6 * HOUR, now=now - 3 * DAY - HOUR)
    led.update_job(d, sched_state="RUNNING", meter_source="sacct", charged=8.0, committed=40.0,
                   metered_at=now - 3 * DAY, live_seen_at=now - 3 * DAY)
    led.add_steward_box("job", d, mailbox=None, why_none="unreachable", exchange=None, now=now - 3 * DAY - HOUR)
    # 4. within its 24 h walltime, last read 5 hours ago (no steward)
    st = REFS["stale"]
    led.reserve_job("env-bbbbbbbbbbb2", st, session="s1", worst_case=48.0, nodes=2, rate=2.0, state="running",
                    native_id="4402", partition="long", walltime_s=24 * HOUR, now=now - 6 * HOUR)
    led.update_job(st, sched_state="RUNNING", meter_source="sacct", charged=2.0, committed=46.0,
                   metered_at=now - 5 * HOUR, live_seen_at=now - 5 * HOUR)
    led.close()
    return dict(REFS)


@pytest.fixture
def page_data(tmp_path):
    now = time.time()
    refs = build(tmp_path, now)
    led = Ledger.open(tmp_path)
    try:
        return tmp_path, now, refs, telemetry.timeline(led, now, minutes=180)
    finally:
        led.close()


def _by(p: dict, ref: str) -> dict:
    return next(h for h in p["holders"] if h["ref"] == ref)


def test_a_job_past_its_walltime_since_its_last_reading_is_ended_not_confirmed_and_in_no_figure_of_now(page_data):
    _tmp, now, refs, p = page_data
    dead = _by(p, refs["dead"])
    bound = now - 3 * DAY + 6 * HOUR + earlier.WALLTIME_GRACE_S           # governance.ran_out_at: #368's one rule
    assert (dead["live"], dead["phase"]) == (False, "unconfirmed")
    assert dead["ranOut"] == pytest.approx(bound) and dead["lastRead"] == pytest.approx(now - 3 * DAY)
    assert dead["notSampled"] == 0 and dead["nodes"] == []
    assert sum(h["rate"] for h in p["holders"] if h["live"]) == 5.0 + 1.0 + 2.0   # its 8/h is not billed now
    # a submit_job job that asked no requeue: the page's bound (telemetry.page_ran_out_at) and the meter's agree
    led = Ledger.open(_tmp)
    try:
        assert governance.ran_out_at(led.job(refs["dead"])) == pytest.approx(bound)
    finally:
        led.close()


def test_a_job_within_its_walltime_but_read_long_ago_is_live_and_says_when_it_was_read(page_data):
    _tmp, now, refs, p = page_data
    stale = _by(p, refs["stale"])
    assert stale["live"] and stale["phase"] == "running" and stale["lastRead"] == pytest.approx(now - 5 * HOUR)
    assert (stale["heard"], stale["notSampled"], stale["notSampledWhy"]) == (0, 2, "no steward was placed for it")


def test_a_whole_node_job_with_one_steward_is_five_nodes_one_reporting_and_bills_its_gpus(page_data):
    _tmp, _now, refs, p = page_data
    whole = _by(p, refs["whole"])
    assert (whole["nodesHeld"], whole["heard"], whole["notSampled"]) == (5, 1, 4)
    assert whole["notSampledWhy"] == "its steward samples only the node its job script runs on"
    assert whole["billsGpu"]                                                  # whole node + its GPUs listed (#395)
    [node] = whole["nodes"]
    assert node["g"] == 4 and node["cpuSrc"] == "node" and whole["sinceWhat"] == "started"
    assert (whole["shell"], whole["native"], whole["envelope"]) == ("main", "4242001.pbs01", "env-aaaaaaaaaaa1")
    single = _by(p, refs["single"])
    assert (single["heard"], single["notSampled"], single["billsGpu"]) == (1, 0, False)


def test_a_whole_node_job_s_idle_gpus_flag_gpu_idle_while_billed(page_data):
    tmp, now, refs, _p = page_data
    led = Ledger.open(tmp)
    try:
        [h] = [h for h in telemetry.view(led, now) if h.ref == refs["whole"]]
    finally:
        led.close()
    assert h.bills_gpu and "gpu_idle_billed" in [f.key for f in h.flags]


def test_a_job_not_held_whole_bills_no_gpu_for_gpus_it_did_not_ask(tmp_path):
    """The whole-node rule needs both: the job holds its nodes alone (the ledger) and its node lists GPUs (a sample)."""
    now = time.time()
    build(tmp_path, now)
    led = Ledger.open(tmp_path)
    try:
        led.update_job(REFS["whole"], whole_node=0)
        [h] = [h for h in telemetry.view(led, now) if h.ref == REFS["whole"]]
        assert not h.bills_gpu and "gpu_idle_billed" not in [f.key for f in h.flags]
    finally:
        led.close()


@pytest.mark.skipif(NODE is None, reason="the page's script runs under node")
def test_the_page_s_totals_leave_the_ended_job_out_and_count_nodes_not_sampled_apart(page_data):
    _tmp, _now, refs, p = page_data
    stub = ("globalThis.document = {getElementById: () => ({textContent: " + json.dumps(json.dumps(p)) + "})};"
            "globalThis.matchMedia = () => ({matches: false, addEventListener() {}});")
    probe = f"""
        const win = windowOf("1h");
        const sums = DATA.holders.map((h) => holderSummary(h, win));
        const tot = fleetTotals(sums);
        const by = (ref) => DATA.holders.find((h) => h.ref === ref);
        const w = by({json.dumps(refs["whole"])}), d = by({json.dumps(refs["dead"])});
        return {{live: tot.live, held: tot.held, reporting: tot.reporting, notSampled: tot.notSampled,
                 quiet: tot.quiet, bill: tot.bill, lead: leadSentence(w), phase: phaseWords(d), place: placeWords(w),
                 cpuName: METRIC.cpu(w)[0], stale: staleWords(by({json.dumps(refs["stale"])})),
                 flags: holderSummary(w, win).flagKeys}};
    """
    code = stub + "\n" + "\n".join(dashboard._asset(n) for n in dashboard.PAGE_JS if n != "page.js") + \
        "\nprocess.stdout.write(JSON.stringify((() => { " + probe + " })()));"
    run = subprocess.run([NODE, "-"], input=code, capture_output=True, text=True, timeout=120)
    assert run.returncode == 0, run.stderr[-3000:]
    got = json.loads(run.stdout)
    # the 8-node job ended (not confirmed) is in none of it: 3 running, 5 + 1 + 2 nodes, 8 node-hours an hour
    assert (got["live"], got["held"], got["reporting"], got["notSampled"], got["quiet"]) == (3, 8, 2, 6, 0)
    assert got["bill"] == {"node-hours": 8}
    assert got["lead"].startswith("Fakepbs · debug-scaling · 5 nodes, 1 reporting · running since ")
    assert got["lead"].endswith(" · 5 node-hours an hour")
    assert got["phase"] == "ended, not confirmed" and got["place"] == "Fakepbs · debug-scaling"
    assert got["cpuName"] == "Node CPU" and got["stale"] == "last read 5 h ago" and got["flags"] == ["gpu"]


def test_the_page_in_jsdom_reads_plainly(tmp_path):
    from tests.test_dashboard_billing import _run_page

    now = time.time()
    refs = build(tmp_path, now)
    out = _run_page(tmp_path, dashboard.page(tmp_path, hours=3.0, now=now))
    fl = out["fleetline"]
    assert "3 running" in fl and "8 nodes held: 2 reporting, 6 not sampled" in fl and "billed now 8 node-hours/h" in fl
    rows = {h["id"]: h for h in out["holders"]}
    assert rows[refs["dead"]]["gone"] and not rows[refs["whole"]]["gone"]
    assert "1 of 5 reporting" in rows[refs["whole"]]["text"] and "GPU idle" in rows[refs["whole"]]["text"]
    assert "last read 5 h ago" in rows[refs["stale"]]["text"]
    lead, drawer = out["lead"][refs["whole"]], out["drawers"][refs["whole"]]
    assert lead.startswith("Fakepbs · debug-scaling · 5 nodes, 1 reporting · running since")
    assert "4 of its 5 nodes are not sampled" in drawer and "Not sampled is not idle" in drawer
    assert out["rows"][refs["whole"]] == {"nodes": 5, "notSampled": 4, "band": False}   # one node: no line
    legend = out["legends"][refs["whole"]]
    assert "idle while billed" in legend and "not sampled" in legend and "OOM kill" not in legend
    assert "session main" not in drawer and "agent's shell session" in drawer      # an id, named, behind its disclosure
    dead = out["drawers"][refs["dead"]]
    assert "Ended, not confirmed" in dead and "walltime has run out since" in dead
    assert "Z" not in lead.split("since", 1)[1]                                     # local time, never UTC's "Z"
    assert "HPC_BRIDGE_TELEMETRY=0" in out["footer"]


# ---- round 2 (the coordinator's render of #397 from a real ledger, 2026-12-17) ------------------------------------------
# What it found: adopted jobs last read RUNNING days ago, far past their walltime, still counted as running and billing
# (the meter's bound, governance.ran_out_at, skips adopted jobs on purpose); a job adopted and never read read "running ·
# not read yet" and counted too; a multi-node job that had just ended lost its "1 of 5 sampled" and its rows not
# sampled. Shaped like those rows, made up: `build_r2`.

R2 = {"adopted": "job-eeeeeeeeeee5", "adopted_unread": "job-fffffffffff6", "finished": "job-aaaaaaaaaab7",
      "unread": "job-0000000000f8"}


def build_r2(state: Path, now: float) -> dict[str, str]:
    """`build`'s ledger plus: an adopted job (a time limit of its own: `unheld` 1) last read RUNNING (qstat) 5 days
    ago, its 4 h walltime long past, with no sighting but that reading (`live_seen_at` unset) and no steward; a job
    adopted RUNNING 5 days ago and never read since (its adoption's read is its sighting: review round 3); a job the
    ledger says runs that nothing ever saw running (its one reading listed nothing); and a 5-node whole-node job with
    one steward that ended 20 minutes ago."""
    refs = build(state, now)
    led = Ledger.open(state)
    a = R2["adopted"]
    led.reserve_job("env-bbbbbbbbbbb2", a, session="s1", worst_case=32.0, nodes=8, rate=8.0, state="running",
                    native_id="5501.pbs01", partition="workq", walltime_s=4 * HOUR, source="adopt", unheld=1,
                    now=now - 5 * DAY - HOUR)
    led.update_job(a, sched_state="RUNNING", meter_source="qstat", charged=3.0, committed=29.0,
                   metered_at=now - 5 * DAY)
    au = R2["adopted_unread"]
    led.reserve_job("env-bbbbbbbbbbb2", au, session="s1", worst_case=12.0, nodes=1, rate=1.0, state="running",
                    native_id="5502.pbs01", partition="workq", walltime_s=12 * HOUR, source="adopt", unheld=1,
                    now=now - 5 * DAY)
    u = R2["unread"]
    led.reserve_job("env-bbbbbbbbbbb2", u, session="s1", worst_case=8.0, nodes=2, rate=2.0, state="running",
                    native_id="5503", partition="workq", walltime_s=4 * HOUR, now=now - 3 * DAY)
    led.update_job(u, meter_source="missing", sched_state="UNKNOWN", committed=8.0)   # held at its worst case
    f = R2["finished"]
    led.reserve_job("env-aaaaaaaaaaa1", f, session="s1", worst_case=5.0, nodes=5, rate=5.0, state="running",
                    native_id="4242002.pbs01", partition="debug-scaling", walltime_s=HOUR, whole_node=1,
                    no_requeue=1, now=now - 70 * 60)
    _steward(led, f, now - 20 * 60, "x1001c0s1b0n0", "4242002.pbs01", 40, lambda i, n: {
        "node_cpu_pct": 55.0, "load1": 30.0, "ncpu": 64, "mem_total_mb": 515_000.0, "mem_used_mb": 90_000.0,
        "unknown": ["cgroup"], "gpus": [{"util": 70.0, "mem": 20_000.0, "total": 40_960.0} for _ in range(4)]})
    led.update_job(f, state="done", sched_state="COMPLETED", meter_source="qstat", exit_code=0, charged=0.9,
                   committed=0.0, metered_at=now - 15 * 60, ended_at=now - 20 * 60)
    led.close()
    return {**refs, **R2}


@pytest.fixture
def r2(tmp_path):
    now = time.time()
    refs = build_r2(tmp_path, now)
    led = Ledger.open(tmp_path)
    try:
        return tmp_path, now, refs, telemetry.timeline(led, now, minutes=180)
    finally:
        led.close()


def test_an_adopted_job_read_running_long_past_its_walltime_is_ended_not_confirmed_on_the_page(r2):
    """The page's bound (`telemetry.page_ran_out_at`), beside the meter's: a job read running cannot still run one
    time limit plus the kill grace after that reading, adopted or not; the meter's own rule, which keeps an adopted
    job (it may rerun), is left as it was."""
    tmp, now, refs, p = r2
    a = _by(p, refs["adopted"])
    assert (a["live"], a["phase"], a["mayRerun"], a["adopted"]) == (False, "unconfirmed", True, True)
    assert a["ranOut"] == pytest.approx(now - 5 * DAY + 4 * HOUR + earlier.WALLTIME_GRACE_S)
    led = Ledger.open(tmp)
    try:
        assert governance.ran_out_at(led.job(refs["adopted"])) is None                 # the meter's rule: unchanged
    finally:
        led.close()


def test_a_job_never_seen_running_is_never_running_and_in_no_figure_of_now(r2):
    _tmp, now, refs, p = r2
    u = _by(p, refs["unread"])
    assert (u["live"], u["phase"], u["lastRead"], u["sinceWhat"]) == (False, "unread", None, "submitted")
    assert u["since"] == pytest.approx(now - 3 * DAY)
    # what bills now: the three of `build` that run, none of these
    assert sum(h["rate"] for h in p["holders"] if h["live"]) == 5.0 + 1.0 + 2.0


def test_a_job_adopted_running_and_never_read_since_is_bounded_from_its_adoption(r2):
    """Review round 3: the adoption's own scheduler read saw it running (`telemetry.page_seen_at`), so its walltime
    bound counts from it — never "never read" forever, never "running" forever."""
    _tmp, now, refs, p = r2
    au = _by(p, refs["adopted_unread"])
    assert (au["live"], au["phase"], au["seenBy"], au["mayRerun"]) == (False, "unconfirmed", "adoption", True)
    assert au["lastRead"] == pytest.approx(now - 5 * DAY)
    assert au["ranOut"] == pytest.approx(now - 5 * DAY + 12 * HOUR + earlier.WALLTIME_GRACE_S)


def test_an_ended_job_keeps_its_k_of_n_sampled(r2):
    _tmp, _now, refs, p = r2
    f = _by(p, refs["finished"])
    assert (f["live"], f["phase"], f["outcome"]) == (False, "ended", "done")
    assert (f["nodesHeld"], f["heard"], f["notSampled"]) == (5, 1, 4)


@pytest.mark.skipif(NODE is None, reason="the page's script runs under node")
def test_the_page_s_totals_and_words_for_the_jobs_not_counted_now(r2):
    _tmp, _now, refs, p = r2
    stub = ("globalThis.document = {getElementById: () => ({textContent: " + json.dumps(json.dumps(p)) + "})};"
            "globalThis.matchMedia = () => ({matches: false, addEventListener() {}});")
    probe = f"""
        const win = windowOf("1h");
        const tot = fleetTotals(DATA.holders.map((h) => holderSummary(h, win)));
        const by = (ref) => DATA.holders.find((h) => h.ref === ref);
        const a = by({json.dumps(refs["adopted"])}), u = by({json.dumps(refs["unread"])});
        const au = by({json.dumps(refs["adopted_unread"])}), f = by({json.dumps(refs["finished"])});
        return {{live: tot.live, held: tot.held, bill: tot.bill, unread: tot.unread,
                 adopted: goneWords(a), adoptedUnread: goneWords(au), unreadWords: goneWords(u),
                 unreadLead: leadSentence(u), finishedNodes: nodesWords(f, 0), finishedLead: leadSentence(f)}};
    """
    code = stub + "\n" + "\n".join(dashboard._asset(n) for n in dashboard.PAGE_JS if n != "page.js") + \
        "\nprocess.stdout.write(JSON.stringify((() => { " + probe + " })()));"
    run = subprocess.run([NODE, "-"], input=code, capture_output=True, text=True, timeout=120)
    assert run.returncode == 0, run.stderr[-3000:]
    got = json.loads(run.stdout)
    assert (got["live"], got["held"], got["bill"], got["unread"]) == (3, 8, {"node-hours": 8}, 1)
    assert "may have re-run: not confirmed" in got["adopted"] and "last read running" in got["adopted"]
    assert got["adoptedUnread"].startswith("seen running when it was adopted ")
    assert "may have re-run: not confirmed" in got["adoptedUnread"]
    assert got["unreadWords"] == "not read since it was submitted 3 days ago"
    assert "never read" in got["unreadLead"] and "running" not in got["unreadLead"]
    assert got["finishedNodes"] == "1 of 5 sampled" and "5 nodes, 1 sampled" in got["finishedLead"]


@pytest.mark.skipif(NODE is None, reason="the page's script runs under node")
def test_an_adopted_job_the_scheduler_lists_no_more_says_so_on_the_page(r2):
    """Not "its walltime has run out": it has none that hpc-bridge knows (`governance.unlisted_stale_at`)."""
    from tests.test_dashboard_legible_r3 import _run_js

    tmp, now, _refs, _p = r2
    led = Ledger.open(tmp)
    try:
        led.reserve_job("env-bbbbbbbbbbb2", "job-00000000ad0f", session="s1", worst_case=8.0, nodes=1, rate=1.0,
                        state="running", native_id="5599.pbs01", partition="workq", source="adopt", now=now - 5 * DAY)
        led.update_job("job-00000000ad0f", sched_state="UNKNOWN", meter_source="missing", committed=8.0)
        governance.end_ran_out(led, [dict(led.job("job-00000000ad0f"))], now, unlisted={"job-00000000ad0f"})
        p = telemetry.timeline(led, now, minutes=180)
    finally:
        led.close()
    h = _by(p, "job-00000000ad0f")
    assert (h["live"], h["phase"], h["unlisted"]) == (False, "unconfirmed", True)
    got = _run_js(p, """
        const h = DATA.holders.find((x) => x.ref === "job-00000000ad0f");
        return {line: goneWords(h), notes: jobNotes(h, holderSummary(h, windowOf("1h"))).textContent};""")
    assert got["line"].startswith("not read running since it was adopted")   # (its adoption may have seen it run)
    assert got["line"].endswith("the scheduler lists it no more") and "walltime" not in got["line"]
    assert "lists it neither queued nor running" in got["notes"] and "walltime has run out" not in got["notes"]


def test_the_r2_page_in_jsdom(tmp_path):
    from tests.test_dashboard_billing import _run_page

    now = time.time()
    refs = build_r2(tmp_path, now)
    out = _run_page(tmp_path, dashboard.page(tmp_path, hours=3.0, now=now))
    fl = out["fleetline"]
    assert "3 running" in fl and "billed now 8 node-hours/h" in fl and "1 job never read: unknown" in fl, fl
    rows = {h["id"]: h for h in out["holders"]}
    for k in ("adopted", "adopted_unread", "unread", "dead"):
        assert rows[refs[k]]["gone"], k
    assert "may have re-run: not confirmed" in rows[refs["adopted"]]["text"]
    assert "seen running when it was adopted" in rows[refs["adopted_unread"]]["text"]
    assert "not read since it was submitted 3 days ago" in rows[refs["unread"]]["text"]
    assert "running" not in rows[refs["unread"]]["text"]
    assert "1 of 5 sampled" in rows[refs["finished"]]["text"] and not rows[refs["finished"]]["gone"]
    assert out["rows"][refs["finished"]] == {"nodes": 5, "notSampled": 4, "band": False}
    assert "Never read" in out["drawers"][refs["unread"]]
