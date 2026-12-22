"""The node telemetry page, the review of #397 (round 3; made-up ids only). Each case was a confirmed repro:

1. A job adopted while RUNNING — `sched_jobs._adopt_row` ledgers it from its OWN scheduler read, after the call's tick, so
   the row has no `metered_at` / `live_seen_at` until the next tick — read "never read" and dropped out of billed now
   two minutes after adoption with 12 h left. The adoption's read is a sighting (`telemetry.page_seen_at`).
2. A hand-adopted job with no time limit of its own carries its envelope's horizon as its walltime (`unheld` 0): the
   page's bound must never end it on that horizon (the real reason governance.ran_out_at skips adopted jobs).
3. A job the METER's bound already ended (governance.end_ran_out: state ended) whose steward sampled a minute ago read
   "ended, not confirmed": a fresh sample beats the bound — live, counted, said so.
4. The reverse of 1: an adopted job whose one tick failed (`meter_source` missing, `sched_state` UNKNOWN, no sighting
   time) read running forever. Its adoption is its sighting, so its walltime bound applies from it.
5. A hash naming a prototype key (`m=__proto__`) broke the page, and one bad hash wedged it (its listeners were added
   after the first drawer render).
6. A cgroup read with no memory limit (`memory.max` "max") was labelled "the job's own cgroup could not be read", every
   minute a gap: it is the job's own memory, its limit none set.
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
ENV = "env-0000000000a1"
NODE = shutil.which("node")


def _ledger(state: Path, now: float, fac: str = "fakepbs-personal") -> Ledger:
    led = Ledger.open(state)
    led.add_envelope(ENV, facility=fac, account=None, unit="node-hours", cap=1e4, deadline=now + 30 * DAY,
                     approved_by="s1", owner=Owner.here(), now=now - 6 * DAY)
    return led


def _by(p: dict, ref: str) -> dict:
    return next(h for h in p["holders"] if h["ref"] == ref)


def _adopted(led: Ledger, ref: str, now: float, *, ago: float, walltime_s: float, nodes: int, unheld: int, **kw):
    """Exactly the fields sched_jobs._adopt_row writes for a job its own read saw RUNNING."""
    led.reserve_job(ENV, ref, session="s1", worst_case=nodes * walltime_s / HOUR, tasks=1, nodes=nodes, account=None,
                    partition="workq", source="adopt", native_id=f"{ref[-4:]}.pbs01", state="running",
                    scheduler="pbs", walltime_s=walltime_s, rate=float(nodes), min_charge_h=None, deadline=None,
                    unheld=unheld, now=now - ago, **kw)


# ---- 1. the adoption's own read is a sighting ------------------------------------------------------------------------

def test_a_job_adopted_running_two_minutes_ago_is_counted_now(tmp_path):
    now = time.time()
    led = _ledger(tmp_path, now)
    _adopted(led, "job-00000000ad01", now, ago=120, walltime_s=12 * HOUR, nodes=8, unheld=1)
    p = telemetry.timeline(led, now, minutes=180)
    h = _by(p, "job-00000000ad01")
    assert (h["live"], h["phase"], h["seenBy"]) == (True, "running", "adoption")
    assert h["lastRead"] == pytest.approx(now - 120)
    assert sum(x["rate"] for x in p["holders"] if x["live"]) == 8.0


# ---- 2. no time limit of its own: never bound on the envelope's horizon -----------------------------------------------

def test_an_adopted_job_with_no_time_limit_is_never_bound_by_its_horizon(tmp_path):
    now = time.time()
    led = _ledger(tmp_path, now)
    _adopted(led, "job-00000000ad02", now, ago=4 * HOUR, walltime_s=2 * HOUR, nodes=4, unheld=0,
             hand="hand-0000000001")
    led.update_job("job-00000000ad02", sched_state="RUNNING", meter_source="qstat", charged=4.0, committed=4.0,
                   metered_at=now - 3 * HOUR, live_seen_at=now - 3 * HOUR, limit_s=None)
    assert telemetry.page_ran_out_at(led.job("job-00000000ad02")) is None
    p = telemetry.timeline(led, now, minutes=180)
    h = _by(p, "job-00000000ad02")
    assert h["live"] and h["phase"] == "running", (h["phase"], h["live"])


# ---- 3. a fresh steward sample beats the bound -----------------------------------------------------------------------

def _sampling(led: Ledger, ref: str, now: float, *, minutes: int = 30) -> None:
    agent = str(uuid.uuid4())
    led.add_steward_box("job", ref, mailbox=str(uuid.uuid4()), why_none=None,
                        exchange="https://exchange.example.invalid/v1", now=now - 3 * HOUR)
    led.hear("job", ref, {"v": 1, "kind": "started", "agent": agent, "seq": 1, "t": now - (minutes + 10) * 60,
                          "host": "n0001", "job": "7700001", "task": None, "scheduler": "slurm"},
             now - (minutes + 10) * 60)
    body = {"ncpu": 64, "mem_total_mb": 256_000.0, "job_cpu_used": 12.0, "job_cpus": 16, "job_mem_mb": 9_000.0,
            "job_mem_limit_mb": 32_000.0, "job_oom_kills": 0, "gpus": None, "unknown": []}
    rows = [(telemetry.clean_sample({"v": 1, "kind": "sample", "agent": agent, "seq": 2 + i,
                                     "t": now - (minutes - i) * 60 + 5, "host": "n0001", "period_s": 60.0, **body}),
             now - (minutes - i) * 60 + 6) for i in range(minutes)]   # the last one a minute ago
    led.add_samples("job", ref, rows)
    led.read_result("job", ref, ok=True, now=now - 5)


def test_a_job_the_meter_ended_on_its_bound_whose_steward_samples_now_is_live(tmp_path):
    now = time.time()
    led = _ledger(tmp_path, now, fac="fakeslurm")
    ref = "job-00000000ad05"
    led.reserve_job(ENV, ref, session="s1", worst_case=2.0, nodes=1, rate=1.0, state="running", native_id="7700001",
                    partition="cpu", walltime_s=HOUR, no_requeue=1, now=now - 3 * HOUR)
    led.update_job(ref, sched_state="RUNNING", meter_source="sacct", metered_at=now - 2.5 * HOUR,
                   live_seen_at=now - 2.5 * HOUR)
    led.update_job(ref, state="ended", sched_state="ENDED", meter_source=governance.RAN_OUT, ended_at=now - HOUR,
                   reason=governance.RAN_OUT_REASON)
    _sampling(led, ref, now)
    p = telemetry.timeline(led, now, minutes=180)
    h = _by(p, ref)
    assert (h["live"], h["phase"], h["ranOut"], h["sampledPastBound"]) == (True, "running", None, True)
    assert sum(x["rate"] for x in p["holders"] if x["live"]) == 1.0


# ---- 4. a failed first tick: the adoption is still its sighting, and the bound applies from it -----------------------

def test_an_adopted_job_whose_only_reading_failed_is_not_running_forever(tmp_path):
    now = time.time()
    led = _ledger(tmp_path, now)
    _adopted(led, "job-00000000ad03", now, ago=5 * DAY, walltime_s=4 * HOUR, nodes=8, unheld=1)
    led.update_job("job-00000000ad03", meter_source="missing", sched_state="UNKNOWN", charged=0.0, committed=32.0)
    p = telemetry.timeline(led, now, minutes=180)
    h = _by(p, "job-00000000ad03")
    assert (h["live"], h["phase"], h["seenBy"], h["mayRerun"]) == (False, "unconfirmed", "adoption", True)
    assert h["ranOut"] == pytest.approx(now - 5 * DAY + 4 * HOUR + earlier.WALLTIME_GRACE_S)
    assert sum(x["rate"] for x in p["holders"] if x["live"]) == 0.0


def test_a_running_row_with_no_sighting_at_all_is_never_read(tmp_path):
    """"Never read" is keyed on whether any sighting time exists: a row the ledger says runs that nothing ever saw
    running (no reading, no adoption read)."""
    now = time.time()
    led = _ledger(tmp_path, now)
    led.reserve_job(ENV, "job-00000000ad06", session="s1", worst_case=4.0, nodes=1, rate=1.0, state="running",
                    native_id="9100006.pbs01", walltime_s=4 * HOUR, now=now - DAY)
    led.update_job("job-00000000ad06", meter_source="missing", sched_state="UNKNOWN")
    h = _by(telemetry.timeline(led, now, minutes=180), "job-00000000ad06")
    assert (h["live"], h["phase"], h["lastRead"]) == (False, "unread", None)


# ---- the page's words for 1, 3 and 4 (the page's own script, under node: CI has it) ----------------------------------

def _run_js(payload: dict, probe: str) -> dict:
    """The page's scripts but its boot under plain node (CI has it), with a document just big enough to build the
    page's elements and read their text (`el`, `sv`, `textContent`): no jsdom needed."""
    stub = ("class N { constructor(t) { this.kids = []; this.style = {}; this.own = ''; }"
            "  append(...k) { this.kids.push(...k); } setAttribute() {} addEventListener() {}"
            "  get textContent() { return this.own + this.kids.map((k) => (typeof k === 'string' ? k : k.textContent))"
            "    .join(''); }"
            "  set textContent(v) { this.own = String(v); } }"
            "globalThis.Node = N;"
            "globalThis.document = {getElementById: () => ({textContent: " + json.dumps(json.dumps(payload)) + "}),"
            "  createElement: (t) => new N(t), createElementNS: (_n, t) => new N(t), createTextNode: (s) => s};"
            "globalThis.matchMedia = () => ({matches: false, addEventListener() {}});")
    code = stub + "\n" + "\n".join(dashboard._asset(n) for n in dashboard.PAGE_JS if n != "page.js") + \
        "\nprocess.stdout.write(JSON.stringify((() => { " + probe + " })()));"
    run = subprocess.run([NODE, "-"], input=code, capture_output=True, text=True, timeout=120)
    assert run.returncode == 0, run.stderr[-3000:]
    return json.loads(run.stdout)


@pytest.mark.skipif(NODE is None, reason="the page's script runs under node")
def test_the_page_says_what_was_seen(tmp_path):
    now = time.time()
    led = _ledger(tmp_path, now)
    _adopted(led, "job-00000000ad01", now, ago=120, walltime_s=12 * HOUR, nodes=8, unheld=1)
    _adopted(led, "job-00000000ad03", now, ago=5 * DAY, walltime_s=4 * HOUR, nodes=8, unheld=1)
    led.update_job("job-00000000ad03", meter_source="missing", sched_state="UNKNOWN")
    ref = "job-00000000ad05"
    led.reserve_job(ENV, ref, session="s1", worst_case=2.0, nodes=1, rate=1.0, state="ended", native_id="7700001",
                    partition="cpu", walltime_s=HOUR, no_requeue=1, now=now - 3 * HOUR)
    led.update_job(ref, sched_state="ENDED", meter_source=governance.RAN_OUT, metered_at=now - 2.5 * HOUR,
                   live_seen_at=now - 2.5 * HOUR, ended_at=now - HOUR)
    _sampling(led, ref, now)
    p = telemetry.timeline(led, now, minutes=180)
    got = _run_js(p, """
        const by = (ref) => DATA.holders.find((h) => h.ref === ref);
        const ul = (h) => jobNotes(h, holderSummary(h, windowOf("1h"))).textContent;
        return {fresh: ul(by("job-00000000ad01")), gone: goneWords(by("job-00000000ad03")),
                past: ul(by("job-00000000ad05")), pastLead: leadSentence(by("job-00000000ad05"))};""")
    assert "never read" not in got["fresh"].lower()
    assert got["gone"].startswith("seen running when it was adopted ") and "may have re-run: not confirmed" in got["gone"]
    assert "its steward sampled" in got["past"] and "counted as running" in got["past"]
    assert "ended" not in got["pastLead"] and "running" in got["pastLead"]


# ---- 5. a hash naming a prototype key never breaks the page -----------------------------------------------------------

@pytest.mark.skipif(NODE is None, reason="the page's script runs under node")
def test_hash_values_never_reach_an_object_s_prototype(tmp_path):
    from tests.test_dashboard_legible import build

    now = time.time()
    refs = build(tmp_path, now)
    led = Ledger.open(tmp_path)
    p = telemetry.timeline(led, now, minutes=180)
    led.close()
    got = _run_js(p, f"""
        const h = DATA.holders.find((x) => x.ref === {json.dumps(refs["whole"])});
        return {{m: ["__proto__", "constructor", "toString", "gpu", "mem", "nope"].map((m) => metricOf(m, h)),
                 w: ["__proto__", "constructor", "hasOwnProperty", "15m"].map((w) => windowOf(w).key)}};""")
    assert got["m"] == ["gpu", "gpu", "gpu", "gpu", "mem", "gpu"]        # its own default, never a prototype's
    assert got["w"] == ["1h", "1h", "1h", "15m"]


def test_a_bad_hash_never_wedges_the_page(tmp_path):
    from tests.test_dashboard_billing import _jsdom
    from tests.test_dashboard_legible import build

    got = _jsdom()
    if got is None:
        pytest.skip("jsdom is not on this machine (HPCB_JSDOM): nothing is downloaded")
    node, pkg = got
    now = time.time()
    refs = build(tmp_path, now)
    page = tmp_path / "page.html"
    page.write_text(dashboard.page(tmp_path, hours=3.0, now=now))
    probe = Path(__file__).with_name("dashboard_hash_probe.js")
    for hash_, opened in ((f"h={refs['whole']}&m=__proto__", True), (f"h={refs['whole']}&w=__proto__&m=constructor", True),
                          ("h=__proto__&n=__proto__", False)):
        run = subprocess.run([node, str(probe), pkg, str(page), hash_], capture_output=True, text=True, timeout=120)
        assert run.returncode == 0, run.stderr[-3000:]
        out = json.loads(run.stdout.strip().splitlines()[-1])
        assert out["errors"] == [], (hash_, out["errors"])
        assert out["rows"] >= 3 and out["opened"] is opened and not out["drawerStillOpenAfterHashCleared"], (hash_, out)
        if opened:   # the job's page, on its own default metric
            assert out["metric"] == "GPU", (hash_, out)


# ---- 6. a cgroup read with no memory limit is the job's own memory ----------------------------------------------------

def _no_limit_node(now: float) -> dict:
    body = {"ncpu": 64, "mem_total_mb": 256_000.0, "job_cpu_used": 12.0, "job_cpus": 16, "job_mem_mb": 240_000.0,
            "job_mem_limit_mb": None, "job_oom_kills": 0, "gpus": None, "unknown": []}   # cgroup read; no limit
    pts = [telemetry.point(now - (10 - i) * 60, now - (10 - i) * 60, body) for i in range(10)]
    h = telemetry.Holding(kind="job", ref="job-00000000ad04", agent="a", holder="job", session=None, facility="f",
                          partition="p", host="n0000", live=True, points=pts, began=now - 11 * 60)
    start = (now // 60) * 60 - 60 - 179 * 60
    return telemetry._node_series(h, start, 180)


def test_a_read_cgroup_with_no_memory_limit_is_not_called_unread():
    now = time.time()
    nd = _no_limit_node(now)
    assert (nd["cpuSrc"], nd["memSrc"], nd["memLimit"]) == ("job", "job", None)
    import base64
    mem = [b for b in base64.b64decode(nd["mem"]) if b != telemetry.NA]
    assert mem and all(b == 94 for b in mem)        # the job's 240,000 MB of the node's 256,000: never a gap


@pytest.mark.skipif(NODE is None, reason="the page's script runs under node")
def test_the_page_names_a_job_s_memory_with_no_limit_and_flags_no_limit_it_has_not():
    now = time.time()
    nd = _no_limit_node(now)
    p = {"v": 1, "now": (now // 60) * 60 - 60, "at": now, "T": 180, "rules": telemetry.timeline_rules(),
         "facilities": ["f"], "kinds": ["job"],
         "holders": [{"ref": "job-00000000ad04", "id": "job-00000000ad04", "kind": "job", "fac": "f", "part": "p",
                      "unit": "node-hours", "perNode": 1.0, "rate": 1.0, "nodesHeld": 1, "live": True,
                      "phase": "running", "heard": 1, "notSampled": 0, "nodes": [nd]}]}
    got = _run_js(p, """
        const h = DATA.holders[0], nd = h.nodes[0];
        let memBits = 0;
        for (let t = 0; t < T; t++) if (nd.fl[t] & B_MEM) memBits++;
        return {label: METRIC.mem(h), memBits};""")
    assert got["label"] == ["Memory", "Memory, % of the node's memory (no limit set)"]
    assert got["memBits"] == 0                      # 94 % of the node is no "near its limit": it has none


# ---- (logged as a test gap) `_admit` records whether a job holds its nodes whole -------------------------------------

@pytest.mark.slow
async def test_admit_writes_whether_the_job_holds_its_nodes_whole(tmp_path, monkeypatch):
    from hpc_bridge import login, stewards
    from tests.test_stewards import SLICED, TOKEN, _led, _submit, _world

    monkeypatch.setattr(login, "exchange_token", lambda app_factory=None: None)
    got = []
    for name, kw in (("whole", {}), ("sliced", {"partition": SLICED.name, "cores": 1})):   # "main": whole nodes
        w = _world(tmp_path / name, on=True)
        monkeypatch.setattr(stewards, "_now", w.clock)
        stewards.hand_token(w.app, TOKEN, w.clock.t + 48 * HOUR)
        out = await _submit(w.app, **kw)
        got.append(_led(w).job(out.job.job_id)["whole_node"])
    assert got == [1, 0]
