"""The node telemetry page (hpc_bridge.dashboard; vault `Planned/Node telemetry.md`, `Modules/dashboard.md`): the
timeline wall (the design survey's direction C). A prototype's tests.

What is pinned:
- the page is ONE self-contained document: nothing fetched (no `src=`, `<link>`, `@import`, external `url(`, `fetch`),
  its data inside one JSON script element that no text can end (`script_json`), every text the page shows put in by
  textContent (its script's rule; no `innerHTML`);
- `hpc-bridge dashboard` reads the ledger only (it never creates one just to look), writes the file, and `--serve`
  answers only a Host header naming localhost or 127.0.0.1 (any port), on 127.0.0.1;
- the data (`telemetry.timeline`): one per-minute series per node, grouped by holder; a gap stays a gap (255, never
  interpolated); a silent node is unknown, never failed;
- the page's own script, run under node where node is installed (CI's runners have it): the rows ordered by waste so
  far; a silent node reads "no report" (the grey hatch, "?"), never the red OOM flag; a gap is a gap; a minute whose
  sample is not in yet is neither (left empty, "not in yet") until its node is silent;
- the 600-node demo (scripts/dashboard_demo.py `build_fleet`) builds in reasonable time and size.
"""
from __future__ import annotations

import http.client
import importlib.util
import itertools
import json
import re
import shutil
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
import uuid
from pathlib import Path

import pytest

from hpc_bridge import dashboard, server, telemetry
from hpc_bridge.ledger import Ledger, Owner

ROOT = Path(__file__).resolve().parents[1]
NODE = shutil.which("node")
EVIL = '</script><script>alert("x")</script>'


def _demo_module():
    spec = importlib.util.spec_from_file_location("dashboard_demo", ROOT / "scripts" / "dashboard_demo.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def _small(tmp: Path) -> dict[str, str]:
    return _demo_module().build(tmp, time.time())


def _payload(tmp: Path, now: float | None = None) -> dict:
    led = Ledger.open(tmp)
    try:
        return telemetry.timeline(led, time.time() if now is None else now, minutes=180)
    finally:
        led.close()


# ---- self-contained, escaped -------------------------------------------------------------------------------------

def test_the_page_is_self_contained_and_no_text_can_break_out_of_it(tmp_path):
    _small(tmp_path)
    p = _payload(tmp_path)
    h = p["holders"][0]
    h["title"] = h["fac"] = h["billing"] = h["state"] = EVIL
    h["nodes"][0]["host"] = EVIL
    h["nodes"][0]["last"] = {EVIL: EVIL}
    page = dashboard.render(p, note=EVIL, source=EVIL)
    assert EVIL not in page and "alert(" not in page.replace('alert(\\"x\\")', "")   # never raw, anywhere
    assert page.count("<script") == 2 and page.count("</script>") == 2               # its data, its code
    data = re.search(r'<script type="application/json" id="hpcb-data">(.*?)</script>', page, re.S).group(1)
    got = json.loads(data)                                                            # the escaped text reads back
    assert got["note"] == EVIL and got["holders"][0]["nodes"][0]["host"] == EVIL
    for banned in (" src=", "<link", "@import", "fetch(", "XMLHttpRequest", "import(", "innerHTML"):
        assert banned not in page, banned
    assert re.findall(r"http://[^\"' )]+", page) == ["http://www.w3.org/2000/svg"]     # a namespace, never fetched
    # its one https URL: the user's page on it, a link the reader may follow (an <a href>, never fetched)
    assert re.findall(r"https://[^\"' )]+", page) == [dashboard.DOCS_URL]
    assert dashboard.DOCS_URL.startswith("https://github.com/globus-labs/hpc-bridge/blob/main/docs/user/stewards.md#")
    assert re.findall(r"url\(([^)]*)\)", page) == ["#hatchpat"]                       # an in-page pattern only
    assert "prefers-color-scheme: dark" in page and ':root[data-theme="dark"]' in page


def test_script_json_escapes_what_could_end_its_element():
    text = dashboard.script_json({"a": "</script>&<!--  "})
    assert "<" not in text and ">" not in text and "&" not in text and " " not in text
    assert json.loads(text) == {"a": "</script>&<!--  "}


# ---- the data: per-minute series; a gap stays a gap; silence is unknown ----------------------------------------------

def _bytes(b64: str) -> bytes:
    import base64

    return base64.b64decode(b64)


def _sampled_job(tmp: Path, now: float, minutes: list[int], *, kills_at: int | None = None) -> str:
    """A running job with one steward that sent a sample at each minute index of `minutes` (0 … 179, 179 now)."""
    led = Ledger.open(tmp)
    led.add_envelope("env-0123456789ab", facility="fakehpc", account=None, unit="node-hours", cap=50.0,
                     deadline=now + 3600, approved_by="s1", owner=Owner.here(), now=now - 4 * 3600)
    led.reserve_job("env-0123456789ab", "job-aaaaaaaaaaaa", session="s1", worst_case=8.0, state="running", rate=2.0,
                    nodes=1, now=now - 4 * 3600)
    led.add_steward_box("job", "job-aaaaaaaaaaaa", mailbox=str(uuid.uuid4()), why_none=None, exchange="x",
                        now=now - 4 * 3600)
    agent = str(uuid.uuid4())
    start = (now // 60) * 60 - 60 - 179 * 60
    led.hear("job", "job-aaaaaaaaaaaa", {"v": 1, "kind": "started", "agent": agent, "seq": 1, "t": now - 4 * 3600,
                                         "host": "c0001", "job": "1001", "scheduler": "slurm"}, now - 4 * 3600)
    rows = []
    for n, k in enumerate(minutes):
        at = start + k * 60 + 20
        rows.append((telemetry.clean_sample({
            "v": 1, "kind": "sample", "agent": agent, "seq": 2 + n, "t": at - 2, "host": "c0001", "period_s": 60.0,
            "node_cpu_pct": 50.0, "ncpu": 8, "load1": 4.0, "mem_total_mb": 1000.0, "mem_used_mb": 500.0,
            "job_cpu_used": 4.0, "job_cpus": 8, "job_mem_mb": 200.0, "job_mem_limit_mb": 1000.0,
            "job_oom_kills": 1 if kills_at is not None and k >= kills_at else 0, "gpus": None, "unknown": []}), at))
    led.add_samples("job", "job-aaaaaaaaaaaa", rows)
    led.read_result("job", "job-aaaaaaaaaaaa", ok=True, now=now - 5)
    led.close()
    return agent


def test_a_gap_stays_a_gap_and_the_last_column_holds_the_minute_now_running(tmp_path):
    now = time.time()
    _sampled_job(tmp_path, now, [k for k in range(180) if not 100 <= k < 110])   # ten minutes sent nothing
    [h] = _payload(tmp_path, now)["holders"]
    cpu = _bytes(h["nodes"][0]["cpu"])
    assert len(cpu) == 180 and all(cpu[k] == telemetry.NA for k in range(100, 110))   # never interpolated
    assert cpu[99] == 50 and cpu[110] == 50 and cpu[179] == 50                          # now: not a gap
    assert h["nodes"][0]["oom"] == [] and h["rate"] == 2.0 and h["perNode"] == 2.0


def test_a_silent_node_is_a_gap_to_now_and_never_an_oom(tmp_path):
    now = time.time()
    _sampled_job(tmp_path, now, list(range(160)))                                  # nothing for 20 minutes
    [h] = _payload(tmp_path, now)["holders"]
    node = h["nodes"][0]
    assert set(_bytes(node["cpu"])[160:]) == {telemetry.NA} and node["oom"] == [] and node["t1"] == 179


def test_an_oom_kill_is_the_minute_the_cgroup_s_count_rose(tmp_path):
    now = time.time()
    _sampled_job(tmp_path, now, list(range(180)), kills_at=150)
    [h] = _payload(tmp_path, now)["holders"]
    assert h["nodes"][0]["oom"] == [150] and h["nodes"][0]["kills"] == 1


# ---- the page's own script, under node ------------------------------------------------------------------------------

def _run_page_js(payload: dict, probe: str) -> dict:
    """The page's scripts but its boot (page.js) run under node with a stub document holding `payload`; `probe` is
    JavaScript whose last expression is printed as JSON."""
    stub = ("globalThis.document = {getElementById: () => ({textContent: " + json.dumps(json.dumps(payload)) + "})};"
            "globalThis.matchMedia = () => ({matches: false, addEventListener() {}});")
    code = stub + "\n" + "\n".join(dashboard._asset(n) for n in dashboard.PAGE_JS if n != "page.js") + \
        "\nprocess.stdout.write(JSON.stringify((() => { " + probe + " })()));"
    p = subprocess.run([NODE, "-"], input=code, capture_output=True, text=True, timeout=120)   # the script on stdin
    assert p.returncode == 0, p.stderr[-3000:]
    return json.loads(p.stdout)


@pytest.mark.slow
@pytest.mark.skipif(NODE is None, reason="the page's script runs under node")
def test_the_rows_are_ordered_by_waste_so_far(tmp_path):
    demo = _demo_module()
    now = time.time()
    refs = demo.build_fleet(tmp_path, now)
    got = _run_page_js(_payload(tmp_path, now), """
        const win = windowOf("1h");
        const ranked = rankHolders(DATA.holders.map((h) => holderSummary(h, win)));
        return ranked.map((s) => ({ref: s.h.ref, worst: s.worst, waste: s.wasteAcc, unit: s.h.wunit}));""")
    order = [r["ref"] for r in got]
    # idle while billed now, GPU before CPU, each by what it accrued: the stalled array, the 2-node GPU job, the OOM
    # job's idle GPUs, then the idle CPU job — then the other flags
    assert order[:4] == [refs["s17"], refs["310"], refs["201"], refs["244"]], got[:6]
    wasting = [r for r in got if r["worst"] <= 1]
    assert all(a["waste"] >= b["waste"] for a, b in itertools.pairwise(wasting) if a["worst"] == b["worst"]), wasting
    assert {r["ref"] for r in got[4:8]} >= {refs["260"], refs["190"], refs["a3"]}   # OOM, memory, silent next


@pytest.mark.slow
@pytest.mark.skipif(NODE is None, reason="the page's script runs under node")
def test_a_silent_node_reads_no_report_never_failed_and_a_gap_is_a_gap(tmp_path):
    demo = _demo_module()
    now = time.time()
    refs = demo.build_fleet(tmp_path, now)
    got = _run_page_js(_payload(tmp_path, now), f"""
        const win = windowOf("1h");
        const blk = DATA.holders.find((h) => h.ref === {json.dumps(refs["a3"])});
        const s = holderSummary(blk, win);
        const nd = blk.nodes[0];
        const last = nodeBucket(nd, "cpu", win.buckets[win.nb - 1]);
        const cl = DATA.holders.find((h) => h.ref === {json.dumps(refs["cl12"])});
        const gapT = 104;                                      // inside the 9-minute gap (minutes 100-108)
        const gapped = cl.nodes.filter((x) => [100, 101, 102, 103, 104, 105, 106, 107, 108].every((t) => x.cpu[t] === NA));
        const gapNode = gapped[0];
        return {{flag: nodeFlagNow(nd), silent: s.silent.length, ooms: s.ooms.length, keys: s.flagKeys,
                 lastIsNA: last.v === NA, oomBit: !!(last.fl & B_OOM), heardAgo: nd.now.heardAgo,
                 gapped: gapped.length, gap: valueAt(gapNode, "cpu", gapT) === NA,
                 gapMiss: !!(gapNode.fl[gapT] & B_MISS), gapBucket: nodeBucket(gapNode, "cpu", {{a: gapT, b: gapT + 1}}).v === NA,
                 failureColour: FLAGDEF.oom && FLAGDEF.silent ? [FLAGDEF.oom.icon, FLAGDEF.silent.icon] : null}};""")
    assert got["flag"] == "silent" and got["silent"] == 16 and got["ooms"] == 0 and got["keys"] == ["silent"]
    assert got["lastIsNA"] and not got["oomBit"] and got["heardAgo"] >= 14           # unknown, with its age
    assert got["failureColour"] == ["failure", "unknown"]                            # ✕ for an OOM, ? for silence
    assert got["gapped"] >= 6 and got["gap"] and got["gapMiss"] and got["gapBucket"]   # the 6 nodes' 9 minutes


# a document that can hold elements, for a part of the page that builds some: each one its tag, its attributes and its
# text; anything but textContent, setAttribute and append is an error
ELEMENTS = """
    globalThis.Node = class { constructor(tag) { this.tag = tag; this.kids = []; this.attrs = {}; }
        setAttribute(k, v) { this.attrs[k] = String(v); }
        append(...xs) { this.kids.push(...xs); }
        set textContent(v) { this.kids = [String(v)]; }
        get textContent() { return this.kids.map((k) => typeof k === "string" ? k : k.textContent).join(""); }
        set innerHTML(v) { throw new Error("innerHTML"); } };
    document.createElement = (tag) => new Node(tag);
    document.createTextNode = (v) => String(v);
    const all = (e) => [e.tag, ...e.kids.flatMap((k) => typeof k === "string" ? [] : all(k))];"""


@pytest.mark.skipif(NODE is None, reason="the page's script runs under node")
def test_a_node_s_drawer_shows_its_program_s_own_numbers_as_text(tmp_path):
    """`custom` in its last sample (what the program wrote to $HPCB_METRICS_FILE): its names are the program's, so they
    are text, and its own entries only — a name every object has (`constructor`) is a name like another."""
    now = time.time()
    agent = _sampled_job(tmp_path, now, list(range(178)))
    odd = {"loss": 0.123456789, "step": 12000, "delta": -3.5, "tiny": 0.00012, "constructor": 7.0, "toString": 8.0,
           "<img src=x onerror=alert(1)>": 1.0, "note": "text", "flag": True, "none": None, "bad": float("nan"),
           "worse": float("-inf")}
    led = Ledger.open(tmp_path)
    led.add_samples("job", "job-aaaaaaaaaaaa", [({"agent": agent, "seq": 999, "t": now - 30, "host": "c0001", "ncpu": 8,
                                                 "custom": odd, "custom_age_s": 95.0}, now - 30)])
    led.close()
    payload = _payload(tmp_path, now)
    dashboard.script_json(payload)                                                    # nothing in it JSON cannot carry
    show = ELEMENTS + """
        const one = (last) => { const e = ownNumbers({last}); return e && {text: e.textContent, tags: all(e)}; };"""
    got = _run_page_js(payload, show + """
        const nd = DATA.holders[0].nodes[0];
        return {its: one(nd.last), proto: one(JSON.parse('{"custom": {"__proto__": 4}}')),
                none: [{}, null, {custom: {}}, {custom: null}, {custom: "x"}, {custom: [1]}, {custom: 3}].map(one),
                unusable: one({unknown: ["gpu", "custom"]}), other: one({unknown: ["gpu"]}),
                part: one({custom: {loss: 0.5}, custom_age_s: 4, unknown: ["custom"]})};""")
    text = got["its"]["text"]
    for said in ("loss 0.123457", "step 12000", "delta -3.5", "tiny 0.00012", "constructor 7", "toString 8",
                 "<img src=x onerror=alert(1)> 1", "written 2 min before its last sample"):
        assert said in text, (said, text)
    for left in ("note", "flag", "none", "bad", "worse", "NaN", "Infinity"):
        assert left not in text, (left, text)
    assert set(got["its"]["tags"]) <= {"div", "span", "b"}                            # its markup made no element
    assert "__proto__ 4" in got["proto"]["text"] and got["none"] == [None] * 7 and got["other"] is None
    assert "$HPCB_METRICS_FILE" in got["unusable"]["text"] and "not be used" in got["unusable"]["text"]
    assert "loss 0.5" in got["part"]["text"] and "some of what it wrote could not be used" in got["part"]["text"]
    assert "could not be used" not in text                                            # (nothing says so of a file whole)


# ---- a minute whose sample is not in yet -----------------------------------------------------------------------------

def _watched_job(tmp: Path, now: float, nodes: dict[str, list[int]], *, second: dict[str, int] | None = None,
                 parts: dict[tuple[str, int], dict] | None = None, gpus: bool = False, began_s: float = 4 * 3600) -> None:
    """A running job begun `began_s` ago whose nodes each sampled at the minute indexes given (0 … 179, 179 the last
    whole minute), at its own second of the minute (`second`, else :20). The first is its steward's, the others have a
    node sampler. `parts`: what one of these samples said otherwise."""
    led, ref, agents = Ledger.open(tmp), "job-aaaaaaaaaaaa", {host: str(uuid.uuid4()) for host in nodes}
    lead = next(iter(nodes))
    led.add_envelope("env-0123456789ab", facility="fakehpc", account=None, unit="node-hours", cap=50.0,
                     deadline=now + 3600, approved_by="s1", owner=Owner.here(), now=now - 5 * 3600)
    led.reserve_job("env-0123456789ab", ref, session="s1", worst_case=20.0, state="running", rate=float(len(nodes)),
                    nodes=len(nodes), now=now - began_s)
    led.update_job(ref, sched_state="RUNNING", metered_at=now - 30, live_seen_at=now - 30, node_samplers=1)
    led.add_steward_box("job", ref, mailbox=str(uuid.uuid4()), why_none=None, exchange="x", now=now - began_s)
    led.hear("job", ref, {"v": 1, "kind": "started", "agent": agents[lead], "seq": 1, "t": now - began_s, "host": lead,
                          "job": "1001", "scheduler": "slurm"}, now - began_s)
    start = (now // 60) * 60 - 60 - 179 * 60
    for host, minutes in nodes.items():
        rows = []
        for n, k in enumerate(minutes):
            at = start + k * 60 + (second or {}).get(host, 20)
            rows.append((telemetry.clean_sample({
                "v": 1, "kind": "sample", "agent": agents[host], "seq": 2 + n, "t": at, "host": host, "period_s": 60.0,
                "ncpu": 8, "mem_total_mb": 1000.0, "job_cpu_used": 4.0, "job_cpus": 8, "job_mem_mb": 200.0,
                "job_mem_limit_mb": 1000.0, "job_oom_kills": 0, "unknown": [],
                "gpus": [{"util": 50.0, "mem": 100.0, "total": 1000.0}] if gpus else None,
                **({} if host == lead else {"lead": agents[lead]}), **(parts or {}).get((host, k), {})}), at + 1))
        led.add_samples("job", ref, rows)
    led.read_result("job", ref, ok=True, now=now - 5)
    led.close()


# a document whose canvases keep what is filled on them, and what the page draws of its one job in a window: the first
# minute of every cell hatched, by node (`rows`), in the overview's strip (`strip`) and in each of a node's own charts
# (`charts`); what the pointer reads on the last cell of each; and the chart's legend
DRAWN = ELEMENTS + """
    const HATCH = {setTransform() {}};
    globalThis.Node = class extends Node { constructor(tag) { super(tag); this.style = {}; this.on = {}; this.fills = []; }
        addEventListener(k, f) { this.on[k] = f; }
        getBoundingClientRect() { return {left: 0, top: 0, width: 1}; }
        getContext() { const fills = this.fills; return new Proxy({}, {set: (t, k, v) => { t[k] = v; return true; },
            get: (t, k) => k === "fillRect" ? (x) => fills.push({x, how: t.fillStyle}) : k === "createPattern" ? () => HATCH
                : k in t ? t[k] : () => {}}); } };
    document.createElementNS = (ns, tag) => new Node(tag);
    globalThis.window = {}; globalThis.DOMMatrix = class { scale() { return this; } };
    C = {ramp: ["0", "1", "2", "3", "4"]};
    let tip = [];
    showTip = (x, y, kids) => { tip = kids.filter(Boolean).map((k) => k.textContent); };
    const under = (e, is) => [...(is(e) ? [e] : []), ...e.kids.flatMap((k) => typeof k === "string" ? [] : under(k, is))];
    const hover = (e, x) => { e.on.pointermove({clientX: x, clientY: 0}); return tip; };
    const look = (key, metric) => {
        const h = DATA.holders[0], win = windowOf(key), W = 720, end = 1 - 0.5 / win.nb;
        const cells = (cv, wide) => cv.fills.filter((f) => f.how === HATCH).map((f) => win.buckets[Math.round(f.x * win.nb / wide)].a);
        const chart = nodeChart(h, metric, win, W + 168 + 96, null), strip = stripCanvas(h, win);
        const out = {rows: {}, charts: {}, tips: {}, strip: cells(strip, STRIPW), stripTip: hover(strip, end),
                     legend: legend(chart.legend, "x").textContent, lead: leadSentence(h), now: {},
                     reporting: fleetTotals([holderSummary(h, win)]).reporting};
        for (const cv of under(chart.chart, (e) => e.tag === "canvas" && / over the last /.test(e.attrs["aria-label"]))) {
            const host = cv.attrs["aria-label"].split(":")[0];
            out.rows[host] = cells(cv, W); out.tips[host] = [hover(cv, end)];
        }
        for (const r of under(chart.chart, (e) => e.attrs["data-node"])) out.now[h.nodes[r.attrs["data-node"]].host] = r.kids[2].textContent;
        for (const nd of h.nodes) {
            const pw = 202, own = nodeDetail(nd, win);
            out.charts[nd.host] = Object.fromEntries(under(own, (e) => e.tag === "figure").map((f) => [f.kids[0].textContent.split(" · ")[0],
                under(f, (e) => e.attrs.class === "sm-gap").flatMap((g) => {
                    const a = win.start + Math.round(g.attrs.x * win.min / pw), n = Math.round(g.attrs.width * win.min / pw);
                    return Array.from({length: n}, (_, i) => a + i); })]));
            out.tips[nd.host].push(hover(under(own, (e) => e.tag === "svg" && e.on.pointermove)[0], (win.min - 0.5) / win.min * pw / 240));
        }
        return out;
    };"""
NOT_YET = "not in yet"


def _drawn(tmp: Path, now: float, window: str = "1h", metric: str = "cpu") -> dict:
    return _run_page_js(_payload(tmp, now), DRAWN + f"return look({window!r}, {metric!r});")


def _just_after_the_minute() -> float:
    return (time.time() // 60) * 60 - 50


@pytest.mark.skipif(NODE is None, reason="the page's script runs under node")
@pytest.mark.parametrize("window", ["15m", "1h", "3h"])
@pytest.mark.parametrize("late", [("c0001",), ("c0001", "c0002")], ids=["one is late", "both are"])
def test_a_node_whose_last_minute_is_not_in_yet_has_no_gap(tmp_path, late, window):
    """Each node samples once a minute, at its own second, and hpc-bridge reads the samples once a minute: just after a
    minute turns, that of a node that samples late in it is not read yet. The page said "all reporting" beside a cell
    hatched as "no sample: unknown, not idle"."""
    now, both = _just_after_the_minute(), ("c0001", "c0002")
    _watched_job(tmp_path, now, {host: list(range(179 if host in late else 180)) for host in both},
                 second={"c0001": 56, "c0002": 23})
    got = _drawn(tmp_path, now, window)
    assert "2 nodes, all reporting" in got["lead"] and got["now"] == dict.fromkeys(both, "50 %"), got
    assert got["rows"] == {"c0001": [], "c0002": []} and got["strip"] == [], got
    assert got["charts"] == {host: {"CPU": [], "Memory": []} for host in both}, got
    assert "no report" not in got["legend"] and "unknown" not in got["legend"], got["legend"]
    for host in both:
        row, own = got["tips"][host]
        assert own[1:] == ([f"CPU: {NOT_YET}", f"Memory: {NOT_YET}"] if host in late else ["CPU: 50 %", "Memory: 20 %"])
        if window != "3h":   # (there a cell is two minutes, and the first of them is in)
            assert row[0] == (NOT_YET if host in late else "50 %") and not any("unknown" in s for s in row), row
    if window != "3h":
        assert got["stripTip"][0] == (NOT_YET if len(late) == 2 else "50 % CPU"), got["stripTip"]


@pytest.mark.skipif(NODE is None, reason="the page's script runs under node")
@pytest.mark.parametrize("window, last, hatched", [
    ("1h", 177, []), ("1h", 176, [177, 178, 179]), ("3h", 177, []), ("3h", 175, [176, 178])])
def test_a_node_three_minutes_without_a_sample_is_hatched_from_its_last(tmp_path, window, last, hatched):
    """The rule the header goes by (`silentN`): until then it reports, and no minute of it is a gap."""
    now = _just_after_the_minute()
    _watched_job(tmp_path, now, {"c0001": list(range(last + 1))})
    got = _drawn(tmp_path, now, window)
    assert got["rows"]["c0001"] == hatched and got["strip"] == hatched, got
    assert got["charts"]["c0001"]["CPU"] == list(range(last + 1, 180) if hatched else []), got
    said = "no report" if hatched else NOT_YET
    assert got["tips"]["c0001"][0][0] == said and got["stripTip"][0] == said, got
    assert ("no report" in got["legend"]) == bool(hatched) and got["reporting"] == (0 if hatched else 1), got
    assert ("1 node, no report" in got["lead"]) == bool(hatched), got["lead"]


@pytest.mark.skipif(NODE is None, reason="the page's script runs under node")
@pytest.mark.parametrize("window, hatched", [("1h", [174, 175]), ("3h", [174])])
def test_minutes_missed_between_two_samples_stay_a_gap_beside_one_not_in_yet(tmp_path, window, hatched):
    now = _just_after_the_minute()
    _watched_job(tmp_path, now, {"c0001": [k for k in range(178) if k not in (174, 175)]})   # (178 and 179: not in yet)
    got = _drawn(tmp_path, now, window)
    assert got["rows"]["c0001"] == hatched and got["strip"] == hatched, got
    assert got["charts"]["c0001"] == {"CPU": [174, 175], "Memory": [174, 175]}, got
    assert got["tips"]["c0001"][0][0] == NOT_YET and "no report" in got["legend"], got


@pytest.mark.skipif(NODE is None, reason="the page's script runs under node")
@pytest.mark.parametrize("window", ["1h", "3h"])
@pytest.mark.parametrize("metric, said", [("cpu", {"job_cpu_used": None, "unknown": ["cpu"]}),
                                          ("gpu", {"gpus": None, "unknown": ["gpu"]})])
def test_a_sample_with_a_part_unread_is_hatched_as_unread_though_the_next_is_not_in_yet(tmp_path, metric, said, window):
    """Its newest sample came, and says that it could not read that part: a cell of its minute, or of it and the one
    after, is no cell to wait for."""
    now = _just_after_the_minute()
    _watched_job(tmp_path, now, {"c0001": list(range(179))}, gpus=True, parts={("c0001", 178): said})
    got = _drawn(tmp_path, now, window, metric)
    assert got["rows"]["c0001"] == [178] and got["strip"] == ([178] if metric == "gpu" else []), got   # (its strip: GPUs)
    assert got["charts"]["c0001"][metric.upper() + (" 0" if metric == "gpu" else "")] == [178], got
    assert "could not be read" in got["legend"] and "no report" not in got["legend"], got["legend"]
    tip = got["tips"]["c0001"][0]
    assert tip[0] == (NOT_YET if window == "1h" else "not read"), tip


@pytest.mark.skipif(NODE is None, reason="the page's script runs under node")
@pytest.mark.parametrize("minutes_ago, hatched", [(1, []), (2, []), (3, [177, 178, 179]), (9, list(range(171, 180)))])
def test_a_node_that_has_never_sampled_is_waited_for_as_long_as_any_other(tmp_path, minutes_ago, hatched):
    """Its steward has started, and its first sample is not in. It is not said to report before that."""
    now = _just_after_the_minute()
    _watched_job(tmp_path, now, {"c0001": []}, began_s=minutes_ago * 60 + 5)
    got = _drawn(tmp_path, now)
    assert got["rows"]["c0001"] == hatched and got["strip"] == hatched, got
    said = "no report" if hatched else NOT_YET
    assert got["tips"]["c0001"][0][0] == said and got["stripTip"][0] == said and got["now"]["c0001"] == said, got
    assert got["reporting"] == 0 and "1 node, no report" in got["lead"], got
    assert "blank: not held then" + ("" if hatched else ", or not in yet") in got["legend"], got["legend"]
    assert ("unknown" in got["legend"]) == bool(hatched), got["legend"]


# what the overview's chip and the job's page say of a job that sent nothing for a while; its nodes begin at `t0`
NO_REPORT = DRAWN + """
    const h = DATA.holders[0], s = holderSummary(h, windowOf("1h"));
    return {chip: holderChip(s).textContent, note: jobNotes(h, s).textContent, t0: h.nodes[0].t0,
            at: Object.fromEntries(Array.from({length: T}, (_, t) => [t, clock(t)]))};"""


@pytest.mark.skipif(NODE is None, reason="the page's script runs under node")
@pytest.mark.parametrize("nodes, began, age, since", [
    ([[]], 9, "9m ago", 171), ([[]], 75, "1h15 ago", 105), ([[], range(171, 175)], 9, "9m ago", 171),
    ([range(171, 175)], 9, "5m ago", 174), ([[171]], 9, "8m ago", 171)],
    ids=["never", "never, for longer", "one of two never", "heard for a while", "heard once"])
def test_a_node_that_never_sampled_is_silent_since_it_began(tmp_path, nodes, began, age, since):
    """It was said to be silent since the page's first minute: "No report 3h ago" of a job nine minutes old."""
    now, them = _just_after_the_minute(), []
    for i, minutes in enumerate(nodes):   # each from a ledger of its own: a job's node is listed once it is heard of
        (tmp_path / str(i)).mkdir()
        _watched_job(tmp_path / str(i), now, {f"c000{i}": list(minutes)}, began_s=began * 60 + 5)
        them.append(_payload(tmp_path / str(i), now))
    page = them[0]
    page["holders"][0]["nodes"] = [nd for p in them for nd in p["holders"][0]["nodes"]]
    got = _run_page_js(page, NO_REPORT)
    assert got["t0"] == 180 - began and got["chip"] == f"No report{age}", got
    assert f"sent nothing since {got['at'][str(since)]}. Unknown, not idle" in got["note"], got["note"]


@pytest.mark.skipif(NODE is None, reason="the page's script runs under node")
@pytest.mark.parametrize("window, silent_from, hatched", [("1h", 170, [179]), ("3h", 170, [178]), ("1h", 180, []), ("3h", 180, [])])
def test_the_strip_waits_for_a_minute_only_where_every_node_missing_it_is_waited_for(tmp_path, window, silent_from, hatched):
    now = _just_after_the_minute()
    last = 179 if window == "1h" else 178   # (both miss all of the last cell)
    _watched_job(tmp_path, now, {"c0001": list(range(min(silent_from, last))), "c0002": list(range(last))})
    got = _drawn(tmp_path, now, window)
    assert got["strip"] == hatched and got["rows"]["c0002"] == [], got
    assert got["stripTip"][0] == ("no report" if hatched else NOT_YET), got


# ---- scale ----------------------------------------------------------------------------------------------------------

@pytest.mark.slow
def test_the_600_node_demo_page_builds_in_reasonable_time_and_size(tmp_path):
    demo = _demo_module()
    t0 = time.monotonic()
    now = time.time()
    demo.build_fleet(tmp_path, now)
    out = tmp_path / "page.html"
    size = demo.write_page(tmp_path, out, now)
    took = time.monotonic() - t0
    p = _payload(tmp_path, now)
    assert len(p["holders"]) == 30 and sum(len(h["nodes"]) for h in p["holders"]) >= 590
    assert took < 90 and size < 4 * 1024 * 1024, (took, size)
    assert out.read_text().startswith("<!DOCTYPE html>")


# ---- the command ----------------------------------------------------------------------------------------------------

def test_the_command_never_creates_a_ledger_just_to_look(tmp_path, capsys):
    empty = tmp_path / "state"
    empty.mkdir()
    assert dashboard.main(["--state-dir", str(empty)]) == 1
    assert list(empty.iterdir()) == [] and "no ledger" in capsys.readouterr().err


def test_the_command_writes_the_page(tmp_path, capsys):
    _small(tmp_path)
    out = tmp_path / "page.html"
    assert dashboard.main(["--state-dir", str(tmp_path), "--out", str(out), "--hours", "3"]) == 0
    assert out.read_text().startswith("<!DOCTYPE html>") and str(out) in capsys.readouterr().out


def test_hpc_bridge_dashboard_is_the_console_script_s_subcommand(monkeypatch):
    got: list[list[str]] = []
    monkeypatch.setattr(dashboard, "main", lambda argv: got.append(argv) or 0)
    monkeypatch.setattr(sys, "argv", ["hpc-bridge", "dashboard", "--hours", "2"])
    with pytest.raises(SystemExit) as e:
        server.main()
    assert e.value.code == 0 and got == [["--hours", "2"]]


def test_the_page_writes_the_home_directory_as_a_tilde(tmp_path, monkeypatch):
    _small(tmp_path)
    monkeypatch.setattr(Path, "home", classmethod(lambda cls: tmp_path.parent))
    page = dashboard.page(tmp_path, hours=3.0)
    assert str(tmp_path) not in page and f"ledger ~/{tmp_path.name}/ledger.sqlite3" in page


def test_serve_binds_loopback_only_checks_the_host_name_and_rebuilds_the_page(tmp_path):
    _small(tmp_path)
    httpd = dashboard.serve(tmp_path, port=0, hours=3.0)
    try:
        assert httpd.server_address[0] == "127.0.0.1"
        t = threading.Thread(target=httpd.serve_forever, daemon=True)
        t.start()
        url = f"http://127.0.0.1:{httpd.server_address[1]}"
        with urllib.request.urlopen(url + "/", timeout=10) as r:
            body = r.read().decode()
            assert r.status == 200 and r.headers["Content-Type"].startswith("text/html")
        assert f'"refresh":{dashboard.REFRESH_S}' in body and 'id="hpcb-data"' in body   # its script reloads it
        # (the view kept across the reload, and the <noscript> refresh: tests/test_dashboard_keep_view.py)
        with pytest.raises(urllib.error.HTTPError) as e:
            urllib.request.urlopen(url + "/ledger.sqlite3", timeout=10)
        assert e.value.code == 404
        port = httpd.server_address[1]
        for host, want in ((f"localhost:{port}", 200), ("LOCALHOST:9999", 200), ("127.0.0.1", 200),
                           ("127.0.0.1:18765", 200),   # any port (ssh -L, an editor's forwarding)
                           ("attacker.example:8765", 403), (f"evil.example:{port}", 403), ("localhost.evil:1", 403),
                           ("127.0.0.1.nip.io:80", 403), ("", 403)):   # DNS rebinding: refused
            c = http.client.HTTPConnection("127.0.0.1", port, timeout=10)
            c.putrequest("GET", "/", skip_host=True)
            if host:
                c.putheader("Host", host)
            c.endheaders()
            r = c.getresponse()
            r.read()
            assert r.status == want, host
            c.close()
    finally:
        httpd.shutdown()
        httpd.server_close()


def test_an_empty_ledger_draws_an_empty_wall(tmp_path):
    Ledger.open(tmp_path).close()
    page = dashboard.page(tmp_path, hours=3.0)
    data = json.loads(re.search(r'id="hpcb-data">(.*?)</script>', page, re.S).group(1))
    assert data["holders"] == [] and data["T"] == 180
