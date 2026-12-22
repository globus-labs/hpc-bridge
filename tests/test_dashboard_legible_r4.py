"""The node telemetry page reconciles with the spend meter in two numbers, never two states (the maintainer's call,
2026-12-17; made-up ids only):

- "billed now": node-hours an hour for the jobs that can be running now — unchanged;
- "held against your caps": what the spend meter still holds for the jobs the page counts in nothing now (ended, not
  confirmed; never read) until the scheduler confirms how they ended — each job's hold as its envelope counts it
  (`ledger.job_hold`, the figure `status` and the meter read: never a second computation), in its envelope's own unit,
  never summed across units. A job the page calls ended that the meter still holds reads as both, plainly; and one line
  says how it clears (the next connect to that facility reads it, or a stop).

A job the meter's own bound ended (`governance.end_ran_out`: state ended, still held until the accounting lists it) is in
that group too, with its hold, though no steward witnessed it.
"""
from __future__ import annotations

import json
import shutil
import subprocess
import time
from pathlib import Path

import pytest

from hpc_bridge import dashboard, governance, telemetry
from hpc_bridge.ledger import Ledger, Owner, job_hold
from tests.test_dashboard_legible import DAY, HOUR, build_r2

NODE = shutil.which("node")
R4 = {"gpu_dead": "job-0000000000c1", "bound_ended": "job-0000000000c2"}


def build_r4(state: Path, now: float) -> dict[str, str]:
    """`build_r2`'s ledger plus, in a GPU-hours envelope, a job last read running 2 days ago past its 3 h walltime
    (holds 12 GPU-hours); and a job the meter's bound already ended (`end_ran_out`), still holding 6 node-hours until
    the accounting lists it, no steward."""
    refs = build_r2(state, now)
    led = Ledger.open(state)
    led.add_envelope("env-0000000000c9", facility="fakegpu", account=None, unit="GPU-hours", cap=100.0,
                     deadline=now + 30 * DAY, approved_by="s1", owner=Owner.here(), now=now - 3 * DAY)
    g = R4["gpu_dead"]
    led.reserve_job("env-0000000000c9", g, session="s1", worst_case=12.0, nodes=1, gpus=4, rate=4.0, state="running",
                    native_id="6601", partition="gpu", walltime_s=3 * HOUR, no_requeue=1, now=now - 2 * DAY - HOUR)
    led.update_job(g, sched_state="RUNNING", meter_source="sacct", charged=2.0, committed=10.0,
                   metered_at=now - 2 * DAY, live_seen_at=now - 2 * DAY)
    b = R4["bound_ended"]
    led.reserve_job("env-bbbbbbbbbbb2", b, session="s1", worst_case=6.0, nodes=2, rate=2.0, state="running",
                    native_id="6602", partition="cpu", walltime_s=3 * HOUR, no_requeue=1, now=now - DAY - HOUR)
    led.update_job(b, sched_state="RUNNING", meter_source="sacct", charged=1.0, committed=5.0,
                   metered_at=now - DAY, live_seen_at=now - DAY)
    governance.end_ran_out(led, [led.job(b)], now)
    assert led.job(b)["state"] == "ended" and led.job(b)["meter_source"] == governance.RAN_OUT
    led.close()
    return {**refs, **R4}


@pytest.fixture
def r4(tmp_path):
    """(state dir, now, refs, the page's data, the ledger — open for the test, closed after it)."""
    now = time.time()
    refs = build_r4(tmp_path, now)
    led = Ledger.open(tmp_path)
    yield tmp_path, now, refs, telemetry.timeline(led, now, minutes=180), led
    led.close()


def _by(p: dict, ref: str) -> dict:
    return next(h for h in p["holders"] if h["ref"] == ref)


# node-hours the page's group holds: build's dead job 8 + 40; r2's adopted 3 + 29, adopted and never read since
# (its worst case: never metered) 12, the one never seen running 8; r4's bound-ended 1 + 5
HELD_NH = 48.0 + 32.0 + 12.0 + 8.0 + 6.0


def test_each_job_not_counted_now_carries_the_meter_s_hold(r4):
    _tmp, _now, refs, p, led = r4
    for k in ("dead", "adopted", "adopted_unread", "unread", "gpu_dead", "bound_ended"):
        h = _by(p, refs[k])
        assert h["phase"] in telemetry.NOT_NOW and not h["live"], (k, h["phase"])
        assert h["held"] == pytest.approx(job_hold(led.job(refs[k]))), k   # the meter's own figure
    assert (_by(p, refs["dead"])["held"], _by(p, refs["gpu_dead"])["held"]) == (48.0, 12.0)
    # a job the page counts now holds too, but "billed now" speaks for it: its hold is carried, never summed here
    assert _by(p, refs["whole"])["held"] == pytest.approx(job_hold(led.job(refs["whole"])))


def test_a_job_the_meter_s_bound_ended_is_in_the_group_with_its_hold(r4):
    _tmp, _now, refs, p, _led = r4
    b = _by(p, refs["bound_ended"])
    assert (b["live"], b["phase"], b["held"], b["nodes"]) == (False, "unconfirmed", 6.0, [])
    assert sum(h["rate"] for h in p["holders"] if h["live"]) == 5.0 + 1.0 + 2.0     # billed now: unchanged


def _run_js(payload: dict, probe: str) -> dict:
    stub = ("globalThis.document = {getElementById: () => ({textContent: " + json.dumps(json.dumps(payload)) + "})};"
            "globalThis.matchMedia = () => ({matches: false, addEventListener() {}});")
    code = stub + "\n" + "\n".join(dashboard._asset(n) for n in dashboard.PAGE_JS if n != "page.js") + \
        "\nprocess.stdout.write(JSON.stringify((() => { " + probe + " })()));"
    run = subprocess.run([NODE, "-"], input=code, capture_output=True, text=True, timeout=120)
    assert run.returncode == 0, run.stderr[-3000:]
    return json.loads(run.stdout)


@pytest.mark.skipif(NODE is None, reason="the page's script runs under node")
def test_the_page_s_two_numbers_each_unit_apart(r4):
    _tmp, _now, refs, p, _led = r4
    got = _run_js(p, f"""
        const tot = fleetTotals(DATA.holders.map((h) => holderSummary(h, windowOf("1h"))));
        const by = (ref) => DATA.holders.find((h) => h.ref === ref);
        return {{bill: tot.bill, capHeld: tot.capHeld, dead: heldWords(by({json.dumps(refs["dead"])})),
                 one: heldWords(by({json.dumps(refs["bound_ended"])}))}};""")
    assert got["bill"] == {"node-hours": 8}                                   # billing now: unchanged
    assert got["capHeld"] == {"node-hours": HELD_NH, "GPU-hours": 12}         # never summed across units
    assert got["dead"] == "still held: 48 node-hours" and got["one"] == "still held: 6 node-hours"


def test_the_page_reads_both_plainly_in_jsdom(tmp_path):
    from tests.test_dashboard_billing import _run_page

    now = time.time()
    refs = build_r4(tmp_path, now)
    out = _run_page(tmp_path, dashboard.page(tmp_path, hours=3.0, now=now))
    fl = out["fleetline"]
    assert "billed now 8 node-hours/h" in fl, fl
    # each unit apart, in the page's one order (units sorted), never summed
    assert (f"held against your caps: 12 GPU-hours · {HELD_NH:g} node-hours until the scheduler confirms") in fl, fl
    rows = {h["id"]: h for h in out["holders"]}
    dead = rows[refs["dead"]]["text"]
    assert rows[refs["dead"]]["gone"] and "ended, not confirmed" in dead and "still held: 48 node-hours" in dead
    assert "still held: 6 node-hours" in rows[refs["bound_ended"]]["text"]
    clear = (out["clear"] or "").lower()
    assert "the next connect to fakeslurm or fakegpu" in clear and "or a stop" in clear, out["clear"]
    page = out["drawers"][refs["dead"]]
    assert "Still held against your caps: 48 node-hours" in page and "next connect to Fakeslurm" in page, page
