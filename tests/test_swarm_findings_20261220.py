"""The small findings of the Aurora swarm runs S2b and S3 (2026-12-20; vault `Planned/Agent swarms.md` §13 "Phase 7",
`Modules/telemetry.md`, `dashboard.md`, `work_queue.md`, `swarm_nodes.md`, `Reference/Plugin packaging.md`; made-up ids,
hosts and figures only). Each written failing first, against bfab500a.

1. A finished job holds nothing: the page said of a COMPLETED job "holds 2.61 node-hours" → it says what it BILLED
   ("billed 2.61 node-hours: charged by the scheduler's accounting"; unread, "billed up to …: its worst case …"), and
   its ids table labels it "what it billed". A job still running, or one the page calls ended but the scheduler has
   not confirmed, still holds.
2. The listing understated a swarm's envelope: `status()` read the envelope's `spent` / `committed` columns, which only
   an envelope tick writes — a swarm's loop meters its job's row alone — so a closed swarm's envelope read "spent 0.0"
   where `status("swm-…")` said 2.6078 → the listing reads the same figures `status(id)` does (`governance.envelope_spend`:
   from its job rows), never less.
3. A counterpart that does not answer in time was phase `failed`, though the next poll found the command fine → phase
   `no_answer`: the answer was missed and the command's state is unknown; the notice is unchanged.
4. The overview's "Memory peak" column is the window's highest, while the memory flag was judged on the newest minute
   only: "Memory peak 92 %" beside an empty flag column (S2b) → the flag fires on the figure the row shows: a node at or
   above 90 % of its limit at any minute of the window. A share of the node's memory where its job sets no limit is
   marked so ("node") and flags nothing: there is no limit to be near.
5. A Windows checkout with core.autocrlf turned the hook launchers and `bin/run-with-uv` into CRLF, which breaks their
   `#!/bin/sh` → `.gitattributes` keeps every shell script, the `bin/` launcher and the hooks' Python LF on every OS.
"""
from __future__ import annotations

import subprocess
import time
import uuid
from pathlib import Path

import pytest

from hpc_bridge import dashboard, display, governance, sched_channel, telemetry
from hpc_bridge.ledger import Ledger, Owner
from tests.swarm_world import BASH, pbs_world
from tests.test_dashboard import NODE, _run_page_js
from tests.test_swarm_phase2 import COORD, W1, _fake_globus, _ledger
from tests.test_swarm_phase3 import _as, _assign, _on, _running

ROOT = Path(__file__).resolve().parents[1]
HOUR = 3600.0
ENV = "env-0123456789ab"
JOB = "job-aaaaaaaaaaaa"


def _env(led: Ledger, now: float) -> None:
    led.add_envelope(ENV, facility="fakehpc", account=None, unit="node-hours", cap=50.0, deadline=now + HOUR,
                     approved_by="s1", owner=Owner.here(), now=now - 4 * HOUR)


# ---- 1. a finished job says what it billed --------------------------------------------------------------------------

def test_a_finished_job_says_what_it_billed_never_what_it_holds(tmp_path):
    now = time.time()
    led = Ledger.open(tmp_path)
    _env(led, now)
    led.reserve_job(ENV, JOB, session="s1", worst_case=3.0, nodes=4, rate=4.0, state="running", native_id="5001",
                    walltime_s=0.75 * HOUR, no_requeue=1, now=now - HOUR)
    led.update_job(JOB, sched_state="RUNNING", meter_source="pbs", charged=1.2, committed=1.8, metered_at=now - 60,
                   live_seen_at=now - 60)
    running = telemetry._record(led, "job", JOB, now)
    assert running["billing"].startswith("holds 3 node-hours: charged and committed"), running["billing"]   # unchanged
    led.update_job(JOB, state="done", sched_state="COMPLETED", exit_code=0, charged=2.61, committed=0.0,
                   ended_at=now - 30)
    done = telemetry._record(led, "job", JOB, now)
    assert done["phase"] == "ended" and done["held"] == pytest.approx(2.61)
    assert done["billing"] == "billed 2.61 node-hours: charged by the scheduler's accounting", done["billing"]
    assert "holds" not in done["billing"]


def test_a_finished_job_the_meter_never_read_says_it_billed_up_to_its_worst_case(tmp_path):
    now = time.time()
    led = Ledger.open(tmp_path)
    _env(led, now)
    led.reserve_job(ENV, JOB, session="s1", worst_case=3.0, nodes=4, rate=4.0, state="cancelled", native_id="5001",
                    now=now - HOUR)
    rec = telemetry._record(led, "job", JOB, now)
    assert rec["billing"] == ("billed up to 3 node-hours: its worst case, until the meter reads the scheduler's "
                              "accounting"), rec["billing"]


def test_a_job_its_cancel_s_listing_ended_before_any_reading_billed_up_to_its_worst_case(tmp_path):
    """Review round 1 of #412, C1: `governance._end_unlisted` marks such a job `meter_source` "unlisted" though nothing read
    it (nothing charged, its worst case held) — never "billed 0 …: charged by the scheduler's accounting"."""
    now = time.time()
    led = Ledger.open(tmp_path)
    _env(led, now)
    led.reserve_job(ENV, JOB, session="s1", worst_case=3.0, nodes=4, rate=4.0, state="running", native_id="5001",
                    walltime_s=0.75 * HOUR, no_requeue=1, now=now - HOUR)
    governance._end_unlisted(led, [led.job(JOB)], listed=set())                  # its cancel's listing lists it no more
    j = led.job(JOB)
    assert j["state"] == "ended" and j["meter_source"] == "unlisted" and float(j["charged"] or 0) == 0.0, j
    rec = telemetry._record(led, "job", JOB, now)
    assert rec["phase"] == "ended" and rec["held"] == pytest.approx(3.0), rec
    assert rec["billing"] == ("billed up to 3 node-hours: its worst case, until the meter reads the scheduler's "
                              "accounting"), rec["billing"]


def test_a_refused_job_billed_nothing_and_float_noise_is_no_more(tmp_path):
    now = time.time()
    led = Ledger.open(tmp_path)
    _env(led, now)
    led.reserve_job(ENV, JOB, session="s1", worst_case=3.0, nodes=4, rate=4.0, state="refused", now=now - HOUR)
    assert telemetry._record(led, "job", JOB, now)["billing"] == "billed nothing: it was refused"
    led.update_job(JOB, state="done", sched_state="COMPLETED", exit_code=0, meter_source="pbs", charged=1.1,
                   committed=0.2 + 0.1 - 0.3)                               # 5.6e-17: float noise, nothing more
    words = telemetry._record(led, "job", JOB, now)["billing"]
    assert words == "billed 1.1 node-hours: charged by the scheduler's accounting", words


def test_a_job_the_page_ends_without_the_scheduler_s_word_still_holds(tmp_path):
    """The meter's own bound ended it (unconfirmed): the meter still holds it against the caps, so "holds" is right."""
    now = time.time()
    led = Ledger.open(tmp_path)
    _env(led, now)
    led.reserve_job(ENV, JOB, session="s1", worst_case=6.0, nodes=2, rate=2.0, state="running", native_id="5002",
                    partition="cpu", walltime_s=3 * HOUR, no_requeue=1, now=now - 2 * 86400)
    led.update_job(JOB, sched_state="RUNNING", meter_source="sacct", charged=1.0, committed=5.0,
                   metered_at=now - 86400, live_seen_at=now - 86400)
    governance.end_ran_out(led, [led.job(JOB)], now)
    rec = telemetry._record(led, "job", JOB, now)
    assert rec["phase"] == "unconfirmed" and rec["billing"].startswith("holds 6 node-hours"), rec


# ---- 2. the listing never understates an envelope --------------------------------------------------------------------

pytestmark_swarm = pytest.mark.skipif(BASH is None, reason="needs bash")


@pytestmark_swarm
async def test_the_listing_shows_a_swarm_envelope_s_figures_as_status_of_it_does(tmp_path, monkeypatch):
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = (await _running(w, g, monkeypatch)).swarm.swarm_id
    led = _ledger()
    eid, jid = str(led.swarm(sid)["envelope_id"]), str(led.swarm(sid)["job_id"])
    at = sched_channel._now()   # one instant for the two reads: its running job's figure is its clock's, which runs between them
    monkeypatch.setattr(sched_channel, "_now", lambda: at)

    # (no envelope tick in between: a swarm's envelope is never ticked — its loop meters its job's row — and the S3
    # session read `status()` and `status("swm-…")`, whose envelope is `governance.envelope_info`'s, a read of the job rows)
    def listed():
        return next(e for e in jobs_listing(w) if e.id == eid)

    # running, never metered: it holds its worst case — committed, as status(id) says it, never 0
    entry, info = listed(), governance.envelope_info(w.app, led.envelope(eid))
    assert info.committed > 0, info
    assert (entry.spent, entry.committed) == (info.spent, info.committed), (entry, info)
    # its job ended and was metered by the swarm's loop (its job row only), its envelope closed: the listing reads the
    # charge, as status(id) does — never "spent 0.0"
    led.update_job(jid, state="done", sched_state="COMPLETED", exit_code=0, meter_source="pbs", charged=2.6078,
                   committed=0.0, ended_at=w.clock.t)
    led.update_envelope(eid, state="closed", closed_at=w.clock.t)
    assert float(led.envelope(eid)["spent"] or 0.0) == 0.0                   # the tick-only column: never written
    entry, info = listed(), governance.envelope_info(w.app, led.envelope(eid))
    assert info.spent == pytest.approx(2.6078) and info.committed == 0, info
    assert (entry.spent, entry.committed) == (info.spent, info.committed), (entry, info)
    swarm = await _as(w.app, COORD, "status", id=sid)                         # what S3's status("swm-…") said
    assert swarm.envelope.spent == entry.spent, (swarm.envelope, entry)


def jobs_listing(w):
    """`status()` with no id: the listing (a read of the ledger: nothing is ticked)."""
    from hpc_bridge import ledger_listing

    return ledger_listing.listing(w.app).entries


# ---- 3. a missed answer is no_answer, never failed --------------------------------------------------------------------

@pytestmark_swarm
async def test_a_poll_whose_answer_is_missed_is_no_answer_and_the_next_poll_finds_the_command(tmp_path, monkeypatch):
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = (await _running(w, g, monkeypatch)).swarm.swarm_id
    h = (await _assign(w, sid, "w1")).handle
    started = await _on(w, W1, h, "sleep 2; echo fine")
    assert started.phase == "running" and started.task_id, started
    real = w.app.exchange.call
    missed = {"n": 0}

    async def call(cp, action, args, *, timeout):
        if action == "poll" and not missed["n"]:
            missed["n"] += 1
            raise TimeoutError()                                             # the counterpart busy: no answer in time
        return await real(cp, action, args, timeout=timeout)

    monkeypatch.setattr(w.app.exchange, "call", call)
    got = await _as(w.app, W1, "poll_task", task_id=started.task_id, wait=0)
    notice = got.notice or ""
    assert got.phase == "no_answer" and got.exit_code is None, got
    assert "No answer from node" in notice and "do not run it again" in notice, notice   # the notice: unchanged
    head = display.headline(got, display.Call(tool="poll_task"))
    assert "no answer" in head and "failed" not in head, head
    again = await _as(w.app, W1, "poll_task", task_id=started.task_id, wait=10)
    assert again.phase == "complete" and "fine" in again.stdout, again                  # the command was fine


@pytestmark_swarm
async def test_a_send_whose_answer_is_missed_is_no_answer(tmp_path, monkeypatch):
    from hpc_bridge import swarm_nodes

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = (await _running(w, g, monkeypatch)).swarm.swarm_id
    h = (await _assign(w, sid, "w1")).handle
    led = _ledger()
    node = next(n for n in led.swarm_slices(sid) if n["slice_id"] == led.swarm_handle(h)["idx"])
    got = swarm_nodes._no_answer(led, led.swarm(sid), node, h, 70.0, TimeoutError())
    assert got.phase == "no_answer" and "may or may not have run" in (got.notice or ""), got


def test_no_answer_is_a_shell_phase_of_the_product_s_model():
    from typing import get_args

    from hpc_bridge.models import ShellOutcome

    assert "no_answer" in get_args(ShellOutcome.model_fields["phase"].annotation)


# ---- 4. the memory flag fires on what the row shows -------------------------------------------------------------------

def _mem_job(tmp: Path, now: float, mem_mb: dict[int, float], *, limit_mb: float | None = 1000.0,
             cpu_missing: tuple[int, ...] = ()) -> None:
    """A running job with one steward that sampled every minute of the 180-minute window (179: now), its job's memory
    400 MB but at the minutes `mem_mb` names; `limit_mb` its cgroup's memory limit (None: none set, memory.max "max")
    on a node of 1000 MB; at the minutes `cpu_missing`, no CPU reading (as a steward's first sample, or one after a
    gap: its CPU is a delta of two readings, its memory read every time)."""
    led = Ledger.open(tmp)
    _env(led, now)
    led.reserve_job(ENV, JOB, session="s1", worst_case=8.0, state="running", rate=2.0, nodes=1, now=now - 4 * HOUR)
    led.add_steward_box("job", JOB, mailbox=str(uuid.uuid4()), why_none=None, exchange="x", now=now - 4 * HOUR)
    agent = str(uuid.uuid4())
    start = (now // 60) * 60 - 60 - 179 * 60
    led.hear("job", JOB, {"v": 1, "kind": "started", "agent": agent, "seq": 1, "t": now - 4 * HOUR, "host": "c0001",
                          "job": "1001", "scheduler": "slurm"}, now - 4 * HOUR)
    rows = []
    for k in range(180):
        at = start + k * 60 + 20
        body = {"v": 1, "kind": "sample", "agent": agent, "seq": 2 + k, "t": at - 2, "host": "c0001", "period_s": 60.0,
                "node_cpu_pct": 50.0, "ncpu": 8, "load1": 4.0, "mem_total_mb": 1000.0, "mem_used_mb": 600.0,
                "job_cpu_used": None if k in cpu_missing else 4.0, "job_cpus": 8, "job_mem_mb": mem_mb.get(k, 400.0),
                "job_oom_kills": 0,
                "gpus": None, "unknown": []}
        if limit_mb is not None:
            body["job_mem_limit_mb"] = limit_mb
        rows.append((telemetry.clean_sample(body), at))
    led.add_samples("job", JOB, rows)
    led.read_result("job", JOB, ok=True, now=now - 5)
    led.close()


def _payload(tmp: Path, now: float) -> dict:
    led = Ledger.open(tmp)
    try:
        return telemetry.timeline(led, now, minutes=180)
    finally:
        led.close()


ROW = """
    const out = {};
    for (const key of ["15m", "1h"]) {
      const win = windowOf(key), h = DATA.holders[0], s = holderSummary(h, win), n = holderNow(h, win);
      out[key] = {peak: n.memPeak, peakOfNode: n.memPeakNode, keys: s.flagKeys, max: s.memMax, since: s.memSince,
                  near: s.memNear.length, nodeFlag: nodeFlagNow(h.nodes[0])};
    }
    return out;"""


@pytest.mark.skipif(NODE is None, reason="the page's script runs under node")
def test_the_memory_flag_fires_on_the_peak_the_row_shows(tmp_path):
    now = time.time()
    _mem_job(tmp_path, now, {150: 920.0, 151: 900.0})          # 92 % of its 1000 MB limit half an hour ago; 40 % now
    got = _run_page_js(_payload(tmp_path, now), ROW)
    hour, quarter = got["1h"], got["15m"]
    assert hour["peak"] == 92 and hour["peakOfNode"] is None, hour       # the row: "Memory peak 92 %"
    assert "mem" in hour["keys"] and hour["near"] == 1, hour             # …and its flag, "Memory 92 %"
    assert (hour["max"], hour["since"]) == (92, 150), hour
    assert hour["nodeFlag"] is None, hour                                # the node's own flag now: memory 40 % now
    assert quarter["peak"] == 40 and "mem" not in quarter["keys"], quarter   # the last 15 min: no peak, no flag


@pytest.mark.skipif(NODE is None, reason="the page's script runs under node")
def test_memory_where_its_job_sets_no_limit_is_the_node_s_share_and_flags_nothing(tmp_path):
    now = time.time()
    _mem_job(tmp_path, now, {150: 950.0}, limit_mb=None)       # 95 % of the node's memory, its job's cgroup unlimited
    hour = _run_page_js(_payload(tmp_path, now), ROW)["1h"]
    assert hour["peak"] == 95 and "no memory limit" in (hour["peakOfNode"] or ""), hour   # said: "95 % node"
    assert "mem" not in hour["keys"], hour                                                 # no limit to be near


@pytest.mark.skipif(NODE is None, reason="the page's script runs under node")
def test_a_peak_at_a_minute_with_no_cpu_reading_is_flagged_as_the_row_shows_it(tmp_path):
    """Review round 1 of #412, C2: the flag's bit was set only on a minute with a CPU reading, while the column counts
    every minute with a memory reading — "Memory peak 92 %" with no flag again, where the peak fell on such a minute."""
    now = time.time()
    _mem_job(tmp_path, now, {150: 920.0}, cpu_missing=(150,))
    hour = _run_page_js(_payload(tmp_path, now), ROW)["1h"]
    assert hour["peak"] == 92 and hour["peakOfNode"] is None, hour
    assert "mem" in hour["keys"] and (hour["max"], hour["since"]) == (92, 150), hour


LABELS = """
    return DATA.holders.map((h) => ({ref: h.ref, phase: h.phase, label: billingLabel(h), billing: h.billing}));"""


@pytest.mark.skipif(NODE is None, reason="the page's script runs under node")
def test_the_ids_table_names_a_finished_job_s_words_what_it_billed(tmp_path):
    now = time.time()
    _mem_job(tmp_path, now, {})
    [running] = _run_page_js(_payload(tmp_path, now), LABELS)
    assert (running["phase"], running["label"]) == ("running", "what it holds"), running
    led = Ledger.open(tmp_path)
    led.update_job(JOB, state="done", sched_state="COMPLETED", exit_code=0, meter_source="sacct", charged=2.5,
                   committed=0.0, ended_at=now - 120)
    led.close()
    [done] = _run_page_js(_payload(tmp_path, now), LABELS)
    assert (done["phase"], done["label"]) == ("ended", "what it billed"), done
    assert done["billing"].startswith("billed 2.5 node-hours"), done


def test_the_page_s_row_and_the_ids_table_say_billed_and_the_memory_flag_in_jsdom(tmp_path):
    from tests.test_dashboard_billing import _run_page

    now = time.time()
    _mem_job(tmp_path, now, {150: 920.0})
    led = Ledger.open(tmp_path)
    led.update_job(JOB, meter_source="sacct", charged=1.5, committed=6.5, metered_at=now - 60, live_seen_at=now - 60)
    led.close()
    out = _run_page(tmp_path, dashboard.page(tmp_path, hours=3.0, now=now))
    [row] = out["holders"]
    assert "92 %" in row["text"] and "Memory 92 %" in row["text"], row["text"]          # the peak, and its flag
    page = out["drawers"][row["id"]]
    assert "reached 90 % or more of its limit in the last 1 h (highest 92 %" in page, page
    assert "what it holds" in page and "what it billed" not in page, page               # it runs: it holds
    led = Ledger.open(tmp_path)
    led.update_job(JOB, state="done", sched_state="COMPLETED", exit_code=0, charged=2.5, committed=0.0,
                   ended_at=now - 120)
    led.close()
    out = _run_page(tmp_path, dashboard.page(tmp_path, hours=3.0, now=now))
    page = out["drawers"][out["holders"][0]["id"]]
    assert "what it billed" in page and "billed 2.5 node-hours" in page and "what it holds" not in page, page


# ---- 5. LF on every OS -------------------------------------------------------------------------------------------------

def test_the_shell_scripts_launcher_and_hook_python_are_lf_committed_and_on_every_os():
    """Each tracked shell script, the `bin/` launcher and the hooks' Python: committed with LF only (no CR) and pinned
    LF by `.gitattributes`, so a Windows checkout with core.autocrlf keeps `#!/bin/sh` working."""
    got = subprocess.run(["git", "ls-files", "--eol", "--", "*.sh", "bin/*", "hooks/*.py"], cwd=ROOT,
                         capture_output=True, text=True, check=True).stdout
    rows = [line.split("\t", 1) for line in got.splitlines() if line.strip()]
    paths = {p for _info, p in rows}
    assert {"hooks/agent-stamp.sh", "hooks/credential-guard.sh", "hooks/agent_stamp.py", "bin/run-with-uv",
            "src/hpc_bridge/chunk_slots.sh", "src/hpc_bridge/row_wrapper.sh"} <= paths, sorted(paths)
    for info, path in rows:
        index, work, *attr = info.split()
        assert index == "i/lf", (path, info)                     # committed: LF only, no CR
        assert "eol=lf" in " ".join(attr), (path, info)          # pinned LF on every checkout
        assert work in ("w/lf", "w/"), (path, info)              # and LF in this checkout
    for path in paths:
        assert b"\r" not in (ROOT / path).read_bytes(), path


def test_the_hook_launchers_start_with_a_plain_shebang():
    for rel in ("hooks/agent-stamp.sh", "hooks/credential-guard.sh", "bin/run-with-uv"):
        first = (ROOT / rel).read_bytes().split(b"\n", 1)[0]
        assert first.startswith(b"#!") and not first.endswith(b"\r"), (rel, first)

