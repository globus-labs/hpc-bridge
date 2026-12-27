"""The node telemetry page never understates what bills (the telemetry default's review, blocker B3).

The review found four ways the page's billing figures fell short of the ledger's, against hpc-bridge's rule that spend
is never understated:
- an array: the product stores a job's rate PER TASK (sched_jobs.Spec.rate), but the page showed it as the whole record's
  (10 tasks running at 2.0/h showed "2.0/h", the truth 20) and a node's as that over every task's nodes;
- a live record with no steward heard, or none at all (a facility whose nodes cannot reach the exchange), was left out
  of "billed now", or named only in the footer;
- a multi-node block's rate was the number of its stewards heard, not its nodes;
- a node never heard read "0 … so far" while unknown.

Pinned here: `telemetry.timeline`'s figures against the ledger's rates for an array (metered, unmetered with a
throttle, and its tasks heard sampling as a floor), a multi-node block, a record never heard and records with no
steward (one placed with none, one with no steward row); then THE PAGE ITSELF, run in jsdom
(tests/dashboard_dom.js), for its fleet line and each holder's drawer — where jsdom is on this machine (`HPCB_JSDOM`,
the jsdom package's directory, and node on the PATH or `HPCB_NODE`; nothing is downloaded: skipped without them).
"""
from __future__ import annotations

import json
import os
import shutil
import subprocess
import time
import uuid
from pathlib import Path

import pytest

from hpc_bridge import dashboard, telemetry
from hpc_bridge.ledger import Ledger, Owner

HOUR = 3600.0
ENV = "env-0123456789ab"


def _ledger(tmp_path: Path, now: float) -> Ledger:
    led = Ledger.open(tmp_path)
    led.add_envelope(ENV, facility="fac", account=None, unit="node-hours", cap=1e4, deadline=now + 24 * HOUR,
                     approved_by="s1", owner=Owner.here(), now=now - 6 * HOUR)
    return led


def _steward(led: Ledger, kind: str, ref: str, now: float, *, host: str, task: str | None = None,
             box: str | None = None, minutes: int = 30, cpu: float = 30.0) -> str:
    """A steward of record (`kind`, `ref`) heard start and sampling once a minute for `minutes`, up to now."""
    agent = str(uuid.uuid4())
    if led.steward_box(kind, ref) is None:
        led.add_steward_box(kind, ref, mailbox=box or str(uuid.uuid4()), why_none=None,
                            exchange="https://exchange.example.invalid/v1", now=now - 2 * HOUR)
    led.hear(kind, ref, {"v": 1, "kind": "started", "agent": agent, "seq": 1, "t": now - minutes * 60 - 30,
                         "host": host, "job": "4242", "task": task, "scheduler": "slurm"}, now - minutes * 60 - 30)
    rows = [(telemetry.clean_sample({"v": 1, "kind": "sample", "agent": agent, "seq": 2 + i, "host": host,
                                     "t": now - (minutes - i) * 60 + 5, "period_s": 60.0, "job_cpu_used": cpu / 100 * 8,
                                     "job_cpus": 8, "job_mem_mb": 100.0, "job_mem_limit_mb": 1000.0,
                                     "job_oom_kills": 0, "gpus": None, "unknown": []}), now - (minutes - i) * 60 + 6)
            for i in range(minutes)]
    led.add_samples(kind, ref, rows)
    led.read_result(kind, ref, ok=True, now=now - 5)
    return agent


def _block(led: Ledger, now: float, request: str, *, nodes: int | None) -> str:
    eid = str(uuid.uuid4())
    led.record_block(eid, request, facility="fac", entry=None, mep=False, scheduler="slurm", uec_hash="h",
                     partition="cpu", account=None, walltime_s=8 * HOUR, session="s1", owner_host="h", owner_pid=1,
                     owner_start=None, nodes=nodes, now=now - 3 * HOUR)
    led.block_up(eid, request, "5001", at=now - 2 * HOUR)
    return f"{eid}/{request}"


def _by_ref(payload: dict, ref: str) -> dict:
    return next(h for h in payload["holders"] if h["ref"] == ref)


@pytest.fixture
def fleet(tmp_path):
    """The four cases the review named, in one ledger: an array of 10 tasks at 2.0 node-hours an hour each, all ten
    running by the meter and all heard; a 4-node block, its one steward heard; a job never heard (its mailbox made,
    no steward yet); a job placed with no steward (its facility's nodes cannot reach the exchange); and a block with
    no steward row at all. What bills now, by the ledger: 20 + 4 + 3 + 2 + 1 = 30 node-hours an hour."""
    now = time.time()
    led = _ledger(tmp_path, now)
    led.reserve_job(ENV, "job-aaaaaaaaaaaa", session="s1", worst_case=160.0, tasks=10, nodes=1, rate=2.0,
                    state="running", now=now - 3 * HOUR)
    led.update_job("job-aaaaaaaaaaaa", meter_source="sacct", array_counts=json.dumps({"RUNNING": 10}),
                   metered_at=now - 60)
    box = str(uuid.uuid4())
    for t in range(10):
        _steward(led, "job", "job-aaaaaaaaaaaa", now, host=f"c{t:03d}", task=str(t), box=box)
    block = _block(led, now, "blk-four", nodes=4)
    _steward(led, "block", block, now, host="b001")
    led.reserve_job(ENV, "job-bbbbbbbbbbbb", session="s1", worst_case=24.0, nodes=1, rate=3.0, state="running",
                    now=now - HOUR)
    led.add_steward_box("job", "job-bbbbbbbbbbbb", mailbox=str(uuid.uuid4()), why_none=None,
                        exchange="https://exchange.example.invalid/v1", now=now - HOUR)
    led.read_result("job", "job-bbbbbbbbbbbb", ok=True, now=now - 5)
    led.reserve_job(ENV, "job-cccccccccccc", session="s1", worst_case=12.0, nodes=1, rate=2.0, state="running",
                    now=now - HOUR)
    led.add_steward_box("job", "job-cccccccccccc", mailbox=None, why_none="unreachable", exchange=None, now=now - HOUR)
    for jid in ("job-bbbbbbbbbbbb", "job-cccccccccccc"):   # read running by the meter (one never read is unknown)
        led.update_job(jid, sched_state="RUNNING", meter_source="sacct", metered_at=now - 60, live_seen_at=now - 60)
    bare = _block(led, now, "blk-bare", nodes=1)
    led.update_job("job-aaaaaaaaaaaa", state="running")
    return tmp_path, led, now, {"array": "job-aaaaaaaaaaaa", "block": block, "unheard": "job-bbbbbbbbbbbb",
                                "unreachable": "job-cccccccccccc", "bare": bare}


def test_every_figure_is_the_ledger_s_rate_never_less(fleet):
    _tmp, led, now, refs = fleet
    p = telemetry.timeline(led, now, minutes=180)
    assert {h["ref"] for h in p["holders"]} == set(refs.values())
    array, block = _by_ref(p, refs["array"]), _by_ref(p, refs["block"])
    assert (array["rate"], array["perNode"], len(array["nodes"])) == (20.0, 2.0, 10)   # 10 tasks × 2.0, not 2.0
    assert "up to 10 of its 10 tasks at once (none counted ended; never fewer)" in array["rateWhy"]
    assert (block["rate"], block["perNode"]) == (4.0, 1.0)                              # its 4 nodes, 1 heard
    # #395: the block's 3 nodes past its steward's are not sampled — counted apart, never as silent or idle
    assert (block["heard"], block["notSampled"]) == (1, 3)
    assert block["notSampledWhy"] == "its steward samples only the node its job script runs on"
    assert (array["heard"], array["notSampled"]) == (10, 0)
    for name, rate, why in (("unheard", 3.0, "no steward heard yet"),
                            ("unreachable", 2.0, "no steward: its facility's compute nodes cannot reach the exchange"),
                            ("bare", 1.0, "no steward was placed for it")):
        h = _by_ref(p, refs[name])
        assert h["live"] and h["rate"] == rate and h["why"] == why, (name, h["rate"], h["why"])
        # no node row: its one node is not sampled, and says why (#395) — never a row of "no report"
        assert h["nodes"] == [] and (h["heard"], h["notSampled"], h["notSampledWhy"]) == (0, 1, why)
    assert sum(h["rate"] for h in p["holders"] if h["live"]) == 30.0


def test_an_array_bills_all_it_may_run_less_what_the_meter_counts_ended_and_never_fewer_than_are_heard(tmp_path):
    now = time.time()
    led = _ledger(tmp_path, now)
    led.reserve_job(ENV, "job-aaaaaaaaaaaa", session="s1", worst_case=160.0, tasks=10, throttle=4, nodes=2, rate=2.0,
                    state="running", now=now - 3 * HOUR)
    # listed running by squeue alone: read (one never read at all is unknown), but no accounting counted
    led.update_job("job-aaaaaaaaaaaa", sched_state="RUNNING", meter_source="squeue", live_seen_at=now - 60)
    [h] = telemetry.timeline(led, now)["holders"]
    assert (h["rate"], h["perNode"]) == (8.0, 1.0)     # not metered: its throttle's 4 at once; a node: 2.0 over its 2
    assert "up to 4 of its 10 tasks at once" in h["rateWhy"] and h["notSampled"] == 8   # 4 tasks × 2 nodes
    led.update_job("job-aaaaaaaaaaaa", meter_source="sacct",
                   array_counts=json.dumps({"RUNNING": 2, "COMPLETING": 1, "PENDING": 5, "COMPLETED": 2}))
    [h] = telemetry.timeline(led, now)["holders"]
    assert h["rate"] == 8.0                             # the meter's RUNNING count is not taken: 4 may run at once
    led.update_job("job-aaaaaaaaaaaa", array_counts=json.dumps({"RUNNING": 1, "COMPLETED": 7, "FAILED": 1}))
    [h] = telemetry.timeline(led, now)["holders"]
    assert h["rate"] == 4.0 and "8 counted ended by the meter" in h["rateWhy"]   # 10 less 8 ended: 2 tasks
    box = str(uuid.uuid4())
    for t in range(3):                                  # three tasks heard sampling now: three bill, whatever was counted
        _steward(led, "job", "job-aaaaaaaaaaaa", now, host=f"c{t:03d}", task=str(t), box=box)
    [h] = telemetry.timeline(led, now)["holders"]
    assert h["rate"] == 6.0


def test_a_metered_array_s_stale_running_count_never_understates(tmp_path):
    """Review round 2 (the reviewer's probe_b3, case 2): 10 tasks, no throttle, the meter's last count 1 running and 9
    pending, read 10 minutes ago — all 9 may have started since (and the meter counts a task it did not list as
    pending). It showed 2.0/h; up to 20/h may bill."""
    now = time.time()
    led = _ledger(tmp_path, now)
    led.reserve_job(ENV, "job-ffffffffffff", session="s1", worst_case=160.0, tasks=10, nodes=1, rate=2.0,
                    state="running", now=now - 3 * HOUR)
    led.update_job("job-ffffffffffff", meter_source="sacct", array_counts=json.dumps({"RUNNING": 1, "PENDING": 9}),
                   metered_at=now - 600)
    assert telemetry._tasks_now(led.job("job-ffffffffffff"))[0] == 10
    [h] = telemetry.timeline(led, now)["holders"]
    assert h["rate"] == 20.0


def test_a_requeued_task_s_earlier_run_is_never_counted_as_an_ended_task(tmp_path):
    """Review round 3 (the reviewer's probe_requeue): an unthrottled 10-task array, every task running; task 3 was
    requeued after a node failure, so `sacct -X -D` lists its earlier run as NODE_FAIL too. The meter's counts sum past
    the tasks; that earlier run is no task that ended — 10 bill, not 9."""
    from hpc_bridge import meter

    def row(jid, state):
        d = {"JobID": jid, "JobName": "arr", "State": state, "ElapsedRaw": "600", "TimelimitRaw": "60",
             "AllocTRES": "billing=2,cpu=2", "ReqTRES": "billing=2,cpu=2", "Partition": "p", "Account": "a",
             "ExitCode": "0:0", "Reason": "None", "End": "Unknown" if state == "RUNNING" else "1700000000"}
        return "|".join(d.get(f, "") for f in meter.SACCT_FIELDS)

    rows = [row(f"100_{i}", "RUNNING") for i in range(10)] + [row("100_3", "NODE_FAIL")]
    out = (f"{meter.SACCT_MARK}\n" + "\n".join(rows) + "\nHPCB_SACCT_RC=0\n" + f"{meter.SQUEUE_MARK}\n"
           + "\n".join(f"100_{i}|RUNNING|10:00|1:00:00|2|p|None|arr" for i in range(10))
           + f"\nHPCB_SQUEUE_RC=0\n{meter.CLOCK_MARK}1700000600\n{meter.END_MARK}\n")
    r = meter.job_reading({"native_id": "100", "tasks": 10, "rate": 2.0, "walltime_s": 3600, "worst_case": 200,
                           "state": "running"}, meter.parse_slurm(out))
    assert sum(r.counts.values()) == 11                 # the earlier run counted beside the ten
    j = {"tasks": 10, "throttle": None, "state": "running", "meter_source": "sacct",
         "array_counts": json.dumps(r.counts)}
    assert telemetry._tasks_now(j)[0] == 10


@pytest.mark.parametrize("kind", ["block", "job"])
def test_a_live_record_whose_steward_reported_its_end_still_bills(tmp_path, kind):
    """Review round 2 (the reviewer's probe_b3, cases 1 and 1b): a 4-node block still up in the ledger whose steward sent
    `ending`, and a job still running in the ledger after its steward's `exit` (a requeue, end(), a cancel that did
    not take) — billed now read 0. What the ledger says bills decides."""
    now = time.time()
    led = _ledger(tmp_path, now)
    if kind == "block":
        ref, rate = _block(led, now, "blk-four", nodes=4), 4.0
        end = {"kind": "ending", "reason": "signal"}
    else:
        ref, rate = "job-eeeeeeeeeeee", 3.0
        led.reserve_job(ENV, ref, session="s1", worst_case=24.0, nodes=1, rate=3.0, state="running", now=now - HOUR)
        end = {"kind": "exit", "rc": 0}
    agent = _steward(led, kind, ref, now, host="b001", minutes=30)
    led.hear(kind, ref, {"v": 1, "agent": agent, "seq": 999, "t": now - 120, **end}, now - 120)
    assert (kind, ref) in led.live_records()
    [h] = telemetry.timeline(led, now)["holders"]
    assert h["live"] and h["rate"] == rate, (h["live"], h["rate"])
    assert h["why"] == "its steward reported its end; the ledger says it still bills"


def test_a_block_whose_node_count_is_not_in_the_ledger_is_said_unknown_never_its_stewards_heard(tmp_path):
    now = time.time()
    led = _ledger(tmp_path, now)
    block = _block(led, now, "blk-old", nodes=None)
    _steward(led, "block", block, now, host="b001")
    [h] = telemetry.timeline(led, now)["holders"]
    assert h["rate"] is None and h["live"]              # "a rate not known here" on the page, never 1


def test_a_campaign_s_reservation_job_is_its_campaign_s_never_a_holder_of_its_own(tmp_path):
    now = time.time()
    led = _ledger(tmp_path, now)
    led.reserve_job(ENV, "job-dddddddddddd", session="s1", worst_case=9.0, state="running", source="campaign",
                    now=now - HOUR)
    assert ("job", "job-dddddddddddd") not in led.live_records()


# ---- the page itself, in jsdom ---------------------------------------------------------------------------------------

def _jsdom() -> tuple[str, str] | None:
    pkg = os.environ.get("HPCB_JSDOM", "")
    node = os.environ.get("HPCB_NODE") or shutil.which("node")
    if not pkg or not Path(pkg, "package.json").exists() or not node:
        return None
    return node, pkg


def _run_page(tmp_path: Path, html: str) -> dict:
    got = _jsdom()
    if got is None:
        pytest.skip("jsdom is not on this machine (HPCB_JSDOM: the jsdom package's directory; node on the PATH or "
                    "HPCB_NODE): nothing is downloaded")
    node, pkg = got
    page = tmp_path / "page.html"
    page.write_text(html)
    p = subprocess.run([node, str(Path(__file__).with_name("dashboard_dom.js")), pkg, str(page)],
                       capture_output=True, text=True, timeout=120)
    assert p.returncode == 0, p.stderr[-3000:]
    out = json.loads(p.stdout.strip().splitlines()[-1])
    assert out["errors"] == [], out["errors"]
    return out


def test_the_page_s_fleet_line_and_drawers_say_the_ledger_s_rates(fleet):
    tmp, _led, now, refs = fleet
    out = _run_page(tmp, dashboard.page(tmp, hours=3.0, now=now))
    fl = out["fleetline"]
    assert "billed now 30 node-hours/h" in fl, fl                   # 20 + 4 + 3 + 2 + 1, nothing left out
    assert "not known here" not in fl, fl
    # 10 + 1 heard; a 4-node block's other 3 are not sampled (its one steward's node), and so is each of the three
    # records with no steward heard: counted apart, never as "no report" (#395)
    assert "17 nodes held: 11 reporting, 6 not sampled" in fl and "no report" not in fl, fl
    by_id = {h["id"]: h for h in out["holders"]}
    drawers, lead = out["drawers"], out["lead"]
    assert lead[refs["array"]].endswith("20 node-hours an hour")
    blk = refs["block"].split("/", 1)[1]
    assert lead[blk].endswith("4 node-hours an hour") and "4 nodes, 1 reporting" in lead[blk]
    assert out["rows"][blk] == {"nodes": 4, "notSampled": 3, "band": False}
    assert out["rows"][refs["array"]]["band"]                         # ten nodes report: the line across them
    for name, why in (("unheard", "no steward heard yet"),
                      ("unreachable", "no steward: its facility's compute nodes cannot reach the exchange"),
                      ("bare", "no steward was placed for it")):
        hid = refs[name].split("/", 1)[-1]
        assert hid in by_id, (name, list(by_id))
        d = drawers[hid]
        assert f"Its node is not sampled: {why}" in d and "Not sampled is not idle" in d, d
        assert "so far while unknown" not in d and "No report" not in d, d   # never "0 …", never silent
        # its one node not sampled: said in its sentence and its note, and no chart of an empty row
        assert "1 node, not sampled" in lead[hid] and out["rows"][hid] == {"nodes": 0, "notSampled": 0, "band": False}
    assert "HPC_BRIDGE_TELEMETRY=0" in out["footer"]                 # how to turn it off, on the page
    assert out["nodeRows"] == 10 + 4                                  # the array's ten; the block's one and three


def test_the_600_node_demo_page_runs_with_no_error(tmp_path):
    import importlib.util

    spec = importlib.util.spec_from_file_location("dashboard_demo", Path(__file__).resolve().parents[1] / "scripts" /
                                                  "dashboard_demo.py")
    demo = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(demo)
    if _jsdom() is None:
        pytest.skip("jsdom is not on this machine")
    now = time.time()
    demo.build_fleet(tmp_path, now)
    out = _run_page(tmp_path, dashboard.page(tmp_path, hours=3.0, now=now))
    assert "billed now" in out["fleetline"] and len(out["holders"]) == 30


# ---- the one spend system, steps 1 and 2 (vault `Planned/One spend system.md` §6) ------------------------------------

def test_a_running_job_s_record_carries_its_one_billed_figure_and_its_basis(tmp_path):
    """Step 1: the page reads the figure its envelope's `spent` counts (meter.billed, via governance.row_billed) — while the
    job runs past the accounting's last reading, its clock (D4), labelled — beside what it holds. Red on 6e32375 (no
    such figure on the page: only the hold)."""
    from hpc_bridge import governance

    now = time.time()
    led = _ledger(tmp_path, now)
    led.reserve_job(ENV, "job-eeeeeeeeeeee", session="s1", worst_case=2.1, nodes=1, rate=2.0, state="running",
                    walltime_s=HOUR, now=now - HOUR)
    led.update_job("job-eeeeeeeeeeee", sched_state="RUNNING", meter_source="sacct", charged=1.0, committed=1.1,
                   metered_at=now - 30 * 60, live_seen_at=now - 30 * 60)
    led.add_steward_box("job", "job-eeeeeeeeeeee", mailbox=None, why_none="unreachable", exchange=None, now=now - HOUR)
    [h] = telemetry.timeline(led, now)["holders"]
    assert h["billedBasis"] == "clock" and h["billed"] == pytest.approx(2.0), h     # 1.0 read + 2.0/h × 30 min
    e = governance.row_billed(led, led.job("job-eeeeeeeeeeee"), now)
    assert h["billed"] == pytest.approx(e.amount), (h, e)                            # the envelope's own figure
    assert "billed 2 node-hours so far, by its own clock" in h["billing"], h["billing"]


def test_a_job_nothing_has_read_yet_never_says_the_scheduler_s_accounting_billed_it(tmp_path):
    """A swarm's job still queued: its swarm's own look says it has not started, so it billed 0 — but no accounting
    was read, so its words never say one was. Red on c6fdee72 ("billed 0 … so far, by the scheduler's accounting")."""
    from hpc_bridge import meter

    j = {"state": "queued", "rate": 4.0, "walltime_s": HOUR, "worst_case": 4.2, "meter_source": "none"}
    b = meter.billed(j, time.time(), start=None, start_read=True)
    assert (b.amount, b.reading) == (0.0, None), b
    said = telemetry._hold_words(j, "node-hours", ended=False, billed=b)
    assert "so far" not in said and said.startswith("holds 4.2 node-hours: its worst case"), said


def test_a_job_that_may_never_have_been_is_not_said_to_wait_for_a_reading():
    """`governance.maybe_made`: over, with no job id, and nothing will ever say what it billed."""
    j = {"state": "ended", "worst_case": 4.2, "committed": 4.2, "meter_source": "unlisted"}
    assert "until" in telemetry._hold_words({**j, "native_id": "5001"}, "node-hours", ended=True)
    said = telemetry._hold_words(j, "node-hours", ended=True)
    assert said.startswith("billed up to 4.2 node-hours: its worst case") and "until" not in said, said


def test_a_compute_block_s_metered_reservation_is_its_block_s_never_a_holder_of_its_own(tmp_path):
    """Step 2: a block's reservation, metered `running` once its job is linked, is not a record of its own on the page —
    its block record stands for it (else the block would bill twice in what bills now). Red on 6e32375 (live_records
    excluded only a campaign's reservation)."""
    from hpc_bridge import governance

    now = time.time()
    led = _ledger(tmp_path, now)
    led.reserve_job(ENV, "job-ffffffffffff", session="s1", worst_case=4.2, state="running", source="pool_block",
                    native_id="5001", now=now - HOUR)
    assert ("job", "job-ffffffffffff") not in led.live_records()
    # …nor once the walltime bound ended it, its hold kept (red on c6fdee72: only a campaign's was left out there)
    led.update_job("job-ffffffffffff", state="ended", meter_source=governance.RAN_OUT, ended_at=now, charged=1.0,
                   committed=3.2)
    assert [h["ref"] for h in telemetry.timeline(led, now)["holders"]] == []


def test_a_node_s_own_part_shows_its_program_s_numbers(tmp_path):
    """`custom` in its last sample, on the whole page: markup in a name is text there."""
    from tests.test_dashboard import _sampled_job

    now = time.time()
    agent = _sampled_job(tmp_path, now, list(range(178)))
    led = Ledger.open(tmp_path)
    led.add_samples("job", "job-aaaaaaaaaaaa", [({"agent": agent, "seq": 999, "t": now - 30, "host": "c0001", "ncpu": 8,
                                                 "custom": {"loss": 0.25, "<b>x</b>": -1.0}, "custom_age_s": 4.0}, now - 30)])
    led.close()
    [said] = _run_page(tmp_path, dashboard.page(tmp_path, hours=3.0, now=now))["node"].values()
    assert "Its program's own numbers, written 4 s before its last sample" in said, said
    assert "loss 0.25" in said and "<b>x</b> -1" in said, said
