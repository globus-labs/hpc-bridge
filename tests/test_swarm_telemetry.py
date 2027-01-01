"""A swarm on the node telemetry page, as a swarm (gap 2 of the Aurora scale scenarios; vault `Planned/Node
telemetry.md` §7, `Planned/Agent swarms.md`; made-up ids and hosts only).

Before: a running swarm's job was one opaque row — "none of N reporting", every node "not sampled" ("no steward was
placed for it"), billed at N node-hours an hour, beside "nothing idle while billed now"; nothing per node or per
worker, no swarm id, nothing while queued. Now:

- each counterpart samples its node (tests/test_telemetry_node_swarm.py) into the swarm's mailbox; a read of that
  mailbox — the telemetry pass's (`telemetry.read_once` → `swarm_nodes.read_box`, the swarms this process owns) or the
  tick's, which reads it for "started" messages (`_hear_started`) — keeps every sample it takes, keyed to the swarm's
  job record (kind `job`, its job id) and the counterpart's agent id, carrying the node's index and host. Nothing one
  reader takes is lost to the other. Telemetry off: none kept;
- the page joins each sample to its node by the node's confirmed counterpart (`swarm_node.counterpart`; a sample from
  any other agent is never shown) and shows the swarm: its id, queue and nodes, each node's host, the worker holding
  it (the swarm's assignment) and its state (held, free, busy), CPU and memory now and the strip, the flags per node;
  "queued: N nodes requested" while its job waits; billed now and held against the caps as for any job;
- the summary line never says "nothing idle while billed now" beside nodes nothing samples: "idle unknown: N nodes not
  sampled";
- the swarm's job row asks no rerun (its script's `-r n`), so the page never says "may have re-run" for it;
- `status()` with no id lists the swarm itself;
- `node_telemetry` (hpc_bridge.telemetry_view) keeps `swarm_nodes.status`'s rule: a worker sees the nodes it holds now,
  since they were given to it, and nothing of anyone else's, of the job or of its bill; every other id, one that exists
  or not, gets it one answer. Its coordinator sees them all; any other agent is told a swarm is left out, and no more;
- the server's backstop to gap 1: a job holding whole nodes whose partition's entry says they have GPUs, whose samples
  list none, reads its GPUs unknown on the page and in the flags (no "CPU idle while billed").
"""
from __future__ import annotations

import json
import time

import pytest

from hpc_bridge import counterpart as cp
from hpc_bridge import services, telemetry
from hpc_bridge.models import PartitionShape
from tests.support.swarm_rows import another_swarm
from tests.swarm_world import BASH, HOSTS, MINQ, pbs_world
from tests.test_dashboard_legible_r3 import NODE
from tests.test_dashboard_legible_r3 import _run_js as _page_js
from tests.test_swarm_phase2 import COORD, W2, W3_OTHER, _fake_globus, _ledger
from tests.test_swarm_phase3 import W1 as WORKER1
from tests.test_swarm_phase3 import _as, _assign, _clocked, _node_env, _on, _open, _running

pytestmark = [pytest.mark.skipif(BASH is None, reason="needs bash")]

BUSY = {"period_s": 60.0, "ncpu": 4, "mem_total_mb": 16384.0, "job_cpu_used": 3.0, "job_cpus": 4,
        "job_mem_mb": 4096.0, "job_mem_limit_mb": 8192.0, "job_oom_kills": 0, "gpus": None, "unknown": []}
IDLE = {**BUSY, "job_cpu_used": 0.02}


def _on_telemetry(w, on: bool = True) -> None:
    w.app.stewards = on
    w.app.telemetry = on


def _post(w, node: cp.Node, body: dict, *, minute: int = 0) -> dict:
    """Counterpart `node`'s sample `minute` minutes from now (its own clock), into the swarm's mailbox."""
    t0 = w.clock.t
    w.clock.t = t0 + 60 * minute
    try:
        ev = node.sample_event(body)
    finally:
        w.clock.t = t0
    assert ev is not None
    w.exchange.post(node.mailbox, ev)
    return ev


def _advertise(w, node: cp.Node, *names: str, **over) -> dict:
    """Counterpart `node`'s `services`, on its own counter, into the swarm's mailbox: what programs on it advertise."""
    ev = {k: v for k, v in node.sample_event({}).items() if k != "period_s"}
    whose = {} if node.slices[0].fence is None else {"fence": node.slices[0].fence}
    ev |= {"kind": "services", "fabric_host": f"10.20.0.{node.node + 1}", "services": [
        {"name": n, "port": 8000 + i, "protocol": "http", "ready": True, "listening": True, "loopback_only": False,
         "meta": {}, **whose} for i, n in enumerate(names)], **over}
    w.exchange.post(node.mailbox, ev)
    return ev


def _job_of(sid: str) -> str:
    return str(_ledger().swarm(sid)["job_id"])


def _holder(payload: dict, ref: str) -> dict:
    return next(h for h in payload["holders"] if h["ref"] == ref)


async def _swarm(tmp_path, monkeypatch, **over):
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    _on_telemetry(w)
    sid = (await _running(w, g, monkeypatch, **over)).swarm.swarm_id
    return w, sid


# ---- the samples reach the ledger, keyed to the job record and the node -------------------------------------------

async def test_the_telemetry_pass_keeps_each_counterpart_s_samples_per_node(tmp_path, monkeypatch):
    w, sid = await _swarm(tmp_path, monkeypatch)
    job = _job_of(sid)
    nodes = sorted(w.exchange.nodes.values(), key=lambda n: n.node)
    for n in nodes:
        for m in range(3):
            _post(w, n, BUSY, minute=m - 3)
    assert await telemetry.read_once(w.app) >= 1
    led = _ledger()
    rows = led.samples_since(0)
    assert len(rows) == 3 * len(nodes)
    by_agent = {n.id: n for n in nodes}
    for r in rows:
        n = by_agent[r["agent"]]
        assert (r["kind"], r["ref"], r["host"], r["body"]["node"]) == ("job", job, n.host, n.node)
    assert led.swarm(sid)["read_at"] == pytest.approx(w.clock.t)          # its silence counts after this read
    assert await telemetry.read_once(w.app) >= 1 and len(led.samples_since(0)) == 3 * len(nodes)   # none twice


async def test_the_tick_s_read_for_started_messages_keeps_the_samples_it_takes(tmp_path, monkeypatch):
    """A sample can wait in the mailbox beside a "started" the tick has not read yet (the counterparts sample from
    their start): the tick's read takes both, and keeps both — never a sample lost to it."""
    from hpc_bridge import swarm_nodes

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    _on_telemetry(w)
    _clocked(w, monkeypatch)
    _node_env(w, monkeypatch)
    out = await _open(w, g)
    nodes = w.exchange.start(w, hosts=HOSTS[: out.terms.nodes_per_job])
    for n in nodes:
        _post(w, n, BUSY)
    await swarm_nodes.tick(w.app)                                        # its `read_started`: started + samples
    led = _ledger()
    assert all(r["counterpart"] for r in led.swarm_slices(out.swarm.swarm_id))
    assert {r["agent"] for r in led.samples_since(0)} == {n.id for n in nodes}


async def test_with_telemetry_off_no_sample_is_kept_by_either_read(tmp_path, monkeypatch):
    from hpc_bridge import swarm_nodes

    w, sid = await _swarm(tmp_path, monkeypatch)
    _on_telemetry(w, False)
    n = next(iter(w.exchange.nodes.values()))
    _post(w, n, BUSY)
    assert await telemetry.read_once(w.app) == 0                          # the pass reads nothing with it off
    await swarm_nodes.read_box(w.app, _ledger().swarm(sid), budget_s=1.0)
    assert _ledger().samples_since(0) == []


async def test_with_telemetry_off_the_tick_s_read_keeps_its_starts_and_no_sample(tmp_path, monkeypatch):
    """The tick's read for "started" (`_hear_started`) with telemetry off: the starts it takes are kept (the leases
    depend on them), the samples beside them are dropped, as a steward's are."""
    from hpc_bridge import swarm_nodes

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    _on_telemetry(w, False)
    _clocked(w, monkeypatch)
    _node_env(w, monkeypatch)
    out = await _open(w, g)
    nodes = w.exchange.start(w, hosts=HOSTS[: out.terms.nodes_per_job])
    for n in nodes:
        _post(w, n, BUSY)
    await swarm_nodes.tick(w.app)
    led = _ledger()
    assert all(r["counterpart"] for r in led.swarm_slices(out.swarm.swarm_id))
    assert led.samples_since(0) == [] and not any(w.exchange.boxes.values())   # read, and dropped


async def test_what_a_node_advertises_is_kept_by_either_read_with_telemetry_off_too(tmp_path, monkeypatch):
    """Services are no telemetry: another job of the user's needs them. The tick's read for "started" can take one too
    (a program that a job's first command left running); nothing one reader takes is lost to the other."""
    from hpc_bridge import swarm_nodes

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    _on_telemetry(w, False)
    _clocked(w, monkeypatch)
    _node_env(w, monkeypatch)
    out = await _open(w, g)
    nodes = sorted(w.exchange.start(w, hosts=HOSTS[: out.terms.nodes_per_job]), key=lambda n: n.node)
    _advertise(w, nodes[0], "infer")
    await swarm_nodes.tick(w.app)
    led, job = _ledger(), _job_of(out.swarm.swarm_id)
    assert [(r["kind"], r["ref"], r["agent"], r["body"]["node"]) for r in led.services_rows()] == [
        ("job", job, nodes[0].id, 0)]
    _advertise(w, nodes[1], "store")
    _advertise(w, nodes[0], "infer", "embed")
    _advertise(w, nodes[2], "stray", swarm="swm-ffffffffffff")              # said of another swarm: not kept
    await swarm_nodes.read_box(w.app, led.swarm(out.swarm.swarm_id), budget_s=1.0)
    assert {r["agent"]: [x["name"] for x in r["body"]["services"]] for r in led.services_rows()} == {
        nodes[0].id: ["infer", "embed"], nodes[1].id: ["store"]}
    assert led.samples_since(0) == []


async def test_a_message_of_another_swarm_or_record_is_never_kept(tmp_path, monkeypatch):
    w, _sid = await _swarm(tmp_path, monkeypatch)
    n = next(iter(w.exchange.nodes.values()))
    ev = n.sample_event(BUSY)
    w.exchange.post(n.mailbox, {**ev, "swarm": "swm-ffffffffffff"})
    w.exchange.post(n.mailbox, {**ev, "seq": ev["seq"] + 1, "record": "job-ffffffffffff"})
    await telemetry.read_once(w.app)
    assert _ledger().samples_since(0) == []


async def test_a_swarm_another_process_owns_is_left_to_it(tmp_path, monkeypatch):
    w, sid = await _swarm(tmp_path, monkeypatch)
    _ledger().update_swarm(sid, owner_pid=999_999_999)
    n = next(iter(w.exchange.nodes.values()))
    _post(w, n, BUSY)
    assert telemetry._swarms_to_read(w.app, _ledger(), set()) == []
    await telemetry.read_once(w.app)
    assert _ledger().samples_since(0) == [] and w.exchange.boxes[n.mailbox]   # still waiting, for its owner


# ---- the page shows a swarm as a swarm ------------------------------------------------------------------------------

async def _sampled_swarm(tmp_path, monkeypatch, *, skip_sampling: tuple[int, ...] = ()):
    """A 4-node swarm running, nodes 0 and 1 given to two workers, node 0 busy with a command; every node but those
    in `skip_sampling` sampled for 6 minutes (node 1 idle)."""
    w, sid = await _swarm(tmp_path, monkeypatch)
    h1 = (await _assign(w, sid, "alice")).handle
    assert (await _assign(w, sid, "bob")).phase == "assigned"
    long = await _on(w, WORKER1, h1, "sleep 5")
    assert long.phase == "running", long
    from hpc_bridge import swarm_nodes

    await swarm_nodes.tick(w.app)                                         # the renewals: node 0's running count
    for _minute in range(6):                                              # six minutes of its job, a sample each
        w.clock.advance(60)
        for n in w.exchange.nodes.values():
            if n.node not in skip_sampling:
                _post(w, n, IDLE if n.node == 1 else BUSY)
        await telemetry.read_once(w.app)
    return w, sid


async def test_the_page_data_names_the_swarm_and_each_node_s_host_worker_and_state(tmp_path, monkeypatch):
    w, sid = await _sampled_swarm(tmp_path, monkeypatch, skip_sampling=(3,))
    p = telemetry.timeline(_ledger(), w.clock.t)
    h = _holder(p, _job_of(sid))
    sw = h["swarm"]
    assert (sw["id"], sw["queue"], sw["requested"]) == (sid, "capacity", 4)
    assert [(n["idx"], n["host"], n["worker"], n["state"], n["sampled"]) for n in sw["nodes"]] == [
        (0, HOSTS[0], "alice", "busy", True), (1, HOSTS[1], "bob", "held", True),
        (2, HOSTS[2], None, "free", True), (3, HOSTS[3], None, "free", False)]
    series = {s["idx"]: s for s in h["nodes"]}
    assert sorted(series) == [0, 1, 2]
    assert (series[0]["worker"], series[0]["nodeState"], series[0]["host"]) == ("alice", "busy", HOSTS[0])
    assert h["live"] and h["phase"] == "running" and (h["heard"], h["notSampled"]) == (3, 1)
    assert h["notSampledWhy"] == "no sample from their counterparts yet"
    assert h["rate"] == 4.0 and h["mayRerun"] is False                     # its 4 nodes' rate an hour; asks no rerun
    assert all(n["agent"] not in json.dumps(sw) for n in h["nodes"])       # (the swarm's list carries no agent id)


async def test_a_sample_from_an_agent_that_is_no_node_s_counterpart_is_never_shown(tmp_path, monkeypatch):
    import uuid

    w, sid = await _swarm(tmp_path, monkeypatch)
    n = next(iter(w.exchange.nodes.values()))
    forged = {**n.sample_event(BUSY), "agent": str(uuid.uuid4())}          # a worker's command can send there too
    w.exchange.post(n.mailbox, forged)
    await telemetry.read_once(w.app)
    h = _holder(telemetry.timeline(_ledger(), w.clock.t), _job_of(sid))
    assert h["nodes"] == [] and h["notSampled"] == 4


@pytest.mark.slow
async def test_counterparts_sampling_now_are_a_running_job_whatever_the_meter_last_read(tmp_path, monkeypatch):
    """Its counterparts sample from their start, which can come before the meter reads the job running: sampling now
    is first-hand evidence that it runs and bills (as a steward's is), never "queued" beside a rate counted now."""
    w, sid = await _sampled_swarm(tmp_path, monkeypatch)
    _ledger().update_job(_job_of(sid), state="queued")
    h = _holder(telemetry.timeline(_ledger(), w.clock.t), _job_of(sid))
    assert (h["live"], h["phase"], h["rate"]) == (True, "running", 4.0)


@pytest.mark.slow
async def test_the_flags_apply_per_node(tmp_path, monkeypatch):
    w, _sid = await _sampled_swarm(tmp_path, monkeypatch)
    flags = {h.node["idx"]: {f.key for f in h.flags} for h in telemetry.view(_ledger(), w.clock.t) if h.node}
    assert "cpu_idle_billed" in flags[1]                                   # bob's node idles while billed
    assert not flags[0] & {"cpu_idle_billed", "gpu_idle_billed"} and not flags[2] & {"cpu_idle_billed"}


@pytest.mark.skipif(NODE is None, reason="the page's script runs under node")
async def test_the_page_shows_the_swarm_its_nodes_and_their_workers(tmp_path, monkeypatch):
    w, sid = await _sampled_swarm(tmp_path, monkeypatch, skip_sampling=(3,))
    p = telemetry.timeline(_ledger(), w.clock.t)
    got = _page_js(p, f"""
        const h = DATA.holders.find((x) => x.ref === {json.dumps(_job_of(sid))});
        const win = windowOf("1h");
        const tot = fleetTotals(DATA.holders.map((x) => holderSummary(x, win)));
        return {{lead: leadSentence(h), table: swarmTable(h).textContent, place: placeWords(h),
                 notes: jobNotes(h, holderSummary(h, win)).textContent, line: summaryLine(tot, win).textContent}};""")
    assert got["lead"].startswith(f"Aurora-small · capacity · swarm {sid} · 4 nodes, 3 reporting"), got["lead"]
    t = got["table"]
    for words in (HOSTS[0], "alice", "busy", HOSTS[1], "bob", "held", HOSTS[2], "free", "75 %"):
        assert words in t, (words, t)
    assert f"{HOSTS[3]}" in t and "not sampled: unknown, not idle" in t
    assert "1 of its 4 nodes is not sampled: no sample from their counterparts yet" in got["notes"], got["notes"]
    assert "idle while billed now" in got["line"] and "idle unknown: 1 node not sampled" in got["line"], got["line"]
    assert "nothing idle while billed now" not in got["line"]


@pytest.mark.skipif(NODE is None, reason="the page's script runs under node")
async def test_the_drawer_lists_what_a_job_s_programs_advertise_as_text(tmp_path, monkeypatch):
    """Their names come from a program on a node: shown as text, never as markup. A job with none has no such table."""
    w, sid = await _sampled_swarm(tmp_path, monkeypatch, skip_sampling=(3,))
    ref = _job_of(sid)
    none = telemetry.timeline(_ledger(), w.clock.t)
    assert "services" not in _holder(none, ref)
    node = next(n for n in w.exchange.nodes.values() if n.node == 2)
    ev = _advertise(w, node, "infer", "store")
    ev["services"][1] |= {"ready": False, "listening": False, "loopback_only": True}
    await telemetry.read_once(w.app)
    p = telemetry.timeline(_ledger(), w.clock.t)
    h = _holder(p, ref)
    assert [(s["name"], s["host"], s["node"]) for s in h["services"]] == [("infer", "10.20.0.3", HOSTS[2]),
                                                                         ("store", "10.20.0.3", HOSTS[2])]
    assert set(h) - {"services"} == set(_holder(none, ref))
    h["services"][0]["name"] = "<img src=x onerror=alert(1)>"               # (the server keeps no such name)
    probe = f"""
        const h = DATA.holders.find((x) => x.ref === {json.dumps(ref)});
        const t = servicesTable(h);
        return {{text: t.textContent, tags: t.querySelectorAll ? t.querySelectorAll("img").length : 0}};"""
    got = _page_js(p, probe)
    assert "<img src=x onerror=alert(1)>" in got["text"] and got["tags"] == 0
    for words in ("10.20.0.3:8000", "http", HOSTS[2], "ready", "store"):
        assert words in got["text"], got
    assert "servicesTotal" not in h and "shown" not in got["text"]


@pytest.mark.skipif(NODE is None, reason="the page's script runs under node")
async def test_the_drawer_lists_sixteen_services_of_a_job_and_says_how_many_there_are(tmp_path, monkeypatch):
    w, sid = await _sampled_swarm(tmp_path, monkeypatch, skip_sampling=(3,))
    for n in w.exchange.nodes.values():
        _advertise(w, n, *(f"n{n.node}-s{i}" for i in range(8 if n.node < 3 else 1)))
    await telemetry.read_once(w.app)
    p = telemetry.timeline(_ledger(), w.clock.t)
    h = _holder(p, _job_of(sid))
    assert (len(h["services"]), h["servicesTotal"]) == (16, 25)
    got = _page_js(p, f"""
        const h = DATA.holders.find((x) => x.ref === {json.dumps(_job_of(sid))});
        return {{text: servicesTable(h).textContent}};""")
    assert "n0-s0" in got["text"] and "n3-s0" not in got["text"]
    assert "16 of 25 services shown" in got["text"] and 'status(detail="services"' in got["text"]


async def test_the_whole_page_with_a_swarm_runs_in_jsdom(tmp_path, monkeypatch):
    """THE PAGE ITSELF (tests/dashboard_dom.js), where jsdom is on this machine (HPCB_JSDOM; nothing downloaded): its
    row names the swarm, its page opens with the node table and a chart row per node — unsampled ones by index."""
    import os
    from pathlib import Path

    from hpc_bridge import dashboard
    from tests.test_dashboard_billing import _run_page

    w, sid = await _sampled_swarm(tmp_path, monkeypatch, skip_sampling=(3,))
    _advertise(w, next(n for n in w.exchange.nodes.values() if n.node == 2), "infer")
    await telemetry.read_once(w.app)
    out = _run_page(tmp_path, dashboard.page(Path(os.environ["HPC_BRIDGE_STATE_DIR"]), hours=3.0, now=w.clock.t))
    [row] = [h for h in out["holders"] if f"swarm {sid}" in h["text"]]
    assert "3 of 4 reporting" in row["text"], row
    page = out["drawers"][row["id"]]
    assert "alice" in page and "bob" in page and "not sampled: unknown, not idle" in page, page
    assert out["rows"][row["id"]] == {"nodes": 4, "notSampled": 1, "band": True}
    assert f"node 3 · {HOSTS[3]}: not sampled" in page
    assert "idle unknown: 1 node not sampled" in out["fleetline"]
    assert "infer" in page and "10.20.0.3:8000" in page, page


# ---- queued, and unsampled --------------------------------------------------------------------------------------

async def test_a_queued_swarm_is_on_the_page_as_queued_billing_nothing_yet(tmp_path, monkeypatch):
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    _on_telemetry(w)
    _clocked(w, monkeypatch)
    sid = (await _open(w, g)).swarm.swarm_id                              # its job submitted, not started
    p = telemetry.timeline(_ledger(), w.clock.t)
    h = _holder(p, _job_of(sid))
    assert (h["phase"], h["live"], h["nodes"], h["notSampled"]) == ("queued", False, [], 0)
    assert h["swarm"]["requested"] == 4 and h["held"] > 0                  # its worst case, held against its cap
    assert sum(x["rate"] or 0 for x in p["holders"] if x["live"]) == 0      # billed now: nothing of it
    if NODE is None:
        return
    got = _page_js(p, f"""
        const h = DATA.holders.find((x) => x.ref === {json.dumps(_job_of(sid))});
        const win = windowOf("1h");
        return {{phase: phaseWords(h), lead: leadSentence(h), notes: jobNotes(h, holderSummary(h, win)).textContent,
                 line: summaryLine(fleetTotals(DATA.holders.map((x) => holderSummary(x, win))), win).textContent}};""")
    assert got["phase"] == "queued: 4 nodes requested"
    assert got["lead"].startswith(f"Aurora-small · capacity · swarm {sid} · queued: 4 nodes requested, submitted ")
    assert "Queued: 4 nodes requested. Its job waits for the scheduler: nothing bills yet" in got["notes"]
    assert "Held against your caps meanwhile" in got["notes"]
    assert got["line"].startswith("0 running")


@pytest.mark.skipif(NODE is None, reason="the page's script runs under node")
async def test_a_queued_swarm_s_worst_case_is_in_the_summary_s_held_against_your_caps_once(tmp_path, monkeypatch):
    """The maintainer's decision (review round 1 of #403): a queued swarm's worst case is money held against the caps,
    so the summary line's "held against your caps" counts it — once; once its job runs, "billed now" speaks for it and
    the hold leaves that figure."""
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    _on_telemetry(w)
    _clocked(w, monkeypatch)
    _node_env(w, monkeypatch)
    out = await _open(w, g)
    sid = out.swarm.swarm_id
    held = _ledger().job(_job_of(sid))["worst_case"]
    probe = """
        const win = windowOf("1h"), tot = fleetTotals(DATA.holders.map((x) => holderSummary(x, win)));
        return {capHeld: tot.capHeld, line: summaryLine(tot, win).textContent};"""
    queued = _page_js(telemetry.timeline(_ledger(), w.clock.t), probe)
    assert queued["capHeld"] == {"billing units": held}, queued            # once: its job's hold, never doubled
    assert f"held against your caps: {held:g} billing units, a queued swarm's worst case" in queued["line"], queued
    w.exchange.start(w, hosts=HOSTS[: out.terms.nodes_per_job])
    from hpc_bridge import swarm_nodes

    await swarm_nodes.tick(w.app)                                         # it runs: billed now, not held apart
    running = _page_js(telemetry.timeline(_ledger(), w.clock.t), probe)
    assert running["capHeld"] == {} and "held against your caps" not in running["line"], running
    assert "billed now 4 billing units/h" in running["line"], running


@pytest.mark.skipif(NODE is None, reason="the page's script runs under node")
async def test_with_no_node_sampled_the_summary_says_idle_unknown_never_nothing_idle(tmp_path, monkeypatch):
    w, sid = await _swarm(tmp_path, monkeypatch)                          # running, no sample yet
    p = telemetry.timeline(_ledger(), w.clock.t)
    h = _holder(p, _job_of(sid))
    assert h["live"] and h["notSampled"] == 4 and h["rate"] == 4.0
    got = _page_js(p, """
        const win = windowOf("1h");
        return summaryLine(fleetTotals(DATA.holders.map((x) => holderSummary(x, win))), win).textContent;""")
    assert "billed now 4 billing units/h" in got and "idle unknown: 4 nodes not sampled" in got, got
    assert "nothing idle while billed now" not in got


@pytest.mark.skipif(NODE is None, reason="the page's script runs under node")
def test_the_idle_words_say_what_is_unknown():
    got = _page_js({"T": 60, "now": time.time() // 60 * 60, "rules": telemetry.timeline_rules(), "facilities": [],
                    "kinds": [], "holders": []}, """
        return [idleUnknownWords({notSampled: 0, quiet: 0}), idleUnknownWords({notSampled: 4, quiet: 0}),
                idleUnknownWords({notSampled: 4, quiet: 1}), idleUnknownWords({notSampled: 0, quiet: 1})];""")
    assert got == ["", "4 nodes not sampled", "4 nodes not sampled, 1 no report", "1 node no report"]


# ---- the swarm's job row, and status() with no id -------------------------------------------------------------------

async def test_the_swarm_s_job_row_asks_no_rerun_and_holds_its_nodes_whole(tmp_path, monkeypatch):
    gpu_q = PartitionShape(name="capacity", kind="whole_node", cores=4, memory_gb=16.0, gpus=6, billing={"cpu": 0.25})
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path, partitions=(gpu_q, MINQ))
    _clocked(w, monkeypatch)
    sid = (await _open(w, g)).swarm.swarm_id
    j = _ledger().job(_job_of(sid))
    assert (j["no_requeue"], j["whole_node"], j["node_gpus"]) == (1, 1, 6)


async def test_status_with_no_id_lists_the_swarm_itself(tmp_path, monkeypatch):
    w, sid = await _swarm(tmp_path, monkeypatch)
    await _assign(w, sid, "alice")
    got = await _as(w.app, COORD, "status")
    sw = next(e for e in got.entries if e.id == sid)
    assert (sw.kind, sw.state, sw.active, sw.tasks) == ("swarm", "open", True, 4)
    assert sw.counts == {"assigned": 1, "free": 3}
    assert _job_of(sid) in (sw.command or "") and "4 agent(s)" in (sw.command or "")
    assert {e.kind for e in got.entries} >= {"swarm", "job", "envelope"}


async def test_reach_s_open_work_names_an_open_swarm_once(tmp_path, monkeypatch):
    """Review round 1 of #403 (C1): with the listing naming each swarm, reach's open-work list (its note, with reach
    off) also appended the live swarms — one swarm named twice and counted twice. Each record once: the swarm, its job
    and its envelope, each its own."""
    from hpc_bridge import reach

    w, sid = await _swarm(tmp_path, monkeypatch)
    names, total = reach.open_work(w.app)
    assert [n for n in names if n.startswith(sid + " ")] == [f"{sid} (aurora-small, open)"], names
    assert total == len(names) == len(set(names)), (total, names)
    led = _ledger()
    assert any(n.startswith(_job_of(sid) + " ") for n in names)
    assert any(n.startswith(str(led.swarm(sid)["envelope_id"]) + " ") for n in names)
    w.app.reach = False
    note = reach.open_work_note(w.app)
    assert note.count(sid) == 1, note
    assert "status() lists the batches, jobs, envelopes, campaigns and swarms" in note, note


# ---- gap 1's backstop on the server: GPUs its partition says it has, none sampled ----------------------------------

def _gpu_job(tmp_path, *, node_gpus: int | None, cpu: float = 0.5) -> tuple[object, str, float]:
    from tests.test_dashboard_billing import ENV, HOUR, _steward
    from tests.test_dashboard_billing import _ledger as _bled

    # mid-minute: _steward's samples sit 5 s into each minute before `now`, so a `now` in a minute's last 5 s moved them
    # one minute bucket later and left the oldest of the checked buckets empty (a 1-in-12 flake: "264 == 10")
    now = time.time() // 60 * 60 + 30
    led = _bled(tmp_path, now)
    ref = "job-00000000ab01"
    led.reserve_job(ENV, ref, session="s1", worst_case=8.0, nodes=1, rate=1.0, state="running", whole_node=1,
                    node_gpus=node_gpus, native_id="7700001", partition="capacity", walltime_s=4 * HOUR,
                    no_requeue=1, now=now - HOUR)
    led.update_job(ref, sched_state="RUNNING", meter_source="qstat", metered_at=now - 60, live_seen_at=now - 60)
    _steward(led, "job", ref, now, host="x9999c0s0b0n0", minutes=10, cpu=cpu)   # 0.5 % of its CPUs: one core of 208
    return led, ref, now


def test_a_whole_gpu_node_that_sampled_no_gpu_reads_unknown_never_cpu_idle(tmp_path):
    led, ref, now = _gpu_job(tmp_path, node_gpus=6)
    [h] = [x for x in telemetry.view(led, now) if x.ref == ref]
    assert h.gpus_expected and "cpu_idle_billed" not in {f.key for f in h.flags}
    node = _holder(telemetry.timeline(led, now), ref)["nodes"][0]
    import base64

    gk = base64.b64decode(node["gk"])
    assert sum(gk[-10:]) == 10                                            # its GPU part unknown, minute by minute


def test_a_whole_cpu_node_idle_while_billed_is_still_flagged(tmp_path):
    for gpus in (0, None):
        led, ref, now = _gpu_job(tmp_path / str(gpus), node_gpus=gpus)
        [h] = [x for x in telemetry.view(led, now) if x.ref == ref]
        assert not h.gpus_expected and "cpu_idle_billed" in {f.key for f in h.flags}, gpus


@pytest.mark.skipif(NODE is None, reason="the page's script runs under node")
def test_the_page_says_its_gpus_are_unknown_and_flags_no_cpu_idle(tmp_path):
    led, ref, now = _gpu_job(tmp_path, node_gpus=6)
    got = _page_js(telemetry.timeline(led, now), f"""
        const h = DATA.holders.find((x) => x.ref === {json.dumps(ref)});
        const win = windowOf("1h"), s = holderSummary(h, win);
        return {{gpuUnknown: holderNow(h, win).gpuUnknown, waste: s.wasteNow.length}};""")
    assert got == {"gpuUnknown": True, "waste": 0}


# ---- who sees what of it: node_telemetry ----------------------------------------------------------------------------

JOB = "job-0123456789ab"   # a job of the same session, on another node of the facility
CUSTOM = {"loss": 0.5}


async def _asked(w, caller, **args) -> dict:
    """node_telemetry's answer as `caller` gets it, through FastMCP."""
    return json.loads((await _as(w.app, caller, "node_telemetry", **args)).model_dump_json())


async def _watched(tmp_path, monkeypatch):
    """`_sampled_swarm` with bob's agent bound to his node too, and a job of the session beside the swarm: each worker's
    handle, by its name."""
    from hpc_bridge.ledger import Owner

    w, sid = await _sampled_swarm(tmp_path, monkeypatch)
    monkeypatch.setattr(telemetry, "_now", w.clock)
    led, now = _ledger(), w.clock.t
    handles = {h["worker"]: h["handle"] for h in led.swarm_handles(sid)}
    assert (await _on(w, W2, handles["bob"], "true")).exit_code == 0
    led.add_envelope("env-0123456789ab", facility=w.app.here.key, account=None, unit="node-hours", cap=100.0,
                     deadline=now + 48 * 3600, approved_by="s1", owner=Owner.here(), now=now - 600)
    led.reserve_job("env-0123456789ab", JOB, session="s1", worst_case=8.0, state="running", native_id="7007",
                    walltime_s=7200.0, scheduler="pbs", partition="other", now=now - 600)
    led.update_job(JOB, metered_at=now - 60)
    return w, sid, handles


async def test_a_worker_is_shown_its_own_node_and_nothing_of_anyone_else_s(tmp_path, monkeypatch):
    w, sid, handles = await _watched(tmp_path, monkeypatch)
    for args in ({}, {"id": handles["alice"]}, {"id": handles["alice"] + ".1"}, {"id": sid},
                 {"facility": w.app.here.key}, {"detail": "series"}, {"limit": 50, "hours": 168}):
        out = await _asked(w, WORKER1, **args)
        assert out["phase"] == "shown" and [n["host"] for n in out["nodes"]] == [HOSTS[0]], (args, out)
        [h] = out["holders"]
        assert (h["id"], h["kind"], h["nodes_held"], h["nodes_reporting"]) == (sid, "swarm", 1, 1), h
        assert not {"billed", "billing", "billed_basis", "rate_per_hour", "unit", "scheduler_id", "swarm"} & h.keys()
        text = json.dumps(out)
        native = str(_ledger().job(_job_of(sid))["native_id"])
        for theirs in (*HOSTS[1:], "bob", handles["bob"], _job_of(sid), native, JOB, "7007", "other"):
            assert theirs not in text, (args, theirs)
        assert "nodes_omitted" not in out and "holders_omitted" not in out and "left out" not in out.get("notice", "")
    out = await _asked(w, W2)
    assert [(n["host"], n["flags"]) for n in out["nodes"]] == [(HOSTS[1], ["cpu_idle_billed"])]


async def test_every_other_id_gets_a_worker_one_answer_whether_it_exists_or_not(tmp_path, monkeypatch):
    """The words must not tell a worker that a node, a job or a swarm of another's is there — nor may naming its
    facility, or a mailbox read for it."""
    from hpc_bridge import swarm_nodes

    w, sid, handles = await _watched(tmp_path, monkeypatch)
    read = []
    monkeypatch.setattr(swarm_nodes, "read_box", lambda *a, **k: read.append(a) or pytest.fail("a mailbox was read"))
    exist = [handles["bob"], f"{handles['bob']}.1", _job_of(sid), JOB, "block"]
    not_there = ["hnd-ffffffffffff", "job-ffffffffffff", "swm-ffffffffffff", "camp-ffffffffffff", "batch-ffffffffffff",
                 "node 1", HOSTS[1]]
    said = set()
    for ident in exist + not_there:
        for more in ({}, {"facility": w.app.here.key}, {"detail": "series"}):
            out = await _asked(w, WORKER1, id=ident, **more)
            assert (out["phase"], out["reason"]) == ("refused", "unknown_id"), (ident, out)
            said.add(json.dumps({k: v.replace(ident, "X") if isinstance(v, str) else v for k, v in out.items()}))
    assert len(said) == 1 and read == [], said


async def test_an_agent_with_no_node_of_the_swarm_is_shown_none_and_told_no_id(tmp_path, monkeypatch):
    w, sid, handles = await _watched(tmp_path, monkeypatch)
    hidden = (sid, _job_of(sid), "alice", "bob", *HOSTS, *handles.values())
    for caller in (W3_OTHER, None):
        out = await _asked(w, caller)
        assert not out.get("nodes"), out
        assert not any(x in json.dumps(out) for x in hidden), (caller, out)
        theirs = await _asked(w, caller, id=sid)
        made_up = await _asked(w, caller, id="swm-ffffffffffff")
        assert theirs["reason"] == made_up["reason"] == "unknown_id"
        assert theirs["notice"].replace(sid, "X") == made_up["notice"].replace("swm-ffffffffffff", "X")
        for ident in (handles["bob"], _job_of(sid)):
            assert (await _asked(w, caller, id=ident))["reason"] == "unknown_id"


async def test_the_coordinator_sees_every_node_its_worker_and_the_bill(tmp_path, monkeypatch):
    w, sid, handles = await _watched(tmp_path, monkeypatch)
    out = await _asked(w, COORD, id=sid)
    [h] = out["holders"]
    assert (h["id"], h["kind"], h["swarm"], h["nodes_held"], h["nodes_reporting"]) == (_job_of(sid), "job", sid, 4, 4)
    assert h["rate_per_hour"] == 4.0 and h["billed"] > 0 and h["flag_counts"] == {"cpu_idle_billed": 1}
    assert [(n["node"], n.get("worker"), n["host"]) for n in out["nodes"]] == [
        (1, "bob", HOSTS[1]), (0, "alice", HOSTS[0]), (2, None, HOSTS[2]), (3, None, HOSTS[3])]
    assert (await _asked(w, COORD, id=_job_of(sid)))["nodes"] == out["nodes"]
    one = await _asked(w, COORD, id=handles["bob"])                       # one node: no figure of the whole job's
    assert [n["host"] for n in one["nodes"]] == [HOSTS[1]] and one["holders"][0]["nodes_held"] == 1
    assert not {"billed", "billing", "rate_per_hour"} & one["holders"][0].keys()
    everything = await _asked(w, COORD)
    assert {h["id"] for h in everything["holders"]} == {_job_of(sid), JOB} and everything["nodes_shown"] == 4


async def test_a_worker_given_a_used_node_sees_nothing_of_whoever_had_it(tmp_path, monkeypatch):
    """Its samples, the kills counted and the numbers written before are the one's who held it then."""
    w, sid, handles = await _watched(tmp_path, monkeypatch)
    node = next(n for n in w.exchange.nodes.values() if n.node == 0)
    was = {**BUSY, "job_oom_kills": 2, "custom": CUSTOM, "custom_age_s": 5.0}

    def kept(body, minutes_ago=0.0):
        t = w.clock.t - 60 * minutes_ago
        seq = max(s["seq"] for s in _ledger().samples_of(node.id, 0)) + 1
        _ledger().add_samples("job", _job_of(sid), [({"agent": node.id, "seq": seq, "t": t, "host": HOSTS[0], "node": 0,
                                                      **body}, t)])

    kept(was)
    assert (await _asked(w, WORKER1))["nodes"][0]["custom"] == CUSTOM
    w.clock.advance(60)
    assert (await _as(w.app, COORD, "cancel", id=handles["alice"])).status in ("down", "released", "draining")
    _ledger().update_swarm_handle(handles["alice"], released_at=w.clock.t)
    out = await _asked(w, WORKER1, id=handles["alice"])                   # given back: not hers to see any more
    assert (out["phase"], out["reason"]) == ("refused", "released") and HOSTS[0] not in json.dumps(out)
    assert (await _asked(w, WORKER1))["phase"] == "empty"
    w.clock.advance(60)
    _ledger()._con.execute("insert into swarm_handle (handle, swarm_id, idx, worker, agent_id, assigned_at) values "
                           "('hnd-cccccccccccc', ?, 0, 'carol', ?, ?)", (sid, "conv-worker-0009", w.clock.t))
    w.clock.advance(30)
    out = await _asked(w, "conv-worker-0009")
    [h] = out["holders"]
    assert out.get("nodes") is None and (h["nodes_held"], h["not_sampled"]) == (1, 1), out
    assert h["not_sampled_why"] == "no sample since it was given to you" and "oom_kill" not in json.dumps(out)
    w.clock.advance(60)
    kept({**was, "custom_age_s": 600.0})                                   # the old file is still there
    [n] = (await _asked(w, "conv-worker-0009", detail="series"))["nodes"]
    assert "custom" not in n and "oom_kills" not in n and "flags" not in n and len(n["series"]["age_s"]) == 1
    w.clock.advance(60)
    kept({**was, "job_oom_kills": 3, "custom": {"step": 1.0}})
    out = await _asked(w, "conv-worker-0009")
    [n] = out["nodes"]
    assert (n["oom_kills"], n["custom"], n["flags"]) == (1, {"step": 1.0}, ["oom_kill"])
    assert "around the time the node was given to you" not in out.get("notice", "")


@pytest.mark.parametrize("held_before", [True, False])
async def test_a_kill_around_a_node_s_hand_over_is_said_to_be_nobody_s_for_sure(tmp_path, monkeypatch, held_before):
    """The count rose between the last sample before the node was given and the first after: it is shown, since it may
    be the new worker's own process, and said to be as likely the last one's — where somebody had the node before."""
    w, sid, _ = await _watched(tmp_path, monkeypatch)
    node = next(n for n in w.exchange.nodes.values() if n.node == 0)
    seq = max(s["seq"] for s in _ledger().samples_of(node.id, 0))

    def kept(kills):
        nonlocal seq
        seq += 1
        _ledger().add_samples("job", _job_of(sid), [({"agent": node.id, "seq": seq, "t": w.clock.t, "host": HOSTS[0],
                                                      "node": 0, **BUSY, "job_oom_kills": kills}, w.clock.t)])

    kept(0)
    w.clock.advance(50)
    _ledger()._con.execute("update swarm_handle set agent_id = ?, assigned_at = ? where swarm_id = ? and idx = 0",
                           ("conv-worker-0009", w.clock.t, sid))
    if held_before:
        _ledger()._con.execute("insert into swarm_handle (handle, swarm_id, idx, worker, agent_id, assigned_at, "
                               "released_at) values ('hnd-aaaaaaaaaaaa', ?, 0, 'carol', ?, ?, ?)",
                               (sid, WORKER1, w.clock.t - 300, w.clock.t - 5))
    w.clock.advance(10)
    kept(1)
    for _ in range(7):                                                   # …and still, once that sample is not shown
        out = await _asked(w, "conv-worker-0009")
        assert out["nodes"][0]["oom_kills"] == 1 and "oom_kill" in out["nodes"][0]["flags"]
        said = f"On {HOSTS[0]} a process was killed for memory around the time the node was given to you"
        assert (said in out.get("notice", "")) is held_before
        w.clock.advance(60)
        kept(1)


async def test_a_node_given_to_another_worker_while_the_mailbox_is_read_is_not_shown(tmp_path, monkeypatch):
    w, sid, handles = await _watched(tmp_path, monkeypatch)
    asked = []

    async def moved(app, led, only=None):
        asked.append(only)
        led.update_swarm_handle(handles["alice"], released_at=w.clock.t)
        return 0

    monkeypatch.setattr(telemetry, "refresh", moved)
    out = await _asked(w, WORKER1)
    assert out["phase"] == "empty" and HOSTS[0] not in json.dumps(out)
    assert asked == [{("swarm", sid)}]


async def test_a_node_given_to_another_worker_while_the_answer_is_read_is_not_shown(tmp_path, monkeypatch):
    """The ledger is read in another thread, and the server gives nodes out meanwhile."""
    w, sid, handles = await _watched(tmp_path, monkeypatch)
    read, reads = telemetry.by_holder, []

    def moved(led, *args, **kw):
        reads.append(kw["only"])
        out = read(led, *args, **kw)
        _ledger().update_swarm_handle(handles["alice"], released_at=w.clock.t)
        return out

    monkeypatch.setattr(telemetry, "by_holder", moved)
    out = await _asked(w, WORKER1)
    assert out["phase"] == "empty" and HOSTS[0] not in json.dumps(out)
    assert reads == [{("job", _job_of(sid))}]                                    # (it was its own when the read began)


async def test_once_its_swarm_is_closed_a_worker_is_told_nothing_of_it(tmp_path, monkeypatch):
    """It is no worker then, and coordinates nothing: the swarm is another agent's."""
    w, sid, handles = await _watched(tmp_path, monkeypatch)
    _ledger().update_swarm(sid, state="closed")
    for ident in (sid, _job_of(sid), handles["alice"], handles["bob"]):
        assert (await _asked(w, WORKER1, id=ident))["reason"] == "unknown_id", ident
    text = json.dumps(await _asked(w, WORKER1))
    assert not any(x in text for x in (sid, _job_of(sid), "bob", *HOSTS)), text


# ---- who sees what of it: what its programs advertise ---------------------------------------------------------------

async def _services(w, caller, **args) -> dict:
    return json.loads((await _as(w.app, caller, "status", detail="services", **args)).model_dump_json())


def _names(out: dict) -> list[str]:
    return [s["name"] for s in out.get("services") or []]


async def _advertised(tmp_path, monkeypatch):
    """`_watched`, and a program on each of alice's, bob's and one free node that advertises itself, beside one of the
    session's other job."""
    import uuid

    from hpc_bridge import services

    w, sid, handles = await _watched(tmp_path, monkeypatch)
    for node, name in zip(sorted(w.exchange.nodes.values(), key=lambda n: n.node), ("infer", "store", "free"),
                          strict=False):
        _advertise(w, node, name)
    _ledger().add_steward_box("job", JOB, mailbox=str(uuid.uuid4()), why_none="", exchange="x", now=w.clock.t - 600)
    assert services.take(_ledger(), "job", JOB, {
        "v": 1, "kind": "services", "agent": str(uuid.uuid4()), "seq": 2, "t": w.clock.t - 5, "host": "x4001",
        "fabric_host": "10.20.9.9", "services": [{"name": "elsewhere", "port": 7000, "protocol": "tcp", "ready": True,
                                                   "listening": True, "loopback_only": False, "meta": {}}]}, w.clock.t)
    w.clock.advance(3)                                                       # (its mailbox was read a moment ago)
    return w, sid, handles


async def test_a_worker_sees_the_services_of_its_own_swarm_and_none_of_another_holder_s(tmp_path, monkeypatch):
    """What one node serves, the swarm's others use: every node's of its swarm, read now. Nothing of the session's other
    job, nor of who holds a node."""
    w, sid, handles = await _advertised(tmp_path, monkeypatch)
    out = await _services(w, WORKER1)
    assert _names(out) == ["infer", "store", "free"] and out["total"] == 3
    assert {s["holder"] for s in out["services"]} == {sid} and out["services"][1]["host"] == "10.20.0.2"
    assert _names(await _services(w, WORKER1, id=sid)) == ["infer", "store", "free"]
    assert _names(await _services(w, WORKER1, id=handles["alice"])) == ["infer"]
    native = str(_ledger().job(_job_of(sid))["native_id"])
    for args in ({}, {"id": sid}, {"id": handles["alice"]}, {"facility": w.app.here.key}, {"active_only": True}):
        out = await _services(w, WORKER1, **args)
        assert out.get("session_spend") is None, (args, out)
        text = json.dumps(out)
        for theirs in ("elsewhere", "10.20.9.9", "x4001", JOB, "7007", "bob", handles["bob"], _job_of(sid), native):
            assert theirs not in text, (args, theirs)


async def test_any_other_id_asked_for_its_services_gets_a_worker_one_answer(tmp_path, monkeypatch):
    """One that exists and one that does not are answered alike, and no mailbox is read for either."""
    from hpc_bridge import swarm_nodes

    w, sid, handles = await _advertised(tmp_path, monkeypatch)
    monkeypatch.setattr(swarm_nodes, "read_box", lambda *a, **k: pytest.fail("a mailbox was read"))
    exist = [handles["bob"], f"{handles['bob']}.1", _job_of(sid), JOB, "block", "env-0123456789ab",
             str(_ledger().job(_job_of(sid))["native_id"]), "7007", "infer", "elsewhere"]
    not_there = ["hnd-ffffffffffff", "job-ffffffffffff", "swm-ffffffffffff", "camp-ffffffffffff", "node 1", HOSTS[1]]
    said = set()
    for ident in exist + not_there:
        for more in ({}, {"facility": w.app.here.key}, {"active_only": True}):
            out = await _services(w, WORKER1, id=ident, **more)
            assert (out["phase"], out["reason"]) == ("refused", "unknown_id") and not _names(out), (ident, out)
            assert out.get("session_spend") is None, (ident, out)
            said.add(json.dumps({k: v.replace(ident, "X") if isinstance(v, str) else v for k, v in out.items()}))
    assert len(said) == 1, said


async def test_a_worker_s_own_swarm_answer_and_telemetry_name_only_its_node_s(tmp_path, monkeypatch):
    """The compact lists say what the answer they stand in is about: a worker's node_telemetry, the node it holds."""
    w, sid, _handles = await _advertised(tmp_path, monkeypatch)
    before = json.loads((await _as(w.app, COORD, "status", id=sid)).model_dump_json())
    assert _names(before) == []                                              # (nothing read yet, and it reads nothing)
    assert _names(await _services(w, COORD, id=sid)) == ["infer", "store", "free"]
    [h] = (await _asked(w, WORKER1))["holders"]
    assert _names(h) == ["infer"]
    [h] = (await _asked(w, W2))["holders"]
    assert _names(h) == ["store"]
    [h] = (await _asked(w, COORD, id=sid))["holders"]
    assert _names(h) == ["infer", "store", "free"]
    after = json.loads((await _as(w.app, COORD, "status", id=sid)).model_dump_json())
    assert _names(after) == ["infer", "store", "free"] and "holder" not in after["services"][0]
    theirs = json.loads((await _as(w.app, WORKER1, "status", id=sid)).model_dump_json())
    assert "elsewhere" not in json.dumps(theirs)


async def test_an_agent_that_holds_no_node_of_a_swarm_learns_of_no_service_on_it(tmp_path, monkeypatch):
    """While a swarm is open every agent of this server but its coordinator is held to a worker's rules, one of another
    conversation too: that makes it no part of the swarm."""
    w, sid, handles = await _advertised(tmp_path, monkeypatch)
    hidden = ("infer", "store", "10.20.0.", sid, _job_of(sid), "alice", "bob", *HOSTS, *handles.values())
    for caller in (W3_OTHER, None):
        out = await _services(w, caller)
        assert not any(x in json.dumps(out) for x in hidden), (caller, out)
        made_up = await _services(w, caller, id="swm-ffffffffffff")
        theirs = await _services(w, caller, id=sid)
        assert theirs["reason"] == made_up["reason"] == "unknown_id"
        assert theirs["notice"].replace(sid, "X") == made_up["notice"].replace("swm-ffffffffffff", "X")
        for ident in (handles["bob"], _job_of(sid)):
            assert (await _services(w, caller, id=ident))["reason"] == "unknown_id"
    assert "You hold no node now." in (await _services(w, W3_OTHER))["notice"]


@pytest.mark.parametrize("who", ["a worker", "the lead"])
async def test_a_sibling_swarms_services_are_seen_by_its_id_and_no_other_swarms(tmp_path, monkeypatch, who):
    """One coordinator, or one conversation, may have a swarm that serves and another that uses it: who holds a node of
    the one, or leads it, sees what the other's nodes advertise. No name and no conversation are never the same ones."""
    w, sid, handles = await _advertised(tmp_path, monkeypatch)
    led, now, root = _ledger(), w.clock.t, _ledger().swarm(sid)["root_id"]
    assert root
    agent = WORKER1
    if who == "the lead":
        agent = "conv-lead-0001"
        h = (await _as(w.app, COORD, "open_swarm", swarm_id=sid, delegate="lead")).lead_handle
        assert (await _as(w.app, agent, "open_swarm", swarm_id=sid, lead=h)).phase == "open"
    made = {"its coordinator's": another_swarm(led, sid, coordinator=COORD, root="elsewhere", serves="model-a", now=now),
            "its conversation's": another_swarm(led, sid, coordinator="conv-c2", root=root, serves="model-b", now=now),
            "a stranger's": another_swarm(led, sid, coordinator="conv-x", root="elsewhere", serves="model-c", now=now),
            "one of no conversation": another_swarm(led, sid, coordinator="conv-x", root=None, serves="model-d", now=now),
            "one of no name": another_swarm(led, sid, coordinator="", root=None, serves="model-e", now=now)}
    for whose, name in (("its coordinator's", "model-a"), ("its conversation's", "model-b")):
        out = await _services(w, agent, id=made[whose])
        assert (out["phase"], _names(out)) == ("listed", [name]), out["notice"]
        assert out["services"][0]["host"] == "10.30.0.1", out
        assert out["services"][0]["holder"] == made[whose] and out.get("session_spend") is None, out
        # its services alone: nothing else of it is this agent's to read, nor its jobs' or its nodes' own
        for ident in (f"job-{made[whose][4:]}", "y9001"):
            assert (await _services(w, agent, id=ident))["reason"] == "unknown_id", ident
        assert (await _asked(w, agent, id=made[whose]))["reason"] == "unknown_id"
        assert (await _as(w.app, agent, "status", id=made[whose])).reason == "unknown_id"
    assert _names(await _services(w, agent)) == ["infer", "store", "free"]   # with no id: its own swarm's, as before
    for whose in ("a stranger's", "one of no conversation", "one of no name"):
        out = await _services(w, agent, id=made[whose])
        assert (out["phase"], out["reason"], _names(out)) == ("refused", "unknown_id", []), (whose, out)
    # neither has a conversation, or a name: that makes them no siblings
    with led._tx(immediate=True) as c:
        c.execute("update swarm set root_id = null where id = ?", (sid,))
    assert (await _services(w, agent, id=made["one of no conversation"]))["reason"] == "unknown_id"
    assert services._related({"terms": '{"coordinator": ""}', "root_id": None},
                             {"terms": '{"coordinator": ""}', "root_id": None}) is False
    assert services._related({"terms": '{"coordinator": ""}', "root_id": ""},
                             {"terms": "{}", "root_id": ""}) is False
    # a sibling that has closed is one no more, and who gave its node back has none
    led.update_swarm(made["its coordinator's"], state="closed")
    assert (await _services(w, agent, id=made["its coordinator's"]))["reason"] == "unknown_id"
    led.update_swarm(made["its coordinator's"], state="open")
    assert _names(await _services(w, agent, id=made["its coordinator's"])) == ["model-a"]
    if who == "the lead":
        await _as(w.app, COORD, "open_swarm", swarm_id=sid, delegate="")
    else:
        await _as(w.app, agent, "cancel", id=handles["alice"], mode="abort")
    assert (await _services(w, agent, id=made["its coordinator's"]))["reason"] == "unknown_id"


async def test_its_coordinator_sees_every_service_and_its_end_ends_them(tmp_path, monkeypatch):
    w, sid, handles = await _advertised(tmp_path, monkeypatch)
    out = await _services(w, COORD)
    assert {s["name"]: s["holder"] for s in out["services"]} == {"infer": sid, "store": sid, "free": sid,
                                                                 "elsewhere": JOB}
    assert all(s["walltime_left_s"] > 0 and not s["stale"] for s in out["services"] if s["holder"] == sid)
    assert _names(await _services(w, COORD, id=handles["bob"])) == ["store"]
    _ledger().update_swarm(sid, state="closed")
    assert _names(await _services(w, COORD)) == ["elsewhere"]
    ended = await _services(w, COORD, id=sid)
    assert [(s["name"], s["ended"]) for s in ended["services"]] == [("infer", True), ("store", True), ("free", True)]
    assert _names(await _services(w, COORD, id=sid, active_only=True)) == []


async def test_a_worker_whose_swarm_closes_while_the_mailbox_is_read_is_shown_none(tmp_path, monkeypatch):
    w, sid, _ = await _advertised(tmp_path, monkeypatch)

    async def closed(app, led, only=None, *, fresh_s=None):
        led.update_swarm(sid, state="closed")
        return 0

    assert _names(await _services(w, WORKER1)) == ["infer", "store", "free"]
    monkeypatch.setattr(telemetry, "read_now", closed)
    out = await _services(w, WORKER1)
    assert not any(x in json.dumps(out) for x in ("infer", "store", "10.20.0.", sid, _job_of(sid), "bob", *HOSTS)), out


@pytest.mark.parametrize("behind_s", [0, 600, -600], ids=["same clock", "node 10 min behind", "node 10 min ahead"])
async def test_a_service_ends_with_the_share_its_program_ran_on(tmp_path, monkeypatch, behind_s):
    """A node given back is reset at once, and its program with it, but the node's last list is kept until it sends the
    next. That list is the last holder's: nobody, of a sibling swarm either, is sent to a port where nothing listens,
    nor, once the node is another worker's, to whatever that one starts there. The next holder's are listed at once,
    whatever the node's clock says."""
    w, sid, handles = await _advertised(tmp_path, monkeypatch)
    led, node = _ledger(), next(n for n in w.exchange.nodes.values() if n.node == 1)
    sibling = "conv-at-" + another_swarm(led, sid, coordinator=COORD, root="elsewhere", serves="model", now=w.clock.t)
    held = led.swarm_slices(sibling.removeprefix("conv-at-"))[0]["slice_id"]
    assert led.assign_swarm_slice(sibling.removeprefix("conv-at-"), sibling, "hnd-51b11e000000", per_agent=1, agents=99,
                                  now=w.clock.t)[1]["slice_id"] == held
    assert led.bind_handle("hnd-51b11e000000", sibling, per_agent=1) == "ok"

    async def listed() -> list[list[str]]:
        said = [_names(await _services(w, agent, id=sid)) for agent in (COORD, WORKER1, sibling)]
        [holder] = (await _asked(w, COORD, id=sid))["holders"]
        of_status = json.loads((await _as(w.app, COORD, "status", id=sid)).model_dump_json())
        return [*said, _names(holder), _names(of_status)]

    assert await listed() == [["infer", "store", "free"]] * 5
    assert (await _as(w.app, COORD, "cancel", id=handles["bob"], mode="abort")).status == "down"
    assert await listed() == [["infer", "free"]] * 5
    assert _names(await _services(w, COORD, id=handles["bob"])) == []
    dave = (await _assign(w, sid, "dave")).handle
    assert await listed() == [["infer", "free"]] * 5            # it is dave's now, who has started nothing yet
    assert (await _on(w, "conv-worker-dave", dave, "true")).exit_code == 0
    assert await listed() == [["infer", "free"]] * 5
    _advertise(w, node, "of-dave", t=w.clock.t - behind_s)
    w.clock.advance(3)
    assert await listed() == [["infer", "of-dave", "free"]] * 5
    for agent in (COORD, WORKER1, sibling):                     # a handle is its holder's alone: no answer names it
        assert "fence" not in json.dumps(got := await _services(w, agent, id=sid)) and dave not in json.dumps(got)


async def test_a_service_said_by_an_agent_that_is_no_node_s_counterpart_is_never_shown(tmp_path, monkeypatch):
    """A command of a worker's can post into the swarm's mailbox too: only the program the swarm took for a node says
    what is on it."""
    import uuid

    w, _sid = await _swarm(tmp_path, monkeypatch)
    monkeypatch.setattr(telemetry, "_now", w.clock)
    n = next(iter(w.exchange.nodes.values()))
    _advertise(w, n, "forged", agent=str(uuid.uuid4()))
    assert _names(await _services(w, COORD)) == []
    _advertise(w, n, "real")
    w.clock.advance(3)
    assert _names(await _services(w, COORD)) == ["real"]


async def test_with_telemetry_and_stewards_off_a_swarm_s_services_are_there(tmp_path, monkeypatch):
    from hpc_bridge import config

    w, sid = await _swarm(tmp_path, monkeypatch)
    monkeypatch.setattr(telemetry, "_now", w.clock)
    _on_telemetry(w, False)
    node = next(n for n in w.exchange.nodes.values() if n.node == 1)
    _advertise(w, node, "infer")
    out = await _services(w, COORD)
    assert _names(out) == ["infer"] and out["notice"].count(config.STEWARDS_ARE_OFF_WORDS) == 1
    out = await _services(w, COORD, id=sid)
    assert _names(out) == ["infer"] and config.STEWARDS_ARE_OFF_WORDS not in (out.get("notice") or "")
    assert out["services"][0]["stale"] is False
    w.clock.advance(1800)                                      # its mailbox is read now, and says nothing newer: a node
    assert (await _services(w, COORD, id=sid))["services"][0]["stale"] is True      # says its list again every 300 s
    _advertise(w, node, "infer")
    w.clock.advance(3)
    assert (await _services(w, COORD, id=sid))["services"][0]["stale"] is False
