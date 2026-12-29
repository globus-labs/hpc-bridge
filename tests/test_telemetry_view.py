"""The `node_telemetry` tool's answer (hpc_bridge.telemetry_view; vault `Modules/telemetry_view.md`).

What is pinned:
- what a call shows: with no id, what this session's facilities hold; an id, what it names — a job, a campaign, a batch
  (its campaign or its compute block), "block", a swarm or one node of it; an id nobody has is refused;
- the figures are the page's (telemetry.by_holder): what is billed, what nobody sampled and why, the flags; the walltime
  left only where a node said when it started;
- the bounds: nodes a page, records, points of a series, a node's own numbers; each cut is said, and a field with
  nothing to say is not sent;
- it reads: the mailboxes of what was asked for and no other; late, failed or off, it answers from the ledger, saying so.

Who sees what of a swarm is tests/test_swarm_telemetry.py's. The bodies here are what `clean_sample` keeps, written
straight into the ledger; the read of the exchange (`telemetry.refresh`, tests/test_telemetry.py) is a stand-in.
"""
from __future__ import annotations

import asyncio
import inspect
import json
import math
import re
import sqlite3
import threading
import uuid
from types import SimpleNamespace

import pytest

from hpc_bridge import config, governance, services, telemetry, telemetry_view
from hpc_bridge.agents import IMPLICIT
from hpc_bridge.catalog.bundled import BundledCatalog
from hpc_bridge.ledger import Ledger, LedgerError, Owner
from hpc_bridge.profile import Profile
from hpc_bridge.server import AppCtx
from tests.fakes import FakeFacility
from tests.support.sessions import _facilities, _unbound_app
from tests.swarm_world import FakeClock
from tests.test_facility_cores import SEEDS

HOUR = 3600.0
T0 = 1_800_000_000.0
JOB = "job-0123456789ab"
CAMP, CAMP_JOB = "camp-0123456789ab", "job-cccccccccccc"
BUSY = {"period_s": 60.0, "node_cpu_pct": 52.0, "load1": 33.0, "ncpu": 64, "mem_total_mb": 256000.0,
        "mem_used_mb": 20000.0, "job_cpu_used": 32.0, "job_cpus": 64, "job_mem_mb": 8000.0,
        "job_mem_limit_mb": 16000.0, "job_oom_kills": 0, "gpus": None, "unknown": []}
IDLE = {**BUSY, "job_cpu_used": 0.1}
FULL = {**BUSY, "job_mem_mb": 15900.0}
KILLED = {**BUSY, "job_oom_kills": 2}


@pytest.fixture
def s(tmp_path, monkeypatch):
    """A session bound to the facilities alpha and beta (beta its current one), and this machine's ledger. `asked`: the
    mailboxes each call read first; `late`: how many of them were not read, or what the read raised."""
    core, bound = _facilities("alpha", "beta")
    s = SimpleNamespace(app=core.app, bound=bound, led=Ledger.open(tmp_path / "state"), clock=FakeClock(T0), asked=[],
                        late=0)
    s.app.ledger = s.led
    s.app.stewards = s.app.telemetry = True

    async def refresh(app, led, only=None):
        assert not app.lock.locked() and led is s.led
        s.asked.append(only)
        if isinstance(s.late, Exception):
            raise s.late
        return s.late

    monkeypatch.setattr(telemetry, "refresh", refresh)
    monkeypatch.setattr(telemetry, "_now", s.clock)
    yield s
    s.led.close()


async def _ask(s, **args):
    return await telemetry_view.answer(s.app, IMPLICIT, **args)


def _sent(out) -> dict:
    """The answer as an agent gets it."""
    return json.loads(out.model_dump_json())


def _env(s, facility: str, unit: str = "node-hours") -> str:
    env = "env-" + uuid.uuid5(uuid.NAMESPACE_DNS, f"{facility} {unit}").hex[:12]
    if s.led.envelope(env) is None:
        s.led.add_envelope(env, facility=facility, account=None, unit=unit, cap=1e5, deadline=T0 + 48 * HOUR,
                           approved_by="s1", owner=Owner.here(), now=T0 - 7200)
    return env


def _job(s, ref: str = JOB, facility: str = "beta", *, unit: str = "node-hours", started: float = 1800, **over) -> str:
    """A job running since `started` seconds ago, by the ledger, and seen running a minute ago."""
    now = s.clock.t
    s.led.reserve_job(_env(s, facility, unit), ref, session="s1", **{
        "worst_case": 8.0, "partition": "cpu", "native_id": "2001", "state": "running", "scheduler": "slurm",
        "walltime_s": 2 * HOUR, "now": now - started - 60, **over})
    s.led.update_job(ref, metered_at=now - 60)
    return ref


def _sampled(s, ref: str, bodies: list[dict | None], *, kind: str = "job", minutes: int = 6, started: float = 1800,
             tasks: bool = False, last: float = 30) -> list[str]:
    """A node per body, each sampled for `minutes`, the newest `last` seconds ago (None: its steward started and sent no
    sample). The first is the job's own node, the others the nodes beside it, or (`tasks`) an array's tasks."""
    now = s.clock.t
    if s.led.steward_box(kind, ref) is None:
        s.led.add_steward_box(kind, ref, mailbox=str(uuid.uuid4()), why_none=None, exchange="x", now=now - started - 60)
    agents = [str(uuid.uuid4()) for _ in bodies]
    rows = []
    for i, (agent, body) in enumerate(zip(agents, bodies, strict=True)):
        if i == 0 or tasks:
            s.led.hear(kind, ref, {"v": 1, "kind": "started", "agent": agent, "seq": 1, "t": now - started,
                                   "host": f"c{i:03d}", "job": "2001", "task": i if tasks else None,
                                   "scheduler": "slurm"}, now - started + 1)
        if body is None:
            continue
        lead = {} if i == 0 or tasks else {"lead": agents[0], "node": i}
        for m in range(minutes):
            t = now - last - 60 * (minutes - 1 - m)
            rows.append(({"agent": agent, "seq": 2 + m, "t": t, "host": f"c{i:03d}", **body, **lead}, t + 1))
    s.led.add_samples(kind, ref, rows)
    s.led.read_result(kind, ref, ok=True, now=now - 5)
    return agents


def _block(s, facility: str = "beta", request: str = "blk-1", *, up: float | None = 1800, job: str = "3001",
           endpoint: str = "", **over) -> str:
    eid = endpoint or f"ep-{facility}"
    s.led.record_block(eid, request, **{
        "facility": facility, "entry": None, "mep": False, "scheduler": "slurm", "uec_hash": "h", "partition": "cpu",
        "account": None, "walltime_s": 4 * HOUR, "session": "s1", "owner_host": "h", "owner_pid": 1,
        "owner_start": None, "nodes": 1, "now": s.clock.t - 3600, **over})
    if up is not None:
        s.led.block_up(eid, request, job, at=s.clock.t - up)
    return f"{eid}/{request}"


def _campaign(s, facility: str = "beta") -> str:
    _job(s, CAMP_JOB, facility, source="campaign", native_id=None)
    s.led.add_campaign(CAMP, facility=facility, endpoint_id=f"ep-{facility}", scheduler="slurm", session="s1",
                       owner=Owner.here(), uec={}, uec_hash="h", pool={}, terms={}, task_walltime_s=60.0,
                       walltime_s=HOUR, max_blocks=2, nodes=1, workers_per_node=None, drain_period_s=60.0,
                       max_idletime_s=60.0, deadline=T0 + 24 * HOUR, at_deadline="drain",
                       envelope_id=_env(s, facility), job_id=CAMP_JOB, block_request=1, now=s.clock.t - 1800)
    return CAMP


def _batch(s, batch_id: str, facility: str = "beta", **over) -> str:
    s.led.add_batch(batch_id, **{
        "command": "true", "rows": [1], "task_walltime_s": 60.0, "capacity": 1, "results_dir": "/r",
        "idempotent": False, "endpoint_id": f"ep-{facility}", "uec_hash": "h", "session_id": "s1",
        "owner": Owner.here(), "facility": facility, "now": s.clock.t - 600, **over})
    return batch_id


# ---- the call's arguments --------------------------------------------------------------------------------------------

@pytest.mark.parametrize("hours", [0, -1, math.nan, math.inf])
async def test_hours_that_are_no_span_are_refused(s, hours):
    out = await _ask(s, hours=hours)
    assert (out.phase, out.reason) == ("refused", "bad_hours") and "168 at most" in out.notice
    assert s.asked == []


async def test_a_span_too_short_for_the_flags_is_raised_and_said(s):
    _sampled(s, _job(s), [BUSY], last=50)
    out = await _ask(s, id=JOB, hours=0.01)
    assert out.nodes[0].flags == [] and out.hours == telemetry_view.HOURS_MIN and "hours was raised to 0.1" in out.notice


async def test_what_is_out_of_bounds_is_cut_and_said(s):
    _job(s)
    _sampled(s, JOB, [BUSY] * 3)
    out = await _ask(s, hours=1000, limit=0, offset=-3)
    assert (out.hours, out.nodes_shown) == (168.0, 1)
    assert "hours was cut to 168" in out.notice and "limit was set to 1:" in out.notice
    assert "offset was set to 0" in out.notice
    out = await _ask(s, limit=500)
    assert out.nodes_shown == 3 and "limit was set to 50: it is 1 to 50." in out.notice
    out = await _ask(s, detail="all")
    assert (out.phase, out.reason) == ("refused", "bad_detail")


# ---- the ledger and the read -----------------------------------------------------------------------------------------

async def test_with_nothing_recorded_it_says_so_and_makes_no_ledger(tmp_path, monkeypatch):
    monkeypatch.setenv("HPC_BRIDGE_STATE_DIR", str(tmp_path / "none"))
    out = await telemetry_view.answer(AppCtx(facility=FakeFacility(), profile=Profile()), IMPLICIT)
    assert out.phase == "empty" and "Nothing is recorded on this machine yet" in out.notice
    assert not (tmp_path / "none" / "ledger.sqlite3").exists()


@pytest.mark.parametrize("fails", [LedgerError("the file is damaged"), sqlite3.OperationalError("database is locked")])
async def test_a_ledger_that_cannot_be_read_is_said_never_shown_as_nothing(s, monkeypatch, fails):
    def broken(*_a, **_k):
        raise fails

    monkeypatch.setattr(Ledger, "newest_samples", broken)
    _job(s)
    out = await _ask(s)
    assert (out.phase, out.reason) == ("refused", "ledger_unreadable") and str(fails) in out.notice


async def test_a_read_that_is_late_fails_or_is_off_still_answers_from_the_ledger_and_says_so(s):
    _job(s)
    _sampled(s, JOB, [BUSY], last=240)
    assert "notice" not in _sent(await _ask(s))                                 # all read: nothing to say
    s.late = 2
    out = await _ask(s)
    assert out.phase == "shown" and out.newest_sample_age_s == 240
    assert "2 mailboxes the samples come through could not be read now" in out.notice
    s.late = RuntimeError("no route")
    out = await _ask(s)
    assert out.phase == "shown" and "No newer sample could be read now (RuntimeError)" in out.notice
    s.asked.clear()
    s.app.telemetry = False
    out = await _ask(s)
    assert out.phase == "shown" and config.TELEMETRY_IS_OFF_WORDS in out.notice and s.asked == []
    s.app.telemetry, s.app.stewards = True, False
    assert config.TELEMETRY_IS_OFF_WORDS in (await _ask(s)).notice and s.asked == []


async def test_a_look_changes_nothing_in_the_ledger(s):
    _job(s)
    _sampled(s, JOB, [IDLE] * 3)
    _campaign(s)
    _block(s)
    before = s.led._con.total_changes
    for args in ({}, {"id": JOB, "detail": "series"}, {"id": CAMP}, {"id": "block"}, {"id": "swm-0123456789ab"}):
        await _ask(s, **args)
    assert s.led._con.total_changes == before


async def test_an_answer_is_read_beside_the_loop_never_on_it(s, monkeypatch):
    """With 200 nodes a read takes tens of ms, and the loop has every other client to serve meanwhile. The ledger's own
    connection stays the loop's: the read has one of its own, of this moment, that can write nothing."""
    _sampled(s, _job(s), [BUSY])
    served, read = threading.Event(), telemetry.by_holder

    def slow(led, *args, **kw):
        assert served.wait(5), "the loop stood still for the read"
        assert led._con is not s.led._con and led.job(JOB)["state"] == "running"
        with pytest.raises(sqlite3.OperationalError, match="readonly"):
            led._con.execute("update job set state = 'done'")
        return read(led, *args, **kw)

    monkeypatch.setattr(telemetry, "by_holder", slow)
    asyncio.get_running_loop().call_later(0.01, served.set)
    assert (await _ask(s, id=JOB)).nodes_shown == 1


async def test_a_snapshot_is_the_ledger_of_one_moment(s):
    """The loop writes on while an answer is read: rows read one after another still fit together."""
    _job(s)
    with s.led.snapshot() as was:
        assert was.job(JOB)["state"] == "running"
        s.led.update_job(JOB, state="done")
        _job(s, "job-aaaaaaaaaaaa")
        assert was.job(JOB)["state"] == "running" and was.job("job-aaaaaaaaaaaa") is None
    with s.led.snapshot() as now:
        assert now.job(JOB)["state"] == "done" and now.job("job-aaaaaaaaaaaa") is not None


# ---- what a call shows -----------------------------------------------------------------------------------------------

async def test_with_no_id_it_shows_what_this_session_s_facilities_hold_and_no_other(s):
    """The ledger is all of the user's sessions' on this machine: one bound elsewhere is not this one's to list."""
    for i, fac in enumerate(("alpha", "beta", "gamma")):
        _sampled(s, _job(s, f"job-{i:012d}", fac), [BUSY])
    out = await _ask(s)
    assert {h.id: h.facility for h in out.holders} == {"job-000000000000": "alpha", "job-000000000001": "beta"}
    assert {n.holder for n in out.nodes} == {"job-000000000000", "job-000000000001"}
    out = await _ask(s, facility="alpha")
    assert [h.id for h in out.holders] == ["job-000000000000"] and out.nodes[0].holder is None
    out = await _ask(s, facility="gamma")                                       # named: shown, from the records
    assert [h.facility for h in out.holders] == ["gamma"] and "'gamma' is not connected here" in out.notice
    out = await _ask(s, facility="delta")
    assert out.phase == "empty" and "No job, block or campaign at delta" in out.notice
    assert s.asked == [None] * 4


async def test_with_no_facility_connected_it_shows_no_other_session_s_work(s):
    _sampled(s, _job(s), [BUSY])
    s.app = _unbound_app()
    s.app.ledger, s.app.stewards, s.app.telemetry = s.led, True, True
    out = await _ask(s)
    assert out.phase == "empty" and "No facility is connected" in out.notice and out.holders == []
    assert (await _ask(s, id="block")).reason == "no_facility"
    assert (await _ask(s, id=JOB)).nodes_shown == 1                             # an id the user gave is looked up


@pytest.mark.parametrize("ident", ["job-ffffffffffff", "swm-ffffffffffff", "hnd-ffffffffffff", "batch-ffffffffffff",
                                   "camp-ffffffffffff"])
async def test_an_id_nobody_has_is_refused_in_the_same_words(s, ident):
    out = await _ask(s, id=ident)
    assert (out.phase, out.reason) == ("refused", "unknown_id")
    assert out.notice.replace(ident, "X") == (
        "No 'X' in this machine's records that you may see (a swarm's nodes are shown to its coordinator, and to a "
        "worker its own). status() lists what there is.")
    assert s.asked == []


@pytest.mark.parametrize("ident", ["2001", "c001", "env-0123456789ab", "x" * 5000])
async def test_what_is_no_id_it_takes_is_refused_saying_which_it_takes(s, ident):
    out = await _ask(s, id=ident)
    assert (out.phase, out.reason) == ("refused", "bad_id") and "job-, batch-, camp-, swm- or hnd-" in out.notice
    assert len(out.notice) < 400


async def test_an_id_at_another_facility_than_the_one_named_is_refused(s):
    _sampled(s, _job(s), [BUSY])
    assert (await _ask(s, id=JOB, facility="beta")).phase == "shown"
    out = await _ask(s, id=JOB, facility="alpha")
    assert (out.phase, out.reason) == ("refused", "other_facility") and f"{JOB} is at beta" in out.notice


async def test_an_id_reads_only_its_own_mailbox_and_shows_only_itself(s):
    _sampled(s, _job(s), [BUSY])
    _sampled(s, _job(s, "job-aaaaaaaaaaaa"), [BUSY])
    out = await _ask(s, id=JOB)
    assert [h.id for h in out.holders] == [JOB] and s.asked == [{("job", JOB)}]


async def test_a_campaign_its_jobs_and_its_batch_all_show_the_campaign(s):
    _sampled(s, _campaign(s), [BUSY, IDLE], kind="campaign", tasks=True)
    _batch(s, "batch-0123456789ab", campaign_id=CAMP)
    for ident, note in ((CAMP, ""), (CAMP_JOB, f"{CAMP_JOB} is a job of {CAMP}"),
                        ("batch-0123456789ab", f"batch-0123456789ab runs on {CAMP}")):
        out = await _ask(s, id=ident)
        assert [(h.id, h.kind) for h in out.holders] == [(CAMP, "campaign")] and out.nodes_shown == 2, ident
        assert note in out.notice and out.holders[0].billing.startswith("its reservation")
        assert out.holders[0].billed is None and out.holders[0].walltime_left_s is None   # each block has its own
    assert s.asked == [{("campaign", CAMP)}] * 3


async def test_block_is_the_compute_block_of_the_current_facility_or_the_one_named(s):
    here, there = _block(s), _block(s, "alpha", "blk-2", job="3002")
    _sampled(s, here, [BUSY], kind="block")
    _sampled(s, there, [IDLE], kind="block")
    out = await _ask(s, id="block")
    [h] = out.holders
    assert (h.id, h.kind, h.facility, h.scheduler_id, h.phase, h.nodes_held, h.nodes_reporting) == (
        "block", "block", "beta", "3001", "running", 1, 1)
    assert (h.rate_per_hour, h.unit, h.billed) == (1.0, "node-hours", None) and h.billing.startswith("held 30 min")
    out = await _ask(s, id="block", facility="alpha")
    assert out.holders[0].facility == "alpha" and out.nodes[0].flags == ["cpu_idle_billed"]
    assert s.asked == [{("block", here)}, {("block", there)}]
    out = await _ask(s)                                                          # two at once: each says where
    assert {h.id for h in out.holders} == {"block at alpha", "block at beta"} == {n.holder for n in out.nodes}
    for h in out.holders:                                                        # …and its id is one the tool takes
        [again] = (await _ask(s, id=h.id)).holders
        assert again.facility == h.facility and again.scheduler_id == h.scheduler_id
    assert (await _ask(s, id="block at alpha", facility="beta")).reason == "other_facility"
    s.led.end_blocks("ep-beta", ["blk-1"], how="released", now=T0 - HOUR * 2)
    [h] = [h for h in (await _ask(s, hours=0.2)).holders if h.phase == "running"]
    assert h.id == "block at alpha"                                              # alone, but not the current one's


async def test_every_name_a_block_is_given_shows_that_block_and_no_other(s):
    """An idle release and a new block, both in the window: each has its scheduler's id in its name."""
    _sampled(s, _block(s), [BUSY], kind="block", last=300)
    s.led.end_blocks("ep-beta", ["blk-1"], how="released", now=T0 - 200)
    _sampled(s, _block(s, request="blk-2", job="3002", up=150), [BUSY], kind="block", minutes=2)
    names = {h.scheduler_id: h.id for h in (await _ask(s)).holders}
    assert names == {"3001": "block at beta (3001)", "3002": "block at beta (3002)"}
    for job, name in names.items():
        [h] = (await _ask(s, id=name)).holders
        assert h.scheduler_id == job, name
        [again] = (await _ask(s, id=h.id)).holders                               # …by the name that answer has for it
        assert again.scheduler_id == job, h.id
    assert (await _ask(s, id="block")).holders[0].scheduler_id == "3002"         # the one that is up
    assert (await _ask(s, id="block at beta (blk-1)")).holders[0].scheduler_id == "3001"
    for name in ("block at beta (9999)", "block at beta ()", "block at alpha (3001)"):
        assert (await _ask(s, id=name)).reason == "unknown_id", name


@pytest.mark.parametrize("facility, name", [("alpha", "block at alpha"), ("beta", "block at beta")])
async def test_a_block_on_an_earlier_endpoint_of_its_facility_is_found_by_its_name(s, facility, name):
    _sampled(s, _block(s, facility, "blk-9", job="3009", endpoint="ep-old"), [BUSY], kind="block")
    [h] = (await _ask(s)).holders
    assert (await _ask(s, id=h.id)).holders[0].scheduler_id == "3009", h.id
    assert (await _ask(s, id=name)).holders[0].scheduler_id == "3009"
    assert (await _ask(s, id="block", facility=facility)).holders[0].scheduler_id == "3009"


def _bound_by_the_personal_route(s) -> None:
    """beta is the second of a facility's two routes, `crux` and `crux-personal`."""
    entry = next(e for e in BundledCatalog(SEEDS).entries() if e.id == "crux")
    s.bound["beta"].bound_entry = entry.route("personal")


async def test_a_block_is_found_by_the_name_of_its_facilitys_other_route(s):
    """Two routes lead into a facility, and the session is bound through one: its records of the other route's, a batch's
    block among them, keep that one's name, and the bound route answers to both."""
    _bound_by_the_personal_route(s)
    assert s.bound["beta"].key == "crux-personal" and "crux" in s.bound["beta"].names
    _sampled(s, _block(s, "crux", job="3001", endpoint="ep-facility"), [BUSY], kind="block")
    _batch(s, "batch-0123456789ab", "crux", endpoint_id="ep-facility")
    [h] = (await _ask(s, id="batch-0123456789ab")).holders
    assert (h.facility, h.id) == ("crux", "block at crux"), h
    for name in (h.id, "block at crux (3001)", "block at crux (blk-1)"):
        [again] = (await _ask(s, id=name)).holders
        assert again.scheduler_id == "3001", name

    _sampled(s, _block(s, "crux-personal", "blk-2", job="3002"), [BUSY], kind="block")       # …and one of the bound route's
    for name, job in (("block at crux", "3001"), ("block at crux-personal", "3002"), ("block at crux (3002)", "3002")):
        assert [h.scheduler_id for h in (await _ask(s, id=name)).holders] == [job], name
    assert (await _ask(s, id="block at crux (9999)")).reason == "unknown_id"


async def test_the_other_routes_name_finds_the_bound_routes_block_where_it_has_none_of_its_own(s):
    _bound_by_the_personal_route(s)
    _sampled(s, _block(s, "crux-personal", job="3002"), [BUSY], kind="block")
    for name in ("block at crux", "block at crux (3002)"):
        assert [h.scheduler_id for h in (await _ask(s, id=name)).holders] == ["3002"], name


async def test_block_with_none_up_shows_the_last_there_was_or_says_there_is_none(s):
    out = await _ask(s, id="block")
    assert out.phase == "empty" and "No compute block at 'beta' is up, or was in the last hour." in out.notice
    ref = _block(s)
    _sampled(s, ref, [BUSY], kind="block", last=300)
    s.led.end_blocks("ep-beta", ["blk-1"], how="released", now=T0 - 200)
    out = await _ask(s, id="block")
    [h], [n] = out.holders, out.nodes
    assert (h.phase, h.nodes_reporting, h.walltime_left_s, n.ended, n.flags) == ("ended", None, None, True, [])


async def test_a_batch_on_the_compute_block_shows_the_block(s):
    _batch(s, "batch-0123456789ab")
    out = await _ask(s, id="batch-0123456789ab")
    assert out.phase == "empty" and "No compute block at 'beta'" in out.notice
    _sampled(s, _block(s), [BUSY], kind="block")
    out = await _ask(s, id="batch-0123456789ab")
    assert out.holders[0].id == "block" and "runs on the compute block: all of the block is shown" in out.notice


# ---- the figures -----------------------------------------------------------------------------------------------------

async def test_a_job_of_one_node_whole(s):
    """All that is sent for the commonest question, how one job is doing: a field with nothing to say is left out."""
    gpus = [{"util": 91.4, "mem": 30000, "total": 40000}, {"util": 88.0, "mem": 31000, "total": 40000}]
    _job(s, unit="GPU-hours", gpus=2, rate=2.0, partition="gpu")
    s.led.update_job(JOB, meter_source="sacct", charged=1.0, committed=3.0, metered_at=T0)
    _sampled(s, JOB, [{**BUSY, "gpus": gpus, "custom": {"loss": 0.25, "step": 1200.0}, "custom_age_s": 12.0}])
    out = _sent(await _ask(s, id=JOB))
    [h], [n] = out.pop("holders"), out.pop("nodes")
    assert out == {"phase": "shown", "summary": "", "hours": 1.0, "nodes_shown": 1, "newest_sample_age_s": 30}
    assert h == {"id": JOB, "kind": "job", "facility": "beta", "partition": "gpu", "phase": "running",
                 "scheduler_id": "2001", "nodes_held": 1, "nodes_reporting": 1, "cpu_pct_mean": 50.0,
                 "mem_pct_max": 50.0, "gpu_pct_mean": 89.7, "gpus": 2, "billed": 1.0, "unit": "GPU-hours",
                 "billed_basis": h["billed_basis"], "rate_per_hour": 2.0, "walltime_left_s": 5400}
    assert n == {"host": "c000", "age_s": 30, "cpu_pct": 50.0, "mem_pct": 50.0, "mem_mb": 8000.0, "gpu_pct": [91, 88],
                 "gpu_mem_pct": [75, 78], "custom": {"loss": 0.25, "step": 1200.0}, "custom_age_s": 12.0}


async def test_a_record_s_services_up_now_are_listed_in_short(s):
    """What a client needs to reach one; its age and the rest are status(detail="services")'s. None is said for a
    record that has none (above: no field of it), nor once the program took its own back."""
    _job(s)
    agent, = _sampled(s, JOB, [BUSY])
    before = _sent(await _ask(s, id=JOB))
    ev = {"v": 1, "kind": "services", "agent": agent, "seq": 900, "t": T0 - 20, "record": JOB, "host": "c000",
          "fabric_host": "10.20.0.7", "services": [{"name": "infer", "port": 8000, "protocol": "http", "ready": True,
                                                    "listening": True, "loopback_only": False, "meta": {}}]}
    assert services.take(s.led, "job", JOB, ev, T0 - 19)
    out = _sent(await _ask(s, id=JOB))
    assert out["holders"][0].pop("services") == [{"name": "infer", "host": "10.20.0.7", "port": 8000,
                                                  "protocol": "http", "ready": True, "listening": True,
                                                  "loopback_only": False, "node": "c000", "stale": False}]
    assert out == before
    assert services.take(s.led, "job", JOB, {**ev, "seq": 901, "services": []}, T0 - 9)
    assert _sent(await _ask(s, id=JOB)) == before


async def test_of_a_record_s_many_services_sixteen_are_listed_and_where_the_rest_are_is_said(s):
    """A wide job can advertise eight on each of its nodes: an answer about load is not the place for them all."""
    _job(s, nodes=3)
    agents = _sampled(s, JOB, [BUSY, BUSY, BUSY])

    def says(i, seq, count, ref=JOB):
        assert services.take(s.led, "job", ref, {
            "v": 1, "kind": "services", "agent": agents[i], "seq": seq, "t": T0 - 20, "record": ref, "host": f"c00{i}",
            "node": i, **({"lead": agents[0]} if i else {}), "services": [
                {"name": f"s{k}", "port": 8000 + k, "protocol": "http", "ready": True, "listening": True,
                 "loopback_only": False, "meta": {}} for k in range(count)]}, T0 - 19)

    says(0, 900, 8)
    says(1, 900, 8)
    out = await _ask(s, id=JOB)
    assert len(out.holders[0].services) == 16 and "services" not in (out.notice or "")
    says(2, 900, 8)
    for ident in (JOB, None):
        out = await _ask(s, id=ident)
        assert len(out.holders[0].services) == services.SHOWN_MAX
        assert out.notice.count("16 of the 24 services") == 1
        assert f'status(detail="services", id="{JOB}")' in out.notice
    other = _job(s, "job-ffffffffffff", nodes=3, native_id="2002")
    agents = _sampled(s, other, [BUSY, BUSY, BUSY])
    for i in range(3):
        says(i, 900, 8, other)
    out = await _ask(s)                                   # one sentence, whatever the number of records
    assert [len(h.services) for h in out.holders] == [16, 16] and out.notice.count("16 of the 24 services") == 1
    assert out.notice.count("The same goes for job-") == 1 and JOB in out.notice and other in out.notice


async def test_the_bill_the_nodes_not_sampled_and_the_flags_are_the_page_s(s):
    """One definition for both: the tool's figures are those of the page's data (telemetry.timeline)."""
    _job(s, nodes=4, whole_node=1)
    s.led.update_job(JOB, meter_source="sacct", charged=2.5, committed=6.0, metered_at=T0 - 60)
    _sampled(s, JOB, [IDLE, FULL])
    _sampled(s, _block(s), [KILLED], kind="block")
    page = {h["ref"]: h for h in telemetry.timeline(s.led, T0)["holders"]}
    out = {h.kind: h for h in (await _ask(s)).holders}
    of_page, h = page[JOB], out["job"]
    assert (h.billed, h.billed_basis, h.unit) == (of_page["billed"], of_page["billedBasis"], of_page["unit"])
    assert h.billed is not None and h.rate_per_hour == of_page["rate"]
    assert (h.nodes_held, h.nodes_reporting, h.not_sampled, h.not_sampled_why) == (
        4, 2, of_page["notSampled"], of_page["notSampledWhy"]) and h.not_sampled == 2 and h.not_sampled_why
    flags = {k.host: [f.key for f in k.flags] for k in telemetry.view(s.led, T0) if k.kind == "job"}
    assert flags == {"c000": ["cpu_idle_billed"], "c001": ["mem_near_limit"]}
    assert h.flag_counts == {"cpu_idle_billed": 1, "mem_near_limit": 1} and out["block"].flag_counts == {"oom_kill": 1}
    assert out["block"].billing == next(x["billing"] for r, x in page.items() if r != JOB)


async def test_a_running_job_nobody_sampled_says_why_never_idle(s):
    _job(s)
    out = await _ask(s)
    [h] = out.holders
    assert (out.phase, out.nodes_shown, h.phase, h.nodes_reporting, h.not_sampled) == ("shown", 0, "running", 0, 1)
    assert h.not_sampled_why == "no steward was placed for it" and h.flag_counts == {} and out.nodes == []
    assert "newest_sample_age_s" not in _sent(out) and "cpu_pct_mean" not in _sent(out)["holders"][0]


async def test_a_job_still_queued_holds_no_node_yet_and_bills_nothing(s):
    _job(s, state="queued", nodes=2)
    assert (await _ask(s)).phase == "empty"                                      # nothing runs
    out = await _ask(s, id=JOB)
    [h] = out.holders
    assert (h.phase, h.nodes_reporting, h.not_sampled, h.rate_per_hour, h.walltime_left_s) == (
        "queued", None, None, None, None) and out.nodes == []
    assert (h.nodes_held, h.nodes_requested) == (None, 2) and "looks further back" not in out.notice


@pytest.mark.parametrize("state", ["cancelled", "refused"])
async def test_a_job_that_ended_before_it_ran_held_no_node(s, state):
    _job(s, state="queued", nodes=2)
    s.led.update_job(JOB, state=state, ended_at=T0 - 60)
    [h] = (await _ask(s, id=JOB)).holders
    assert (h.phase, h.outcome, h.nodes_held, h.nodes_requested) == ("ended", state, None, 2)


async def test_a_job_cancelled_while_it_ran_held_its_nodes(s):
    _job(s, nodes=2)
    s.led.update_job(JOB, state="cancelled", ended_at=T0 - 60, charged=0.5)
    [h] = (await _ask(s, id=JOB)).holders
    assert (h.outcome, h.nodes_held, h.nodes_requested) == ("cancelled", 2, None)


@pytest.mark.parametrize("seen", ["run_started_at", "live_seen_at"])
async def test_a_job_cancelled_just_after_it_started_held_its_nodes_though_it_billed_nothing(s, seen):
    """The first is on its row until the accounting reads it ended, the other for good."""
    _job(s, nodes=2)
    s.led.update_job(JOB, state="cancelled", **{seen: T0 - 62}, ended_at=T0 - 60, charged=0.0)
    [h] = (await _ask(s, id=JOB)).holders
    assert (h.outcome, h.billed, h.nodes_held, h.nodes_requested) == ("cancelled", 0, 2, None), h


async def test_a_block_that_never_came_up_held_no_node(s):
    _block(s, up=None)
    s.led.end_blocks("ep-beta", ["blk-1"], how="rejected", now=T0 - 60)
    [h] = (await _ask(s, id="block")).holders
    assert (h.phase, h.nodes_held, h.nodes_requested) == ("ended", None, 1)


async def test_a_job_that_samples_before_the_meter_read_its_start_runs(s):
    """The ledger says queued until the scheduler is asked again, up to a minute after the node's first sample."""
    _job(s, state="queued", native_id="77", started=60)
    _sampled(s, JOB, [BUSY], minutes=1, started=60)
    [h] = (await _ask(s, id=JOB)).holders
    assert (h.phase, h.nodes_reporting) == ("running", 1)
    assert h.walltime_left_s == pytest.approx(2 * HOUR - 60, abs=2)
    s.clock.t += 600   # quiet since: whether it still runs is the scheduler's to say
    assert (await _ask(s, id=JOB)).holders[0].phase == "queued"


async def test_a_node_that_started_and_sent_no_sample_yet_has_a_row_that_says_so(s):
    """A job's first minute: its node said it started, and its first sample is not there."""
    _job(s, started=20)
    _sampled(s, JOB, [None], started=20)
    out = await _ask(s, id=JOB)
    [n], [h] = out.nodes, out.holders
    assert _sent(out)["nodes"] == [{"host": "c000", "flags": ["no_sample"]}] and h.nodes_reporting == 0
    assert h.flag_counts == {"no_sample": 1} and "no sign that it is idle" in out.flag_meanings["no_sample"]
    assert out.newest_sample_age_s is None and h.not_sampled is None
    assert (await _ask(s, id=JOB, detail="series")).nodes == [n]


async def test_the_walltime_left_only_where_a_node_said_when_it_started(s):
    async def left():
        return (await _ask(s, id=JOB)).holders[0].walltime_left_s

    _job(s, walltime_s=2 * HOUR, started=1800)
    assert await left() is None                                                  # running, no start heard
    _sampled(s, JOB, [BUSY], started=1700)
    assert await left() == 2 * 3600 - 1700
    s.led.update_job(JOB, walltime_s=None)
    assert await left() is None
    s.led.update_job(JOB, walltime_s=2 * HOUR, state="done", ended_at=T0 - 10)
    assert await left() is None


async def test_the_walltime_left_of_an_array_is_not_said_for_its_tasks_differ(s):
    _job(s, tasks=2, array_spec="0-1")
    _sampled(s, JOB, [BUSY, BUSY], tasks=True)
    out = await _ask(s, id=JOB)
    assert out.nodes_shown == 2 and out.holders[0].walltime_left_s is None


def test_every_flag_has_a_meaning_and_no_other():
    keys = set(re.findall(r'Flag\("(\w+)"', inspect.getsource(telemetry.flags_of)))
    assert len(keys) >= 7 and set(telemetry_view.MEANINGS) == keys


async def test_only_the_flags_an_answer_has_are_explained(s):
    _sampled(s, _job(s), [KILLED])
    out = await _ask(s)
    assert set(out.flag_meanings) == {"oom_kill"} and out.nodes[0].oom_kills == 2


async def test_where_the_job_s_own_use_was_not_read_the_node_s_is_named_as_the_node_s(s):
    body = {k: v for k, v in BUSY.items() if not k.startswith("job_")}
    _sampled(s, _job(s), [{**body, "unknown": ["cgroup"]}])
    [n] = _sent(await _ask(s))["nodes"]
    assert n == {"host": "c000", "age_s": 30, "node_cpu_pct": 52.0, "node_mem_pct": 7.8, "unread": ["cgroup"]}


async def test_where_only_the_job_s_cpu_was_not_read_it_is_named_and_its_memory_shown(s):
    """cgroup v1 with the CPU time counted in the daemon's cgroup: `cpu` unread, no CPU figure of any kind, no flag."""
    body = {k: v for k, v in BUSY.items() if k not in ("job_cpu_used", "node_cpu_pct", "load1", "mem_used_mb")}
    _sampled(s, _job(s), [{**body, "unknown": ["cpu"]}])
    out = _sent(await _ask(s))
    [n] = out["nodes"]
    assert n["unread"] == ["cpu"] and n["mem_pct"] > 0 and not {"cpu_pct", "node_cpu_pct", "node_mem_pct"} & set(n), n
    assert "flags" not in n, n


# ---- the bounds ------------------------------------------------------------------------------------------------------

async def test_the_worst_nodes_come_first_and_the_pages_miss_none(s):
    bodies = [BUSY] * 20
    bodies[7], bodies[11], bodies[17] = IDLE, FULL, KILLED
    _job(s, nodes=20)
    _sampled(s, JOB, bodies)
    out = await _ask(s)
    assert (out.nodes_shown, out.nodes_omitted, out.next_offset) == (16, 4, 16)
    assert [n.host for n in out.nodes[:4]] == ["c017", "c007", "c011", "c000"]
    seen = [n.host for n in out.nodes]
    out = await _ask(s, offset=out.next_offset)
    assert (out.nodes_shown, out.nodes_omitted, out.next_offset) == (4, 16, None)
    assert sorted(seen + [n.host for n in out.nodes]) == [f"c{i:03d}" for i in range(20)]
    assert out.holders[0].flag_counts == {"oom_kill": 1, "cpu_idle_billed": 1, "mem_near_limit": 1}   # of all of them
    out = await _ask(s, offset=20)
    assert (out.nodes_shown, out.next_offset) == (0, None) and "offset 20 is past the last of the 20" in out.notice


def _lost(s, ref: str = JOB, *, may_rerun: bool = False, **over) -> str:
    """A job of two hours, last seen running 26 hours ago."""
    _job(s, ref, started=26 * HOUR, no_requeue=not may_rerun, **over)
    s.led.update_job(ref, metered_at=T0 - 26 * HOUR, meter_source="sacct", sched_state="RUNNING", charged=0.5,
                     committed=7.5)
    return ref


def _bounded(s, *refs: str, unlisted: bool = False) -> None:
    """The meter's rule over these jobs (`unlisted`: a listing that answered does not have them)."""
    governance.end_ran_out(s.led, [s.led.job(r) for r in refs], T0, unlisted=set(refs) if unlisted else None)


@pytest.mark.parametrize(("over", "unlisted"), [({}, False), ({"source": "adopt", "unheld": 1}, True)],
                         ids=["its-time-ran-out", "adopted-and-listed-no-more"])
async def test_a_job_ended_unconfirmed_long_ago_is_left_out_of_what_the_facilities_hold(s, over, unlisted):
    """Crux, 2026-12: jobs of weeks before stood among the holders after a stop had answered `down`. Such a job keeps
    its hold in its budget until the accounting lists it, which may be never, so the page lists it (its group "ended,
    not confirmed" adds up those holds); it holds no node."""
    _bounded(s, _lost(s, **over), unlisted=unlisted)
    assert s.led.job(JOB)["state"] == "ended"
    out = await _ask(s)
    assert (out.phase, out.holders) == ("empty", []), out
    [h] = telemetry.timeline(s.led, T0)["holders"]
    assert (h["ref"], h["phase"], h["held"]) == (JOB, "unconfirmed", 8.0)                 # the page's is as it was
    [h] = (await _ask(s, id=JOB)).holders                                                # asked for: shown
    assert (h.id, h.phase, h.outcome) == (JOB, "unconfirmed", "ended")
    _sampled(s, _job(s, "job-000000000001"), [BUSY])
    assert [h.id for h in (await _ask(s)).holders] == ["job-000000000001"]               # and what runs has it to itself


async def test_a_job_that_may_still_run_stays_whoever_last_saw_it(s):
    """Past its walltime but free to run again, or never read at all: the ledger says it runs, and a stop asks for it."""
    past, unread = _lost(s, may_rerun=True), _job(s, "job-000000000001")
    s.led.update_job(unread, metered_at=None)
    _bounded(s, past)
    out = await _ask(s)
    assert {h.id: (h.phase, h.outcome) for h in out.holders} == {past: ("unconfirmed", None), unread: ("unread", None)}


async def test_a_job_ended_unconfirmed_is_shown_where_its_nodes_were_sampled(s):
    """Sampled in the hour asked about: its nodes are what the answer is of. Sampling now: it runs, whatever the
    ledger took it for."""
    ended, runs = _lost(s), _lost(s, "job-000000000001")
    _sampled(s, ended, [BUSY], last=1500)
    _sampled(s, runs, [BUSY])
    _bounded(s, ended, runs)
    out = await _ask(s)
    assert {h.id: (h.phase, h.nodes_reporting) for h in out.holders} == {ended: ("unconfirmed", None),
                                                                        runs: ("running", 1)}, out
    assert {n.holder: n.ended for n in out.nodes} == {ended: True, runs: None}


async def test_an_earlier_run_s_node_is_not_shown(s):
    _job(s)
    _sampled(s, JOB, [IDLE], started=1800, last=600)
    _sampled(s, JOB, [BUSY], started=300)                                        # requeued: a new steward, same job
    out = await _ask(s)
    assert out.nodes_shown == 1 and out.nodes[0].flags == [] and out.holders[0].nodes_reporting == 1


async def test_more_records_than_an_answer_lists_are_counted_and_said(s):
    for i in range(24):
        _sampled(s, _job(s, f"job-{i:012d}"), [KILLED if i == 23 else BUSY])
    out = await _ask(s, limit=1)
    assert len(out.holders) == telemetry_view.HOLDERS_MAX and out.holders_omitted == 4
    assert out.holders[0].id == "job-000000000023" == out.nodes[0].holder
    assert "status() lists what is left out here" in out.notice
    out = await _ask(s, limit=50)                                                # a node's record is always listed
    assert len(out.holders) == 24 and "holders_omitted" not in _sent(out)


async def test_a_long_answer_has_some_of_each_node_s_own_numbers_and_says_so(s):
    many = {f"m{i:02d}": i + 0.5 for i in range(24)}
    _job(s, nodes=5)
    _sampled(s, JOB, [{**BUSY, "custom": many, "custom_age_s": 3.0}] * 5)
    out = await _ask(s, limit=4)
    assert all(n.custom == many and n.custom_omitted is None and n.custom_age_s == 3.0 for n in out.nodes)
    out = await _ask(s)
    assert all(n.custom == {f"m{i:02d}": i + 0.5 for i in range(6)} and n.custom_omitted == 18 for n in out.nodes)
    assert "the first 6 by name are here: limit=4 or less shows them all" in out.notice


async def test_own_numbers_a_file_could_not_give_are_unread_and_never_a_guess(s):
    _sampled(s, _job(s), [{**BUSY, "unknown": ["custom"]}])
    [n] = _sent(await _ask(s))["nodes"]
    assert n["unread"] == ["custom"] and "custom" not in n and "custom_age_s" not in n
    s.led.add_samples("job", JOB, [({"agent": str(uuid.uuid4()), "seq": 2, "t": T0, "host": "c009", **BUSY,
                                     "lead": s.led.stewards_of("job", JOB)[0]["agent"], "node": 1,
                                     "custom": {"a": math.nan, "b": True, "c": 10 ** 400, "d": -1.5},
                                     "custom_age_s": math.inf}, T0)])
    n = next(n for n in _sent(await _ask(s))["nodes"] if n["host"] == "c009")
    assert n["custom"] == {"d": -1.5} and "custom_age_s" not in n


async def test_a_series_needs_an_id_past_four_nodes_and_has_four_at_a_time(s):
    _job(s, nodes=5)
    _sampled(s, JOB, [BUSY] * 5)
    out = await _ask(s, detail="series")
    assert (out.phase, out.reason) == ("refused", "needs_id") and "4 nodes at most, and 5 are in view" in out.notice
    out = await _ask(s, detail="series", id=JOB, limit=50)
    assert (out.nodes_shown, out.nodes_omitted, out.next_offset) == (4, 1, 4)
    assert "A series answer has 4 nodes at most" in out.notice and all(n.series for n in out.nodes)
    assert (await _ask(s, detail="series", id=JOB, offset=4)).nodes_shown == 1
    assert (await _ask(s)).nodes[0].series is None


async def test_a_series_is_twenty_points_at_most_with_the_static_figures_left_out(s):
    _job(s, started=3 * HOUR, walltime_s=8 * HOUR)
    _sampled(s, JOB, [{**BUSY, "custom": {"step": 5.0}, "custom_age_s": 1.0}], minutes=150, started=3 * HOUR)
    out = await _ask(s, detail="series", id=JOB, hours=3)
    [n] = _sent(out)["nodes"]
    sr = n.pop("series")
    assert sr["cpu_pct"] == [50] * 20 and sr["mem_pct"] == [50] * 20 and "gpu_pct" not in sr
    assert len(sr["age_s"]) == 20 and sr["age_s"] == sorted(sr["age_s"], reverse=True) and sr["age_s"][-1] == 30
    assert n["custom"] == {"step": 5.0}                                         # its newest snapshot only
    assert not {"ncpu", "mem_total_mb", "raw", "load1"} & (n.keys() | sr.keys())
    out = await _ask(s, detail="series", id=JOB, hours=0.1)
    assert len(out.nodes[0].series.age_s) == 6                                  # few enough: each sample is a point


async def test_a_series_shows_a_peak_of_memory_and_no_point_where_nothing_was_sampled(s):
    _job(s)
    [agent] = _sampled(s, JOB, [None])
    rows = [({"agent": agent, "seq": 2 + m, "t": T0 - 60 * (50 - m), "host": "c000",
              **(FULL if m == 21 else BUSY)}, T0 - 60 * (50 - m)) for m in range(50) if not 25 <= m < 35]
    s.led.add_samples("job", JOB, rows)
    sr = (await _ask(s, detail="series", id=JOB)).nodes[0].series
    assert max(sr.mem_pct) == 99 and len(sr.age_s) == len(sr.mem_pct) == len(sr.cpu_pct) < 20
    assert all(not 60 * 16 <= age < 60 * 25 for age in sr.age_s)


@pytest.mark.parametrize(("nodes", "detail", "most"), [(1, "summary", 900), (16, "summary", 4200),
                                                       (600, "summary", 5200), (4, "series", 3000)])
async def test_an_answer_stays_small_however_many_nodes_there_are(s, nodes, detail, most):
    """In characters of JSON, about four a token."""
    _job(s, nodes=nodes)
    _sampled(s, JOB, [IDLE if i % 7 == 3 else BUSY for i in range(nodes)], minutes=30 if detail == "series" else 5)
    out = await _ask(s, detail=detail, id=JOB)
    assert out.nodes_shown == min(nodes, 16) and out.holders[0].nodes_reporting == nodes
    assert len(out.model_dump_json()) < most


# ---- through the server ----------------------------------------------------------------------------------------------

async def test_the_tool_answers_a_client_whichever_tools_it_is_given(s):
    from mcp.shared.memory import create_connected_server_and_client_session

    from tests.test_reach_opt_in import _mcp

    _sampled(s, _job(s), [IDLE])
    for reach in (False, True):
        async with create_connected_server_and_client_session(_mcp(s.app, reach)._mcp_server) as client:
            got = await client.call_tool("node_telemetry", {"id": JOB})
            assert not got.isError
            out = got.structuredContent
            assert out["phase"] == "shown" and out["nodes"][0]["flags"] == ["cpu_idle_billed"]
            assert out["summary"] == "1 node · 1 cpu idle billed · newest sample 30 s old"
            assert "gpu_pct" not in out["nodes"][0] and "reason" not in out
            bad = await client.call_tool("node_telemetry", {"id": "job-ffffffffffff"})
            assert not bad.isError and bad.structuredContent["reason"] == "unknown_id"


async def test_a_failure_nobody_foresaw_is_an_answer_too(s, monkeypatch):
    from hpc_bridge import core

    def broken(*_a, **_k):
        raise ValueError("odd")

    monkeypatch.setattr(telemetry, "by_holder", broken)
    out = await core.ToolCall(s.app, IMPLICIT).node_telemetry()
    assert out.phase == "refused" and "odd" in out.notice

