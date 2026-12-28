"""A campaign from the call that opens it to its end (vault `Planned/Batch and swarm execution.md` §0, §2, §3, §5-§7):
the terms and the yes, the refusals by name, the rows within the pool's window, a stop scoped to the campaign, a server
that starts again, and the pure parts below them (the state machine, the window, the chunks, the worst case).

`world` is a personal route, where a campaign's blocks are jobs of hpc-bridge's own (tests/support/node_block.py: a real
login shape under bash, a fake Slurm, a stand-in exchange). `mep` is a facility's own endpoint, whose blocks Globus
Compute asks for (tests/support/facility_pool.py): what a chunk's task says of its rows is tested there. What a pool of
node jobs does with its rows is tests/test_counterpart_pool.py's.

The tool: `open_campaign(pool=None, envelope=None, confirm_spend=False, campaign_id=None)` (server seam
`server._open_campaign`) answers a `CampaignResult` {phase: needs_confirmation | needs_account | refused | open, reason,
campaign, terms, envelope, notice}. `reason` on needs_confirmation: envelope_needed | envelope_exhausted |
envelope_new_session | restart; on refused: mep | no_facility | invalid | unbounded | envelope_limit | envelope_ceiling |
closed. `campaign_id=` with confirm_spend=True resumes a paused campaign.
"""
from __future__ import annotations

import asyncio
import json
import os
import re
import shutil
import sqlite3
import subprocess
import time
import uuid
from pathlib import Path
from types import SimpleNamespace

import pytest

from hpc_bridge import row_engine, stewards
from hpc_bridge.facility import remote
from hpc_bridge.models import EndpointStatus, PartitionShape
from hpc_bridge.profile import Profile
from hpc_bridge.server import AppCtx
from tests.fake_sched import FakeSched
from tests.support import node_block
from tests.support.facility_pool import _new_app, _pool_runners, _rows, _sent, facility_world
from tests.support.facility_pool import _opened as mep_opened
from tests.support.facility_pool import _with_rows as mep_with_rows
from tests.support.facility_world import _Meta
from tests.support.node_block import node_jobs  # noqa: F401 - the fixture, by name

_BASH = shutil.which("bash")
pytestmark = [pytest.mark.skipif(_BASH is None, reason="needs bash")]

FIX = Path(__file__).resolve().parent / "pool_fixtures"
EID = "7e0f6c1a-2b3d-4e5f-8a9b-0c1d2e3f4a5b"
OLD_ROWS = "batch-0000000000aa"
# a whole-node partition of 4-core nodes, billing 1 per CPU-hour: one block bills 4 units an hour
WHOLE = PartitionShape(name="main", kind="whole_node", cores=4, memory_gb=16.0, billing={"cpu": 1.0})
# Perlmutter's `preempt`, in small: a 2-hour minimum charge per job
PREEMPT = PartitionShape(name="preempt", kind="whole_node", cores=4, memory_gb=16.0, billing={"cpu": 1.0},
                         min_charge_h=2.0)
POOL = {"max_blocks": 2, "walltime": "01:00:00", "task_walltime_s": 300, "partition": "main", "whole_node": True,
        "workers_per_node": 4}


# ---- the world: a personal route, its login node a bash with a fake Slurm --------------------------------------------------

def _world(tmp: Path, *, partitions=(WHOLE, PREEMPT), scheduler="slurm", facility=None,
           before=None) -> SimpleNamespace:
    """A server on a personal route of `fakehpc`, signed in to the exchange. `before`: the world of the server that ran
    here before it, whose scheduler, clock and exchange go on."""
    sched = FakeSched(tmp / "sched", scheduler=scheduler, user="u") if before is None else before.sched
    fac = facility
    if fac is None:
        prof = remote.MachineProfile(name="fakehpc", endpoint_name="hpc-bridge-fakehpc", env_setup="true",
                                     interface="eth0", partition=partitions[0].name if partitions else "main",
                                     account="", worker_init="true", scheduler=scheduler,
                                     partitions=tuple(partitions))
        meta = _Meta(remote.SlurmFacility(prof, cli=None).config_template(Profile())[0])
        fac = remote.SlurmFacility(prof, cli=None, client_factory=lambda: meta)
    app = AppCtx(facility=fac, profile=Profile())
    app.state.endpoint_id = EID
    app.machine = "fakehpc"
    app.scratch_root = str(tmp / "scratch")
    app.batch_autoloop = False
    w = node_block.equip(app, tmp, sched, **({} if before is None else
                                             {"clock": before.clock, "exchange": before.exchange}))
    stewards.local(app).token = ("xchg-value-for-tests", time.time() + 48 * 3600)
    w.fac, w.compute, w.again = fac, [], lambda: _world(tmp, facility=fac, before=w)
    return w


@pytest.fixture
def world(tmp_path):
    return _world(tmp_path)


@pytest.fixture
def mep(tmp_path):
    return facility_world(tmp_path)


async def _open(app, pool=None, *, envelope=None, confirm_spend=False, **kw):
    from hpc_bridge import server

    return await server._open_campaign(app, pool=dict(POOL if pool is None else pool),
                                       envelope=dict(envelope or {"deadline_hours": 24}),
                                       confirm_spend=confirm_spend, **kw)


async def _opened(app, pool=None, **kw):
    """A campaign as an agent opens it: the call asks; the user's yes is the same call with confirm_spend=True (an
    envelope with room for a few pools, unless the test names one)."""
    kw.setdefault("envelope", {"deadline_hours": 24, "cap": 1000})
    ask = await _open(app, pool, **kw)
    if ask.phase == "needs_confirmation":
        out = await _open(app, pool, confirm_spend=True, **kw)
    else:
        out = ask
    assert out.phase == "open" and out.campaign is not None, out
    return out


async def _with_rows(w, n=10):
    c = (await _opened(w.app)).campaign
    return c, await _rows(w.app, c.campaign_id, n)


async def _blocks_asked(w, n=1) -> list[str]:
    """The jobs of the campaigns' blocks once the scheduler has `n` of them (a pool submits them behind the call)."""
    from hpc_bridge import work_queue

    for _ in range(200):
        jobs = [jid for jid, job in w.sched.jobs().items() if job["state"] in ("PENDING", "RUNNING")]
        if len(jobs) >= n:
            return jobs
        for c in w.app.ledger.campaigns():
            await work_queue.tick(w.app, c["id"])
        await asyncio.sleep(0.02)
    raise AssertionError(w.sched.jobs())


# ---- 1. the state machine (pure) ---------------------------------------------------------------------------------

@pytest.mark.parametrize("state,event,at_deadline,want", [
    ("open", "admit", "drain", "open"),
    ("open", "drain", "drain", "paused"),
    ("open", "restart", "drain", "paused"),
    ("open", "new_session", "drain", "paused"),
    ("open", "exhausted", "drain", "paused"),
    ("open", "deadline", "drain", "paused"),
    ("open", "deadline", "abort", "aborting"),
    ("open", "abort", "drain", "aborting"),
    ("paused", "resume", "drain", "open"),
    ("paused", "drain", "drain", "paused"),
    ("paused", "abort", "drain", "aborting"),
    ("paused", "deadline", "abort", "aborting"),
    ("aborting", "drain", "drain", "aborting"),
    ("aborting", "abort", "drain", "aborting"),
    ("aborting", "settled", "drain", "closed"),
    ("closed", "drain", "drain", "closed"),
    ("closed", "abort", "drain", "closed"),
])
def test_the_pool_state_machine(state, event, at_deadline, want):
    from hpc_bridge import work_queue

    assert set(work_queue.CAMPAIGN_STATES) == {"open", "paused", "aborting", "closed"}
    assert work_queue.campaign_step(state, event, at_deadline=at_deadline) == want


@pytest.mark.parametrize("state,event", [("closed", "resume"), ("closed", "admit"), ("aborting", "resume"),
                                         ("paused", "admit"), ("aborting", "admit"), ("open", "settled")])
def test_what_the_state_machine_never_does(state, event):
    """Nothing admits while a campaign is not open; nothing brings back an aborting or closed one; only a stop that has
    its evidence settles — an open pool is never `closed` by a read."""
    from hpc_bridge import work_queue

    with pytest.raises(work_queue.PoolStateError):
        work_queue.campaign_step(state, event)


def test_a_paused_campaign_past_its_deadline_never_resumes():
    from hpc_bridge import work_queue

    with pytest.raises(work_queue.PoolStateError):
        work_queue.campaign_step("paused", "resume", past_deadline=True)


# ---- 2. the window and chunking (pure) ---------------------------------------------------------------------------------

def test_the_window_is_the_pools_capacity_an_unknown_worker_count_counting_one_per_block():
    from hpc_bridge import pool_terms

    assert pool_terms.window(2, 4) == 2                 # nothing measured yet: one per block
    assert pool_terms.window(2, 4, measured=4) == 8     # max_blocks × nodes × workers
    assert pool_terms.window(2, 4, measured=3) == 6     # parsl capped the workers at the cores it saw: the measure wins
    assert pool_terms.window(2, 4, measured=9) == 8     # never above what the config allows
    assert pool_terms.window(3, None, measured=None) == 3
    assert pool_terms.window(1, 4, nodes_per_block=2, measured=4) == 8


def test_chunks_start_at_one_row_then_follow_the_measured_rows():
    from hpc_bridge import work_queue

    assert work_queue.next_chunk([], window=4, backlog=1000) == 1                       # nothing measured: one row a task
    assert work_queue.next_chunk([5.0], window=4, backlog=1000) == 1                    # one row is no measure of the batch
    assert work_queue.next_chunk([5.0] * 4, window=4, backlog=1000) == 12               # ⌈60 s ÷ 5 s⌉
    assert work_queue.next_chunk([90.0] * 4, window=4, backlog=1000) == 1               # long rows go one at a time
    assert work_queue.next_chunk([1.0, 1.0, 1.0, 100.0], window=4, backlog=1000) == 60  # the median, not one slow row
    assert work_queue.next_chunk([0.01] * 8, window=4, backlog=10**6) == work_queue.CHUNK_MAX
    assert work_queue.CHUNK_TARGET_S == 60.0 and 1 < work_queue.CHUNK_MAX <= 256


def test_a_chunk_never_starves_the_rest_of_the_window():
    """Every slot gets work: a chunk is at most the backlog's share of the window."""
    from hpc_bridge import work_queue

    assert work_queue.next_chunk([1.0] * 4, window=4, backlog=40) == 10
    assert work_queue.next_chunk([1.0] * 4, window=8, backlog=3) == 1


def test_drain_period_leaves_every_task_its_whole_bound_before_the_walltime():
    """parsl's manager stops taking tasks `drain_period` seconds after it starts (a block's job starts a little before
    its manager): what is left of the block then is at least a task's whole bound — its rows' span plus one more row's
    task_walltime_s — plus a margin."""
    from hpc_bridge import pool_backend, pool_terms

    bound = row_engine.chunk_bound_s(300)
    assert bound >= 300 + row_engine.CHUNK_SPAN_S
    d = pool_terms.drain_period_s(3600, 300)
    assert isinstance(d, int) and d == int(3600 - bound - pool_terms.POOL_MARGIN_S)
    assert 3600 - d >= 300 + row_engine.CHUNK_SPAN_S + row_engine.MARGIN_S
    with pytest.raises(pool_backend.PoolRefusal, match="walltime"):
        pool_terms.drain_period_s(600, 500)                      # a block of 10 min cannot carry a 500 s row and its margin


def test_the_worst_case_never_understates():
    """Blocks back to back to the deadline, each charged at least the queue's minimum, plus one started just before it
    (the handoff's rule, §3; a server's deadline is soft under stdio and PBS has no --deadline). Each block may bill 3
    min past its end (the charge allowance, 2026-12-20): a block that idles out after 120 s bills up to 300 s, so the
    horizon bills at most 2.5× its hours, and the last block its walltime and 3 min."""
    from hpc_bridge import pool_terms

    day = 24 * 3600
    assert pool_terms.worst_case(max_blocks=2, rate=4.0, walltime_s=3600, idle_s=120, min_charge_h=None,
                           horizon_s=day) == pytest.approx(2 * 4 * (24 * 2.5 + 1.05))
    # a 2 h minimum charge on 1 h blocks: each block bills 2 h for 1 h of the horizon
    assert pool_terms.worst_case(max_blocks=2, rate=4.0, walltime_s=3600, idle_s=7200, min_charge_h=2.0,
                           horizon_s=day) == pytest.approx(2 * 4 * (24 * 2 + 2))
    # an idle release shorter than the minimum charge pays it again on every new block (the last: its 2 h walltime and
    # 3 min, over the minimum)
    assert pool_terms.worst_case(max_blocks=1, rate=4.0, walltime_s=7200, idle_s=600, min_charge_h=2.0,
                           horizon_s=day) == pytest.approx(1 * 4 * (24 * (2 / (600 / 3600)) + 2.05))


# ---- 4. opening: the terms first, nothing started, the envelope reserved --------------------------------------------------

async def test_the_first_call_states_the_terms_and_records_and_starts_nothing(world):
    from hpc_bridge import server

    out = await _open(world.app)
    assert out.phase == "needs_confirmation" and out.reason == "envelope_needed", out
    t = out.terms
    assert t is not None and (t.init_blocks, t.min_blocks, t.max_blocks, t.nodes_per_block) == (0, 0, 2, 1), t
    # 2 blocks × 4/h × (24 h × 2.5 + 1.05 h): a block may idle out after 120 s and bill 3 min more
    assert t.worst_case == pytest.approx(488.4, abs=0.05) and t.unit and t.rate == pytest.approx(4.0), t
    assert t.deadline and "binds what hpc-bridge starts" in t.binds and t.site_backstop == "none", t
    assert out.envelope is not None and out.envelope.state == "proposed" and out.envelope.cap >= t.worst_case - 0.05
    assert out.campaign is None
    listing = await server._status(world.app)
    assert not [e for e in listing.entries if e.id.startswith("camp-")] and not listing.entries
    assert not world.sched.jobs() and not world.app.ledger.campaigns()


async def test_the_yes_opens_the_campaign_with_no_block_and_reserves_its_worst_case(world):
    """`campaign_no_block_before_admission`: init_blocks 0 — the yes opens the envelope and records the campaign; no
    canary, no task, no block until a row is admitted. (Review round 1: the yes follows the ask — a yes with no
    proposal before it asks, phase 2a's rule.)"""
    from hpc_bridge import server

    assert (await _open(world.app)).phase == "needs_confirmation"
    out = await _open(world.app, confirm_spend=True)
    assert out.phase == "open", out
    c = out.campaign
    assert c.state == "open" and c.window == 2 and c.chunk == 1, c
    assert out.envelope.state == "open" and out.envelope.committed + out.envelope.spent >= out.terms.worst_case - 0.05
    assert re.fullmatch(r"camp-[0-9a-f]{12}", c.campaign_id) and not world.sched.jobs()
    st = await server._status(world.app, c.campaign_id)
    assert st.kind == "campaign" and st.phase == "open" and st.campaign.campaign_id == c.campaign_id, st
    assert st.envelope is not None and st.envelope.envelope_id == c.envelope_id


async def test_a_queue_minimum_charge_is_the_least_a_block_lives_and_is_counted(tmp_path):
    w = _world(tmp_path)
    out = await _open(w.app, {**POOL, "partition": "preempt", "walltime": "02:00:00"})
    assert out.phase == "needs_confirmation", out
    assert (out.terms.max_idletime_s, out.terms.min_life_s, out.terms.min_charge_h) == pytest.approx((120, 7200, 2))
    # review round 1: each slot's blocks drain at 6705 s (walltime 7200 − 375 − 120) and restart, each billed the 2 h
    # minimum: 13 of them start in a day (the last straddles the deadline), not 24 h + one block. The bound (the
    # 2026-12 merge's one formula): the day × 2 h ÷ 6705 s, plus the straddling block's 2 h and the 3 min a facility
    # may bill past it — a slot, at 4 an hour
    assert out.terms.worst_case >= 2 * 4 * 13 * 2, out.terms
    assert out.terms.worst_case == pytest.approx(2 * 4 * (24 * 2 / (6705 / 3600) + 2.05), abs=0.05), out.terms


@pytest.mark.parametrize("partition,walltime", [("main", "01:00:00"), ("preempt", "01:00:00"), ("preempt", "03:00:00")])
async def test_the_terms_never_understate_a_pool(tmp_path, partition, walltime):
    """Stage B, the checkpoint's own check: a pool's worst case is at least max_blocks × nodes × rate × (the horizon to
    the deadline + one walltime) — and, on a queue with a minimum charge, at least max_blocks × nodes × rate × (the
    horizon + the minimum charge). The rate is the partition's own (4 cores × 1 per CPU-hour), not the terms'."""
    w = _world(tmp_path)
    out = await _open(w.app, {**POOL, "partition": partition, "walltime": walltime})
    assert out.phase == "needs_confirmation", out
    t = out.terms
    shape = WHOLE if partition == "main" else PREEMPT
    rate = shape.cores * shape.billing["cpu"]
    horizon_h = 24.0 - 1 / 60                       # the envelope's 24 h, less a minute of the test's own time
    wall_h = int(walltime[:2]) + int(walltime[3:5]) / 60
    nodes = t.nodes_per_block
    assert t.worst_case >= POOL["max_blocks"] * nodes * rate * (horizon_h + wall_h), t
    if shape.min_charge_h:
        assert t.worst_case >= POOL["max_blocks"] * nodes * rate * (horizon_h + shape.min_charge_h), t
        assert t.min_life_s >= shape.min_charge_h * 3600                # never re-paid on each new block


async def test_a_second_campaign_inside_this_sessions_envelope_is_admitted_or_asked_by_what_is_left(world):
    """Inside an open envelope of this session a campaign that fits is opened on its first call (the envelope is the
    approval, as for a job); one that does not fit asks (envelope_exhausted) and records nothing. Of 800: the first
    pool holds 488.4 (2 blocks × 4/h × (24 h × 2.5 + 1.05 h): a block may idle out after 120 s and bill 3 min more), a
    1-block 30-min pool 242.2, and a second 2-block pool 488.4 no longer fits."""
    first = await _opened(world.app, envelope={"deadline_hours": 24, "cap": 800})
    small = await _open(world.app, {**POOL, "max_blocks": 1, "walltime": "00:30:00"})
    assert small.phase == "open" and small.campaign.envelope_id == first.campaign.envelope_id, small
    big = await _open(world.app, {**POOL, "max_blocks": 2})
    assert big.phase == "needs_confirmation" and big.reason == "envelope_exhausted" and big.campaign is None, big
    assert "do not split" in (big.notice or "").lower() or "ask the user" in (big.notice or "").lower()


async def test_max_concurrent_blocks_bounds_the_sum_of_the_pools(world):
    a = await _opened(world.app, envelope={"deadline_hours": 24, "cap": 1000, "max_concurrent_blocks": 3})
    assert a.envelope.envelope_id
    out = await _open(world.app, {**POOL, "max_blocks": 2})
    assert out.phase in ("needs_confirmation", "refused") and out.reason == "envelope_limit", out
    assert "max_concurrent_blocks" in (out.notice or "")


# ---- 5. refusals by name -----------------------------------------------------------------------------------------------

async def test_a_facility_endpoint_is_refused_here(tmp_path):
    """Drain-only campaigns on a facility multi-user endpoint are phase 3b's: refused by name, nothing recorded."""
    from tests.fakes import FakeFacility

    f = FakeFacility()
    f.supported_shapes = ("compute",)
    w = _world(tmp_path, facility=f)
    out = await _open(w.app, confirm_spend=True)
    assert out.phase == "refused" and out.reason == "mep", out
    assert "facility" in (out.notice or "").lower() and not w.sched.jobs()


async def test_no_facility_bound(tmp_path):
    from tests.fakes import FakeFacility

    f = FakeFacility()
    f.implicit = True
    out = await _open(_world(tmp_path, facility=f).app)
    assert out.phase == "refused" and out.reason == "no_facility", out


@pytest.mark.parametrize("over,word", [
    ({"nodes": 2}, "nodes"),                               # one-node blocks only (multi-node pools are not built)
    ({"max_blocks": 0}, "max_blocks"),
    ({"max_blocks": None}, "max_blocks"),
    ({"walltime": None}, "walltime"),
    ({"walltime": "1h"}, "walltime"),
    ({"task_walltime_s": None}, "task_walltime_s"),
    ({"task_walltime_s": 3500}, "task_walltime_s"),        # no room before the walltime for a whole task
    ({"workers_per_node": 0}, "workers_per_node"),
    ({"partition": "main; rm -rf ~"}, "partition"),
    ({"max_idletime": 5}, "max_idletime"),
    ({"hpcb_pool": 7}, "hpcb_pool"),                       # the pool's number is the server's, never the caller's
    ({"min_blocks": 1}, "min_blocks"),                     # a pool holds no block: hpc-bridge's template fixes 0
])
async def test_a_pool_that_cannot_be_bounded_or_is_not_data_is_refused_by_name(world, over, word):
    pool = {k: v for k, v in {**POOL, **over}.items() if v is not None}
    out = await _open(world.app, pool, confirm_spend=True)
    assert out.phase == "refused" and out.reason == "invalid", out
    assert word in (out.notice or ""), out.notice
    assert not world.sched.jobs() and out.campaign is None


async def test_a_rate_that_cannot_be_read_is_unbounded(tmp_path):
    w = _world(tmp_path, partitions=())
    out = await _open(w.app, {**POOL, "whole_node": None})
    assert out.phase == "refused" and out.reason == "unbounded", out


# ---- 6. admission: the pool's own runner, its window, its chunks -----------------------------------------------------------

async def test_rows_go_to_the_pool_within_its_window_and_never_to_the_sessions_block(mep):
    out = await mep_opened(mep.app)
    c = out.campaign
    b = await _rows(mep.app, c.campaign_id, 40)
    assert b.batch_id and b.phase in ("admitting", "waiting") and b.capacity == 2 and b.chunk == 1, b
    pools = _pool_runners(mep, c.token)
    assert len(pools) == 1 and len(pools[0].commands) == 2, [len(r.commands) for r in pools]
    assert "compute" not in mep.app.shapes or not mep.app.shapes["compute"].spend_confirmed
    assert all(r in pools for r in mep.compute if r.commands)          # nothing went to another config


async def test_the_window_grows_to_the_workers_a_block_reports(mep):
    from hpc_bridge import server

    out = await mep_opened(mep.app)
    c = out.campaign
    b = await _rows(mep.app, c.campaign_id, 40)
    runner = _pool_runners(mep, c.token)[0]
    assert runner.run_queued(mep, workers=4) == 2
    st = await server._status(mep.app, b.batch_id)
    assert st.capacity == 8, st
    out_now = sum(1 for f in runner.futures if not f.done())
    assert 2 < out_now <= 8, out_now


async def test_two_batches_share_the_campaigns_window(mep):
    out = await mep_opened(mep.app)
    c = out.campaign
    await _rows(mep.app, c.campaign_id, 10)
    await _rows(mep.app, c.campaign_id, 10, command="echo again {x}")
    runner = _pool_runners(mep, c.token)[0]
    assert sum(1 for f in runner.futures if not f.done()) <= 2


async def test_a_row_longer_than_the_pool_allows_and_a_size_of_its_own_are_refused(world):
    out = await _opened(world.app)
    cid = out.campaign.campaign_id
    long = await _rows(world.app, cid, 3, walltime=600.0)
    assert long.phase == "refused" and "task_walltime_s" in (long.notice or "") and "300" in long.notice, long
    sized = await _rows(world.app, cid, 3, cores=2)
    assert sized.phase == "refused" and "campaign" in (sized.notice or ""), sized
    assert not world.app.ledger.batches() and not world.sched.jobs()


async def test_an_unknown_campaign_is_refused(world):
    b = await _rows(world.app, "camp-000000000000", 3)
    assert b.phase == "refused" and "camp-000000000000" in (b.notice or ""), b


@pytest.mark.slow
def test_a_chunk_starts_no_row_past_its_span_and_says_which_rows_it_never_started(tmp_path):
    """The wrapper of a chunk runs its rows in order, each under its own task_walltime_s, and starts the next only
    while the task is younger than its span: rows it never started are named, never run (safe to send again even for a
    batch that is not idempotent)."""

    def chunk(where: Path, command: str, span_s: float, n: int):
        rows = [(i, 1, {"x": i}) for i in range(n)]
        script = row_engine.chunk_script(command, rows, results_dir=str(where / "res"), batch_id="batch-0123456789ab",
                                   task_walltime_s=30, span_s=span_s)
        where.mkdir()
        env = {"PATH": os.environ["PATH"], "HOME": str(where), "TMPDIR": str(where), "SLURM_JOB_ID": "101",
               "SLURM_JOB_END_TIME": str(int(time.time()) + 900)}
        p = subprocess.run([_BASH, "-c", script], capture_output=True, text=True, env=env, timeout=150)
        got = row_engine.parse_chunk(p.stdout)
        return got, [r.index for r in got.reports], (p.stdout[-400:], p.stderr[-400:])

    # While the task is younger than its span, the next row starts, in order: three quick rows inside a 120 s span (a
    # ceiling, never the rows' pace).
    got, ran, said = chunk(tmp_path / "young", "echo row {x}", 120, 3)
    assert ran == [0, 1, 2] and not got.unstarted and all(r.rc == 0 for r in got.reports), (ran, said)
    # Past it, none, the span counted from the TASK's start: rows of 1 s each against 2.5 s. How many start depends on
    # how fast a loaded machine runs them (one row alone ran at a load of 70, 2026-12-08), but never a 4th: by then
    # three rows of at least 1 s have run, and the task is at least 3 s old by its whole-second clock. A span counted
    # per row instead would start all six.
    got, ran, said = chunk(tmp_path / "old", "sleep 1; echo row {x}", 2.5, 6)
    assert ran in ([0], [0, 1], [0, 1, 2]), (ran, said)
    assert got.unstarted == list(range(len(ran), 6))
    assert all(r.rc == 0 for r in got.reports)
    for i in got.unstarted:   # never claimed: no attempt directory
        assert not list((tmp_path / "old" / "res").glob(f"**/tasks/{i}/attempt-*"))


# ---- 7. the stop scoped to the campaign ------------------------------------------------------------------------------------

async def test_abort_drops_the_backlog_retires_the_config_and_is_draining_while_a_pool_job_is_listed(world):
    """`campaign_abort_with_backlog`: the backlog becomes cancelled, the config is retired before anything else (no
    later admission can revive the pool), and `down` waits for the scheduler to list nothing of the pool."""
    from hpc_bridge import server

    c, _b = await _with_rows(world, 10)
    job, = await _blocks_asked(world)
    world.sched.set(job, state="RUNNING", reason="None")
    world.sched.knob(cancel_lag=50)                        # the block stays COMPLETING for a while
    res = await server._cancel(world.app, c.campaign_id, "abort")
    assert res.status == "draining" and res.backlog_dropped == 10, res
    assert any(bl.job_id == job for bl in res.blocks_left), res
    assert world.app.ledger.retired(EID, world.app.ledger.campaign(c.campaign_id)["uec_hash"])
    again = await _rows(world.app, c.campaign_id, 3)
    assert again.phase == "refused" and again.reason in ("closed", "aborting"), again
    assert list(world.sched.jobs()) == [job]               # nothing asked for after the abort
    st = await server._status(world.app, c.campaign_id)
    assert st.phase == "draining" and st.campaign.state == "aborting", st


@pytest.mark.usefixtures("node_jobs")
async def test_a_campaigns_abort_leaves_another_campaign_and_the_session_block_running(world):
    from hpc_bridge import server

    up = await node_block.up(world, partition="main")
    a, _ = await _with_rows(world, 4)
    bout = await _opened(world.app, {**POOL, "max_blocks": 1})
    await _blocks_asked(world, 2)
    await server._cancel(world.app, a.campaign_id, "abort")
    st = await server._status(world.app, bout.campaign.campaign_id)
    assert st.phase == "open" and st.campaign.state == "open", st
    states = {jid: j["state"] for jid, j in world.sched.jobs().items()}
    assert states.pop(up.block_job_id) == "RUNNING" and set(states.values()) == {"CANCELLED"}, states
    more = await _rows(world.app, bout.campaign.campaign_id, 2)
    assert more.phase in ("admitting", "waiting"), more


async def test_drain_admits_nothing_more_and_keeps_what_is_in_flight(mep):
    from hpc_bridge import server

    c, b = await mep_with_rows(mep, 10)
    res = await server._cancel(mep.app, c.campaign_id, "drain")
    assert res.status == "draining" and res.in_flight == 2 and res.backlog_dropped == 0, res
    runner = _pool_runners(mep, c.token)[0]
    assert runner.run_queued(mep) == 2
    await server._status(mep.app, b.batch_id)
    assert len(runner.commands) == 2                       # the freed slots were not refilled
    st = await server._status(mep.app, c.campaign_id)
    assert st.campaign.state == "paused" and st.reason == "drain", st


async def test_a_stop_with_an_open_campaign_asks_first_and_changes_nothing(world):
    from hpc_bridge import server

    c, _b = await _with_rows(world, 4)
    st = await server._stop_endpoint(world.app)
    assert st.status == "needs_confirmation" and c.campaign_id in (st.notice or ""), st
    assert world.sched.calls("scancel") == []
    assert (await server._status(world.app, c.campaign_id)).campaign.state == "open"


@pytest.mark.slow
async def test_a_stop_that_cancels_the_campaigns_aborts_each(world):
    from hpc_bridge import server

    c, _b = await _with_rows(world, 4)
    st = await server._stop_endpoint(world.app, campaigns="cancel")
    assert st.status in ("down", "draining"), st
    assert (await server._status(world.app, c.campaign_id)).campaign.state in ("aborting", "closed")


# ---- 8. restarts and sessions ----------------------------------------------------------------------------------------------

async def test_a_new_server_reads_the_campaign_and_admits_nothing_until_the_user_says_yes_again(mep):
    from hpc_bridge import server

    c, b = await mep_with_rows(mep, 10)
    sent = _sent(mep)
    w2 = _new_app(mep)
    st = await server._status(w2.app, c.campaign_id)
    assert st.phase == "needs_confirmation" and st.reason in ("restart", "new_session"), st
    again = await _rows(w2.app, c.campaign_id, 3)
    assert again.phase == "needs_confirmation" and _sent(mep) == sent, again
    await server._status(w2.app, b.batch_id)
    assert _sent(mep) == sent                            # a plain status never resumes spend
    yes = await server._open_campaign(w2.app, campaign_id=c.campaign_id, confirm_spend=True)
    assert yes.phase == "open" and yes.campaign.token == c.token, yes   # the same pool, the same user endpoint


async def _earlier_campaign(w, state: str) -> tuple[SimpleNamespace, str]:
    """The next server, and a campaign in its ledger as an hpc-bridge before node jobs left it on a personal endpoint:
    its blocks asked for by Globus Compute with a block request of their own, no kind of pool named, one row out and
    one in the backlog (a closed one's both done)."""
    cid = (await _opened(w.app)).campaign.campaign_id
    led = w.app.ledger
    camp = led.campaign(cid)
    led.update_campaign(cid, uec=json.dumps({"hpcb_block": 4711, "max_blocks": 2, "partition": "main"}),
                        uec_hash="an-earlier-config", backend=None, untied=0, blocks_seen='["7001"]')
    led.add_batch(OLD_ROWS, command="echo {x}", rows=[{"x": 0}, {"x": 1}], task_walltime_s=300, capacity=4,
                  results_dir=str(w.tmp / "scratch"), idempotent=False, endpoint_id=EID, facility=camp["facility"],
                  session_id=camp["session"], uec_hash="an-earlier-config", campaign_id=cid, owner=w.app.batch_owner)
    done = state == "closed"
    with led._tx() as con:
        con.execute("update task set state = ?, attempt = 1, chunk = 'chunk-0000000000aa', task_id = ?, admitted_at = ? "
                    "where idx = 0", ("done" if done else "in_flight", str(uuid.uuid4()), time.time() - 60))
        if done:
            con.execute("update task set state = 'done' where idx = 1")
            con.execute("update batch set state = 'done'")
    led.update_campaign(cid, state=state, pause_reason="drain" if state == "paused" else None)
    return node_block.later(w, w.again().app), cid


@pytest.mark.parametrize("state", ["open", "paused", "aborting", "closed"])
async def test_a_campaign_of_an_earlier_hpc_bridge_is_read_and_left_alone(world, state):
    """Its blocks are of a kind that this version neither starts, reads nor ends. The record is readable in every state;
    every call that would send, resume or end it is refused, and nothing is changed; a stop and a teardown name it with
    no question; and past its deadline it closes with its last row out."""
    from hpc_bridge import server

    w, cid = await _earlier_campaign(world, state)
    app, led, known = w.app, w.app.ledger, "opened by an earlier hpc-bridge"
    st = await server._status(app, cid)
    kept = "paused" if state == "open" else state   # its server is gone
    assert (st.kind, st.campaign.state, st.tasks) == ("campaign", kept, 2) and st.counts.in_flight == (kept != "closed")
    assert (known in st.notice) is (kept != "closed") and "confirm_spend" not in st.notice, st.notice
    rows = await server._status(app, OLD_ROWS)
    assert rows.tasks == 2 and "confirm_spend" not in rows.notice, rows.notice
    opened, sent = await server._open_campaign(app, campaign_id=cid, confirm_spend=True), await _rows(app, cid, 1)
    assert (opened.phase, sent.phase) == ("refused", "refused"), (opened, sent)
    assert opened.reason == ("elsewhere" if kept == "paused" else "closed") and known in sent.notice, (opened, sent)
    for mode in ("drain", "abort"):
        ended = await server._cancel(app, cid, mode)
        assert ended.status == "refused" and known in ended.notice, ended
    whole = await server._cancel(app, led.campaign(cid)["envelope_id"])
    assert whole.status == ("down" if kept == "closed" else "draining"), whole
    assert led.campaign(cid)["state"] == kept and w.sched.jobs() == {} and w.exchange.calls == []

    async def stop(**_kw):
        return EndpointStatus(status="down", spend_stopped=True)

    async def teardown(_eid, **_kw):
        return {"stopped": True, "deleted": True}

    app.facility.stop, app.facility.teardown = stop, teardown
    for st in (await server._stop_endpoint(app), await server._stop_endpoint(app, campaigns="cancel"),
               await server._teardown_endpoint(app)):
        if kept == "closed":
            assert st.status == "down" and cid not in (st.notice or ""), st
        else:
            assert (st.status, st.spend_stopped) == ("draining", None) and cid in st.notice, st
    if kept != "closed":
        led.update_campaign(cid, deadline=time.time() - 1)
        assert (await server._status(app, cid)).campaign.state == kept   # what is out can still come back
        app.campaigns.clear()
        task = {"status": "failed", "exception": "WorkerLost: its block ended"}
        asked = SimpleNamespace(get_task_batch=lambda ids: {"results": {i: task for i in ids}})
        w.login.task_client = lambda: SimpleNamespace(_compute_web_client=SimpleNamespace(v2=asked))
        await server._status(app, cid)   # reads the answer; the next one finds nothing out
        st = await server._status(app, cid)
        assert st.campaign.state == "closed" and st.counts.in_flight == 0, st
        assert (await server._stop_endpoint(app)).status == "down"


# ---- 9. the ledger, and the tool -------------------------------------------------------------------------------------------

def test_an_earlier_ledger_gains_the_campaign_table_on_open(tmp_path):
    from hpc_bridge.ledger import Ledger

    d = tmp_path / "state"
    d.mkdir()
    con = sqlite3.connect(d / "ledger.sqlite3")
    con.executescript((FIX / "ledger-0.1.27.sql").read_text())
    con.execute("insert into batch (id, created_at, command, task_walltime_s, state) values "
                "('batch-0123456789ab', 1.0, 'echo', 60, 'done')")
    con.commit()
    con.close()
    led = Ledger.open(d)
    try:
        tables = {r[0] for r in led._con.execute("select name from sqlite_master where type='table'")}
        assert "campaign" in tables
        assert "campaign_id" in {r[1] for r in led._con.execute("pragma table_info(batch)")}
        assert "chunk" in {r[1] for r in led._con.execute("pragma table_info(task)")}
        assert led.batch("batch-0123456789ab")["state"] == "done"
        assert led.campaigns() == []
    finally:
        led.close()


def test_open_campaign_is_the_eighteenth_tool_and_says_what_it_binds():
    from hpc_bridge import server

    tools = {t.name: t for t in asyncio.run(server.mcp.list_tools())}
    # swarm phase 3 added assign_node, then report_issue; consolidation Stage 3 took the endpoint handoff's tool away;
    # node_telemetry; wait_for; transfer_file
    assert "open_campaign" in tools and len(tools) == 23, sorted(tools)
    doc = tools["open_campaign"].description or ""
    for word in ("confirm_spend", "init_blocks", "max_blocks", "task_walltime_s", "deadline", "campaign_id"):
        assert word in doc, word
    assert "camp-" in (tools["status"].description or "") and "camp-" in (tools["cancel"].description or "")
    assert "campaign_id" in (tools["run_batch"].description or "")
    assert "campaigns" in (tools["stop_endpoint"].description or "")

