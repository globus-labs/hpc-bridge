"""Batch phase 3b, fix round 1 (the review of 924ec2a; vault `Planned/Batch and swarm execution.md`, "Phase 3b, fix
round 1"). Each test is red on 924ec2a for the reason its docstring names, and green after.

1. A teardown on a facility endpoint answered `down` while a campaign could bill.
2. An envelope's cancel on a facility endpoint said "call again until it says down" (never, there), and its abort left
   the campaign open.
3. The in-block admission check: a 30 s hold re-sent rows to a block too near its end (it never idle-released); an
   unknown end bounced rows forever; a block that bounced rows was named nowhere. The PBS path too.
4. An inline `job_status_kwargs: {max_idletime: N}` was read as no idle release (120 s): the worst case understated.
5. The qdel advice: without handoff's caveat, and in the bound session's scheduler, not the campaign's.
6. The stop's answer named the campaign as it was before the pause, and not its block.
7. Pinning: gpus above the node's GPUs, or on a queue with none, accepted; the terms said the GPUs pinned, not the
   node's.
8. The token-store guard: set at conftest import (collection and session fixtures too); rmdir / utime / relative paths
   audited.
9. Simplicity: "1 node-hours/h"; "draining" for drain_period; one name, "pool token (`hpcb_pool`)"; the facility's
   binds without the SSH-only sentence; an explicit `row_walltime_check`, not a hidden `drain_period_s == 0`.
"""
from __future__ import annotations

import json
import math
import os
import time
from pathlib import Path

import pytest

from tests.test_campaign_phase3b import (
    JOB,
    PPOOL,
    REAL_TEMPLATE,
    _fake,
    _open,
    _opened,
    _polaris,
    _polaris_entry,
    _rows,
    _sent,
    _until_done,
)

DRAIN_LINE = "  drain_period: {{ drain_period | default() }}\n"
IDLE_LINES = "  job_status_kwargs:\n    max_idletime: {{ max_idletime | default(240) }}\n"
POLARIS_NODE = {"name": "debug", "kind": "whole_node", "cores": 32, "memory_gb": 512, "gpus": 4}


def _entry_with(*parts, scheduler="pbs"):
    return _polaris_entry(scheduler, defaults={"partition": "debug", "walltime": "00:15:00", "max_workers_per_node": 4,
                                               "nodes_per_block": 1, "init_blocks": 1, "max_blocks": 1,
                                               "partitions": list(parts)})


async def _with_block_seen(tmp_path, monkeypatch, **kw):
    """A Polaris campaign whose rows ran on a block (its job reported): (app, campaign id)."""
    app = await _polaris(tmp_path, monkeypatch, **kw)
    _ask, out = await _opened(app)
    cid = out.campaign.campaign_id
    b = await _rows(app, cid, n=2)
    done = await _until_done(app, b.batch_id)
    assert done.phase == "done", done
    return app, cid


# ---- 1. teardown on a facility endpoint ----------------------------------------------------------------------------

async def test_a_teardown_on_a_facility_endpoint_drains_its_campaigns_and_names_their_blocks(tmp_path, monkeypatch):
    """Red on 924ec2a: the detach answered `down` ("No block of ours is known to be running there") and left the
    campaign open. Now: the campaign is drained first, the answer is `draining`, and it names the block job the rows
    reported, at the latest until when it bills, and the user's own qdel."""
    from hpc_bridge import ledger_session, server

    app, cid = await _with_block_seen(tmp_path, monkeypatch)
    st = await server._teardown_endpoint(app)
    assert st.status == "draining" and st.spend_stopped is not True, st
    assert ledger_session.ledger_of(app).campaign(cid)["state"] == "paused"
    notice = st.notice or ""
    assert cid in notice and JOB in notice and f"qdel {JOB}" in notice and "at the latest" in notice, notice
    # the detach's own words are about the session's own block, and say so (fix round 2: composed, not patched)
    assert notice.index(JOB) < notice.index("The session's own block: "), notice


# ---- 2. an envelope's cancel on a facility endpoint -------------------------------------------------------------------

@pytest.mark.slow
@pytest.mark.parametrize("mode", ["drain", "abort"])
async def test_an_envelopes_cancel_on_a_facility_endpoint_is_final_and_pauses_the_campaign(tmp_path, monkeypatch,
                                                                                           mode):
    """Red on 924ec2a: "call cancel('env-…') again until it says down" — never, on a facility endpoint — and the abort
    left the campaign open ("nothing was cancelled"). Now `draining` is final: the campaign paused at once, the answer
    naming its block, until when it bills and the reservation held to the deadline; an abort says it cannot be done
    there."""
    from hpc_bridge import ledger_session, server

    app, cid = await _with_block_seen(tmp_path, monkeypatch)
    led = ledger_session.ledger_of(app)
    eid = led.campaign(cid)["envelope_id"]
    for _ in range(2):
        r = await server._cancel(app, eid, mode)
        notice = r.notice or ""
        assert r.status == "draining" and "again" not in notice, r
        assert led.campaign(cid)["state"] == "paused", led.campaign(cid)["state"]
        assert [b.job_id for b in r.blocks_left] == [JOB] and r.blocks_left[0].bill_until, r.blocks_left
        assert "reservation held until" in notice and cid in notice, notice
        if mode == "abort":
            assert "abort cannot be done" in notice, notice


# ---- 3. the in-block admission check (no drain_period) ---------------------------------------------------------------

def _clock(monkeypatch):
    from hpc_bridge import pool_terms, work_queue

    now = [time.time()]
    for clock in (work_queue, pool_terms):   # the queue's own, and what the pools' backends read
        monkeypatch.setattr(clock, "_now", lambda: now[0])
    return now


async def _no_drain(tmp_path, monkeypatch, *, scheduler="slurm", job="5150"):
    app = await _polaris(tmp_path, monkeypatch, template=REAL_TEMPLATE.replace(DRAIN_LINE, ""),
                         entry=_polaris_entry(scheduler), job=job)
    ask, out = await _opened(app)
    assert ask.terms.drain_period_s == 0, ask.terms
    return app, out.campaign.campaign_id


def _ends_in(app, seconds: int) -> None:
    block = app.runners.block
    full = block.env
    block.env = lambda: {**full(), "SLURM_JOB_END_TIME": str(int(time.time()) + seconds)}


@pytest.mark.parametrize("left,again_at", [(50, 51), (100, 95)], ids=["walltime-first", "idle-release-first"])
async def test_a_block_too_near_its_end_gets_nothing_until_it_ends_or_idle_releases(tmp_path, monkeypatch, left,
                                                                                    again_at):
    """Red on 924ec2a: a 30 s hold, shorter than the idle release, so the bounced rows went back to the same block every
    30 s — it never idle-released, and its idle time billed. Now the pool sends nothing until that block ends (the time
    it reported left) or idle-releases (the pool's 60 s plus parsl's strategy margin), whichever is first. A row of
    60 s needs 105 s left (its tail, 15 s, and the 30 s margin)."""
    from hpc_bridge import server

    app = await _polaris(tmp_path, monkeypatch, template=REAL_TEMPLATE.replace(DRAIN_LINE, ""),
                         entry=_polaris_entry("slurm"), job="5150")
    _ask, out = await _opened(app, {**PPOOL, "max_idletime": 60})
    cid = out.campaign.campaign_id
    now = _clock(monkeypatch)
    _ends_in(app, left)
    b = await _rows(app, cid, n=2)
    st = await server._status(app, b.batch_id)
    assert st.counts.backlog == 2, st.counts
    assert st.phase == "waiting" and "too near its end" in st.reason and st.reason in st.notice, st
    sent = _sent(app)
    now[0] += 31
    await server._status(app, b.batch_id)
    assert _sent(app) == sent, "nothing is sent while that block may still take rows"
    now[0] += again_at - 31
    await server._status(app, b.batch_id)
    assert _sent(app) > sent, "sent again once that block ended or idle-released"


@pytest.mark.slow
async def test_an_unknown_end_runs_the_row_and_says_so(tmp_path, monkeypatch):
    """Red on 924ec2a: on PBS with no readable end time (qstat says nothing) every row was bounced, forever. Now the
    row runs, and status says plainly that the block's end is not known (a row may be cut at its walltime)."""
    from hpc_bridge import server

    app, cid = await _no_drain(tmp_path, monkeypatch, scheduler="pbs", job="12.fakepbs")
    b = await _rows(app, cid, n=2)
    done = await _until_done(app, b.batch_id)
    assert done.phase == "done" and done.counts.done == 2, done
    st = await server._status(app, cid)
    assert "12.fakepbs" in (st.notice or "") and "end is not known" in (st.notice or ""), st.notice


async def test_a_block_that_sent_rows_back_is_named_in_status_and_the_drain_on_pbs(tmp_path, monkeypatch):
    """Red on 924ec2a: a block that sent every row back reported nothing — blocks_seen stayed empty and the drain named
    no block. Now its job is seen, status says it was too near its end and when the pool sends again, and the drain
    names it. PBS: the block's end as its first row's wrapper cached it (`$TMPDIR/hpcb-<uid>/end-<job>`, this user's
    own 0700 directory)."""
    import os

    from hpc_bridge import server

    app, cid = await _no_drain(tmp_path, monkeypatch, scheduler="pbs", job="12.fakepbs")
    cache = app.runners.block.home / f"hpcb-{os.getuid()}"
    cache.mkdir(mode=0o700)
    (cache / "end-12.fakepbs").write_text(str(int(time.time()) + 100))
    b = await _rows(app, cid, n=2)
    await server._status(app, b.batch_id)
    st = await server._status(app, cid)
    assert st.campaign.blocks_seen == ["12.fakepbs"], st.campaign
    assert "too near its end" in (st.notice or ""), st.notice
    d = await server._cancel(app, cid, "drain")
    assert [x.job_id for x in d.blocks_left] == ["12.fakepbs"], d.blocks_left


# ---- 4. the idle release, inline -------------------------------------------------------------------------------------

def _worst_floor(*, slots: int, rate: float, horizon_s: float, life_s: float, min_charge_h: float) -> float:
    """An honest bound is at least this schedule's bill: each slot runs blocks back to back, each living `life_s` (it
    idle-releases, or drains, that soon), each charged the queue's minimum — computed here, not by pool_terms.worst_case."""
    blocks = math.ceil(horizon_s / life_s)
    return slots * rate * blocks * max(min_charge_h, life_s / 3600)


async def test_an_inline_idle_release_is_read_and_the_bound_counts_it(tmp_path, monkeypatch):
    """Red on 924ec2a: `job_status_kwargs: {max_idletime: 30, …}` (inline) read as no idle release, so 120 s, and the
    worst case on a 1 h minimum-charge queue counted 4× too few blocks. Now it is read (30 s) and the bound covers a
    block every 30 s."""
    tmpl = REAL_TEMPLATE.replace(IDLE_LINES, "  job_status_kwargs: {max_idletime: 30, strategy_period: 5}\n")
    part = {**POLARIS_NODE, "billing": {"node": 1.0}, "min_charge_h": 1.0}
    app = await _polaris(tmp_path, monkeypatch, template=tmpl, entry=_entry_with(part))
    ask = await _open(app)
    t = ask.terms
    assert ask.phase == "needs_confirmation" and t.max_idletime_s == 30, (ask.phase, t and t.max_idletime_s)
    floor = _worst_floor(slots=2, rate=t.rate, horizon_s=4 * 3600, life_s=30, min_charge_h=1.0)
    assert t.worst_case >= floor - 1e-6, (t.worst_case, floor)


# ---- 5. the qdel advice ---------------------------------------------------------------------------------------------

async def test_the_qdel_advice_carries_its_caveat_and_the_campaigns_own_scheduler(tmp_path, monkeypatch):
    """Red on 924ec2a: "`qdel <job>` on the facility ends it now", unconditionally, in whatever scheduler the bound
    session has. Now: only once nothing is queued or running (a cancel while work is queued gets a replacement block),
    a block still pending cannot be named here, and the campaign's own scheduler's command."""
    from hpc_bridge import governance, sched_channel, sched_jobs, server

    app, cid = await _with_block_seen(tmp_path, monkeypatch)
    for mod in (sched_channel, governance, sched_jobs):   # (what the one jobs module's binding reached, Stage 6)
        monkeypatch.setattr(mod, "scheduler_of", lambda _app: "slurm")   # the session bound elsewhere since
    r = await server._cancel(app, cid, "drain")
    how = r.blocks_left[0].how_to_end
    assert f"qdel {JOB}" in how and "scancel" not in how, how
    assert "once nothing" in how and "queued" in how and "replacement" in how, how
    assert "pending" in (r.notice or ""), r.notice


# ---- 6. the stop's answer -------------------------------------------------------------------------------------------

async def test_the_stop_names_the_campaign_as_paused_and_its_block(tmp_path, monkeypatch):
    """Red on 924ec2a: the stop named the campaign "(open, …)" — read before the pause — and no block."""
    from hpc_bridge import server

    app, cid = await _with_block_seen(tmp_path, monkeypatch)
    st = await server._stop_endpoint(app)
    notice = st.notice or ""
    assert st.status == "draining" and f"{cid} (paused" in notice, notice
    assert f"qdel {JOB}" in notice and "at the latest" in notice, notice


# ---- 7. pinning against the node's GPUs ---------------------------------------------------------------------------------

async def test_gpus_above_the_nodes_or_on_a_queue_without_any_are_refused_by_name(tmp_path, monkeypatch):
    """Red on 924ec2a: gpus=8 on Polaris (4 A100s a node) was accepted (8 workers, 8 accelerators)."""
    app = await _polaris(tmp_path, monkeypatch, entry=_entry_with(POLARIS_NODE, {**POLARIS_NODE, "name": "cpu",
                                                                                   "gpus": 0}))
    over = await _open(app, {**PPOOL, "gpus": 8}, confirm_spend=True)
    assert over.phase == "refused" and over.reason == "invalid", over
    assert "gpus" in (over.notice or "") and "4" in (over.notice or ""), over.notice
    none = await _open(app, {**PPOOL, "gpus": 2, "partition": "cpu"}, confirm_spend=True)
    assert none.phase == "refused" and none.reason == "invalid" and "no GPUs" in (none.notice or ""), none


async def test_gpus_below_a_whole_nodes_say_the_nodes_real_gpus(tmp_path, monkeypatch):
    """Red on 924ec2a: the terms said gpus_per_node 2 for a whole 4-GPU node. Now the node's 4, and how many are
    pinned (the whole node bills)."""
    app = await _polaris(tmp_path, monkeypatch, entry=_entry_with(POLARIS_NODE))
    ask = await _open(app, {**PPOOL, "gpus": 2})
    t = ask.terms
    assert t.gpus_per_node == 4 and t.workers_per_node == 2, t
    assert "2 of the node's 4 GPUs" in t.basis, t.basis


async def test_an_unknown_gpu_count_is_accepted_and_said(tmp_path, monkeypatch):
    app = await _polaris(tmp_path, monkeypatch)    # an entry with no partitions: the node's GPUs not known
    ask = await _open(app, {**PPOOL, "gpus": 4})
    assert ask.phase == "needs_confirmation", ask
    assert "GPU count is not known" in ask.terms.basis, ask.terms.basis


def test_the_polaris_entry_says_its_nodes_have_four_gpus():
    """The registry's Polaris seed now states its queues' nodes (32 cores, 512 GB, 4 A100s; whole nodes), so the
    check above knows Polaris's 4."""
    import yaml

    from hpc_bridge.catalog.entry import CatalogEntry

    seed = Path(__file__).resolve().parents[1] / "src" / "hpc_bridge" / "catalog" / "seed" / "alcf-polaris.yaml"
    entry = CatalogEntry.model_validate(yaml.safe_load(seed.read_text())[0])
    debug = next(p for p in entry.defaults.partitions if p.name == "debug")
    assert debug.gpus == 4 and debug.kind == "whole_node" and debug.cores == 32, debug


# ---- 8. the token-store guard ------------------------------------------------------------------------------------------

_SEEN_AT_SESSION: dict[str, str | None] = {}


@pytest.fixture(scope="session")
def _env_at_session_start():
    """Read before any function-scoped fixture runs: what collection and session fixtures see."""
    _SEEN_AT_SESSION.update({k: os.environ.get(k) for k in ("GLOBUS_COMPUTE_USER_DIR", "HPC_BRIDGE_USER_DIR")})
    return dict(_SEEN_AT_SESSION)


def test_the_guard_is_set_at_conftest_import(_env_at_session_start):
    """Red on 924ec2a: only a function-scoped fixture set GLOBUS_COMPUTE_USER_DIR, so code that ran at collection or in
    a session fixture still saw the developer's own dir."""
    got = _env_at_session_start
    real = str(Path.home() / ".globus_compute")
    assert got["GLOBUS_COMPUTE_USER_DIR"] and got["HPC_BRIDGE_USER_DIR"] == got["GLOBUS_COMPUTE_USER_DIR"], got
    assert not got["GLOBUS_COMPUTE_USER_DIR"].startswith(real), got


def test_the_audit_catches_rmdir_utime_and_relative_paths(tmp_path, monkeypatch):
    """Red on 924ec2a: the hook watched open/mkdir/listdir/… on absolute paths only. Its matcher (pure: it records
    nothing here) now also sees rmdir and utime, and a relative path resolved against the working directory."""
    from tests import conftest

    real = Path.home() / ".globus_compute"
    assert conftest._gc_hit("os.rmdir", (str(real / "x"),)) and conftest._gc_hit("os.utime", (str(real),))
    monkeypatch.chdir(Path.home())
    assert conftest._gc_hit("open", (".globus_compute/storage.db", "r", 0)), "a relative path"
    assert conftest._gc_hit("open", (str(tmp_path / "storage.db"), "r", 0)) is None


# ---- 9. simplicity ---------------------------------------------------------------------------------------------------

async def test_the_answers_use_one_plain_vocabulary(tmp_path, monkeypatch):
    """Red on 924ec2a: "1 node-hours/h"; "each draining 1305 s" (drain_period said as a drain); "its own pool number";
    the SSH-only refresh-token sentence in a facility campaign's binds; the row check a hidden `drain_period_s == 0`."""
    app = await _polaris(tmp_path, monkeypatch)
    ask = await _open(app)
    text = (ask.notice or "") + ask.terms.basis + ask.terms.binds
    assert "node-hours/h" not in text, text
    assert "pool token (`hpcb_pool`)" in (ask.notice or "") and "drain_period 1305 s" in (ask.notice or ""), ask.notice
    assert "refresh token" not in ask.terms.binds and "SSH facility" not in ask.terms.binds, ask.terms.binds
    assert ask.terms.row_walltime_check is False, ask.terms
    nod = await _polaris(tmp_path / "b", monkeypatch, template=REAL_TEMPLATE.replace(DRAIN_LINE, ""))
    t = (await _open(nod)).terms
    assert t.row_walltime_check is True and t.drain_period_s == 0, t


async def test_the_strict_facility_says_the_pool_token_by_its_one_name(tmp_path, monkeypatch):
    app = await _fake(tmp_path, monkeypatch)
    ask = await _open(app, {"max_blocks": 1, "walltime": "00:15:00", "task_walltime_s": 60, "account": "hpcb"})
    assert "pool token (`hpcb_pool`)" in (ask.notice or ""), ask.notice


_ = (json,)
