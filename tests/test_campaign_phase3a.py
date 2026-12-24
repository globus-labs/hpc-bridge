"""Batch phase 3a (vault `Planned/Batch and swarm execution.md` §0, §2, §3, §5, §6, §7, §10 "Phase 3"): campaign pools
on an endpoint hpc-bridge stood up over SSH — a pool of its own (its own user endpoint, `init_blocks: 0`,
`min_blocks: 0`, `max_blocks` > 1, `drain_period`, `max_idletime`), a window sized to its capacity, adaptive chunking,
a stop scoped to the campaign, and the phase-2a envelope binding it. Written failing first (a strict xfail module at
stage A, ba62976); green with the build (stage B), the mark off.
Facility multi-user endpoints (drain-only campaigns, Polaris's pinned pools) are phase 3b: here they are refused.

The surface these tests are written against (the stage-A checkpoint fixes it):

- MCP tool 18, `open_campaign(pool=None, envelope=None, confirm_spend=False, campaign_id=None)` (server seam
  `server._open_campaign(app, pool=dict, envelope=dict, confirm_spend=False, campaign_id=None)`) → `CampaignResult`
  {phase: needs_confirmation | needs_account | refused | open, reason, campaign: CampaignInfo, terms: CampaignTerms,
  envelope: EnvelopeInfo, notice}. `reason` on needs_confirmation: envelope_needed | envelope_exhausted |
  envelope_new_session | restart; on refused: stale_template | mep | no_facility | invalid | unbounded |
  envelope_limit | envelope_ceiling | closed. `campaign_id=` with confirm_spend=True resumes a paused campaign.
- `pool` (`models.CampaignPool`): max_blocks (required), walltime "HH:MM:SS" (required, per block), task_walltime_s
  (required: the most one row of any batch of the campaign may run; it fixes drain_period), partition, account,
  nodes (1 only in 3a), cores, memory_gb, gpus, whole_node (a block's size, as ensure_endpoint_up's), workers_per_node
  (default: one per GPU, else the block's cores), max_idletime (s; default 120 on SSH, never below the queue's minimum
  charge). `envelope` is submit_job's `EnvelopeRequest`, plus `max_concurrent_blocks`.
- `CampaignInfo`: campaign_id ("camp-" + 12 hex), state (open | paused | aborting | closed), reason,
  user_endpoint_config (the pool's wire config, as the template renders it), token (its block request: a fresh
  `hpcb_block` number — the pool's own user endpoint), uep_id_seen, window, workers_per_block, chunk, batch_ids,
  blocks_seen, counts, deadline, drain_period_s, max_idletime_s, envelope_id.
- `CampaignTerms`: facility, scheduler, account, partition, nodes_per_block, max_blocks, init_blocks (0), min_blocks
  (0), cores_per_node, memory_gb, gpus_per_node, workers_per_node, walltime, task_walltime_s, drain_period_s,
  max_idletime_s, rate, unit, min_charge_h, worst_case, basis, deadline, binds, site_backstop.
- `run_batch(…, campaign_id=…)`: rows go to the campaign's pool, never the session's block, with no spend question
  (the campaign's envelope is the approval); `capacity` is the pool's window, `chunk` the rows per task.
- `status("camp-…")` → BatchStatus(kind="campaign", phase open | needs_confirmation | draining | closed, campaign,
  envelope); `cancel("camp-…", "drain"|"abort")` → CancelResult (down only once nothing of the pool can bill).
- `stop_endpoint(…, campaigns=None|"cancel"|"keep")` (server seam `server._stop_endpoint(app, campaigns=…)`): with a
  campaign that can still bill, a stop with no choice asks and changes nothing (as `jobs` and `handoffs` do).
- the pure parts, in `hpc_bridge.work_queue`, `pool_terms`, `parsl_pool` and `row_engine`: STATES, `step(state, event, *, at_deadline="drain", past_deadline=False) -> state`,
  `PoolStateError`,
  `window(max_blocks, workers_per_node, *, nodes_per_block=1, measured=None)`, `next_chunk(row_walls, *, window,
  backlog)`, CHUNK_TARGET_S, CHUNK_SPAN_S, CHUNK_MAX, POOL_MARGIN_S, POOL_IDLE_S, `chunk_bound_s(task_walltime_s)`,
  `drain_period_s(walltime_s, task_walltime_s)`, `PoolRefusal`, `worst_case(*, max_blocks, rate, walltime_s, idle_s,
  min_charge_h, horizon_s)`, `abort_cmd(scheduler, eid, token)` (the login-shape one-liner: SIGTERM the pool's user
  endpoint, then cancel ITS jobs only), `chunk_script(command, rows, *, results_dir, batch_id, task_walltime_s,
  span_s)` + `parse_chunk(stdout)`.
- `facility.remote.takes_pools(template)`, and `SlurmFacility.takes_pools` (True | False | None) learnt in
  `adopt_endpoint` as `takes_resources` is.
- The ledger: a `campaign` table, `batch.campaign_id`, `task.chunk`; `Ledger.campaign(id)` / `campaigns(...)`; an
  earlier ledger gains them on open. The campaign's whole-life worst case is reserved against its envelope (a `job`
  row, source "campaign"); a stop retires its config (`retired`).
"""
from __future__ import annotations

import asyncio
import json
import os
import re
import shutil
import sqlite3
import subprocess
import sys
import time
import uuid
from pathlib import Path
from types import SimpleNamespace

import pytest

from hpc_bridge import row_engine
from hpc_bridge.facility import remote
from hpc_bridge.models import PartitionShape
from hpc_bridge.profile import Profile
from hpc_bridge.server import AppCtx
from tests.fake_sched import FakeSched
from tests.support.runners import _DoneFuture, _FakeRunner, _Res
from tests.test_batch_phase1 import _BatchRunner

_BASH = shutil.which("bash")
pytestmark = [pytest.mark.skipif(_BASH is None, reason="needs bash")]

HERE = Path(__file__).resolve().parent
FIX = HERE / "pool_fixtures"
EID = "7e0f6c1a-2b3d-4e5f-8a9b-0c1d2e3f4a5b"
# a whole-node partition of 4-core nodes, billing 1 per CPU-hour: one block bills 4 units an hour
WHOLE = PartitionShape(name="main", kind="whole_node", cores=4, memory_gb=16.0, billing={"cpu": 1.0})
# Perlmutter's `preempt`, in small: a 2-hour minimum charge per job
PREEMPT = PartitionShape(name="preempt", kind="whole_node", cores=4, memory_gb=16.0, billing={"cpu": 1.0},
                         min_charge_h=2.0)
POOL = {"max_blocks": 2, "walltime": "01:00:00", "task_walltime_s": 300, "partition": "main", "whole_node": True,
        "workers_per_node": 4}


# ---- the world: hpc-bridge's own SSH endpoint, its login node a bash with a fake Slurm, pools that hold their tasks --

class _Meta:
    def __init__(self, template: str):
        self.template = template

    def get_endpoint_status(self, eid):
        return {"status": "online"}

    def get_endpoint_metadata(self, eid):
        return {"user_config_template": self.template, "endpoint_version": "4.18.0", "python_version": "3.12.3"}


class _Login(_FakeRunner):
    """The free login shape: every command runs under bash with the fake Slurm first on PATH and the world's HOME."""

    def __init__(self, world):
        super().__init__(EID, _Res(0, "", ""))
        self.world = world

    def submit(self, command):
        self.commands.append(command)
        env = {**self.world.sched.env(), "HOME": str(self.world.home), "TMPDIR": str(self.world.home)}
        p = subprocess.run([_BASH, "-c", command], capture_output=True, text=True, env=env, timeout=60)
        fut = _DoneFuture(_Res(p.returncode, p.stdout, p.stderr))
        self.futures.append(fut)
        return fut


class _BlockRunner(_BatchRunner):
    """A compute runner (a pool's, or the session's block): its submits stay queued until the test runs them on a
    "block" — this machine's bash, as ShellFunction runs a command, with what a scheduler and parsl give a worker (its
    job id and end time, the worker count). Whatever the product's wrapper prints is the result: nothing here knows
    its format."""

    def run_queued(self, w, *, workers: int = 4, job: str = "1001", limit: int | None = None) -> int:
        ran = 0
        for fut, cmd in zip(list(self.futures), list(self.commands), strict=False):
            if fut.done() or (limit is not None and ran >= limit):
                continue
            env = {"PATH": os.environ["PATH"], "HOME": str(w.home), "TMPDIR": str(w.home), "SLURM_JOB_ID": job,
                   "SLURM_JOB_END_TIME": str(int(time.time()) + 3000), "PARSL_WORKER_COUNT": str(workers)}
            p = subprocess.run([_BASH, "-c", cmd], capture_output=True, text=True, env=env, timeout=120)
            fut.finish(_Res(p.returncode, p.stdout, p.stderr))
            ran += 1
        return ran


def _world(tmp: Path, *, takes_pools: bool | None = True, template: str | None = None, partitions=(WHOLE, PREEMPT),
           facility=None) -> SimpleNamespace:
    sched = FakeSched(tmp / "sched", user="u")
    home = tmp / "home"
    (home / ".globus_compute").mkdir(parents=True, exist_ok=True)
    prof = remote.MachineProfile(name="fakehpc", endpoint_name="hpc-bridge-fakehpc", env_setup="true",
                                 interface="eth0", partition="main", account="", worker_init="true",
                                 scheduler="slurm", partitions=tuple(partitions))
    fac = facility
    if fac is None:
        tmpl = template if template is not None else remote.SlurmFacility(prof, cli=None).config_template(Profile())[0]
        meta = _Meta(tmpl)
        fac = remote.SlurmFacility(prof, cli=None, client_factory=lambda: meta)
        fac.takes_resources, fac.fresh_ueps, fac.logs_block_requests = True, True, True
        fac.takes_pools = takes_pools
    app = AppCtx(facility=fac, profile=Profile())
    app.state.endpoint_id = EID
    app.machine = "fakehpc"
    app.scratch_root = str(tmp / "scratch")
    app.batch_autoloop = False
    w = SimpleNamespace(tmp=tmp, sched=sched, home=home, app=app, compute=[], fac=fac)
    w.login = _Login(w)

    def factory(eid, user_endpoint_config=None, **_kw):
        uec = dict(user_endpoint_config or {})
        if not uec.get("compute"):
            return w.login
        r = _BlockRunner()
        r.endpoint_id, r.user_endpoint_config = eid, uec
        w.compute.append(r)
        return r

    app.runner_factory = factory
    return w


@pytest.fixture
def world(tmp_path):
    return _world(tmp_path)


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


def _pool_runners(w, token) -> list:
    return [r for r in w.compute if r.user_endpoint_config.get("hpcb_block") == token]


def _sent(w) -> int:
    return sum(len(r.commands) for r in w.compute)


async def _rows(app, cid, n=40, *, walltime=60.0, command="echo {x}", **kw):
    from hpc_bridge import server

    return await server._run_batch(app, command=command, rows=[{"x": i} for i in range(n)],
                                   task_walltime_s=walltime, campaign_id=cid, **kw)


def _new_app(w):
    """Another server on the same state dir (a later chat, or this one restarted): its own session; the first server's
    process is gone."""
    from hpc_bridge.ledger import Ledger, Owner

    if w.app.ledger is not None:
        w.app.ledger.close()
    old = w.app
    w2 = _world(w.tmp, facility=w.fac)
    w2.sched, w2.compute = w.sched, w.compute
    app2 = w2.app
    app2.batch_owner = Owner(host=Owner.here().host, pid=os.getpid() + 100_000)
    app2.ledger = Ledger.open()
    app2.ledger.pid_alive = lambda pid: pid != os.getpid()
    assert app2.session_token != old.session_token
    return w2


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


# ---- 3. the template: what a pool needs rendered, and the marker for it --------------------------------------------------

def test_takes_pools_reads_this_plugins_templates_and_not_an_earlier_one():
    for sched in ("slurm", "pbs"):
        prof = remote.MachineProfile(name="t", endpoint_name="hpc-bridge-t", env_setup="true", interface="eth0",
                                     partition="main", account="", worker_init="true", scheduler=sched)
        tmpl, _ = remote.SlurmFacility(prof, cli=None).config_template(Profile())
        assert remote.takes_pools(tmpl), sched
        old = (FIX / f"{sched}-template-0.1.27.yaml.j2").read_text()
        assert not remote.takes_pools(old), sched
        assert remote.takes_resources(old) and remote.logs_block_requests(old)   # the fixture is that era's template
    assert not remote.takes_pools(None) and not remote.takes_pools("")


async def test_adopt_endpoint_learns_whether_the_template_takes_a_pool(monkeypatch):
    prof = remote.MachineProfile(name="t", endpoint_name="hpc-bridge-t", env_setup="true", interface="eth0",
                                 partition="main", account="", worker_init="true")
    f = remote.SlurmFacility(prof, cli=None)
    tmpl, _ = f.config_template(Profile())
    for eid, text, want in (("e1", tmpl, True), ("e2", (FIX / "slurm-template-0.1.27.yaml.j2").read_text(), False),
                            ("e3", None, None)):
        async def md(_factory, _eid, text=text):
            return {"user_config_template": text}

        monkeypatch.setattr(remote, "endpoint_metadata", md)
        await f.adopt_endpoint(eid)
        assert f.takes_pools is want, eid


def _render(fac, wire: dict) -> dict:
    import jinja2
    import yaml

    tmpl, _ = fac.config_template(Profile())
    sanitized = {k: (json.dumps(v) if isinstance(v, str) else v) for k, v in wire.items()}   # as the manager does
    return yaml.safe_load(jinja2.Environment(undefined=jinja2.StrictUndefined).from_string(tmpl).render(**sanitized))


async def test_the_pools_config_renders_its_bounds_through_hpc_bridges_template(world):
    """The UEC is fixed when the campaign opens, as rendered: no block at the start, none held, at most max_blocks, the
    manager drains in time for a whole task, the pool's own idle release, and the user endpoint's log names its token."""
    out = await _opened(world.app)
    c = out.campaign
    wire = c.user_endpoint_config
    assert wire["compute"] is True and wire["hpcb_block"] == c.token and isinstance(c.token, int) and c.token > 0
    cfg = _render(world.fac, wire)
    eng, prov = cfg["engine"], cfg["engine"]["provider"]
    assert (prov["init_blocks"], prov["min_blocks"], prov["max_blocks"]) == (0, 0, 2)
    assert prov["nodes_per_block"] == 1 and prov["walltime"] == "01:00:00"
    assert eng["drain_period"] == c.drain_period_s == out.terms.drain_period_s
    assert eng["job_status_kwargs"]["max_idletime"] == pytest.approx(120.0) == c.max_idletime_s
    assert eng["max_workers_per_node"] == 4
    assert f"hpcb_block={c.token}" in cfg["endpoint_setup"]
    assert "--deadline=" in (prov.get("scheduler_options") or "")      # every pool block carries the deadline (§3)


async def test_each_campaign_gets_its_own_user_endpoint_never_the_sessions(world):
    from hpc_bridge import warmth

    rt = warmth._shape_runtime(world.app, "compute")
    rt.user_endpoint_config["hpcb_block"] = 4242
    a = await _opened(world.app)
    b = await _opened(world.app, {**POOL, "max_blocks": 1})
    assert len({a.campaign.token, b.campaign.token, 4242}) == 3
    assert a.campaign.campaign_id != b.campaign.campaign_id and re.fullmatch(r"camp-[0-9a-f]{12}",
                                                                             a.campaign.campaign_id)
    assert rt.user_endpoint_config["hpcb_block"] == 4242               # the session's block request is untouched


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
    assert world.compute == [] and world.sched.calls("sbatch") == []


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
    runners = _pool_runners(world, c.token)
    assert all(r.commands == [] and r.canaries == 0 for r in runners), [(r.commands, r.canaries) for r in runners]
    assert world.sched.calls("sbatch") == []
    st = await server._status(world.app, c.campaign_id)
    assert st.kind == "campaign" and st.phase == "open" and st.campaign.campaign_id == c.campaign_id, st
    assert st.envelope is not None and st.envelope.envelope_id == c.envelope_id


async def test_a_queue_minimum_charge_raises_the_pools_idle_release_and_is_counted(tmp_path):
    w = _world(tmp_path)
    out = await _open(w.app, {**POOL, "partition": "preempt", "walltime": "02:00:00"})
    assert out.phase == "needs_confirmation", out
    assert out.terms.max_idletime_s == pytest.approx(7200.0) and out.terms.min_charge_h == pytest.approx(2.0)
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
        assert t.max_idletime_s >= shape.min_charge_h * 3600            # never re-paid on each new block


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

async def test_an_endpoint_whose_template_predates_pools_is_refused_by_name(tmp_path):
    """`campaign_stale_template_refused`: an endpoint configured before hpc-bridge wrote a pool's keys into its template
    would ignore drain_period and the pool's idle release — refused, naming the fix; nothing recorded, no envelope."""
    from hpc_bridge import server

    w = _world(tmp_path, takes_pools=False, template=(FIX / "slurm-template-0.1.27.yaml.j2").read_text())
    for yes in (False, True):
        out = await _open(w.app, confirm_spend=yes)
        assert out.phase == "refused" and out.reason == "stale_template", out
        assert "teardown_endpoint" in out.notice and "connect_facility" in out.notice and "drain_period" in out.notice
    assert (await server._status(w.app)).entries == [] and w.compute == []


async def test_a_template_not_read_yet_is_read_before_anything_is_offered(tmp_path):
    w = _world(tmp_path, takes_pools=None, template=(FIX / "slurm-template-0.1.27.yaml.j2").read_text())
    out = await _open(w.app)
    assert out.phase == "refused" and out.reason == "stale_template", out


async def test_a_facility_endpoint_is_refused_here(tmp_path):
    """Drain-only campaigns on a facility multi-user endpoint are phase 3b's: refused by name, nothing recorded."""
    from tests.fakes import FakeFacility

    f = FakeFacility()
    f.supported_shapes = ("compute",)
    w = _world(tmp_path, facility=f)
    out = await _open(w.app, confirm_spend=True)
    assert out.phase == "refused" and out.reason == "mep", out
    assert "facility" in (out.notice or "").lower() and w.compute == []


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
    ({"hpcb_block": 7}, "hpcb_block"),                     # the token is the server's, never the caller's
    ({"min_blocks": 1}, "min_blocks"),                     # a pool holds no block: hpc-bridge's template fixes 0
])
async def test_a_pool_that_cannot_be_bounded_or_is_not_data_is_refused_by_name(world, over, word):
    pool = {k: v for k, v in {**POOL, **over}.items() if v is not None}
    out = await _open(world.app, pool, confirm_spend=True)
    assert out.phase == "refused" and out.reason == "invalid", out
    assert word in (out.notice or ""), out.notice
    assert world.compute == [] and out.campaign is None


async def test_a_rate_that_cannot_be_read_is_unbounded(tmp_path):
    w = _world(tmp_path, partitions=())
    out = await _open(w.app, {**POOL, "whole_node": None})
    assert out.phase == "refused" and out.reason == "unbounded", out


# ---- 6. admission: the pool's own runner, its window, its chunks -----------------------------------------------------------

async def test_rows_go_to_the_pool_within_its_window_and_never_to_the_sessions_block(world):
    out = await _opened(world.app)
    c = out.campaign
    b = await _rows(world.app, c.campaign_id, 40)
    assert b.batch_id and b.phase in ("admitting", "waiting") and b.capacity == 2 and b.chunk == 1, b
    pools = _pool_runners(world, c.token)
    assert len(pools) == 1 and len(pools[0].commands) == 2, [len(r.commands) for r in pools]
    assert "compute" not in world.app.shapes or not world.app.shapes["compute"].spend_confirmed
    assert all(r in pools for r in world.compute if r.commands)          # nothing went to another config


async def test_the_window_grows_to_the_workers_a_block_reports(world):
    from hpc_bridge import server

    out = await _opened(world.app)
    c = out.campaign
    b = await _rows(world.app, c.campaign_id, 40)
    runner = _pool_runners(world, c.token)[0]
    assert runner.run_queued(world, workers=4) == 2
    st = await server._status(world.app, b.batch_id)
    assert st.capacity == 8, st
    out_now = sum(1 for f in runner.futures if not f.done())
    assert 2 < out_now <= 8, out_now


async def test_two_batches_share_the_campaigns_window(world):
    out = await _opened(world.app)
    c = out.campaign
    await _rows(world.app, c.campaign_id, 10)
    await _rows(world.app, c.campaign_id, 10, command="echo again {x}")
    runner = _pool_runners(world, c.token)[0]
    assert sum(1 for f in runner.futures if not f.done()) <= 2


async def test_a_row_longer_than_the_pool_allows_and_a_size_of_its_own_are_refused(world):
    out = await _opened(world.app)
    cid = out.campaign.campaign_id
    long = await _rows(world.app, cid, 3, walltime=600.0)
    assert long.phase == "refused" and "task_walltime_s" in (long.notice or "") and "300" in long.notice, long
    sized = await _rows(world.app, cid, 3, cores=2)
    assert sized.phase == "refused" and "campaign" in (sized.notice or ""), sized
    assert _sent(world) == 0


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

def _uep(home: Path, token: int, *, args: str | None = None) -> tuple[str, subprocess.Popen]:
    """A compute user endpoint of EID on the login node: its directory, its log naming its block request (the template's
    endpoint_setup line), its daemon.pid, and its live process (its arguments name its directory, as a real one's do)."""
    uep = str(uuid.uuid4())
    d = home / ".globus_compute" / f"uep.{EID}.{uep}"
    d.mkdir(parents=True)
    (d / "endpoint.log").write_text(f"2026-12-01 10:00:00,000 INFO MainProcess-1 Endpoint._run_command:1 "
                                    f"{remote.BLOCK_REQUEST_LOG}{token}\n")
    title = args if args is not None else f"globus-compute-endpoint uep.{EID}.{uep}"
    proc = subprocess.Popen([_BASH, "-c", f'exec -a "{title}" sleep 300'])
    (d / "daemon.pid").write_text(f"{proc.pid}\n")
    return uep, proc


def _job(sched: FakeSched, home: Path, uep: str | None, *, name="parsl.SlurmProvider.block-0") -> str:
    out = (f"{home}/.globus_compute/uep.{EID}.{uep}/submit_scripts/parsl.slurm.1.submit.stdout" if uep
           else f"{home}/hpc-bridge/jobs/job-0123456789ab/slurm.out")
    return sched.add_job(name=name, state="RUNNING", reason="None", stdout=out)


def _gone(proc: subprocess.Popen, wait_s: float = 5.0) -> bool:
    try:
        proc.wait(timeout=wait_s)
        return True
    except subprocess.TimeoutExpired:
        return False


def test_the_abort_ends_only_the_campaigns_user_endpoint_and_its_blocks(tmp_path):
    """`campaign_scoped_abort`, at the login node: SIGTERM to the pool's user endpoint (found by its block request, a
    whole-line match — token 12 is not 123), then a cancel of the jobs of THAT user endpoint's directory only. Another
    campaign's pool, the session's block and a Jobs-mode job are left running."""
    from hpc_bridge import parsl_pool

    sched, home = FakeSched(tmp_path / "sched", user="u"), tmp_path / "home"
    a, pa = _uep(home, 12)
    b, pb = _uep(home, 123)
    s, ps = _uep(home, 777)
    ja, jb, js, jj = _job(sched, home, a), _job(sched, home, b), _job(sched, home, s), _job(sched, home, None, name="j")
    try:
        cmd = parsl_pool.abort_cmd("slurm", EID, 12)
        p = subprocess.run([_BASH, "-c", cmd], capture_output=True, text=True, timeout=60,
                           env={**sched.env(), "HOME": str(home)})
        assert _gone(pa), p.stdout + p.stderr
        assert pb.poll() is None and ps.poll() is None
        assert sched.job(ja)["state"] == "CANCELLED"
        assert {k: sched.job(k)["state"] for k in (jb, js, jj)} == {jb: "RUNNING", js: "RUNNING", jj: "RUNNING"}
        assert [c[1:] for c in sched.calls("scancel")] == [[ja]]
        assert a in p.stdout and b not in p.stdout and s not in p.stdout, p.stdout
    finally:
        for proc in (pa, pb, ps):
            proc.kill()


def test_a_stale_pid_file_never_kills_another_process(tmp_path):
    """daemon.pid outlives its process; the pid may be another program's by now: only a process whose arguments name
    the user endpoint's directory is signalled."""
    from hpc_bridge import parsl_pool

    sched, home = FakeSched(tmp_path / "sched", user="u"), tmp_path / "home"
    a, pa = _uep(home, 12, args="vim notes.txt")
    try:
        p = subprocess.run([_BASH, "-c", parsl_pool.abort_cmd("slurm", EID, 12)], capture_output=True, text=True,
                           timeout=60, env={**sched.env(), "HOME": str(home)})
        assert pa.poll() is None, p.stdout
        assert "stale" in p.stdout and a in p.stdout, p.stdout
    finally:
        pa.kill()


@pytest.mark.parametrize("eid,token", [("not-a-uuid", 12), (EID, 0), (EID, True), (EID, "12"), (EID, 2 ** 48)])
def test_the_abort_command_is_built_from_validated_values_only(eid, token):
    from hpc_bridge import parsl_pool

    with pytest.raises(ValueError):
        parsl_pool.abort_cmd("slurm", eid, token)


async def _with_rows(w, n=10):
    out = await _opened(w.app)
    c = out.campaign
    b = await _rows(w.app, c.campaign_id, n)
    return c, b


async def test_abort_drops_the_backlog_retires_the_config_and_is_draining_while_a_pool_job_is_listed(world):
    """`campaign_abort_with_backlog`: the backlog becomes cancelled, the config is retired before anything else (no
    later admission can revive the pool), and `down` waits for the scheduler to list nothing of the pool."""
    from hpc_bridge import server

    c, _b = await _with_rows(world, 10)
    uep, proc = _uep(world.home, c.token)
    job = _job(world.sched, world.home, uep)
    world.sched.knob(cancel_lag=50)                        # the block stays COMPLETING for a while
    try:
        res = await server._cancel(world.app, c.campaign_id, "abort")
        assert res.status == "draining" and res.backlog_dropped == 8, res
        assert any(bl.job_id == job for bl in res.blocks_left), res
        assert world.app.ledger.retired(EID, world.app.ledger.campaign(c.campaign_id)["uec_hash"])
        again = await _rows(world.app, c.campaign_id, 3)
        assert again.phase == "refused" and again.reason in ("closed", "aborting"), again
        assert len(_pool_runners(world, c.token)[0].commands) == 2      # nothing sent after the abort
        st = await server._status(world.app, c.campaign_id)
        assert st.phase == "draining" and st.campaign.state == "aborting", st
    finally:
        proc.kill()


async def test_a_campaigns_abort_leaves_another_campaign_and_the_session_block_running(world):
    from hpc_bridge import server, warmth

    rt = warmth._shape_runtime(world.app, "compute")
    rt.spend_confirmed = True
    rt.user_endpoint_config["hpcb_block"] = 777
    a, _ = await _with_rows(world, 4)
    bout = await _opened(world.app, {**POOL, "max_blocks": 1})
    await server._cancel(world.app, a.campaign_id, "abort")
    st = await server._status(world.app, bout.campaign.campaign_id)
    assert st.phase == "open" and st.campaign.state == "open", st
    assert rt.spend_confirmed and rt.user_endpoint_config["hpcb_block"] == 777
    more = await _rows(world.app, bout.campaign.campaign_id, 2)
    assert more.phase in ("admitting", "waiting"), more


async def test_drain_admits_nothing_more_and_keeps_what_is_in_flight(world):
    from hpc_bridge import server

    c, b = await _with_rows(world, 10)
    res = await server._cancel(world.app, c.campaign_id, "drain")
    assert res.status == "draining" and res.in_flight == 2 and res.backlog_dropped == 0, res
    runner = _pool_runners(world, c.token)[0]
    assert runner.run_queued(world) == 2
    await server._status(world.app, b.batch_id)
    assert len(runner.commands) == 2                       # the freed slots were not refilled
    st = await server._status(world.app, c.campaign_id)
    assert st.campaign.state == "paused" and st.reason == "drain", st


async def test_a_stop_with_an_open_campaign_asks_first_and_changes_nothing(world):
    from hpc_bridge import server

    c, _b = await _with_rows(world, 4)
    st = await server._stop_endpoint(world.app)
    assert st.status == "needs_confirmation" and c.campaign_id in (st.notice or ""), st
    assert world.sched.calls("scancel") == []
    assert (await server._status(world.app, c.campaign_id)).campaign.state == "open"


async def test_a_stop_that_keeps_the_campaign_spares_its_pool(world):
    from hpc_bridge import server, warmth

    rt = warmth._shape_runtime(world.app, "compute")      # the session's own block, confirmed and up
    rt.spend_confirmed = True
    rt.user_endpoint_config["hpcb_block"] = 777
    c, _b = await _with_rows(world, 4)
    uep, proc = _uep(world.home, c.token)
    sess_uep, sproc = _uep(world.home, 777)
    pool_job, sess_job = _job(world.sched, world.home, uep), _job(world.sched, world.home, sess_uep)
    try:
        st = await server._stop_endpoint(world.app, campaigns="keep")
        assert st.status == "draining" and c.campaign_id in (st.notice or ""), st
        assert world.sched.job(pool_job)["state"] == "RUNNING" and proc.poll() is None
        assert world.sched.job(sess_job)["state"] == "CANCELLED"
    finally:
        proc.kill()
        sproc.kill()


@pytest.mark.slow
async def test_a_stop_that_cancels_the_campaigns_aborts_each(world):
    from hpc_bridge import server

    c, _b = await _with_rows(world, 4)
    st = await server._stop_endpoint(world.app, campaigns="cancel")
    assert st.status in ("down", "draining"), st
    assert (await server._status(world.app, c.campaign_id)).campaign.state in ("aborting", "closed")


# ---- 8. restarts and sessions ----------------------------------------------------------------------------------------------

async def test_a_new_server_reads_the_campaign_and_admits_nothing_until_the_user_says_yes_again(world):
    from hpc_bridge import server

    c, b = await _with_rows(world, 10)
    sent = _sent(world)
    w2 = _new_app(world)
    st = await server._status(w2.app, c.campaign_id)
    assert st.phase == "needs_confirmation" and st.reason in ("restart", "new_session"), st
    again = await _rows(w2.app, c.campaign_id, 3)
    assert again.phase == "needs_confirmation" and _sent(world) == sent, again
    await server._status(w2.app, b.batch_id)
    assert _sent(world) == sent                            # a plain status never resumes spend
    yes = await server._open_campaign(w2.app, campaign_id=c.campaign_id, confirm_spend=True)
    assert yes.phase == "open" and yes.campaign.token == c.token, yes   # the same pool, the same user endpoint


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
    # swarm phase 3 added assign_node, then report_issue; consolidation Stage 3 took the endpoint handoff's tool away
    assert "open_campaign" in tools and len(tools) == 20, sorted(tools)
    doc = tools["open_campaign"].description or ""
    for word in ("confirm_spend", "init_blocks", "max_blocks", "task_walltime_s", "deadline", "campaign_id"):
        assert word in doc, word
    assert "camp-" in (tools["status"].description or "") and "camp-" in (tools["cancel"].description or "")
    assert "campaign_id" in (tools["run_batch"].description or "")
    assert "campaigns" in (tools["stop_endpoint"].description or "")


_ = (sys, _DoneFuture)
