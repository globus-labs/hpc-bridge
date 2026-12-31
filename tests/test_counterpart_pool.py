"""A campaign whose blocks are scheduler jobs of its own (`hpc_bridge.counterpart_pool`).

The world is the swarm's (tests/swarm_world.py), on a fake PBS and a fake Slurm: the login shape is this machine's
bash, each block's frozen script runs under it, and the node program it starts is a real `counterpart.Node`, which runs
its chunks for real. Only the exchange between them, and the clock, are stand-ins."""
from __future__ import annotations

import asyncio
import contextlib
import itertools
import json
import os
import random
import re
import shutil
import sqlite3
import stat
import subprocess
import sys
import time
from pathlib import Path
from types import SimpleNamespace

import pytest

from hpc_bridge import (
    backends,
    chunk_evidence,
    counterpart,
    counterpart_pool,
    exchange,
    governance,
    login,
    login_gate,
    node_job,
    pool_terms,
    resources,
    row_engine,
    sched_channel,
    sched_jobs,
    server,
    services,
    stewards,
    stopping,
    telemetry,
    work_queue,
)
from hpc_bridge.agents import IMPLICIT
from hpc_bridge.core import Core
from hpc_bridge.counterpart_pool import CounterpartPoolBackend
from hpc_bridge.ledger import JOB_ENDED, JOB_LIVE
from hpc_bridge.mep_pool import MepPool
from hpc_bridge.models import PartitionShape, ShellOutcome
from hpc_bridge.notices import outcomes
from hpc_bridge.pool_backend import PoolRefusal, Room, RowRef
from tests.support.node_pool import HOUR, READS, another_server, kill, quick
from tests.swarm_world import BASH, blind_to_strangers, pbs_world, slurm_world
from tests.test_campaign_phase3a import _open, _opened, _rows

pytestmark = [pytest.mark.skipif(BASH is None, reason="needs bash")]


def _sized(world, kind):
    """`world`, a block's size read there as on a facility hpc-bridge reaches over SSH (`SlurmFacility.block_size`)."""
    def made(tmp, **kw):
        w = world(tmp, **kw)
        w.app.facility.block_size = lambda uec: resources.effective(
            uec, resources.shape_of(w.app.facility.partitions, uec.get("partition")), channel="ssh", scheduler=kind)
        return w
    return made


WORLDS = {"pbs": _sized(pbs_world, "pbs"), "slurm": _sized(slurm_world, "slurm")}
POOL = {"max_blocks": 2, "walltime": "01:00:00", "task_walltime_s": 60, "partition": "capacity", "whole_node": True,
        "workers_per_node": 2}
PACES = {name: getattr(counterpart_pool, name) for name in (   # as the product has them: `quick` makes them 0
    "METER_S", "METER_QUEUED_S", "HEAR_EVERY_S", "HEAR_SLOWLY_S", "LOOK_EVERY_S")}


# ---- which pool a campaign takes -------------------------------------------------------------------------------------

def test_a_campaign_opened_now_takes_the_kind_the_route_says(tmp_path):
    app = pbs_world(tmp_path).app
    assert type(backends.for_opening(app)) is CounterpartPoolBackend
    app.facility.supported_shapes = ("compute",)   # a facility's own endpoint: no login channel
    assert type(backends.for_opening(app)) is MepPool


@pytest.mark.parametrize(("change", "idle_s", "min_h", "worst"), [
    ({}, 120.0, None, {"pbs": 124.2, "slurm": 122.1}),
    # each block is charged 2 h at least and lives them or to its drain period (3345 s), however short its idle time
    ({"partition": "minq"}, 120.0, 2.0, {"pbs": 111.32, "slurm": 107.32}),
    ({"partition": "minq", "max_idletime": 300}, 300.0, 2.0, {"pbs": 111.32, "slurm": 107.32}),
    ({"account": "MyProject", "max_idletime": 300}, 300.0, None, {"pbs": 81.0, "slurm": 78.9}),
])
@pytest.mark.parametrize("scheduler", ["pbs", "slurm"])
def test_the_terms_bound_what_the_blocks_can_cost_and_what_is_shown_is_the_job_each_block_is(
        monkeypatch, tmp_path, scheduler, change, idle_s, min_h, worst):
    """The worst case by hand, for {}: 2 blocks at 1 unit/h, each idle one charged 120 s + 3 min = 2.5 x its time over
    24 h, and one more whole block of 1 h + 3 min each: 2 x (60 + 1.05) = 122.1; PBS has no --deadline, so one more."""
    monkeypatch.setattr(pool_terms, "_now", lambda: 1_800_000_000.0)
    ask = {**POOL, **change}
    mine = CounterpartPoolBackend().plan(WORLDS[scheduler](tmp_path).app, work_queue.parse_pool(ask),
                                         1_800_000_000.0 + 24 * HOUR, "none")
    t = mine.terms
    assert (mine.rate, mine.min_h, mine.idle_s, mine.workers) == (1.0, min_h, idle_s, 2)
    assert (t.rate, t.min_charge_h, t.max_idletime_s, t.workers_per_node) == (1.0, min_h, idle_s, 2)
    assert mine.min_life_s == (t.min_life_s or 0.0) == (3600.0 if min_h else 0.0)   # 2 h, of a walltime of 1 h
    held = f"{idle_s:g} s idle, but not before 3600 s after its start (its queue charges that much in any case)"
    assert (held if min_h else f"after {idle_s:g} s idle, and") in mine.life, mine.life
    assert ("minimum charge is used" in t.basis) is (min_h is not None), t.basis
    assert t.worst_case == t.max_charge == pytest.approx(worst[scheduler])
    assert (t.init_blocks, t.min_blocks, t.max_blocks, t.drain_period_s) == (0, 0, 2, 3345)
    assert mine.shown == {"partition": ask["partition"], "account": ask.get("account"), "nodes": 1, "cores": 4,
                          "memory_gb": 16.0, "gpus": None, "whole_node": True, "walltime": "01:00:00",
                          "workers_per_node": 2, "max_idletime": idle_s, "max_blocks": 2}
    assert "user endpoint" not in mine.own + mine.life and "hpcb_block" not in mine.own


@pytest.mark.parametrize("scheduler", ["pbs", "slurm"])
@pytest.mark.parametrize("yes", [False, True])
async def test_where_the_nodes_cannot_reach_the_exchange_no_campaign_is_offered(tmp_path, scheduler, yes):
    """The registry says so (`node_exchange: none`). A block there would never take a chunk: said before any question
    about spending or a consent, neither of which would help, with what works there."""
    w = WORLDS[scheduler](tmp_path)
    w.app.facility.profile.node_exchange = "none"
    out = await _open(w.app, POOL, confirm_spend=yes)
    assert (out.phase, out.reason, out.campaign, out.terms, out.envelope) == ("refused", "unreachable", None, None, None)
    assert "submit_job" in out.notice and "nothing was opened" in out.notice, out
    assert "authenticate(" not in out.notice, out
    assert not w.sched.jobs() and not work_queue._led(w.app).envelopes()


@pytest.mark.parametrize("yes", [False, True])
async def test_on_an_endpoint_the_user_runs_no_campaign_is_offered(tmp_path, yes):
    """HPC_BRIDGE_ENDPOINT_ID: its facility names no scheduler, so no job of hpc-bridge's own can be a block there. Said
    before any question about spending or a consent."""
    w = WORLDS["slurm"](tmp_path)
    w.app.facility.profile.scheduler = None
    out = await _open(w.app, POOL, confirm_spend=yes)
    assert (out.phase, out.campaign, out.terms, out.envelope) == ("refused", None, None, None), out
    assert "HPC_BRIDGE_ENDPOINT_ID" in out.notice and "run_batch" in out.notice, out
    assert "nothing was opened" in out.notice and "authenticate(" not in out.notice, out
    assert not w.sched.jobs() and not work_queue._led(w.app).envelopes() and not w.exchange.calls


# ---- the world -------------------------------------------------------------------------------------------------------

class Site:
    """A campaign's facility: its scheduler, the exchange, the nodes that run its blocks, and the servers one after
    another. Each `tick` is one pass of the queue in an event loop of its own, as a server that is only called now and
    then: what a pass left running is cut off at its end and must be taken up by the next."""

    def __init__(self, world, tmp: Path, monkeypatch) -> None:
        self.world, w = world, world(tmp)
        self.w, self.app, self.sched, self.ex, self.mp = w, w.app, w.sched, w.exchange, monkeypatch
        self.cid, self.dir = "", Path(w.home) / "work"
        self.dir.mkdir(parents=True, exist_ok=True)

    @property
    def led(self):
        return work_queue._led(self.app)

    @property
    def pool(self) -> CounterpartPoolBackend:
        return work_queue._queue(self.app, self.cid).backend

    def open(self, pool=None, **kw) -> str:
        self.cid = asyncio.run(_opened(self.app, {**POOL, **(pool or {})}, **kw)).campaign.campaign_id
        return self.cid

    def rows(self, n, command="echo {x}", **kw) -> str:
        """`n` rows, each `command` with its own number for {x} and a directory of the test's for @."""
        return asyncio.run(_rows(self.app, self.cid, n, command=command.replace("@", str(self.dir)), **kw)).batch_id

    def tick(self, n=1) -> None:
        for _ in range(n):
            asyncio.run(work_queue.tick(self.app, self.cid))

    def until(self, done, what="", timeout_s=120.0) -> None:
        end = time.monotonic() + timeout_s
        while not done():
            assert time.monotonic() < end, f"never {what}: {self.counts()} {self.states()} {self.said()}"
            self.tick()
            time.sleep(0.02)

    def said(self) -> dict:
        """What the campaign's record says of its state."""
        return {k: v for k, v in self.camp().items() if v and k.startswith(("state", "paus", "clos", "reason", "why"))}

    def blocks(self, *states) -> list[dict]:
        return self.led.campaign_blocks(self.cid, states=states or None)

    def states(self) -> list[str]:
        return [r["state"] for r in self.blocks()]

    def counts(self) -> dict:
        return {k: v for k, v in self.led.campaign_counts(self.cid).items() if v}

    def queued(self) -> list[str]:
        """The jobs the scheduler has and has not started, by their ids."""
        return [str(j["id"]) for j in self.sched.jobs().values() if j["state"] == "PENDING"]

    def start(self, native=None):
        """The scheduler starts the queued job `native` (the first one): its node program comes up. Its Node."""
        node, = self.ex.start(self.w, hosts=("node-1",), native=native or self.queued()[0])
        return node

    def end(self, native, state="COMPLETED") -> None:
        """The job is over, and its node program with it: what it ran is killed, and nothing answers any more."""
        for node in [n for n in self.ex.nodes.values() if str(n.native).split(".")[0] == str(native).split(".")[0]]:
            kill(node)
            self.ex.nodes.pop(node.id)
        ran = self.w.clock.t - (self.sched.job(native).get("start_time") or self.w.clock.t)
        self.sched.set(native, state=state, end_time=self.w.clock.t, elapsed=int(ran))

    def up(self, n=1) -> list:
        """The next `n` blocks submitted (for rows that wait) and started, and this server knows it."""
        nodes = []
        for _ in range(n):
            self.until(self.queued, "a block submitted")
            nodes.append(self.start())
            self.until(lambda: nodes[-1].id in [r["lead_agent"] for r in self.blocks()], "its start heard")
        return nodes

    def restart(self) -> None:
        """This server's process is gone; another takes over with the same state."""
        self.w = another_server(self.world, self.w)
        self.app = self.w.app

    def meter(self) -> None:
        """A reading of the scheduler a minute later, as any later call makes."""
        self.w.clock.advance(60)
        asyncio.run(governance.tick(self.app))

    def cancel(self, mode="abort"):
        return asyncio.run(server._cancel(self.app, self.cid, mode))

    def camp(self) -> dict:
        return self.led.campaign(self.cid)

    def attempts(self, bid) -> list[Path]:
        """Every attempt of the batch that ran on a node, by its directory."""
        return sorted(Path(self.led.batch(bid)["results_dir"], bid).glob("tasks/*/attempt-*"))

    def results(self, bid) -> dict[int, str]:
        return {r["idx"]: r["state"] for r in self.led.tasks(bid)}


@pytest.fixture(params=["pbs", "slurm"])
def scheduler(request):
    return request.param


@pytest.fixture
def site(request, tmp_path, monkeypatch):
    kind = request.getfixturevalue("scheduler") if "scheduler" in request.fixturenames else "pbs"
    site = Site(WORLDS[kind], tmp_path, monkeypatch)
    quick(monkeypatch, site.w.clock)
    return site


# ---- from none to max_blocks and back --------------------------------------------------------------------------------

@pytest.mark.slow
def test_a_block_is_submitted_for_rows_that_wait_and_a_second_only_for_more(site, scheduler):
    site.open()
    site.tick(2)
    assert not site.blocks()   # nothing waits
    bid = site.rows(3)
    site.until(site.queued, "a block submitted")
    row, = site.blocks()
    assert row["native_id"] and row["mailbox"] and row["state"] == "queued" and row["walltime_s"] == HOUR
    site.tick(3)
    assert len(site.blocks()) == 2   # 3 rows, 2 slots a block
    site.tick(3)
    assert len(site.blocks()) == 2   # max_blocks
    site.up(1)
    site.until(lambda: site.counts() == {"done": 3}, "the rows done")
    assert set(site.results(bid).values()) == {"done"}


@pytest.mark.slow
def test_a_blocks_job_runs_the_setup_of_the_users_endpoint_first(site):
    site.app.facility.block_setup = "module load gcc; export DATA=/proj"
    site.open()
    site.rows(1)
    site.until(site.queued, "a block submitted")
    text = Path(site.sched.job(site.queued()[0])["script_path"]).read_text()
    assert "eval 'module load gcc; export DATA=/proj' < /dev/null" in text
    site.start()   # it comes up although there is no `module` here
    site.until(lambda: site.counts() == {"done": 1}, "the row done")


@pytest.mark.parametrize(("default", "whole", "asks"), [
    (None, False, []), ("free:shared", False, ["free:shared"]), ("free:shared", True, ["scatter:excl"])])
def test_a_slice_asks_to_share_its_node_where_pbs_would_give_it_whole(tmp_path, default, whole, asks):
    """On a queue whose default place is exclusive a slice would hold the whole node, and could bill all of it."""
    q = PartitionShape(name="shared", kind="per_core", cores=4, memory_gb=16.0, billing={"cpu": 0.25}, place=default)
    app = pbs_world(tmp_path, partitions=(q,)).app
    app.facility.block_size = lambda uec: resources.effective(uec, q, channel="ssh", profile_cpus=4, scheduler="pbs")
    size = {"whole_node": True} if whole else {"whole_node": False, "cores": 2}
    ask = {k: v for k, v in POOL.items() if k != "whole_node"} | {"partition": "shared", "workers_per_node": 1, **size}
    plan = CounterpartPoolBackend().plan(app, work_queue.parse_pool(ask), time.time() + 24 * HOUR, "none")
    rec = {"id": "camp-1", "uec": json.dumps(plan.config), "terms": plan.terms.model_dump_json()}
    head = sched_jobs.job_header(app, job_id="job-1", spec=counterpart_pool._spec(app, rec, 3600.0))
    assert [ln.split("place=")[1] for ln in head if "place=" in ln] == asks


@pytest.mark.parametrize(("gpus", "known", "select"), [
    (None, True, "1:ncpus=4:system=big:ngpus=4"), (2, True, "1:ncpus=4:system=big:ngpus=2"),
    (None, False, "1:ncpus=8:system=big:ngpus=4")])
def test_a_block_asks_for_the_facilitys_own_chunk_options(tmp_path, gpus, known, select):
    """What a facility's entry adds to an endpoint's blocks (`select_options`) goes on these too, and where nobody knows
    the queue's nodes, the config's own CPUs: a whole node was asked for with one."""
    q = PartitionShape(name="big", kind="whole_node", cores=4, memory_gb=16.0, gpus=4, billing={"cpu": 0.25})
    app = pbs_world(tmp_path, partitions=(q,) if known else ()).app
    app.facility.config_template = lambda profile: ("", {
        "partition": "big", "select_options": "system=big:ngpus=4", "cpus_per_node": 8})
    app.facility.block_size = lambda uec: resources.effective(uec, q if known else None, channel="ssh",
                                                              profile_cpus=4 if known else None, scheduler="pbs")
    ask = {**POOL, "partition": "big", **({"gpus": gpus} if gpus else {})}
    plan = CounterpartPoolBackend().plan(app, work_queue.parse_pool(ask), time.time() + 24 * HOUR, "none")
    rec = {"id": "camp-1", "uec": json.dumps(plan.config), "terms": plan.terms.model_dump_json()}
    head = sched_jobs.job_header(app, job_id="job-1", spec=counterpart_pool._spec(app, rec, 3600.0))
    assert [ln.split("select=")[1] for ln in head if "select=" in ln] == [select]


@pytest.mark.parametrize(("kind", "known", "whole", "asks"), [
    ("pbs", True, None, []), ("pbs", False, None, []), ("slurm", True, True, ["#SBATCH --exclusive"])])
def test_a_block_asks_for_a_whole_node_only_where_its_terms_say_so(tmp_path, kind, known, whole, asks):
    """Nothing was asked, and nobody knows what the queue gives a job (`known`: its cores, or not even those). On PBS
    the queue's own placement decides, and the terms say that the size is not known; on Slurm they say exclusive, the
    default. As for the session's block."""
    q = PartitionShape(name="big", kind=None, cores=4, memory_gb=16.0, billing={"cpu": 0.25})
    app = WORLDS[kind](tmp_path, partitions=(q,) if known else ()).app
    app.facility.config_template = lambda profile: ("", {"partition": "big"} | ({} if known else {"cpus_per_node": 8}))
    ask = {k: v for k, v in POOL.items() if k != "whole_node"} | {"partition": "big"}
    plan = CounterpartPoolBackend().plan(app, work_queue.parse_pool(ask), time.time() + 24 * HOUR, "none")
    rec = {"id": "camp-1", "uec": json.dumps(plan.config), "terms": plan.terms.model_dump_json()}
    spec = counterpart_pool._spec(app, rec, 3600.0)
    head = sched_jobs.job_header(app, job_id="job-1", spec=spec)
    assert (plan.shown["whole_node"], spec.whole_node, spec.cores) == (whole, whole, 4 if known else 8)
    assert [ln for ln in head if "place=" in ln or "--exclusive" in ln] == asks


def _idle_out(site, node, first_s=None, look=None) -> None:
    """The block has nothing to run for its idle time, and ends its job. A look that cannot read one of the machine's
    other processes (one just starting, on Linux) takes the node for busy, and its idle time runs again: each look is a
    little later than the one before, by the machine's own clock too."""
    for i, wait_s in enumerate((node.idle_s + 2 if first_s is None else first_s, *[node.idle_s + 2] * 9)):
        time.sleep(0.1 * i)
        site.w.clock.advance(wait_s)
        (look or site.ex.tick)()
        if node.stopped:
            return
    raise AssertionError("the block did not end itself")


@pytest.mark.slow
def test_back_to_none_the_idle_block_ends_itself_and_the_queued_one_is_cancelled(site, scheduler):
    site.open()
    bid = site.rows(3)
    site.until(lambda: len(site.queued()) == 2, "two blocks submitted")
    node, = site.up(1)
    site.until(lambda: site.counts() == {"done": 3}, "the rows done")
    kill(node)   # the rows are done; the wrapper's last `sleep 5` is not, and would count as work
    site.until(lambda: not any(node.work()) and all(c.over.is_set() for c in node.commands.values()), "all of it over")
    site.ex.tick()
    site.w.clock.advance(site.camp()["max_idletime_s"] - 1)
    site.ex.tick()
    site.tick(2)
    assert site.states() == ["running", "queued"]
    _idle_out(site, node, 2)
    site.until(lambda: not site.blocks(*JOB_LIVE), "the blocks gone")
    assert [r["state"] for r in site.blocks()] == ["done", "cancelled"] and site.camp()["state"] == "open"
    more = site.rows(1)   # and from none again
    site.up(1)
    site.until(lambda: site.counts() == {"done": 4}, "one more done")
    assert len(site.blocks()) == 3 and len(site.attempts(bid)) == 3 and len(site.attempts(more)) == 1
    boxes = [r["mailbox"] for r in site.blocks()]
    assert len(set(boxes)) == 3 and set(boxes[:2]) <= set(site.ex.ended) and boxes[2] not in site.ex.ended


@pytest.mark.slow
@pytest.mark.parametrize("over", ["within the minimum", "past the minimum"])
def test_a_block_is_given_back_soon_after_its_rows_once_its_queues_minimum_charge_is_used(site, scheduler, over):
    """`minq` charges any job 2 h. The block stays for them, as they are paid already, and takes rows until then; past
    them it goes 120 s after its last row, no longer another 2 h."""
    site.open({"partition": "minq", "walltime": "04:00:00"})
    site.rows(1)
    node, = site.up(1)
    site.until(lambda: site.counts() == {"done": 1}, "the row done")
    assert (site.camp()["max_idletime_s"], node.idle_s, node.min_life_s) == (120.0, 120.0, 7200.0)
    assert work_queue.campaign_info(site.app, site.camp()).min_life_s == 7200.0
    site.w.clock.advance(6000 if over == "within the minimum" else 9000)
    if over == "within the minimum":
        site.ex.tick()
        assert not node.stopped
    more = site.rows(1)
    site.until(lambda: site.counts() == {"done": 2}, "another row done on it")
    assert len(site.blocks()) == 1 and len(site.attempts(more)) == 1
    kill(node)
    site.until(lambda: not any(node.work()) and all(c.over.is_set() for c in node.commands.values()), "all of it over")
    site.ex.tick()
    if over == "within the minimum":
        site.w.clock.advance(600)
        site.ex.tick()
        assert not node.stopped
        site.w.clock.advance(600)
    _idle_out(site, node)
    ran = site.w.clock.t - site.sched.job(node.native)["start_time"]
    assert 7200 <= ran < (7200 if over == "within the minimum" else 9000) + 1000, ran


@pytest.mark.slow
def test_a_queued_block_nothing_needs_is_cancelled_after_the_idle_time_whatever_its_queues_minimum(site, scheduler):
    """A job that never started is charged nothing, so there is no minimum to use up; started, it would be charged it."""
    site.open({"partition": "minq", "walltime": "04:00:00"})
    bid = site.rows(1)
    site.until(site.queued, "a block submitted")
    asyncio.run(server._cancel(site.app, bid, "abort"))
    site.tick(2)
    site.w.clock.advance(121)
    site.until(lambda: not site.queued(), "cancelled")
    assert site.states() == ["cancelled"]


@pytest.mark.slow
def test_a_campaign_an_earlier_build_opened_keeps_the_idle_time_its_terms_state(site):
    """Its record has the one limit, raised to the queue's minimum: what the user said yes to."""
    site.open({"partition": "minq", "walltime": "04:00:00"})
    terms = {k: v for k, v in json.loads(site.camp()["terms"]).items() if k != "min_life_s"} | {"max_idletime_s": 7200.0}
    with site.led._tx() as c:
        c.execute("update campaign set terms = ?, max_idletime_s = 7200.0 where id = ?", (json.dumps(terms), site.cid))
    site.rows(1)
    site.until(site.queued, "a block submitted")
    node = site.start()
    assert (node.idle_s, node.min_life_s) == (7200.0, 0.0)


def test_a_server_stays_for_what_a_campaign_has_out_and_never_past_its_deadline(site, scheduler):
    """What the local daemon asks before it ends (`Core.obligations`). A campaign whose client has left starts nothing,
    and nothing closes it once its blocks cannot be read."""
    def out() -> int:
        return work_queue.campaigns_out(site.app)

    site.open()
    assert out() == 0
    site.rows(1, "sleep 600; echo {x}")
    site.until(site.queued, "a block submitted")
    assert out() == 1
    site.start()
    site.until(lambda: site.counts().get("in_flight"), "the row is out")
    assert out() == 1
    site.w.clock.t = float(site.camp()["deadline"]) - 1
    assert out() == 1   # as far as its record says
    site.w.clock.advance(2)
    assert out() == 0 and site.camp()["state"] != "closed"


def test_a_server_never_stays_for_a_campaigns_loop_nor_for_what_that_starts(site):
    """The loop goes on until something closes the campaign, and reads the scheduler every half a minute: a read that
    hangs, the sign-in expired, is on at most looks of the local daemon."""
    site.open()
    site.rows(1, "sleep 600; echo {x}")
    site.until(site.queued, "a block submitted")
    session, hung = Core(site.app), asyncio.Event()

    async def hang(*_a, **_kw) -> None:
        hung.set()
        await asyncio.Event().wait()

    async def looked() -> None:
        site.mp.setattr(site.app, "batch_autoloop", True)
        site.mp.setattr(site.pool, "passed", lambda app, _q: site.pool._beside(app, "read", hang))
        work_queue._start_loop(site.app, work_queue._queue(site.app, site.cid))
        await asyncio.wait_for(hung.wait(), 30)
        assert {"campaign", "campaign's"} <= {k for k, _ in site.app.reconciler._tasks.values()}
        assert session.obligations() == {"campaign": 1}   # its block, in the queue
        site.w.clock.t = float(site.camp()["deadline"]) + 1
        assert session.obligations() == {}
        await site.app.reconciler.close()

    asyncio.run(looked())


def test_a_drains_words_say_that_a_block_stays_for_its_queues_minimum_charge(site):
    site.open({"partition": "minq", "walltime": "04:00:00"})
    site.rows(1)
    site.until(lambda: len(site.queued()) == 1, "a block submitted")
    said = site.cancel("drain").notice
    assert "idle-release after 120 s, but not before 7200 s after their start (their queue charges that much in any case)" in said


def test_a_drains_words_name_only_what_ends_these_blocks(site):
    """Not the exit of a user endpoint, which a pool of jobs does not have."""
    site.open()
    site.rows(1)
    site.until(lambda: len(site.queued()) == 1, "a block submitted")
    said = site.cancel("drain").notice
    assert f"idle-release after {site.camp()['max_idletime_s']:g} s (resume with" in said and "endpoint" not in said


@pytest.mark.slow
def test_three_refused_submits_in_a_row_pause_the_campaign(site, scheduler):
    site.mp.setattr(counterpart_pool, "REST_S", 0.0)
    site.open()
    site.rows(1)
    for n in range(1, 4):
        site.sched.knob(refuse=True)
        site.until(lambda n=n: site.states() == ["refused"] * n, "refused")
    site.until(lambda: site.camp()["state"] != "open", "paused")
    assert site.camp()["state"] == "paused" and "3 blocks in a row" in site.camp()["pause_reason"]
    site.tick(3)
    assert len(site.blocks()) == 3 and site.counts() == {"backlog": 1}


@pytest.mark.slow
def test_three_blocks_that_end_before_they_start_pause_the_campaign(site, scheduler):
    site.mp.setattr(counterpart_pool, "REST_S", 0.0)
    site.open()
    site.rows(1)
    for n in range(3):
        site.until(site.queued, "a block submitted")
        native = site.queued()[0]
        site.sched.set(native, state="RUNNING", start_time=site.w.clock.t)
        site.tick()
        site.w.clock.advance(20)
        site.end(native, "FAILED")
        site.until(lambda n=n: len(site.blocks("failed")) == n + 1, "its end seen")
    site.until(lambda: site.camp()["state"] != "open", "paused")
    assert site.camp()["state"] == "paused" and "before it said it had started" in site.camp()["pause_reason"]
    assert len(site.blocks()) == 3 and site.counts() == {"backlog": 1}


@pytest.mark.slow
def test_the_schedulers_start_of_a_block_is_what_its_time_runs_from(site, scheduler):
    """Its node program came up 200 s after its job began: that much less is left for its chunks. Until it has run a
    while its directory is left alone."""
    looks = []
    real = node_job.look

    async def look(app, jid):
        looks.append(jid)
        return await real(app, jid)
    site.mp.setattr(node_job, "look", look)
    site.open({"max_blocks": 1})
    site.rows(1)
    site.until(site.queued, "a block submitted")
    native, began = site.queued()[0], site.w.clock.t
    site.sched.set(native, state="RUNNING", start_time=began, elapsed=1)
    site.meter()
    site.w.clock.t = began + 30
    looks.clear()
    site.tick(3)
    assert not looks
    site.w.clock.t = began + 200
    site.sched.set(native, start_time=began, elapsed=200)   # a reading beside the look says the same start
    site.until(lambda: looks, "its directory read")
    site.start(native)
    site.sched.set(native, start_time=began, elapsed=260)
    site.until(lambda: site.counts() == {"done": 1}, "one done")
    site.meter()
    limit = began + HOUR - row_engine.chunk_bound_s(60.0) - pool_terms.POOL_MARGIN_S

    def room():
        return site.pool.room(site.app, work_queue._queue(site.app, site.cid), site.camp())
    site.w.clock.t = limit - 5
    assert type(room()) is Room
    site.w.clock.t = limit + 5
    assert type(room()) is not Room


@pytest.mark.slow
def test_a_starting_block_is_listened_for_every_few_seconds_and_the_login_node_read_no_more_often(site):
    """At the product's own paces, a pass a second. The mailbox is on the exchange; the block's directory, and what an
    ended one left, are read on the login node: at the pace the mailbox was read at before."""
    now = [1_000.0]
    site.mp.setattr(counterpart_pool, "time", SimpleNamespace(monotonic=lambda: now[0]))
    heard, looked = [], []

    async def hear(app, box, *, job_id, keep, **kw):
        heard.append(now[0])

    async def look(app, jid):
        looked.append(now[0])
        raise node_job.NoAnswer("the login node is slow")
    site.mp.setattr(node_job, "hear", hear)
    site.mp.setattr(node_job, "look", look)

    def pace(s: int) -> tuple[list[float], list[float]]:
        """The seconds between two reads of the mailbox, and between two of the login node, over `s` seconds."""
        heard.clear()
        looked.clear()
        for _ in range(s):
            now[0] += 1
            site.w.clock.advance(1)
            site.tick()
        return [[b - a for a, b in itertools.pairwise(at)] for at in (heard, looked)]

    site.open({"max_blocks": 1})
    site.rows(1)
    site.until(site.queued, "a block submitted")
    native = site.queued()[0]
    for name, s in PACES.items():
        site.mp.setattr(counterpart_pool, name, s)

    mailbox, login_node = pace(30)                                   # in the queue
    assert len(mailbox) >= 8 and max(mailbox) <= 3 and not looked
    site.w.clock.advance(counterpart_pool.QUEUED_LONG_S)
    pace(5)
    mailbox, login_node = pace(65)                                   # in the queue for long
    assert mailbox and min(mailbox) >= counterpart_pool.HEAR_SLOWLY_S == 30 and not looked
    site.sched.set(native, state="RUNNING", start_time=site.w.clock.t, elapsed=1)
    site.meter()
    site.w.clock.advance(counterpart_pool.QUIET_START_S)
    pace(5)
    mailbox, login_node = pace(35)                                   # it runs, and has not said so for a minute
    assert max(mailbox) <= 3 and login_node and min(login_node) >= counterpart_pool.LOOK_EVERY_S == 10
    site.end(native, "FAILED")
    site.meter()
    pace(5)
    mailbox, login_node = pace(35)                                   # it ended: what it left says what it came to
    assert len(site.blocks("failed")) == 1 and login_node and min(login_node) >= 10 <= min(mailbox)


def test_the_smallest_walltime_leaves_time_for_a_block_to_start(site):
    """At the smallest walltime a pool is opened with, a block whose program takes START_S to come up still takes a
    chunk; what is shorter is refused with the walltime it needs."""
    least = row_engine.chunk_bound_s(60.0) + pool_terms.POOL_MARGIN_S + counterpart_pool.START_S

    def plan(wall_s):
        clock = f"{int(wall_s) // 3600:02d}:{int(wall_s) % 3600 // 60:02d}:{int(wall_s) % 60:02d}"
        return CounterpartPoolBackend().plan(site.app, work_queue.parse_pool({**POOL, "walltime": clock}),
                                             site.w.clock.t + 24 * HOUR, "none")
    with pytest.raises(PoolRefusal, match=str(int(least))):
        plan(least - 1)
    plan(least)
    now = site.w.clock.t
    rec = {"task_walltime_s": 60.0, "deadline": now + 24 * HOUR}
    assert counterpart_pool._has_time(rec, {"run_started_at": now - counterpart_pool.START_S, "walltime_s": least})


@pytest.mark.slow
@pytest.mark.parametrize("max_blocks", [1, 2])
def test_a_spare_block_that_started_before_its_cancel_came_takes_the_next_rows(site, scheduler, max_blocks):
    site.open({"max_blocks": max_blocks})
    bid = site.rows(1)
    site.until(site.queued, "a block submitted")
    asyncio.run(server._cancel(site.app, bid, "abort"))
    site.tick(2)
    site.w.clock.advance(site.camp()["max_idletime_s"] + 1)
    node = site.start()   # this server has not read it yet, and asks for its cancel
    site.tick()
    assert site.sched.job(node.native)["state"] == "RUNNING"
    more = site.rows(2)
    site.until(lambda: site.counts().get("done") == 2, "done on it")
    assert len(site.blocks()) == 1 and len(site.attempts(more)) == 2


@pytest.mark.slow
def test_a_block_with_too_little_walltime_left_gets_no_more_chunks(site, scheduler):
    site.open()
    site.rows(1)
    node, = site.up(1)
    site.until(lambda: site.counts() == {"done": 1}, "one done")
    bound = work_queue.row_engine.chunk_bound_s(60.0)
    site.w.clock.advance(HOUR - bound - pool_terms.POOL_MARGIN_S - 5)
    assert type(site.pool.room(site.app, work_queue._queue(site.app, site.cid), site.camp())) is Room
    site.w.clock.advance(10)
    site.rows(1)
    site.until(site.queued, "another block for it")
    site.tick(2)
    assert site.counts() == {"done": 1, "backlog": 1} and not [c for c in node.commands.values() if c.proc.poll() is None]
    site.up(1)
    site.until(lambda: site.counts() == {"done": 2}, "both done")


# ---- blocks that come to nothing -------------------------------------------------------------------------------------

def _dies(site) -> None:
    """The queued block starts, and its job ends before its node program has said anything."""
    native = site.queued()[0]
    site.sched.set(native, state="RUNNING", start_time=site.w.clock.t)
    site.tick()
    site.w.clock.advance(20)
    site.end(native, "FAILED")


def _mute(site) -> None:
    """The queued block starts on a node that cannot reach the exchange: its program comes up, writes that it is there,
    and ends the job once it has had nothing to run for the block's idle time."""
    native = site.queued()[0]
    assert not site.ex.start(site.w, hosts=("node-1",), native=native, skip=(0,))
    node = blind_to_strangers(
        counterpart.Node(**counterpart.parse_args(site.ex.started[-1][1:]), host="node-1", clock=site.w.clock))
    site.tick(2)
    _idle_out(site, node, look=node.tick)
    counterpart.keep_time(node)   # says why it ended
    site.end(native)


def _unreached(site) -> None:
    """The queued block starts and says so, and then no command gets to it: it goes once it has been idle."""
    node = site.start()
    site.ex.dead.add(node.id)
    site.until(lambda: node.id in [r["lead_agent"] for r in site.blocks()], "its start heard")
    site.tick(3)
    _idle_out(site, node)


def _nothing_to_run(site) -> None:
    """The queued block's rows are cancelled as it starts: it says it started, and goes with nothing to run."""
    for b in site.led.batches():
        asyncio.run(server._cancel(site.app, b["id"], "abort"))
    node = site.start()
    site.until(lambda: node.id in [r["lead_agent"] for r in site.blocks()], "its start heard")
    _idle_out(site, node)


def _no_longer_needed(site) -> None:
    """The queued block's rows are cancelled, and it is taken out of the queue again."""
    for b in site.led.batches():
        asyncio.run(server._cancel(site.app, b["id"], "abort"))
    site.tick(2)
    site.w.clock.advance(site.camp()["max_idletime_s"] + 1)
    site.until(lambda: not site.queued(), "cancelled")


def _in_a_row(site, how, n) -> None:
    """The next `n` blocks, one after another, each as `how` has it."""
    for _ in range(n):
        site.until(site.queued, "a block submitted")
        ended = len(site.blocks(*JOB_ENDED))
        how(site)
        site.until(lambda ended=ended: len(site.blocks(*JOB_ENDED)) == ended + 1, "its end seen")


def _resume(site) -> None:
    out = asyncio.run(server._open_campaign(site.app, campaign_id=site.cid, confirm_spend=True))
    assert out.phase == "open", out


@pytest.fixture
def at_once(site):
    """No rest between two submits, and a silent block's files read at once."""
    site.mp.setattr(counterpart_pool, "REST_S", 0.0)
    site.mp.setattr(counterpart_pool, "FULL_S", 0.0)
    site.mp.setattr(counterpart_pool, "SILENT_S", 0.0)


@pytest.mark.slow
@pytest.mark.parametrize(("how", "why"), [(_mute, "could not reach the Academy exchange"),
                                          (_unreached, "could not reach the Academy exchange")])
def test_three_blocks_that_ran_and_took_no_chunk_pause_the_campaign(site, scheduler, at_once, how, why):
    """That their program started, or even said so, does not make them blocks that work."""
    site.open({"max_blocks": 1})
    site.rows(2)
    _in_a_row(site, how, 3)
    site.until(lambda: site.camp()["state"] != "open", "paused")
    assert site.camp()["state"] == "paused" and "3 blocks in a row" in site.camp()["pause_reason"]
    assert why in site.camp()["pause_reason"], site.camp()["pause_reason"]
    assert len(site.blocks()) == 3 and site.counts() == {"backlog": 2}


@pytest.mark.slow
def test_blocks_that_come_to_nothing_beside_one_that_works_stop_the_submits_and_not_the_campaign(site, at_once):
    site.open()
    site.rows(8, HELD)
    good, = site.up(1)
    site.until(lambda: site.counts().get("in_flight"), "rows on the first block")
    _in_a_row(site, _dies, 3)
    site.tick(6)
    assert len(site.blocks()) == 4 and site.camp()["state"] == "open"
    said = asyncio.run(server._status(site.app, site.cid)).notice or ""
    assert "no more are submitted" in said and "before it said it had started" in said, said
    _go(site)   # the one that works goes on with the rows it has time for
    site.until(lambda: site.counts() == {"done": 8}, "all done on it")
    site.rows(1, "sleep 60")
    site.until(lambda: site.counts().get("in_flight"), "one more on it")
    site.end(good.native, "PREEMPTED")
    site.rows(1)
    site.until(lambda: site.camp()["state"] != "open", "paused")
    assert "3 blocks in a row" in site.camp()["pause_reason"] and len(site.blocks()) == 4


@pytest.mark.slow
@pytest.mark.parametrize("started", [False, True])
def test_a_queue_that_takes_one_block_at_a_time_does_not_pause_the_campaign(site, at_once, started):
    """A refusal beside a block that is queued, or not heard yet, is no word on the pool: that block keeps its place."""
    site.open()
    site.rows(8, HELD)
    site.until(site.queued, "a block submitted")
    good = site.queued()[0]
    site.sched.knob(refuse=True)
    if started:
        site.sched.set(good, state="RUNNING", start_time=site.w.clock.t)   # its node program is not up yet
    for n in range(4):
        site.sched.knob(refuse=True)   # (the next one only)
        site.until(lambda n=n: len(site.blocks("refused")) > n, "refused again")
    assert site.camp()["state"] == "open" and site.sched.job(good)["state"] == ("RUNNING" if started else "PENDING")
    assert "refused while another" in (asyncio.run(server._status(site.app, site.cid)).notice or "")
    site.start(good)
    _go(site)
    site.until(lambda: site.counts() == {"done": 8}, "all done on it")


@pytest.mark.slow
def test_one_more_block_is_not_asked_for_at_once_where_the_queue_took_no_more(site, at_once):
    site.mp.setattr(counterpart_pool, "FULL_S", 600.0)
    site.open()
    site.rows(8, HELD)
    site.until(site.queued, "a block submitted")
    site.sched.knob(refuse=True)
    site.until(lambda: site.blocks("refused"), "one refused")
    site.tick(5)
    assert len(site.blocks()) == 2
    _dies(site)   # with none left there is room again
    site.until(site.queued, "another at once")


def _channel_fails(site, how) -> None:
    """From now on the login channel fails as a block's script is written (`write`), or as its submit is sent
    (`submit`); or the facility has no room for the script (`quota`)."""
    real = sched_channel._login

    async def login(app, cmd):
        if how == "write" and "HPCB_JOB_SH" in cmd:
            raise ConnectionError("the connection was reset")
        if how == "submit" and "HPCB_SUBMIT_RC" in cmd:
            return outcomes._never_sent_outcome(app)
        if how == "quota" and "HPCB_JOB_SH" in cmd:
            return ShellOutcome(phase="complete", block_state="warm", exit_code=0, stdout="HPCB_WRITE_FAILED Disk quota exceeded\n")
        return await real(app, cmd)
    site.mp.setattr(sched_channel, "_login", login)


@pytest.mark.slow
@pytest.mark.parametrize("how", ["write", "submit"])
def test_trouble_of_the_login_channel_is_no_word_on_the_pool(site, at_once, how):
    site.open()
    site.rows(1)
    site.until(site.queued, "a block submitted")
    good = site.queued()[0]
    site.rows(7)
    _channel_fails(site, how)
    site.until(lambda: len(site.blocks("refused")) >= 4, "tried again and again")
    assert site.camp()["state"] == "open" and site.sched.job(good)["state"] == "PENDING"


@pytest.mark.slow
def test_a_facility_with_no_room_for_a_blocks_script_pauses_the_campaign(site, at_once):
    site.open()
    site.rows(1)
    _channel_fails(site, "quota")
    site.until(lambda: site.camp()["state"] != "open", "paused")
    assert "Disk quota exceeded" in site.camp()["pause_reason"] and len(site.blocks()) == 3


@pytest.mark.slow
def test_a_drain_cancels_the_blocks_in_the_queue_though_rows_are_out(site):
    """It admits nothing more, so nothing would run on them."""
    site.open()
    site.rows(8, HELD)
    site.until(lambda: len(site.queued()) == 2, "two blocks")
    first, second = site.queued()
    site.start(first)
    site.until(lambda: site.counts().get("in_flight"), "rows out")
    site.cancel("drain")
    site.until(lambda: site.sched.job(second)["state"] == "CANCELLED", "the queued one cancelled")
    assert site.sched.job(first)["state"] == "RUNNING"
    out = site.counts()["in_flight"]
    _go(site)
    site.until(lambda: site.counts().get("done") == out, "what was out done")


@pytest.mark.slow
def test_two_blocks_at_a_time_that_come_to_nothing_stop_at_three(site, at_once):
    """The second of a pair is still queued when the first ends, and has its turn: it may be one that works."""
    site.open()
    site.rows(8)
    for n in range(3):
        site.until(lambda: len(site.queued()) == 2, "two blocks submitted")
        _dies(site)
        site.until(lambda n=n: len(site.blocks("failed")) == n + 1, "its end seen")
    site.tick(5)
    assert len(site.blocks()) == 4 and site.camp()["state"] == "open" and len(site.queued()) == 1
    _dies(site)
    site.until(lambda: site.camp()["state"] != "open", "paused")
    assert len(site.blocks()) == 4 and "blocks in a row" in site.camp()["pause_reason"]


@pytest.mark.slow
@pytest.mark.parametrize("how", [_nothing_to_run, _no_longer_needed])
def test_a_block_that_had_nothing_to_run_or_was_cancelled_did_not_come_to_nothing(site, at_once, how):
    site.open({"max_blocks": 1})
    for _ in range(3):
        site.rows(1)
        _in_a_row(site, how, 1)
    site.rows(1)
    site.up(1)
    site.until(lambda: site.counts().get("done") == 1, "the row done")
    assert site.camp()["state"] == "open"


@pytest.mark.slow
def test_a_block_that_took_a_chunk_ends_the_row_of_those_that_came_to_nothing(site, at_once):
    site.open({"max_blocks": 1})
    site.rows(1)
    _in_a_row(site, _dies, 2)
    node, = site.up(1)
    site.until(lambda: site.counts() == {"done": 1}, "the row done")
    site.end(node.native, "PREEMPTED")
    site.rows(1)
    _in_a_row(site, _dies, 2)
    site.up(1)
    site.until(lambda: site.counts() == {"done": 2}, "both done")
    assert len(site.blocks()) == 6 and site.camp()["state"] == "open"


@pytest.mark.slow
def test_a_block_whose_ticket_never_came_back_took_its_chunk_all_the_same(site, at_once):
    """Its files say so, however it ends."""
    site.open({"max_blocks": 1})
    bid = site.rows(1)
    _in_a_row(site, _dies, 2)
    site.until(site.queued, "a block submitted")
    node = site.start(site.queued()[0])
    site.ex.deaf = True
    site.until(lambda: site.attempts(bid) and (site.attempts(bid)[0] / "rc").exists(), "the row run")
    site.end(node.native, "NODE_FAIL")
    site.until(lambda: site.counts() == {"done": 1}, "read from its files")
    site.ex.deaf = False
    site.rows(1)
    _in_a_row(site, _dies, 1)
    site.up(1)
    site.until(lambda: site.counts() == {"done": 2}, "both done")
    assert site.camp()["state"] == "open"


@pytest.mark.slow
def test_a_resume_starts_the_count_again_and_what_ended_unseen_still_counts(site, at_once):
    """What each block came to is on the record: a server that knows nothing of them counts the same."""
    site.open({"max_blocks": 1})
    site.rows(1)
    _in_a_row(site, _dies, 3)
    site.until(lambda: site.camp()["state"] != "open", "paused")
    _resume(site)
    _in_a_row(site, _dies, 2)
    site.until(lambda: site.queued(), "a third one")
    assert site.camp()["state"] == "open" and len(site.blocks()) == 6
    work_queue._queue(site.app, site.cid).backend = CounterpartPoolBackend(site.camp())
    _in_a_row(site, _dies, 1)
    site.until(lambda: site.camp()["state"] != "open", "paused again")
    assert "3 blocks in a row" in site.camp()["pause_reason"] and len(site.blocks()) == 6


@pytest.mark.slow
def test_a_block_that_came_to_nothing_is_not_replaced_at_once(site):
    site.open({"max_blocks": 1})
    site.rows(1)
    _in_a_row(site, _dies, 1)
    site.tick(5)
    assert len(site.blocks()) == 1 and site.camp()["state"] == "open"
    said = asyncio.run(server._status(site.app, site.cid)).notice or ""
    assert "before it said it had started" in said, said
    site.pool.rest_until = 0.0
    site.up(1)
    site.until(lambda: site.counts() == {"done": 1}, "the row done")


# ---- what comes back whole -------------------------------------------------------------------------------------------

@pytest.mark.slow
def test_64_rows_that_say_more_than_a_poll_carries_come_back_whole(site, scheduler):
    """Each row prints 200 bytes, so its result line is longer and the chunk's output far over the 8000 characters one
    answer of the node carries."""
    site.mp.setattr(counterpart_pool.CounterpartPoolBackend, "_wants_a_block", _one_block)
    site.open({"workers_per_node": 1})
    bid = site.rows(64, "printf '%0200d' {x}")
    site.up(1)
    site.until(lambda: site.counts() == {"done": 64}, "the rows done", timeout_s=300)
    rows = site.led.tasks(bid, limit=100)
    assert {t["rc"] for t in rows} == {0}
    assert [t["tail"].strip() for t in rows] == [f"{i:0200d}" for i in range(64)]
    kept = [p.stat().st_size for p in Path(site.w.home).parent.rglob("chunks/*.out")]
    assert max(kept, default=0) > 8000 and len(kept) < 32   # (a slow machine's chunks are smaller)


PER_NODE = {"pbs": 1, "slurm": 4}   # what a whole node counts for: a node, or its cores (tests.fake_sched)


def _one_block(self, led, rec, live):
    return not live


def one_block(site, n=1, command="echo {x}", **kw) -> tuple[str, object]:
    """A campaign with one block, up, and `n` rows given to it. The batch, the block's Node."""
    site.mp.setattr(counterpart_pool.CounterpartPoolBackend, "_wants_a_block", _one_block)
    site.open()
    bid = site.rows(n, command, **kw)
    return bid, site.up(1)[0]


HELD = "while [ ! -e @/go ]; do sleep 0.05; done; echo {x}"   # a row that runs until the test lets it end


# ---- the end of a campaign -------------------------------------------------------------------------------------------

@pytest.mark.slow
def test_an_abort_ends_the_running_block_the_queued_one_and_the_one_whose_submit_was_never_answered(site, scheduler):
    site.open({"max_blocks": 3})
    bid = site.rows(6, "sleep 60")
    site.up(1)
    site.until(lambda: site.counts().get("in_flight"), "a row out")
    site.until(site.queued, "a second block")
    site.sched.knob(no_receipt=True)
    site.until(lambda: len(site.sched.jobs()) == 3, "a third job, whose id nobody heard")
    site.until(lambda: "submit_unknown" in site.states() or len(site.blocks("queued")) == 2, "its row says so")
    out = site.cancel("abort")
    assert out.status in ("draining", "down")
    site.until(lambda: site.camp()["state"] == "closed", "the campaign closed")
    assert not [j for j in site.sched.jobs().values() if j["state"] in ("PENDING", "RUNNING")]
    site.meter()
    assert set(site.states()) == {"cancelled"} and not site.led.campaign_holding(site.cid)
    assert set(site.results(bid).values()) == {"cancelled"}


def test_a_cancel_the_scheduler_did_not_take_is_never_said_to_have_gone(site, scheduler):
    site.open()
    site.rows(2, "sleep 60")
    site.up(1)
    command = "scancel" if scheduler == "slurm" else "qdel"
    site.sched.knob(down=[command])
    pool = work_queue._pool(site.app, site.camp())
    ended = asyncio.run(pool.end(site.app, site.camp()))
    assert ended.went == "none" and "contact the scheduler" in ended.said
    assert not any(b["cancel_requested"] for b in site.blocks())
    site.sched.knob(down=[])
    assert asyncio.run(pool.end(site.app, site.camp())).went == "sent"


@pytest.mark.parametrize("cancel", ["the scheduler does not take it", "no answer comes back"])
def test_an_abort_says_its_blocks_are_cancelled_only_where_the_scheduler_took_the_cancel(site, scheduler, cancel):
    site.open()
    site.rows(2, "sleep 60")
    site.up(1)
    real, silent = sched_channel._login, [cancel == "no answer comes back"]

    async def login(app, cmd):
        if sched_channel.CANCEL_BEGIN in cmd and silent[0]:
            return ShellOutcome(phase="running", block_state="warm", task_id="t-1", notice="no answer yet")
        return await real(app, cmd)

    site.mp.setattr(sched_channel, "_login", login)
    if not silent[0]:
        site.sched.knob(down=["scancel" if scheduler == "slurm" else "qdel"])
    out = site.cancel("abort")
    assert (out.status, out._went) == ("draining", "maybe" if silent[0] else "none"), out
    assert ("may not all be cancelled" if silent[0] else "jobs not cancelled") in out.notice, out.notice
    assert "jobs cancelled" not in out.notice and "call cancel(" in out.notice, out.notice
    silent[0] = False
    site.sched.knob(down=[])
    out = site.cancel("abort")
    assert out._went == "sent" and "jobs cancelled" in out.notice, out


@pytest.mark.slow
@pytest.mark.parametrize("history", [True, False])
def test_a_block_the_reading_after_its_cancel_read_keeps_what_that_reading_said(site, scheduler, history):
    """The cancel's own list only says that the job is gone; the accounting, where it answers, says how and for what."""
    site.open()
    site.rows(1)
    site.until(site.queued, "a block submitted")
    if not history:
        site.sched.knob(**({"hide_sacct": site.queued()} if scheduler == "slurm" else {"no_history": True}))
    asyncio.run(work_queue._pool(site.app, site.camp()).end(site.app, site.camp()))
    row, = site.blocks()
    hold = governance.job_hold(row)
    if history:
        assert (row["state"], row["charged"], hold) == ("cancelled", 0, 0) and row["meter_source"] != "unlisted"
    else:
        assert (row["state"], row["meter_source"], hold) == ("ended", "unlisted", row["worst_case"])


@pytest.mark.slow
@pytest.mark.parametrize("whose", ["the block's", "another job's"])
def test_an_abort_looks_for_a_block_its_record_calls_over_by_its_name_never_by_its_id(site, scheduler, whose):
    """The scheduler lists the id again: the block was there after all, or the id is somebody else's job now."""
    site.open()
    site.rows(1)
    site.until(site.queued, "a block submitted")
    row, = site.blocks()
    site.led.update_job(row["id"], state="ended", ended_at=site.w.clock.t)
    if whose == "another job's":
        site.sched.set(row["native_id"], name="somebody-elses")
    asyncio.run(work_queue._pool(site.app, site.camp()).end(site.app, site.camp()))
    assert site.queued() == ([] if whose == "the block's" else [str(row["native_id"]).split(".")[0]])


@pytest.mark.slow
def test_an_abort_keeps_what_was_finished_when_the_blocks_end(site):
    """Two rows run at once; one is done, and its result only in its files, when the abort's cancel ends the block."""
    bid, node = one_block(site, 2, "[ {x} = 0 ] && exit 0; sleep 60")
    site.until(lambda: len(site.attempts(bid)) == 2, "both started")
    _wait(lambda: any((a / "rc").exists() for a in site.attempts(bid)))
    site.ex.dead.add(node.id)   # and the exchange carries nothing any more
    site.cancel("abort")
    kill(node)
    site.until(lambda: site.camp()["state"] == "closed", "the campaign closed")
    assert site.results(bid) == {0: "done", 1: "cancelled"}


def _beside_the_owner(site) -> None:
    """From here on the calls are another server's, and the campaign's own still runs."""
    site.restart()
    site.led.pid_alive = lambda pid: True


@pytest.mark.slow
@pytest.mark.parametrize("who", ["its own server", "the next server", "a server beside its own"])
def test_an_abort_that_reads_all_its_rows_left_settles_them_and_is_down_in_that_call(site, who):
    """One row is done and the other cut off, both told by their files alone."""
    bid, node = one_block(site, 2, "[ {x} = 0 ] && exit 0; sleep 60")
    site.until(lambda: len(site.attempts(bid)) == 2, "both started")
    _wait(lambda: any((a / "rc").exists() for a in site.attempts(bid)))
    site.ex.dead.add(node.id)
    kill(node)
    site.mp.setattr(counterpart_pool, "WAIT_S", 60.0)   # (a loaded machine reads slowly)
    if who == "the next server":
        site.restart()
    elif who == "a server beside its own":
        _beside_the_owner(site)
    out = site.cancel("abort")
    assert (out.status, site.camp()["state"]) == ("down", "closed")
    assert site.results(bid) == {0: "done", 1: "cancelled"}


@pytest.mark.slow
@pytest.mark.parametrize("who", ["its own server", "a server beside its own"])
@pytest.mark.parametrize("read", ["fails once", "is slow", "takes one chunk at a time"])
def test_an_abort_whose_blocks_went_long_after_it_still_reads_what_they_had_finished(site, read, who):
    """The job was slow to exit, or nobody looked for a while: the time for the files is not over before they could be
    read. One row is done, by its files alone."""
    if read == "takes one chunk at a time":
        site.mp.setattr(counterpart_pool.chunk_evidence, "CHUNKS_A_READ", 1)
    bid, node = one_block(site, 2, "[ {x} = 1 ] && exit 0; sleep 60")
    site.until(lambda: len(site.attempts(bid)) == 2, "both started")
    _wait(lambda: any((a / "rc").exists() for a in site.attempts(bid)))
    site.ex.dead.add(node.id)
    cold = {"is": read == "fails once"}
    _reads(site, cold)
    site.sched.knob(cancel_lag=1000)   # the scheduler took the cancel, and lists the job as ending
    assert site.cancel("abort").status == "draining" and site.counts() == {"in_flight": 2}
    if who == "a server beside its own":
        _beside_the_owner(site)
    site.w.clock.advance(counterpart_pool.ABORT_READ_S + 100)
    kill(node)
    site.sched.set(node.native, state="CANCELLED", end_time=site.w.clock.t, cancel_reads=0)
    if read == "is slow":
        real = counterpart_pool.chunk_evidence.read

        async def slowly(app, asks):
            await asyncio.sleep(1.0)
            return await real(app, asks)
        site.mp.setattr(counterpart_pool.chunk_evidence, "read", slowly)
        site.mp.setattr(counterpart_pool, "WAIT_S", 0.2)
        site.mp.setattr(counterpart_pool, "FILES_EVERY_S", 0.0)
        assert site.cancel("abort").status == "draining"   # (its blocks were only now seen to be gone)
        site.w.clock.advance(counterpart_pool.ABORT_READ_S + 1)   # …and nobody came back in time
    for _ in range(3):
        if (out := site.cancel("abort")).status == "down":
            break
        cold["is"] = False
        site.mp.setattr(counterpart_pool, "FILES_EVERY_S", 0.0)
    assert (out.status, site.camp()["state"]) == ("down", "closed")
    assert site.results(bid) == {0: "cancelled", 1: "done"}


@pytest.mark.slow
@pytest.mark.parametrize("who", ["its own server", "a server beside its own"])
def test_an_abort_whose_files_cannot_be_read_ends_when_its_time_for_them_is_over(site, who):
    """Counted from the abort, whichever server asks and however often."""
    bid, node = one_block(site, 2, HELD)
    site.until(lambda: len(site.attempts(bid)) == 2, "both started")
    site.ex.dead.add(node.id)
    kill(node)
    _reads(site, {"is": True})
    if who == "a server beside its own":
        _beside_the_owner(site)
    for _ in range(3):
        assert site.cancel("abort").status == "draining" and site.counts() == {"in_flight": 2}
        site.w.clock.advance(counterpart_pool.ABORT_READ_S / 3 - 1)
    assert site.cancel("abort").status == "draining"
    site.w.clock.advance(4)
    assert site.cancel("abort").status == "down"
    assert site.camp()["state"] == "closed" and site.results(bid) == {0: "cancelled", 1: "cancelled"}


@pytest.mark.slow
def test_what_a_campaign_cost_is_the_schedulers_figure_and_0_when_no_block_ran(site, scheduler):
    site.open()
    site.rows(1)
    site.until(site.queued, "a block submitted")
    site.cancel("abort")
    site.until(lambda: site.camp()["state"] == "closed", "closed")
    site.meter()
    assert governance.campaign_spend(site.led, site.camp()).held == 0
    site.open()
    site.rows(1)
    node, = site.up(1)
    site.until(lambda: site.counts() == {"done": 1}, "the row done")
    site.w.clock.advance(600)
    site.end(node.native)
    site.cancel("abort")
    site.until(lambda: site.camp()["state"] == "closed", "closed")
    row, = site.blocks()
    ran = site.sched.job(node.native)["elapsed"]
    assert ran >= 600 and row["ended_at"] is not None
    assert row["charged"] == pytest.approx(row["rate"] * ran / HOUR * PER_NODE[scheduler], rel=1e-3)
    spend = governance.campaign_spend(site.led, site.camp())
    assert (spend.spent, spend.held) == (row["charged"], row["charged"])


@pytest.mark.slow
def test_a_campaign_runs_on_after_a_teardown_that_keeps_it(site):
    """It asks first, and ends nothing meanwhile. Kept, the endpoint and its login node's things go; the blocks are jobs
    of their own, and what they do is still read."""
    bid, node = one_block(site, 2, HELD)
    site.until(lambda: len(site.attempts(bid)) == 2, "both started")
    eid = site.app.state.endpoint_id
    st = asyncio.run(server._teardown_endpoint(site.app))
    assert (st.status, st.endpoint_id) == ("needs_confirmation", eid) and 'campaigns="keep"' in st.notice, st
    assert site.camp()["state"] == "open" and site.states() == ["running"] and site.app.state.endpoint_id == eid
    assert site.sched.job(node.native)["state"] == "RUNNING"
    assert not [c for c in site.sched.calls() if c[0] in ("scancel", "qdel")]
    st = asyncio.run(server._teardown_endpoint(site.app, campaigns="keep"))
    assert st.status == "draining" and "qdel 1001" in (st.notice or "")
    assert site.camp()["state"] == "paused" and site.states() == ["running"]
    assert site.sched.job(node.native)["state"] == "RUNNING"
    _go(site)
    _wait(lambda: all((a / "rc").exists() for a in site.attempts(bid)))
    site.restart()
    site.until(lambda: site.counts() == {"done": 2}, "the rows done")


@pytest.fixture
def torn(site):
    """Each time an endpoint is stood up from here on."""
    up = []
    _can_be_torn_down(site, up)
    return up


@pytest.mark.slow
@pytest.mark.parametrize("what", ["teardown", "drain"])
def test_a_block_being_made_ready_is_not_submitted_after_the_campaign_was_paused(site, scheduler, torn, what):
    """It is paused, by a teardown that keeps it or by a drain, between the look at what a block needs and its
    reservation: no job goes out, and nothing stands an endpoint up again."""
    site.open({"max_blocks": 1})
    site.rows(2)
    real = stewards.make_ready

    async def go():
        reached, on = asyncio.Event(), asyncio.Event()

        async def held(app, **kw):
            reached.set()
            await on.wait()
            return await real(app, **kw)
        site.mp.setattr(stewards, "make_ready", held)

        async def ticks():
            while not reached.is_set():
                await work_queue.tick(site.app, site.cid)
                await asyncio.sleep(0.01)
        passes = asyncio.create_task(ticks())
        await asyncio.wait_for(reached.wait(), 20)
        torn.clear()
        call = asyncio.create_task(server._teardown_endpoint(site.app, campaigns="keep") if what == "teardown"
                                   else server._cancel(site.app, site.cid, "drain"))
        await asyncio.wait({call}, timeout=1.0)
        on.set()
        out = await asyncio.wait_for(call, 30)
        await passes
        for _ in range(20):
            await asyncio.sleep(0.02)
        return out
    out = asyncio.run(go())
    assert out.status in ("down", "draining"), out
    assert site.camp()["state"] == "paused" and not site.sched.submitted() and not site.blocks(*JOB_LIVE)
    assert not torn and (what == "drain" or site.app.state.endpoint_id is None)


@pytest.mark.slow
@pytest.mark.parametrize("while_", ["look", "make_ready"])
def test_no_block_goes_out_on_the_yes_of_a_client_that_left_meanwhile(site, scheduler, while_):
    """The campaign's client leaves while a pass waits, on what its blocks did or on what a new one needs: none is
    reserved or submitted, the new one's mailbox is ended, and the campaign pauses."""
    session = Core(site.app)
    site.app = site.app.for_client(session.new_client())
    site.open({"max_blocks": 1})
    site.rows(2)
    client, site.app = site.app.client, session.app
    owner = stewards if while_ == "make_ready" else CounterpartPoolBackend
    real, made = getattr(owner, while_), []

    async def leaves(*a, **kw):
        made.append(await real(*a, **kw))
        session.release_client(client)
        return made[-1]
    site.mp.setattr(owner, while_, leaves)
    before = list(site.ex.ended)
    site.tick(4)
    assert made and client not in site.app.clients
    assert site.camp()["state"] == "paused" and not site.sched.submitted() and not site.blocks()
    assert site.ex.ended == before + ([made[0].mailbox] if while_ == "make_ready" else []), "none made for nothing"


@pytest.mark.slow
def test_nothing_of_the_pool_stands_an_endpoint_up_after_a_teardown(site, torn):
    """A chunk is out and its block ends; rows wait. What needs the login node cannot be done now, and is once there is
    an endpoint again."""
    bid, node = one_block(site, 2, HELD)
    site.until(lambda: len(site.attempts(bid)) == 2, "both started")
    asyncio.run(server._teardown_endpoint(site.app, campaigns="keep"))
    torn.clear()
    site.ex.dead.add(node.id)
    _go(site)
    _wait(lambda: all((a / "rc").exists() for a in site.attempts(bid)))
    site.end(node.native)
    site.mp.setattr(counterpart_pool, "SILENT_S", 0.0)
    for _ in range(6):
        site.w.clock.advance(30)
        site.tick()
    assert not torn and site.app.state.endpoint_id is None
    assert site.counts() == {"in_flight": 2}
    site.restart()
    site.until(lambda: site.counts() == {"done": 2}, "read once there is an endpoint again")


@pytest.mark.slow
@pytest.mark.parametrize("taken", [True, False])
def test_a_teardown_that_keeps_a_campaign_cancels_its_blocks_still_in_the_queue(site, scheduler, torn, taken):
    """Nothing would run on them. A cancel that the scheduler does not take is said, with the job that is left."""
    site.open()
    site.rows(4, HELD)
    node, = site.up(1)
    site.until(site.queued, "a second block")
    waiting, = site.queued()
    cancel = "scancel" if scheduler == "slurm" else "qdel"
    site.sched.knob(down=[] if taken else [cancel])
    st = asyncio.run(server._teardown_endpoint(site.app, campaigns="keep"))
    assert st.status == "draining" and f"{cancel} {node.native}" in (st.notice or ""), st
    assert site.sched.job(node.native)["state"] == "RUNNING"
    assert (site.sched.job(waiting)["state"] == "PENDING") is not taken
    named = re.search(rf"\b{re.escape(waiting)}\b", st.notice or "")
    assert (named is None) is taken, st.notice
    assert site.camp()["state"] == "paused" and not torn
    _go(site)


# ---- a server that takes over ----------------------------------------------------------------------------------------

@pytest.mark.slow
@pytest.mark.parametrize("then", ["up", "exchange down at first", "ended meanwhile"])
def test_another_server_takes_the_rows_up_where_the_first_left_them(site, scheduler, then):
    bid, node = one_block(site, 2, HELD)
    site.until(lambda: len(site.attempts(bid)) == 2, "both started")
    site.restart()
    if then == "exchange down at first":
        site.ex.dead.add(node.id)
        site.tick(4)
        assert site.counts() == {"in_flight": 2}
        site.ex.dead.clear()
    _go(site)
    if then == "ended meanwhile":
        _wait(lambda: all((a / "rc").exists() for a in site.attempts(bid)))
        site.end(node.native)
    site.until(lambda: site.counts() == {"done": 2}, "the rows done")
    assert len(site.attempts(bid)) == 2 and [r["attempt"] for r in site.led.tasks(bid)] == [1, 1]


@pytest.mark.slow
def test_a_hand_over_whose_answer_was_lost_is_found_by_the_next_server(site):
    """The node took the chunk, the answer was lost, and the server that asked is gone with the chunk's script."""
    _bid, _node = one_block(site, 2, "echo {x}")
    site.until(lambda: site.counts() == {"done": 2}, "the first rows done")
    site.ex.deaf, site.ex.heals_on_reconnect = True, False   # each call is carried out, and no answer comes back
    more = site.rows(2, HELD)
    site.until(lambda: len(site.attempts(more)) == 2, "both started, unheard")
    assert not any(c.ticket for c in site.pool.out.values())
    site.restart()
    site.ex.deaf = False
    site.tick(3)
    _go(site)
    site.until(lambda: site.counts() == {"done": 4}, "the rows done")
    assert len(site.attempts(more)) == 2


@pytest.mark.slow
def test_a_hand_over_that_never_got_there_is_made_again_by_the_next_server_and_runs_once(site):
    bid, node = one_block(site, 1)
    site.until(lambda: site.counts() == {"done": 1}, "the first row done")
    site.ex.dead.add(node.id)
    more = site.rows(2)
    site.until(lambda: site.counts().get("in_flight") == 2 and any(c.asked for c in site.pool.out.values()), "asked")
    site.restart()
    site.ex.dead.clear()
    site.until(lambda: site.counts() == {"done": 1, "backlog": 2}, "the node says it never had them")
    assert site.camp()["pause_reason"] == "restart" and not site.attempts(more)   # as any campaign with rows to send
    asyncio.run(server._open_campaign(site.app, campaign_id=site.cid, confirm_spend=True))
    site.until(lambda: site.counts() == {"done": 3}, "the rows done")
    assert len(site.attempts(more)) == 2 and [len(set(t["job_id"] for t in site.led.tasks(b))) for b in (bid, more)]


@pytest.mark.slow
@pytest.mark.parametrize("how", ["never asked", "asked, and it never got there"])
def test_a_chunk_that_reaches_its_block_too_late_to_end_there_goes_back(site, how):
    """It was admitted with the time it may take, and the call to its node came long after."""
    _bid, node = one_block(site, 1)
    site.until(lambda: site.counts() == {"done": 1}, "the first row done")
    late = HOUR - 120.0
    if how == "never asked":
        real, slept = CounterpartPoolBackend._hand_over, []

        async def asleep(self, app, c):   # this machine sleeps between the two
            if not slept:
                slept.append(c.key)
                site.w.clock.advance(late)
            await real(self, app, c)
        site.mp.setattr(CounterpartPoolBackend, "_hand_over", asleep)
        more = site.rows(1)
    else:
        site.ex.dead.add(node.id)
        more = site.rows(1)
        site.until(lambda: any(c.asked for c in site.pool.out.values()), "asked")
        site.w.clock.advance(late)
        site.ex.dead.clear()
    site.until(lambda: site.counts() == {"done": 1, "backlog": 1}, "back in the backlog")
    assert not site.attempts(more)
    site.end(node.native, "TIMEOUT")
    site.up(1)
    site.until(lambda: site.counts() == {"done": 2}, "done on the next block")
    assert len(site.attempts(more)) == 1


@pytest.mark.slow
def test_a_chunk_its_node_already_has_is_found_however_little_time_the_block_has_left(site):
    _bid, _node = one_block(site, 1)
    site.until(lambda: site.counts() == {"done": 1}, "the first row done")
    site.ex.deaf, site.ex.heals_on_reconnect = True, False
    more = site.rows(1, HELD)
    site.until(lambda: len(site.attempts(more)) == 1, "started, unheard")
    site.w.clock.advance(HOUR - 120.0)
    site.ex.deaf = False
    site.until(lambda: any(c.ticket for c in site.pool.out.values()), "found")
    _go(site)
    site.until(lambda: site.counts() == {"done": 2}, "the row done")
    assert len(site.attempts(more)) == 1


@pytest.mark.slow
def test_a_server_that_dies_as_it_records_a_chunk_leaves_its_id_on_all_its_rows_or_on_none(site):
    first = _several_a_chunk(site)
    site.led._con.execute("create temp trigger dies before update of task_id on main.task when new.idx = 2 and "
                          "new.task_id is not null begin select raise(abort, 'the server dies here'); end")
    with contextlib.suppress(sqlite3.Error):
        site.rows(4)
        site.tick()
    bid, = {b["id"] for b in site.led.batches()} - {first}
    rows = site.led.tasks(bid)
    assert [t["state"] for t in rows] == ["in_flight"] * 4 and len({t["chunk"] for t in rows}) == 1
    assert len({t["task_id"] for t in rows}) == 1
    site.restart()
    site.until(lambda: site.counts() == {"done": 1, "backlog": 4}, "all of them back")
    assert not site.attempts(bid)


@pytest.mark.slow
@pytest.mark.parametrize("there", [False, True])
def test_a_chunk_with_its_id_on_one_row_only_is_one_chunk_all_the_same(site, there):
    """No row of it is lost: its node says that it never had it, or gives all of its results."""
    _several_a_chunk(site)
    node, = site.ex.nodes.values()
    if there:
        site.ex.deaf, site.ex.heals_on_reconnect = True, False
    else:
        site.ex.dead.add(node.id)
    bid = site.rows(3, HELD)
    site.until(lambda: any(c.asked for c in site.pool.out.values()) and (not there or site.attempts(bid)), "asked")
    site.restart()
    for t in site.led.tasks(bid)[1:]:
        site.led.set_task_id(bid, t["idx"], t["attempt"], "")
    site.ex.deaf = False
    site.ex.dead.clear()
    _go(site)
    site.until(lambda: site.counts() == ({"done": 4} if there else {"done": 1, "backlog": 3}), "settled as one")
    assert len(site.attempts(bid)) == (3 if there else 0)


@pytest.mark.slow
def test_a_chunk_that_was_never_sent_is_not_written_down_as_sent_by_a_server_that_fails_to_put_it_back(site):
    _several_a_chunk(site)
    node, = site.ex.nodes.values()
    site.ex.dead.add(node.id)
    bid = site.rows(2)
    site.until(lambda: site.counts().get("in_flight") == 2, "admitted")
    for t in site.led.tasks(bid):
        site.led.set_task_id(bid, t["idx"], t["attempt"], "")
    site.restart()
    with site.mp.context() as mp:
        def busy(*a, **kw):
            raise sqlite3.OperationalError("database is locked")
        mp.setattr(type(site.led), "unsend", busy)
        for _ in range(3):
            with contextlib.suppress(sqlite3.Error):
                site.tick()
    assert not any(t["task_id"] for t in site.led.tasks(bid)) and site.counts() == {"done": 1, "in_flight": 2}
    site.restart()
    site.until(lambda: site.counts() == {"done": 1, "backlog": 2}, "back in the backlog")


def _several_a_chunk(site) -> str:
    """One block up, on which one row is done; the rows given to it next are one chunk. That first row's batch."""
    bid, _node = one_block(site, 1)
    site.until(lambda: site.counts() == {"done": 1}, "the first row done")
    site.mp.setattr(work_queue, "next_chunk", lambda _walls, *, window, backlog: max(1, backlog))
    return bid


# ---- a block that ends with chunks on it -----------------------------------------------------------------------------

@pytest.mark.slow
@pytest.mark.parametrize("state", ["CANCELLED", "PREEMPTED", "TIMEOUT"])
def test_a_block_ended_by_others_settles_its_rows_by_their_files(site, scheduler, state):
    """One row had finished, one had not: it is lost, and not run again, its batch not being idempotent."""
    bid, node = one_block(site, 2, "[ {x} = 0 ] || sleep 60; echo {x}")
    site.until(lambda: len(site.attempts(bid)) == 2, "both started")
    _wait(lambda: any((a / "rc").exists() for a in site.attempts(bid)))
    site.end(node.native, state)
    site.until(lambda: not site.counts().get("in_flight"), "the rows settled")
    assert site.results(bid) == {0: "done", 1: "lost"} and len(site.attempts(bid)) == 2


@pytest.mark.slow
def test_an_idempotent_batchs_lost_row_runs_again_on_another_block(site):
    bid, node = one_block(site, 1, "[ -e @/second ] || sleep 60; echo {x}", idempotent=True)
    site.until(lambda: len(site.attempts(bid)) == 1, "started")
    site.end(node.native, "PREEMPTED")
    (site.dir / "second").touch()
    site.up(1)
    site.until(lambda: site.counts() == {"done": 1}, "done on the second block")
    assert len(site.attempts(bid)) == 2 and site.led.tasks(bid)[0]["attempt"] == 2


@pytest.mark.slow
def test_a_result_written_just_before_the_job_ended_is_read_after_it(site):
    """The files are looked at before the scheduler's word and say `running`; the row then finishes, and the job ends."""
    bid, node = one_block(site, 1, HELD)
    site.until(lambda: len(site.attempts(bid)) == 1, "started")
    site.ex.dead.add(node.id)
    site.mp.setattr(counterpart_pool, "SILENT_S", 0.0)
    reads = _reads(site)
    site.until(lambda: len(reads) >= 2, "its files read while the block is silent")
    assert site.counts() == {"in_flight": 1}
    _go(site)
    _wait(lambda: (site.attempts(bid)[0] / "rc").exists())
    site.end(node.native)
    site.until(lambda: site.counts() == {"done": 1}, "done")


@pytest.mark.slow
def test_a_read_that_failed_proves_nothing_and_is_made_again(site):
    bid, node = one_block(site, 1, idempotent=True)
    site.until(lambda: len(site.attempts(bid)) == 1, "started")
    _wait(lambda: (site.attempts(bid)[0] / "rc").exists())
    cold = {"is": True}
    reads = _reads(site, cold)
    site.ex.dead.add(node.id)
    site.end(node.native)
    site.until(lambda: len(reads) >= 3, "three reads that failed")
    assert site.counts() == {"in_flight": 1} and site.blocks()[0]["state"] in JOB_ENDED
    assert "could not be read yet" in site.pool.status_words(site.app, site.camp(), [])
    cold["is"] = False
    site.until(lambda: site.counts() == {"done": 1}, "done")
    assert len(site.attempts(bid)) == 1


@pytest.mark.slow
@pytest.mark.parametrize("mode", [None, "abort"])
def test_rows_are_settled_by_what_they_left_where_the_blocks_own_directory_is_gone(site, mode):
    bid, node = one_block(site, 2, HELD)
    site.until(lambda: len(site.attempts(bid)) == 2, "both started")
    site.ex.dead.add(node.id)
    _go(site)
    _wait(lambda: all((a / "rc").exists() for a in site.attempts(bid)))
    site.end(node.native)
    where = Path(node_job._directory(site.app, site.blocks()[0]["id"]))
    where.rename(where.with_name("purged"))
    if mode:
        site.cancel(mode)
    site.until(lambda: site.counts() == {"done": 2}, "done")


@pytest.mark.slow
@pytest.mark.parametrize("what", ["one row's directory", "all there was"])
def test_rows_whose_files_cannot_be_read_keep_their_state_and_it_is_said_until_they_can(site, what):
    """The other chunk's files are read meanwhile, which says nothing of these. No pass reads them again at once."""
    bid, node = one_block(site, 2, HELD)
    site.until(lambda: len(site.attempts(bid)) == 2, "both started")
    site.ex.dead.add(node.id)
    _go(site)
    own = Path(node_job._directory(site.app, site.blocks()[0]["id"]))
    # both chunks have ended, and the node has kept what they said: it does so a moment after the rows' own `rc`, and
    # a file that came later would hold the results this test takes away
    _wait(lambda: sum("HPCB_RESULT " in said.read_text() for said in (own / "chunks").glob("*.out")) == 2)
    site.end(node.native)
    tasks = site.attempts(bid)[1].parents[1]
    gone = [tasks / "1"] if what == "one row's directory" else [tasks, own]
    for d in gone:
        d.rename(d.with_name(f"{d.name}.away"))
    if what == "one row's directory":
        gone[0].symlink_to(gone[0])   # a loop: whoever lists it gets an error that is not "no such directory"
        for said in (own / "chunks").glob("*.out"):   # …and its chunk was cut off before it could say how it ended
            said.write_text("")
    reads = _reads(site)
    site.until(lambda: reads and (len(gone) == 2 or site.counts().get("done") == 1), "read")
    out = {"in_flight": 2} if len(gone) == 2 else {"done": 1, "in_flight": 1}
    site.mp.setattr(counterpart_pool, "FILES_EVERY_S", 0.4)
    before, began = len(reads), time.monotonic()
    for _ in range(12):
        site.tick()
        assert site.counts() == out
        assert "could not be read yet" in site.pool.status_words(site.app, site.camp(), [])
    assert len(reads) - before <= (time.monotonic() - began) / 0.4 + 1
    if gone[0].is_symlink():
        gone[0].unlink()
    for d in gone:
        d.with_name(f"{d.name}.away").rename(d)
    site.until(lambda: site.counts() == {"done": 2}, "done")
    assert "could not be read yet" not in site.pool.status_words(site.app, site.camp(), [])


@pytest.mark.slow
def test_a_row_killed_on_a_block_that_runs_on_is_not_said_to_have_lost_its_block(site):
    bid, _node = one_block(site, 2, "[ {x} = 0 ] || kill -9 $$; echo {x}")
    site.until(lambda: not site.counts().get("in_flight") and not site.counts().get("backlog"), "settled")
    assert site.results(bid) == {0: "done", 1: "lost"} and site.states() == ["running"]
    assert "block ended" not in site.led.tasks(bid)[1]["evidence"]


def _starts(site, bid) -> list[int]:
    """How often each row of the batch started."""
    return [sum(a.parent.name == str(t["idx"]) for a in site.attempts(bid)) for t in site.led.tasks(bid)]


@pytest.mark.slow
def test_a_row_that_dies_on_blocks_that_run_on_is_given_up_after_three_tries(site):
    bid, _node = one_block(site, 3, "[ {x} != 1 ] || kill -9 $$; echo {x}", idempotent=True)
    site.until(lambda: site.counts() == {"done": 2, "lost": 1}, "settled", timeout_s=60)
    row = site.led.tasks(bid)[1]
    assert (row["state"], row["lost_tries"], _starts(site, bid)) == ("lost", 3, [1, 3, 1])
    assert "3 times" in row["settled_by"] and "whose block ran on" in row["settled_by"], row["settled_by"]
    assert site.states() == ["running"] and site.camp()["state"] == "open"


@pytest.mark.slow
def test_a_row_that_ends_its_block_each_time_is_lost_and_the_one_beside_it_is_done(site):
    """Row 0 takes its node down, and with it whatever runs there. A server that starts in between goes on counting."""
    site.mp.setattr(counterpart_pool, "REST_S", 0.0)
    site.open({"max_blocks": 1})
    bid = site.rows(4, "if [ {x} = 0 ]; then touch @/down; sleep 60; fi; sleep 0.5; "
                       "if [ -e @/down ]; then sleep 60; fi; echo {x}", idempotent=True)
    for n in range(4):
        node, = site.up(1)
        site.until((site.dir / "down").exists, "the node taken down")
        if n == 3:   # its last try: nothing else is out, and the row that waits for its own is not sent beside it
            site.tick(3)
            assert site.counts() == {"in_flight": 1, "backlog": 1, "done": 2}
        else:
            site.until(lambda n=n: _starts(site, bid)[1] == n + 1, "the other started beside it")
        site.end(node.native, "FAILED")
        (site.dir / "down").unlink()
        site.until(lambda: not site.counts().get("in_flight"), "its end seen")
        if n == 1:   # (the user's yes after it gives a row no more tries)
            site.restart()
            assert asyncio.run(server._open_campaign(site.app, campaign_id=site.cid, confirm_spend=True)).phase == "open"
    site.up(1)
    site.until(lambda: site.counts() == {"done": 3, "lost": 1}, "settled")
    assert site.results(bid)[0] == "lost" and _starts(site, bid) == [4, 4, 1, 1]
    assert "4 times" in (said := site.led.tasks(bid)[0]["settled_by"]) and "its block ended before it did" in said, said
    assert site.camp()["state"] == "open"


def test_rows_that_go_out_one_at_a_time_ask_for_one_block(site):
    """Three rows on their last try: any other three take two blocks of two slots."""
    site.open()
    bid = site.rows(3, idempotent=True)
    for i in range(3):
        assert site.led.settle(bid, i, 0, "backlog", last_try=1)
    site.until(site.queued, "a block submitted")
    site.tick(4)
    assert len(site.blocks()) == 1


@pytest.mark.slow
def test_a_row_cut_by_its_blocks_cancel_is_said_to_have_lost_its_block(site):
    """The node program ends what it runs as its job is cancelled, and answers for a few seconds more, with the job
    still listed: the row was not killed on a block that ran on."""
    bid, node = one_block(site, 1, "sleep 60")
    site.until(lambda: len(site.attempts(bid)) == 1, "the row started")
    node.cancelled.set()
    node.tick()
    site.until(lambda: not site.counts().get("in_flight"), "settled")
    assert site.results(bid) == {0: "lost"} and site.states() == ["running"]
    assert "its block ended before it did" in site.led.tasks(bid)[0]["evidence"]


def _reads(site, cold=None) -> list[int]:
    """Counts the reads of the rows' files; each fails while cold["is"]."""
    made, real = [], counterpart_pool.chunk_evidence.read

    async def read(app, asks):
        made.append(len(asks))
        if cold and cold["is"]:
            raise node_job.NoAnswer("the login shape is cold")
        return await real(app, asks)
    site.mp.setattr(counterpart_pool.chunk_evidence, "read", read)
    return made


def _can_be_torn_down(site, up) -> None:
    """What a teardown needs beside the world; `up` gets each time an endpoint is stood up."""
    real = site.app.facility.provision

    async def provision(*a, **kw):
        up.append(site.w.clock.t)
        return await real(*a, **kw)

    async def teardown(eid, *, wipe_credentials=False):
        return None

    async def signed_in(_app, _fac):
        return None
    site.app.facility.provision, site.app.facility.teardown = provision, teardown
    site.mp.setattr(stopping, "_login_gate", signed_in)


def _go(site) -> None:
    (site.dir / "go").touch()


def _wait(done, timeout_s=20.0) -> None:
    end = time.monotonic() + timeout_s
    while not done():
        assert time.monotonic() < end
        time.sleep(0.02)


# ---- a chunk's share of the block's CPUs and GPUs --------------------------------------------------------------------

DEVICES = ("CUDA_VISIBLE_DEVICES", "ROCR_VISIBLE_DEVICES", "ZE_AFFINITY_MASK")


def _shares(tmp_path, monkeypatch, n, *, workers=2, gpus=0, cpus="0-7", cores=0, env=None, flock=True, wait_s=20,
            holds=1.0, dev=()) -> list[dict[str, str]]:
    """What each of `n` chunks started at once is given: the slot script in real bash, with a `taskset` that writes down
    what it was asked. `cores`: CPUs c and c + cores are two threads of one core. `dev`: the devices the node has."""
    bin_dir, status, topo = tmp_path / "bin", tmp_path / "status", tmp_path / "topology"
    bin_dir.mkdir()
    (tmp_path / "dev").mkdir()
    for name in dev:
        (tmp_path / "dev" / name).touch()
    status.write_text(f"Name:\tbash\nCpus_allowed:\tff\nCpus_allowed_list:\t{cpus}\n")
    for cpu in range(2 * cores):
        here = topo / f"cpu{cpu}" / "topology"
        here.mkdir(parents=True)
        (here / "thread_siblings_list").write_text(f"{cpu % cores},{cpu % cores + cores}\n")
    (bin_dir / "taskset").write_text('#!/bin/sh\necho "$2" > "$OUT.cpus"\n')
    (bin_dir / "taskset").chmod(0o755)
    if flock:   # this machine may have none: one that locks the descriptor it inherits, as the real one does
        (bin_dir / "flock").write_text(f"#!/bin/sh\nexec {sys.executable} -c 'import fcntl, sys\n"
                                       "try:\n    fcntl.flock(int(sys.argv[1]), fcntl.LOCK_EX | fcntl.LOCK_NB)\n"
                                       "except OSError:\n    sys.exit(1)' \"$2\"\n")
        (bin_dir / "flock").chmod(0o755)
    monkeypatch.setattr(counterpart_pool, "STATUS_FILE", str(status))
    monkeypatch.setattr(counterpart_pool, "TOPOLOGY_DIR", str(topo))
    monkeypatch.setattr(counterpart_pool, "DEV_DIR", str(tmp_path / "dev"))
    monkeypatch.setattr(counterpart_pool, "SLOT_WAIT_S", wait_s)
    show = 'echo "$__hs_n" > "$OUT.slot"; echo "$#" > "$OUT.args"; ' + "".join(
        f'echo "${{{name}-unset}}" > "$OUT.{name}"; ' for name in DEVICES) + f"sleep {holds}"
    text = f"{counterpart_pool.slot_script(workers=workers, gpus=gpus, token='t')}\n{show}"
    base = {k: v for k, v in os.environ.items() if k not in DEVICES}
    base |= {"PATH": f"{bin_dir}:/usr/bin:/bin", "TMPDIR": str(tmp_path), "SLURM_JOB_ID": "7", **(env or {})}
    procs = [subprocess.Popen([str(BASH), "-c", text], env={**base, "OUT": str(tmp_path / f"o{i}")},
                              stderr=subprocess.PIPE, text=True) for i in range(n)]
    out = []
    for i, proc in enumerate(procs):
        err = proc.communicate(timeout=60)[1]
        assert proc.returncode == 0, err
        out.append({"stderr": err} | {p.name.split(".", 1)[1]: p.read_text().strip()
                                      for p in tmp_path.glob(f"o{i}.*")})
    return out


@pytest.mark.slow
@pytest.mark.parametrize("flock", [True, False])
def test_chunks_that_run_at_once_have_a_slot_each_and_share_no_core(tmp_path, monkeypatch, flock):
    got = _shares(tmp_path, monkeypatch, 2, cores=4, flock=flock)
    assert sorted((g["slot"], g["cpus"]) for g in got) == [("0", "0,4,1,5"), ("1", "2,6,3,7")]
    assert {(g["CUDA_VISIBLE_DEVICES"], g["args"], g["stderr"]) for g in got} == {("unset", "0", "")}


@pytest.mark.slow
@pytest.mark.parametrize(("workers", "gpus", "given", "want"), [
    (2, 4, None, ["0,1", "2,3"]), (2, 4, "4,5,6,7", ["4,5", "6,7"]), (2, 2, "GPU-aa,GPU-bb", ["GPU-aa", "GPU-bb"]),
    (2, 2, "MIG-GPU-aa/1/0,MIG-GPU-bb/2/0", ["MIG-GPU-aa/1/0", "MIG-GPU-bb/2/0"]),
    (4, 2, None, ["0", "0", "1", "1"])])
def test_each_slot_has_its_share_of_the_gpus(tmp_path, monkeypatch, workers, gpus, given, want):
    got = _shares(tmp_path, monkeypatch, workers, workers=workers, gpus=gpus,
                  env={"CUDA_VISIBLE_DEVICES": given} if given else None)
    assert sorted(g["CUDA_VISIBLE_DEVICES"] for g in got) == want
    assert sorted(g["slot"] for g in got) == [str(n) for n in range(workers)]


@pytest.mark.parametrize(("dev", "given", "shared"), [
    ("nvidiactl", ["CUDA"], ["CUDA"]), ("nvidiactl", ["CUDA", "ROCR", "ZE"], ["CUDA", "ROCR", "ZE"]),
    ("nvidiactl", [], ["CUDA", "ZE"]),
    ("kfd", ["ROCR"], ["ROCR"]), ("kfd", ["CUDA", "ROCR"], ["ROCR"]), ("kfd", ["CUDA"], ["CUDA"]), ("kfd", [], ["ROCR"]),
    ("dri", ["ZE"], ["ZE"]), ("dri", [], ["CUDA", "ZE"])])
def test_only_the_variables_that_name_a_nodes_gpus_are_shared(tmp_path, monkeypatch, dev, given, shared):
    """HIP on an AMD node looks for the numbers in CUDA_VISIBLE_DEVICES among the devices ROCR_VISIBLE_DEVICES leaves it,
    numbered anew: a later slot, with "2,3" in both, would find none."""
    names = {name.split("_")[0]: name for name in DEVICES}
    got, = _shares(tmp_path, monkeypatch, 1, gpus=4, env={names[g]: "0,1,2,3" for g in given}, dev=[dev], holds=0)
    assert [g for g in names if got[names[g]] == "0,1"] == shared


@pytest.mark.parametrize(("mode", "slot"), [(0o700, "0"), (0o2700, "0"), (0o2770, ""), (0o750, "")])
def test_the_slots_directory_is_this_users_alone_also_where_it_inherits_a_group(tmp_path, monkeypatch, mode, slot):
    """A directory made below one with the setgid bit has that bit too; it is as private as before."""
    d = tmp_path / f"hpcb-chunks-{os.getuid()}-7-t"
    d.mkdir()
    os.chown(d, -1, os.getgid())
    d.chmod(mode)
    assert stat.S_IMODE(d.stat().st_mode) == mode
    got, = _shares(tmp_path, monkeypatch, 1, holds=0)
    assert (got["slot"], got["stderr"] == "") == (slot, bool(slot))


@pytest.mark.slow
def test_a_slot_is_free_again_once_its_chunk_is_gone_and_a_third_chunk_waits_for_it(tmp_path, monkeypatch):
    got = _shares(tmp_path, monkeypatch, 3, holds=0.5)
    assert sorted({g["slot"] for g in got}) == ["0", "1"] and not any(g["stderr"] for g in got)


@pytest.mark.slow
def test_a_chunk_that_finds_no_slot_or_no_cpu_list_runs_all_the_same_and_says_so(tmp_path, monkeypatch):
    got = _shares(tmp_path, monkeypatch, 3, wait_s=0, cpus="none of it", holds=2.0)
    assert [("no slot of this block was free" in g["stderr"]) for g in got].count(True) == 1
    assert not any("cpus" in g for g in got)


# ---- what is left of a chunk on the facility's disk ------------------------------------------------------------------

def _chunk_on_disk(tmp_path, *states, job="7.pbs") -> dict:
    """What `chunk_files` is asked about one chunk whose rows left what `states` says: over, started or none."""
    (tmp_path / "job" / "counterparts").mkdir(parents=True, exist_ok=True)
    rows = []
    for i, state in enumerate(states):
        where = tmp_path / "b1" / "tasks" / str(i) / "attempt-1"
        if state != "none":
            where.mkdir(parents=True)
            (where / "meta.json").write_text(json.dumps({"job": job, "host": "n1", "workers": 2}))
        if state == "over":
            (where / "stdout").write_text("done\n")
            (where / "rc").write_text("0\n")
        rows.append([i, 1, str(where)])
    return {"key": "k1", "dir": str(tmp_path / "job"), "rows": rows}


def test_what_a_chunks_rows_left_on_disk(tmp_path):
    got, = chunk_evidence.chunk_files([_chunk_on_disk(tmp_path, "over", "started", "none")], 10_000)
    assert [(r["state"], r.get("job")) for r in got["rows"]] == [("over", "7.pbs"), ("started", "7.pbs"), ("none", None)]
    said = row_engine.parse_result(got["rows"][0]["line"])
    assert (said.index, said.attempt, said.rc) == (0, 1, 0)


@pytest.mark.parametrize(("line", "read"), [
    ('{"index": 0, "attempt": 1, "job": "7.pbs", "rc": 0}', False),
    ('{"index": 0, "attempt": 2, "rc": 0}', True),                       # another attempt's
    ('{"index": 0, "attempt": 1, "rc": 1, "duplicate": true}', True),    # a second copy, that did not run it
    ('{"index": "0", "attempt": 1, "rc": 0}', True),
    ('{"index": 0, "attempt": 1, "rc"', True),                           # cut short
    ('[0, 1]', True)])
def test_a_row_its_chunks_output_tells_of_is_not_looked_for_on_the_disk(tmp_path, monkeypatch, line, read):
    asked = _chunk_on_disk(tmp_path, "over", "over")
    out = tmp_path / "job" / "chunks" / "k1.out"
    out.parent.mkdir()
    out.write_text(f"HPCB_CHUNK k1\nHPCB_RESULT {line}\n")
    listed, real = [], os.listdir
    monkeypatch.setattr(os, "listdir", lambda path: (listed.append(str(path)), real(path))[1])
    got, = chunk_evidence.chunk_files([asked], chunk_evidence.READ_MAX_BYTES)
    assert [at in listed for _i, _n, at in asked["rows"]] == [read, True]
    assert [(r["state"], r["job"]) for r in got["rows"]] == [("over", "7.pbs")] * 2
    files = _files(got)
    said = chunk_evidence.account("k1", list(files.rows), "", files, lambda job: True)
    assert sorted((r.index, r.attempt, r.rc) for r in said.reports) == [(0, 1, 0), (1, 1, 0)]


def test_a_directory_that_cannot_be_listed_says_nothing_of_its_rows(tmp_path):
    asked = _chunk_on_disk(tmp_path, "over", "none")
    where = tmp_path / "b1" / "tasks" / "1"
    where.symlink_to(where)
    got, = chunk_evidence.chunk_files([asked], chunk_evidence.READ_MAX_BYTES)
    assert got["error"] and "rows" not in got


@pytest.mark.parametrize(("own", "tasks", "want"), [
    (True, True, "none"), (True, False, "none"), (False, True, "none"), (False, False, "unknown")])
def test_a_row_with_no_directory_never_started_only_where_the_disk_is_there_to_say_so(tmp_path, own, tasks, want):
    """`own`: the block's own directory is there; `tasks`: the batch's, where each row that starts makes one."""
    asked = _chunk_on_disk(tmp_path, "none")
    (tmp_path / "b1").mkdir()   # the mark of a cancel makes this much: it proves nothing
    if tasks:
        (tmp_path / "b1" / "tasks").mkdir()
    if not own:
        shutil.rmtree(tmp_path / "job")
    got, = chunk_evidence.chunk_files([asked], chunk_evidence.READ_MAX_BYTES)
    assert [r["state"] for r in got["rows"]] == [want]


def test_rows_that_left_something_are_told_without_the_blocks_own_directory(tmp_path):
    asked = _chunk_on_disk(tmp_path, "over", "started", "none")
    shutil.rmtree(tmp_path / "job")
    got, = chunk_evidence.chunk_files([asked], chunk_evidence.READ_MAX_BYTES)
    assert [r["state"] for r in got["rows"]] == ["over", "started", "none"]


def test_what_does_not_fit_in_one_answer_is_left_for_the_next(tmp_path):
    asked = _chunk_on_disk(tmp_path, "over")
    assert chunk_evidence.chunk_files([asked, asked], 10)[1] == {"later": True}


def _files(got: dict) -> chunk_evidence.ChunkFiles:
    return chunk_evidence.ChunkFiles(got["text"], got["taken"], {
        RowRef("b1", i, 1): chunk_evidence.RowFiles(f["state"], f.get("job"), f.get("line") or "")
        for i, f in enumerate(got["rows"])})


def _account(tmp_path, *states, over=lambda job: True, job="7.pbs", **kw):
    asked = _chunk_on_disk(tmp_path, *states, job=job)
    got, = chunk_evidence.chunk_files([asked], chunk_evidence.READ_MAX_BYTES)
    files = _files(got)
    return chunk_evidence.account("k1", list(files.rows), "", files, over, **kw)


@pytest.mark.parametrize("outlived", [False, True])
def test_a_chunk_whose_block_is_over_is_told_row_by_row(tmp_path, outlived):
    said = _account(tmp_path, "over", "started", "none", outlived=outlived)
    assert ([r.index for r in said.reports], said.unstarted, bool(said.error)) == ([0], [2], True)
    assert (said.lost, said.outlived) == (True, outlived)


def test_a_cancelled_chunks_cut_off_row_is_not_lost(tmp_path):
    said = _account(tmp_path, "over", "started", "none", cancelled=True)
    assert ([r.index for r in said.reports], said.unstarted, said.error, said.lost) == ([0], [1, 2], None, False)


@pytest.mark.parametrize("states", [("started",), ("none",), ("over", "none")])
def test_a_missing_exit_code_proves_nothing_while_the_chunk_may_still_run(tmp_path, states):
    assert _account(tmp_path, *states, sure=False) is None


@pytest.mark.parametrize("cancelled", [False, True])
def test_a_row_nothing_is_known_of_is_not_judged(cancelled):
    row = RowRef("b1", 0, 1)
    files = chunk_evidence.ChunkFiles(rows={row: chunk_evidence.RowFiles("unknown")})
    assert chunk_evidence.account("k1", [row], "", files, lambda job: True, cancelled=cancelled) is None


def test_a_row_that_another_block_may_still_run_is_not_judged(tmp_path):
    assert _account(tmp_path, "over", "started", job="9.pbs", over=lambda job: job != "9.pbs") is None
    # ...and a chunk nothing was read of is not judged at all
    assert chunk_evidence.account("k1", [RowRef("b1", 0, 1)], "", None, lambda job: True) is None


# ---- the moments that are easily got wrong ---------------------------------------------------------------------------

@pytest.mark.slow
def test_a_chunk_for_a_block_that_is_releasing_itself_goes_to_another_one(site):
    """The node declines it, having started nothing, and says it is ending: the row waits, and a new block gets it."""
    bid, node = one_block(site, 1)
    site.until(lambda: site.counts() == {"done": 1}, "the first row done")
    node.stopped = True   # it has decided, and its job has not ended yet
    more = site.rows(1)
    site.until(lambda: site.counts() == {"done": 1, "backlog": 1}, "declined")
    site.end(node.native)
    site.up(1)
    site.until(lambda: site.counts() == {"done": 2}, "done on the next block")
    assert len(site.attempts(more)) == 1 and site.led.tasks(more)[0]["job_id"] != site.led.tasks(bid)[0]["job_id"]


@pytest.mark.slow
def test_a_cold_login_channel_holds_only_what_needs_it(site):
    """Rows go out and come back over the exchange; only a chunk whose answer is cut short waits for its files."""
    _bid, _node = one_block(site, 1)
    site.until(lambda: site.counts() == {"done": 1}, "the first row done")
    cold = {"is": True}
    reads = _reads(site, cold)
    site.rows(2)
    site.until(lambda: site.counts() == {"done": 3}, "two more done")
    assert not reads
    big = site.rows(64, "printf '%0200d' {x}")
    site.until(lambda: len(reads) >= 2, "its files asked for")
    assert site.counts()["in_flight"] >= 1 and site.states() == ["running"]
    cold["is"] = False
    site.until(lambda: site.counts() == {"done": 67}, "all done")
    assert len(site.attempts(big)) == 64


@pytest.mark.slow
def test_a_block_still_queued_at_the_campaigns_deadline_is_cancelled(site, scheduler):
    site.open()
    bid = site.rows(1)
    site.until(site.queued, "a block submitted")
    site.w.clock.advance(12 * HOUR)
    site.tick(3)
    assert site.states() == ["queued"] and site.counts() == {"backlog": 1}   # hours in the queue: nothing is resent
    said = asyncio.run(server._status(site.app, site.cid)).notice or ""
    assert "1 in the queue" in said and f"no block of the campaign has started yet ({site.queued()[0]}" in said, said
    st = asyncio.run(server._status(site.app, bid))                          # its batch says what its rows wait for
    assert st.phase == "waiting" and f"no block of the campaign has started yet ({site.queued()[0]}" in st.reason, st
    assert st.reason in st.notice, st
    site.w.clock.t = site.camp()["deadline"] + 1
    site.until(lambda: not site.queued(), "the job gone from the queue")
    site.until(lambda: not site.blocks(*JOB_LIVE), "its row too")
    assert not site.attempts(bid) and site.counts() == {"backlog": 1}


@pytest.mark.slow
@pytest.mark.parametrize("held", [True, False], ids=["held", "never as submitted"])
def test_blocks_that_do_not_start_by_themselves_are_said_with_the_schedulers_reason(site, scheduler, held):
    """The campaign's status and its batch's say so, and what the user can do: no wait would bring the blocks up."""
    why = {("pbs", True): "HELD by the site: every job must request the filesystems it uses",
           ("pbs", False): "Can Never Run: walltime over the queue's limit",
           ("slurm", True): "JobHeldAdmin", ("slurm", False): "PartitionTimeLimit"}[scheduler, held]
    site.open()
    bid = site.rows(3)
    site.until(lambda: len(site.queued()) == 2, "two blocks")
    before = asyncio.run(server._status(site.app, bid)).notice
    assert "will not start" not in before, before
    first, second = site.queued()
    for native in (first, second):
        site.sched.set(native, held=held, reason=why)
    site.meter()
    for ident in (site.cid, bid):
        said = asyncio.run(server._status(site.app, ident)).notice
        assert "will not start" in said and why in said and first in said and second in said, said
        assert (" is held" in said) is held and "Tell the user" in said, said
        assert f"cancel('{site.cid}', 'abort')" in said and "stop_endpoint" not in said, said


@pytest.mark.slow
def test_consent_revoked_half_way_starts_nothing_and_says_how_to_sign_in(site):
    """What runs, runs to its end, and is read by its files once the block is over."""
    bid, node = one_block(site, 2, HELD)
    site.until(lambda: len(site.attempts(bid)) == 2, "both started")

    async def refused(*a, **kw):
        raise exchange.LoginRefused("the sign-in was refused")
    for name in ("call", "read_events", "read_started"):
        site.mp.setattr(type(site.app.exchange), name, refused)
    site.mp.setattr(login, "exchange_token", lambda app_factory=None: (None, None))
    site.until(lambda: site.pool.signed_out, "refused")
    said = asyncio.run(server._status(site.app, site.cid)).notice or ""
    assert login_gate.SIGN_IN in said, said
    assert site.counts() == {"in_flight": 2} and site.states() == ["running"]
    _go(site)
    _wait(lambda: all((a / "rc").exists() for a in site.attempts(bid)))
    site.end(node.native)
    site.until(lambda: site.counts() == {"done": 2}, "the rows done, by their files")


@pytest.mark.slow
def test_room_answers_at_once_while_everything_else_hangs(site):
    bid, node = one_block(site, 2, HELD)
    site.until(lambda: len(site.attempts(bid)) == 2, "both started")
    site.ex.hangs.add(node.id)

    def never(*a, **kw):
        raise AssertionError("room asked something")
    site.mp.setattr(sched_channel, "_login", never)
    site.mp.setattr(counterpart_pool.chunk_evidence, "read", never)

    async def at_once() -> object:
        q = work_queue._queue(site.app, site.cid)
        async with site.app.lock:   # and never the lock, which its caller holds
            began = time.monotonic()
            got = q.backend.room(site.app, q, site.camp())
            assert time.monotonic() - began < 0.5
            return got
    got = asyncio.run(at_once())
    assert isinstance(got, Room) and got.window == 2
    _go(site)


# ---- the node health page --------------------------------------------------------------------------------------------

@pytest.mark.slow
def test_a_campaigns_blocks_are_on_the_page_under_the_campaign(site, scheduler):
    site.app.stewards = site.app.telemetry = True
    site.open()

    def page() -> dict:
        held, = telemetry.timeline(site.led, time.time())["holders"]   # its own row, and none for a block
        assert (held["kind"], held["ref"], held["live"]) == ("campaign", site.cid, True), held
        return held

    assert (page()["nodes"], page()["notSampledWhy"]) == ([], telemetry.NO_BLOCK_RUNS)
    site.rows(4, command=f"until [ -e {site.dir}/go ]; do sleep 0.05; done")
    nodes = site.up(2)
    site.meter()
    assert page()["notSampledWhy"] == telemetry.NODE_UNHEARD
    for node in nodes:
        site.ex.post(node.mailbox, {**node.sample_event({"period_s": 60.0, "ncpu": 4, "node_cpu_pct": 7.0}),
                                    "t": time.time()})
    assert asyncio.run(telemetry.read_once(site.app)) == 2
    held = page()
    assert {n["agent"] for n in held["nodes"]} == {n.id for n in nodes} and held["heard"] == 2, held
    assert {n["native"] for n in held["nodes"]} == {r["native_id"] for r in site.blocks()}
    (site.dir / "go").touch()


@pytest.mark.slow
def test_what_a_campaigns_blocks_advertise_is_shown_under_the_campaign(site, scheduler):
    """Read from each block's own mailbox, with stewards and telemetry off."""
    site.app.stewards = site.app.telemetry = False
    site.open()
    site.rows(4, command=f"until [ -e {site.dir}/go ]; do sleep 0.05; done")
    nodes = site.up(2)
    for i, node in enumerate(nodes):
        site.ex.post(node.mailbox, {
            **node.sample_event({}), "kind": "services", "fabric_host": f"10.20.0.{i + 1}", "services": [
                {"name": "store", "port": 6379, "protocol": "tcp", "ready": True, "listening": True,
                 "loopback_only": False, "meta": {}}]})
    for ident in (None, site.cid):
        out = asyncio.run(services.answer(site.app, IMPLICIT, ident))
        assert {(s.holder, s.host, s.port) for s in out.services} == {(site.cid, "10.20.0.1", 6379),
                                                                      (site.cid, "10.20.0.2", 6379)}, out
    (site.dir / "go").touch()


@pytest.mark.slow
def test_the_pages_read_of_a_blocks_mailbox_loses_the_pool_nothing(site, scheduler):
    """The pool found that the block started in its directory, so its first word still waits in the mailbox: whoever
    takes it from there, the block was heard."""
    site.app.stewards = site.app.telemetry = True
    site.open()
    site.rows(1)
    site.until(site.queued, "a block submitted")
    node = site.start()
    row, = site.blocks()
    site.led.update_job(row["id"], state="running", lead_agent=node.id, lead_started_at=node.began)
    assert asyncio.run(telemetry.read_once(site.app)) == 1 and not site.ex.boxes[node.mailbox]
    row, = site.blocks()
    assert row["heard_at"] is not None


# ---- any order of what can happen ------------------------------------------------------------------------------------

KINDS = {"quick": "echo {x}", "held": "while [ ! -e @/go.# ]; do sleep 0.05; done; echo {x}", "fails": "exit 3"}


class AnyOrder:
    """Random calls and random trouble on one campaign, held after each step against what really happened: the jobs the
    fake scheduler has, and a line that every row writes as it starts."""

    def __init__(self, site: Site, seed: int) -> None:
        self.site, self.r = site, random.Random(seed)
        self.batches: dict[str, tuple[str, bool]] = {}   # its kind, and whether it may run twice
        self.log: list[str] = []
        self.cold = {"is": False}
        self.ended: set[str] = set()                     # the jobs this test ended with whatever ran on them
        self.aborted = False
        self.kept = False                                # through a teardown
        self.let: set[tuple[str, int]] = set()           # the rows that were out while their batch admitted no more
        self.took: set[str] = set()                      # the jobs whose node was given a command
        self.nothing: set[str] = set()                   # those that were over before their program was heard
        self.since = 0                                   # how many blocks there were at the last resume
        self.stopped = 0                                 # how many steps began with the submits stopped
        self.stood_up: list[float] = []
        _reads(site, self.cold)
        _can_be_torn_down(site, self.stood_up)

    # -- what happens --

    def rows(self) -> None:
        if self.site.camp()["state"] != "open":
            return
        kind, twice, n = self.r.choice([*KINDS, "held"]), self.r.random() < 0.4, self.r.randint(1, 7)
        name = f"{len(self.batches)}"
        command = f"echo ran >> @/ran.{name}.{{x}}; {KINDS[kind].replace('#', name)}"
        if bid := self.site.rows(n, command, idempotent=twice):   # (a campaign that needs its yes records none)
            self.batches[bid] = (kind, twice)

    def tick(self) -> None:
        self.site.tick(self.r.randint(1, 3))

    def start(self) -> None:
        for native in self.site.queued()[:self.r.randint(1, 2)]:
            self.site.start(native)

    def go(self) -> None:
        """The held rows of a batch may end."""
        (self.site.dir / f"go.{self.r.randrange(len(self.batches) + 1)}").touch()

    def end(self) -> None:
        """A block goes with what runs on it: its walltime, a preemption, another person's cancel, a dead node."""
        if up := [j for j, job in self.site.sched.jobs().items() if job["state"] == "RUNNING"]:
            native = self.r.choice(up)
            self.ended.add(native)
            self.site.end(native, self.r.choice(["TIMEOUT", "PREEMPTED", "CANCELLED", "NODE_FAIL"]))

    def next_block(self) -> list[str]:
        for _ in range(4):
            if not self.site.queued():
                self.site.tick()
        return self.site.queued()

    def dies(self) -> None:
        """A block's job is over before its program has said anything."""
        if queued := self.next_block():
            self.nothing.add(queued[0])
            self.site.sched.set(queued[0], state="RUNNING", start_time=self.site.w.clock.t)
            self.site.w.clock.advance(5)
            self.site.end(queued[0], "FAILED")

    def mute(self) -> None:
        """A block's program never reaches the exchange: it runs its idle time out."""
        if queued := self.next_block():
            self.nothing.add(queued[0])
            _mute(self.site)

    def wrong(self) -> None:
        ex, some = self.site.ex, lambda p=0.3: self.r.random() < p
        nodes = list(ex.nodes)
        ex.lose_answer.update(n for n in nodes if some())
        ex.dead = {n for n in nodes if some(0.2)}
        ex.deaf, ex.heals_on_reconnect = some(0.2), some()
        ex.read_fails = "no route to the exchange" if some(0.2) else None
        ex.mailbox_fails = "no route to the exchange" if some(0.1) else None
        self.cold["is"] = some()
        self.site.sched.knob(refuse=some(0.2), no_receipt=some(), down=list(READS) if some(0.2) else [])

    def right(self) -> None:
        ex = self.site.ex
        ex.dead, ex.deaf, ex.read_fails, ex.mailbox_fails = set(), False, None, None
        ex.lose_answer.clear()
        self.cold["is"] = False
        self.site.sched.knob(refuse=False, no_receipt=False, down=[], cancel_lag=0)

    def later(self) -> None:
        """Time passes: an idle block releases itself, the meter reads again."""
        self.site.w.clock.advance(self.r.choice([5, 70, 200]))
        self.site.ex.tick()
        asyncio.run(governance.tick(self.site.app))

    def restart(self) -> None:
        self.site.restart()
        _can_be_torn_down(self.site, self.stood_up)
        self.resume()

    def resume(self) -> None:
        if self.site.camp()["state"] == "paused" and not self.kept:
            blocks = len(self.site.blocks())
            out = asyncio.run(server._open_campaign(self.site.app, campaign_id=self.site.cid, confirm_spend=True))
            self.since = blocks if out.phase == "open" else self.since
            self.log.append(f"  -> resumed: {out.phase} {out.reason} {out.notice}")

    def one_batch(self) -> None:
        """One batch of the campaign is drained, or goes on again."""
        bid = self.r.choice([*self.batches])
        if self.site.led.batch(bid)["state"] == "admitting":
            self.log.append(f"  -> {bid} drained: {asyncio.run(server._cancel(self.site.app, bid, 'drain')).status}")
        else:
            self.goes_on(bid)

    def goes_on(self, bid: str) -> None:
        if self.site.camp()["state"] == "open" and self.site.led.batch(bid)["state"] == "needs_confirmation":
            out = asyncio.run(server._run_batch(self.site.app, batch_id=bid, confirm_spend=True))
            self.log.append(f"  -> {bid} goes on: {out.phase} {out.reason}")

    def teardown(self) -> None:
        """The endpoint goes and the campaign is kept. What goes on without one submits nothing and stands none up.
        Then the user connects again. Its envelope admits nothing more, so the rows that wait stay as they are."""
        self.kept = True
        stood_up = len(self.stood_up)
        out = asyncio.run(server._teardown_endpoint(self.site.app, campaigns="keep"))
        self.log.append(f"  -> torn down: {out.status} {out.notice}")
        assert out.status != "down" or not self.up(), out
        if self.site.app.state.endpoint_id is None:
            blocks = len(self.site.blocks())
            for step in self.r.choices([self.tick, self.tick, self.start, self.end, self.later], k=5):
                self.log.append(f"  {step.__name__}")
                step()
                self.holds()
            assert self.site.app.state.endpoint_id is None and len(self.stood_up) == stood_up
            assert len(self.site.blocks()) == blocks
        self.site.restart()

    def cancel(self) -> None:
        """A drain, taken back at once; now and then an abort, which nothing takes back."""
        mode = self.r.choice(["drain", "drain", "drain", "abort"])
        out = self.site.cancel(mode)
        self.aborted |= mode == "abort"
        self.log.append(f"  -> {mode}: {out.status}")
        assert out.status != "down" or not self.up(), out
        self.resume()

    # -- what must hold --

    def up(self) -> list[str]:
        return [j for j, job in self.site.sched.jobs().items() if job["state"] in ("PENDING", "RUNNING")]

    def ran(self, bid: str, idx: int) -> int:
        name = list(self.batches).index(bid)
        with contextlib.suppress(FileNotFoundError):
            return len((self.site.dir / f"ran.{name}.{idx}").read_text().splitlines())
        return 0

    def in_a_row(self) -> int:
        """The blocks that are over, came to nothing whatever else is so, and are known to: from the newest back to one
        that was given a chunk, or to the last resume."""
        n = 0
        for row in reversed(self.site.blocks()[self.since:]):
            native = str(row["native_id"]).split(".")[0]
            if native in self.took:
                break
            refused = row["state"] == "refused" and re.search("Unknown queue|Invalid account", str(row["reason"])) and (
                row["came_to_nothing"] != "")   # ("": beside another block, which says nothing)
            if not row["cancel_requested"] and (refused or (native in self.nothing and row["state"] in JOB_ENDED)):
                n += 1
        return n

    def step(self, what) -> None:
        """`what`, which submits no block where three in a row came to nothing, unless it resumes the campaign. The
        pause that follows them takes no block out of the queue that may still work."""
        blocks, since, stopped = len(self.site.blocks()), self.since, self.in_a_row() >= counterpart_pool.BREAK_AFTER
        self.stopped += stopped
        was, waiting = self.site.camp()["state"], [r["id"] for r in self.site.blocks("queued") if not r["cancel_requested"]]
        what()
        self.holds()
        if was == "open" and "in a row" in str(self.site.camp()["pause_reason"]):
            assert not [r for r in self.site.blocks() if r["id"] in waiting and r["cancel_requested"]], "took a good one out"
        assert (not stopped or self.since != since or len(self.site.blocks()) == blocks
                or self.in_a_row() < counterpart_pool.BREAK_AFTER), "submitted after three in a row"   # (one took a chunk)

    def holds(self) -> None:
        self.took |= {str(n.native).split(".")[0] for n in self.site.ex.nodes.values() if n.commands}
        assert self.in_a_row() < counterpart_pool.BREAK_AFTER + POOL["max_blocks"], self.site.blocks()
        jobs = self.site.sched.jobs()
        assert len(self.up()) <= POOL["max_blocks"], jobs
        names = [job["name"] for job in jobs.values()]
        assert len(names) == len(set(names)), f"a second submit for one row: {names}"
        assert set(names) <= {f"hpcb-{r['id']}" for r in self.site.blocks()}, "a job no row says"
        if self.site.camp()["state"] == "closed":
            assert not self.up(), self.site.said()
        out = [t for t in self.site.led.campaign_holding(self.site.cid) if t["state"] == "in_flight"]
        self.let |= {(t["batch_id"], t["idx"]) for t in out
                     if self.site.led.batch(t["batch_id"])["state"] != "admitting"}
        last = [(t["batch_id"], t["idx"]) for t in out if t["last_try"]]
        assert len(last) <= 1, f"two last tries at once: {out}"
        assert not last or len(out) == 1 or last[0] in self.let, f"a last try beside others: {out}"
        for bid, (kind, twice) in self.batches.items():
            for t in self.site.led.tasks(bid):
                at = (bid, t["idx"], t["state"])
                times = self.ran(bid, t["idx"])
                assert twice or times <= 1, f"{at} ran {times} times"
                over = [a for a in Path(self.site.led.batch(bid)["results_dir"], bid).glob(
                    f"tasks/{t['idx']}/attempt-*") if (a / "rc").exists()]
                assert t["state"] != "lost" or not over, f"{at} has a result: {over}"
                assert t["state"] != "done" or (times and kind != "fails"), at
                assert t["state"] != "failed" or (times and kind == "fails"), at
                assert t["state"] != "cancelled" or self.aborted, at

    # -- the run --

    def run(self, n: int) -> None:
        steps = [self.tick] * 6 + [self.start] * 4 + [self.rows, self.go, self.wrong, self.right] * 2 + [
            self.end, self.later, self.restart, self.cancel, self.resume, self.one_batch, self.dies, self.mute]
        if self.r.random() < 0.4:   # a facility where most blocks come to nothing
            steps = [s for s in steps if s not in (self.start, self.wrong)] + [self.start] + [self.dies, self.mute] * 4
        self.site.open()
        self.rows()
        for _ in range(n):
            step = self.r.choice(steps)
            self.log.append(step.__name__)
            self.step(step)
        self.log.append(f"{self.stopped} steps with the submits stopped")
        if self.r.random() < 0.5:
            self.log.append("teardown")
            self.step(self.teardown)
        self.settles()

    def settles(self) -> None:
        """All is put right: every row comes to its end that was not cancelled, and that no teardown left waiting; and
        the campaign comes to nothing listed."""
        self.log.append("settles")
        self.right()
        for i in range(len(self.batches)):
            (self.site.dir / f"go.{i}").touch()
        self.resume()
        until = time.monotonic() + 60
        while set(self.site.counts()) & {"in_flight", "submit_unknown", *(() if self.kept else ("backlog",))}:
            assert time.monotonic() < until, (self.site.counts(), self.site.states(), self.site.said())
            self.start()
            self.site.tick()
            self.site.ex.tick()
            self.site.w.clock.advance(5)
            asyncio.run(governance.tick(self.site.app))
            self.resume()
            for bid in self.batches:
                self.goes_on(bid)
            self.holds()
        for bid, (_kind, twice) in self.batches.items():
            lost = [t for t in self.site.led.tasks(bid) if t["state"] == "lost"]   # (one that never got to its end)
            assert self.aborted or not twice or all(t["lost_tries"] > work_queue.MAX_LOST_RETRIES_OUTLIVED for t in lost), lost
            assert self.ended or "lost" not in self.site.results(bid).values(), "nothing was cut off"
        self.aborted |= self.kept   # the rows still waiting are cancelled now
        for _ in range(5):
            if self.site.cancel("abort").status == "down":
                break
        self.holds()
        assert self.site.camp()["state"] == "closed" and not self.up()
        self.site.meter()
        spend = governance.campaign_spend(self.site.led, self.site.camp())
        assert spend.held == pytest.approx(spend.spent), (spend, self.site.blocks())


@pytest.mark.slow
@pytest.mark.parametrize("seed", range(int(os.environ.get("SIM_FROM", "0")), int(os.environ.get("SIM_TO", "8"))))
def test_no_order_of_events_runs_a_row_twice_loses_one_or_leaves_a_block(tmp_path, monkeypatch, seed):
    site = Site(WORLDS["slurm" if seed % 2 else "pbs"], tmp_path, monkeypatch)
    quick(monkeypatch, site.w.clock)
    monkeypatch.setattr(counterpart_pool, "REST_S", 0.0)
    monkeypatch.setattr(counterpart_pool, "FULL_S", 0.0)
    if seed % 4 < 2:   # what a silent block's chunks left is read while they may still run
        monkeypatch.setattr(counterpart_pool, "SILENT_S", 0.0)
    sim = AnyOrder(site, seed)
    try:
        sim.run(25)
    except Exception as exc:
        raise AssertionError(f"seed {seed}: {type(exc).__name__}: {exc}\n" + "\n".join(sim.log)) from exc
    finally:
        for node in site.ex.nodes.values():
            kill(node)
