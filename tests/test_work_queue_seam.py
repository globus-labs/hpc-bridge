"""A campaign on a pool of a kind hpc-bridge does not have: nodes of its own, with no Globus endpoint, user endpoint,
runner or task group, whose answers are files its nodes write. It implements `pool_backend.PoolBackend` and is chosen
in `backends`, and the queue runs it from the open to the end with not a line of its own changed: a new way to hold
nodes is a new backend."""

from __future__ import annotations

import json
import time
from collections.abc import AsyncIterator
from types import SimpleNamespace
from typing import Any, ClassVar

import pytest

from hpc_bridge import backends, pool_terms, row_engine
from hpc_bridge.models import CampaignTerms
from hpc_bridge.pool_backend import (
    Answer,
    Ended,
    Listing,
    OpenPool,
    PoolBackend,
    PoolPlan,
    Recovered,
    Room,
    Sent,
    Verdict,
)
from hpc_bridge.sched_channel import iso_utc
from tests.support.clocks import batch_clock
from tests.test_campaign_phase3a import (  # noqa: F401 - `world` is a fixture
    _BlockRunner,
    _new_app,
    _opened,
    _rows,
    world,
)


class _Site:
    """What outlives a server: the scripts given to the nodes, the files they wrote, the jobs that hold them."""

    def __init__(self, w) -> None:
        self.w = w
        self.given: dict[str, str] = {}
        self.files: dict[str, str] = {}
        self.jobs: set[str] = set()

    def run(self, n: int | None = None) -> None:
        """The nodes run what waits (`n`: that many of them), and write what each printed."""
        for key in [k for k in self.given if k not in self.files][:n]:
            out: list[Any] = []
            fut = SimpleNamespace(done=lambda: False, finish=out.append)
            _BlockRunner.run_queued(SimpleNamespace(futures=[fut], commands=[self.given[key]]), self.w)
            self.files[key] = out[0].stdout


class _File:
    """The handle of a task: its file, once a node wrote it."""

    def __init__(self, site: _Site, key: str) -> None:
        self.site, self.task_id = site, key

    def done(self) -> bool:
        return self.task_id in self.site.files

    def cancelled(self) -> bool:
        return False

    def result(self) -> str:
        return self.site.files[self.task_id]


class _Nodes(PoolBackend):
    name: ClassVar[str] = "nodes"
    proves_end: ClassVar[bool] = True
    starter: ClassVar[str] = "server"

    def __init__(self, site: _Site, rec=None) -> None:
        self.site, self.rec = site, rec

    async def takes_pools(self, app):
        return None

    def why_no_abort(self, app):
        return None

    def plan(self, app, spec, deadline, backstop):
        terms = CampaignTerms(
            facility="here", max_blocks=spec.max_blocks, workers_per_node=2, walltime=spec.walltime,
            task_walltime_s=spec.task_walltime_s, drain_period_s=spec.drain_period_s, max_idletime_s=60.0, rate=1.0,
            worst_case=10.0, basis="a node costs 1 an hour", deadline=iso_utc(deadline) or "", binds="")
        return PoolPlan(spec, {"nodes": spec.max_blocks}, terms, 1.0, None, 60.0, 2, None, None, deadline,
                        "billing units", {"nodes": spec.max_blocks}, own="its own nodes")

    async def prepare(self, app, plan, campaign_id, taken):
        return OpenPool({"kind": "nodes", **plan.config}, 7)

    def room(self, app, q, rec):
        self.site.jobs.add("node-job-1")   # the first row starts what holds the nodes
        return Room(pool_terms.window_of(rec))

    def config_hash(self) -> str:
        return str(self.rec["uec_hash"])

    def send(self, app, q, rows, script, key):
        self.site.given[key] = script
        return Sent(key, rows, _File(self.site, key))

    def dropped(self, app, sent):
        return

    def let_go(self, app, q):
        return

    def read(self, app, q, sent, result):
        got = row_engine.parse_chunk(result)
        return Answer(key=got.chunk, reports=got.reports, unstarted=got.unstarted)

    def failure(self, exc):
        return Answer(error=str(exc))

    def learn(self, app, q, sent, answer):
        return

    async def recover(self, app, q, known, groups, recorded):
        assert not groups, "it has no task groups, so it is asked about none"
        return Recovered({key: self.read(app, q, None, self.site.files[key]) for key in known.values()
                          if key in self.site.files})

    async def look(self, app, q, rec) -> AsyncIterator[Verdict]:
        none: tuple[Verdict, ...] = ()
        for v in none:
            yield v

    async def ready(self, app, q, rec):
        return None

    async def stop_rows(self, app, q, results_dir, deadline):
        return None

    def blocks_left(self, app, q, rec):
        return []

    def close(self) -> None:
        return

    def why_no_end(self, app, rec):
        return None

    async def end(self, app, rec):
        self.site.jobs.clear()
        return Ended("its nodes' jobs were cancelled")

    async def listing(self, app, rec):
        return Listing(ok=True, jobs=sorted(self.site.jobs), quiet=not self.site.jobs)

    def spared(self, rec):
        return None, None

    def over_by_clock(self, app, rec):
        return False

    def status_words(self, app, rec, listed):
        return ""

    def cancel_answer(self, app, rec, mode, holding, dropped, ended):
        return None

    def ended_words(self, ended):
        return ended.said

    def stop_answer(self, app, st, recs, choice):
        return st


@pytest.fixture
def site(world, monkeypatch) -> _Site:  # noqa: F811
    site = _Site(world)
    monkeypatch.setattr(backends, "for_opening", lambda app: _Nodes(site))
    monkeypatch.setattr(backends, "for_campaign", lambda app, rec: _Nodes(site, rec))
    return site


async def test_a_campaign_runs_on_a_pool_of_another_kind_from_its_open_to_its_end(world, site, monkeypatch):  # noqa: F811
    from hpc_bridge import server

    c = (await _opened(world.app)).campaign
    assert not site.jobs, "nothing starts before a row is admitted"
    b = await _rows(world.app, c.campaign_id, 10)
    assert b.counts.in_flight and site.given and site.jobs, b
    for _ in range(12):
        site.run()
        st = await server._status(world.app, b.batch_id)
        if st.phase == "done":
            break
    assert st.phase == "done" and st.counts.done == 10, st
    page = await server._status(world.app, b.batch_id, detail="page", limit=10)
    assert [(t.tail or "").strip() for t in page.results] == [str(i) for i in range(10)], page.results
    over = await server._cancel(world.app, c.campaign_id, "abort")
    assert not site.jobs and over.status == "draining", over   # a send may still be on its way to it, whatever its kind
    later = time.time() + 61
    batch_clock(monkeypatch, lambda: later)
    over = await server._cancel(world.app, c.campaign_id, "abort")
    assert over.status == "down", over
    assert world.app.ledger.campaign(c.campaign_id)["state"] == "closed"


async def test_a_restarted_server_finds_the_rows_of_a_pool_of_another_kind(world, site):  # noqa: F811
    """The rows a dead server sent are read by their ids on the record, with no task group to look in; what waits goes
    out on the user's yes alone."""
    from hpc_bridge import server

    c = (await _opened(world.app)).campaign
    b = await _rows(world.app, c.campaign_id, 10)
    out, given = b.counts.in_flight, len(site.given)
    assert out
    w2 = _new_app(world)
    site.w = w2
    site.run()
    st = await server._status(w2.app, b.batch_id)
    assert (st.counts.done, st.counts.in_flight, st.counts.backlog) == (out, 0, 10 - out), st
    assert len(site.given) == given and st.phase == "needs_confirmation", st
    again = await server._open_campaign(w2.app, campaign_id=c.campaign_id, confirm_spend=True)
    assert again.phase == "open" and len(site.given) > given, again
    assert json.loads(w2.app.ledger.campaign(c.campaign_id)["uec"])["kind"] == "nodes"
