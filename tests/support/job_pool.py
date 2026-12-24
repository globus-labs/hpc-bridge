"""A pool whose blocks are scheduler jobs of their own, for the queue's, the stop's and the teardown's tests: not tied to
the endpoint its campaign was opened on (`PoolBackend.tied_to_endpoint`), each block a row of the ledger
(`meters_blocks`). Its jobs are jobs of the fake Slurm (`tests/fake_sched.py`), read and cancelled there directly, and
its rows' answers are files its nodes wrote. It stands for a pool kind, and implements no more than the queue asks."""

from __future__ import annotations

import time
import uuid
from collections import Counter
from collections.abc import AsyncIterator
from types import SimpleNamespace
from typing import Any, ClassVar

from hpc_bridge import backends, governance, ledger_session, meter, pool_terms, row_engine, sched_channel
from hpc_bridge.context import facility_key
from hpc_bridge.ledger import JOB_LIVE, LedgerError
from hpc_bridge.models import BlockLeft, CampaignTerms
from hpc_bridge.pool_backend import (
    Answer,
    Ended,
    Listing,
    OpenPool,
    Pause,
    PoolBackend,
    PoolPlan,
    Recovered,
    Room,
    Sent,
    Verdict,
    Wait,
)

RATE = 4.0        # what a block costs an hour, as the fake Slurm's accounting bills one of its jobs
WALL_S = 3600.0   # a block's walltime, as tests/test_campaign_phase3a's POOL asks it


class JobSite:
    """What outlives a server: the jobs in the fake scheduler, the scripts the pool was given, the files its nodes
    wrote — and what goes wrong with them."""

    def __init__(self, w: Any) -> None:
        self.w = w
        self.sched = w.sched
        self.given: dict[str, str] = {}
        self.files: dict[str, str] = {}
        self.by: dict[str, str] = {}      # a job's scheduler id -> its campaign
        self.asked: list[str] = []        # what the queue asked of a pool, in order
        self.deaf = False                 # a cancel does not reach the scheduler
        self.slow = False                 # a cancelled job is still listed
        self.unread = False               # the scheduler gives no answer
        self.lost_submit = False          # the answer to a submit is lost, though the job is there
        self.tied = False                 # a campaign opened now takes hpc-bridge's own pool, tied to its endpoint
        self.sent: Counter[tuple[str, int]] = Counter()   # how often each row was sent, by its batch and index

    # -- the machine --

    def up(self, cid: str | None = None) -> list[str]:
        """The pool jobs (of campaign `cid`) that can bill now, whatever any record says."""
        return [j for j, job in self.sched.jobs().items()
                if j in self.by and cid in (None, self.by[j]) and job["state"] in ("PENDING", "RUNNING")]

    def start(self) -> None:
        for j in self.up():
            self.sched.set(j, state="RUNNING", elapsed=600)

    def idle(self, cid: str | None = None) -> None:
        """The blocks (of campaign `cid`) release themselves."""
        for j in self.up(cid):
            self.sched.set(j, state="COMPLETED", elapsed=900)

    def run(self, n: int | None = None) -> None:
        """The nodes run what waits (`n`: that many of them), and write what each printed."""
        from tests.test_campaign_phase3a import _BlockRunner

        for key in [k for k in self.given if k not in self.files][:n]:
            out: list[Any] = []
            fut = SimpleNamespace(done=lambda: False, finish=out.append)
            _BlockRunner.run_queued(SimpleNamespace(futures=[fut], commands=[self.given[key]]), self.w)
            self.files[key] = out[0].stdout


class _File:
    """The handle of a task: its file, once a node wrote it."""

    def __init__(self, site: JobSite, key: str) -> None:
        self.site, self.task_id = site, key

    def done(self) -> bool:
        return self.task_id in self.site.files

    def cancelled(self) -> bool:
        return False

    def result(self) -> str:
        return self.site.files[self.task_id]


class JobPool(PoolBackend):
    name: ClassVar[str] = "jobs"
    proves_end: ClassVar[bool] = True
    starter: ClassVar[str] = "server"
    tied_to_endpoint: ClassVar[bool] = False
    meters_blocks: ClassVar[bool] = True

    def __init__(self, site: JobSite, rec: dict[str, Any] | None = None) -> None:
        self.site, self.rec = site, rec

    # -- the open --

    async def takes_pools(self, app):
        return None

    def why_no_abort(self, app):
        return None

    def plan(self, app, spec, deadline, backstop):
        worst = RATE * spec.max_blocks * 4   # a few blocks' whole walltime, one after another
        terms = CampaignTerms(
            facility=facility_key(app), max_blocks=spec.max_blocks, workers_per_node=2, walltime=spec.walltime,
            task_walltime_s=spec.task_walltime_s, drain_period_s=spec.drain_period_s, max_idletime_s=60.0, rate=RATE,
            worst_case=worst, basis="a node costs 4 an hour", deadline=sched_channel.iso_utc(deadline) or "", binds="")
        return PoolPlan(spec, {"kind": self.name}, terms, RATE, None, 60.0, 2, None, None, deadline, "billing units",
                        {"nodes": spec.max_blocks}, own="jobs of its own")

    async def prepare(self, app, plan, campaign_id, taken):
        return OpenPool({"kind": self.name, "own": campaign_id}, 7)

    # -- the rows --

    def room(self, app, q, rec):
        led = ledger_session.ledger_of(app)
        up = led.campaign_blocks(rec["id"], states=JOB_LIVE)
        if not up and led.campaign_counts(rec["id"]).get("backlog"):
            self.site.asked.append("submit")
            jid = "job-" + uuid.uuid4().hex[:12]
            try:
                led.reserve_block(rec["id"], jid, session=app.session_token, worst_case=RATE * WALL_S / 3600)
            except LedgerError as exc:
                return Pause(str(exc)) if len(led.campaign_blocks(rec["id"])) else Wait(str(exc))
            native = self.site.sched.add_job(name=f"hpcb-{jid}", timelimit_min=WALL_S / 60)
            self.site.by[native] = rec["id"]
            if self.site.lost_submit:
                led.move_job(jid, only_from=("reserved",), state="submit_unknown")
            else:
                led.move_job(jid, only_from=("reserved",), state="queued", native_id=native, scheduler="slurm")
        return Room(pool_terms.window_of(rec))

    def config_hash(self) -> str:
        return str((self.rec or {})["uec_hash"])

    def send(self, app, q, rows, script, key):
        self.site.asked.append("send")
        self.site.given[key] = script
        self.site.sent.update((r.batch_id, r.idx) for r in rows)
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
        """Read over the exchange, so with nothing bound too: what of its rows a node ran. A row it cannot place is
        not said to have never arrived (`complete`)."""
        assert not groups, "it has no task groups, so it is asked about none"
        files = self.site.files
        if known:
            return Recovered({key: self.read(app, q, None, files[key]) for key in known.values() if key in files})
        strays = [key for key in self.site.given if key not in recorded()]
        return Recovered(strays=[(key, self.read(app, q, None, files[key])) for key in strays if key in files])

    async def look(self, app, q, rec) -> AsyncIterator[Verdict]:
        none: tuple[Verdict, ...] = ()
        for v in none:
            yield v

    async def ready(self, app, q, rec):
        return None

    async def stop_rows(self, app, q, results_dir, deadline):
        return None

    def close(self) -> None:
        return

    # -- its end --

    def why_no_end(self, app, rec):
        if facility_key(app) != rec["facility"] or not sched_channel._can_reach(app):
            return "no login channel of its facility is bound here"
        return None

    async def end(self, app, rec):
        self.site.asked.append("end")
        led = ledger_session.ledger_of(app)
        for j in led.campaign_blocks(rec["id"], states=JOB_LIVE):
            led.move_job(j["id"], only_from=JOB_LIVE, cancel_requested=1)
        if self.site.deaf:
            return Ended("the cancel did not run")
        if not self.site.slow:
            for native in self.site.up(rec["id"]):
                self.site.sched.set(native, state="CANCELLED", elapsed=1200)
        return Ended("its jobs were cancelled", went="sent")

    async def listing(self, app, rec):
        self.site.asked.append("listing")
        if self.site.unread:
            return Listing(False, said="the scheduler gave no answer")
        self.read_blocks(app, rec["id"])
        left = ledger_session.ledger_of(app).campaign_blocks(rec["id"], states=JOB_LIVE)
        return Listing(True, jobs=[str(j["native_id"] or j["id"]) for j in left], quiet=not left)

    def read_blocks(self, app, cid) -> None:
        """The meter's reading of the campaign's blocks, one found by its name first."""
        led = ledger_session.ledger_of(app)
        jobs = self.site.sched.jobs()
        for j in led.campaign_blocks(cid, states=JOB_LIVE):
            if j["native_id"] is None:
                named = [n for n, job in jobs.items() if job["name"] == f"hpcb-{j['id']}"]
                if not named or not led.move_job(j["id"], only_from=("submit_unknown", "reserved"), state="queued",
                                                 native_id=named[0], scheduler="slurm"):
                    continue
                j = led.job(j["id"])
            job = jobs[str(j["native_id"])]
            live, cost = job["state"] in ("PENDING", "RUNNING"), RATE * float(job["elapsed"]) / 3600
            governance.record_reading(led, j, meter.Reading(
                charged=cost, committed=max(0.0, float(j["worst_case"]) - cost) if live else 0.0, state=job["state"],
                source="sacct", live=live), time.time())

    def blocks_left(self, app, q, rec):
        return [BlockLeft(job_id=j["native_id"], how_to_end=f"cancel('{rec['id']}', 'abort')")
                for j in ledger_session.ledger_of(app).campaign_blocks(rec["id"], states=JOB_LIVE)]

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


def job_site(w: Any, monkeypatch: Any) -> JobSite:
    """World `w`'s campaigns opened from here on run on a `JobPool` (while `tied` is not set); one recorded on a pool of
    hpc-bridge's own keeps that one."""
    site = JobSite(w)
    opening, theirs = backends.for_opening, backends.for_campaign
    monkeypatch.setattr(backends, "for_opening", lambda app: opening(app) if site.tied else JobPool(site))
    monkeypatch.setattr(backends, "for_campaign", lambda app, rec: (
        JobPool(site, rec) if rec.get("backend") == JobPool.name else theirs(app, rec)))
    return site
