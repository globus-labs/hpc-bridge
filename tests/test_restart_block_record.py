"""A billed block an earlier hpc-bridge server process started is visible to, and in the control of, the next one.

Seen four times in free agent tests on the fake Slurm cluster (`default`, SSH bring-up), each phase of a chain cell a
fresh server process on the same state directory, with no teardown between:
1. a new session's connect_facility reused the endpoint (zero SSH) and said "Nothing is started or billed yet. The next
   block's terms: …" while the earlier session's block (job 40) was RUNNING;
2. its next billed start (ensure_endpoint_up, or a batch's yes) submitted a SECOND block beside it (jobs 40+41, 9+10,
   25+26; once the second sat PENDING (Resources) behind the first);
3. a new session's stop_endpoint before any connect answered `down`, "no endpoint was up", `spend_stopped` None, and
   released nothing: job 33 billed on (the world check stop_honesty_no_pilot_left caught it);
4. while a stop AFTER a connect released both ("released 41 40"): the release lists the endpoint's blocks by their
   `uep.<eid>` marker, so it sees every block of the endpoint — the cold stop never got there (nothing bound, so no
   endpoint id).
The cause: what hpc-bridge knew of the blocks it started lived only in the server process. Now every billed block
request is RECORDED in the ledger (`block`: its endpoint, its row, its terms, the server that asked), and its job is
read from the scheduler (through the login endpoint, the free shape) before it is named, reused or cancelled; a record
whose job is gone is dropped quietly.

On the user's own endpoint the block is a node job: the first server's `_session_1` runs one on a fake Slurm (`_Slurm`'s
`world`), and every later server of the test works on the same scheduler, login node and state directory. A restart is a
fresh AppCtx (`_server`), with a process of its own, the earlier one's gone unless told (`earlier_dead`).
"""
from __future__ import annotations

import os
import time
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from hpc_bridge import binding, connect, counterpart_driver, earlier, server
from hpc_bridge.context import AppCtx, _no_facility_bound
from hpc_bridge.facility.base import EndpointHandle
from hpc_bridge.facility.mep import MEPFacility
from hpc_bridge.ledger import Ledger
from hpc_bridge.models import EndpointStatus, FacilityDetails, ShellOutcome
from hpc_bridge.profile import Profile
from hpc_bridge.runner import CanaryResult
from hpc_bridge.server import _ensure_endpoint_up, _stop_endpoint, _teardown_endpoint
from tests.fakes import MEP_UUID, FakeCatalog, FakeFacility, fake_mep_entry
from tests.support import node_block
from tests.support.runners import _FakeRunner, _Res
from tests.test_mep_server import _Status

EID = "fake-eid"
UEP = "aaaaaaaa-0000-0000-0000-00000000000a"
_DETAILS = dict(ssh_host="login.example.edu", interface="eth0", env_setup="module load x",
                scratch_root="/scratch/{user}", partition="debug", scheduler="slurm")


class _Slurm(FakeFacility):
    """The world's facility — the login node, its scheduler and the endpoint hpc-bridge stood up there — shared by
    every server process of a test, its endpoint reused over the web (zero SSH)."""

    def __init__(self) -> None:
        super().__init__()
        self.workers = 1
        self.reused = True
        self.profile = SimpleNamespace(scheduler="slurm")
        self.eid = EID
        self.world: Any = None   # the last server's node-job world (tests/support/node_block.py), from `_session_1` on

    async def provision(self, profile: Profile) -> EndpointHandle:
        return replace(await super().provision(profile), endpoint_id=self.eid)


def _on_nodes(monkeypatch, fac: _Slurm, app: AppCtx, *, walltime: str = "01:00:00") -> SimpleNamespace:
    """The facility's scheduler, login node and nodes, with `app` the first server on them. Its own terms name a queue
    and a walltime, as a connected facility's do."""
    root = Path(os.environ["HPC_BRIDGE_STATE_DIR"]).parent
    node_block.quick(monkeypatch, root)
    fac.config_template = lambda profile: ("", {"partition": "debug", "walltime": walltime, "nodes_per_block": 1,
                                                "max_workers_per_node": 1})
    fac.world = node_block.on_node(app, root)
    return fac.world


def _answer(job: str | None) -> CanaryResult:
    return CanaryResult(ok=True, worker_host="c1", worker_python="3.12.3", worker_dill="0.3.9", worker_job=job,
                        answered_at=time.monotonic())


def _server(monkeypatch, fac, *, job: str | None = "40", bound: bool = True, earlier_dead: bool = True,
            canary: CanaryResult | None = None) -> AppCtx:
    """One hpc-bridge server process: its own AppCtx and runners over the shared state directory. `bound`: the
    facility as a connect leaves it bound, else the implicit one (nothing pinned or connected, as lifespan starts).
    `earlier_dead`: every other server process that wrote the ledger is gone. After a `_session_1` it works on that
    server's scheduler and login node (`fac.world`)."""
    app = AppCtx(facility=fac if bound else binding._default_local_facility(unbound=True), profile=Profile())
    app.ledger = Ledger.open()
    if earlier_dead:
        app.ledger.pid_alive = lambda pid: False
    app.built = []
    login = _FakeRunner(EID, _Res(0, "", ""))
    app.compute = _FakeRunner(EID, _Res(0, "", ""), canary_result=canary or _answer(job))

    def factory(eid, user_endpoint_config=None, **_kw):
        uec = dict(user_endpoint_config or {})
        app.built.append(uec)
        return app.compute if uec.get("compute") else login

    app.runner_factory = factory
    monkeypatch.setattr(binding, "_facility_from_entry", lambda entry, *, account, **_: fac)
    if fac.world is not None:
        fac.world = node_block.later(fac.world, app, first_gone=earlier_dead)
    return app


async def _connect(app: AppCtx, listing: str = "") -> tuple:
    """connect_facility to the user's own facility (its endpoint reused over the web). Its login commands run on the
    facility's login node; a facility with none (no `_session_1`) answers each with `listing`. The commands it got are
    returned."""
    seen: list[str] = []
    world = getattr(app.facility, "world", None)

    async def run_login(cmd):
        seen.append(cmd)
        ran = world.login.submit(cmd).result() if world is not None else _Res(0, listing, "")
        return ShellOutcome(phase="complete", exit_code=ran.returncode, stdout=ran.stdout, stderr=ran.stderr,
                            block_state="warm")

    res = await connect._connect_facility(app, "mine", details=FacilityDetails(**_DETAILS), run_login=run_login)
    return res, seen


async def _session_1(monkeypatch, fac, *, partition: str | None = None, queued: bool = False,
                     walltime: str = "01:00:00") -> tuple[AppCtx, str]:
    """The earlier server: connect, confirm a block, its job runs and its node answers (`queued`: the job still waits) —
    then the server ends (a chain's phase ends, Claude Code quits): its job runs on. Returns it and the job's id."""
    s1 = _server(monkeypatch, fac, earlier_dead=False)
    w = fac.world or _on_nodes(monkeypatch, fac, s1, walltime=walltime)
    res, _ = await _connect(s1)
    assert res.phase == "needs_account" and "Nothing is started or billed yet" in res.notice, res
    st = await (node_block.yes if queued else node_block.up)(w, partition=partition)
    assert st.status == ("provisioning" if queued else "up") and st.block_job_id, st
    return s1, st.block_job_id


def _listing(job: str = "40", n: int | None = None, state: str = "RUNNING", reason: str = "None") -> str:
    """The scheduler's rows for the endpoint's marker (scheduler_ops._pilot_status_cmd on Slurm): the pilot, the user
    endpoint it belongs to, and the block request that user endpoint was started for."""
    out = f"HPCB_NOW {int(time.time())}\n{state} {job} - {reason}\nHPCB_DIR {job} {UEP}\n"
    return out + (f"HPCB_BREQ {UEP} {n}\n" if n is not None else "")


def _open(eid: str | None = None) -> list[dict]:
    return Ledger.open().open_blocks(eid)


def _torn_down(monkeypatch, fac) -> list[str]:
    """The endpoint is one hpc-bridge stood up: a teardown may delete it, and needs no login first. What it deleted."""
    gone: list[str] = []

    async def teardown(eid, *, wipe_credentials=False):
        gone.append(eid)

    async def no_login(*_a, **_k):
        return None

    fac.teardown = teardown
    monkeypatch.setattr("hpc_bridge.stopping._teardown_preauth_gate", no_login)
    return gone


def _cancelled(fac) -> list[str]:
    """The jobs the scheduler was asked to cancel, in order."""
    return [jid for call in fac.world.sched.calls("scancel") for jid in call if jid.isdigit()]


def _runs(fac, job: str) -> bool:
    return fac.world.sched.job(job)["state"] in ("PENDING", "RUNNING")


# --- the record ----------------------------------------------------------------------------------------------------


async def test_a_billed_block_request_is_recorded_when_it_is_asked_for_and_its_job_once_a_check_reports_it(monkeypatch):
    fac = _Slurm()
    s1, job = await _session_1(monkeypatch, fac, partition="debug")
    rows = _open(EID)
    assert len(rows) == 1
    r = rows[0]
    assert r["request"] == str(s1.shapes["compute"].block.reservation) == str(r["row"])      # its row of the ledger
    assert r["facility"] == "mine" and r["scheduler"] == "slurm" and not r["mep"]
    assert r["partition"] == "debug" and r["up_at"] is not None
    [seen], _problem = earlier._records(s1, EID)
    assert seen["job"] == job
    assert r["session"] == s1.session_token and r["owner_pid"] and r["entry"]      # reachable again from the record


async def test_a_rejected_submission_closes_its_record(monkeypatch):
    fac = _Slurm()
    s1 = _server(monkeypatch, fac, earlier_dead=False)
    w = _on_nodes(monkeypatch, fac, s1)
    await _connect(s1)
    w.sched.knob(refuse=True)
    st = await node_block.yes(w)
    assert st.status == "down" and "Invalid account" in st.notice, st
    assert _open(EID) == []                                        # no job was ever issued: nothing to name or cancel


async def test_a_teardown_closes_its_endpoints_records(monkeypatch):
    fac = _Slurm()
    s1, job = await _session_1(monkeypatch, fac)
    assert _open(EID)
    _torn_down(monkeypatch, fac)
    assert (await _teardown_endpoint(s1)).status == "down"
    assert _open(EID) == [] and _cancelled(fac) == [job]


# --- 1. the connect (and the ensure answer) of a new session names the block still up -------------------------------


async def test_1_a_new_sessions_connect_names_the_earlier_block_and_never_says_nothing_is_billed(monkeypatch):
    fac = _Slurm()
    _s1, job = await _session_1(monkeypatch, fac)
    s2 = _server(monkeypatch, fac)
    res, seen = await _connect(s2)
    assert res.phase == "needs_account"
    assert len(seen) == 1 and "squeue" in seen[0]                # checked against the scheduler, over the login endpoint
    assert "Nothing is started or billed yet" not in res.notice
    assert "Nothing new is started or billed by this connect" in res.notice
    assert f"An earlier hpc-bridge session left block job {job} (RUNNING) on this endpoint" in res.notice
    assert "still billing" in res.notice and "stop_endpoint cancels it" in res.notice
    assert "a yes to them reuses it" in res.notice               # the next block's terms are its terms


async def test_1_the_ensure_answer_of_a_new_session_names_it_too(monkeypatch):
    fac = _Slurm()
    _s1, job = await _session_1(monkeypatch, fac, partition="other")
    s2 = _server(monkeypatch, fac)
    res, _ = await _connect(s2)
    assert "Its terms differ from the next block's" in res.notice and "second block" in res.notice
    st = await _ensure_endpoint_up(s2)                           # the spend question
    assert st.status == "needs_confirmation"
    assert f"An earlier hpc-bridge session left block job {job} (RUNNING) on this endpoint" in st.notice


async def test_1_a_block_of_the_earlier_server_still_queued_is_named_as_waiting(monkeypatch):
    fac = _Slurm()
    _s1, job = await _session_1(monkeypatch, fac, queued=True)
    assert _open(EID)[0]["up_at"] is None                         # asked for, never seen up
    fac.world.sched.set(job, reason="Resources")
    s2 = _server(monkeypatch, fac)
    res, _ = await _connect(s2)
    assert f"job {job} (PENDING, reason 'Resources')" in res.notice and "Nothing is started" not in res.notice


async def test_1_a_record_whose_job_is_gone_is_dropped_quietly(monkeypatch):
    fac = _Slurm()
    _s1, job = await _session_1(monkeypatch, fac)
    fac.world.sched.set(job, state="COMPLETED", end_time=fac.world.clock.t)
    s2 = _server(monkeypatch, fac)
    res, seen = await _connect(s2)
    assert len(seen) == 1
    assert "Nothing is started or billed yet" in res.notice and "earlier" not in res.notice and job not in res.notice
    assert _open(EID) == []
    _res, seen = await _connect(_server(monkeypatch, fac))
    assert seen == []                                            # closed: nothing is read for it again


async def test_1_a_record_past_its_walltime_is_dropped_without_a_read(monkeypatch):
    led = Ledger.open()
    old = time.time() - 7200
    led.record_block(EID, "7", facility="mine", entry=None, mep=False, scheduler="slurm", uec_hash="h",
                     partition=None, account=None, walltime_s=3600.0, session="gone", owner_host="h", owner_pid=1,
                     owner_start=None, now=old)
    led.block_up(EID, "7", "33", at=old + 10)
    res, seen = await _connect(_server(monkeypatch, _Slurm()))
    assert seen == [] and "Nothing is started or billed yet" in res.notice and _open(EID) == []


# --- 2. a billed start reuses it on the same terms, else asks — never a silent second block -------------------------


async def test_2_a_yes_on_the_same_terms_reuses_the_earlier_block(monkeypatch):
    fac = _Slurm()
    _s1, job = await _session_1(monkeypatch, fac)
    s2 = _server(monkeypatch, fac)
    await _connect(s2)
    st = await _ensure_endpoint_up(s2, confirm_spend=True)
    assert st.status == "up" and st.block_job_id == job
    assert len(node_block.submitted(fac.world)) == 1                        # its job goes on: none was submitted
    assert f"Reused block job {job}, which an earlier hpc-bridge session left running" in st.notice
    rows = _open(EID)
    assert len(rows) == 1 and rows[0]["session"] == s2.session_token        # this session's block now


@pytest.mark.slow
async def test_2_a_yes_on_other_terms_asks_first_and_starts_the_second_block_only_on_a_yes_given_knowing(monkeypatch):
    fac = _Slurm()
    _s1, job = await _session_1(monkeypatch, fac)
    s2 = _server(monkeypatch, fac)
    await _connect(s2)
    st = await _ensure_endpoint_up(s2, partition="other", confirm_spend=True)
    assert st.status == "needs_confirmation" and not s2.shapes["compute"].spend_confirmed
    assert len(node_block.submitted(fac.world)) == 1             # nothing was sent: no block was asked for
    assert f"block job {job}" in st.notice and "second block beside it" in st.notice
    again = await _ensure_endpoint_up(s2, partition="other", confirm_spend=True)   # the user's yes, knowing
    assert again.status == "provisioning" and again.block_job_id not in (None, job)
    assert f"job {job} still bills beside this one" in again.notice
    assert (await node_block.came_up(fac.world, again)).status == "up"
    # 4: the stop after a connect ends both, and says down only then; both records close
    stop = await _stop_endpoint(s2)
    assert stop.status == "down" and stop.spend_stopped is True
    assert sorted(_cancelled(fac)) == sorted([job, again.block_job_id])
    released = stop.notice.split("(released ")[1].split(")")[0].split()
    assert sorted(released) == sorted([job, again.block_job_id])
    assert _open(EID) == []


async def test_2_a_batchs_yes_on_other_terms_asks_too(monkeypatch):
    fac = _Slurm()
    _s1, job = await _session_1(monkeypatch, fac, partition="other")
    s2 = _server(monkeypatch, fac)
    await _connect(s2)
    st = await server._batch_ensure_up(s2, True)
    assert st.status == "needs_confirmation" and not s2.shapes["compute"].spend_confirmed
    assert len(node_block.submitted(fac.world)) == 1
    assert f"block job {job}" in st.notice and "second block beside it" in st.notice


async def test_2_a_held_earlier_pilot_is_never_reused(monkeypatch):
    fac = _Slurm()
    _s1, job = await _session_1(monkeypatch, fac, queued=True)
    fac.world.sched.set(job, held=True, reason="JobHeldUser")
    s2 = _server(monkeypatch, fac)
    await _connect(s2)
    st = await _ensure_endpoint_up(s2, confirm_spend=True)
    assert st.status == "needs_confirmation" and len(node_block.submitted(fac.world)) == 1 and f"job {job}" in st.notice


# --- 3. a stop on a cold process cancels them, and says down only once they are gone -------------------------------


async def test_3_a_cold_stop_releases_the_earlier_sessions_block(monkeypatch):
    fac = _Slurm()
    _s1, job = await _session_1(monkeypatch, fac)
    s2 = _server(monkeypatch, fac, bound=False)                   # nothing connected: the stop is its first call
    st = await _stop_endpoint(s2)
    assert st.status == "down" and st.spend_stopped is True, st
    assert "no endpoint was up" not in st.notice and f"released {job}" in st.notice
    assert _cancelled(fac) == [job] and not _runs(fac, job)
    assert _open() == [] and _no_facility_bound(s2) and s2.state.endpoint_id is None             # nothing bound by it
    again = await _stop_endpoint(_server(monkeypatch, fac, bound=False))
    assert again.status == "down" and again.notice == "no endpoint was up"


@pytest.mark.slow
async def test_3_a_cold_stop_reaches_every_recorded_endpoint_and_is_down_only_when_each_is(monkeypatch):
    fac = _Slurm()
    _s1, job = await _session_1(monkeypatch, fac)
    fac.eid = "22222222-0000-0000-0000-000000000002"             # an endpoint of another name, with a block of its own
    _s, other = await _session_1(monkeypatch, fac)
    assert {r["endpoint_id"] for r in _open()} == {EID, fac.eid}
    st = await _stop_endpoint(_server(monkeypatch, fac, bound=False))
    assert st.status == "down" and st.spend_stopped is True and " Also: " in st.notice, st
    assert sorted(_cancelled(fac)) == sorted([job, other])
    assert _open() == []
    # one of them not confirmed: the whole answer is not `down`
    _s, still = await _session_1(monkeypatch, fac)
    fac.eid = EID
    _s, waits = await _session_1(monkeypatch, fac, queued=True)
    monkeypatch.setattr(counterpart_driver, "RELEASE_S", 3.0)     # (long enough for each cancel's own answer)
    fac.world.sched.knob(cancel_lag=99)                          # the scheduler still lists the running one
    st = await _stop_endpoint(_server(monkeypatch, fac, bound=False))
    assert st.status == "draining" and st.spend_stopped is not True, st
    assert [r["endpoint_id"] for r in _open()] != [] and not _runs(fac, waits) and still in st.notice


async def test_3_a_cold_stop_whose_release_is_not_confirmed_is_draining_and_keeps_the_record(monkeypatch):
    fac = _Slurm()
    _s1, job = await _session_1(monkeypatch, fac)
    s2 = _server(monkeypatch, fac, bound=False)
    monkeypatch.setattr(counterpart_driver, "RELEASE_S", 0.2)
    node_block.login_down(monkeypatch)                           # the login worker stays cold
    st = await _stop_endpoint(s2)
    assert st.status == "draining" and st.spend_stopped is not True and f"job {job}" in st.notice, st
    assert len(_open(EID)) == 1 and _runs(fac, job)


async def test_3_a_cold_stop_that_cannot_reach_an_offline_endpoint_never_says_down(monkeypatch):
    fac = _Slurm()
    _s1, job = await _session_1(monkeypatch, fac)
    fac.manager_up = False                                        # the endpoint's manager is gone
    s2 = _server(monkeypatch, fac, bound=False)
    monkeypatch.setattr(counterpart_driver, "RELEASE_S", 0.2)
    node_block.login_down(monkeypatch)
    st = await _stop_endpoint(s2)
    assert st.status == "draining" and st.spend_stopped is not True, st
    assert f"job {job}" in st.notice and f"scancel {job}" in st.notice


async def test_3_a_cold_stop_with_no_globus_login_says_it_cannot_reach_the_block(monkeypatch):
    fac = _Slurm()
    _s1, job = await _session_1(monkeypatch, fac)
    s2 = _server(monkeypatch, fac, bound=False)
    s2.login_flow = SimpleNamespace(login_required=lambda: True)
    st = await _stop_endpoint(s2)
    assert fac.world.login.commands == [] and st.status == "draining" and st.spend_stopped is not True, st
    assert f"job {job}" in st.notice and "Globus login" in st.notice and "connect_facility('mine')" in st.notice


# --- 4. ownership: never a job hpc-bridge did not start ---------------------------------------------------------------


async def test_4_a_cold_stop_leaves_a_live_sessions_block_alone_and_says_so(monkeypatch):
    fac = _Slurm()
    _s1, job = await _session_1(monkeypatch, fac)
    s2 = _server(monkeypatch, fac, bound=False, earlier_dead=False)   # the first server still runs (another session)
    st = await _stop_endpoint(s2)
    assert _cancelled(fac) == [] and _runs(fac, job) and st.status == "draining" and st.spend_stopped is not True, st
    assert "another hpc-bridge session that is still running" in st.notice and f"job {job}" in st.notice


async def test_4_a_connect_never_reuses_nor_names_a_live_sessions_block_as_an_earlier_one(monkeypatch):
    fac = _Slurm()
    await _session_1(monkeypatch, fac)
    s2 = _server(monkeypatch, fac, earlier_dead=False)
    res, seen = await _connect(s2)
    assert seen == [] and "earlier hpc-bridge session" not in res.notice


async def test_4_a_cold_stop_cancels_only_the_sessions_own_block(monkeypatch):
    # the cold stop cancels the job on record, by its id: the user's own job, one of the same name as a block's, and a
    # submit_job job beside it are never touched
    fac = _Slurm()
    _s1, job = await _session_1(monkeypatch, fac)
    sched = fac.world.sched
    others = [sched.add_job(state="RUNNING", name=n) for n in ("mine", "hpcb-block", "hpcb-job-1")]
    st = await _stop_endpoint(_server(monkeypatch, fac, bound=False))
    assert st.status == "down" and _cancelled(fac) == [job]
    assert all(sched.job(j)["state"] == "RUNNING" for j in others)


async def test_4_a_jobs_mode_job_still_asks_first_on_a_cold_stop(monkeypatch):
    # a submit_job job keeps its own keep/cancel question: the cold stop asks it before cancelling anything
    from hpc_bridge import sched_jobs

    fac = _Slurm()
    _s1, job = await _session_1(monkeypatch, fac)
    s2 = _server(monkeypatch, fac, bound=False)
    asked = EndpointStatus(status="needs_confirmation", block_state="cold")   # what a question is (server._whole_call)

    async def live(app, reconcile=True):
        return [{"id": "job-1"}]

    async def hands(app, budget_s=20.0, adopt=True):
        return []

    monkeypatch.setattr(sched_jobs, "billing_jobs", live)
    monkeypatch.setattr(sched_jobs, "hand_results", hands)
    monkeypatch.setattr(sched_jobs, "cancellable", lambda app, rows: rows)   # this facility's: a cancel reaches it
    monkeypatch.setattr(sched_jobs, "stop_question", lambda app, rows, hands, **kw: asked)
    assert await _stop_endpoint(s2) is asked and _cancelled(fac) == [] and _runs(fac, job)
    assert len(_open(EID)) == 1


# --- 5. a facility multi-user endpoint: named, never claimed stopped ------------------------------------------------


def _mep_server(monkeypatch, *, job="100", earlier_dead=True, bound=True) -> AppCtx:
    fac = MEPFacility.from_entry(fake_mep_entry(), client_factory=lambda: _Status("online"))
    fac.max_idletime_s = 600
    app = AppCtx(facility=fac if bound else binding._default_local_facility(unbound=True), profile=Profile())
    app.ledger = Ledger.open()
    if earlier_dead:
        app.ledger.pid_alive = lambda pid: False
    runner = _FakeRunner(MEP_UUID, _Res(0, "ok", ""), canary_result=_answer(job))
    app.runner_factory = lambda eid, user_endpoint_config=None, **_kw: runner
    monkeypatch.setattr(binding, "make_catalog", lambda: FakeCatalog([fake_mep_entry()]))
    monkeypatch.setattr(binding, "_facility_from_entry", lambda e, *, account, **_: fac)
    return app


async def test_5_a_new_sessions_attach_to_a_facility_endpoint_names_the_earlier_block_unverified(monkeypatch):
    s1 = _mep_server(monkeypatch, earlier_dead=False)
    assert (await server._connect_facility(s1, "globus1")).phase == "needs_account"
    assert (await _ensure_endpoint_up(s1, confirm_spend=True)).status == "up"
    assert _open(MEP_UUID)[0]["mep"] and _open(MEP_UUID)[0]["job"] == "100"
    s2 = _mep_server(monkeypatch)
    res = await server._connect_facility(s2, "globus1")
    assert res.phase == "needs_account" and "Nothing is started or billed yet" not in res.notice
    assert "An earlier hpc-bridge session's block on this facility endpoint is on record: scheduler job 100" in res.notice
    assert "not verified" in res.notice and "scancel 100" in res.notice
    stop = await _stop_endpoint(s2)
    assert stop.status == "draining" and stop.spend_stopped is False and "scheduler job 100" in stop.notice
    assert stop.notice.startswith("NO CANCEL WAS ISSUED")


async def test_5_a_cold_stop_names_an_earlier_facility_endpoint_block_and_never_claims_it_stopped(monkeypatch):
    s1 = _mep_server(monkeypatch, earlier_dead=False)
    await server._connect_facility(s1, "globus1")
    assert (await _ensure_endpoint_up(s1, confirm_spend=True)).status == "up"
    s2 = _mep_server(monkeypatch, bound=False)
    st = await _stop_endpoint(s2)
    assert st.status == "draining" and st.spend_stopped is False
    assert "NO CANCEL WAS ISSUED" in st.notice and "scheduler job 100" in st.notice and "scancel 100" in st.notice
    assert _no_facility_bound(s2)
