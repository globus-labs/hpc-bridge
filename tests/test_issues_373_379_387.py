"""Three issues a user's agent filed on 0.1.35 (ALCF Polaris, PBS, the personal route), each reproduced at its own
numbers. Each test here fails on v0.1.35's code (the tests themselves run there unchanged) and passes on this branch;
the docstrings say which change fixed what.

- #373: submit_job's whole-node PBS jobs asked `place=excl` without `scatter`, so Polaris put two 32-cpu chunks on each
  64-cpu host (`nodes=10` ran on 5). Fixed on main by #369 (train #374, `resources.WHOLE_NODE_PLACE`). Every whole-node
  PBS path is pinned here: a job (an array too), a block of the personal route, a campaign pool's block, a swarm's job
  and an SSH handoff's config.
- #379: the login shape stayed `cold_start` for hours on a login node at load ~336: the canary ran ~7.3 s on the
  worker (cut at its 7 s walltime) and its answer landed just past the 8 s wait. Main's #372 (train #374) learns the
  wait from the node's own answers (`GlobusRunner.check_wait`). That learning lived in the runner, and every
  connect_facility re-binds and builds a new one, so a connect's own check on such a node waited the base 8 s again
  and missed. Each later connect missed the same way, even after run_shell had learnt the wait. This branch carries the
  login runner's learnt wait and its worker's last proof of life over to the runner that replaces it on the same
  endpoint (`GlobusRunner.learnt` / `carry`, `AppCtx.check_learning`). The memory is dropped when hpc-bridge starts
  the endpoint afresh.
- #387: the PBS meter never read once `qstat -x -f -F json` passed the SDK's 2,001-line cut (27 jobs of history, 2,272
  lines): `HPCB_QSTAT_BEGIN` was cut away and the read said "qstat did not answer in time". Fixed on main by #372's
  on-node reduction (`meter.pbs_reduce`, `pbs_one_line`) and `meter.CUT_WORDS`; #376 did the same for the other reads.
"""
from __future__ import annotations

import asyncio
import concurrent.futures
import dataclasses
import io
import json
import os
import shutil
import subprocess
import sys
import threading
import time
from types import SimpleNamespace

import pytest

from hpc_bridge.models import PartitionShape

_BASH = shutil.which("bash")
needs_bash = pytest.mark.skipif(_BASH is None, reason="needs bash")

# Polaris's whole-node queues as the catalog says them: 32 cores (PBS counts 64: two threads each), node-hours
SCALING = PartitionShape(name="debug-scaling", kind="whole_node", cores=32, memory_gb=512, gpus=4)
PREEMPTABLE = PartitionShape(name="preemptable", kind="whole_node", cores=32, memory_gb=512, gpus=4)
SCATTER_EXCL = "#PBS -l place=scatter:excl"


def _pbs_heads(text: str) -> list[str]:
    return [ln for ln in text.splitlines() if ln.startswith("#PBS ")]


# ==== #373: one chunk per host on every whole-node PBS path ============================================================

@pytest.fixture
def polaris(tmp_path):
    from tests.fake_sched import FakeSched
    from tests.test_batch_phase2a import _app

    sched = FakeSched(tmp_path / "sched", scheduler="pbs", user="u")
    return SimpleNamespace(sched=sched, app=_app(tmp_path, sched, scheduler="pbs", partitions=[SCALING, PREEMPTABLE]))


@needs_bash
@pytest.mark.parametrize(("nodes", "partition", "array"), [(10, "debug-scaling", None), (2, "preemptable", None),
                                                           (10, "debug-scaling", "0-3")])
async def test_373_a_whole_node_job_asks_one_chunk_per_host(polaris, nodes, partition, array):
    """The issue's script: `submit_job(nodes=N)` on a Polaris whole-node queue wrote `select=N:ncpus=32` with
    `place=excl` alone, and PBS packed two chunks on each host (10 nodes on 5 hosts, 2 on 1). Now `place=scatter:excl`
    — N chunks, N hosts — and the terms still count N node-hours an hour. An array's script is the same script."""
    from tests.test_batch_phase2a import _confirmed

    kw = {"array": array} if array else {}
    out = await _confirmed(polaris.app, command="hostname", partition=partition, nodes=nodes,
                           envelope={"cap": 1000}, **kw)
    heads = _pbs_heads(polaris.sched.job(out.job.native_id)["script"])
    assert f"#PBS -l select={nodes}:ncpus=32" in heads, heads           # the catalog's cores: the physical count
    assert SCATTER_EXCL in heads and "#PBS -l place=excl" not in heads, heads
    assert out.terms.rate == pytest.approx(float(nodes)), out.terms     # nodes asked are hosts held
    if array:
        assert "#PBS -J 0-3" in heads, heads


def _polaris_personal():
    """Polaris's personal route as the server sees it: hpc-bridge's own endpoint over SSH, a REAL SlurmFacility built
    from the bundled registry entry (its PBS template, its wire), coming up warm."""
    from hpc_bridge.catalog.bundled import BundledCatalog
    from hpc_bridge.facility.remote import SlurmFacility, profile_from_catalog_entry
    from hpc_bridge.profile import Profile
    from hpc_bridge.server import AppCtx
    from tests.test_resource_requests import _Sized
    from tests.test_spend_terms import _runners

    entry = asyncio.run(BundledCatalog().get("polaris")).route("personal")
    real = SlurmFacility(profile_from_catalog_entry(entry, user="u", account="MyProject"), cli=None)
    real.takes_resources = True
    app = AppCtx(facility=_Sized(real), profile=Profile())
    _runners(app)
    return app


def test_373_a_block_of_the_personal_route_asks_one_chunk_per_host():
    """A session block on the personal route (hpc-bridge's own PBS template: parsl writes `select=<nodes>:ncpus=32` and
    has no placement setting, so the line rides scheduler_options after the facility's `filesystems=home`). On 0.1.35 a
    whole node of known cores asked no placement at all: the queue's default could pack the chunks."""
    app = _polaris_personal()
    for nodes in (10, 1):
        wire = app.facility.dispatch_uec({"compute": True, "partition": "debug-scaling", "nodes_per_block": nodes})
        assert wire.get("cpus_per_node") == 32, wire
        assert str(wire.get("scheduler_options") or "").splitlines()[-1:] == [SCATTER_EXCL], wire


def test_373_a_campaign_pools_block_asks_one_chunk_per_host():
    """A campaign's pool on the personal route runs one-node blocks of its partition, sent through the same wire: each
    block's qsub asks `scatter:excl` too (on 0.1.35, nothing)."""
    from hpc_bridge import pool

    app = _polaris_personal()
    spec = pool.PoolSpec(max_blocks=4, walltime="00:30:00", walltime_s=1800.0, task_walltime_s=60.0,
                         drain_period_s=60, partition="preemptable", account="MyProject")
    plan = pool._plan(app, spec, time.time() + 3600, None)
    wire = app.facility.dispatch_uec(plan.uec)
    assert wire.get("nodes_per_block") == 1 and wire.get("cpus_per_node") == 32, wire
    assert str(wire.get("scheduler_options") or "").splitlines()[-1:] == [SCATTER_EXCL], wire


def test_373_a_swarms_job_asks_one_whole_host_per_chunk():
    """A swarm's request already asked `scatter:excl` on 0.1.35 (the issue quotes it as the model to follow): pinned
    beside the other paths."""
    from hpc_bridge import swarm

    req = swarm._request_line("pbs", 10, "01:00:00", "debug-scaling", "MyProject")
    assert "-l select=10 -l place=scatter:excl" in req, req


@needs_bash
async def test_373_an_ssh_pbs_handoffs_config_asks_one_chunk_per_host(tmp_path):
    """export_handoff on an SSH route: the consumer renders hpc-bridge's own PBS template from the record's config as it
    is, so the config carries the placement itself (on 0.1.35, none: its chunks could share a host)."""
    from tests.support.facility_world import _ssh_app
    from tests.support.handoff_calls import _export

    app = _ssh_app(tmp_path, scheduler="pbs", partitions=(SCALING,))
    ask = await _export(app, {"partition": "debug-scaling", "walltime": "00:30:00", "nodes_per_block": 4,
                              "max_blocks": 1})
    assert ask.phase == "needs_confirmation", ask
    assert str(ask.user_endpoint_config.get("scheduler_options") or "").endswith(SCATTER_EXCL), ask


# ==== #379: a loaded login node ========================================================================================
# The issue's numbers: the canary ran 7.3–7.4 s on the worker (cut at its own walltime: the base 8 s wait less one) and
# its answer landed past the client's 8 s wait. Its trip there and back on a node at load ~336 is not in the logs; these
# tests take two answer times that fit them: 8.4 s (1 s of trip) and 9.6 s (2 s). Scaled by 1/20 so they run in
# seconds: the base wait 0.4 s, the answers 0.42 s and 0.48 s. Calls "minutes apart" are made by ageing the clocks.

SCALE = 20.0
BASE = 8.0 / SCALE
_CANARY_OUT = "HPCB_CANARY\n3.13.18 0.4.0 polaris-login-02\nHPCB_JOB \n"
MYBALANCE = """
Allocation     Type    SU Limit    SU Usage   SU Usage  SU Balance
Account                           (account)     (user)
=============  ====  ==========  ========== ==========  ==========
abc123456       CPU     10001.0      1014.9      214.4      8986.1
"""


class _Res:
    def __init__(self, stdout="", rc=0, stderr=""):
        self.stdout, self.returncode, self.stderr = stdout, rc, stderr


class _LoadedLoginNode:
    """An SDK Executor for a login node at load ~336: each check is answered `answer_s` after it is sent; any other
    command (the allocation listing) at once. `checks`: every check sent, on every Executor of the node."""

    def __init__(self, answer_s: float, checks: list) -> None:
        self.answer_s, self.checks = answer_s, checks
        self.timers: list[threading.Timer] = []

    def submit(self, fn, **kw):
        fut: concurrent.futures.Future = concurrent.futures.Future()
        check = "HPCB_CANARY" in str(kw.get("script", ""))
        fut.task_id = f"tid-{id(fut)}"
        if check:
            self.checks.append(fut)
        res = _Res(_CANARY_OUT if check else MYBALANCE)
        t = threading.Timer(self.answer_s if check else 0.01, lambda: fut.done() or fut.set_result(res))
        t.daemon = True
        t.start()
        self.timers.append(t)
        return fut

    def shutdown(self, wait=True, cancel_futures=False):
        for t in self.timers:
            t.cancel()


def _loaded_app(monkeypatch, answer_s: float):
    """A server whose login shape runs on that node: REAL GlobusRunners, the base wait scaled."""
    from hpc_bridge import warmth
    from hpc_bridge.profile import Profile
    from hpc_bridge.runner import GlobusRunner
    from hpc_bridge.server import AppCtx
    from tests.fakes import FakeFacility

    monkeypatch.setattr(warmth, "canary_timeout_s", lambda: BASE)
    checks: list = []
    f = FakeFacility()
    f.workers = 1
    app = AppCtx(facility=f, profile=Profile())

    def factory(eid, user_endpoint_config=None, walltime=None, timeout=120.0, **_kw):
        return GlobusRunner(eid, executor_factory=lambda: _LoadedLoginNode(answer_s, checks), timeout=timeout,
                            walltime=walltime, user_endpoint_config=user_endpoint_config)

    app.runner_factory = factory
    app.checks = checks
    return app


def _minutes_later(app, seconds: float = 180.0) -> None:
    """The agent's next call, `seconds` later: every clock the login shape keeps moves back by that much."""
    rt = app.shapes.get("login")
    if rt is None:
        return
    r = rt.runner
    for name in ("_canary_done_at", "_last_proof"):
        if r is not None and getattr(r, name, None) is not None:
            setattr(r, name, getattr(r, name) - seconds)
    for name in ("warm_confirmed_at", "last_proof_at"):
        if getattr(rt.block, name, None) is not None:
            setattr(rt.block, name, getattr(rt.block, name) - seconds)
    for key, taught in list((getattr(app, "check_learning", None) or {}).items()):
        wait, proof = _parts(taught)
        if proof is not None:
            app.check_learning[key] = (dataclasses.replace(taught, proof=proof - seconds)
                                       if dataclasses.is_dataclass(taught) else (wait, proof - seconds))
    for key, since in list((getattr(app, "worker_since", None) or {}).items()):
        app.worker_since[key] = since - seconds


def _learning(wait, proof, key=None):
    """An entry of `AppCtx.check_learning` (on a6f7cbad, before round 1 of #391, a bare (wait, proof) tuple: the
    round-1 tests then fail on their assertions, not on this helper)."""
    try:
        from hpc_bridge.context import LoginLearning
    except ImportError:
        return (wait, proof)
    return LoginLearning(wait, proof, key)


def _parts(taught) -> tuple:
    """(wait, proof) of an entry of `AppCtx.check_learning`, in either form."""
    return (taught.wait, taught.proof) if hasattr(taught, "wait") else (taught[0], taught[1])


async def _ensure_and_wait(app, wait_s: float):
    """ensure_endpoint_up(shape='login', wait_s=…) as the tool runs it: its call, then one wait on the check it left out
    (`server._wait_for_block`; a server without the wait answers at once)."""
    from hpc_bridge import server

    t0 = time.monotonic()
    first = await server._ensure_endpoint_up(app, shape="login")
    wait = getattr(server, "_wait_for_block", None)
    return first if wait is None else await wait(app, "login", first, started=t0, wait_s=wait_s)


async def _settle(app) -> None:
    """Let the check out land (the node answers it late), before the agent's next call."""
    await asyncio.sleep(max(1.5 * BASE, 0.7))


@pytest.mark.slow
@pytest.mark.parametrize("answer_s", [8.4, 9.6])
async def test_379_a_login_node_answering_just_past_the_wait_is_warm_from_the_third_call_and_stays_warm(
        monkeypatch, answer_s):
    """run_shell / ensure_endpoint_up on the login shape, every few minutes, as the issue's agent called it. 0.1.35:
    cold on every call, however many (each answer landed after its call stopped waiting and was over 30 s old at the
    next). Main (#372): the first check (a start, never learnt) and the second (learnt once it lands) are late; from the
    third on, every check is waited for 1.5 × the last answer's time — 12.6 s or 14.4 s here — and answers in it."""
    from hpc_bridge.server import _ensure_endpoint_up

    app = _loaded_app(monkeypatch, answer_s / SCALE)
    said = []
    for _call in range(6):
        said.append((await _ensure_endpoint_up(app, shape="login")).status)
        await _settle(app)
        _minutes_later(app)
    assert said[2:] == ["up"] * 4, said
    assert len(app.checks) == 6, len(app.checks)          # one check a call: none waited on twice


@pytest.mark.slow
async def test_379_a_reconnect_to_the_same_loaded_login_node_keeps_the_wait_its_checks_learnt(monkeypatch):
    """The issue's agent called connect_facility again and again. Each connect re-binds and builds new runners, and
    on main the new login runner started from nothing: its check waited the base 8 s and missed on this node. That
    held even right after run_shell had learnt the wait (red on main, 892056b2). Now the learnt wait and the worker's
    last proof of life carry over to the runner that replaces it on the same endpoint: the reconnect's own check waits
    long enough, and the connect lists the allocations (needs_account)."""
    from hpc_bridge import binding, server
    from tests.fakes import FakeCatalog, fake_entry

    app = _loaded_app(monkeypatch, 9.6 / SCALE)
    f = app.facility
    monkeypatch.setattr(binding, "make_catalog", lambda: FakeCatalog([fake_entry(id="anvil", facility_key="purdue")]))
    monkeypatch.setattr(binding, "_facility_from_entry", lambda entry, *, account: f)
    first = await server._connect_facility(app, "anvil")
    assert first.phase == "provisioning", first             # a start: the first check is never learnt
    f.reused = True                                         # from here the endpoint is online: a connect reuses it
    for _ in range(3):                                      # run_shell on the login shape: the wait is learnt
        await _settle(app)
        _minutes_later(app)
        last = await server._ensure_endpoint_up(app, shape="login")
    assert last.status == "up", last
    await _settle(app)
    _minutes_later(app)
    again = await server._connect_facility(app, "anvil")
    assert again.phase == "needs_account", again


async def test_379_connect_then_the_offered_wait_then_connect_again_comes_through(monkeypatch):
    """What a provisioning connect tells the agent: "ensure_endpoint_up(shape='login', wait_s=60) waits for it in one
    call; then call connect_facility again". On main, on this node, that loop never ended: each connect's fresh
    runner waited the base 8 s. Now the second connect's check is learnt (the worker had answered within its idle
    window), and the third connect's check waits long enough."""
    from hpc_bridge import binding, server
    from tests.fakes import FakeCatalog, fake_entry

    app = _loaded_app(monkeypatch, 9.6 / SCALE)
    f = app.facility
    monkeypatch.setattr(binding, "make_catalog", lambda: FakeCatalog([fake_entry(id="anvil", facility_key="purdue")]))
    monkeypatch.setattr(binding, "_facility_from_entry", lambda entry, *, account: f)
    phases = []
    for _round in range(3):
        got = await server._connect_facility(app, "anvil")
        phases.append(got.phase)
        if got.phase != "provisioning":
            break
        f.reused = True
        waited = await _ensure_and_wait(app, 3.0)
        assert waited.status == "up", waited                # the offered wait reads the late answer
        await _settle(app)
        _minutes_later(app)
    assert phases == ["provisioning", "provisioning", "needs_account"], phases


async def test_379_an_endpoint_started_afresh_starts_its_learning_afresh(monkeypatch):
    """What a login node's checks taught is about the worker that answered them. When hpc-bridge itself starts the
    endpoint (a bootstrap, not a reuse), that worker is gone: nothing carries over, and the first check of the new one
    is a start again (waited the base time, never learnt)."""
    from hpc_bridge import warmth

    app = _loaded_app(monkeypatch, 9.6 / SCALE)
    app.check_learning["fake-eid"] = _learning(14.4 / SCALE, time.monotonic())
    await warmth._provision(app, "login", force_canary=True)          # FakeFacility.provision: reused=False
    r = app.shapes["login"].runner
    assert "fake-eid" not in app.check_learning
    assert r.check_wait(BASE) == BASE and r._proof_at_send is None, (r.check_wait(BASE), r._proof_at_send)


async def test_379_only_a_free_login_runner_carries_and_only_to_its_own_endpoint(monkeypatch):
    """The carry is the login shape's alone (a billed shape keeps its fixed wait), and only to a runner on the SAME
    endpoint id: another endpoint's login node is another node."""
    from hpc_bridge import warmth

    app = _loaded_app(monkeypatch, 9.6 / SCALE)
    app.state.endpoint_id = "fake-eid"
    app.check_learning["other-eid"] = _learning(14.4 / SCALE, time.monotonic())
    login = warmth._runner_for(app, "login")
    assert login.check_wait(BASE) == BASE                   # another endpoint's memory: not this one's
    login._wait_learnt, login._last_proof = 0.7, time.monotonic()
    warmth._retire_runner(app, app.shapes["login"])
    assert _parts(app.check_learning["fake-eid"])[0] == 0.7
    app.shapes["login"].runner = None
    assert warmth._runner_for(app, "login").check_wait(BASE) == pytest.approx(0.7)
    app.check_learning["fake-eid"] = _learning(0.7, time.monotonic())
    compute = warmth._runner_for(app, "compute")
    assert compute.check_wait(BASE) == BASE                 # a billed shape: its fixed wait, whatever was learnt


# ---- review round 1 of #391: a carried proof of life is the same worker's, or none ----------------------------------
# F1–F3 share one cause: the proof was keyed by endpoint id alone, so a new runner could get the proof of a worker it no
# longer talks to. Its first check then waited out a worker start and learnt that start as the node's answer time (the
# learnt wait rose toward 120 s, held under the session's lock on each late check). Each test fails on a6f7cbad.

START = 60.0 / SCALE    # a 60 s worker start, scaled

_BROKEN = ("ComputeAPIError[SEMANTICALLY_INVALID]: Request payload failed validation: Unable to start user endpoint "
           "process for hpcbridge-test [exit code: 73; (ModuleNotFoundError) No module named 'jinja2']")


async def _warm_login(app) -> list[str]:
    """The login shape brought up and kept in use until its wait is learnt (warm on the last call)."""
    from hpc_bridge.server import _ensure_endpoint_up

    said = []
    for _ in range(4):
        said.append((await _ensure_endpoint_up(app, shape="login")).status)
        await _settle(app)
        _minutes_later(app, 60.0)
    assert said[-1] == "up", said
    return said


def _next_workers_start_slowly(app, start_s: float) -> None:
    """From now on every new Executor of the node answers its checks after `start_s`: a worker starting."""
    from hpc_bridge.runner import GlobusRunner

    def factory(eid, user_endpoint_config=None, walltime=None, timeout=120.0, **_kw):
        return GlobusRunner(eid, executor_factory=lambda: _LoadedLoginNode(start_s, app.checks), timeout=timeout,
                            walltime=walltime, user_endpoint_config=user_endpoint_config)

    app.runner_factory = factory


@pytest.mark.slow
async def test_391_f1_a_repair_restart_carries_no_proof_from_before_it(monkeypatch):
    """F1 (a regression against main): `_repair_broken_env` restarts the endpoint's manager on the same endpoint id and
    marks every runner stale. The login runner rebuilt after it had been given the OLD runner's proof of life, so its
    first check — a worker starting — was learnt (90 s of wait on a6f7cbad). Now the restart stamps the endpoint's
    workers as started (`AppCtx.worker_since`) and an older proof carries over to none; the node's wait still does."""
    from hpc_bridge import warmth
    from hpc_bridge.runner import CanaryResult

    app = _loaded_app(monkeypatch, 9.6 / SCALE)
    await _warm_login(app)
    old = app.shapes["login"].runner
    learnt = old.check_wait(BASE)
    assert learnt > BASE and old._last_proof is not None

    async def repair(profile, endpoint_id, *, wanted=None):
        return ("restarted the endpoint on login01", endpoint_id)

    app.facility.repair_endpoint_env = repair
    _next_workers_start_slowly(app, START)
    rt = app.shapes["login"]
    rt.last_canary = CanaryResult(ok=False, error=_BROKEN)
    await warmth._repair_broken_env(app, "login", rt, "provisioning")
    new = app.shapes["login"].runner
    assert new is not old and new._proof_at_send is None, new._proof_at_send     # no proof from before the restart
    assert app.shapes["login"].last_canary.wait_s == pytest.approx(learnt)     # waited the node's carried wait
    await asyncio.sleep(START + 0.3)                                            # the restart's first answer lands
    assert new.check_wait(BASE) < 1.4 * START, new.check_wait(BASE)             # ...and the start was not learnt


async def test_391_p1_a_fresh_start_is_stamped_before_anything_after_it_can_raise(monkeypatch):
    """P1: a bootstrap that started the endpoint afresh, then a probe that raised. The start must already be on the
    record (`worker_since`, and the old learning gone): the stamp used to come after `ensure_warm`, which the raise
    skipped, so the next call (the endpoint now bound: no bootstrap) carried the old worker's proof."""
    from hpc_bridge import lifecycle, warmth
    from hpc_bridge.facility.base import EndpointHandle

    app = _loaded_app(monkeypatch, 9.6 / SCALE)
    before = time.monotonic()
    app.check_learning["fake-eid"] = _learning(14.4 / SCALE, before - 1.0, key="any")

    async def bootstrap(profile):
        return EndpointHandle(endpoint_id="fake-eid", name="fake", reused=False)

    async def probe_raises(facility, state):
        raise RuntimeError("the manager's status could not be read")

    app.facility.bootstrap = bootstrap
    monkeypatch.setattr(lifecycle, "probe", probe_raises)
    with pytest.raises(RuntimeError):
        await warmth._provision(app, "login", force_canary=True)
    assert app.state.endpoint_id == "fake-eid"
    assert getattr(app, "worker_since", {}).get("fake-eid", 0.0) >= before, getattr(app, "worker_since", None)
    assert "fake-eid" not in app.check_learning


@pytest.mark.slow
async def test_391_f2_a_sleep_then_a_connect_carries_no_proof_of_before_the_sleep(monkeypatch):
    """F2: after a host sleep `note_wake` renews the login runner, so its next answer is not learnt (`_skip_gen`). A
    connect's re-bind then retired it and carried its pre-sleep proof — monotonic time does not count the sleep — into
    a new runner with no such guard, whose first check (a worker that idle-released in the sleep, so a start) was
    learnt. Now a runner whose stream is being renewed hands on no proof (`learnt`), and note_wake voids every kept
    one."""
    from hpc_bridge import warmth
    from hpc_bridge.server import _ensure_endpoint_up

    app = _loaded_app(monkeypatch, 9.6 / SCALE)
    await _warm_login(app)
    old = app.shapes["login"].runner
    _next_workers_start_slowly(app, START)
    old.renew("this machine slept")                    # what note_wake does to every runner
    assert old._renew_due or old._skip_gen is not None
    warmth._drop_all_shapes(app, bank=True)            # a connect's re-bind (connect._rebind)
    assert _parts(app.check_learning["fake-eid"])[1] is None, app.check_learning
    app.facility.reused = True
    await _ensure_endpoint_up(app, shape="login")
    new = app.shapes["login"].runner
    assert new._proof_at_send is None, new._proof_at_send
    await asyncio.sleep(START + 0.3)
    assert new.check_wait(BASE) < 1.4 * START, new.check_wait(BASE)


def test_391_f2_note_wake_voids_every_kept_proof_and_keeps_the_waits(monkeypatch):
    from hpc_bridge import warmth

    app = _loaded_app(monkeypatch, 9.6 / SCALE)
    app.check_learning["a"] = _learning(0.7, time.monotonic(), key="k")
    app.check_learning["b"] = _learning(None, time.monotonic(), key="k")
    app.sleep_mark = -1e9                              # the last call was long ago, the counter ran on: a sleep
    monkeypatch.setattr(warmth, "sleep_counter", lambda: 1e9)
    assert warmth.note_wake(app) is not None
    assert {k: _parts(t) for k, t in app.check_learning.items()} == {"a": (0.7, None), "b": (None, None)}


@pytest.mark.slow
async def test_391_f2_control_the_renewed_runner_itself_still_skips_its_first_answer(monkeypatch):
    """Control (passes on a6f7cbad too): with no re-bind, the renewed runner's first answer after the wake is not
    learnt — the guard F2's carry had bypassed."""
    from hpc_bridge.server import _ensure_endpoint_up

    app = _loaded_app(monkeypatch, 9.6 / SCALE)
    await _warm_login(app)
    old = app.shapes["login"].runner
    old._factory = lambda: _LoadedLoginNode(START, app.checks)   # its renewal's new Executor: a start
    old.renew("this machine slept")
    old._canary_done_at = (old._canary_done_at or time.monotonic()) - 120.0
    app.shapes["login"].block.warm_confirmed_at = None
    await _ensure_endpoint_up(app, shape="login")
    await asyncio.sleep(START + 0.3)
    assert old.check_wait(BASE) < 1.4 * START, old.check_wait(BASE)


@pytest.mark.slow
async def test_391_f3_a_rebind_with_another_login_config_carries_no_proof_of_the_other_worker(monkeypatch):
    """F3: details= (partition, interface, walltime, …) reach the login shape's config through the facility's
    template defaults. Another config is another user endpoint on the same endpoint id: a new worker, which must start.
    The old worker's proof made that start's answer learnt. Now the proof carries over only to a runner sending the
    same config (`LoginLearning.key`); the node's wait carries over either way."""
    from hpc_bridge import warmth
    from hpc_bridge.server import _ensure_endpoint_up

    app = _loaded_app(monkeypatch, 9.6 / SCALE)
    await _warm_login(app)
    old = app.shapes["login"].runner
    learnt, old_uec = old.check_wait(BASE), dict(old.user_endpoint_config)
    _next_workers_start_slowly(app, START)
    warmth._drop_all_shapes(app, bank=True)            # the re-bind
    app.facility.reused = True
    app.facility.config_template = lambda p: ("tpl", {"partition": "debug", "interface": "hsn0"})
    await _ensure_endpoint_up(app, shape="login")
    new = app.shapes["login"].runner
    assert new.user_endpoint_config != old_uec
    assert new._proof_at_send is None, new._proof_at_send
    assert app.shapes["login"].last_canary.wait_s == pytest.approx(learnt)     # waited the node's carried wait
    await asyncio.sleep(START + 0.3)
    assert new.check_wait(BASE) < 1.4 * START, new.check_wait(BASE)


@pytest.mark.slow
async def test_391_p2_a_teardown_forgets_the_endpoints_login_learning(monkeypatch):
    """P2: teardown deletes the endpoint and its user endpoints; what its login node's worker taught goes with it, as
    its checks and `ssh_left` do (server._finish_teardown) — even what the teardown's own drop of the shapes kept."""
    from hpc_bridge import server

    class _TornDown(type(_loaded_app(monkeypatch, 0.0).facility)):
        async def teardown(self, eid, *, wipe_credentials=False):
            return {"stopped": True, "deleted": True}

    app = _loaded_app(monkeypatch, 9.6 / SCALE)
    app.facility = _TornDown()
    app.facility.workers = 1
    await _warm_login(app)
    assert app.state.endpoint_id == "fake-eid"
    app.check_learning["fake-eid"] = _learning(0.7, time.monotonic())
    res = await server._finish_teardown(app, "fake-eid")
    assert res.status == "down", res
    assert "fake-eid" not in app.check_learning, app.check_learning


# ---- review round 2 of #391 ---------------------------------------------------------------------------------------------

@pytest.mark.slow
async def test_391_c1_a_repair_whose_caller_was_cancelled_then_a_rebind_carries_no_proof_from_before_it(monkeypatch):
    """C1: the repair runs in a task of its own. Its caller is cancelled (an MCP client's timeout) and the repair goes
    on to restart the manager. A connect then re-binds before any check reads the task: `_drop_all_shapes` ->
    `_abandon_env_repairs` drops the finished task unread, so the stamp after it never ran, and the re-bind's
    bootstrap found the endpoint online (reused) and stamped nothing either. The new runner carried the old worker's
    proof and learnt the new worker's start. Now the workers are stamped as started when the repair task is made."""
    from hpc_bridge import warmth
    from hpc_bridge.runner import CanaryResult
    from hpc_bridge.server import _ensure_endpoint_up

    app = _loaded_app(monkeypatch, 9.6 / SCALE)
    await _warm_login(app)
    old = app.shapes["login"].runner
    assert old.check_wait(BASE) > BASE and old._last_proof is not None
    go = asyncio.Event()
    restarted: list[float] = []

    async def repair(profile, endpoint_id, *, wanted=None):
        await go.wait()
        restarted.append(time.monotonic())          # the manager, and every user endpoint with it, restarted
        return ("restarted the endpoint on login01", endpoint_id)

    app.facility.repair_endpoint_env = repair
    rt = app.shapes["login"]
    rt.last_canary = CanaryResult(ok=False, error=_BROKEN)
    call = asyncio.ensure_future(warmth._repair_broken_env(app, "login", rt, "provisioning"))
    await asyncio.sleep(0.05)
    call.cancel()                                   # the client gave up on the call: the repair runs on
    with pytest.raises(asyncio.CancelledError):
        await call
    go.set()
    await asyncio.sleep(0.05)
    assert restarted, "the repair finished"
    _next_workers_start_slowly(app, START)          # every worker from now on is a new one: it starts
    warmth._drop_all_shapes(app, bank=True)         # connect_facility's re-bind (connect._rebind)
    app.facility.reused = True                      # the restarted endpoint is online: the bootstrap reuses it
    await _ensure_endpoint_up(app, shape="login")
    new = app.shapes["login"].runner
    assert new._proof_at_send is None, (new._proof_at_send, restarted)
    await asyncio.sleep(START + 0.3)
    assert new.check_wait(BASE) < 1.4 * START, new.check_wait(BASE)


def test_391_p2_a_runner_with_no_executor_hands_on_no_proof_after_a_wake(monkeypatch):
    """P2 (round 2): a login runner given a carried proof that never built an Executor (its first submit failed, or
    nothing was sent yet). note_wake's renew had nothing to renew there (`_ex is None`), so `learnt()` still handed on
    the pre-sleep proof, and a later re-bind carried it. Now that renew voids the proof too."""
    from hpc_bridge import warmth

    app = _loaded_app(monkeypatch, 9.6 / SCALE)
    app.state.endpoint_id = "fake-eid"
    pre_sleep = time.monotonic()
    key = warmth._login_key(warmth._runner_for(app, "login"))
    app.shapes["login"].runner = None
    app.check_learning["fake-eid"] = _learning(0.7, pre_sleep, key=key)
    r = warmth._runner_for(app, "login")
    assert r._last_proof == pre_sleep and r._ex is None
    app.sleep_mark = -1e9                           # the last call was long ago, the counter ran on: a sleep
    monkeypatch.setattr(warmth, "sleep_counter", lambda: 1e9)
    assert warmth.note_wake(app) is not None
    warmth._drop_all_shapes(app, bank=True)         # a re-bind after the wake
    assert _parts(app.check_learning["fake-eid"]) == (0.7, None), app.check_learning


def test_391_the_login_key_is_the_same_for_the_same_config_across_rebinds(monkeypatch):
    """A pin (round 2 found it sound): two runners of the same login config, one per re-bind, have the same key, so a
    reconnect to the same user endpoint does carry the proof."""
    from hpc_bridge import warmth

    app = _loaded_app(monkeypatch, 9.6 / SCALE)
    app.state.endpoint_id = "fake-eid"
    a = warmth._login_key(warmth._runner_for(app, "login"))
    warmth._drop_all_shapes(app, bank=True)
    app.state.endpoint_id = "fake-eid"
    assert a is not None and warmth._login_key(warmth._runner_for(app, "login")) == a


# ==== #387: the PBS meter's read of a long history =====================================================================
# The issue's read: 27 finished jobs of history, `qstat -x -f -F json` pretty-printed about 84 lines a job — the read
# printed 2,272 lines (~110 KB). The SDK's ShellFunction keeps only a stream's last 2,001 lines.

SDK_LINES = 2001
HISTORY_JOBS = 27
READ_LINES = 2272


def _job(i: int, pad: int) -> dict:
    t = time.strftime("%a %b %d %H:%M:%S %Y", time.gmtime(1797000000 + 900 * i))
    host = "polaris-login-04.hsn.cm.polaris.alcf.anl.gov"
    return {
        "Job_Name": f"hpcb-job-{i:012x}", "Job_Owner": f"someuser@{host}", "job_state": "F", "queue": "preemptable",
        "server": "polaris-pbs-01.hsn.cm.polaris.alcf.anl.gov", "Account_Name": "MyProject", "Checkpoint": "u",
        "ctime": t, "Error_Path": f"{host}:/home/someuser/.hpc-bridge/jobs/job-{i:012x}/hpcb.e{9100000 + i}",
        "exec_host": "+".join(f"x3006c0s{n}b0n0/0*32+x3006c0s{n}b0n0/1*32" for n in range(5)),
        "exec_vnode": "+".join(f"(x3006c0s{n}b0n0:ncpus=32)+(x3006c0s{n}b0n0:ncpus=32)" for n in range(5)),
        "Hold_Types": "n", "Join_Path": "n", "Keep_Files": "n", "Mail_Points": "a", "mtime": t,
        "Output_Path": f"{host}:/home/someuser/.hpc-bridge/jobs/job-{i:012x}/hpcb.o{9100000 + i}",
        "Priority": 0, "qtime": t, "Rerunable": "False",
        "Resource_List": {"filesystems": "home", "ncpus": 320, "ngpus": 40, "nodect": 10, "place": "excl",
                          "select": "10:ncpus=32", "walltime": "00:30:00"},
        "stime": t, "obittime": t, "substate": 92, "Exit_status": 0, "comment": f"Job run at {t} and finished",
        "etime": t, "run_count": 1, "eligible_time": "00:00:00", "Submit_arguments": "job.sh",
        "project": "MyProject", "Submit_Host": host,
        "resources_used": {"cpupercent": 0, "cput": "00:00:01", "mem": "1024kb", "ncpus": 320, "vmem": "1024kb",
                           "walltime": "00:12:30"},
        "Variable_List": {f"PBS_O_VAR_{n}": f"/value/{n}/for/job/{i}" for n in range(pad)},
    }


def _history() -> str:
    """The issue's history as qstat prints it: 27 finished jobs, ~84 lines each, the read exactly 2,272 lines once
    hpc-bridge's three marker lines are around it."""
    def text(pads: list[int]) -> str:
        jobs = {f"{9100000 + i}.polaris-pbs-01": _job(i, p) for i, p in enumerate(pads)}
        return json.dumps({"timestamp": 1797030000, "pbs_version": "2022.1.6", "pbs_server": "polaris-pbs-01",
                           "Jobs": jobs}, indent=4)

    pads = [1] * HISTORY_JOBS                              # (from one variable on, each adds exactly one line)
    base = len(text(pads).splitlines())
    extra = READ_LINES - 3 - base                          # 3: QSTAT_MARK, HPCB_QSTAT_RC=, END_MARK
    for i in range(extra):                                 # the variables' lines spread over the jobs
        pads[i % HISTORY_JOBS] += 1
    out = text(pads)
    assert len(out.splitlines()) == READ_LINES - 3
    return out


def _sdk_cut(text: str) -> str:
    """What the SDK hands back of a stream: its last 2,001 lines, as `file.readlines()` splits them."""
    return "".join(io.StringIO(text).readlines()[-SDK_LINES:])


def _write_plain(path, text: str, mode: int) -> None:
    """A plain file in the test's tmp directory: never through a link (O_NOFOLLOW), never a link to a real program."""
    if os.path.islink(path):
        raise PermissionError(f"refusing to write through the symlink {path}")
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC | os.O_NOFOLLOW, mode)
    os.fchmod(fd, mode)
    with os.fdopen(fd, "w") as fh:
        fh.write(text)


@pytest.fixture
def polaris_node(tmp_path):
    """A login node's PATH: qselect and qstat answer with the issue's history; `python3` is a wrapper script around
    this test's own interpreter (never a link to it)."""
    _write_plain(tmp_path / "history.json", _history(), 0o644)
    ids = "".join(f"echo {9100000 + i}.polaris-pbs-01\n" for i in range(HISTORY_JOBS))
    _write_plain(tmp_path / "qselect", "#!/bin/sh\n" + ids, 0o755)
    _write_plain(tmp_path / "qstat", f"#!/bin/sh\ncat '{tmp_path / 'history.json'}'\n", 0o755)
    _write_plain(tmp_path / "python3", f'#!/bin/sh\nexec "{sys.executable}" "$@"\n', 0o755)
    assert not any(p.is_symlink() for p in tmp_path.iterdir())
    return tmp_path


def _on_node(cmd: str, bindir) -> str:
    env = {"PATH": f"{bindir}:/usr/bin:/bin", "USER": "someuser", "HOME": str(bindir)}
    return subprocess.run([_BASH or "bash", "-c", cmd], capture_output=True, text=True, env=env, timeout=60).stdout


@needs_bash
def test_387_the_meter_reads_27_jobs_of_history_whole_through_the_sdks_cut(polaris_node):
    """The issue's read, through the 2,001-line cut. 0.1.35: QSTAT_MARK cut away, "qstat did not answer in time" on
    every tick, and submit_job busy/meter_unread under every envelope. Main: the JSON is reduced on the login node to
    what parse_pbs reads, on one line, so the cut takes nothing and all 27 jobs read."""
    from hpc_bridge import meter

    raw = _on_node(meter.pbs_cmd(), polaris_node)
    view = meter.parse_pbs(_sdk_cut(raw))
    assert view.ok, view.error
    assert len(view.rows) == HISTORY_JOBS, sorted(view.rows)
    done = view.rows["9100000"][0]
    assert done.state == "COMPLETED" and done.nodes == 10.0 and done.elapsed_s >= 12 * 60 + 30, done


def test_387_a_read_whose_head_was_cut_says_so_never_that_qstat_timed_out():
    """The issue's last ask: a missing HPCB_QSTAT_BEGIN with the end marker present means the answer came back cut. On
    0.1.35 that read "qstat did not answer in time"; now it says it was cut (meter.CUT_WORDS)."""
    from hpc_bridge import meter

    raw = f"{meter.QSTAT_MARK}\n{_history()}\nHPCB_QSTAT_RC=0\n{meter.END_MARK}\n"
    assert len(raw.splitlines()) == READ_LINES                       # the issue's 2,272 lines
    view = meter.parse_pbs(_sdk_cut(raw))
    assert not view.ok and "cut" in (view.error or "") and "did not answer in time" not in (view.error or ""), view


def test_387_the_swarms_listing_reads_only_its_own_job():
    """The issue suspected the swarm's meter (swarm_sched parses the same text with meter.parse_pbs). Its listing asks
    qstat for the swarm's own job ids only — one job, ~84 lines — never the user's whole history, so the cut cannot
    reach its head."""
    from hpc_bridge import swarm_sched

    cmd = swarm_sched._listing_cmd("pbs", ["9100042.polaris-pbs-01"])
    assert "qstat -x -f -F json 9100042.polaris-pbs-01 " in cmd and "qselect" not in cmd, cmd
