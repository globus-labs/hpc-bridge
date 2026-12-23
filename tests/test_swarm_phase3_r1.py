"""Swarm phase 3, stage B round 1: the review of 95cfceb (vault `Planned/Agent swarms.md` §13 "Phase 3, as built").

What it pins, one finding at a time (each written failing first, against 95cfceb):
1. The exchange token's file is written by a function sent BY VALUE (the login node's endpoint has no hpc_bridge to
   import), and any failure while a swarm's job is being submitted closes the swarm instead of leaving it claimed.
2. A qdel counts as sent only when the scheduler's listing came back after it; otherwise it is owed again, and no
   answer says it ran.
3. Each counterpart writes its id into the job's directory, so an owner that never saw its `started` event (a restart
   while the job queued) finds it over the login shape.
4. The owner's loop starts on any swarm call and at bind, and looks after every swarm on ANY facility; a stop names
   a swarm whatever facility is bound.
5. A swarm lasts at most 47 hours: the exchange token is minted at the submit and lives 48 (no rotation).
6. The counterpart answers a renewal while a long poll waits (its calls run off its event loop).
7. At its deadline a swarm drains (TERM, the grace, then its job ends), never a qdel at once.
8. Node commands run under bash; the launch line survives a csh login shell; a non-lead node's commands see the job's
   scheduler variables.
9. A session id is a plain name. 10. A command's process group seen gone is never signalled again. 11. A deduplicated
   retry says it is the earlier run's outcome. 12. status stops counting at the job's end; a swarm is refused at ask
   when the exchange cannot be reached.
"""
from __future__ import annotations

import asyncio
import json
import re
import shutil
import sqlite3
import subprocess
import sys
import textwrap
import time
from pathlib import Path

import pytest

from tests.support import node_home
from tests.swarm_world import HOSTS, new_server, pbs_world, swarm_job
from tests.test_swarm_phase2 import COORD, W1, W2, _fake_globus, _ledger, _user_confirms
from tests.test_swarm_phase3 import (
    _as,
    _ask,
    _assign,
    _clocked,
    _job_ended,
    _node,
    _node_env,
    _on,
    _open,
    _run,
    _running,
    _settle,
    _wait_exit,
)
from tests.test_swarm_phase3 import pytestmark as _phase3_marks

pytestmark = _phase3_marks


def _loop(app, monkeypatch) -> None:
    """The owner's loop as production runs it (`batch_autoloop`), its interval short for the tests."""
    from hpc_bridge import swarm_nodes

    app.batch_autoloop = True
    monkeypatch.setattr(swarm_nodes, "LOOP_S", 0.02, raising=False)


async def _ticks(app, n: int = 1, s: float = 15.0) -> None:
    """Wait for the app's swarm loop to finish `n` more ticks."""
    start = getattr(app, "swarm_ticks", 0)
    end = time.monotonic() + s
    while getattr(app, "swarm_ticks", 0) < start + n:
        assert time.monotonic() < end, "the swarm loop did not tick"
        await asyncio.sleep(0.01)


async def _until(pred, s: float = 15.0) -> None:
    """Wait (yielding to the loop) until `pred()` holds."""
    end = time.monotonic() + s
    while not pred():
        assert time.monotonic() < end, "it never came to pass"
        await asyncio.sleep(0.02)


async def _stop_loop(*apps) -> None:
    for app in apps:
        task = getattr(app, "swarm_loop", None)
        if task is not None and not task.done():
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass


def _renews(w) -> int:
    return sum(1 for c in w.exchange.calls if c[1] == "renew")


def _reset_all(w) -> None:
    for n in w.exchange.nodes.values():
        n.act("reset", {})


# ---- 1. the token's writer, sent by value; any failure while submitting -----------------------------------------------

_ENDPOINT = textwrap.dedent('''
    import json, sys
    class _NoHpcBridge:                       # the login node's endpoint: hpc_bridge is not installed there
        def find_spec(self, name, path=None, target=None):
            if name == "hpc_bridge" or name.startswith("hpc_bridge."):
                raise ModuleNotFoundError(f"No module named {name!r}")
            return None
    sys.meta_path.insert(0, _NoHpcBridge())
    sys.path.append(sys.argv[1])
    from globus_compute_sdk.serialize import ComputeSerializer
    s = ComputeSerializer()
    task = json.load(sys.stdin)
    fn, args = s.deserialize(task["fn"]), s.deserialize(task["args"])
    print(json.dumps(fn(*args)))
''')


class _SourceOnlyExecutor:
    """The SDK Executor as GlobusRunner.submit_function uses it: what it registers and submits. Pickling a function's
    code (`submit`, DillCode) is refused: dill cannot do it on Python 3.14 (PR #266's CI)."""

    def __init__(self) -> None:
        self.registered: list[tuple[str, str]] = []
        self.submitted: list[tuple] = []

    def register_source_code(self, source: str, function_name: str, **kw) -> str:
        if any(s == source for s, _ in self.registered):   # as the SDK's Executor: the same source twice is refused
            raise ValueError("Function already registered")
        self.registered.append((source, function_name))
        return "fn-1"

    def submit_to_registered_function(self, function_id, args=None, kwargs=None):
        self.submitted.append((function_id, tuple(args or ()), kwargs))
        return "future"

    def submit(self, fn, *args, **kwargs):
        raise AssertionError("the function's code would be pickled (DillCode): dill cannot, on Python 3.14")


async def test_the_token_writer_runs_on_an_endpoint_where_hpc_bridge_is_not_installed(tmp_path, monkeypatch):
    # (PR #266, CI on Python 3.14: dill cannot pickle a function's code there, so the writer goes as its SOURCE —
    # Globus Compute's register_source_code, PureSourceTextInspect — which the endpoint execs by the payload's header)
    import globus_compute_sdk
    from globus_compute_sdk.serialize import ComputeSerializer
    from globus_compute_sdk.serialize.concretes import PureSourceTextInspect

    from hpc_bridge.runner import GlobusRunner

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    await _open(w, g)
    fn, args = w.login.sent[-1]                       # the function task the core sent, and its arguments
    ex = _SourceOnlyExecutor()
    runner = GlobusRunner("eid", executor_factory=lambda: ex)
    assert runner.submit_function(fn, *args) == "future"
    assert runner.submit_function(fn, *args) == "future"   # a second swarm in this process: registered once, sent twice
    [(source, name)] = ex.registered                  # as the real runner sends it: its source, by name
    assert ex.submitted == [("fn-1", tuple(args), None)] * 2
    tok = w.exchange.adopted[-1]                      # the swarm's exchange token, from the user's sign-in
    assert tok not in source                          # the secret is an argument, never in the registered function
    s = ComputeSerializer()                            # the SDK's register_source_code packs it so: header, name, source
    payload = f"{PureSourceTextInspect.identifier}{name}{PureSourceTextInspect._separator}{source}"
    task = json.dumps({"fn": payload, "args": s.serialize(args)})
    home = tmp_path / "endpoint-home"
    home.mkdir()
    site = str(Path(globus_compute_sdk.__file__).resolve().parents[1])
    p = subprocess.run([sys.executable, "-I", "-S", "-c", _ENDPOINT, site], input=task, capture_output=True,
                       text=True, env={"HOME": str(home), "PATH": "/usr/bin:/bin"}, timeout=120)
    assert p.returncode == 0, p.stderr[-800:]
    cred = home / ".hpc-bridge" / "counterpart" / "credential"
    assert cred.read_text().strip() == tok and cred.stat().st_mode & 0o777 == 0o600
    assert tok not in p.stdout                                                 # it answers where, never the text


async def test_the_files_writer_runs_on_an_endpoint_where_hpc_bridge_is_not_installed(tmp_path, monkeypatch):
    """The upload of a first install, sent as the real runner sends it (its source, the files its argument) and run as
    an endpoint runs it: this package's own bytes, staged under their sha256."""
    import globus_compute_sdk
    from globus_compute_sdk.serialize import ComputeSerializer
    from globus_compute_sdk.serialize.concretes import PureSourceTextInspect

    from hpc_bridge import node_install
    from hpc_bridge.runner import GlobusRunner

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    await _open(w, g)
    fn, args = w.login.sent[0]
    ex = _SourceOnlyExecutor()
    assert GlobusRunner("eid", executor_factory=lambda: ex).submit_function(fn, *args) == "future"
    [(source, name)] = ex.registered
    payload = f"{PureSourceTextInspect.identifier}{name}{PureSourceTextInspect._separator}{source}"
    task = json.dumps({"fn": payload, "args": ComputeSerializer().serialize(args)})
    home = tmp_path / "endpoint-home"
    home.mkdir()
    site = str(Path(globus_compute_sdk.__file__).resolve().parents[1])
    p = subprocess.run([sys.executable, "-I", "-S", "-c", _ENDPOINT, site], input=task, capture_output=True,
                       text=True, env={"HOME": str(home), "PATH": "/usr/bin:/bin"}, timeout=120)
    assert p.returncode == 0, p.stderr[-800:]
    assert name == "lay_down" and node_home.staged(home, "counterpart.py").read_bytes() == node_install.shipped()
    assert node_home.staged(home, "constraints.txt").stat().st_mode & 0o777 == 0o600
    assert not (node_home.root(home) / "credential").exists()                  # the files alone


async def test_any_failure_before_the_qsub_never_leaves_the_swarm_submitting_or_the_coordinator_locked_out(
        tmp_path, monkeypatch):
    # (B8, 2026-12-20: a failure before the qsub no longer closes the swarm — nothing reached the scheduler, so it stays
    # open on the user's confirmation, its submit claimable; the coordinator is free once it cancels)
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = (await _ask(w)).swarm.swarm_id
    assert _user_confirms(g, sid).ok

    def gone(fn, *args, **kw):
        raise RuntimeError("the endpoint went away")

    w.login.submit_function = gone
    out = await _as(w.app, COORD, "open_swarm", swarm_id=sid)
    assert out.phase == "refused" and out.reason == "not_submitted", out
    row = _ledger().swarm(sid)
    assert row["state"] == "open" and row["job_id"] is None, row               # never left 'submitting'
    assert w.sched.calls("qsub") == []
    assert (await _as(w.app, COORD, "cancel", id=sid)).status == "down"
    again = await _as(w.app, COORD, "submit_job", command="echo hi", walltime="00:10:00", partition="capacity",
                      confirm_spend=True, envelope={"deadline_hours": 1, "cap": 10})
    assert getattr(again, "reason", None) != "swarm_open", again               # the coordinator is not locked out


async def test_a_failure_after_the_qsub_finds_the_job_by_its_name_and_goes_on(tmp_path, monkeypatch):
    # stage B round 4: a qsub whose answer was lost is decided by its job's full name — found, the swarm goes on
    from hpc_bridge import swarm_sched

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = (await _ask(w)).swarm.swarm_id
    assert _user_confirms(g, sid).ok
    real = swarm_sched._qsub

    async def lost(*a, **kw):
        await real(*a, **kw)                                                   # the qsub went through…
        raise ConnectionError("the answer was lost")                           # …and its answer never came back

    monkeypatch.setattr(swarm_sched, "_qsub", lost)
    out = await _as(w.app, COORD, "open_swarm", swarm_id=sid)
    native = str(swarm_job(w)["id"])
    assert out.phase == "open" and out.job is not None and out.job.native_id.split(".")[0] == native, out
    assert w.sched.calls("qdel") == [] and _ledger().swarm(sid)["state"] == "open"   # found by its full name


# ---- 2. a qdel is sent once there is evidence it ran ------------------------------------------------------------------

_RAN = re.compile(r"`(qdel|scancel) \S+` ran\b|\bRan `")


async def test_a_qdel_with_no_listing_back_is_owed_again_and_never_said_to_have_run(tmp_path, monkeypatch):
    from hpc_bridge import swarm_nodes, swarm_sched

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    out = await _running(w, g, monkeypatch)
    sid, native = out.swarm.swarm_id, out.job.native_id
    real = swarm_sched._login_run
    busy = {"left": 1}

    async def busy_once(app, cmd, *a, **kw):
        if "qdel" in cmd and busy["left"]:
            busy["left"] -= 1
            return ""                                                          # the login session was busy
        return await real(app, cmd, *a, **kw)

    for mod in (swarm_sched, swarm_nodes):
        monkeypatch.setattr(mod, "_login_run", busy_once)
    first = await _as(w.app, COORD, "cancel", id=sid, mode="abort")
    assert not _RAN.search(first.notice or "") and "could not be sent yet" in (first.notice or ""), first
    row = _ledger().swarm(sid)
    assert row["stop"] == "qdel_due", row                                      # owed again
    second = await _as(w.app, COORD, "cancel", id=sid, mode="abort")
    assert w.sched.calls("qdel") == [["qdel", native]], w.sched.calls("qdel")
    assert "sent" in (second.notice or "") and not _RAN.search(second.notice or ""), second


async def test_close_with_no_listing_back_says_the_qdel_could_not_be_sent_yet(tmp_path, monkeypatch):
    from hpc_bridge import confirm, swarm_nodes

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    out = await _running(w, g, monkeypatch)
    sid, native = out.swarm.swarm_id, out.job.native_id
    said: list[str] = []
    ok = confirm.close(sid, say=said.append, run_login=lambda cmd: "")         # the task came back with nothing
    text = "\n".join(said)
    assert ok is False and "could not be sent yet" in text and f"qdel {native}" in text, text
    assert not _RAN.search(text) and "dead-man" in text, text
    assert _ledger().swarm(sid)["stop"] == "qdel_due" and w.sched.calls("qdel") == []
    await swarm_nodes.tick(w.app)                                              # the server's loop sends it
    assert w.sched.calls("qdel") == [["qdel", native]]


# ---- 3 and 4. a new owner finds the counterparts; the loop, on any call and at bind, on any facility --------------------

async def test_a_job_that_starts_after_a_restart_is_found_by_its_new_owner(tmp_path, monkeypatch):
    from hpc_bridge import swarm_nodes

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    _clocked(w, monkeypatch)
    _node_env(w, monkeypatch)
    out = await _open(w, g)                                                    # queued (a `capacity` wait)
    sid = out.swarm.swarm_id
    w2 = new_server(w)                                                         # the harness restarts
    _loop(w2.app, monkeypatch)
    w.clock.advance(swarm_nodes.STALE_S + 1)
    made = w.exchange.start(w)                                                 # the job starts: `started` → a dead box
    jobdir = Path(swarm_job(w)["script_path"]).parent
    ids = {json.loads(p.read_text())["counterpart"] for p in (jobdir / "counterparts").glob("node*.json")}
    assert ids == {n.id for n in made}                                         # each wrote its id in the job's dir
    try:
        await _as(w2.app, COORD, "status", id=sid)                             # any swarm call: the loop starts
        await _ticks(w2.app, 2)
        nodes = _ledger().swarm_nodes(sid)
        assert {n["counterpart"] for n in nodes} == ids and {n["state"] for n in nodes} == {"free"}, nodes
        before = _renews(w)
        w.clock.advance(swarm_nodes.RENEW_S)
        await _ticks(w2.app, 1)
        assert _renews(w) >= before + 4                                        # renewed: no dead-man switch fires
    finally:
        await _stop_loop(w2.app)
        _reset_all(w)


async def test_connecting_a_facility_starts_the_loop_which_adopts_a_live_swarm(tmp_path, monkeypatch):
    from hpc_bridge import connect, server, swarm_nodes
    from hpc_bridge.models import ConnectFacilityResult

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = (await _running(w, g, monkeypatch)).swarm.swarm_id
    w.clock.advance(swarm_nodes.STALE_S + 1)
    w2 = new_server(w)                                                         # a later session: nothing in memory
    _loop(w2.app, monkeypatch)

    async def bound(app, facility, *a, **kw):
        return ConnectFacilityResult(phase="needs_account", facility=facility)

    monkeypatch.setattr(connect, "_connect_facility", bound)
    try:
        await server._connect_facility(w2.app, "aurora-small")                 # at bind
        await _ticks(w2.app, 1)
        assert int(_ledger().swarm(sid)["owner_pid"]) == w2.app.batch_owner.pid
        before = _renews(w)
        w.clock.advance(swarm_nodes.RENEW_S)
        await _ticks(w2.app, 1)
        assert _renews(w) > before
    finally:
        await _stop_loop(w2.app)
        _reset_all(w)


async def test_bound_to_another_facility_the_loop_keeps_its_swarm_and_a_stop_names_it(tmp_path, monkeypatch):
    from hpc_bridge import server, swarm_nodes
    from tests.swarm_world import EID, LoginRunner

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    out = await _running(w, g, monkeypatch)
    sid = out.swarm.swarm_id
    _loop(w.app, monkeypatch)
    elsewhere = LoginRunner(w)
    elsewhere.submit = lambda cmd: (_ for _ in ()).throw(AssertionError(f"sent to the other facility: {cmd!r}"))
    first = w.app.runner_factory

    def factory(eid, user_endpoint_config=None, **kw):
        return first(eid, user_endpoint_config=user_endpoint_config, **kw) if eid == EID else elsewhere

    w.app.runner_factory = factory
    try:
        await _as(w.app, COORD, "status", id=sid)                              # the loop starts
        await _ticks(w.app, 1)
        w.app.machine, w.app.state.endpoint_id = "polaris-small", "0f0f0f0f-1111-4222-8333-944445555666"   # rebound
        before, read = _renews(w), len(w.login.commands)
        w.clock.advance(swarm_nodes.RENEW_S)
        await _ticks(w.app, 2)
        assert _renews(w) > before                                             # still renewed
        assert any(out.job.native_id in c and "qstat" in c for c in w.login.commands[read:])   # over ITS endpoint
        from hpc_bridge.agents import Agent
        from tests.test_swarm_phase2 import ROOT

        ask = await server._stop_endpoint(w.app, agent=Agent(id=COORD, root=ROOT))   # the coordinator's stop
        assert ask.status == "needs_confirmation" and [s.swarm_id for s in ask.swarms] == [sid], ask
    finally:
        await _stop_loop(w.app)
        _reset_all(w)


# ---- 5. at most 47 hours: the token minted at the submit lives 48 ------------------------------------------------------

async def test_a_swarm_lasts_at_most_47_hours_the_life_of_the_token_minted_at_its_submit(tmp_path, monkeypatch):
    from hpc_bridge import swarm_nodes

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    over = await _ask(w, walltime="02:00:00", deadline_hours=48)
    assert over.phase == "refused" and over.reason == "invalid" and "47" in (over.notice or ""), over
    long = await _ask(w, walltime="40:00:00", deadline_hours=47, agents=2)
    assert long.phase == "needs_confirmation" and long.terms.deadline_hours == 47, long
    assert "47" in (long.notice or ""), long.notice                           # the cap, shown with the terms
    await _running(w, g, monkeypatch)
    tasks = ["lay_down", "write_secret"]                                       # a first install's files; the token,
    assert [f[0] for f in w.login.functions] == tasks                          # minted and written once, at the submit
    w.clock.advance(25 * 3600)
    await swarm_nodes.tick(w.app)
    assert [f[0] for f in w.login.functions] == tasks                          # no rotation to do
    _reset_all(w)


# ---- 6. the counterpart's calls run off its event loop ----------------------------------------------------------------

@pytest.mark.slow
async def test_a_renewal_is_answered_while_a_long_poll_waits(tmp_path):
    from hpc_bridge import counterpart

    n = _node(tmp_path)
    t = _run(n, "a", "sleep 3")
    poll = asyncio.create_task(counterpart.serve(n, "poll", {"ticket": t, "wait_s": 20}))
    await asyncio.sleep(0.3)
    t0 = time.monotonic()
    got = await asyncio.wait_for(counterpart.serve(n, "renew", {}), 2.0)
    assert "lease_until" in got and time.monotonic() - t0 < 1.0, got
    assert not poll.done()                                                     # the poll is still waiting
    assert (await asyncio.wait_for(poll, 10))["state"] == "exited"


# ---- 7. at the deadline: a drain, never a qdel at once ----------------------------------------------------------------

@pytest.mark.parametrize("path", ["in_process", "ledger_sweep"])
async def test_at_its_deadline_a_running_swarm_drains_and_never_qdels_at_once(tmp_path, monkeypatch, path):
    from hpc_bridge import counterpart, swarm_nodes

    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    out = await _running(w, g, monkeypatch)
    sid = out.swarm.swarm_id
    h = (await _assign(w, sid, "w1")).handle
    m = tmp_path / "ckpt"
    try:
        await _on(w, W1, h, f"trap 'echo TERM >> {m}; exit 0' TERM; while :; do sleep 0.1; done")
        if path == "in_process":
            # its verified time is up: on the real clock (swarm._held reads it) and on the world's, which counts the
            # drain's grace (the world's lags the real one by the setup: under load, a real-clock deadline left the
            # grace unpassed after GRACE_S + 1)
            w.app.swarms[sid]["deadline_at"] = min(time.time(), w.clock.t) - 1
            await _as(w.app, W1, "ensure_endpoint_up", shape="compute", confirm_spend=True)
        else:
            con = sqlite3.connect(_ledger().path)
            con.execute("update swarm_confirm set iat = iat - 4 * 3600 - 1 where swarm_id = ?", (sid,))   # 2 h + 2 h
            con.commit()
            con.close()
            await _ask(w, agents=2)                                                # any ask sweeps the lapsed ones
        await swarm_nodes.tick(w.app)                                              # (stage B r2) the loop's first step
        assert w.sched.calls("qdel") == []                                         # D15: never a qdel at once
        assert _settle(lambda: m.exists() and "TERM" in m.read_text())            # the checkpoint reached the command
        row = _ledger().swarm(sid)
        assert row["state"] == "closing" and row["stop"] == "draining", row
        w.clock.advance(counterpart.GRACE_S + 1)
        await swarm_nodes.tick(w.app)
        w.exchange.tick()
        assert _settle(lambda: _job_ended(w)) and w.sched.calls("qdel") == []      # the lead exited after the grace
    finally:                                                                   # never a loop left running
        _reset_all(w)


# ---- 8. the shell on the node ------------------------------------------------------------------------------------------

def test_a_node_command_runs_under_bash_as_run_shell_does(tmp_path):
    n = _node(tmp_path)
    got = _wait_exit(n, _run(n, "a", '[[ 1 == 1 ]] && echo DOUBLE; case ":$SHELLOPTS:" in *:posix:*) echo POSIX;; '
                                     'esac; source /dev/null && echo SOURCED'))
    assert "DOUBLE" in got["tail"] and "SOURCED" in got["tail"] and "POSIX" not in got["tail"], got


@pytest.mark.skipif(shutil.which("csh") is None, reason="needs csh")
async def test_the_counterparts_start_under_a_csh_login_shell(tmp_path, monkeypatch):
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    w.login_shell = shutil.which("csh")                                        # the user's login shell on the nodes
    _clocked(w, monkeypatch)
    _node_env(w, monkeypatch)
    await _open(w, g)
    made = w.exchange.start(w)
    assert sorted(n.node for n in made) == [0, 1, 2, 3], [n.node for n in made]
    _reset_all(w)


async def test_a_command_on_a_non_lead_node_sees_the_jobs_scheduler_variables(tmp_path, monkeypatch):
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    out = await _running(w, g, monkeypatch)
    sid = out.swarm.swarm_id
    await _assign(w, sid, "w1")
    got = await _assign(w, sid, "w2")
    assert got.node.node != 0                                                  # not the lead's node
    res = await _on(w, W2, got.handle, 'echo "J=$PBS_JOBID"; cat "$PBS_NODEFILE"')
    assert res.phase == "complete", res
    jid = re.search(r"J=(\S*)", res.stdout).group(1)
    assert jid.split(".")[0] == out.job.native_id.split(".")[0], res.stdout   # the agent's own mpiexec finds its job
    assert all(h in res.stdout for h in HOSTS), res.stdout
    _reset_all(w)


_SLURM_STUBS = {
    "srun": '#!/bin/sh\nh=""; while [ $# -gt 0 ]; do case "$1" in --nodelist=*) h="${1#*=}"; shift;; -*) shift;; '
            '*) break;; esac; done\nHPCB_TEST_HOST="$h"; export HPCB_TEST_HOST\nexec "$@"\n',
    "scontrol": "#!/bin/sh\nprintf 'n1\\nn2\\n'\n",
}


@pytest.mark.parametrize("sched", ["pbs", "slurm"])
def test_each_schedulers_job_script_parses_and_slurms_starts_its_counterparts_with_srun(tmp_path, sched):
    # found by the Linux check (stage B round 1): srun's launch line ends in `&`, and `then … &; fi` is a syntax error
    from types import SimpleNamespace

    from hpc_bridge import node_install, swarm_sched
    from hpc_bridge.models import SwarmTerms
    from tests.swarm_world import BASH

    req = ("qsub -l select=2 -l place=scatter:excl -l walltime=02:00:00 -q q" if sched == "pbs" else
           "sbatch --nodes=2 --exclusive --time=02:00:00 --partition=q")
    terms = SwarmTerms(scheduler=sched, coordinator=COORD, agents=2, jobs=1, nodes_per_job=2, walltime="02:00:00",
                       queue="q", request=req, hours_per_agent=2, deadline_hours=2, cap=4, rate=1, worst_case=4)
    app = SimpleNamespace(facility=SimpleNamespace(profile=SimpleNamespace(scheduler_options=None)),
                          scratch_root=str(tmp_path / "scratch"))
    row = {"id": "swm-0123456789ab", "terms": json.dumps(terms.model_dump(mode="json"))}
    text = swarm_sched.job_script(app, row, job_id="job-0123456789ab", envelope_id="env-0123456789ab",
                                  mailbox="0b7c9a52-1d3e-4f60-8a71-92b3c4d5e6f7", deadline_at=2e9)
    jobdir = tmp_path / "scratch" / "jobs" / "job-0123456789ab"
    jobdir.mkdir(parents=True)
    script = jobdir / "job.sh"
    script.write_text(text)
    syntax = subprocess.run([BASH, "-n", str(script)], capture_output=True, text=True)
    assert syntax.returncode == 0, syntax.stderr
    if sched == "pbs":
        return                                    # PBS's start runs in every world test (FakeExchange.start)
    home = tmp_path / "home"
    node_home.whole_venv(home, python=(
        '#!/bin/sh\nprintf \'%s\\t%s\\n\' "${HPCB_TEST_HOST:-head}" "$*" >> "$HOME/started"\n'))
    node_home.program(node_home.root(home) / node_install.NODE_PYTHON, node_install._NODE_PYTHON)
    stubs = tmp_path / "stubs"
    stubs.mkdir()
    for name, body in _SLURM_STUBS.items():
        (stubs / name).write_text(body)
        (stubs / name).chmod(0o755)
    env = {"HOME": str(home), "PATH": f"{stubs}:/usr/bin:/bin", "SLURM_JOB_ID": "77", "SLURM_JOB_NODELIST": "n[1-2]"}
    subprocess.run([BASH, str(script)], cwd=str(jobdir), env=env, capture_output=True, text=True, timeout=30)
    assert _settle(lambda: (home / "started").exists() and len((home / "started").read_text().splitlines()) == 2)
    lines = sorted((home / "started").read_text().splitlines())
    assert lines[0].startswith("head\t") and "--node 0 --lead" in lines[0], lines
    assert lines[1].startswith("n2\t") and "--node 1" in lines[1] and "--native 77" in lines[1], lines
    assert "SLURM_JOB_ID=77" in (jobdir / "job.env").read_text()


# ---- 9, 10, 11 -----------------------------------------------------------------------------------------------------------

async def test_a_session_id_that_is_not_a_plain_name_is_refused(tmp_path, monkeypatch):
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = (await _running(w, g, monkeypatch)).swarm.swarm_id
    h = (await _assign(w, sid, "w1")).handle
    sent = len(w.exchange.calls)
    got = await _on(w, W1, h, "echo x", session_id="../../escape")
    assert got.phase == "refused" and got.reason == "invalid", got
    assert len(w.exchange.calls) == sent
    (tmp_path / "direct").mkdir()
    n = _node(tmp_path / "direct")
    assert "refused" in n.act("run", {"session": "../../escape", "command": "true"})
    assert "refused" in n.act("run", {"session": "/tmp/abs", "command": "true"})
    assert not (tmp_path / "escape").exists()
    _reset_all(w)


def test_a_command_group_seen_gone_is_never_signalled_again(tmp_path, monkeypatch):
    from hpc_bridge import counterpart

    n = _node(tmp_path)
    t = _run(n, "a", "true")
    assert _wait_exit(n, t)["state"] == "exited"
    assert n.running() == 0                                                    # its process group: seen gone
    pid = n.commands[t].proc.pid
    sent: list[tuple[int, int]] = []
    monkeypatch.setattr(counterpart.os, "killpg", lambda pg, sig: sent.append((pg, sig)))   # the pid, reused
    n.act("reset", {})
    assert not [s for s in sent if s[0] == pid], sent


async def test_a_deduplicated_retry_says_it_is_the_earlier_runs_outcome(tmp_path, monkeypatch):
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = (await _running(w, g, monkeypatch)).swarm.swarm_id
    got = await _assign(w, sid, "w1")
    w.exchange.lose_answer.add(w.exchange.by_node(got.node.node).id)
    m = tmp_path / "ran"
    assert (await _on(w, W1, got.handle, f"echo once >> {m}")).phase == "no_answer"
    retry = await _on(w, W1, got.handle, f"echo once >> {m}")
    assert retry.phase in ("complete", "running"), retry
    assert "same request" in (retry.notice or "") and "once" in (retry.notice or ""), retry.notice
    assert m.read_text().count("once") == 1
    _reset_all(w)


# ---- 12. status after the end; the exchange checked at ask ---------------------------------------------------------------

async def test_status_stops_counting_once_the_job_has_ended(tmp_path, monkeypatch):
    g = _fake_globus(monkeypatch)
    w = pbs_world(tmp_path)
    sid = (await _running(w, g, monkeypatch)).swarm.swarm_id
    w.clock.advance(1800)
    for _ in range(4):
        if (await _as(w.app, COORD, "cancel", id=sid, mode="abort")).status == "down":
            break
    first = (await _as(w.app, COORD, "status", id=sid)).swarm.billed_node_hours
    w.clock.advance(3 * 3600)
    later = (await _as(w.app, COORD, "status", id=sid)).swarm.billed_node_hours
    assert first > 0 and later == pytest.approx(first), (first, later)


# (stage B round 3, the user's ruling: academy-py is a required dependency, so no ask is refused for its absence; the
# refusal that stays — no token for the exchange — is at the submit:
# test_swarm_phase3_r3.test_a_submit_with_no_token_for_the_exchange_is_refused_and_submits_nothing)
