"""hpc-bridge says its own login-node footprint as measured (the value-study pilot, 2026-12-16; vault `Planned/Value
hypotheses - pilot 2026-12.md`, H9 and product finding 4).

The agent told the user "the only thing left running is a small process on the login node" while 8–12 processes of
hpc-bridge's endpoint ran there — nothing in hpc-bridge's answers said how many. Now one read on the login node
(hpc_bridge.footprint) counts them by role, and the answers that matter carry it (`login_footprint`, with `words` to
repeat): the call that brings the login node up, `status`, the stop (what is LEFT there), the teardown (read after it).
The skill tells the agent to repeat what was measured, never to estimate.

The read is run here for REAL against a process tree built to look like an endpoint's (its titles set with `exec -a`,
as setproctitle sets the real ones): the manager, a user endpoint and its interchange, a launch shell, a worker pool with
its resource tracker and two workers, and a command one worker runs.
"""
from __future__ import annotations

import asyncio
import os
import re
import subprocess
import sys
import time
import uuid
from pathlib import Path
from types import SimpleNamespace

import pytest

from hpc_bridge import footprint, server, shapes
from hpc_bridge.lifecycle import EndpointState
from hpc_bridge.models import BatchStatus, EndpointStatus, LoginFootprint
from hpc_bridge.profile import Profile
from hpc_bridge.server import AppCtx
from tests.fakes import FakeFacility
from tests.support.runners import _FakeRunner, _Res

pytestmark = pytest.mark.skipif(sys.platform == "win32", reason="the login node is a POSIX shell")

EID = "f6b71914-31d4-49e0-acea-c9264084249f"
UEP = "6e0c73ef-7921-932b-0522-eddad59cd636"


def _endpoint_tree(tmp: Path, eid: str = EID) -> tuple[subprocess.Popen, subprocess.Popen, Path]:
    """Start a process tree shaped like the login node's endpoint `eid` (each test its own id: tests running at once on
    one machine never count each other's); returns (the manager, the launch shell, the file the worker's command writes
    its shell's pid to once it runs)."""
    tmp.mkdir(parents=True, exist_ok=True)
    ready = tmp / "command-running"

    def sh(name: str, body: str) -> Path:
        p = tmp / name
        p.write_text("#!/bin/bash\n" + body + "\n")
        p.chmod(0o755)
        return p

    inter = sh("ic.sh", 'exec -a "parsl: HTEX interchange" sleep 300')
    uep = sh("uep.sh", f'bash {inter} & wait')
    manager = sh("mgr.sh", f'exec -a "Globus Compute Endpoint ({UEP}, uep.{eid}.{UEP}) [/venv/bin/python]" '
                           f'bash {uep} & wait')
    cmd = sh("cmd.sh", f'echo $$ > {ready}; sleep 300')
    worker1 = sh("w1.sh", f'bash {cmd} & wait')
    pool = sh("pool.sh",
              '(exec -a "python -c from multiprocessing.resource_tracker import main;main(11)" sleep 300) &\n'
              f'(exec -a "python -c from multiprocessing.spawn import spawn_main; spawn_main(tracker_fd=12)" '
              f'bash {worker1}) &\n'
              '(exec -a "python -c from multiprocessing.spawn import spawn_main; spawn_main(tracker_fd=13)" '
              'sleep 300) &\nwait')   # the second worker, idle
    launch_dir = tmp / ".globus_compute" / f"uep.{eid}.{UEP}" / "submit_scripts"
    launch_dir.mkdir(parents=True)
    launch = launch_dir / "parsl.GlobusComputeEngine-HighThroughputExecutor.block-0.sh"
    launch.write_text("#!/bin/bash\n(exec -a \"python -m parsl.executors.high_throughput.process_worker_pool "
                      f"--max_workers_per_node=2\" bash {pool}) &\nwait\n")
    launch.chmod(0o755)
    mgr = subprocess.Popen(["bash", "-c", f'exec -a "Globus Compute Endpoint *({eid}, hpc-bridge-t) [/venv/bin/python]"'
                                          f' bash {manager}'])
    lsh = subprocess.Popen(["bash", str(launch)])
    return mgr, lsh, ready


def _kill_tree(*roots: subprocess.Popen) -> None:
    table = subprocess.run(["ps", "-A", "-o", "pid=", "-o", "ppid="], capture_output=True, text=True).stdout
    kids: dict[int, list[int]] = {}
    for ln in table.splitlines():
        a, b = ln.split()
        kids.setdefault(int(b), []).append(int(a))
    for r in roots:
        todo = [r.pid]
        while todo:
            x = todo.pop()
            todo.extend(kids.get(x, []))
            try:
                os.kill(x, 9)
            except OSError:
                pass
        r.wait()


def _wait(pred, timeout=10.0) -> None:
    t0 = time.monotonic()
    while not pred():
        assert time.monotonic() - t0 < timeout
        time.sleep(0.05)


def test_the_read_counts_the_endpoint_by_role_and_never_itself(tmp_path):
    eid = str(uuid.uuid4())
    mgr, lsh, ready = _endpoint_tree(tmp_path / "node", eid)
    try:
        _wait(ready.exists)
        time.sleep(0.3)
        # as hpc-bridge runs it over the login shape: a command of a worker itself — under that very worker
        worker_cmd = int(ready.read_text())
        script = footprint.script(eid)
        here = subprocess.run(["bash", "-c", script], capture_output=True, text=True, timeout=30)
        fp = footprint.parse(here.stdout)
        assert fp is not None, here.stdout + here.stderr
        assert (fp.managers, fp.user_endpoints, fp.interchanges, fp.worker_pools) == (1, 1, 1, 1)
        assert fp.pool_processes == 4          # the pool, its resource tracker and its two workers
        assert fp.launch_shells == 1 and fp.other == 0
        assert fp.processes == 8               # the pilot's endpoint, one-worker login shape and all: 10
        assert fp.commands == 1                # the worker's command (the read never counts itself)
        assert fp.node == subprocess.run(["uname", "-n"], capture_output=True, text=True).stdout.strip()
        assert worker_cmd > 0
        for part in ("8 processes", "the endpoint's manager", "1 user endpoint", "1 interchange",
                     "1 worker pool (4 processes)", "1 launch shell", "1 command running there besides"):
            assert part in fp.words, (part, fp.words)
    finally:
        _kill_tree(mgr, lsh)


def test_another_endpoints_processes_are_not_counted(tmp_path):
    mgr, lsh, ready = _endpoint_tree(tmp_path / "node", str(uuid.uuid4()))
    try:
        _wait(ready.exists)
        other = str(uuid.uuid4())
        fp = footprint.parse(subprocess.run(["bash", "-c", footprint.script(other)], capture_output=True,
                                            text=True, timeout=30).stdout)
        assert fp is not None and fp.processes == 0 and fp.commands == 0
        assert fp.words.startswith("no process of hpc-bridge's endpoint is running on ")
    finally:
        _kill_tree(mgr, lsh)


# ---- a login worker that outlived its endpoint (Anvil, 2026-12-30: each of three stops left one) ----------------------

def _on_node(script: str) -> str:
    return subprocess.run(["bash", "-c", script], capture_output=True, text=True, timeout=30, check=True).stdout


def _command_done(ready: Path) -> None:
    """The command that a worker of the tree runs ends, its worker with it."""
    _wait(ready.exists)
    _kill_tree(SimpleNamespace(pid=int(ready.read_text()), wait=lambda: None))


@pytest.mark.slow
def test_a_login_worker_that_outlived_its_endpoint_is_ended_and_nothing_else_is(tmp_path):
    eid, other = str(uuid.uuid4()), str(uuid.uuid4())
    mgr, worker, ready = _endpoint_tree(tmp_path / "node", eid)
    beside = _endpoint_tree(tmp_path / "beside", other)          # the user's other endpoint on that node…
    _command_done(beside[2])
    folder = f"{tmp_path}/node/.globus_compute/uep.{eid}.{UEP}/submit_scripts/"
    theirs, end = [], footprint.end_script(eid)
    try:
        _command_done(ready)
        assert _on_node(end) == "" and _count(eid).managers == 1      # the endpoint runs: its worker is its own
        _kill_tree(mgr)
        left = _count(eid)
        assert (left.managers, left.user_endpoints, left.worker_pools) == (0, 0, 1), left
        assert "endpoint is gone, and its login worker still runs on " in left.words and "1 worker pool" in left.words
        for what in (f"less {folder}parsl.sh", f"vim {folder}process_worker_pool.log",   # …and what the user has open
                     f"python -m process_worker_pool {folder}", f"grep process_worker_pool {folder}log"):
            theirs.append(subprocess.Popen(["bash", "-c", f'exec -a "{what}" sleep 300']))
        _wait(lambda: _count(eid).processes == left.processes + len(theirs))
        assert _on_node(end).split() == [footprint.ENDED_MARK]
        assert worker.wait(5) is not None and _count(eid).processes == len(theirs)   # (0 if its children ended first)
        assert _on_node(end) == ""                                    # none is there: nothing is said
        assert all(p.poll() is None for p in (*beside[:2], *theirs)) and _count(other).worker_pools == 1
    finally:
        _kill_tree(mgr, worker, *beside[:2], *theirs)


@pytest.mark.slow
def test_a_login_worker_with_a_command_under_it_is_left_and_said(tmp_path):
    eid = str(uuid.uuid4())
    mgr, worker, ready = _endpoint_tree(tmp_path / "node", eid)
    try:
        _wait(ready.exists)
        _kill_tree(mgr)
        assert _on_node(footprint.end_script(eid)) == "" and worker.poll() is None
        assert _count(eid).words.endswith("1 launch shell; 1 command running there besides")
    finally:
        _kill_tree(mgr, worker)


def _count(eid: str) -> LoginFootprint:
    fp = footprint.parse(_on_node(footprint.script(eid)))
    assert fp is not None
    return fp


@pytest.mark.parametrize("node, ran", [("login02", True), ("login03", False), (None, False)])
async def test_a_login_worker_is_ended_on_its_endpoints_own_node_alone(monkeypatch, node, ran):
    """Another node, or a node nobody noted: nothing is run."""
    from hpc_bridge.facility import remote

    sent = []

    async def ssh(target, script, **_kw):
        sent.append(script)
        out = subprocess.run(["bash", "-c", f"uname() {{ echo login02; }}; ps() {{ echo RAN >&2; }}; {script}"],
                             capture_output=True, text=True, timeout=30)
        return out.returncode, out.stdout + "RAN" * ("RAN" in out.stderr) + footprint.ENDED_MARK, out.stderr

    monkeypatch.setattr(remote, "ssh_exec", ssh)
    cli = remote.RemoteEndpointCLI(remote.SshTarget("h", "u", "k"), "true")
    cli.login_node = node
    assert await cli.end_login_worker(EID) is ran and len(sent) == (node is not None)
    assert await cli.end_login_worker("; rm -rf ~ #") is False and len(sent) == (node is not None)


def test_parse_and_the_id_it_reads():
    with pytest.raises(ValueError):
        footprint.script("$(reboot)")
    assert footprint.parse("nothing here") is None
    assert footprint.parse("HPCB_FOOTPRINT node=n processes=x managers=1") is None
    line = ("HPCB_FOOTPRINT node=login02 processes=10 managers=1 user_endpoints=1 interchanges=1 worker_pools=1 "
            "pool_processes=4 launch_shells=3 other=0 commands=0\n")
    fp = footprint.parse("noise\n" + line)
    assert fp is not None and fp.words == (
        "hpc-bridge's endpoint runs 10 processes on login02 (read just now): the endpoint's manager, 1 user endpoint, "
        "1 interchange, 1 worker pool (4 processes), 3 launch shells")
    # a read's words say how old it is, from its own time (review round 2 of #386, C4): epoch 0 is never "just now"
    old = footprint.parse(line, at=0)
    assert old is not None and old.read_at == "1970-01-01T00:00:00+00:00"
    assert "just now" not in old.words and " h ago)" in old.words
    later = footprint.said(footprint.parse(line), now=time.time() + 75)
    assert "(read 75 s ago)" in later.words or "(read 74 s ago)" in later.words


# ---- where it is said -----------------------------------------------------------------------------------------------

_LINE = ("HPCB_FOOTPRINT node=login02.hpcb.test processes=11 managers=1 user_endpoints=1 interchanges=1 worker_pools=1 "
         "pool_processes=5 launch_shells=3 other=0 commands=0\n")


class _Login(_FakeRunner):
    """The login shape's runner: a footprint read answers `_LINE`, anything else `ok`."""

    def submit(self, command):
        self.commands.append(command)
        from tests.support.runners import _DoneFuture
        read = footprint.FOOTPRINT_MARK in _decoded(command)
        out = ("garbage\n" if getattr(self, "fail_reads", False) else _LINE) if read else "ok\n"
        fut = _DoneFuture(_Res(0, out, ""))
        self.futures.append(fut)
        return fut


def _decoded(wrapped: str) -> str:
    import base64
    import re
    m = re.search(r"printf %s '?([A-Za-z0-9+/=]+)'? \| base64 -d", wrapped)
    return base64.b64decode(m.group(1)).decode() if m else wrapped


def _app(*, ssh: bool = True) -> tuple[AppCtx, _Login]:
    f = FakeFacility()
    f.workers = 1
    if ssh:
        async def login_exec(command):
            return 0, "", ""
        f.login_exec = login_exec   # an endpoint hpc-bridge stood up over SSH
    app = AppCtx(facility=f, profile=Profile(), state=EndpointState(endpoint_id=EID))
    runner = _Login(EID, _Res(0, "ok\n", ""))
    app.runner_factory = lambda eid, user_endpoint_config=None, **_kw: runner
    return app, runner


async def _warm(app: AppCtx) -> None:
    out = await server._run_shell(app, "true", shape="login")
    assert out.phase == "complete"


async def test_one_read_when_the_login_node_is_up_reused_for_a_minute():
    app, runner = _app()
    assert await server._login_footprint(app) is None        # the login shape not up: no read, nothing brought up
    assert runner.commands == []
    await _warm(app)
    fp = await server._login_footprint(app)
    assert isinstance(fp, LoginFootprint) and fp.processes == 11 and fp.node == "login02.hpcb.test"
    reads = sum(footprint.FOOTPRINT_MARK in _decoded(c) for c in runner.commands)
    assert reads == 1
    assert await server._login_footprint(app) is fp            # reused
    assert sum(footprint.FOOTPRINT_MARK in _decoded(c) for c in runner.commands) == 1
    fresh = await server._login_footprint(app, fresh=True)      # a stop reads it again
    assert fresh is not fp and sum(footprint.FOOTPRINT_MARK in _decoded(c) for c in runner.commands) == 2


async def test_no_read_without_an_ssh_login_node():
    app, _runner = _app(ssh=False)
    await _warm(app)
    assert await server._login_footprint(app) is None


async def test_status_never_waits_and_carries_it_once_read(monkeypatch):
    # review round 1 of #386, F1: status never waits for a read — the first says "not read just now" and starts one
    # for the next answer, which carries it
    app, _runner = _app()
    await _warm(app)
    st = await server._status(app)
    assert isinstance(st, BatchStatus) and st.login_footprint is None and "not read just now" in (st.notice or "")
    assert app.footprint_task is not None
    await app.footprint_task
    st = await server._status(app)
    assert st.login_footprint is not None and st.login_footprint.processes == 11
    assert "11 processes" in (st.notice or "")


async def test_the_login_node_up_answer_carries_it():
    app, _runner = _app()
    st = await server._ensure_endpoint_up(app, "login")
    assert st.status == "up"
    out = await server._with_footprint(app, st)
    assert out.login_footprint is not None and "11 processes" in out.notice


async def test_a_stop_says_what_it_leaves_on_the_login_node(monkeypatch):
    app, _runner = _app()
    await _warm(app)
    st = EndpointStatus(status="down", block_state="cold", endpoint_id=EID,
                        notice="compute block released over AMQP (released 39). The login endpoint stays online for "
                               "reuse (reconnecting is zero-SSH).")
    out = await server._with_footprint(app, st, left=True)
    assert out.login_footprint is not None
    assert "Left on the login node:" in out.notice and "11 processes" in out.notice


def test_the_skill_says_to_repeat_it():
    text = (Path(__file__).resolve().parents[1] / "skills" / "driving-hpc" / "SKILL.md").read_text()
    assert "login_footprint" in text


async def test_a_dropped_or_slow_read_says_nothing(monkeypatch):
    app, _runner = _app()
    await _warm(app)

    async def slow(*a, **k):
        await asyncio.sleep(5)

    monkeypatch.setattr("hpc_bridge.commands._run_shell", slow)
    monkeypatch.setattr("hpc_bridge.commands.FOOTPRINT_WAIT_S", 0.5)
    t0 = time.monotonic()
    assert await server._login_footprint(app, fresh=True) is None
    assert time.monotonic() - t0 < 2.0


def _reads(runner) -> int:
    return sum(footprint.FOOTPRINT_MARK in _decoded(c) for c in runner.commands)


async def test_with_every_login_worker_busy_nothing_is_sent_and_nothing_waits():
    # review round 1, F1: with both workers busy a read was sent anyway and each answer waited its 20 s for it; a
    # failed read was not held, so every poll queued another `ps`. Now nothing is sent while no worker is free, and
    # the miss is held for the minute: status, connect, ensure_endpoint_up and stop answer at once
    app, runner = _app()
    await _warm(app)
    login = app.shapes["login"]
    login.inflight = shapes.LOGIN_WORKERS          # both workers are running commands
    try:
        t0 = time.monotonic()
        assert await server._login_footprint(app) is None
        for _ in range(3):
            st = await server._status(app)
            assert "not read just now" in st.notice
            if app.footprint_task is not None:
                await app.footprint_task
        out = await server._with_footprint(app, EndpointStatus(status="up", block_state="warm"))
        assert out.login_footprint is None and "not read just now" in out.notice
        assert time.monotonic() - t0 < 2.0
        assert _reads(runner) == 0
        held = app.footprint
        assert held is not None and held[2] is None          # the miss, held
    finally:
        login.inflight = 0


async def test_a_read_that_fails_is_held_for_the_minute():
    app, runner = _app()
    await _warm(app)
    runner.fail_reads = True
    assert await server._login_footprint(app) is None
    assert await server._login_footprint(app) is None
    assert _reads(runner) == 1


async def test_the_stop_tool_says_what_it_leaves_and_keeps_to_its_budget(monkeypatch):
    # review round 1, T3/F2 — through the real stop_endpoint tool: a stop carries a fresh read ("Left on the login node:
    # …"); with its 280 s budget spent, no read goes out (what is held, or "not read just now")
    from tests.support.sessions import _Ctx

    app, runner = _app()
    await _warm(app)
    st = await server.stop_endpoint(_Ctx(app))
    assert st.status in ("down", "draining"), st
    assert st.login_footprint is not None and "Left on the login node: hpc-bridge's endpoint runs 11" in st.notice
    reads = _reads(runner)
    app.footprint = None
    monkeypatch.setattr("hpc_bridge.stopping.STOP_BUDGET_S", 3.0)
    later: list = []   # the background read it starts for the next answer, which may go out before this one returns
    monkeypatch.setattr("hpc_bridge.commands._footprint_soon", later.append)
    st = await server.stop_endpoint(_Ctx(app))
    assert _reads(runner) == reads and len(later) == 1 and st.login_footprint is None
    assert "What the stop leaves on the login node: not read" in st.notice


async def test_a_held_read_says_its_age_and_is_never_what_a_stop_left():
    # review round 2, C4 (stale_fresh.py): a read held 55 s was said as "(read just now)", and a pre-stop read whose
    # fresh read did not come back was said as what the stop left. Now the words carry the read's age, and a stop counts
    # only a read made during it
    from tests.support.sessions import _Ctx

    app, runner = _app()
    await _warm(app)
    held = footprint.parse(_LINE, at=time.time() - 55)
    app.footprint = (EID, time.monotonic() - 55, held)
    st = await server._status(app)
    # (`read_at` keeps whole seconds: 55 or 56 by the time it is said — review round 3, item 2)
    assert st.login_footprint is not None and re.search(r"\(read 5[56] s ago\)", st.login_footprint.words)
    assert re.search(r"\(read 5[56] s ago\)", st.notice) and "just now" not in st.login_footprint.words
    runner.fail_reads = True                       # the stop's fresh read does not come back
    st = await server.stop_endpoint(_Ctx(app))
    assert st.login_footprint is None and "Left on the login node: hpc-bridge" not in st.notice
    assert "What the stop leaves on the login node: not read" in st.notice


@pytest.mark.slow
def test_a_hung_process_table_says_nothing_rather_than_zero(tmp_path, monkeypatch):
    # review round 2, P1: the read's `ps` had no cap. It is capped now (READS_S), and a read that fails or is cut prints
    # no line at all — never "no process" on a node it could not read
    import stat as _stat
    real = subprocess.run(["/bin/sh", "-c", "command -v ps"], capture_output=True, text=True).stdout.strip()
    d = tmp_path / "fakebin"
    d.mkdir()
    f = d / "ps"
    f.write_text(f"#!/bin/sh\ncase \"$*\" in *\"-U \"*) sleep 60;; esac\nexec {real} \"$@\"\n")
    f.chmod(f.stat().st_mode | _stat.S_IXUSR)
    assert not f.is_symlink()
    env = {**os.environ, "PATH": f"{d}{os.pathsep}{os.environ.get('PATH', '')}"}
    t0 = time.monotonic()
    out = subprocess.run(["bash", "-c", footprint.script(EID)], capture_output=True, text=True, timeout=30, env=env)
    assert time.monotonic() - t0 < footprint.READS_S + 3
    assert footprint.parse(out.stdout) is None and footprint.FOOTPRINT_MARK not in out.stdout


def test_the_bare_login_runners_keep_one_worker(monkeypatch):
    # review round 2, the upgrade gap: a swarm's endpoint seen from elsewhere, a reattach's probe and the confirm screen
    # send the login shape's bare config — kept at one worker, the config those endpoints already run a user endpoint
    # for (a login user endpoint never exits by itself: a new one would leave the old for good)
    from hpc_bridge import shapes, swarm_sched

    # main's literal: the config those endpoints already run a user endpoint for (review round 3, item 3)
    main_login = {"provider_type": "LocalProvider", "max_workers_per_node": 1, "compute": False}
    assert shapes.plain_login_config() == main_login
    seen = {}
    app, _runner = _app()
    app.runner_factory = lambda eid, user_endpoint_config=None, **kw: seen.setdefault("uec", user_endpoint_config)
    swarm_sched._elsewhere(app, "other-eid")
    assert seen["uec"] == main_login


async def test_a_reattach_probe_sends_the_one_worker_login_config(monkeypatch):
    # connect's reattach probe (a new laptop's first connect, through an endpoint already online) sends the bare login
    # config: main's one-worker literal, never the login shape's two
    from hpc_bridge import connect

    class _Sent(Exception):
        pass

    async def online(app, facility, host):
        return ("hpc-bridge-x", "eid-x", None)

    seen = {}

    def factory(eid, user_endpoint_config=None, **kw):
        seen["uec"] = user_endpoint_config
        raise _Sent

    monkeypatch.setattr(connect, "_online_for_host", online)
    app, _runner = _app()
    app.runner_factory = factory
    with pytest.raises(_Sent):
        await connect._probe_through_endpoint(app, "fac", "host")
    assert seen["uec"] == {"provider_type": "LocalProvider", "max_workers_per_node": 1, "compute": False}


# ---- the teardown: what is left, read after it ----------------------------------------------------------------------

class _TeardownCli:
    """The teardown's SSH steps, answered here; `footprint` the read after them (None: no read)."""

    def __init__(self, left: LoginFootprint | None, *, stop_rc: int = 0) -> None:
        self.left, self.stop_rc, self.reads = left, stop_rc, 0
        self.now, self.worker, self.steps = "running", False, []
        self.target = None
        self.login_node = "login02.hpcb.test"

    async def use_working_venv(self, started=None):
        return True, ""

    async def stop(self, name):
        return self.stop_rc, ""

    async def status(self, name):
        return self.now

    async def end_login_worker(self, endpoint_id):
        self.steps.append("end the worker")
        return self.worker

    async def delete(self, name):
        self.steps.append("delete")
        return True

    async def remove_uep_dirs(self, endpoint_id, name=None):
        self.steps.append("remove its folders")

    async def footprint(self, endpoint_id):
        self.reads += 1
        return self.left


def _none_left() -> LoginFootprint:
    return footprint.parse("HPCB_FOOTPRINT node=login02.hpcb.test processes=0 managers=0 user_endpoints=0 "
                           "interchanges=0 worker_pools=0 pool_processes=0 launch_shells=0 other=0 commands=0\n")


def _slurm(cli) -> object:
    from hpc_bridge.facility.remote import MachineProfile, SlurmFacility

    return SlurmFacility(MachineProfile(name="fake", endpoint_name="hpc-bridge-fake", env_setup="true",
                                        interface="eth0", partition="debug", account="a", worker_init="true"), cli)


async def test_the_facility_reads_what_is_left_after_its_steps(monkeypatch):
    from hpc_bridge.facility import remote

    async def _no_wait(_s):
        return None

    monkeypatch.setattr(remote, "_sleep", _no_wait)
    cli = _TeardownCli(_none_left())
    report = await _slurm(cli).teardown(EID)
    assert report["stopped"] is True and report["footprint"].processes == 0 and cli.reads == 1
    # a stop that is not known to have worked reads nothing after it (and removes nothing, as before)
    stuck = _TeardownCli(_none_left(), stop_rc=1)
    report = await _slurm(stuck).teardown(EID)
    assert report["stopped"] is not True and "footprint" not in report and stuck.reads == 0


@pytest.mark.parametrize("stop_rc, now, worker, steps", [
    (1, "configured", True, ["end the worker", "delete", "remove its folders"]),   # stop gave up; the manager then ended
    (1, "configured", False, ["end the worker", "delete", "remove its folders"]),
    (0, "configured", True, ["delete", "remove its folders"]), (1, "running", True, [])],
    ids=["a worker was left", "none was", "a clean stop", "the manager still runs"])
async def test_the_login_worker_is_looked_for_only_where_the_stop_gave_up_on_a_manager_gone_since(
        monkeypatch, stop_rc, now, worker, steps):
    from hpc_bridge.facility import remote

    async def _no_wait(_s):
        return None

    monkeypatch.setattr(remote, "_sleep", _no_wait)
    cli = _TeardownCli(_none_left(), stop_rc=stop_rc)
    cli.now, cli.worker = now, worker
    report = await _slurm(cli).teardown(EID)
    assert cli.steps == steps and report.get("login_worker_ended", False) is (worker and steps[:1] == ["end the worker"])


@pytest.mark.parametrize("ended", [True, False])
async def test_the_teardown_answer_says_that_a_login_worker_was_ended(ended):
    class _Fac(FakeFacility):
        async def teardown(self, endpoint_id, *, wipe_credentials=False):
            return {"stopped": True, "deleted": True, "login_worker_ended": ended, "footprint": _none_left()}

    st = await server._finish_teardown(_app()[0], EID, fac=_Fac())
    assert ("its login worker, which had outlived it, ended too" in st.notice) is ended, st.notice


async def test_the_teardown_answer_says_it_as_read():
    app, _runner = _app()

    class _Fac(FakeFacility):
        async def teardown(self, endpoint_id, *, wipe_credentials=False):
            return {"stopped": True, "deleted": True, "credentials_wiped": False, "ssh_kept": "", "ssh_failed": False,
                    "error": "", "delete_error": "", "footprint": _none_left()}

    st = await server._finish_teardown(app, EID, fac=_Fac())
    assert st.status == "down" and st.login_footprint is not None and st.login_footprint.processes == 0
    assert ("Read after the teardown: no process of hpc-bridge's endpoint is running on login02.hpcb.test (read "
            "after the teardown)") in st.notice
