"""A session's compute block as a node job (`hpc_bridge.counterpart_driver`), for any test whose facility names a
scheduler: what the block needs beyond the fake scheduler. A sign-in to the exchange, short waits, a home of the test's
own (`node_jobs`), the login node's stub commands and a stand-in exchange (`equip`), and the few calls that take a block
from the user's yes to a node that answers (`yes`, `up`, `ran`, `sh`)."""
from __future__ import annotations

import asyncio
import os
import pwd
import subprocess
import time
from concurrent.futures import Future
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from hpc_bridge import bring_up, commands, counterpart_driver, login, meter, node_job, sched_channel
from hpc_bridge.context import facility_meta
from hpc_bridge.ledger import Ledger, Owner
from hpc_bridge.ledger_session import owner_of
from tests.fake_sched import FakeSched
from tests.support import node_home
from tests.support.node_pool import kill
from tests.swarm_world import HOSTS, FakeClock, FakeExchange, LoginRunner, _stubs, slurm_stub

HOUR = 3600.0


class LiveClock(FakeClock):
    """The machine's own clock, as far ahead as the test has moved it: a world whose tests read real times."""

    def __init__(self) -> None:
        self.ahead = 0.0

    @property
    def t(self) -> float:   # type: ignore[override]
        return time.time() + self.ahead

    def advance(self, s: float) -> float:
        self.ahead += float(s)
        return self.t


def quick(monkeypatch, tmp_path) -> None:
    """A sign-in to the exchange, the product's waits short, and the home of a node's commands the one the login shape
    has: after a reconnect both keep their files under it."""
    (tmp_path / "home").mkdir(exist_ok=True)
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    monkeypatch.setattr(login, "exchange_token",
                        lambda app_factory=None: ("xchg-value-for-tests", time.time() + 48 * HOUR))
    monkeypatch.setattr(node_job, "CALL_TIMEOUT_S", 0.3)
    for name, value in {"POLL_WAIT_S": 0.0, "POLL_GAP_S": 0.02, "QUIET_S": 0.05, "QUIET_MAX_S": 0.1, "HEAR_EVERY_S": 0.0,
                        "READ_EVERY_S": 0.0, "RETRY_EVERY_S": 0.0, "RELIST_EVERY_S": 0.02, "MEASURE_S": 5.0,
                        # a block let go of is looked at by the calls alone, unless the test watches it
                        "LEAVING_EVERY_S": HOUR}.items():
        monkeypatch.setattr(counterpart_driver, name, value)


@pytest.fixture
def node_jobs(monkeypatch, tmp_path):
    """`quick`, for a test (or, with `pytest.mark.usefixtures`, a file) whose block is a node job."""
    quick(monkeypatch, tmp_path)


def equip(app: Any, tmp: Path, sched: Any, *, clock: FakeClock | None = None,
          exchange: FakeExchange | None = None) -> SimpleNamespace:
    """The world of a node job around `app`, whose fake scheduler is `sched`: its login shape runs under this machine's
    bash with the stub commands on the PATH (`w.login`), and its exchange is a stand-in (`w.exchange`). `clock`: the
    machine's own unless told."""
    home = tmp / "home"
    home.mkdir(parents=True, exist_ok=True)
    clock = clock or LiveClock()
    w = SimpleNamespace(tmp=tmp, sched=sched, home=home, app=app, stubs=_stubs(tmp), clock=clock)
    w.login = LoginRunner(w)
    if app.state.endpoint_id:   # it answers for the endpoint the app is bound to, or a call on it is held to be another's
        w.login.endpoint_id = app.state.endpoint_id
    if sched.load()["scheduler"] == "slurm":
        slurm_stub(w)
    w.exchange = exchange or FakeExchange(clock)
    app.exchange = w.exchange.view()
    app.runner_factory = lambda eid, user_endpoint_config=None, **_kw: w.login
    return w


def on_node(app: Any, tmp: Path) -> SimpleNamespace:
    """`equip` on a fake scheduler of the kind the app's facility names, for a file whose app is its own helper's."""
    return equip(app, tmp, FakeSched(tmp / "sched", user="u", scheduler=facility_meta(app).scheduler))


def later(w: Any, app: Any, *, first_gone: bool = True) -> SimpleNamespace:
    """A later server on the facility and the state directory of `w`, whose own server is gone (`first_gone`), or runs
    on beside it: `app`, new from the file's helper, with nothing of the first one's memory."""
    if w.app.ledger is not None:
        w.app.ledger.close()
        w.app.ledger = None
    w2 = equip(app, w.tmp, w.sched, clock=w.clock, exchange=w.exchange)
    pid = owner_of(w.app).pid + 100_000   # each server has a process of its own, and only the last one's is alive
    app.batch_owner = Owner(host=Owner.here().host, pid=pid)
    app.ledger = Ledger.open()
    app.ledger.pid_alive = lambda p: p == pid or not first_gone
    if first_gone:
        app.ledger.lease_stale_s = 0.0
    return w2


def installed(w: Any) -> None:
    """A Python recorded in `w`'s home, as an earlier install left it: the stub that records each start. For a world
    whose login node has another `uv` than the stub one."""
    uv = [str(w.stubs / "uv"), "python"]
    subprocess.run([*uv, "install"], env=w.login.env(), check=True, capture_output=True)
    kept = subprocess.run([*uv, "find"], env=w.login.env(), check=True, capture_output=True, text=True).stdout.strip()
    link = node_home.recorded(w.home)
    link.parent.mkdir(parents=True, exist_ok=True)
    link.unlink(missing_ok=True)
    link.symlink_to(kept)


def asked_to_run(w: Any) -> list[str]:
    """Every command the nodes of `w` were asked to run, in order, hpc-bridge's own checks aside."""
    return [str(args["command"]) for _node, action, args in w.exchange.calls
            if action == "run" and args.get("session") != counterpart_driver.CHECK_SESSION]


def own_home() -> None:
    assert Path.home() != Path(pwd.getpwuid(os.getuid()).pw_dir), "a node's commands would write in the real ~/.hpc-bridge"


async def yes(w: Any, **said: Any) -> Any:
    return await bring_up._ensure_endpoint_up(w.app, confirm_spend=True, **said)


async def confirm(w: Any, **said: Any) -> Any:
    """The user's yes to `said`, and the answer once the job it submitted runs and its node said so."""
    return await came_up(w, await yes(w, **said))


async def came_up(w: Any, st: Any, *, hosts: tuple[str, ...] = HOSTS[:1], **said: Any) -> Any:
    """What `ensure_endpoint_up` says once the job that its answer `st` submitted runs and its node said so; `st` itself
    when it submitted none (a question, a refusal, a block already up) or the job ended meanwhile. `said`: what the
    second call is asked with (`agent`)."""
    if st.status != "provisioning" or st.block_job_id is None:
        return st
    own_home()
    state = w.sched.job(st.block_job_id)["state"]
    if state == "PENDING":
        w.exchange.start(w, hosts=hosts, native=st.block_job_id)
    elif state != "RUNNING":
        return st
    return await bring_up._ensure_endpoint_up(w.app, **said)


async def up(w: Any, *, hosts: tuple[str, ...] = HOSTS[:1], **said: Any) -> Any:
    """A block the user approved, running, its node up: `ensure_endpoint_up`'s answer once the node said so."""
    own_home()
    st = await yes(w, **said)
    for _ in range(100):   # (on a busy machine the call may be over before its submit is)
        if st.block_job_id is not None:
            break
        await asyncio.sleep(0.1)
        st = await bring_up._ensure_endpoint_up(w.app)
    assert st.status == "provisioning", st
    w.exchange.start(w, hosts=hosts, native=st.block_job_id)
    st = await bring_up._ensure_endpoint_up(w.app)
    assert st.status == "up", st
    return st


def submitted(w: Any) -> list[dict[str, Any]]:
    """The jobs submitted, in order. (`sbatch --test-only`, which asks for an estimated start and submits nothing, is one
    more job to the fake scheduler.)"""
    return [j for j in w.sched.submitted() if "--test-only" not in j["argv"]]


def asks(w: Any, native: str | None = None) -> list[str]:
    """What a node job asked the scheduler for: its script's own #SBATCH (or #PBS) lines, without that word. The last job
    submitted, unless told which."""
    script = (w.sched.job(native) if native else submitted(w)[-1])["script"]
    return [line.split(" ", 1)[1] for line in script.splitlines() if line.startswith(("#SBATCH ", "#PBS "))]


def ran(w: Any, native: str, seconds: float, *, billing: float = 1) -> None:
    """The scheduler's figure for `native`: `seconds` of the job, at `billing` units an hour. One queued until now has
    run since then, its node silent so far."""
    if not w.sched.job(native).get("start_time"):
        w.sched.set(native, state="RUNNING", start_time=w.clock.t - seconds)
    began = w.sched.job(native)["start_time"]
    end = {"end_time": began + seconds} if w.sched.job(native).get("end_time") else {}
    w.sched.set(native, elapsed=seconds, billing=billing, **end)


def job_ended(w: Any, native: str, state: str = "COMPLETED") -> None:
    """The scheduler ends `native`: every process of it goes at once, and its nodes answer nothing any more."""
    for node in [node for node in w.exchange.nodes.values() if str(node.native).split(".")[0] == native.split(".")[0]]:
        kill(node)
        w.exchange.dead.add(node.id)
    began = w.sched.job(native)["start_time"]
    w.sched.set(native, state=state, end_time=began + w.sched.job(native)["elapsed"] if began else w.clock.t)


async def ended(w: Any, state: str = "COMPLETED") -> str:
    """The session's block is over: the scheduler ended its job (`state`), its nodes answer nothing, and hpc-bridge has
    looked and said so (the next block needs a new yes). Its job."""
    block = w.app.shapes["compute"].block.driver
    native = str(block.native)
    w.exchange.dead.update(n.id for n in w.exchange.nodes.values() if str(n.native).split(".")[0] == native.split(".")[0])
    w.sched.set(native, state=state, end_time=w.clock.t)
    await block.advance(force=True)
    st = await bring_up._ensure_endpoint_up(w.app)
    assert st.status == "needs_confirmation" and native in st.notice, st
    return native


async def sh(w: Any, command: str, session: str = "default", **said: Any) -> Any:
    """`run_shell`, polled to its end."""
    out = await commands._run_shell(w.app, command, session, agent_call=True, **said)
    for _ in range(200):
        if out.phase != "running":
            return out
        out = await commands._poll_task(w.app, out.task_id, wait=0.5)
    raise AssertionError(out)


def accounting_hangs(monkeypatch, w: Any) -> list[Future[Any]]:
    """The login node answers everything but the meter's read of the accounting: those reads, each never answered."""
    real, reads = w.login.submit, []

    def submit(command: str) -> Any:
        done = real(command)
        if meter.END_MARK not in done.result().stdout:
            return done
        reads.append(Future())
        return reads[-1]

    monkeypatch.setattr(w.login, "submit", submit)
    monkeypatch.setattr(w.login, "timeout", 120.0, raising=False)   # its sync-wait: longer than what waits on it
    return reads


def login_down(monkeypatch) -> list[bool]:
    """The login shape answers no command (what was sent is not known to have run) until the list's item is False."""
    real, down = sched_channel._login, [True]

    async def login(app, cmd, *a, **kw):
        if down[0]:
            raise ConnectionError("the login shape did not answer")
        return await real(app, cmd, *a, **kw)

    monkeypatch.setattr(sched_channel, "_login", login)
    return down
