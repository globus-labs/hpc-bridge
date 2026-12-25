"""A session's compute block as a node job (`hpc_bridge.counterpart_driver`), for any test whose facility names a
scheduler: what the block needs beyond the fake scheduler. A sign-in to the exchange, short waits, a home of the test's
own (`node_jobs`), the login node's stub commands and a stand-in exchange (`equip`), and the few calls that take a block
from the user's yes to a node that answers (`yes`, `up`, `ran`, `sh`)."""
from __future__ import annotations

import asyncio
import os
import pwd
import time
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from hpc_bridge import bring_up, commands, counterpart_driver, login, node_job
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
    if sched.load()["scheduler"] == "slurm":
        slurm_stub(w)
    w.exchange = exchange or FakeExchange(clock)
    app.exchange = w.exchange.view()
    app.runner_factory = lambda eid, user_endpoint_config=None, **_kw: w.login
    return w


def own_home() -> None:
    assert Path.home() != Path(pwd.getpwuid(os.getuid()).pw_dir), "a node's commands would write in the real ~/.hpc-bridge"


async def yes(w: Any, **said: Any) -> Any:
    return await bring_up._ensure_endpoint_up(w.app, confirm_spend=True, **said)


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


async def sh(w: Any, command: str, session: str = "default", **said: Any) -> Any:
    """`run_shell`, polled to its end."""
    out = await commands._run_shell(w.app, command, session, agent_call=True, **said)
    for _ in range(200):
        if out.phase != "running":
            return out
        out = await commands._poll_task(w.app, out.task_id, wait=0.5)
    raise AssertionError(out)
