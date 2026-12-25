"""A campaign on blocks of its own as it really runs (`counterpart_pool`), behind the interface of
tests/support/job_pool.py's `JobSite`: what is up, what goes wrong, and what the nodes do. The world is the swarm's
(tests/swarm_world.py), so each block's script runs under bash and its node program is a real `counterpart.Node`."""
from __future__ import annotations

import contextlib
import os
import signal
import subprocess
import time
from collections import Counter
from pathlib import Path
from typing import Any

from hpc_bridge import (
    counterpart,
    counterpart_pool,
    login,
    node_install,
    node_job,
    pool_terms,
    sched_channel,
    stewards,
    work_queue,
)
from hpc_bridge.ledger import Ledger, Owner

FLAG = "HPC_BRIDGE_COUNTERPART_POOL"
HOUR = 3600.0
READS = ("sacct", "squeue", "qstat", "qselect", "scontrol")


def quick(monkeypatch: Any, clock: Any) -> None:
    """The flag on, a sign-in at hand, and every wait of a pool's pass short, on the world's clock."""
    monkeypatch.setenv(FLAG, "1")
    monkeypatch.setattr(login, "exchange_token", lambda app_factory=None: ("xchg", time.time() + 48 * HOUR))
    monkeypatch.setattr(counterpart, "exit_within", lambda s: None)   # they end this process
    monkeypatch.setattr(counterpart, "cancel_if_left", lambda *a: None)
    monkeypatch.setattr(node_install, "RESULT_SEEN_S", 0.0)
    monkeypatch.setattr(node_job, "CALL_TIMEOUT_S", 0.3)
    monkeypatch.setattr(node_job, "LATE_S", 0.1)
    for name in ("METER_S", "METER_QUEUED_S", "HEAR_EVERY_S", "HEAR_SLOWLY_S", "FILES_EVERY_S", "END_SETTLE_S"):
        monkeypatch.setattr(counterpart_pool, name, 0.0)
    monkeypatch.setattr(work_queue, "REST_EVERY_S", 0.0)
    for mod in (pool_terms, sched_channel, stewards, work_queue):
        monkeypatch.setattr(mod, "_now", clock)


def _under(roots: set[int]) -> set[int]:
    """The processes of these groups and all that they started, a row's own group (`set -m`) among them."""
    listed = subprocess.run(["ps", "-A", "-o", "pid=,ppid=,pgid="], capture_output=True, text=True, check=True).stdout
    procs = [tuple(map(int, line.split())) for line in listed.splitlines()]
    found = {pid for pid, _, group in procs if group in roots}
    while more := {pid for pid, parent, group in procs if parent in found or group in found} - found:
        found |= more
    return found


def kill(node: Any) -> None:
    """What the scheduler does to a job at its end: every process of it is gone at once. They are stopped first, so
    none starts another while the rest is looked for, and the last started is killed first: a stopped group whose
    parent is gone gets a HUP from the kernel, and goes on."""
    commands = node._groups()
    held: set[int] = set()
    while commands and (more := _under({c.proc.pid for c in commands}) - held):
        held |= more
        for pid in more:
            with contextlib.suppress(ProcessLookupError, PermissionError):
                os.kill(pid, signal.SIGSTOP)
    for pid in sorted(held, reverse=True):
        with contextlib.suppress(ProcessLookupError, PermissionError):
            os.kill(pid, signal.SIGKILL)
    for c in commands:
        c.proc.wait()


def another_server(world: Any, w: Any) -> Any:
    """`w`'s server process is gone; another takes over with the same state, scheduler and exchange."""
    if w.app.ledger is not None:
        w.app.ledger.close()
    new = world(w.tmp, exchange=w.exchange, clock=w.clock)
    pid = (w.app.batch_owner.pid if w.app.batch_owner is not None else os.getpid()) + 100_000   # no other's before it
    new.app.batch_owner = Owner(host=Owner.here().host, pid=pid)
    new.app.ledger = Ledger.open()
    new.app.ledger.pid_alive = lambda one: one == pid
    return new


class NodeSite:
    """`JobSite`'s interface on the real thing. `wrong` is set by name, as there: each fault is the scheduler's own."""

    def __init__(self, w: Any) -> None:
        self.w = w
        self.sched, self.ex = w.sched, w.exchange
        self.torn: list[tuple[str, list[str]]] = []
        self.fails: Exception | None = None
        self._wrong: dict[str, bool] = {}

    @property
    def tied(self) -> bool:
        """A campaign opened now takes hpc-bridge's own pool, tied to its endpoint."""
        return os.environ[FLAG] == "0"

    @tied.setter
    def tied(self, on: bool) -> None:
        os.environ[FLAG] = "0" if on else "1"   # (`quick` puts it back after the test)

    # -- the machine --

    def rows(self, cid: str | None = None) -> dict[str, str]:
        """Each block's name for the scheduler, and its campaign, as the ledger has them."""
        led = work_queue._led(self.w.app)
        return {f"hpcb-{j['id']}": c["id"] for c in led.campaigns() if cid in (None, c["id"])
                for j in led.campaign_blocks(c["id"])}

    @property
    def by(self) -> dict[str, str]:
        rows = self.rows()
        return {j: rows[job["name"]] for j, job in self.sched.jobs().items() if job["name"] in rows}

    def up(self, cid: str | None = None) -> list[str]:
        rows = self.rows(cid)
        return [j for j, job in self.sched.jobs().items()
                if job["name"] in rows and job["state"] in ("PENDING", "RUNNING")]

    def start(self) -> None:
        for j in self.up():
            if self.sched.job(j)["state"] == "PENDING":
                self.ex.start(self.w, hosts=(f"node-{j}",), native=j)
            self.sched.set(j, elapsed=600)

    def end(self, native: str, state: str, elapsed: int = 900) -> None:
        for node in [n for n in self.ex.nodes.values() if str(n.native) == str(native)]:
            kill(node)
            self.ex.nodes.pop(node.id)
        self.sched.set(native, state=state, end_time=self.w.clock.t, elapsed=elapsed)

    def idle(self, cid: str | None = None) -> None:
        for j in self.up(cid):
            self.end(j, "COMPLETED")

    def reap(self) -> None:
        """A job the scheduler ended (a cancel) has no process left."""
        jobs = self.sched.jobs()
        for node in [n for n in self.ex.nodes.values()
                     if jobs[str(n.native).split(".")[0]]["state"] not in ("PENDING", "RUNNING")]:
            kill(node)
            self.ex.nodes.pop(node.id)

    # -- what the queue did --

    @property
    def sent(self) -> Counter[str]:
        """How often each row ran on a node: its attempts' directories, by its own."""
        led = work_queue._led(self.w.app)
        return Counter(str(p.parent) for b in led.batches() if b["campaign_id"]
                       for p in Path(os.path.expandvars(b["results_dir"]), b["id"]).glob("tasks/*/attempt-*"))

    @property
    def asked(self) -> list[str]:
        return ["end" for call in self.sched.calls() if call[0] in ("scancel", "qdel")]

    # -- what goes wrong --

    def _set(self, name: str, on: bool) -> None:
        self._wrong[name] = on
        down = (["scancel", "qdel"] if self._wrong.get("deaf") else []) + list(READS if self._wrong.get("unread") else [])
        self.sched.knob(down=down, no_receipt=self._wrong.get("lost_submit", False),
                        cancel_lag=3 if self._wrong.get("slow") else 0)
        if name == "slow" and not on:
            for j in self.sched.jobs():
                self.sched.set(j, cancel_reads=0)

    deaf = property(lambda self: self._wrong.get("deaf", False), lambda self, on: self._set("deaf", on))
    slow = property(lambda self: self._wrong.get("slow", False), lambda self, on: self._set("slow", on))
    unread = property(lambda self: self._wrong.get("unread", False), lambda self, on: self._set("unread", on))
    lost_submit = property(lambda self: self._wrong.get("lost_submit", False),
                           lambda self, on: self._set("lost_submit", on))
