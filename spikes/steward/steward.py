#!/usr/bin/env python3
"""hpc-bridge job steward: the straw man of the steward spikes (spikes/steward; NOT product code).

Started in the background by a job script hpc-bridge writes, before the payload, as a child of the batch shell: never
a Globus Compute task (A3), so it takes no worker and dies with the job. It registers ONE Academy agent mailbox per job
(or array task) on the exchange named in ~/.hpc-bridge/steward/steward.json and:

- pushes events to ONE collector mailbox: `started`, `heartbeat` (every hb_s; 0 = none), `exit` (the payload's exit
  code, when job.sh writes it), `ending` (on SIGTERM: scancel/qdel, walltime, or its own end());
- answers actions, arguments JSON only (A1: RuntimeConfig(allowed_deserializers={JSON})):
  `status()`, `checkpoint(sig)` (signals the payload: its siblings under the batch shell), `end()` (scancel/qdel of
  its OWN job id only).

It never submits work, launches agents, holds Globus Compute credentials or runs a model. It never outlives the job
script (PR_SET_PDEATHSIG), and writes `steward.up` beside the script once registered (job.sh waits for its exit report
only then). A credential for the exchange
(A7) is read from ~/.hpc-bridge/steward/credential, or the path in $HPCB_STEWARD_CRED (0600, else refused), and
re-read when the file changes. Tier 2 passes the collector's id per block (--collector) and keeps end()'s qdel output.

  steward.py --ledger-id job-xyz --dir <job dir> [--count K] [--tag p]   # K > 1: K stewards in one process (A5)
"""
from __future__ import annotations

import time

T_PROC = time.time()   # first thing: the interpreter is up

import signal  # noqa: E402

_EARLY: dict[str, float] = {}


def _early(signum: int, _frame: object) -> None:   # a SIGTERM before the agent is up is remembered, not fatal
    _EARLY[signal.Signals(signum).name] = time.time()


signal.signal(signal.SIGTERM, _early)

import os  # noqa: E402


def _die_with_parent() -> None:
    """Never outlive the job script. Slurm's proctrack/linuxproc (the fake cluster's) loses a process reparented to
    init: in A2 a steward stuck connecting outlived its job by 13 s. On Linux the kernel sends SIGUSR2 when the batch
    shell exits (PR_SET_PDEATHSIG); before the agent is up that just ends the process."""
    signal.signal(signal.SIGUSR2, lambda *_: os._exit(0))
    try:
        import ctypes
        ctypes.CDLL(None, use_errno=True).prctl(1, int(signal.SIGUSR2))   # 1 = PR_SET_PDEATHSIG
    except (OSError, AttributeError):   # not Linux
        return
    if os.getppid() == 1:   # the parent was already gone
        os._exit(0)


_die_with_parent()

import argparse  # noqa: E402
import asyncio  # noqa: E402
import json  # noqa: E402
import logging  # noqa: E402
import socket  # noqa: E402
import stat  # noqa: E402
import subprocess  # noqa: E402
import uuid  # noqa: E402
from typing import Any  # noqa: E402

from academy.agent import Agent, action, loop  # noqa: E402
from academy.exchange.client_config import ExchangeClientConfig  # noqa: E402
from academy.exchange.cloud.client import HttpExchangeFactory  # noqa: E402
from academy.handle import Handle  # noqa: E402
from academy.identifier import AgentId  # noqa: E402
from academy.runtime import Runtime, RuntimeConfig  # noqa: E402
from academy.serialize import SerializationStrategy  # noqa: E402

T_IMPORTED = time.time()
JSON = SerializationStrategy.JSON
HOME = os.environ.get("HPCB_STEWARD_HOME") or os.path.expanduser("~/.hpc-bridge/steward")
CONF = os.path.join(HOME, "steward.json")
CRED = os.environ.get("HPCB_STEWARD_CRED") or os.path.join(HOME, "credential")   # a PATH, never a value (A7)
CHECKPOINT_SIGNALS = {"USR1", "USR2", "TERM", "INT", "CONT", "STOP"}
log = logging.getLogger("steward")
HEADERS: dict[str, str] = {}   # shared with the factory: a rotated credential reaches every NEW session (A7)


def read_credential() -> str | None:
    """The exchange credential: a 0600 file in the facility home, or nothing (auth-off exchange)."""
    try:
        st = os.stat(CRED)
    except FileNotFoundError:
        return None
    if st.st_mode & (stat.S_IRWXG | stat.S_IRWXO) or st.st_uid != os.getuid():
        log.error("credential file %s is readable by others or not ours: refused", CRED)
        return None
    with open(CRED) as fh:
        return fh.read().strip() or None


def pbs_end_time(job: str) -> float | None:
    """PBS has no SLURM_JOB_END_TIME: stime + walltime (S8: good to 1 s from the compute node)."""
    try:
        out = subprocess.run(["qstat", "-f", "-F", "json", job], capture_output=True, text=True, timeout=10).stdout
        rec = next(iter(json.loads(out)["Jobs"].values()))
        st = time.mktime(time.strptime(rec["stime"], "%a %b %d %H:%M:%S %Y"))
        h, m, s = (int(x) for x in rec["Resource_List"]["walltime"].split(":"))
        return st + h * 3600 + m * 60 + s
    except Exception as exc:  # noqa: BLE001
        log.warning("PBS end time unknown: %s", exc)
        return None


def identity(facility: str, ledger_id: str, index: int | None, tag: str = "") -> dict[str, Any]:
    env = os.environ
    task = env.get("SLURM_ARRAY_TASK_ID") or env.get("PBS_ARRAY_INDEX") or None
    if env.get("SLURM_JOB_ID"):
        sched, job = "slurm", env["SLURM_JOB_ID"]
        arr = env.get("SLURM_ARRAY_JOB_ID")
        cancel_id = f"{arr}_{task}" if arr and task else job
        end = float(env["SLURM_JOB_END_TIME"]) if env.get("SLURM_JOB_END_TIME") else None
    elif env.get("PBS_JOBID"):
        sched, job = "pbs", env["PBS_JOBID"]
        cancel_id, end = job, pbs_end_time(job)
    else:
        sched, job, cancel_id, end = "none", "", "", None
    rid = cancel_id + (f".{tag}" if tag else "") + (f".{index}" if index is not None else "")
    return {"facility": facility, "scheduler": sched, "job": job, "task": task, "cancel_id": cancel_id,
            "rid": rid, "ledger_id": ledger_id, "host": socket.gethostname(), "pid": os.getpid(), "end_time": end}


def siblings() -> list[int]:
    """The payload: the batch shell's other children (the steward never signals itself or its parent)."""
    me, parent, out = os.getpid(), os.getppid(), []
    for d in os.listdir("/proc"):
        if not d.isdigit() or int(d) == me:
            continue
        try:
            with open(f"/proc/{d}/stat") as fh:
                ppid = int(fh.read().rsplit(")", 1)[1].split()[1])
        except (OSError, IndexError, ValueError):
            continue
        if ppid == parent:
            out.append(int(d))
    return out


class Steward(Agent):
    """One job's steward. Its mailbox is created by the job, owned by the user's exchange identity."""

    def __init__(self, ident: dict[str, Any], collector: str, hb_s: float, jobdir: str,
                 timing: dict[str, float]) -> None:
        super().__init__()
        self.ident, self.collector_uid, self.hb_s, self.jobdir = ident, collector, hb_s, jobdir
        self.timing = timing
        self.seq = 0
        self.rc: int | None = None
        self.ending: str | None = None
        self.by_end = False
        self._collector: Handle[Any] | None = None

    def _h(self) -> Handle[Any]:
        if self._collector is None:
            self._collector = Handle(AgentId(uid=uuid.UUID(self.collector_uid)),
                                     exchange=self.agent_exchange_client, request_serializer=JSON)
        return self._collector

    async def push(self, kind: str, *, timeout: float = 10.0, **kw: Any) -> bool:
        self.seq += 1
        ev = {**self.ident, "agent": str(self.agent_id.uid), "kind": kind, "seq": self.seq, "t_sent": time.time(), **kw}
        try:
            await asyncio.wait_for(self._h().action("event", ev), timeout)
            return True
        except Exception as exc:  # noqa: BLE001 — a lost event is logged; the ledger stays the record
            log.warning("push %s failed: %r", kind, exc)
            return False

    # ---- lifecycle ---------------------------------------------------------------------------------------------
    @loop
    async def announce_and_beat(self, shutdown: asyncio.Event) -> None:
        self.timing["t_running"] = time.time()
        await self.push("started", **self.timing)
        while not shutdown.is_set():
            if self.hb_s <= 0:
                await shutdown.wait()
                return
            try:
                await asyncio.wait_for(shutdown.wait(), timeout=self.hb_s)
                return
            except asyncio.TimeoutError:  # noqa: UP041 — the PBS nodes run Python 3.10
                await self.push("heartbeat")

    @loop
    async def watch_payload(self, shutdown: asyncio.Event) -> None:
        """job.sh writes exit_code[.task] beside itself when the payload ends: report it, then end the steward."""
        path = os.path.join(self.jobdir, "exit_code" + (f".{self.ident['task']}" if self.ident["task"] else ""))
        while not shutdown.is_set():
            if os.path.exists(path):
                try:
                    with open(path) as fh:
                        self.rc = int(fh.read().strip() or "-1")
                except (OSError, ValueError):
                    self.rc = -1
                await self.push("exit", rc=self.rc)
                self.agent_shutdown()
                return
            try:
                await asyncio.wait_for(shutdown.wait(), timeout=0.5)
            except asyncio.TimeoutError:  # noqa: UP041 — the PBS nodes run Python 3.10
                pass

    async def on_term(self, why: str, t_sig: float) -> None:
        if self.ending:
            return
        end = self.ident.get("end_time")
        if why == "PARENT_EXIT":
            self.ending = "job-script-exited"
        else:
            self.ending = "end()" if self.by_end else ("walltime" if end and t_sig >= end - 5 else "signal")
        await self.push("ending", reason=self.ending, signal=why, t_signal=t_sig, timeout=15)
        self.agent_shutdown()

    # ---- actions (JSON arguments only) ---------------------------------------------------------------------------
    @action
    async def status(self) -> dict[str, Any]:
        now = time.time()
        end = self.ident.get("end_time")
        return {**self.ident, "agent": str(self.agent_id.uid), "now": now, "uptime_s": now - self.timing["t_proc"],
                "remaining_s": (end - now) if end else None, "rc": self.rc, "ending": self.ending, "seq": self.seq}

    @action
    async def checkpoint(self, sig: str = "USR1") -> dict[str, Any]:
        name = str(sig).upper().removeprefix("SIG")
        if name not in CHECKPOINT_SIGNALS:
            return {"refused": f"signal {sig!r} is not one of {sorted(CHECKPOINT_SIGNALS)}"}
        targets = siblings()
        for pid in targets:
            try:
                os.kill(pid, getattr(signal, "SIG" + name))
            except OSError as exc:
                log.warning("checkpoint: %s to %d: %s", name, pid, exc)
        return {"signal": name, "signalled": targets, "t": time.time()}

    @action
    async def end(self) -> dict[str, Any]:
        """scancel/qdel of this steward's OWN job (or array task) only, after the answer is sent."""
        cid = self.ident["cancel_id"]
        if not cid:
            return {"refused": "no job id"}
        cmd = ["scancel", cid] if self.ident["scheduler"] == "slurm" else ["qdel", self.ident["job"]]
        self.by_end = True

        def fire() -> None:
            log.info("end(): %s", " ".join(cmd))   # its output goes to the steward's log (Tier 2: qdel from a node)
            subprocess.Popen(cmd, stdin=subprocess.DEVNULL)

        asyncio.get_running_loop().call_later(0.2, fire)
        return {"cancelling": cid, "command": cmd[0], "t": time.time()}


Steward.__module__ = "hpcb_steward"   # discovery names it hpcb_steward.Steward, not __main__.Steward


async def credential_watch(stop: asyncio.Event) -> None:
    """A7: a rewritten credential file reaches the next session the transport opens (it reopens on a 403)."""
    last = None
    while not stop.is_set():
        try:
            m = os.stat(CRED).st_mtime
        except FileNotFoundError:
            m = None
        if m != last:
            last = m
            tok = read_credential()
            if tok:
                HEADERS["Authorization"] = f"Bearer {tok}"
                log.info("credential (re)read")
        try:
            await asyncio.wait_for(stop.wait(), timeout=2)
        except asyncio.TimeoutError:  # noqa: UP041 — the PBS nodes run Python 3.10
            pass


async def amain(args: argparse.Namespace) -> int:
    with open(CONF) as fh:
        conf = json.load(fh)
    tok = read_credential()
    if tok:
        HEADERS["Authorization"] = f"Bearer {tok}"
    factory = HttpExchangeFactory(conf["exchange"], additional_headers=HEADERS, retries=3,
                                  config=ExchangeClientConfig(heartbeat_interval=float(conf.get("exchange_hb_s", 30))))
    t0 = float(os.environ.get("HPCB_T0") or 0) or None
    n = max(1, args.count)
    idents = [identity(conf["facility"], args.ledger_id, i if n > 1 else None, args.tag) for i in range(n)]
    uc = await factory.create_user_client(start_listener=False)
    try:
        regs = []
        for ident in idents:   # one registration each: what n separate steward processes would send
            regs.append(await uc.register_agent(Steward, name=f"steward-{conf['facility']}-{ident['rid']}"))
    finally:
        await uc.close()
    t_reg = time.time()
    # job.sh waits for the exit report only from a steward that registered: an exchange that is down costs nothing
    up = os.path.join(args.dir, "steward.up" + (f".{idents[0]['task']}" if idents[0]["task"] else ""))
    with open(up, "w") as fh:
        fh.write(f"{t_reg}\n")
    cfg = RuntimeConfig(allowed_deserializers={JSON}, default_serializer=JSON)
    runtimes, agents = [], []
    for ident, reg in zip(idents, regs, strict=True):
        timing = {"t0": t0, "t_proc": T_PROC, "t_imported": T_IMPORTED, "t_registered": t_reg}
        agent = Steward(ident, args.collector or conf.get("collector", ""), float(conf.get("hb_s", 10)), args.dir,
                        timing)
        agents.append(agent)
        runtimes.append(Runtime(agent, exchange_factory=factory, registration=reg, config=cfg))

    loop_ = asyncio.get_running_loop()
    stop = asyncio.Event()
    pending: set[asyncio.Future[None]] = set()   # the ending pushes in flight (kept referenced)

    def on_signal(name: str) -> None:
        t = time.time()
        for a in agents:
            try:
                pending.add(asyncio.ensure_future(a.on_term(name, t)))
            except Exception:  # noqa: BLE001 — an agent not started yet has no context
                pass

    async def run(rt: Runtime[Any]) -> None:
        try:
            await rt.run_until_complete()
        except Exception as exc:  # noqa: BLE001
            log.error("runtime ended with %r", exc)

    tasks = [asyncio.ensure_future(run(rt)) for rt in runtimes]
    watcher = asyncio.ensure_future(credential_watch(stop))
    # the agents are up once each has started its loops; SIGTERM from here on reaches on_term
    for a, t in zip(agents, tasks, strict=True):
        while not t.done():
            try:
                _ = a.agent_context
                break
            except Exception:  # noqa: BLE001
                await asyncio.sleep(0.05)
    loop_.add_signal_handler(signal.SIGTERM, on_signal, "SIGTERM")

    def on_parent_exit() -> None:   # the job script is gone: report once, then go whatever happens
        loop_.call_later(20, os._exit, 0)
        on_signal("PARENT_EXIT")

    loop_.add_signal_handler(signal.SIGUSR2, on_parent_exit)
    if _EARLY:
        on_signal(next(iter(_EARLY)))
    await asyncio.gather(*tasks)
    stop.set()
    await watcher
    return 0


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--ledger-id", default="")
    ap.add_argument("--dir", default=os.getcwd())
    ap.add_argument("--count", type=int, default=1)
    ap.add_argument("--tag", default="")   # A5: which of P processes in one job
    ap.add_argument("--collector", default="")   # Tier 2: the collector's id per block, else steward.json's
    args = ap.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    logging.getLogger("academy").setLevel(logging.WARNING)
    # academy 1.0.0 logs a CancelledError traceback at ERROR whenever a client closes with a request in flight (its
    # heartbeat POST): noise. A failure that matters surfaces through push()'s own warning.
    logging.getLogger("academy.exchange.cloud.client").setLevel(logging.CRITICAL)
    return asyncio.run(amain(args))


if __name__ == "__main__":
    raise SystemExit(main())
