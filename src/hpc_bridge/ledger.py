"""The durable batch ledger (batch phase 1; vault `Planned/Batch and swarm execution.md` §4).

SQLite at `<state_dir>/ledger.sqlite3`: mode 0600, WAL, a busy timeout. This store holds what a batch needs to survive
the server: its rows and command (a replay record must), each task's attempt, Globus task id and settlement, the lease
that makes one process the batch's only admitter and collector, and the configs a stop or a reap retired.

- **Local filesystems only.** WAL does not work on a network filesystem, and the state dir is on NFS / Lustre / GPFS
  on login nodes and beside an orchestrator: `open` refuses one by its type (`fs_type`), naming HPC_BRIDGE_STATE_DIR.
- **One admission point.** `reserve` checks the lease holder, the retired configs and the window in ONE
  `BEGIN IMMEDIATE` transaction, and moves the rows it takes to `in_flight` with their next attempt. The window is the
  block's, shared by every batch on it (fewest rows out first while another batch waits).
- **One owner per batch.** A lease row (host, pid, the process's start time, heartbeat). A takeover needs a holder that
  is gone: its pid dead, or alive but started at another time (the pid was handed on). Under this server's own host name
  (`this_host`) that is proof, and it is taken over at once; under any other name its heartbeat must be stale as well.
  An orphaned server keeps its pid and its start time (`harness:server_orphaned`), so it is never taken over. The ledger
  is on a local disk, so its holders are this machine's processes, but another name can still be one of them (macOS
  renames itself on a new network) or one whose pid says nothing here (a container's).
"""
from __future__ import annotations

import contextlib
import json
import math
import os
import secrets
import socket
import sqlite3
import subprocess
import sys
import time
from collections.abc import Callable, Collection, Iterable, Iterator, Mapping
from dataclasses import dataclass, field, replace
from decimal import Decimal
from pathlib import Path
from typing import Any

import psutil

from .sched_adapter import scheduler_named
from .state import _state_dir

SCHEMA_VERSION = 1
# the longest a swarm may run (hpc_bridge.swarm): inside the 48 h life of the exchange token minted at its submit (A7;
# no rotation — stage B round 1). Aurora `capacity` takes 168 h; a swarm takes 47 at most, for now.
SWARM_MAX_HOURS = 47.0
# A lease whose heartbeat is this old is stale: the wait before a holder whose pid proves nothing here is taken over
# (`Ledger._free`). Tests set Ledger.lease_stale_s.
LEASE_STALE_S = 30.0
SWARM_STALE_S = 180.0   # a swarm's heartbeat, written once a minute (`swarm_nodes.STALE_S`)
# How long another process's start, once read, is answered from memory (`proc_start`): every server looks at every live
# holder on each tick, on its event loop, and on macOS each reading is a `ps` (6 ms, 40-400 ms on a loaded machine).
START_KEPT_S = 2.0
BUSY_TIMEOUT_MS = 10_000
# How long a batch's last refused ask for a slot (`batch.want_at`) makes it a contender for the block's shared window:
# past the 10 s of an idle batch loop's pass, so a waiting batch stays one; a batch that stopped asking (paused, its
# walltime gate shut, its server gone) holds nothing back for longer than this.
WANT_FRESH_S = 30.0
# How long past its admission a row a gone server left in flight can still hold a worker of the block: task_walltime_s
# plus this — `work_queue.HOLD_MARGIN_S`, derived from the wrapper's own arithmetic plus a delivery allowance (the queue
# passes it; a test ties the two).
HOLD_MARGIN_S = 75.0

# Network and shared filesystems SQLite's WAL cannot run on (its shared-memory index needs one host's mmap and POSIX
# locks), as psutil's mount table names them (Linux's /proc/mounts types, macOS's statfs types). Any fuse filesystem
# counts (sshfs, s3fs, gcsfuse…).
NETWORK_FS = frozenset({"nfs", "nfs4", "lustre", "gpfs", "cifs", "smb", "smb2", "smb3", "smbfs", "afpfs", "webdav",
                        "ceph", "glusterfs", "beegfs", "panfs", "9p", "osxfuse", "macfuse", "afs", "ocfs2", "gfs2"})

# A task's states. `in_flight`, `submit_unknown` and `presumed_lost` hold a window slot.
HOLDING = ("in_flight", "submit_unknown", "presumed_lost")
TERMINAL = ("done", "failed", "lost", "cancelled")
STATES = ("backlog", *HOLDING, *TERMINAL)


class LedgerError(RuntimeError):
    """The ledger cannot be used here."""


class NoLedgerHere(LedgerError):
    """No ledger can be kept in the state dir — it is on a network filesystem, or cannot be written — and none is there:
    nothing was ever recorded in it. (One that is there and will not open is a LedgerError: what it holds is not
    known.)"""


class NetworkFilesystemError(NoLedgerHere):
    """The state dir is on a network filesystem."""


class LedgerBusy(LedgerError):
    """A transaction gave up waiting for the ledger's write lock (SQLite's "database is locked": another hpc-bridge
    process's write — a server's, the CLI's, the dashboard's — held it past BUSY_TIMEOUT_MS). Nothing of the
    transaction was written; the same call made again works once that write is done. A `LedgerError`, so the callers'
    handlers know it (RV4 F3: a bare sqlite3.OperationalError had escaped them all)."""


class NotLeaseHolder(LedgerError):
    """This process does not hold the batch's lease: it may read the batch, never admit or collect for it."""


class RetiredConfig(LedgerError):
    """The config this admission would submit with was retired (a stop or a reap released its block)."""


class UnknownBatch(LedgerError):
    """No batch of that id in the ledger."""


class CampaignNotOpen(LedgerError):
    """The campaign admits nothing now (paused, aborting, closed, or another session's): the state is the text."""


class SwarmNotOpen(LedgerError):
    """A swarm that cannot be opened: unknown, or closed."""


class SwarmTermsChanged(LedgerError):
    """A confirmation for terms the swarm no longer has, or for a swarm no longer waiting for one."""


class EnvelopeError(LedgerError):
    """An envelope cannot admit this job (the reason is the text)."""


class EnvelopeExhausted(EnvelopeError):
    """spent + committed + this job's worst case would pass the cap. `held`: what the envelope holds now; `need`: the
    job's worst case; `cap`."""

    def __init__(self, msg: str, *, held: float = 0.0, need: float = 0.0, cap: float = 0.0) -> None:
        super().__init__(msg)
        self.held, self.need, self.cap = held, need, cap


class EnvelopeNotOwned(EnvelopeError):
    """Another session approved the envelope: this one asks again before admitting anything (rule 3)."""


class EnvelopeClosed(EnvelopeError):
    """The envelope admits nothing (drained, stopped, closed, or past its deadline)."""


class EnvelopeLimit(EnvelopeError):
    """The job passes one of the envelope's other dimensions (max_jobs, max_nodes_per_block, accounts, partitions)."""


class SwarmFull(EnvelopeLimit):
    """A swarm's signed terms have no room for the job: `reason`, which of them (max_nodes, max_jobs)."""

    def __init__(self, reason: str, msg: str) -> None:
        super().__init__(msg)
        self.reason = reason


class EnvelopeCeiling(EnvelopeError):
    """HPC_BRIDGE_ENVELOPE_MAX: the sum of the open envelopes' caps on a facility and account would pass the ceiling.
    `open_caps`: what is open already on the account it binds; `ceiling`; `account`; `clash`: why the caps cannot be
    added at all (`unit_clash`: they count different units), else None."""

    def __init__(self, msg: str, *, open_caps: float, ceiling: float, account: str | None,
                 clash: str | None = None) -> None:
        super().__init__(msg)
        self.open_caps, self.ceiling, self.account, self.clash = open_caps, ceiling, account, clash


def envelope_accounts(e: dict[str, Any]) -> list[str]:
    """Every account an envelope admits: its `accounts`, else its own account ("" for none)."""
    got = list(json.loads(e.get("accounts") or "[]"))
    return got or [e.get("account") or ""]


def _exact(x: float) -> str:
    """The operator's figure as written: the shortest form that reads back as it (`repr`), never in exponent notation
    (`:g` had written 1234567 as 1.23457e+06: review round 1 of #405)."""
    d = Decimal(repr(float(x)))
    return str(int(d)) if d == d.to_integral_value() else format(d.normalize(), "f")


def unit_clash(envs: Iterable[dict[str, Any]], *, accounts: Iterable[str], unit: str, ceiling_unit: str | None,
               except_id: str | None = None, ceiling: float | None = None,
               name: str = "the operator's ceiling") -> str | None:
    """Why a cap in `unit` cannot be added to the ceiling's sum, or None: the ceiling counts another unit, or an
    envelope still open (of `envs`) on one of `accounts` does. Caps in different units are never added: an Aurora or
    Polaris envelope counts node-hours (a PBS queue with no charge weights), a ceiling set as a bare number and an
    envelope opened before that change count billing units. The unit is never guessed: the refusal says what to set
    the ceiling to (`ceiling`: its figure; `name`: its variable) for it to count this envelope's unit (S1 of the Aurora
    scale scenarios, 2026-12-18)."""
    if ceiling_unit is not None and unit != ceiling_unit:
        figure = _exact(ceiling) if ceiling is not None and math.isfinite(ceiling) else "N"
        bare = " (a bare number counts billing units)" if ceiling_unit == "billing units" else ""
        return (f"this envelope counts {unit}, and {name} counts {ceiling_unit}{bare}: caps in "
                "different units are never added, and hpc-bridge never guesses which unit was meant. If the ceiling "
                f"is meant in {unit}, the operator sets it to \"{figure} {unit}\" where "
                "hpc-bridge's server gets its environment, then restarts the server")
    accts = list(accounts)
    for e in envs:
        other = str(e.get("unit") or unit)
        if e["id"] != except_id and other != unit and any(a in envelope_accounts(e) for a in accts):
            return (f"envelope {e['id']}, still open on this facility and account, counts {other} and this one {unit}, "
                    "and caps in different units are never added: close that envelope first")
    return None


def close_step(e: Mapping[str, Any]) -> str:
    """The call that closes envelope `e`, and what becomes of what it holds. `cancel` refuses a compute block's budget:
    the stop that releases its block closes it."""
    return ("stop_endpoint, which releases the compute block it counts" if e.get("opened_for") == "block" else
            f"cancel('{e['id']}', 'drain'): what it holds runs on")


def _cap_not_finite(e: Mapping[str, Any]) -> str:
    """Why an envelope whose stored cap is not a finite number admits nothing and is not taken over at it: on main a
    yes raising an open envelope's cap to inf stored it, and it then admitted every job (review round 1 of 2816d9c)."""
    return (f"envelope {e['id']}'s cap is not a finite number (an earlier version could store one), so it admits "
            f"nothing: close it — {close_step(e)} — and approve a new envelope")


def _ceiling_check(c: sqlite3.Connection, *, facility: str | None, accounts: Iterable[str], cap: float, unit: str,
                   ceiling: float | None, ceiling_unit: str | None = None, except_id: str | None = None) -> None:
    """Inside the caller's transaction: the new cap plus what every other envelope not yet closed on the facility that
    admits one of `accounts` counts (`ceiling_share`) stays within the ceiling (review B7: every account an envelope
    admits counts) — and every one of them counts the same unit (`unit_clash`). A cap that is not a finite number is
    never written, ceiling or not (ValueError): NaN compares False with anything, so it passed this sum, and SQLite
    refused it only as a NULL in a NOT NULL column; inf passed and was written (main's cap-raise yes)."""
    if not math.isfinite(float(cap)):
        raise ValueError(f"an envelope's cap must be a finite number, not {cap!r}: nothing was opened or changed")
    if ceiling is None:
        return
    rows = [dict(r) for r in c.execute("select * from envelope where facility is ? and state in "
                                       "('open','exhausted','draining')", (facility,))]
    accounts = list(accounts)
    if (clash := unit_clash(rows, accounts=accounts, unit=unit, ceiling_unit=ceiling_unit,
                            except_id=except_id, ceiling=float(ceiling))) is not None:
        named = f" {ceiling_unit}" if ceiling_unit else ""
        raise EnvelopeCeiling(f"the ceiling of {ceiling:g}{named}: {clash}", open_caps=0.0, ceiling=float(ceiling),
                              account=None, clash=clash)
    for acct in accounts:
        open_caps = sum(ceiling_share(c, e) for e in rows if e["id"] != except_id and acct in envelope_accounts(e))
        if not open_caps + float(cap) <= float(ceiling) + 1e-9:   # fails closed: a sum that does not compare is over
            raise EnvelopeCeiling(f"{open_caps:g} is open on account {acct or '(none)'} of a ceiling of {ceiling:g}",
                                  open_caps=open_caps, ceiling=float(ceiling), account=acct or None)


def _raise_cap(c: sqlite3.Connection, e: dict[str, Any], held: float, worst: float, *, ceiling: float | None,
               ceiling_unit: str | None) -> float:
    """Inside the caller's transaction: envelope `e`'s cap raised by a compute block's worst case — the user's D2, what
    its question said it adds — or, where only that much more is left under the ceiling, to what the envelope holds
    plus the block, the least that admits it. What a block already let go of holds beyond what it was charged (the
    accounting has yet to say) counts against the ceiling, but raises nothing: once it is read, that room would be no
    yes's. Returns the new cap, which the envelope may hold more than until then; EnvelopeCeiling when neither fits."""
    unread = sum(job_hold(dict(r)) - float(r["charged"] or 0.0) for r in c.execute(
        "select * from job where envelope_id = ? and source = 'pool_block' and released_at is not null "
        "and state != 'refused'", (e["id"],)))

    def check(cap: float) -> float:
        _ceiling_check(c, facility=e["facility"], accounts=envelope_accounts(e), cap=max(cap, held + worst),
                       unit=str(e["unit"]), ceiling=ceiling, ceiling_unit=ceiling_unit, except_id=e["id"])
        return cap

    try:
        cap = check(max(float(e["cap"]), held - unread) + worst)
    except EnvelopeCeiling:
        cap = check(max(float(e["cap"]), held - unread + worst))
    c.execute("update envelope set cap = ? where id = ?", (cap, e["id"]))
    c.execute("insert into event (at, batch_id, kind, data) values (?,?,?,?)",
              (time.time(), e["id"], "envelope.raise", json.dumps({"cap": cap, "was": e["cap"]})))
    return cap


def _return_unspent(c: sqlite3.Connection, job_id: str) -> None:
    """Inside the caller's transaction: what a compute block's yes added to an envelope of the session's jobs or
    campaigns (`cap_added`) was for that block alone, so once it has ended, what it neither billed nor still holds goes
    back — else the next job would use it on no yes of its own (vault `Planned/One spend system.md` step 4). All of it,
    also where the envelope holds more than what is left: the cap is what was approved, and it
    admits nothing until the hold is below it again. A block budget (`opened_for`) keeps its cap: it admits blocks
    alone, each on its own yes, and counts what it holds against the ceiling."""
    r = c.execute("select job.*, envelope.cap as cap, envelope.opened_for as opened_for from job join envelope on "
                  "envelope.id = job.envelope_id where job.id = ?", (job_id,)).fetchone()
    if r is None or not r["cap_added"] or r["state"] in JOB_LIVE or r["opened_for"] == "block":
        return
    added, kept, cap = float(r["cap_added"]), job_hold(dict(r)), float(r["cap"])
    if not (math.isfinite(kept) and math.isfinite(cap)) or added <= kept:
        return
    c.execute("update job set cap_added = ? where id = ?", (kept, job_id))   # (a later reading may lower it again)
    c.execute("update envelope set cap = ? where id = ?", (cap - (added - kept), r["envelope_id"]))


def _refuse(c: sqlite3.Connection, r: Mapping[str, Any], reason: str) -> None:
    """Inside the caller's transaction: row `r` holds nothing any more, and what its yes added to the cap goes with it.
    A block budget (`opened_for`) left with nothing in it is closed."""
    c.execute("update job set state = 'refused', reason = ?, cap_added = null where id = ?", (reason, r["id"]))
    _count_blocks(c, r["id"])
    e = c.execute("select * from envelope where id = ?", (r["envelope_id"],)).fetchone()
    if e is None:
        return
    if r["cap_added"]:
        c.execute("update envelope set cap = ? where id = ?", (float(e["cap"]) - float(r["cap_added"]), e["id"]))
    others = c.execute("select 1 from job where envelope_id = ? and state != 'refused'", (e["id"],)).fetchone()
    if e["opened_for"] == "block" and others is None:
        c.execute("update envelope set state = 'closed', closed_at = ?, close_reason = ? where id = ?",
                  (time.time(), reason, e["id"]))


def _count_blocks(c: sqlite3.Connection, job_id: str) -> None:
    """Inside the caller's transaction, after job row `job_id` changed: where that row is a campaign pool's block, its
    campaign's reservation is told what the blocks hold now (`blocks_held`), so the two together always hold the larger
    of the campaign's worst case and what its blocks do (`job_hold`). Every write that can change a row's hold calls
    it; for any other row it does nothing."""
    r = c.execute("select campaign_job from job where id = ?", (job_id,)).fetchone()
    if r is None or r["campaign_job"] is None:
        return
    blocks = c.execute("select * from job where campaign_job = ?", (r["campaign_job"],))
    c.execute("update job set blocks_held = ? where id = ?",
              (sum(job_hold(dict(j)) for j in blocks), r["campaign_job"]))


def _whole_cap(c: sqlite3.Connection, envelope_id: str) -> None:
    """Inside the caller's transaction: the user named this envelope's cap itself, so what its blocks' yeses had added
    (`cap_added`) is part of that figure, and no block's end takes it back out."""
    c.execute("update job set cap_added = null where envelope_id = ?", (envelope_id,))


def ceiling_share(c: sqlite3.Connection, e: dict[str, Any]) -> float:
    """What an envelope not yet closed counts against HPC_BRIDGE_ENVELOPE_MAX: its cap — or what it holds, when more (a
    hand submit's jobs are reserved past the cap, and one with no time limit bills on past a drain's deadline). A
    `draining` one counts what it holds alone: it admits nothing more and never reopens, so what is left of its cap is
    never spent (G2, the user's decision of 2026-12-22); and so does one past its deadline that no tick has drained yet,
    for the same reason. So does a compute block's budget (`opened_for`): the room left in it is no one's to spend
    without another yes, and `reserve_job` checks the ceiling at every one. A stored cap that is not a finite number
    fails closed in any state (inf). What it holds is read from its jobs on `c` (`envelope_hold`), never the spent /
    committed columns only a tick writes: a hand submit's adoption reserves after its tick (review 2026-12, round 1)."""
    cap = float(e["cap"])
    if not math.isfinite(cap):
        return math.inf
    held = envelope_hold(c, e["id"])[0]
    admits = e["state"] != "draining" and float(e["deadline"]) > time.time()
    return max(cap, held) if admits and e["opened_for"] != "block" else held


def envelope_hold(c: sqlite3.Connection, envelope_id: str) -> tuple[float, int]:
    """(what the envelope holds now — every job's `job_hold` plus the unledgered jobs the meter counted —, the array
    tasks admitted, a campaign counted once and its blocks not again), read on connection `c` (inside a transaction,
    where the caller has one). A hold that is not a finite number (an infinity either way, or the NaN two of them make)
    fails closed: the envelope holds everything, so nothing more fits — never a -inf or NaN that compares as room."""
    e = c.execute("select unledgered_hold from envelope where id = ?", (envelope_id,)).fetchone()
    held = float((e[0] if e else 0.0) or 0.0)
    tasks = 0
    for r in c.execute("select * from job where envelope_id = ?", (envelope_id,)):
        j = dict(r)
        held += job_hold(j)
        if j.get("state") != "refused" and j.get("source") != "campaign_block":
            tasks += int(j.get("tasks") or 1)
    return (held if math.isfinite(held) else math.inf), tasks


def job_hold(j: dict[str, Any]) -> float:
    """What one job holds against its envelope: nothing once refused; its worst case until the meter has read it; then
    what it charged plus what it can still bill. A campaign's reservation holds what its pool's blocks do not hold on
    rows of their own (`blocks_held`), so a campaign holds the larger of its worst case and what they do."""
    if j.get("state") == "refused":
        return 0.0
    if (j.get("meter_source") or "none") == "none":
        worst = float(j.get("worst_case") or 0.0)
        return worst if j.get("source") != "campaign" else max(0.0, worst - float(j.get("blocks_held") or 0.0))
    return float(j.get("charged") or 0.0) + float(j.get("committed") or 0.0)


_PROC = Path("/proc")
_FIRST_PIDNS = "pid:[4026531836]"   # the machine's own pid namespace: the same number on every Linux kernel


def this_host() -> str:
    """The host name a holder's pid is recorded under: this machine's, and in a container its pid namespace as well. A
    pid proves who is gone only inside its own namespace: a container on the host's network can share the state
    directory and the host name with this process, and each reads the other's pid as dead, or as its own. Under
    different names neither is taken over on its pid alone (`Ledger._free`). The namespace is one more label of the
    name, so what hides a host's name by its first label (`issue_report`) still does."""
    name = socket.gethostname()
    try:
        ns = os.readlink(_PROC / "self" / "ns" / "pid")
    except OSError:   # not Linux: no namespaces
        return name
    return name if ns == _FIRST_PIDNS else f"{name}.pidns-{ns.strip('pid:[]')}"


# What `proc_start` keeps: this process's own start, with its pid (a forked child reads its own), and other processes',
# by pid, with when each was read.
_own_start: tuple[int, str] | None = None
_starts: dict[int, tuple[float, str]] = {}


def proc_start(pid: int) -> str | None:
    """When process `pid` started (`_read_start`): this process's own read once, another's at most once in
    `START_KEPT_S`. A pid handed on within that time still answers with the process before it, so a kept start only ever
    says that a holder is still the same process: `Ledger.holder_alive` reads again before it calls one gone, and
    forgets a pid it finds dead."""
    global _own_start
    if pid == os.getpid():
        if _own_start is None or _own_start[0] != pid:
            if (started := _read_start(pid)) is None:
                return None
            _own_start = (pid, started)
        return _own_start[1]
    now = time.monotonic()
    kept = _starts.get(pid)
    if kept is not None and now - kept[0] < START_KEPT_S:
        return kept[1]
    started = _read_start(pid)
    if started is None:
        _starts.pop(pid, None)
    else:
        _starts[pid] = (now, started)
    return started


def _read_start(pid: int) -> str | None:
    """When process `pid` started, as the kernel recorded it, or None when it cannot be told (no such process, or not
    ours to read). Two processes that share a pid over time differ here (`_started_otherwise`). Never a reading that a
    step of the wall clock (NTP, a VM resynced after its host slept, `date -s`) moves — psutil's create_time is one on
    Linux (the boot time it adds is re-read on every call) and on macOS (it adds how far kern.boottime moved since it
    was imported): there a live server read as gone (code review 2026-12, rounds 2 and 3).
    - Linux: /proc/<pid>/stat's starttime, in clock ticks since boot, as `linux:<ticks>` (read as bytes: the kernel
      keeps 15 bytes of the process's name, which can end in half a character).
    - Windows: psutil's create_time — GetProcessTimes' creation time, which psutil does not adjust — in whole seconds,
      as `start:<seconds>`.
    - Elsewhere (macOS): `ps -o lstart=` in the C locale and UTC, so every reader renders the same start alike
      (`psutc:<date>`)."""
    try:
        stat = (_PROC / str(int(pid)) / "stat").read_bytes()
        return "linux:" + stat.rsplit(b")", 1)[1].split()[19].decode()
    except (OSError, IndexError, ValueError):
        pass
    if sys.platform == "win32":
        try:
            return f"start:{round(psutil.Process(int(pid)).create_time())}"
        except (psutil.Error, OSError, ValueError, OverflowError):
            return None
    try:
        env = {**os.environ, "LC_ALL": "C", "LANG": "C", "TZ": "UTC0"}
        out = subprocess.run(["ps", "-o", "lstart=", "-p", str(int(pid))], capture_output=True, text=True, timeout=5,
                             stdin=subprocess.DEVNULL, env=env).stdout.strip()
    except (OSError, subprocess.SubprocessError, ValueError):
        return None
    return ("psutc:" + " ".join(out.split())) if out else None


def _started_otherwise(now: str, recorded: str) -> bool:
    """Whether a pid's start read now is another process's than the one recorded: both in one form, and different. A
    start recorded in another form (an earlier build's local-time `ps:` string) is no evidence: a live pid's lease is
    never taken on it."""
    return now.split(":", 1)[0] == recorded.split(":", 1)[0] and now != recorded


@dataclass(frozen=True)
class Owner:
    host: str
    pid: int
    started: str | None = field(default=None, compare=False)   # the process's start time (`proc_start`)

    @classmethod
    def here(cls) -> Owner:
        return cls(this_host(), os.getpid(), proc_start(os.getpid()))

    def same_as(self, host: str, pid: int, started: str | None) -> bool:
        """Whether the holder on record (`host`, `pid`, `started`) is this process: the same host and pid, and its
        start, when on record, this process's. A pid the OS handed on to another process (a restarted container replays
        its pids under the same hostname) is another owner: it takes a lease or a swarm over as any new server does,
        never refreshes the dead one's (review round 2; RV4 F1: the refresh had kept the dead process's start, so a
        third server read the live holder as gone and took its lease). `started` stays out of `==`."""
        return (host, pid) == (self.host, self.pid) and started in (None, self.started)

    def __str__(self) -> str:
        return f"pid {self.pid} on {self.host}"


def _held(row: sqlite3.Row | Mapping[str, Any]) -> Owner:
    """The holder that a batch's or a swarm's row names (pid 0: none on record)."""
    return Owner(str(row["owner_host"] or ""), int(row["owner_pid"] or 0), row["owner_start"])


@dataclass(frozen=True)
class Lease:
    ok: bool
    holder: Owner
    heartbeat: float


@dataclass(frozen=True)
class TaskRow:
    batch_id: str
    index: int
    row: Any
    attempt: int
    state: str
    task_id: str | None = None


class Reserved(list[TaskRow]):
    """`reserve`'s answer: the rows it moved to in_flight, and — when the block's other rows refused it slots its own
    window had room for — those batches, {batch id: rows holding the block} (named to the user, never silently held).
    `last_try`: the row (batch id, index) on its last try beside which nothing goes out. `by_itself`: the batch's next
    row is on its last try, and waits until no other is in flight on the block; `holders` are then those with one."""

    def __init__(self, rows: Iterable[TaskRow] = (), *, holders: dict[str, int] | None = None,
                 last_try: tuple[str, int] | None = None, by_itself: bool = False) -> None:
        super().__init__(rows)
        self.holders: dict[str, int] = dict(holders or {})
        self.last_try = last_try
        self.by_itself = by_itself


def window_for(workers: int | None) -> int:
    """A block's window: its workers less one kept for interactive work; 1 when the count is unknown or 1."""
    return max(1, (workers or 1) - 1)


def _waiting(peer: Any, at: float) -> bool:
    """Whether a peer batch on the block waits for a slot (`reserve`'s fairness): it has a backlog, and the block's rows
    refused it within WANT_FRESH_S."""
    return bool(peer["backlogged"] and peer["want_at"] is not None and float(peer["want_at"]) >= at - WANT_FRESH_S)


def _need(b: Any) -> tuple[int, int, int]:
    """A batch's row: (CPUs, memory MB — 0 when not set —, GPUs)."""
    return int(b["cores"] or 1), int(b["memory_mb"] or 0), int(b["gpus"] or 0)


def _fits(need: tuple[int, int, int], free: tuple[int, int | None, int, int]) -> int:
    """How many rows of `need` fit in `free` (CPUs, memory MB or None — not measured —, GPUs, rows)."""
    k, mem, g = need
    c_free, m_free, g_free, r_free = free
    if r_free <= 0 or c_free < k:
        return 0
    n = min(c_free // max(1, k), r_free)
    if mem and m_free is not None:
        n = min(n, m_free // mem)
    if g:
        n = min(n, g_free // g)
    return max(0, n)


def fs_type_of(path: str, mounts: Iterable[tuple[str, str]]) -> str | None:
    """The filesystem type of `path` from (mount point, type) pairs: the mount point that is the longest prefix of the
    path."""
    best, kind = "", None
    p = os.path.normpath(path)
    for mnt, typ in mounts:
        m = os.path.normpath(mnt)
        if (p == m or p.startswith(m.rstrip(os.sep) + os.sep)) and len(m) >= len(best):
            best, kind = m, typ
    return kind


def fs_type(path: Path | str) -> str | None:
    """The type of the filesystem `path` lives on, from psutil's table of every mount (no subprocess), or None when it
    cannot be told. A seam: tests set it."""
    try:
        mounts = [(m.mountpoint, m.fstype) for m in psutil.disk_partitions(all=True)]
    except (psutil.Error, OSError):
        return None
    return fs_type_of(os.path.realpath(str(path)), mounts)


def _network(kind: str | None) -> bool:
    k = (kind or "").lower()
    return k in NETWORK_FS or k.startswith(("fuse", "nfs"))


def _pid_alive(pid: int) -> bool:
    """Whether a process `pid` exists (psutil: on Windows too, where `os.kill(pid, 0)` sends a console event)."""
    return psutil.pid_exists(pid)


_SCHEMA = """
create table if not exists meta (key text primary key, value text);
create table if not exists batch (
  id text primary key,
  created_at real not null,
  facility text,
  endpoint_id text,
  session_id text,
  shape text default 'compute',
  uec_hash text,
  command text not null,
  script_hash text,
  task_walltime_s real not null,
  results_dir text,
  idempotent integer default 0,
  chunk integer default 1,
  capacity integer default 1,
  state text not null,
  pause_reason text,
  task_group_id text,
  blocks_seen text default '[]',
  owner_host text,
  owner_pid integer,
  owner_start text,
  heartbeat real,
  cancel_requested text,
  want_at real
);
create table if not exists task (
  batch_id text not null,
  idx integer not null,
  row_json text not null,
  attempt integer default 0,
  state text not null,
  task_id text,
  admitted_at real,
  started_at real,
  settled_at real,
  rc integer,
  tail text,
  stderr_tail text,
  stdout_path text,
  stdout_bytes integer,
  truncated integer default 0,
  job_id text,
  host text,
  workers integer,
  remaining_s real,
  settled_by text,
  evidence text,
  sent_job text,
  sent_uec text,
  unknown_since real,
  unheld text,
  primary key (batch_id, idx)
);
create index if not exists task_by_tid on task (task_id);
create table if not exists block_workers (
  endpoint_id text,
  uec_hash text not null,
  block_job text not null default '',
  workers integer not null,
  at real,
  primary key (endpoint_id, uec_hash, block_job)
);
create table if not exists block_measure (
  endpoint_id text,
  uec_hash text not null,
  block_job text not null default '',
  measure text not null,
  at real,
  primary key (endpoint_id, uec_hash, block_job)
);
create table if not exists slot_token (
  endpoint_id text not null default '',
  uec_hash text not null,
  token text not null,
  at real,
  primary key (endpoint_id, uec_hash)
);
create table if not exists tgroup (
  batch_id text not null,
  group_id text not null,
  at real,
  primary key (batch_id, group_id)
);
create table if not exists retired (
  endpoint_id text not null,
  uec_hash text not null,
  why text,
  at real,
  primary key (endpoint_id, uec_hash)
);
create table if not exists itask (
  task_id text primary key,
  endpoint_id text,
  shape text,
  session_id text,
  result_key text,
  state_dir text,
  handle text,
  sent_at real
);
create table if not exists event (
  seq integer primary key autoincrement,
  at real not null,
  batch_id text,
  kind text not null,
  data text
);
create table if not exists envelope (
  id text primary key,
  created_at real not null,
  facility text,
  endpoint_id text,
  account text,
  unit text,
  cap real not null,
  max_jobs integer,
  max_nodes_per_block integer,
  accounts text default '[]',
  partitions text default '[]',
  deadline real not null,
  at_deadline text default 'drain',
  site_backstop text,
  approved_by text,
  approved_at real,
  owner_host text,
  owner_pid integer,
  owner_start text,
  state text not null,
  closed_at real,
  close_reason text,
  spent real default 0,
  committed real default 0,
  unledgered text default '[]',
  unledgered_hold real default 0,
  excluded text default '[]',
  metered_at real
);
create table if not exists job (
  id text primary key,
  envelope_id text not null,
  created_at real not null,
  source text not null,
  native_id text,
  scheduler text,
  session_id text,
  approved_by text,
  partition text,
  account text,
  nodes integer,
  cores integer,
  memory_gb real,
  gpus integer,
  walltime_s real,
  tasks integer default 1,
  array_spec text,
  throttle integer,
  depends_on text default '[]',
  rate real,
  min_charge_h real,
  worst_case real not null,
  script_path text,
  script_hash text,
  deadline real,
  state text not null,
  sched_state text,
  exit_code integer,
  reason text,
  charged real default 0,
  committed real default 0,
  meter_source text default 'none',
  array_counts text default '{}',
  metered_at real,
  ended_at real,
  cancel_requested integer default 0,
  unheld integer default 0,
  hand text
);
create index if not exists job_by_native on job (native_id);
create index if not exists job_by_approver on job (approved_by);
create index if not exists job_by_state on job (state);
create index if not exists job_by_envelope on job (envelope_id);
create table if not exists hand (
  token text primary key,
  envelope_id text not null,
  facility text,
  session text,
  mark_path text,
  shim_dir text,
  before text default '[]',
  handle text,
  created_at real not null,
  state text not null,
  note text
);
create table if not exists meter_reading (
  seq integer primary key autoincrement,
  at real not null,
  envelope_id text not null,
  source text,
  spent real,
  committed real,
  unledgered text default '[]',
  detail text
);
create table if not exists block (
  endpoint_id text not null,
  request text not null,
  facility text,
  entry text,
  mep integer default 0,
  scheduler text,
  uec_hash text,
  partition text,
  account text,
  walltime_s real,
  confirmed_at real not null,
  job text,
  up_at real,
  session text,
  owner_host text,
  owner_pid integer,
  owner_start text,
  ended_at real,
  ended_how text,
  primary key (endpoint_id, request)
);
create table if not exists campaign (
  id text primary key,
  created_at real not null,
  facility text,
  endpoint_id text,
  scheduler text,
  session text,
  envelope_id text,
  job_id text,
  token integer not null,
  uec text not null,
  uec_hash text not null,
  pool text,
  terms text,
  task_walltime_s real not null,
  walltime_s real not null,
  max_blocks integer not null,
  nodes integer default 1,
  workers_per_node integer,
  workers_seen integer,
  drain_period_s real,
  max_idletime_s real,
  deadline real not null,
  at_deadline text default 'drain',
  state text not null,
  pause_reason text,
  uep_id text,
  blocks_seen text default '[]',
  walls text default '[]',
  owner_host text,
  owner_pid integer,
  owner_start text,
  heartbeat real,
  closed_at real,
  close_reason text
);
create table if not exists swarm (
  id text primary key,
  created_at real not null,
  facility text,
  endpoint_id text,
  root_id text,
  coordinator text not null,
  identity text not null,
  terms text not null,
  digest text not null,
  state text not null,
  requested_at real not null,
  opened_at real,
  closed_at real,
  close_reason text,
  owner_host text,
  owner_pid integer,
  owner_start text
);
create table if not exists swarm_confirm (
  seq integer primary key autoincrement,
  swarm_id text not null,
  digest text not null,
  identity text not null,
  nonce text,
  iat real,
  exp real,
  id_token text,
  confirmed_at real not null
);
create table if not exists swarm_node (
  job_id text not null,
  node_idx integer not null,
  swarm_id text not null,
  slices integer not null default 1,
  state text not null,
  counterpart text,
  host text,
  lead integer,
  began real,
  timings text,
  last_seen real,
  unanswered_at real,
  said text,
  refused text,
  primary key (job_id, node_idx)
);
create table if not exists swarm_slice (
  swarm_id text not null,
  slice_id integer not null,
  job_id text not null,
  node_idx integer not null,
  slice_idx integer not null,
  state text not null,
  handle text,
  worker text,
  fence text,
  running integer default 0,
  acct_at real,
  busy_s real default 0,
  held_s real default 0,
  free_s real default 0,
  starting_s real default 0,
  lost_s real default 0,
  primary key (swarm_id, slice_id),
  unique (job_id, node_idx, slice_idx)
);
create table if not exists swarm_handle (
  handle text primary key,
  swarm_id text not null,
  idx integer not null,
  worker text not null,
  agent_id text,
  assigned_at real not null,
  released_at real,
  released_why text,
  last_call real,
  busy_s real default 0,
  held_s real default 0
);
create index if not exists swarm_handle_by_agent on swarm_handle (swarm_id, agent_id);
create table if not exists swarm_request (
  request text primary key,
  handle text not null,
  session text not null,
  command text not null,
  ticket text,
  sent_at real,
  returned integer default 0
);
create table if not exists steward_box (
  kind text not null,
  ref text not null,
  mailbox text,
  why_none text,
  exchange text,
  created_at real not null,
  read_at real,
  read_error text,
  closed_at real,
  primary key (kind, ref)
);
create table if not exists steward (
  agent text primary key,
  kind text not null,
  ref text not null,
  native text,
  host text,
  end_time real,
  started_at real,
  t_started real,
  last_seq integer not null default 0,
  last_heard real,
  state text not null,
  rc integer,
  reason text,
  ended_at real,
  t_ended real,
  t_last real
);
create index if not exists steward_by_ref on steward (kind, ref);
create table if not exists node_sample (
  agent text not null,
  seq integer not null,
  kind text not null,
  ref text not null,
  host text,
  t real,
  at real not null,
  body text not null,
  primary key (agent, seq)
);
create index if not exists node_sample_by_ref on node_sample (kind, ref, at);
create index if not exists node_sample_by_at on node_sample (at);
create table if not exists node_service (
  agent text primary key,
  kind text not null,
  ref text not null,
  seq integer not null,
  host text,
  fabric_host text,
  t real,
  at real not null,
  body text not null
);
create index if not exists node_service_by_ref on node_service (kind, ref);
"""
# The stewards' two tables (hpc_bridge.stewards; vault `Planned/Stewards.md` §5). Written only with stewards on; steward
# evidence never writes a job, block, campaign or envelope row.
# - steward_box: one per record a steward was considered for — `kind` job | block | campaign, `ref` job.id |
#   '<block.endpoint_id>/<block.request>' | campaign.id. `mailbox`: the record's on the exchange (null: no steward,
#   and `why_none` says why: unreachable | small | no_exchange_consent | token_short | installing | install_failed |
#   mailbox | not_rendered | exchange_unavailable; in older rows also `small_install`, a facility block too small to
#   build what the node program then needed (0.2.0 and before); `array`, before step 6, when an array job got none;
#   `consent` before 2026-12-17, for no_exchange_consent). `exchange`: the URL it lives on. `read_at`: our last read
#   of it that succeeded (our clock); `read_error`: why the last read failed, cleared by a success.
#   `closed_at`: it and its stewards' mailboxes terminated.
# - steward: one per steward heard. `native`: the scheduler job (an array task as Slurm's <id>_<task>, or PBS's own
#   subjob id <id>[<task>].<server>: one steward per task, so an array's tasks are told apart); `end_time` as it read
#   it; `started_at` / `ended_at`: when its `started` / its `exit` or `ending` was read (our clock); `t_started` /
#   `t_ended`: its own clock in those events, `t_last` in its newest event taken (shown, never a liveness verdict: only
#   `stewards.current` reads `t_last`, to skip a dead steward's backlog when choosing whom to send `end()`);
#   `last_seq`: the newest event taken (one at or below it is a duplicate, dropped); `last_heard`: our clock at the read
#   that took it; `state`
#   up | exited | ending (its newest `exit` or `ending`); `rc` from `exit`, `reason` from `ending`.
STEWARD_STATE = {"started": "up", "heartbeat": "up", "exit": "exited", "ending": "ending"}
# node_sample (hpc_bridge.telemetry; vault `Planned/Node telemetry.md`): one row per `sample` a steward sent, kept as it
# was read (written only with telemetry on). `agent`, `seq`: the steward and its event's seq (a copy read twice is
# dropped); `kind`, `ref`: its record (steward_box); `host`: its node as it said it; `t`: its own clock; `at`: our clock
# at the read that took it; `body`: its numbers, JSON (telemetry.clean_sample). Bounded: SAMPLES_KEPT a steward, and
# none older than telemetry.KEEP_S. A sample never moves a steward row, its evidence, or any job, block, campaign or
# envelope row.
SAMPLES_KEPT = 1440   # a steward's newest samples kept: a day at one a minute
# The whole table's bound, whatever the number of stewards (telemetry.prune): about 200 MB at the ~700 bytes a row of a
# 4-GPU node — 600 nodes' 8 hours. No VACUUM: it rewrites the whole ledger (every session's) under an exclusive lock;
# the pages a prune frees are reused by the next samples, so the file stays near its high-water mark, which this bounds.
SAMPLES_MAX = 300_000
# node_service (hpc_bridge.services): what the programs on a node listen on, as the node's own program last said it: one
# row per node program (`agent`), its whole list each time, so a newer event (`seq`) replaces the row and a copy or an
# older one changes nothing. `kind`, `ref`: the record of the mailbox it was read from, as a sample's; `host`: the
# node's name; `fabric_host`: the address other nodes reach it at, as the node resolved it; `t`: its own clock; `at`:
# our clock at the read that took it; `body`: JSON — `services` (services.clean_services), and `unread`, `node`, `lead`
# where it has them. With telemetry off a mailbox is read only when someone asks, so an old row does not say that its
# node ended: it is kept as long as its record is live and dropped with it (prune_services). It never moves a steward
# row, its evidence, or any job, block, campaign or envelope row.
SERVICES_MAX = 20_000   # the whole table's bound, whatever the number of nodes (at most ~6 kB a row: 8 services)

# A Jobs-mode job's states (batch phase 2a). Admission holds a reservation from `reserved` on; a job the scheduler can
# still bill is LIVE (a reserved row has not reached the scheduler yet but may at any moment; a held hand submit is ours
# until released or cancelled).
JOB_LIVE = ("reserved", "submit_unknown", "held", "queued", "running")
JOB_ENDED = ("done", "failed", "cancelled", "refused", "ended")   # ended: how not known (governance._end_unlisted)
ENVELOPE_ADMITTING = ("open", "exhausted")

_TASK_FIELDS = ("rc", "tail", "stderr_tail", "stdout_path", "stdout_bytes", "truncated", "job_id", "host", "workers",
                "remaining_s", "settled_by", "evidence", "started_at", "task_id", "sent_job", "sent_uec",
                "unknown_since", "unheld",
                # batch row sizing: the attempt's own use, and when a row a busy slot sent back may go again
                "peak_rss_kb", "cpu_s", "wall_s", "nproc", "cpus", "gpu_ids", "why", "threads", "oom_kills",
                "not_before", "pinned",
                # the Anvil live test: its runnable-thread looks (F1), and whether it ran srun steps (F3)
                "r_samples", "r_over", "srun",
                # batch phase 3a: the chunk a campaign's row went out in
                "chunk",
                # the tries that started and died with no exit code, and whether the next one is the last
                "lost_tries", "last_try")
# Columns a ledger written by an earlier build may lack: added on open (a new ledger too: its tables are created as
# the first build wrote them, then these are added).
_ADDED_COLUMNS = {"batch": [("owner_start", "text"), ("want_at", "real"),
                            # batch row sizing: each row's size (memory resolved at admission when defaulted), at
                            # most `concurrency` at once, pinned, the pilot's rows, what was defaulted, a proposal
                            ("cores", "integer"), ("memory_mb", "integer"), ("gpus", "integer"),
                            ("concurrency", "integer"), ("pin", "integer default 1"), ("pilot", "integer default 0"),
                            ("sized", "integer default 0"), ("sizing_defaulted", "text"), ("proposal", "text"),
                            # the user's own size while a pilot runs with the whole block (restored at its proposal)
                            ("pilot_saved", "text"),
                            # the rows' size is still the user's to give (a sizing pause; cleared by a resize), and
                            # why the user's yes is owed as well while it waits for it (a reap, a restart, a drain)
                            ("size_owed", "integer default 0"), ("needs_yes", "text"),
                            # block environments: the env every row runs in (JSON: envs.record — kind, how, key,
                            # Python, path, and what activates or rebuilds it after a restart)
                            ("env", "text"),
                            # batch phase 3a: the campaign whose pool the batch's rows run in (None: the session's
                            # block)
                            ("campaign_id", "text"),
                            # what runs the rows of a batch outside a campaign (`backends.for_batch`; None: the
                            # session's block behind Globus Compute)
                            ("backend", "text")],
                  "task": [("sent_job", "text"), ("sent_uec", "text"), ("unknown_since", "real"), ("unheld", "text"),
                           ("req_cores", "integer"), ("req_memory_mb", "integer"), ("req_gpus", "integer"),
                           ("peak_rss_kb", "integer"), ("cpu_s", "real"), ("wall_s", "real"), ("nproc", "integer"),
                           ("cpus", "text"), ("gpu_ids", "text"), ("why", "text"), ("threads", "integer"),
                           ("oom_kills", "integer"), ("not_before", "real"),
                           # whether the attempt's memory was the DEFAULT share (a kill at it asks), and whether it
                           # really ran pinned (the wrapper's own word)
                           ("req_mem_default", "integer"), ("pinned", "integer"),
                           # how many of the watcher's looks read its runnable threads, how many saw more than its
                           # cores (sizing.oversubscribed), and whether a look saw an srun of its own
                           ("r_samples", "integer"), ("r_over", "integer"), ("srun", "integer"),
                           # the server that sent the attempt (`reserve`): whose liveness a slot it holds follows —
                           # never the batch's later lease holder (the restart block review, item 6)
                           ("sent_host", "text"), ("sent_pid", "integer"), ("sent_start", "text"),
                           # batch phase 3a: the chunk (one Globus task) a campaign's row went out in; its rows share
                           # its task id
                           ("chunk", "text"),
                           # how many tries of the row started and left no exit code, and whether it has one more
                           # only (work_queue.MAX_LOST_RETRIES), which goes out by itself (`_due`)
                           ("lost_tries", "integer default 0"), ("last_try", "integer default 0")],
                  # swarm phase 2: the agents whose yes covers the envelope (JSON; none: the implicit agent's)
                  "envelope": [("max_concurrent_blocks", "integer"), ("agents", "text"),
                               # the one spend system, step 4: "block" for the budget a compute block's own yes opened
                               # (governance.block_admission, the user's D1) — its session's compute blocks', which no
                               # job, campaign or hand submit is admitted in; null: a job's or a campaign's
                               ("opened_for", "text")],
                  # batch phase 3a, review round 1: when its abort began and its last chunk was actually sent (the
                  # abort's grace counts from the later), and the most blocks a campaign's reservation holds
                  "campaign": [("abort_at", "real"), ("last_send_at", "real"),
                               # the kind of pool it was opened on (`RowBackend.name`; `backends.for_campaign` reads
                               # it), and 1 where that pool's blocks are jobs of hpc-bridge's own, which do not end
                               # with its endpoint (`PoolBackend.own_jobs`): what reads the record without the pool
                               # goes by it
                               ("backend", "text"), ("untied", "integer"),
                               # how many blocks it had when it was last resumed: those say nothing of the ones after
                               ("blocks_before", "integer")],
                  "job": [("cancel_requested", "integer default 0"), ("unheld", "integer default 0"),
                          ("hand", "text"),
                          ("env", "text"),   # block environments: the env its job.sh activates (as a batch's)
                          ("blocks", "integer"),   # batch phase 3a: a campaign's reservation, its pool's max_blocks
                          # the walltime bound (governance.ran_out_at, #368 review round 1): when any reading last saw
                          # it running, the scheduler's own time limit as last read, whether its script asked no
                          # requeue, and when squeue's listing revived a job the bound had ended (cleared by a
                          # sacct/qstat read)
                          ("live_seen_at", "real"), ("limit_s", "real"), ("no_requeue", "integer default 0"),
                          ("revived_at", "real"),
                          # when any reading last listed it, in whatever state (squeue's alone too): what an adopted
                          # job no longer listed is kept from (governance.unlisted_stale_at)
                          ("listed_at", "real"),
                          # it holds its nodes alone (whole nodes: PBS place=excl, Slurm --exclusive): every GPU there
                          # is its own (#395; the node telemetry page's GPU billing, telemetry._record)
                          ("whole_node", "integer default 0"),
                          # the GPUs each of its nodes has by its partition's registry entry, for a job that holds its
                          # nodes whole (null: not known, or a slice): a node that sampled none of them reads its GPUs
                          # unknown on the node telemetry page, never "none" (telemetry.view; Aurora's Intel GPUs)
                          ("node_gpus", "integer"),
                          # its job.sh starts a sampler on each of its nodes (#395, sched_jobs.samples_every_node): the
                          # page says its nodes not sampled yet wait for those, not that only one node is ever sampled
                          ("node_samplers", "integer default 0"),
                          # the one spend system, step 1 (meter.billed's clock, the user's D4): when its current run
                          # started on this machine's clock, by the reading that last read it running — Slurm's
                          # elapsed, PBS's stime where the read shows its times true — and the run time that reading
                          # charged (PBS's used walltime lags its stime by minutes)
                          ("run_started_at", "real"), ("run_counted_s", "real"),
                          # a compute block's reservation a stop left to the meter: when that stop released its block
                          # (governance.close_admission) — it is ended a walltime and the grace past it at the latest
                          # (governance.end_ran_out), so nothing is held for ever
                          ("released_at", "real"),
                          # the one spend system, step 4: a compute block's own clock (spend_view.write_clocks) — how
                          # many hours the session's evidence says it has been held, and while it still is, when that
                          # was (this machine's clock; null: stopped)
                          ("clock_h", "real"), ("clock_at", "real"),
                          # the endpoint a compute block was asked for on: whose stop ends it
                          ("endpoint_id", "text"),
                          # the unit its allocation counts in, and how many of them one of its envelope's units is, as
                          # the terms it was approved on said (terms.own_unit; null: the envelope's own unit)
                          ("own_unit", "text"), ("own_rate", "real"),
                          # what its yes added to the envelope's cap (the user's D2): taken back if no block came of it
                          ("cap_added", "real"),
                          # a campaign pool's block (`Ledger.reserve_block`): its campaign's reservation row — and, on
                          # that reservation, what its blocks hold together (`job_hold` counts it out of what the
                          # reservation holds; `_count_blocks` writes it)
                          ("campaign_job", "text"), ("blocks_held", "real"),
                          # …and what a later server needs to go on with the block: its mailbox on the exchange, the
                          # agent id of the lead that runs it and when that lead said it started
                          ("mailbox", "text"), ("lead_agent", "text"), ("lead_started_at", "real"),
                          # …and our last read of that mailbox for its nodes' samples (hpc_bridge.telemetry): their
                          # silence counts only after one
                          ("box_read_at", "real"),
                          # …and what became of it (counterpart_pool, "Blocks that come to nothing"): when this side
                          # first heard its node program, first offered it a chunk, and first knew that it took one;
                          # and why it came to nothing ('': it did not, though it took none; null: not known yet)
                          ("heard_at", "real"), ("offered_at", "real"), ("took_at", "real"),
                          ("came_to_nothing", "text"),
                          # a swarm's job: the slices each of its nodes is cut into, the earliest word of its start
                          # (the scheduler's, or a node's own), and where its stop is (`stop`, one of
                          # swarm_sched.STOPS; `stop_at` when it was made: a drain counts from it, and a job that ended
                          # after it reads by it; `stop_step_at` when its last step — the TERM, the qdel — went out)
                          ("slices", "integer"), ("started_at", "real"), ("stop", "text default 'none'"),
                          ("stop_at", "real"), ("stop_step_at", "real")],
                  # swarm phase 3: its first job ('submitting' while a process holds that submit; its later ones are
                  # the other rows of its envelope: `swarm_jobs`), envelope, its mailbox on the exchange (each
                  # counterpart's one "started" message), the owner's heartbeat and the coordinator's last call
                  # (stage B r3) the exchange's token the user's confirmation sign-in gave, and when it expires: kept
                  # (this 0600 file) for the swarm's life, cleared when the swarm is closed
                  "swarm_confirm": [("exchange_token", "text"), ("exchange_expires", "real")],
                  "swarm": [("job_id", "text"), ("envelope_id", "text"), ("mailbox", "text"), ("heartbeat", "real"),
                            ("coordinator_call", "real"),
                            ("submit_task", "text"),   # the qsub's task id while the claim's submit is undecided
                            # (stage B r6) 1 when its close was decided without evidence (its qsub answered with no
                            # id and no job of its name was listed): the sweeper reads its name until its deadline
                            ("sweep", "integer default 0"),
                            # (stage B r6) the scratch root its own login session (its qsub's) is under, until that
                            # session's cwd and env files are reset on the login node after the swarm ends
                            ("session_root", "text"),
                            # the agent that manages it for its coordinator (`set_swarm_lead`, `claim_swarm_lead`): the
                            # handle it claims that with, once, the agent that did, the name the coordinator gave it,
                            # and how many leads were taken back before (what one began, the next does not finish)
                            ("lead_handle", "text"), ("lead_id", "text"), ("lead_label", "text"),
                            ("lead_gen", "integer not null default 0"),
                            # the telemetry pass's last read of its mailbox that succeeded (our clock): its nodes'
                            # silence counts only after one (telemetry.read_once, swarm_nodes.read_box)
                            ("read_at", "real")],
                  # (slice 7 review r3) the counterpart ids read for a node from the swarm's mailbox and not yet
                  # confirmed (JSON [{counterpart, host, lead, began, timings, read_at}]): a read takes a message off
                  # the exchange, so what it read is kept here until its counterpart answers (`swarm_nodes._adopt`);
                  # and why the node program could not start on it (state `refused`: `swarm_nodes._mark_refused`)
                  # …; and when a call to it got no answer, until one does (`swarm_sched.call_node`)
                  "swarm_node": [("said", "text"), ("refused", "text"), ("unanswered_at", "real")],
                  # (the Aurora pilot, 2026-12-08) when a command still recorded on a node — its outcome never reached
                  # its agent — was settled as ended with its swarm's job (`finish_swarm`): its poll says so, no result
                  "swarm_request": [("ended_at", "real")],
                  # the asking server's pid namespace (Linux: /proc/self/ns/pid) — a pid of another namespace sharing
                  # the state dir is never read here as gone (the restart block review's liveness nit) — and its
                  # machine's stable identity (review round 2: never the hostname, which a laptop's network changes)
                  # (#212) why the request's job may be queued though its check failed — its submit command exited 0,
                  # printed a job receipt or timed out (runner.queued_cause): a later server names it, never reuses it
                  # its nodes (nodes_per_block): what it bills an hour while held (the node telemetry page)
                  "block": [("owner_ns", "text"), ("owner_machine", "text"), ("held", "text"), ("nodes", "integer"),
                            # the `job` row of a block that is a node job (none: a pilot of the endpoint's)
                            ("row", "text")],
                  # the `job` row of the block a command went to, where that is a node job, and the node's own name for
                  # the command (its ticket): how a later server asks for its answer
                  "itask": [("block_row", "text"), ("ticket", "text")]}


def _is_unsplit(con: sqlite3.Connection) -> bool:
    """Whether the ledger keeps a swarm's nodes as 0.2.0 and earlier did (`_split_swarm_nodes`)."""
    return "idx" in {str(r[1]) for r in con.execute("pragma table_info(swarm_node)")}


def _refuse_under_an_earlier_server(con: sqlite3.Connection, path: Path) -> None:
    """LedgerError while a server of an earlier version runs a swarm on this ledger (one that `Ledger._free` would not
    give to this process): it could not read the split tables, would renew its nodes no more, and they would end the
    swarm's job. A swarm with no job yet has nothing to lose, and one asked for or taken over there later is refused by
    `_NOT_BY_EARLIER`."""
    if not _is_unsplit(con) or "job_id" not in {str(r[1]) for r in con.execute("pragma table_info(swarm)")}:
        return   # (no `job_id`: no swarm there ever had a job)
    here, me = Ledger(path, con), Owner.here()
    for r in con.execute("select * from swarm where state in ('open', 'closing') and job_id is not null").fetchall():
        held = _held(r)
        if held.pid and not me.same_as(held.host, held.pid, held.started) and not here._free(
                held, float(r["heartbeat"] or r["opened_at"] or 0.0), me, time.time(), SWARM_STALE_S):
            raise LedgerError(
                f"hpc-bridge's ledger in {path.parent} is still used by an earlier hpc-bridge (process {held.pid}), "
                f"which runs swarm {r['id']}. This version keeps swarms in another way, and changes the ledger only "
                "once that swarm has ended or that process has: end the swarm in the session that runs it, or restart "
                "that session, then try again.")


def _split_swarm_nodes(con: sqlite3.Connection, path: Path) -> None:
    """A ledger of 0.2.0 or earlier has a swarm's node and what its holder does there in one row (`swarm_node`, by
    `idx`), and its one job's start and stop on the swarm's: each goes where it is kept now, with nothing lost. A node
    becomes a `swarm_node` and its one slice, whose `slice_id` is the node's old number, so every handle and every
    number an agent was given stands. Part of the opener's one transaction: the first of two openers does it, the other
    finds it done. Refused as `_refuse_under_an_earlier_server` says, which is asked again in that transaction."""
    if not _is_unsplit(con):
        return
    _refuse_under_an_earlier_server(con, path)
    con.execute("alter table swarm_node rename to swarm_node_before")
    start = _SCHEMA.index("create table if not exists swarm_node (")
    con.execute(_SCHEMA[start:_SCHEMA.index(";", start)])   # (`swarm_slice` was made with the rest of the schema)
    job = "coalesce(n.job_id, (select job_id from swarm where id = n.swarm_id), n.swarm_id)"
    con.execute("insert into swarm_node (job_id, node_idx, swarm_id, slices, state, counterpart, host, lead, "
                f"last_seen, said, refused) select {job}, n.idx, n.swarm_id, 1, case when n.state in ('free', "
                "'assigned', 'draining') then 'up' else n.state end, n.counterpart, n.host, n.idx = 0, n.last_seen, "
                "n.said, n.refused from swarm_node_before n")
    con.execute("insert into swarm_slice (swarm_id, slice_id, job_id, node_idx, slice_idx, state, handle, worker, "
                f"running, acct_at, busy_s, held_s, free_s, starting_s, lost_s) select n.swarm_id, n.idx, {job}, "
                "n.idx, 0, case when n.state in ('free', 'assigned', 'draining') then n.state when n.handle is not "
                "null then 'assigned' when n.running > 0 then 'draining' else 'free' end, n.handle, n.worker, "
                "n.running, n.acct_at, n.busy_s, n.held_s, n.free_s, n.starting_s, n.lost_s from swarm_node_before n")
    con.execute("drop table swarm_node_before")
    if "stop" in {str(r[1]) for r in con.execute("pragma table_info(swarm)")}:
        moved = ("started_at", "stop", "stop_at", "stop_step_at")
        con.execute("update job set " + ", ".join(f"{k} = (select s.{k} from swarm s where s.job_id = job.id)"
                                                  for k in moved) + " where id in (select job_id from swarm)")


# A server of 0.2.0 or earlier that is still open can neither ask for a swarm on a split ledger nor take one over: it
# would have the job submitted, or its nodes left with no renewal, and only then find its table gone. Every write of
# `swarm` calls a function that this version's connections have (`Ledger._open`), so an earlier one's fails before it
# does anything, and its error ("no such function: …") says what to do. What it runs beside swarms goes on.
_EARLIER = "a_newer_hpc_bridge_changed_this_ledger_so_start_this_session_again"
_NOT_BY_EARLIER = "".join(
    f"create trigger if not exists swarm_{what} before {what} on swarm begin select {_EARLIER}(); end;\n"
    for what in ("insert", "update"))


class Ledger:
    """One connection to the ledger file. Every method is its own transaction; `reserve` is BEGIN IMMEDIATE."""

    def __init__(self, path: Path, con: sqlite3.Connection) -> None:
        self.path = path
        self._con = con
        self.on_write: Callable[[], None] = _nobody   # called after each write (ledger_session.ledger_of)
        self.lease_stale_s = LEASE_STALE_S
        self.pid_alive = _pid_alive          # a seam: the tests decide which pids are alive
        self.proc_start = proc_start         # a seam: when a pid's process started
        self.host = this_host()

    # -- opening ---------------------------------------------------------------------------------------------------
    @classmethod
    def open(cls, state_dir: Path | str | None = None) -> Ledger:
        """The state dir's ledger, made when there is none. Raises NoLedgerHere where none can be made, LedgerError
        where the one there cannot be used."""
        base = Path(state_dir) if state_dir is not None else _state_dir()
        try:
            return cls._open(base)
        except sqlite3.Error as exc:
            busy = "locked" in str(exc).lower()
            raise (LedgerBusy if busy else LedgerError)(f"hpc-bridge's ledger in {base} did not open: {exc}") from exc
        except OSError as exc:
            try:
                (base / "ledger.sqlite3").stat()
                err = LedgerError
            except FileNotFoundError:
                err = NoLedgerHere
            except OSError:   # (whether one is there cannot be told)
                err = LedgerError
            raise err(f"hpc-bridge's ledger in {base} cannot be opened: {exc.strerror or exc}. Point "
                      "HPC_BRIDGE_STATE_DIR at a directory you can write.") from exc

    @classmethod
    def _open(cls, base: Path) -> Ledger:
        base.mkdir(parents=True, exist_ok=True, mode=0o700)
        kind = fs_type(base)
        if _network(kind):
            raise NetworkFilesystemError(
                f"hpc-bridge's ledger (its batches, jobs and record of billed blocks) cannot live on {base} ({kind}, a "
                "network filesystem: SQLite's WAL needs a local disk). Point HPC_BRIDGE_STATE_DIR at a local directory "
                "(e.g. /tmp/<you>/hpc-bridge or a node-local disk) and start the server again.")
        path = base / "ledger.sqlite3"
        if not path.exists():
            fd = os.open(path, os.O_RDWR | os.O_CREAT, 0o600)
            os.close(fd)
        os.chmod(path, 0o600)
        con = sqlite3.connect(str(path), timeout=BUSY_TIMEOUT_MS / 1000, isolation_level=None,
                              check_same_thread=False)
        try:
            cls._prepare(con, path)
        except BaseException:
            con.close()
            raise
        return cls(path, con)

    @staticmethod
    def _prepare(con: sqlite3.Connection, path: Path) -> None:
        """What a new connection to the ledger sets for itself, and the ledger brought to this version's tables."""
        con.row_factory = sqlite3.Row
        con.execute(f"pragma busy_timeout = {BUSY_TIMEOUT_MS}")
        con.execute("pragma journal_mode = wal")
        con.execute("pragma synchronous = normal")
        con.execute("pragma trusted_schema = on")   # a trigger may call this connection's own function
        con.create_function(_EARLIER, 0, lambda: None)
        _refuse_under_an_earlier_server(con, path)   # before anything of the ledger is changed
        con.executescript(_SCHEMA)
        # the columns a ledger of an earlier build lacks, added in ONE immediate transaction: two servers opening the
        # same old ledger at once must not both add a column (the restart block review's concurrent-open probe:
        # "duplicate column name"); a column another opener added meanwhile is fine
        con.execute("begin immediate")
        try:
            for table, cols in _ADDED_COLUMNS.items():
                have = {str(r[1]) for r in con.execute(f"pragma table_info({table})")}
                for name, kind in cols:
                    if name not in have:
                        try:
                            con.execute(f"alter table {table} add column {name} {kind}")
                        except sqlite3.OperationalError as exc:
                            if "duplicate column" not in str(exc).lower():
                                raise
            _split_swarm_nodes(con, path)
            for trigger in _NOT_BY_EARLIER.splitlines():
                con.execute(trigger)
            con.execute("commit")
        except BaseException:
            con.execute("rollback")
            raise
        con.execute("create index if not exists swarm_node_by_swarm on swarm_node (swarm_id)")   # (after the split)
        # after the columns (an earlier build's ledger gets `sent_uec` above): the block window's one scan (`_on_block`)
        con.execute("create index if not exists task_holding_by_uec on task (sent_uec, state) where state in "
                    f"({', '.join(repr(s) for s in HOLDING)})")
        con.execute("insert or ignore into meta values ('schema_version', ?)", (str(SCHEMA_VERSION),))

    @contextlib.contextmanager
    def snapshot(self) -> Iterator[Ledger]:
        """The ledger as it is now, to read in another thread than this one's: on a connection of its own, which can
        write nothing. All that is read through it is of one moment, whatever is written meanwhile. Opened, used and
        closed in the one thread."""
        with contextlib.closing(sqlite3.connect(f"{self.path.absolute().as_uri()}?mode=ro", uri=True,
                                                timeout=BUSY_TIMEOUT_MS / 1000, isolation_level=None)) as con:
            con.row_factory = sqlite3.Row
            con.execute("begin")   # (its first read sets the moment)
            yield Ledger(self.path, con)

    def close(self) -> None:
        try:
            self._con.close()
        except sqlite3.Error:
            pass

    def journal_mode(self) -> str:
        return str(self._con.execute("pragma journal_mode").fetchone()[0]).lower()

    def _tx(self, immediate: bool = False):
        return _Tx(self._con, immediate, self.on_write)

    # -- batches ---------------------------------------------------------------------------------------------------
    def add_batch(self, batch_id: str, *, command: str, rows: list[Any], task_walltime_s: float, capacity: int,
                  results_dir: str, idempotent: bool, endpoint_id: str | None, uec_hash: str | None,
                  session_id: str, owner: Owner, facility: str | None = None, script_hash: str | None = None,
                  state: str = "admitting", now: float | None = None, cores: int | None = None,
                  memory_mb: int | None = None, gpus: int | None = None, concurrency: int | None = None,
                  pin: bool = True, pilot: int = 0, sized: bool | None = None,
                  sizing_defaulted: Iterable[str] = (), env: dict[str, Any] | None = None,
                  campaign_id: str | None = None, backend: str | None = None,
                  blocks_seen: Iterable[str] = ()) -> str:
        """`cores` / `memory_mb` / `gpus` / `concurrency` (batch row sizing): each row's size and the most at once;
        `sized` (default: any of them given) — the batch is admitted against the block's measured pool. `env` (block
        environments): the env every row runs in, recorded as given (None: none). `campaign_id` (batch phase 3a): the
        campaign whose pool runs its rows (recorded in the same insert: never a batch the session's block would
        take). `backend`: what runs the rows of a batch outside a campaign (`backends.kind_of`). `blocks_seen`: the
        jobs of the blocks it is known to run on already (`add_block_seen` adds the later ones)."""
        at = time.time() if now is None else now
        if sized is None:
            sized = any(v is not None for v in (cores, memory_mb, gpus, concurrency)) or bool(pilot)
        with self._tx(immediate=True) as c:
            c.execute("insert into batch (id, created_at, facility, endpoint_id, session_id, uec_hash, command, "
                      "script_hash, task_walltime_s, results_dir, idempotent, capacity, state, owner_host, owner_pid, "
                      "owner_start, heartbeat, cores, memory_mb, gpus, concurrency, pin, pilot, sized, "
                      "sizing_defaulted, env, campaign_id, backend, blocks_seen) "
                      "values (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                      (batch_id, at, facility, endpoint_id, session_id, uec_hash, command, script_hash,
                       float(task_walltime_s), results_dir, int(bool(idempotent)), int(capacity), state, owner.host,
                       owner.pid, owner.started, at, cores, memory_mb, gpus, concurrency, int(bool(pin)),
                       int(pilot or 0), int(bool(sized)), json.dumps(list(sizing_defaulted)),
                       json.dumps(env) if env else None, campaign_id, backend, json.dumps(list(blocks_seen))))
            c.executemany("insert into task (batch_id, idx, row_json, state) values (?,?,?,'backlog')",
                          [(batch_id, i, json.dumps(r)) for i, r in enumerate(rows)])
            c.execute("insert into event (at, batch_id, kind, data) values (?,?,?,?)",
                      (at, batch_id, "batch.add", json.dumps({"rows": len(rows), "owner": str(owner)})))
        return batch_id

    def batch(self, batch_id: str) -> dict[str, Any]:
        r = self._con.execute("select * from batch where id = ?", (batch_id,)).fetchone()
        if r is None:
            raise UnknownBatch(batch_id)
        return dict(r)

    def has_batch(self, batch_id: str) -> bool:
        return self._con.execute("select 1 from batch where id = ?", (batch_id,)).fetchone() is not None

    def batches(self, *, endpoint_id: str | None = None, states: Iterable[str] | None = None) -> list[dict[str, Any]]:
        q, args = "select * from batch where 1=1", []
        if endpoint_id is not None:
            q += " and endpoint_id = ?"
            args.append(endpoint_id)
        if states is not None:
            st = list(states)
            q += f" and state in ({','.join('?' * len(st))})"
            args += st
        return [dict(r) for r in self._con.execute(q + " order by created_at", args)]

    def update_batch(self, batch_id: str, **fields: Any) -> None:
        if not fields:
            return
        cols = ", ".join(f"{k} = ?" for k in fields)
        with self._tx() as c:
            c.execute(f"update batch set {cols} where id = ?", (*fields.values(), batch_id))

    def add_block_seen(self, batch_id: str, job: str) -> None:
        with self._tx(immediate=True) as c:
            r = c.execute("select blocks_seen from batch where id = ?", (batch_id,)).fetchone()
            seen = json.loads((r[0] if r else None) or "[]")
            if job not in seen:
                seen.append(job)
                c.execute("update batch set blocks_seen = ? where id = ?", (json.dumps(seen), batch_id))

    # -- the lease -------------------------------------------------------------------------------------------------
    def holder(self, batch_id: str) -> Lease:
        b = self.batch(batch_id)
        return Lease(True, _held(b), float(b["heartbeat"] or 0.0))

    def holder_alive(self, holder: Owner) -> bool:
        """Whether the process that holds a lease still runs: its pid is alive and, when its start time is on the
        record, it is the same process (a pid handed on to another process is not the holder). The hostname is not
        consulted: the ledger is on this machine's local disk."""
        if not self.pid_alive(holder.pid):
            _starts.pop(holder.pid, None)   # the pid's next process is read for itself
            return False
        recorded = holder.started
        if not recorded:
            return True

        def another() -> bool:
            # a start unreadable now, or recorded in another form, is no evidence (`_started_otherwise`)
            now = self.proc_start(holder.pid)
            return now is not None and _started_otherwise(now, recorded)

        if not another():
            return True
        _starts.pop(holder.pid, None)   # what was kept may be the pid's last process, and the holder its new one: read
        return not another()            # again before it is called gone

    def _gone(self, held: Owner, owner: Owner) -> bool:
        """Whether a holder that is not `owner` (`Owner.same_as` failed) is gone, for a takeover. One recorded with
        the caller's own host and pid is no other live process — one pid is one process at a time: a dead process whose
        pid the caller now has, or the caller under a start it cannot compare (an earlier build's form; a second
        reading with none). Else `holder_alive` decides. (PR #416 review round 1, P2: such a record had locked the live
        pid out for good.)"""
        return (held.host, held.pid) == (owner.host, owner.pid) or not self.holder_alive(held)

    def _free(self, held: Owner, beat: float, owner: Owner, at: float, stale_s: float) -> bool:
        """Whether another process's batch or swarm, its last heartbeat at `beat`, may be taken over by `owner`: the
        one rule of `lease_open`, `take_lease` and `take_swarm`. A holder recorded under the caller's own host name
        (`this_host`) that is gone (`_gone`) is gone for certain: taken over at once, so a restarted server goes on
        with its own work. Under another name its pid may say nothing here (another container's), and with no pid on
        record there is none to ask: the heartbeat must be older than `stale_s` first. A holder that still runs is
        never taken over."""
        stale = at - beat > stale_s
        if not held.pid:
            return stale
        return (stale or held.host == owner.host) and self._gone(held, owner)

    def lease_open(self, batch_id: str, owner: Owner, *, now: float | None = None) -> bool:
        """Whether `take_lease` would give `owner` the batch: only looked at."""
        lease = self.holder(batch_id)
        held = lease.holder
        return owner.same_as(held.host, held.pid, held.started) or self._free(
            held, lease.heartbeat, owner, time.time() if now is None else now, self.lease_stale_s)

    def take_lease(self, batch_id: str, owner: Owner, *, now: float | None = None) -> Lease:
        """Take or refresh the batch's lease: refreshed by its holder (`Owner.same_as`: a process handed the holder's
        pid is not it), the row then naming the holder's start; taken over only from a holder that is gone (`_free`).
        Looked at first with no write lock: a look at a holder that still runs may run `ps`, which under the lock held
        up every other server's write (RV4 F3), and it ends here."""
        at = time.time() if now is None else now
        if not self.lease_open(batch_id, owner, now=at):
            return replace(self.holder(batch_id), ok=False)
        with self._tx(immediate=True) as c:
            r = c.execute("select owner_host, owner_pid, owner_start, heartbeat from batch where id = ?",
                          (batch_id,)).fetchone()
            if r is None:
                raise UnknownBatch(batch_id)
            held, beat = _held(r), float(r["heartbeat"] or 0.0)
            if owner.same_as(held.host, held.pid, held.started):
                c.execute("update batch set heartbeat = ?, owner_start = ? where id = ?", (at, owner.started, batch_id))
                return Lease(True, owner, at)
            if not self._free(held, beat, owner, at, self.lease_stale_s):   # another server took it since the look
                return Lease(False, held, beat)
            c.execute("update batch set owner_host = ?, owner_pid = ?, owner_start = ?, heartbeat = ? where id = ?",
                      (owner.host, owner.pid, owner.started, at, batch_id))
            c.execute("insert into event (at, batch_id, kind, data) values (?,?,?,?)",
                      (at, batch_id, "batch.lease", json.dumps({"from": str(held), "to": str(owner)})))
            return Lease(True, owner, at)

    def heartbeat(self, batch_id: str, owner: Owner) -> bool:
        """Refresh the lease `owner` holds (`Owner.same_as`, in SQL): False when another process holds it."""
        with self._tx() as c:
            cur = c.execute("update batch set heartbeat = ? where id = ? and owner_host = ? and owner_pid = ? and "
                            "(owner_start is null or owner_start = ?)",
                            (time.time(), batch_id, owner.host, owner.pid, owner.started))
            return cur.rowcount == 1

    # -- the task groups a batch's runners were minted ------------------------------------------------------------
    def add_task_group(self, batch_id: str, group_id: str, *, now: float | None = None) -> None:
        """Record a task group the service minted for one of the batch's runners (every one: a new confirmation's runner
        gets its own, and reconciliation reads them all)."""
        with self._tx() as c:
            c.execute("insert or ignore into tgroup values (?,?,?)",
                      (batch_id, str(group_id), time.time() if now is None else now))
            c.execute("update batch set task_group_id = ? where id = ?", (str(group_id), batch_id))

    def task_groups(self, batch_id: str) -> list[str]:
        rows = self._con.execute("select group_id from tgroup where batch_id = ? order by at", (batch_id,)).fetchall()
        out = [str(r[0]) for r in rows]
        legacy = self._con.execute("select task_group_id from batch where id = ?", (batch_id,)).fetchone()
        if legacy is not None and legacy[0] and str(legacy[0]) not in out:
            out.append(str(legacy[0]))
        return out

    # -- retired configs -------------------------------------------------------------------------------------------
    def retire(self, endpoint_id: str, uec_hash: str, *, why: str, now: float | None = None) -> None:
        with self._tx() as c:
            c.execute("insert or replace into retired values (?,?,?,?)",
                      (endpoint_id, uec_hash, why, time.time() if now is None else now))

    def unretire(self, endpoint_id: str, uec_hash: str) -> None:
        with self._tx() as c:
            c.execute("delete from retired where endpoint_id = ? and uec_hash = ?", (endpoint_id, uec_hash))

    def retired(self, endpoint_id: str, uec_hash: str) -> str | None:
        r = self._con.execute("select why from retired where endpoint_id = ? and uec_hash = ?",
                              (endpoint_id, uec_hash)).fetchone()
        return None if r is None else str(r[0] or "retired")

    # -- admission -------------------------------------------------------------------------------------------------
    def _alive(self, row: sqlite3.Row | Mapping[str, Any], owner: Owner | None,
               seen: dict[tuple[str, int, str | None], bool]) -> bool:
        """Whether a batch's lease holder still runs (`holder_alive`), once per holder — the caller's own server only
        when its start time, if on record, is the caller's (review round 2: a restarted server handed the dead one's
        pid had taken that server's rows for its own, and held them for good)."""
        key = (str(row["owner_host"] or ""), int(row["owner_pid"] or 0), row["owner_start"])
        if owner is not None and owner.same_as(*key):
            return True
        if key not in seen:
            seen[key] = self.holder_alive(Owner(*key))
        return seen[key]

    def _on_block(self, c: sqlite3.Connection, endpoint_id: str | None, uec_hash: str, block_job: str | None,
                  at: float, margin_s: float, owner: Owner | None,
                  seen: dict[tuple[str, int, str | None], bool], *,
                  by_sender: bool = True) -> tuple[dict[str, int], dict[str, int]]:
        """Per batch (the caller's too), on THIS block — the endpoint and config `uec_hash` — (holds, out):
        `holds`, its rows that can still hold a worker of the block, and none that cannot be shown to (review round 1:
        an aborted batch's presumed-lost rows had shrunk every later window on a MEP's one config, for good):
        - `in_flight`: while the server that SENT it runs (it settles or presumes it; a row recorded before its sender
          was: its batch's lease holder); a gone server's only until task_walltime_s + `margin_s` past its admission
          (`HOLD_MARGIN_S`: the wrapper's own end, and delivery) — also once another server took the batch over;
        - `submit_unknown`: until its copy's result came back (`unheld`), or reconciliation settles it — whatever its
          batch's state or server (review round 2: a failed POST may have queued it, and on a MEP the next submit with
          that config delivers it). Never silently: a batch it holds is
          told which batch holds it (`Reserved.holders`);
        - `presumed_lost`: only while the server that sent it runs and it was sent to the block in front (`block_job`).
        `out`, its rows in flight or of unknown fate on the block: the fairness order, the same whoever reads it.
        One scan, on the partial index `task_holding_by_uec` (a row from before `sent_uec` was set at admission is
        read by its batch's config). `by_sender` False (a Globus Compute endpoint): a row's slot follows its batch's
        lease holder, as before sent_* was recorded — a gone server's row there can still be delivered late and run."""
        holds, out, *_ = self._on_block_use(c, endpoint_id, uec_hash, block_job, at, margin_s, owner, seen,
                                            by_sender=by_sender)
        return holds, out

    def _on_block_use(self, c: sqlite3.Connection, endpoint_id: str | None, uec_hash: str, block_job: str | None,
                      at: float, margin_s: float, owner: Owner | None, seen: dict[tuple[str, int, str | None], bool],
                      *, by_sender: bool = True) -> tuple[dict[str, int], dict[str, int], dict[str, list[int]],
                                                          dict[str, int], tuple[str, int] | None]:
        """`_on_block`, and per batch what its holding rows hold of the block's pool (batch row sizing): [CPUs, memory
        MB, GPUs] — each attempt's own `req_*`, else its batch's size, else one CPU — and how many of them are known
        to be in flight. And the row in flight there on its last try, (batch id, index), while its batch admits: the
        block is its own until it ends."""
        states = ", ".join(f"'{s}'" for s in HOLDING)
        # whose liveness a row's slot follows: the server that SENT it (`sent_*`, set by `reserve`), else — a row from
        # before that was recorded — its batch's lease holder. Never the holder that took the lease over: a dead
        # server's row past its walltime cannot still hold a worker, whoever collects the batch now (live 2026-11-06,
        # batch_restart_resume: the resume took the killed server's block over, Globus answered every REST pull with a
        # 500, and its three ended rows held the block's whole window until it idled out). On a Globus Compute endpoint
        # (`by_sender` False) the lease holder's, as before: a late delivery there can still run (review round 2)
        who = ("case when t.sent_pid is null then o.owner_host else t.sent_host end as owner_host, "
               "case when t.sent_pid is null then o.owner_pid else t.sent_pid end as owner_pid, "
               "case when t.sent_pid is null then o.owner_start else t.sent_start end as owner_start "
               ) if by_sender else "o.owner_host, o.owner_pid, o.owner_start "
        cols = ("t.batch_id, t.idx, t.state, t.last_try, o.state as batch_state, t.sent_job, t.unheld, "
                "coalesce(t.admitted_at, t.unknown_since, 0) as sent_at, "
                "coalesce(t.req_cores, o.cores, 1) as rc, coalesce(t.req_memory_mb, o.memory_mb, 0) as rm, "
                "coalesce(t.req_gpus, o.gpus, 0) as rg, o.task_walltime_s, " + who +
                "from task t join batch o on o.id = t.batch_id "
                f"where o.endpoint_id is ? and t.state in ({states}) and ")
        holds: dict[str, int] = {}
        out: dict[str, int] = {}
        use: dict[str, list[int]] = {}
        flying: dict[str, int] = {}
        alone: tuple[str, int] | None = None
        for r in c.execute(f"select {cols} t.sent_uec = ? union all select {cols} t.sent_uec is null and "
                           "o.uec_hash = ?", (endpoint_id, uec_hash, endpoint_id, uec_hash)):
            bid = str(r["batch_id"])
            if r["state"] == "in_flight":
                young = at - float(r["sent_at"] or 0.0) < float(r["task_walltime_s"] or 0.0) + margin_s
                held = young or self._alive(r, owner, seen)
            elif r["state"] == "submit_unknown":
                held = r["unheld"] is None
            else:
                held = (block_job is not None and str(r["sent_job"] or "") == str(block_job)
                        and self._alive(r, owner, seen))
            if held:
                holds[bid] = holds.get(bid, 0) + 1
                u = use.setdefault(bid, [0, 0, 0])
                u[0] += int(r["rc"] or 1)
                u[1] += int(r["rm"] or 0)
                u[2] += int(r["rg"] or 0)
                if r["state"] == "in_flight":
                    flying[bid] = flying.get(bid, 0) + 1
                    if r["last_try"] and r["batch_state"] == "admitting":
                        alone = bid, int(r["idx"])
            if r["state"] == "in_flight" or (r["state"] == "submit_unknown" and r["unheld"] is None):
                out[bid] = out.get(bid, 0) + 1
        return holds, out, use, flying, alone

    def block_holders(self, batch_id: str, *, uec_hash: str, block_job: str | None = None, owner: Owner | None = None,
                      margin_s: float = HOLD_MARGIN_S, now: float | None = None,
                      by_sender: bool = True) -> dict[str, int]:
        """The OTHER batches whose rows hold slots of this batch's block, as `reserve` counts them for `owner`."""
        at = time.time() if now is None else now
        b = self._con.execute("select endpoint_id from batch where id = ?", (batch_id,)).fetchone()
        if b is None:
            raise UnknownBatch(batch_id)
        holds, _out = self._on_block(self._con, b["endpoint_id"], uec_hash, block_job, at, margin_s, owner, {},
                                     by_sender=by_sender)
        holds.pop(batch_id, None)
        return holds

    def _held_by(self, c: sqlite3.Connection, bid: str, owner: Owner, seen: dict[tuple[str, int, str | None], bool],
                 *, at: float, margin_s: float, by_sender: bool) -> int:
        """A batch's own window (`reserve`): its rows out, wherever they went — but not one a server that is GONE sent
        (in flight or presumed lost) past task_walltime_s + `margin_s` since its admission: the wrapper's own end, so
        it holds no worker any more, whoever holds the lease now (the restart block review, item 6: the killed
        server's three rows, uncollectable through a Globus outage, held the resumed batch's whole window). A submit
        of unknown fate always holds; a row recorded before its sender was, too; and on a Globus Compute
        endpoint (`by_sender` False) every row out."""
        hold = ",".join("?" * len(HOLDING))
        tw = c.execute("select task_walltime_s from batch where id = ?", (bid,)).fetchone()
        bound = float((tw[0] if tw is not None else 0.0) or 0.0) + margin_s
        n = 0
        for t in c.execute(f"select state, coalesce(admitted_at, unknown_since, 0) as sent_at, sent_host, sent_pid, "
                           f"sent_start from task where batch_id = ? and state in ({hold})", (bid, *HOLDING)):
            if (by_sender and t["state"] != "submit_unknown" and t["sent_pid"] is not None
                    and at - float(t["sent_at"] or 0.0) >= bound
                    and not self._alive({"owner_host": t["sent_host"], "owner_pid": t["sent_pid"],
                                         "owner_start": t["sent_start"]}, owner, seen)):
                continue
            n += 1
        return n

    def _peers(self, c: sqlite3.Connection, batch_id: str, endpoint_id: str | None, uec_hash: str, owner: Owner,
               seen: dict[tuple[str, int, str | None], bool], at: float) -> list[sqlite3.Row]:
        """The OTHER batches admitting on this block's config whose lease holder still runs (`reserve`), each with the
        time it last admitted (`last`), whether it has a backlog (`backlogged`), and whether a row of it that is not
        on its last try may go out now (`ordinary`)."""
        return [r for r in c.execute(
            "select o.*, (select max(admitted_at) from task where batch_id = o.id) as last, exists (select 1 from "
            "task where batch_id = o.id and state = 'backlog') as backlogged, exists (select 1 from task where "
            "batch_id = o.id and state = 'backlog' and not last_try and (not_before is null or not_before <= ?)) as "
            "ordinary from batch o where o.id != ? and o.endpoint_id is ? and o.uec_hash = ? and "
            "o.state = 'admitting'", (at, batch_id, endpoint_id, uec_hash)) if self._alive(r, owner, seen)]

    def _liveness(self, batch_id: str, owner: Owner, *, uec_hash: str, at: float, block_job: str | None,
                  margin_s: float, by_sender: bool) -> dict[tuple[str, int, str | None], bool]:
        """Whether each server `reserve` judges still runs (`holder_alive`), read BEFORE its write transaction by the
        reads it makes there (RV4 F3: `holder_alive` may run `ps` — 0.04-0.4 s each on macOS — and inside BEGIN
        IMMEDIATE, once per live holder, it held every other server's write past its busy timeout). As fresh as a read
        inside: a process can die mid-transaction either way. A holder these reads did not see (a batch or a row
        another server wrote in between) is judged inside, as before (`_alive`)."""
        seen: dict[tuple[str, int, str | None], bool] = {}
        b = self._con.execute("select endpoint_id from batch where id = ?", (batch_id,)).fetchone()
        if b is None:
            return seen
        self._on_block_use(self._con, b["endpoint_id"], uec_hash, block_job, at, margin_s, owner, seen,
                           by_sender=by_sender)
        peers = self._peers(self._con, batch_id, b["endpoint_id"], uec_hash, owner, seen, at)
        for bid in [batch_id] + [str(r["id"]) for r in peers if _waiting(r, at)]:
            self._held_by(self._con, bid, owner, seen, at=at, margin_s=margin_s, by_sender=by_sender)
        return seen

    # -- the block's worker count, as a task on it reported it ------------------------------------------------------
    def learn_workers(self, endpoint_id: str | None, uec_hash: str, block_job: str | None, workers: int, *,
                      now: float | None = None) -> None:
        """A check or a task on the block reported its worker count (PARSL_WORKER_COUNT): the block's, for every batch
        on it (review round 2: a count one batch had learnt was lost with that batch's admission)."""
        with self._tx() as c:
            c.execute("insert or replace into block_workers values (?,?,?,?,?)",
                      (endpoint_id, uec_hash, block_job or "", int(workers), time.time() if now is None else now))

    # -- the block's measure (batch row sizing): what it is, from inside it -----------------------------------------
    def learn_measure(self, endpoint_id: str | None, uec_hash: str, block_job: str | None, measure: dict[str, Any], *,
                      now: float | None = None) -> None:
        """A check (or a task) on the block measured it from inside (sizing.BlockMeasure.to_dict): the block's, for
        every batch on it, kept per endpoint, config and block job as its worker count is. The block's slot token is
        made here, the first time (`slot_token`)."""
        at = time.time() if now is None else now
        with self._tx(immediate=True) as c:
            c.execute("insert or replace into block_measure values (?,?,?,?,?)",
                      (endpoint_id, uec_hash, block_job or "", json.dumps(measure), at))
            self._token_of(c, endpoint_id, uec_hash, at)

    def block_measure(self, endpoint_id: str | None, uec_hash: str, block_job: str | None = None
                      ) -> dict[str, Any] | None:
        """The block as measured, with its slot token (`slot_token`) when it has one."""
        d = self._measure_of(self._con, endpoint_id, uec_hash, block_job)
        if d is not None:
            r = self._con.execute("select token from slot_token where endpoint_id = ? and uec_hash = ?",
                                  (endpoint_id or "", uec_hash)).fetchone()
            if r is not None:
                d["slot_token"] = str(r[0])
        return d

    def slot_token(self, endpoint_id: str | None, uec_hash: str, *, now: float | None = None) -> str:
        """The block's slot token: random, made by this server the first time the block is measured (or asked here,
        whichever is first) and kept, so that every row of every batch on the block names the same node lock directory
        (`hpcb-slots-<uid>-<job>-<token>`), a name another user on the node cannot guess and make first. Kept per
        block config: the job id in the name already sets one block's directory apart from the next's."""
        with self._tx(immediate=True) as c:
            return self._token_of(c, endpoint_id, uec_hash, time.time() if now is None else now)

    @staticmethod
    def _token_of(c: sqlite3.Connection, endpoint_id: str | None, uec_hash: str, at: float) -> str:
        c.execute("insert or ignore into slot_token values (?,?,?,?)",
                  (endpoint_id or "", uec_hash, secrets.token_hex(8), at))
        r = c.execute("select token from slot_token where endpoint_id = ? and uec_hash = ?",
                      (endpoint_id or "", uec_hash)).fetchone()
        return str(r[0])

    def _measure_of(self, c: sqlite3.Connection, endpoint_id: str | None, uec_hash: str,
                    block_job: str | None) -> dict[str, Any] | None:
        r = c.execute("select measure from block_measure where endpoint_id is ? and uec_hash = ? order by "
                      "(block_job = ?) desc, at desc limit 1", (endpoint_id, uec_hash, block_job or "")).fetchone()
        if r is None:
            return None
        try:
            d = json.loads(r[0])
        except ValueError:
            return None
        return d if isinstance(d, dict) and isinstance(d.get("cpus"), int) else None

    def _pool(self, c: sqlite3.Connection, m: dict[str, Any], endpoint_id: str | None, uec_hash: str,
              block_job: str | None) -> tuple[int, int | None, int, int]:
        """The block's pool, as measured: (CPUs, memory MB rows may use — the limit less the pool's idle use —, GPUs,
        rows at once — the workers less the interactive one, at most the width cap)."""
        from .sizing import WIDTH_CAP

        limit = m.get("mem_limit_mb")
        avail = None if not isinstance(limit, int) else max(0, limit - int(m.get("idle_mb") or 0))
        workers = m.get("workers")
        if not isinstance(workers, int):
            r = c.execute("select workers from block_workers where endpoint_id is ? and uec_hash = ? order by "
                          "(block_job = ?) desc, at desc limit 1", (endpoint_id, uec_hash, block_job or "")).fetchone()
            workers = int(r[0]) if r is not None else None
        rows = WIDTH_CAP if workers is None else min(WIDTH_CAP, workers - 1 if workers >= 2 else 1)
        return int(m["cpus"]), avail, len(m.get("gpu_ids") or []), rows

    def _learnt_window(self, c: sqlite3.Connection, endpoint_id: str | None, uec_hash: str,
                       block_job: str | None) -> int | None:
        r = c.execute("select workers from block_workers where endpoint_id is ? and uec_hash = ? order by "
                      "(block_job = ?) desc, at desc limit 1", (endpoint_id, uec_hash, block_job or "")).fetchone()
        return None if r is None else window_for(int(r[0]))

    def reserve(self, batch_id: str, owner: Owner, n: int, *, uec_hash: str, now: float | None = None,
                indices: Iterable[int] | None = None, block_job: str | None = None,
                margin_s: float = HOLD_MARGIN_S, by_sender: bool = True) -> Reserved:
        """THE admission point: in one BEGIN IMMEDIATE transaction, check that `owner` holds the lease, that the config
        is not retired and how many window slots are free, and move up to `n` backlog rows (the lowest indices, or
        `indices` first) to `in_flight` with their next attempt, on the block `uec_hash` names (`sent_uec`).

        The window is the BLOCK's (its endpoint and config; `block_job`: the block in front, when known): the batch's
        own rows out, plus every other batch's rows that can still hold a worker of this block (`_on_block`), against
        the smallest of the block's learnt worker count (`learn_workers`) and the `capacity` of every batch with rows
        on it or admitting on it (review rounds 1-2: a batch that had not learnt the count overfilled the window
        another had). Fairness: while another batch on the block waits for a slot it could take (`want_at` within
        WANT_FRESH_S — stamped only when the block's rows refused it, never when fairness did — still admitting, with
        a backlog and room of its own), a slot goes first to the batch with fewer rows in flight or of unknown fate on
        the block, then the one that admitted less recently, then the lower id: one order whoever reads it, so two
        waiters never defer to each other. The answer carries the other batches holding the block (`holders`).
        A row on its last try has the block to itself, so that what dies with it died of nothing else: it goes out
        after the others, once no row is known to be in flight there, and until it ends nothing goes out beside it, of
        any batch. One whose batch admits no more (cancelled, drained, paused) holds back only the last try of another.
        Batches that have only last tries left take turns, behind any that waits with other rows. A row of unknown fate
        or presumed lost keeps its slot, but no last try waits for it: nothing may ever settle it. If it runs after
        all, it may be beside a last try, and the one can take the other down.
        `by_sender` False — a Globus Compute endpoint, where a dead server's row can still be delivered late and run:
        every row out holds, a gone sender's too, and a row's liveness is its batch's lease holder's (`_on_block`).
        The holders' liveness is read before the transaction (`_liveness`: never `ps` inside the write lock)."""
        at = time.time() if now is None else now
        seen = self._liveness(batch_id, owner, uec_hash=uec_hash, at=at, block_job=block_job, margin_s=margin_s,
                              by_sender=by_sender)
        with self._tx(immediate=True) as c:
            b = c.execute("select * from batch where id = ?", (batch_id,)).fetchone()
            if b is None:
                raise UnknownBatch(batch_id)
            if not owner.same_as(str(b["owner_host"] or ""), int(b["owner_pid"] or 0), b["owner_start"]):
                raise NotLeaseHolder(f"{batch_id} is held by pid {b['owner_pid']} on {b['owner_host']}")
            why = c.execute("select why from retired where endpoint_id = ? and uec_hash = ?",
                            (b["endpoint_id"], uec_hash)).fetchone()
            if why is not None:
                raise RetiredConfig(str(why[0] or "this block's config was retired"))

            def held_by(bid: str) -> int:
                return self._held_by(c, bid, owner, seen, at=at, margin_s=margin_s, by_sender=by_sender)

            held = held_by(batch_id)
            holds, out, use, flying, alone = self._on_block_use(c, b["endpoint_id"], uec_hash, block_job, at, margin_s,
                                                                owner, seen, by_sender=by_sender)
            mine_on = holds.pop(batch_id, 0)
            mine_use = use.pop(batch_id, [0, 0, 0])
            mine_flying = flying.pop(batch_id, 0)
            others = sum(holds.values())
            peers = self._peers(c, batch_id, b["endpoint_id"], uec_hash, owner, seen, at)
            due = {bool(r[0]): int(r[1]) for r in c.execute(
                "select last_try, count(*) from task where batch_id = ? and state = 'backlog' and "
                "(not_before is null or not_before <= ?) group by last_try", (batch_id, at))}
            only_last = set(due) == {True}
            by_itself = only_last and alone is None and (mine_flying > 0 or bool(flying))
            shut = by_itself or alone is not None        # nothing of this batch goes out now, whatever room there is
            backlog = 1 if only_last else due.get(False, 0)
            if shut and (alone[0] == batch_id if alone is not None else mine_flying > 0):
                backlog = 0                              # it waits for its own rows: no other batch refuses it
            waiting = [r for r in peers if _waiting(r, at)]
            rank = {str(r["id"]): (not r["ordinary"], out.get(str(r["id"]), 0), float(r["last"] or 0.0), str(r["id"]))
                    for r in waiting}
            measure = self._measure_of(c, b["endpoint_id"], uec_hash, block_job) if b["cores"] is not None else None
            if measure is None:   # rows a worker each: the block's window (PR 1)
                caps = [int(b["capacity"] or 1)] + [int(r["capacity"] or 1) for r in peers]
                if holds:
                    q = ",".join("?" * len(holds))
                    caps += [int(r[0] or 1)
                             for r in c.execute(f"select capacity from batch where id in ({q})", list(holds))]
                learnt = self._learnt_window(c, b["endpoint_id"], uec_hash, block_job)
                window = min(caps + ([learnt] if learnt is not None else []))
                own_room = max(0, min(n, window - held, backlog))
                take = min(own_room, max(0, window - held - others))
                room = {str(r["id"]): window - held_by(str(r["id"])) - (mine_on + others - holds.get(str(r["id"]), 0))
                        for r in waiting}

                def room_after(w: str, x: int) -> int:
                    return room[w] - x
            else:   # batch row sizing: the block's measured pool — CPUs, memory, GPUs and workers — shared by them all
                cpus, avail, gpus, rows_cap = self._pool(c, measure, b["endpoint_id"], uec_hash, block_job)
                used = [sum(u[i] for u in use.values()) for i in range(3)]
                free_all = (cpus - used[0] - mine_use[0], None if avail is None else avail - used[1] - mine_use[1],
                            gpus - used[2] - mine_use[2], rows_cap - others - mine_on)
                free_mine = (cpus - mine_use[0], None if avail is None else avail - mine_use[1], gpus - mine_use[2],
                             rows_cap - mine_on)
                need = _need(b)
                own = min(n, backlog, int(b["capacity"] or 1) - held)
                if b["concurrency"]:
                    own = min(own, int(b["concurrency"]) - held)
                own_room = max(0, min(own, _fits(need, free_mine)))
                take = min(own_room, _fits(need, free_all))
                caps_w = {str(r["id"]): max(0, int(r["capacity"] or 1) - held_by(str(r["id"]))) for r in waiting}

                def room_after(w: str, x: int) -> int:
                    pr = next(r for r in waiting if str(r["id"]) == w)
                    free = (free_all[0] - x * need[0], None if free_all[1] is None else free_all[1] - x * need[1],
                            free_all[2] - x * need[2], free_all[3] - x)
                    return min(caps_w[w], _fits(_need(pr), free))

                # A reservation for the head waiter (as a scheduler holds one for its next big job): a batch ranked
                # first whose row fits the whole pool but not what is free now — big rows behind small ones, a pilot
                # wanting the whole block — has its row's room kept: the others admit only beyond it, so it starts as
                # soon as enough rows settle (a freed CPU going to a small row each time had starved it for good).
                last0 = c.execute("select max(admitted_at) from task where batch_id = ?", (batch_id,)).fetchone()[0]
                mine0 = (only_last, out.get(batch_id, 0), float(last0 or 0.0), batch_id)
                whole = (cpus, avail, gpus, rows_cap)
                for w in sorted(rank, key=lambda x: rank[x]):
                    if rank[w] >= mine0:
                        break
                    pr = next(r for r in waiting if str(r["id"]) == w)
                    hn = _need(pr)
                    if caps_w[w] > 0 and _fits(hn, whole) >= 1 and room_after(w, 0) == 0:
                        left = (free_all[0] - hn[0], None if free_all[1] is None else free_all[1] - hn[1],
                                free_all[2] - hn[2], free_all[3] - 1)
                        take = min(take, _fits(need, left))
                        break
            if shut:
                take = 0
            refused = take < own_room   # by the block's other rows, never by its own rows or the window
            last = c.execute("select max(admitted_at) from task where batch_id = ?", (batch_id,)).fetchone()[0]
            fair, mine = 0, (only_last, out.get(batch_id, 0), float(last or 0.0), batch_id)
            while fair < take and not any(room_after(w, fair) > 0 and rank[w] < mine for w in rank):
                fair += 1
                mine = (only_last, out.get(batch_id, 0) + fair, at, batch_id)
            take = fair
            c.execute("update batch set want_at = ? where id = ?", (at if refused else None, batch_id))
            if take <= 0:
                waits_for = {bid: n for bid, n in holds.items() if bid in flying} if by_itself else holds
                return Reserved([], holders=waits_for if refused else {}, last_try=alone if due else None,
                                by_itself=by_itself)
            want = list(indices or [])
            rows = []
            if want:
                q = ",".join("?" * len(want))
                rows += list(c.execute(f"select * from task where batch_id = ? and state = 'backlog' and idx in ({q}) "
                                       "order by idx", (batch_id, *want)))
            if len(rows) < take:
                have = {r["idx"] for r in rows}
                rows += [r for r in c.execute("select * from task where batch_id = ? and state = 'backlog' and "
                                              "(not_before is null or not_before <= ?) order by last_try, idx limit ?",
                                              (batch_id, at, take + len(have)))
                         if r["idx"] not in have]
            got = Reserved([], holders=holds if refused else {})
            try:   # a pilot's rows hold the whole block: no default memory of theirs (review R2-A2)
                mem_default = 0 if b["pilot_saved"] else int("memory_gb" in json.loads(b["sizing_defaulted"] or "[]"))
            except (ValueError, TypeError):
                mem_default = 0
            for r in rows[:take]:
                att = int(r["attempt"] or 0) + 1
                c.execute("update task set state = 'in_flight', attempt = ?, admitted_at = ?, task_id = null, "
                          "started_at = null, sent_uec = ?, req_cores = ?, req_memory_mb = ?, req_gpus = ?, "
                          "req_mem_default = ?, not_before = null, pinned = null, r_samples = null, r_over = null, "
                          "srun = null, sent_host = ?, sent_pid = ?, sent_start = ? where batch_id = ? and idx = ?",
                          (att, at, uec_hash, b["cores"], b["memory_mb"], b["gpus"], mem_default, owner.host,
                           owner.pid, owner.started, batch_id, r["idx"]))
                got.append(TaskRow(batch_id, int(r["idx"]), json.loads(r["row_json"]), att, "in_flight"))
            return got

    # -- tasks -----------------------------------------------------------------------------------------------------
    def set_task_id(self, batch_id: str, index: int, attempt: int, task_id: str) -> None:
        self.set_task_ids([(batch_id, index, attempt)], task_id)

    def set_task_ids(self, rows: Iterable[tuple[str, int, int]], task_id: str) -> None:
        """The id of one task on each of its rows (batch, index, attempt), on all of them or on none."""
        with self._tx(immediate=True) as c:
            c.executemany("update task set task_id = ? where batch_id = ? and idx = ? and attempt = ?",
                          [(task_id, *row) for row in rows])

    def settle(self, batch_id: str, index: int, attempt: int, state: str, *, now: float | None = None,
               only_from: Iterable[str] | None = None, **fields: Any) -> bool:
        """Move one attempt's row to `state` (a terminal state, `backlog` for a retry or a row that never ran,
        `submit_unknown`, `presumed_lost`), with its result fields. Only the row's CURRENT attempt is moved, and, with
        `only_from`, only from those states. Returns whether it moved."""
        if state not in STATES:
            raise ValueError(f"unknown task state {state!r}")
        bad = set(fields) - set(_TASK_FIELDS)
        if bad:
            raise ValueError(f"unknown task fields {sorted(bad)}")
        cols = {"state": state, **fields}
        if state in TERMINAL:
            cols["settled_at"] = time.time() if now is None else now
        sets = ", ".join(f"{k} = ?" for k in cols)
        q = f"update task set {sets} where batch_id = ? and idx = ? and attempt = ?"
        args: list[Any] = [*cols.values(), batch_id, index, attempt]
        if only_from is not None:
            st = list(only_from)
            q += f" and state in ({','.join('?' * len(st))})"
            args += st
        with self._tx(immediate=True) as c:
            return c.execute(q, args).rowcount == 1

    def task(self, batch_id: str, index: int) -> dict[str, Any] | None:
        r = self._con.execute("select * from task where batch_id = ? and idx = ?", (batch_id, index)).fetchone()
        return None if r is None else dict(r)

    def task_by_tid(self, task_id: str) -> dict[str, Any] | None:
        r = self._con.execute("select * from task where task_id = ?", (task_id,)).fetchone()
        return None if r is None else dict(r)

    def tasks(self, batch_id: str, *, states: Iterable[str] | None = None, offset: int = 0,
              limit: int | None = None) -> list[dict[str, Any]]:
        q, args = "select * from task where batch_id = ?", list[Any]([batch_id])
        if states is not None:
            st = list(states)
            q += f" and state in ({','.join('?' * len(st))})"
            args += st
        q += " order by idx"
        if limit is not None:
            q += " limit ? offset ?"
            args += [int(limit), int(offset)]
        return [dict(r) for r in self._con.execute(q, args)]

    def unknown_holding(self, batch_id: str) -> list[dict[str, Any]]:
        """Rows a submit of unknown fate left that still hold the stop: a copy may be queued at the service
        (`unknown_since` set), and no evidence says it can no longer run (`unheld` unset)."""
        return [dict(r) for r in self._con.execute(
            "select * from task where batch_id = ? and unknown_since is not null and unheld is null order by idx",
            (batch_id,))]

    def counts(self, batch_id: str) -> dict[str, int]:
        out = {s: 0 for s in STATES}
        for r in self._con.execute("select state, count(*) from task where batch_id = ? group by state", (batch_id,)):
            out[str(r[0])] = int(r[1])
        return out

    @staticmethod
    def _due(c: sqlite3.Connection, at: float, campaign_id: str) -> dict[str, int]:
        """How many rows of each of a campaign's admitting batches may go out now, the oldest batch first. A row on its
        last try goes after all the others and by itself, one at a time with nothing of the campaign known to be in
        flight beside it: what dies with it then died of nothing else. Once its batch admits no more it holds back only
        another last try."""
        rows, last, busy = dict[str, int](), list[str](), False
        for bid, admits, state, last_try, n in c.execute(
                "select t.batch_id, b.state = 'admitting', t.state, t.last_try, count(*) from task t "
                "join batch b on b.id = t.batch_id where t.batch_id in (select id from batch where campaign_id = ?) "
                "and (t.state = 'in_flight' or (t.state = 'backlog' and (t.not_before is null or t.not_before <= ?))) "
                "group by t.batch_id, t.state, t.last_try order by b.created_at", (campaign_id, at)):
            if state == "in_flight":
                if last_try and admits:
                    return {}
                busy = True
            elif not admits:
                continue
            elif last_try:
                last.append(str(bid))
            else:
                rows[str(bid)] = int(n)
        return rows or ({last[0]: 1} if last and not busy else {})

    def due(self, campaign_id: str) -> dict[str, int]:
        """How many rows of each of the campaign's batches may go out now (`_due`)."""
        return self._due(self._con, time.time(), campaign_id)

    def last_try_out(self, campaign_id: str) -> tuple[str, int] | None:
        """The campaign's row (batch id, index) in flight on its last try, for which its other rows wait (`_due`)."""
        r = self._con.execute(
            "select t.batch_id, t.idx from task t join batch b on b.id = t.batch_id where t.batch_id in (select id "
            "from batch where campaign_id = ?) and t.state = 'in_flight' and t.last_try and b.state = 'admitting'",
            (campaign_id,)).fetchone()
        return None if r is None else (str(r[0]), int(r[1]))

    def only_last_tries(self, qid: str) -> bool:
        """Whether every row left in the backlog is on its last try: a batch's, or that of a campaign's batches that
        still admit."""
        r = self._con.execute("select min(last_try) from task where state = 'backlog' and batch_id in (select id from "
                              "batch where id = ? or (campaign_id = ? and state = 'admitting'))", (qid, qid)).fetchone()
        return bool(r[0])

    def fresh_tries(self, batch_id: str) -> None:
        """The batch's rows that are not settled start their count of lost tries again."""
        ended = ",".join(repr(s) for s in TERMINAL)
        with self._tx(immediate=True) as c:
            c.execute(f"update task set lost_tries = 0, last_try = 0 where batch_id = ? and state not in ({ended})",
                      (batch_id,))

    def cancel_backlog(self, batch_id: str, *, now: float | None = None) -> int:
        at = time.time() if now is None else now
        with self._tx(immediate=True) as c:
            return c.execute("update task set state = 'cancelled', settled_at = ?, settled_by = 'cancel' "
                             "where batch_id = ? and state = 'backlog'", (at, batch_id)).rowcount

    # -- interactive tasks (poll_task by Globus task id) ------------------------------------------------------------
    def record_itask(self, task_id: str, *, endpoint_id: str | None, shape: str, session_id: str,
                     result_key: str | None, state_dir: str | None, handle: str | None,
                     block_row: str | None = None, ticket: str | None = None) -> None:
        with self._tx() as c:
            c.execute("insert or replace into itask (task_id, endpoint_id, shape, session_id, result_key, state_dir, "
                      "handle, sent_at, block_row, ticket) values (?,?,?,?,?,?,?,?,?,?)",
                      (task_id, endpoint_id, shape, session_id, result_key, state_dir, handle, time.time(), block_row,
                       ticket))

    def itask_ticket(self, task_id: str, ticket: str) -> bool:
        """The node took the command, as `ticket`: on its record. False: it has none."""
        with self._tx() as c:
            return bool(c.execute("update itask set ticket = ? where task_id = ?", (ticket, task_id)).rowcount)

    def itask(self, task_id: str) -> dict[str, Any] | None:
        r = self._con.execute("select * from itask where task_id = ?", (task_id,)).fetchone()
        return None if r is None else dict(r)

    def itasks_of(self, tickets: Iterable[str], *, rows: Iterable[str]) -> list[dict[str, Any]]:
        """The commands one node took as `tickets`. Every node numbers its own from 1, so `rows` says which node: the
        ids of all the job rows that have counted its block."""
        t, r = list(tickets), list(rows)
        if not t or not r:
            return []
        return [dict(i) for i in self._con.execute(
            f"select * from itask where ticket in ({','.join('?' * len(t))}) "
            f"and block_row in ({','.join('?' * len(r))}) order by sent_at", [*t, *r])]

    def drop_itask(self, task_id: str) -> None:
        """Off the record: its own call answered for the command, so nobody has its id."""
        with self._tx() as c:
            c.execute("delete from itask where task_id = ?", (task_id,))

    # -- billed blocks a server asked for (a later server names, reuses or releases them: hpc_bridge.earlier) -------
    def record_block(self, endpoint_id: str, request: str, *, facility: str | None, entry: str | None, mep: bool,
                     scheduler: str | None, uec_hash: str | None, partition: str | None, account: str | None,
                     walltime_s: float | None, session: str, owner_host: str, owner_pid: int, owner_start: str | None,
                     owner_ns: str | None = None, owner_machine: str | None = None, nodes: int | None = None,
                     row: str | None = None, now: float | None = None) -> None:
        """A billed block request, recorded when spend is confirmed for it — before its check is sent: the endpoint,
        the block request (a node job's own row, else the config's hash), how to reach the endpoint again (the facility
        id and the catalog entry it was bound from), its terms and the server that asked. The same request asked again
        (a later server reusing the block, a facility endpoint's same config) takes the record over: its job and when it
        came up stay while the record is OPEN (the block a later server takes over is that block); a record that had
        ended is a new block's — its job and age go (review round 1: a facility endpoint's `cfg:` record re-opened with
        the ended block's job and its age, and was closed as past its walltime before the new block answered). The owner
        and terms are the new confirmation's, and it is open again. A held mark (`held`, #212) goes either way: a new
        confirmation's check is the user's yes for whatever that request starts now (review round 2: a config-keyed row
        kept a stale mark, and a later server called the legitimate block that came up held). `nodes`: how many nodes
        the block asks for (its config's nodes_per_block): what it bills an hour while held, in node-hours
        (hpc_bridge.telemetry's page); None, not known. `row`: the job row of a block that is a node job
        (hpc_bridge.counterpart_driver), by which a later server finds its job; None for a block behind Globus
        Compute."""
        at = time.time() if now is None else now
        with self._tx() as c:
            c.execute(
                "insert into block (endpoint_id, request, facility, entry, mep, scheduler, uec_hash, partition, "
                "account, walltime_s, confirmed_at, session, owner_host, owner_pid, owner_start, owner_ns, "
                "owner_machine, nodes, row) values (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?) "
                "on conflict (endpoint_id, request) do update set "
                "job = case when block.ended_at is null then block.job else null end, "
                "up_at = case when block.ended_at is null then block.up_at else null end, "
                "held = null, "
                "facility = excluded.facility, entry = coalesce(excluded.entry, block.entry), mep = excluded.mep, "
                "scheduler = coalesce(excluded.scheduler, block.scheduler), uec_hash = excluded.uec_hash, "
                "partition = excluded.partition, account = excluded.account, walltime_s = excluded.walltime_s, "
                "confirmed_at = excluded.confirmed_at, session = excluded.session, owner_host = excluded.owner_host, "
                "owner_pid = excluded.owner_pid, owner_start = excluded.owner_start, owner_ns = excluded.owner_ns, "
                "owner_machine = excluded.owner_machine, nodes = excluded.nodes, row = excluded.row, "
                "ended_at = null, ended_how = null",
                (endpoint_id, request, facility, entry, int(bool(mep)), scheduler, uec_hash, partition, account,
                 walltime_s, at, session, owner_host, owner_pid, owner_start, owner_ns, owner_machine,
                 None if nodes is None else max(1, int(nodes)), row))

    def block_up(self, endpoint_id: str, request: str, job: str, *, at: float | None = None) -> None:
        """The block asked for under `request` came up as scheduler job `job` (a check reported it). When it came up
        is kept for the job it was first seen for: a block met again keeps its age (its walltime)."""
        when = time.time() if at is None else at
        with self._tx() as c:
            c.execute("update block set up_at = case when job is ? then coalesce(up_at, ?) else ? end, job = ? "
                      "where endpoint_id = ? and request = ?", (job, when, when, job, endpoint_id, request))

    def hold_block(self, endpoint_id: str, request: str, why: str) -> None:
        """The open request's check failed on a submit that may have queued its job (`why`, #212): held — a later
        server names it and never reuses it (hpc_bridge.earlier)."""
        with self._tx() as c:
            c.execute("update block set held = ? where endpoint_id = ? and request = ? and ended_at is null",
                      (why, endpoint_id, request))

    def open_blocks(self, endpoint_id: str | None = None, *, since: float | None = None) -> list[dict[str, Any]]:
        """The block records not known to have ended (every endpoint's, or one's), oldest first. `since`: those that
        were open at any time from then on, too."""
        q, args = "select * from block where ended_at is null", tuple[Any, ...]()
        if since is not None:
            q, args = "select * from block where (ended_at is null or ended_at >= ?)", (since,)
        if endpoint_id is not None:
            q, args = q + " and endpoint_id = ?", (*args, endpoint_id)
        return [dict(r) for r in self._con.execute(q + " order by confirmed_at", args).fetchall()]

    def end_blocks(self, endpoint_id: str, requests: Iterable[str] | None = None, *, how: str,
                   now: float | None = None) -> int:
        """Close records: every open one of the endpoint, or those of `requests` — their blocks are gone (released by
        a stop, torn down, rejected, no longer in the scheduler, past their walltime)."""
        at = time.time() if now is None else now
        with self._tx() as c:
            if requests is None:
                return c.execute("update block set ended_at = ?, ended_how = ? where endpoint_id = ? and ended_at is "
                                 "null", (at, how, endpoint_id)).rowcount
            n = 0
            for r in set(requests):
                n += c.execute("update block set ended_at = ?, ended_how = ? where endpoint_id = ? and request = ? "
                               "and ended_at is null", (at, how, endpoint_id, r)).rowcount
            return n

    # -- envelopes (batch phase 2a) --------------------------------------------------------------------------------
    def add_envelope(self, envelope_id: str, *, facility: str | None, account: str | None, unit: str, cap: float,
                     deadline: float, approved_by: str, owner: Owner, endpoint_id: str | None = None,
                     max_jobs: int | None = None, max_nodes_per_block: int | None = None,
                     accounts: Iterable[str] | None = None, partitions: Iterable[str] | None = None,
                     at_deadline: str = "drain", site_backstop: str | None = None,
                     ceiling: float | None = None, now: float | None = None,
                     max_concurrent_blocks: int | None = None, ceiling_unit: str | None = None,
                     opened_for: str | None = None) -> str:
        """Open an envelope. With `ceiling` (HPC_BRIDGE_ENVELOPE_MAX, counting `ceiling_unit`) the sum of the open caps
        is checked in the SAME BEGIN IMMEDIATE transaction as the insert, on every account it admits, and never across
        units (`EnvelopeCeiling`). `opened_for` "block": the budget a compute block's own yes opens."""
        at = time.time() if now is None else now
        with self._tx(immediate=True) as c:
            _ceiling_check(c, facility=facility, accounts=list(accounts or []) or [account or ""], cap=cap, unit=unit,
                           ceiling=ceiling, ceiling_unit=ceiling_unit)
            c.execute("insert into envelope (id, created_at, facility, endpoint_id, account, unit, cap, max_jobs, "
                      "max_nodes_per_block, accounts, partitions, deadline, at_deadline, site_backstop, approved_by, "
                      "approved_at, owner_host, owner_pid, owner_start, state, max_concurrent_blocks, opened_for) "
                      "values (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,'open',?,?)",
                      (envelope_id, at, facility, endpoint_id, account, unit, float(cap), max_jobs, max_nodes_per_block,
                       json.dumps(list(accounts or [])), json.dumps(list(partitions or [])), float(deadline),
                       at_deadline, site_backstop, approved_by, at, owner.host, owner.pid, owner.started,
                       max_concurrent_blocks, opened_for))
            c.execute("insert into event (at, batch_id, kind, data) values (?,?,?,?)",
                      (at, envelope_id, "envelope.open", json.dumps({"cap": cap, "by": approved_by})))
        return envelope_id

    def envelope_held(self, envelope_id: str) -> float:
        """What the envelope holds now, read from its job rows (`envelope_hold`: each job's `job_hold`, plus the
        unledgered jobs the meter counted) — never the spent / committed columns only a tick writes."""
        return envelope_hold(self._con, envelope_id)[0]

    def envelope(self, envelope_id: str) -> dict[str, Any] | None:
        r = self._con.execute("select * from envelope where id = ?", (envelope_id,)).fetchone()
        return None if r is None else dict(r)

    def envelopes(self, *, facility: str | None = None, states: Iterable[str] | None = None) -> list[dict[str, Any]]:
        q, args = "select * from envelope where 1=1", list[Any]()
        if facility is not None:
            q += " and facility = ?"
            args.append(facility)
        if states is not None:
            st = list(states)
            q += f" and state in ({','.join('?' * len(st))})"
            args += st
        return [dict(r) for r in self._con.execute(q + " order by created_at", args)]

    def update_envelope(self, envelope_id: str, **fields: Any) -> None:
        if not fields:
            return
        cols = ", ".join(f"{k} = ?" for k in fields)
        with self._tx(immediate=True) as c:
            c.execute(f"update envelope set {cols} where id = ?", (*fields.values(), envelope_id))

    def exhaust_envelope(self, envelope_id: str) -> None:
        """Mark an `open` envelope `exhausted`: what it holds is at its cap. One draining or closed meanwhile (another
        call's cancel or stop) stays so: it never admits again, which counting it at its hold rests on
        (`ceiling_share`)."""
        with self._tx(immediate=True) as c:
            c.execute("update envelope set state = 'exhausted' where id = ? and state = 'open'", (envelope_id,))

    def set_cap(self, envelope_id: str, cap: float, *, ceiling: float | None = None,
                ceiling_unit: str | None = None) -> None:
        """The user's yes to a new cap, checked against the ceiling in the same transaction. That cap is theirs whole:
        no part of it is a block's any more (`_whole_cap`)."""
        with self._tx(immediate=True) as c:
            r = c.execute("select * from envelope where id = ?", (envelope_id,)).fetchone()
            if r is None:
                raise EnvelopeClosed(f"no envelope {envelope_id}")
            e = dict(r)
            _ceiling_check(c, facility=e["facility"], accounts=envelope_accounts(e), cap=cap, unit=str(e["unit"]),
                           ceiling=ceiling, ceiling_unit=ceiling_unit, except_id=envelope_id)
            c.execute("update envelope set cap = ? where id = ?", (float(cap), envelope_id))
            _whole_cap(c, envelope_id)

    def rebind_envelope(self, envelope_id: str, *, session: str, owner: Owner, cap: float | None = None,
                        ceiling: float | None = None, now: float | None = None,
                        ceiling_unit: str | None = None) -> None:
        """The user's yes in a later session: the envelope is this session's from now on (its cap raised or lowered
        when the yes named one, within the ceiling)."""
        at = time.time() if now is None else now
        with self._tx(immediate=True) as c:
            if cap is None:   # taken over at its own cap: never at one that is not a finite number
                r = c.execute("select * from envelope where id = ?", (envelope_id,)).fetchone()
                if r is not None and not math.isfinite(float(r["cap"])):
                    raise EnvelopeClosed(_cap_not_finite(dict(r)))
            if cap is not None:
                r = c.execute("select * from envelope where id = ?", (envelope_id,)).fetchone()
                if r is not None:
                    e = dict(r)
                    _ceiling_check(c, facility=e["facility"], accounts=envelope_accounts(e), cap=cap,
                                   unit=str(e["unit"]), ceiling=ceiling, ceiling_unit=ceiling_unit,
                                   except_id=envelope_id)
            c.execute("update envelope set approved_by = ?, approved_at = ?, owner_host = ?, owner_pid = ?, "
                      "owner_start = ?, cap = coalesce(?, cap) where id = ?",
                      (session, at, owner.host, owner.pid, owner.started, cap, envelope_id))
            if cap is not None:
                _whole_cap(c, envelope_id)
            c.execute("insert into event (at, batch_id, kind, data) values (?,?,?,?)",
                      (at, envelope_id, "envelope.rebind", json.dumps({"by": session, "cap": cap})))

    def envelope_owner(self, e: dict[str, Any]) -> Owner:
        return Owner(str(e.get("owner_host") or ""), int(e.get("owner_pid") or 0), e.get("owner_start"))

    def excluded_jobs(self, envelope_id: str) -> list[str]:
        e = self.envelope(envelope_id)
        return list(json.loads((e or {}).get("excluded") or "[]"))

    def exclude_jobs(self, envelope_id: str, native_ids: Iterable[str]) -> list[str]:
        """The user said these jobs are theirs, not hpc-bridge's: the meter never counts them against the envelope
        again."""
        with self._tx(immediate=True) as c:
            r = c.execute("select excluded from envelope where id = ?", (envelope_id,)).fetchone()
            have = list(json.loads((r[0] if r else None) or "[]"))
            have += [str(n) for n in native_ids if str(n) not in have]
            c.execute("update envelope set excluded = ? where id = ?", (json.dumps(have), envelope_id))
            c.execute("insert into event (at, batch_id, kind, data) values (?,?,?,?)",
                      (time.time(), envelope_id, "envelope.exclude", json.dumps(have)))
        return have

    def ceiling_share(self, e: dict[str, Any]) -> float:
        """`ceiling_share` read now (outside a transaction: the one that opens or widens checks it again)."""
        return ceiling_share(self._con, e)

    def reserve_job(self, envelope_id: str, job_id: str, *, session: str, worst_case: float, tasks: int = 1,
                    nodes: int = 1, account: str | None = None, partition: str | None = None,
                    source: str = "submit_job", native_id: str | None = None, state: str = "reserved",
                    ignore_owner: bool = False, now: float | None = None, blocks: int | None = None,
                    limit_blocks: int | None = None, raise_cap: bool = False, ceiling: float | None = None,
                    ceiling_unit: str | None = None, max_nodes: int | None = None, max_jobs: int | None = None,
                    **fields: Any) -> dict[str, Any]:
        """THE admission point of an envelope: in one BEGIN IMMEDIATE transaction, check that the envelope admits (open,
        this session's, before its deadline), that the job passes its dimensions, and that what it holds plus this
        job's worst case stays within the cap — then insert the job, holding its worst case. `ignore_owner`: an adopted
        job the user already said yes to in a session that is gone (the held-job repair). `blocks` (batch phase 3a, a
        campaign's reservation): its pool's max_blocks, which with the envelope's other live campaign reservations stays
        within the envelope's max_concurrent_blocks — lowered by the call's `limit_blocks`, never raised. `max_nodes`
        and `max_jobs` (a swarm's job, by its signed terms): the most nodes that the envelope's jobs which are not over
        hold at once, and the most jobs it ever has (one the scheduler refused, or never got, is none). A worst case
        that is not a finite number is never reserved (ValueError): a -inf would make the envelope's hold -inf, room
        for everything after it. `raise_cap` (a compute block's own yes, the user's D2): a worst case the cap has no
        room for raises the cap in this same transaction (`_raise_cap`: within `ceiling`, else EnvelopeCeiling) and is
        then admitted; the job's row keeps what it added (`cap_added`: `drop_reservation` takes it back, and
        `_return_unspent` what the block did not bill of it). A budget of compute blocks alone (`opened_for`) then lasts
        at least as long as the block's own `deadline` (a field of its row): each block is its own yes's, never cut
        short because the budget was opened for an earlier one. One approved for jobs or campaigns keeps its own."""
        if not math.isfinite(float(worst_case)):
            raise ValueError(f"a job's worst case must be a finite number, not {worst_case!r}: nothing was reserved")
        at = time.time() if now is None else now
        with self._tx(immediate=True) as c:
            r = c.execute("select * from envelope where id = ?", (envelope_id,)).fetchone()
            if r is None:
                raise EnvelopeClosed(f"no envelope {envelope_id}")
            e = dict(r)
            if not ignore_owner:
                if e["state"] not in ENVELOPE_ADMITTING:
                    raise EnvelopeClosed(f"envelope {envelope_id} is {e['state']}: it admits nothing more")
                if e["approved_by"] != session:
                    raise EnvelopeNotOwned(f"envelope {envelope_id} was approved by another session")
                if float(e["deadline"]) <= at:
                    raise EnvelopeClosed(f"envelope {envelope_id} is past its deadline")
                if not math.isfinite(float(e["cap"])):   # main's cap-raise yes could store inf: it bounds nothing
                    raise EnvelopeClosed(_cap_not_finite(e))
                # (a swarm's envelope is open until the last of its jobs is gone; a closing swarm gets no other job)
                if source == "swarm" and (sw := c.execute("select id, state from swarm where envelope_id = ? and state "
                                                          "!= 'open'", (envelope_id,)).fetchone()) is not None:
                    raise EnvelopeClosed(f"swarm {sw['id']} is {sw['state']}: it admits nothing more")
            accounts = json.loads(e.get("accounts") or "[]")
            partitions = json.loads(e.get("partitions") or "[]")
            if accounts and (account or "") not in accounts and not ignore_owner:
                raise EnvelopeLimit(f"account {account!r} is not one the envelope allows ({', '.join(accounts)})")
            if partitions and partition and partition not in partitions and not ignore_owner:
                raise EnvelopeLimit(f"partition {partition!r} is not one the envelope allows ({', '.join(partitions)})")
            if e.get("max_nodes_per_block") and nodes > int(e["max_nodes_per_block"]) and not ignore_owner:
                raise EnvelopeLimit(f"{nodes} nodes is over the envelope's max_nodes_per_block "
                                    f"{int(e['max_nodes_per_block'])}")
            held, admitted = envelope_hold(c, envelope_id)
            mcb = [int(v) for v in (e.get("max_concurrent_blocks"), limit_blocks) if v]
            if blocks and mcb and not ignore_owner:
                live = ",".join(repr(s) for s in JOB_LIVE)
                r2 = c.execute("select coalesce(sum(blocks), 0) from job where envelope_id = ? and source = 'campaign' "
                               f"and state in ({live})", (envelope_id,)).fetchone()
                out = int(r2[0] or 0)
                if out + int(blocks) > min(mcb):
                    raise EnvelopeLimit(f"its campaigns hold up to {out} block(s) at once and this pool asks for "
                                        f"{int(blocks)} more, over the envelope's max_concurrent_blocks {min(mcb)}")
            if e.get("max_jobs") and admitted + tasks > int(e["max_jobs"]) and not ignore_owner:
                raise EnvelopeLimit(f"{tasks} task(s) would make {admitted + tasks}, over the envelope's max_jobs "
                                    f"{int(e['max_jobs'])}")
            if max_nodes is not None and max_jobs is not None:
                self._swarm_room(c, envelope_id, nodes, max_nodes=max_nodes, max_jobs=max_jobs)
            cap = float(e["cap"])
            fits = held + float(worst_case) <= cap + 1e-9   # fails closed: NaN does not fit
            if raise_cap and math.isfinite(held):
                if not fits:
                    raised = _raise_cap(c, e, held, float(worst_case), ceiling=ceiling, ceiling_unit=ceiling_unit)
                    fields["cap_added"], fits = raised - cap, True
                elif e["opened_for"] == "block":   # it counts what it holds there, so its room is checked as it is used
                    _ceiling_check(c, facility=e["facility"], accounts=envelope_accounts(e),
                                   cap=held + float(worst_case), unit=str(e["unit"]), ceiling=ceiling,
                                   ceiling_unit=ceiling_unit, except_id=e["id"])
            if not fits and not ignore_owner:
                raise EnvelopeExhausted(f"{held:g} of {cap:g} is held; this job needs {float(worst_case):g}",
                                        held=held, need=float(worst_case), cap=cap)
            if e["state"] == "exhausted" and not ignore_owner:
                c.execute("update envelope set state = 'open' where id = ?", (envelope_id,))
            until = float(fields.get("deadline") or 0.0)
            if raise_cap and e["opened_for"] == "block" and until > float(e["deadline"]):
                c.execute("update envelope set deadline = ? where id = ?", (until, envelope_id))
                c.execute("insert into event (at, batch_id, kind, data) values (?,?,?,?)",
                          (at, envelope_id, "envelope.extend", json.dumps({"deadline": until, "was": e["deadline"]})))
            cols = {"id": job_id, "envelope_id": envelope_id, "created_at": at, "source": source,
                    "native_id": native_id, "approved_by": session, "partition": partition, "account": account,
                    "nodes": nodes, "tasks": tasks, "worst_case": float(worst_case), "state": state, **fields}
            if blocks:
                cols["blocks"] = int(blocks)
            names = ", ".join(cols)
            c.execute(f"insert into job ({names}) values ({','.join('?' * len(cols))})", tuple(cols.values()))
            c.execute("insert into event (at, batch_id, kind, data) values (?,?,?,?)",
                      (at, envelope_id, "job.reserve", json.dumps({"job": job_id, "worst_case": worst_case,
                                                                   "held_before": held})))
            return cols

    # what a campaign pool's block has as its campaign's reservation does, unless `reserve_block` is told otherwise
    _AS_ITS_CAMPAIGN = ("session_id", "partition", "account", "rate", "min_charge_h", "own_unit",
                        "own_rate", "whole_node", "node_gpus", "cores", "memory_gb", "gpus", "deadline")

    def reserve_block(self, campaign_id: str, job_id: str, *, session: str, worst_case: float,
                      now: float | None = None, **fields: Any) -> dict[str, Any]:
        """THE admission point of a campaign pool's block: in one BEGIN IMMEDIATE transaction, check that the campaign
        is open, this session's and before its deadline (CampaignNotOpen), its config not retired (RetiredConfig), its
        envelope admitting (CampaignNotOpen) and before its own deadline (EnvelopeClosed), that fewer than the pool's
        `max_blocks` of its blocks can still bill — a submit of unknown fate can — (EnvelopeLimit), and that what its
        blocks hold plus this one's worst case stays within the campaign's worst case (EnvelopeExhausted, with those
        figures). Then the row is inserted, `reserved`, before anything is submitted: source `campaign_block`, its
        campaign's reservation named (`campaign_job`).

        The envelope holds as much after it as before: the campaign's yes already reserved its worst case, and this
        block takes its part of it (`job_hold`), so neither the envelope's cap nor its counts of jobs and blocks are
        asked again. A block no submit came of is `refused` (`drop_reservation`, `move_job`), which gives its part
        back; any other end keeps what it holds until it is read. `fields`: the row's other columns; those of
        `_AS_ITS_CAMPAIGN`, its nodes, walltime and endpoint are its campaign's where not given."""
        need = float(worst_case)
        if not math.isfinite(need):
            raise ValueError(f"a block's worst case must be a finite number, not {worst_case!r}: nothing was reserved")
        at = time.time() if now is None else now
        with self._tx(immediate=True) as c:
            camp = c.execute("select * from campaign where id = ?", (campaign_id,)).fetchone()
            if camp is None or camp["state"] != "open" or camp["session"] != session:
                raise CampaignNotOpen(str(camp["state"]) if camp is not None else "unknown")
            if float(camp["deadline"]) <= at:
                raise CampaignNotOpen("past its deadline")
            if c.execute("select 1 from retired where endpoint_id = ? and uec_hash = ?",
                         (camp["endpoint_id"] or "", camp["uec_hash"])).fetchone() is not None:
                raise RetiredConfig(f"the campaign's config {camp['uec_hash']} was retired")
            whole = c.execute("select * from job where id = ? and source = 'campaign'", (camp["job_id"],)).fetchone()
            if whole is None or whole["state"] not in JOB_LIVE:
                raise CampaignNotOpen("its reservation is settled" if whole is not None else "it has no reservation")
            env = c.execute("select * from envelope where id = ?", (whole["envelope_id"],)).fetchone()
            if env is None or env["state"] not in ENVELOPE_ADMITTING:
                raise CampaignNotOpen(f"its envelope is {env['state'] if env is not None else 'unknown'}")
            if float(env["deadline"]) <= at:
                raise EnvelopeClosed(f"envelope {env['id']} is past its deadline")
            blocks = [dict(r) for r in c.execute("select * from job where campaign_job = ?", (whole["id"],))]
            live = sum(1 for j in blocks if j["state"] in JOB_LIVE)
            if live >= int(camp["max_blocks"]):
                raise EnvelopeLimit(f"{live} of the campaign's blocks can still bill, and its pool may have "
                                    f"{int(camp['max_blocks'])} at once")
            held, cap = sum(job_hold(j) for j in blocks), float(whole["worst_case"])
            if not held + need <= cap + 1e-9:   # fails closed: NaN does not fit
                raise EnvelopeExhausted(f"the campaign's blocks hold {held:g} of its worst case of {cap:g}; this one "
                                        f"needs {need:g}", held=held, need=need, cap=cap)
            cols = {"id": job_id, "envelope_id": whole["envelope_id"], "created_at": at, "source": "campaign_block",
                    "campaign_job": whole["id"], "approved_by": session, "tasks": 1, "worst_case": need,
                    "state": "reserved", "nodes": camp["nodes"], "walltime_s": camp["walltime_s"],
                    "endpoint_id": camp["endpoint_id"], "scheduler": camp["scheduler"],
                    **{k: whole[k] for k in self._AS_ITS_CAMPAIGN}, **fields}
            names = ", ".join(cols)
            c.execute(f"insert into job ({names}) values ({','.join('?' * len(cols))})", tuple(cols.values()))
            _count_blocks(c, job_id)
            c.execute("insert into event (at, batch_id, kind, data) values (?,?,?,?)",
                      (at, whole["envelope_id"], "job.reserve", json.dumps({"job": job_id, "worst_case": need,
                                                                            "held_before": held})))
            return cols

    def campaign_blocks(self, campaign_id: str, *, states: Iterable[str] | None = None) -> list[dict[str, Any]]:
        """The rows of a campaign's own blocks (`reserve_block`), oldest first: every one it ever reserved, or those in
        `states`. None for a pool whose blocks have no rows (its reservation stands for them all)."""
        q, args = f"{self._JOB} where campaign_job = (select job_id from campaign where id = ?)", [campaign_id]
        if states is not None:
            st = list(states)
            q += f" and state in ({','.join('?' * len(st))})"
            args += st
        return [dict(r) for r in self._con.execute(q + " order by created_at", args)]

    def campaign_of_block(self, job: Mapping[str, Any]) -> dict[str, Any] | None:
        """The campaign whose pool's block row `job` is; None for any other row."""
        if job.get("campaign_job") is None:
            return None
        r = self._con.execute("select * from campaign where job_id = ?", (job["campaign_job"],)).fetchone()
        return None if r is None else dict(r)

    def drop_reservation(self, job_id: str, *, reason: str) -> None:
        """A compute block's reservation no block came of — its yes was not recorded, or the scheduler refused its
        submission: refused, so it holds nothing, and what its yes added to the cap goes with it (`_return_unspent`).
        A block budget (`opened_for`) left with nothing in it is closed."""
        with self._tx(immediate=True) as c:
            r = c.execute("select * from job where id = ?", (job_id,)).fetchone()
            if r is not None and r["state"] in JOB_LIVE:
                _refuse(c, r, reason)

    # what a row says of its scheduler job, which the row that counts that job from then on takes over
    _OF_ITS_JOB = ("native_id", "mailbox", "lead_agent", "lead_started_at", "script_path", "script_hash", "state",
                   "sched_state", "reason", "live_seen_at", "listed_at", "run_started_at", "run_counted_s", "limit_s",
                   "deadline", "whole_node", "no_requeue", "charged", "committed", "meter_source")

    def take_over_job(self, earlier: str, row: str, *, reason: str) -> bool:
        """The scheduler job of row `earlier` is counted on `row` from now on, whole, and on that one alone: `row`, the
        reservation of a yes no job came of, gets all that is known of it, and `earlier` is refused, `reason` said. One
        transaction does both or neither, so no job is ever on two live rows or on none. False, and nothing is written,
        where `earlier` has no job that may still bill, or `row` is no such reservation."""
        with self._tx(immediate=True) as c:
            was, new = (c.execute("select * from job where id = ?", (i,)).fetchone() for i in (earlier, row))
            if was is None or was["state"] not in JOB_LIVE or not was["native_id"]:
                return False
            if new is None or new["state"] != "reserved" or new["native_id"]:
                return False
            c.execute(f"update job set {', '.join(f'{k} = ?' for k in self._OF_ITS_JOB)} where id = ?",
                      (*(was[k] for k in self._OF_ITS_JOB), row))
            _count_blocks(c, row)
            _refuse(c, was, reason)
            return True

    # what `meter.billed` and the session's bill (hpc_bridge.spend_view) read of a job's row. The bill is read at every
    # answer, and a job has 67 columns: a column either reads and this lacks would count as unset there.
    # tests/test_spend_view.py bills a row of each kind and fails for such a column: a new kind of row goes there too.
    _BILL_COLUMNS = ("id", "source", "state", "meter_source", "charged", "committed", "worst_case", "blocks_held",
                     "metered_at", "ended_at", "released_at", "started_at", "run_started_at", "run_counted_s",
                     "array_counts", "native_id", "mailbox", "clock_h", "clock_at", "rate", "min_charge_h",
                     "walltime_s", "limit_s", "tasks", "nodes", "own_unit", "own_rate")

    def session_rows(self, session: str, swarms: Iterable[str] = ()) -> list[dict[str, Any]]:
        """Every row the session's own yeses made (its compute blocks, jobs and campaigns) and those of the swarms
        named, oldest first: what `session_spend` sums of each (`_BILL_COLUMNS`), its envelope's unit and facility."""
        ids = [session, *swarms]
        return _dicts(self._con.execute(
            f"select {', '.join(f'job.{c}' for c in self._BILL_COLUMNS)}, envelope.unit as unit, "
            "envelope.facility as facility from job join envelope on envelope.id = job.envelope_id "
            f"where job.approved_by in ({','.join('?' * len(ids))}) and job.state != 'refused' "
            "order by job.created_at, job.rowid", ids))

    def swarms_of_pid(self, pid: int) -> list[dict[str, Any]]:
        """The swarms a process `pid` runs or ran, open or closed: whose each is."""
        return _dicts(self._con.execute("select id, owner_host, owner_start from swarm where owner_pid = ?", (pid,)))

    # a job's unit is its envelope's (billing units; node-hours on a PBS queue with no charge weights,
    # resources.node_hours)
    _JOB = "select job.*, (select unit from envelope where envelope.id = job.envelope_id) as unit from job"

    def job(self, job_id: str) -> dict[str, Any] | None:
        return next(iter(_dicts(self._con.execute(f"{self._JOB} where id = ?", (job_id,)))), None)

    def jobs(self, *, envelope_id: str | None = None, envelope_ids: Iterable[str] | None = None,
             states: Iterable[str] | None = None, led: bool = False) -> list[dict[str, Any]]:
        """`led`: only those with a node program whose lead is known, with the mailbox it writes to."""
        q, args = f"{self._JOB} where 1=1", list[Any]()
        if led:
            q += " and mailbox is not null and lead_agent is not null"
        if envelope_id is not None:
            q += " and envelope_id = ?"
            args.append(envelope_id)
        if envelope_ids is not None:
            ids = list(envelope_ids)
            q += f" and envelope_id in ({','.join('?' * len(ids)) or 'null'})"
            args += ids
        if states is not None:
            st = list(states)
            q += f" and state in ({','.join('?' * len(st))})"
            args += st
        return _dicts(self._con.execute(q + " order by created_at", args))

    def update_job(self, job_id: str, **fields: Any) -> None:
        if not fields:
            return
        cols = ", ".join(f"{k} = ?" for k in fields)
        with self._tx(immediate=True) as c:
            c.execute(f"update job set {cols} where id = ?", (*fields.values(), job_id))
            _count_blocks(c, job_id)
            if "state" in fields or "charged" in fields:
                _return_unspent(c, job_id)

    def move_job(self, job_id: str, *, only_from: Iterable[str], unless_cancel: bool = False,
                 while_admitting: bool = False, **fields: Any) -> bool:
        """Move a job's row only from `only_from` states (and, with `unless_cancel`, only if no stop or cancel asked
        for it meanwhile; with `while_admitting`, only while its envelope still admits — a stop closes it first) — one
        transaction, so a stop and an admission cannot both win. Returns whether it moved."""
        st = list(only_from)
        cols = ", ".join(f"{k} = ?" for k in fields)
        q = f"update job set {cols} where id = ? and state in ({','.join('?' * len(st))})"
        if unless_cancel:
            q += " and coalesce(cancel_requested, 0) = 0"
        if while_admitting:
            q += (" and exists (select 1 from envelope where envelope.id = job.envelope_id and envelope.state in "
                  f"({','.join(repr(s) for s in ENVELOPE_ADMITTING)}))")
        with self._tx(immediate=True) as c:
            moved = c.execute(q, (*fields.values(), job_id, *st)).rowcount == 1
            _count_blocks(c, job_id)
            return moved

    # -- hand submits in flight (D2): what a reconciliation needs, whatever the command's outcome ----------------
    def add_hand(self, token: str, *, envelope_id: str, facility: str | None, session: str, mark_path: str,
                 now: float | None = None) -> None:
        """An approved hand submit, recorded before its command is sent (the `shim_dir` and `before` columns are left
        from the hold design D2's round 3 removed: always empty)."""
        with self._tx() as c:
            c.execute("insert into hand (token, envelope_id, facility, session, mark_path, shim_dir, before, "
                      "created_at, state) values (?,?,?,?,?,'','[]',?,'open')",
                      (token, envelope_id, facility, session, mark_path, time.time() if now is None else now))

    def hands(self, *, facility: str | None = None, states: Iterable[str] = ("open",)) -> list[dict[str, Any]]:
        st = list(states)
        q, args = f"select * from hand where state in ({','.join('?' * len(st))})", list[Any](st)
        if facility is not None:
            q += " and facility is ?"
            args.append(facility)
        return [dict(r) for r in self._con.execute(q + " order by created_at", args)]

    def update_hand(self, token: str, **fields: Any) -> None:
        if not fields:
            return
        cols = ", ".join(f"{k} = ?" for k in fields)
        with self._tx() as c:
            c.execute(f"update hand set {cols} where token = ?", (*fields.values(), token))

    def meter_reading(self, envelope_id: str, *, source: str, spent: float, committed: float,
                      unledgered: list[dict[str, Any]], detail: dict[str, Any], now: float | None = None) -> None:
        at = time.time() if now is None else now
        with self._tx() as c:
            c.execute("insert into meter_reading (at, envelope_id, source, spent, committed, unledgered, detail) "
                      "values (?,?,?,?,?,?,?)", (at, envelope_id, source, spent, committed, json.dumps(unledgered),
                                                 json.dumps(detail, default=str)))

    # -- events ----------------------------------------------------------------------------------------------------
    # -- campaigns (batch phase 3a: hpc_bridge.work_queue) -------------------------------------------------------------
    def add_campaign(self, campaign_id: str, *, facility: str | None, endpoint_id: str | None, scheduler: str,
                     session: str, owner: Owner, uec: dict[str, Any], uec_hash: str, pool: dict[str, Any],
                     terms: dict[str, Any], task_walltime_s: float, walltime_s: float, max_blocks: int, nodes: int,
                     workers_per_node: int | None, drain_period_s: float, max_idletime_s: float, deadline: float,
                     at_deadline: str, envelope_id: str | None, job_id: str | None, block_request: int,
                     backend: str | None = None, untied: bool = False, now: float | None = None) -> str:
        """Record a campaign as its open fixes it: its pool's wire config and the block request that makes its user
        endpoint its own, its numbers and terms, its envelope and the reservation there; `open`, this session's.
        `backend`: the kind of pool it runs on, by name. `untied`: the pool's blocks go on when the endpoint it was
        opened on is torn down."""
        at = time.time() if now is None else now
        with self._tx(immediate=True) as c:
            c.execute("insert into campaign (id, created_at, facility, endpoint_id, scheduler, session, envelope_id, "
                      "job_id, token, uec, uec_hash, pool, terms, task_walltime_s, walltime_s, max_blocks, nodes, "
                      "workers_per_node, drain_period_s, max_idletime_s, deadline, at_deadline, state, owner_host, "
                      "owner_pid, owner_start, heartbeat, backend, untied) values "
                      "(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,'open',?,?,?,?,?,?)",
                      (campaign_id, at, facility, endpoint_id, scheduler, session, envelope_id, job_id,
                       int(block_request), json.dumps(uec, sort_keys=True, default=str), uec_hash,
                       json.dumps(pool, default=str), json.dumps(terms, default=str), float(task_walltime_s),
                       float(walltime_s), int(max_blocks), int(nodes), workers_per_node, float(drain_period_s),
                       float(max_idletime_s), float(deadline), at_deadline, owner.host, owner.pid, owner.started, at,
                       backend, int(untied)))
            c.execute("insert into event (at, batch_id, kind, data) values (?,?,?,?)",
                      (at, campaign_id, "campaign.open", json.dumps({"max_blocks": max_blocks, "uec": uec_hash})))
        return campaign_id

    def campaign(self, campaign_id: str) -> dict[str, Any] | None:
        r = self._con.execute("select * from campaign where id = ?", (campaign_id,)).fetchone()
        return None if r is None else dict(r)

    def campaigns(self, *, endpoint_id: str | None = None, states: Iterable[str] | None = None,
                  envelope_id: str | None = None) -> list[dict[str, Any]]:
        q, args = "select * from campaign where 1=1", list[Any]()
        if endpoint_id is not None:
            q += " and endpoint_id = ?"
            args.append(endpoint_id)
        if envelope_id is not None:
            q += " and envelope_id = ?"
            args.append(envelope_id)
        if states is not None:
            st = list(states)
            q += f" and state in ({','.join('?' * len(st))})"
            args += st
        return [dict(r) for r in self._con.execute(q + " order by created_at", args)]

    def update_campaign(self, campaign_id: str, **fields: Any) -> None:
        if not fields:
            return
        cols = ", ".join(f"{k} = ?" for k in fields)
        with self._tx(immediate=True) as c:
            c.execute(f"update campaign set {cols} where id = ?", (*fields.values(), campaign_id))

    def campaign_batches(self, campaign_id: str) -> list[dict[str, Any]]:
        return [dict(r) for r in self._con.execute("select * from batch where campaign_id = ? order by created_at",
                                                    (campaign_id,))]

    def campaign_counts(self, campaign_id: str) -> dict[str, int]:
        """Every row of the campaign's batches, by state."""
        out = {s: 0 for s in STATES}
        for r in self._con.execute("select t.state, count(*) from task t join batch b on b.id = t.batch_id where "
                                   "b.campaign_id = ? group by t.state", (campaign_id,)):
            out[str(r[0])] = int(r[1])
        return out

    @staticmethod
    def _chunks_out(c: sqlite3.Connection, campaign_id: str) -> int:
        holding = ",".join(repr(s) for s in HOLDING)
        r = c.execute("select count(distinct t.chunk) from task t join batch b on b.id = t.batch_id where "
                      f"b.campaign_id = ? and t.state in ({holding}) and t.chunk is not null",
                      (campaign_id,)).fetchone()
        return int(r[0] or 0)

    def chunks_out(self, campaign_id: str) -> int:
        """The campaign's tasks out now: the distinct chunks whose rows still hold a slot of its window."""
        return self._chunks_out(self._con, campaign_id)

    def reserve_chunk(self, campaign_id: str, batch_id: str, owner: Owner, n: int, *, window: int, chunk: str,
                      uec_hash: str, endpoint_id: str | None, session: str,
                      now: float | None = None) -> list[TaskRow]:
        """THE admission point of a campaign: in ONE BEGIN IMMEDIATE transaction, check that the campaign is open and
        this session's, that its config was not retired (a stop, an abort), and that its window has a free task —
        then move up to `n` backlog rows of `batch_id` that may go now (`_due`) to in_flight as one chunk, each with
        its next attempt."""
        at = time.time() if now is None else now
        with self._tx(immediate=True) as c:
            camp = c.execute("select state, session, envelope_id from campaign where id = ?",
                             (campaign_id,)).fetchone()
            if camp is None or camp["state"] != "open" or camp["session"] != session:
                raise CampaignNotOpen(str(camp["state"]) if camp is not None else "unknown")
            env = c.execute("select state from envelope where id = ?", (camp["envelope_id"],)).fetchone()
            if env is not None and env["state"] not in ENVELOPE_ADMITTING:   # review round 1: the envelope governs
                raise CampaignNotOpen(f"its envelope is {env['state']}")
            if c.execute("select 1 from retired where endpoint_id = ? and uec_hash = ?",
                         (endpoint_id or "", uec_hash)).fetchone() is not None:
                raise RetiredConfig(f"the campaign's config {uec_hash} was retired")
            if self._chunks_out(c, campaign_id) >= max(1, int(window)):
                return []
            n = min(max(1, int(n)), self._due(c, at, campaign_id).get(batch_id, 0))
            rows = c.execute("select idx, row_json, attempt from task where batch_id = ? and state = 'backlog' and "
                             "(not_before is null or not_before <= ?) order by last_try, idx limit ?",
                             (batch_id, at, n)).fetchall()
            got: list[TaskRow] = []
            for r in rows:
                att = int(r["attempt"] or 0) + 1
                c.execute("update task set state = 'in_flight', attempt = ?, admitted_at = ?, task_id = null, "
                          "started_at = null, sent_uec = ?, chunk = ?, not_before = null, sent_host = ?, sent_pid = ?, "
                          "sent_start = ? where batch_id = ? and idx = ?",
                          (att, at, uec_hash, chunk, owner.host, owner.pid, owner.started, batch_id, r["idx"]))
                got.append(TaskRow(batch_id, int(r["idx"]), json.loads(r["row_json"]), att, "in_flight"))
            return got

    def unsend(self, batch_id: str, index: int, attempt: int, *, state: str = "backlog") -> bool:
        """A row of a chunk that never started (its task never ran it, or was never sent): back to `state` (the
        backlog; `cancelled` once its batch is), its attempt given back — no attempt directory was ever claimed."""
        with self._tx(immediate=True) as c:
            if state == "backlog":
                q = ("update task set state = 'backlog', attempt = attempt - 1, chunk = null, task_id = null, "
                     "admitted_at = null where batch_id = ? and idx = ? and attempt = ? and state in "
                     f"({','.join(repr(s) for s in HOLDING)})")
                return c.execute(q, (batch_id, index, attempt)).rowcount == 1
            q = ("update task set state = ?, settled_at = ?, settled_by = 'cancel' where batch_id = ? and idx = ? "
                 f"and attempt = ? and state in ({','.join(repr(s) for s in HOLDING)})")
            return c.execute(q, (state, time.time(), batch_id, index, attempt)).rowcount == 1

    def chunk_rows(self, chunk: str) -> list[dict[str, Any]]:
        return [dict(r) for r in self._con.execute("select * from task where chunk = ? order by idx", (chunk,))]

    def campaign_holding(self, campaign_id: str) -> list[dict[str, Any]]:
        """The campaign's rows that hold a slot now (in flight, of unknown fate, presumed lost)."""
        holding = ",".join(repr(s) for s in HOLDING)
        return [dict(r) for r in self._con.execute(
            "select t.* from task t join batch b on b.id = t.batch_id where b.campaign_id = ? and "
            f"t.state in ({holding}) order by t.batch_id, t.idx", (campaign_id,))]

    def nproc_by_block(self, *, campaign_id: str | None = None,
                       batch_id: str | None = None) -> list[tuple[str | None, int | None, int, float | None]]:
        """The fewest CPUs a row saw at its start (`nproc`), per block (its job) and the workers its block ran
        (PARSL_WORKER_COUNT), over one batch's rows, else a campaign's: (job_id, workers, min nproc, the latest start of
        a row there). One aggregate, never the rows: a campaign's status reads it on every call
        (work_queue._short_words). By the task table's own key (batch_id) — a campaign's batches as a subquery — so it
        searches the campaign's rows, never scans the ledger's whole history (review round 2: `batch.campaign_id` has
        no index, and a join on it scanned every task row ever held)."""
        where, arg = (("t.batch_id = ?", batch_id) if batch_id is not None else
                      ("t.batch_id in (select id from batch where campaign_id = ?)", campaign_id))
        return [(r[0], r[1], int(r[2]), r[3]) for r in self._con.execute(
            "select t.job_id, t.workers, min(t.nproc), max(t.started_at) from task t "
            f"where {where} and t.nproc > 0 group by t.job_id, t.workers", (arg,))]

    def event(self, batch_id: str | None, kind: str, data: dict[str, Any], *, now: float | None = None) -> None:
        with self._tx() as c:
            c.execute("insert into event (at, batch_id, kind, data) values (?,?,?,?)",
                      (time.time() if now is None else now, batch_id, kind, json.dumps(data, default=str)))

    # -- swarms (swarm phase 2; vault `Planned/Agent swarms.md` §5, §7) ----------------------------------------------
    # A swarm's row holds its terms (JSON, the cap and the coordinator among them) and their digest, and the Globus
    # identity it was asked under. It is open only on a `swarm_confirm` row whose Globus-signed id_token the server
    # verifies (hpc_bridge.swarm), and it ends at the verified token's iat plus the terms' deadline_hours: no column
    # holds the deadline. The token is kept for the swarm's life and deleted when it closes.
    def _close_swarm(self, c: sqlite3.Connection, swarm_id: str, reason: str, at: float,
                     drain_at: float | None = None) -> None:
        """Close a swarm — or, while a job of it may still bill (its job id, or a submit in flight), mark it `closing`
        with the stop of each of its jobs owed (`_stop_jobs`): `qdel_due` (swarm_sched.end_job ends the job; the swarm
        closes once the scheduler lists none of them any more), or with `drain_at` (its deadline, D15) `drain_due` from
        then — TERM, the grace, then the job ends (swarm_sched.run_stops). Either way its tokens are deleted and its
        handles retired. Its `swarm.close` event is written once, when its close is decided (`_closes`): a later path
        that ends what was decided (a drain's end, the user's close of a closing swarm, a qdel sent again) writes
        none."""
        r = c.execute("select job_id, state from swarm where id = ?", (swarm_id,)).fetchone()
        if r is None or r["state"] == "closed":
            return
        drains = False
        if r["job_id"] and r["state"] != "closing":
            drains = drain_at is not None and r["job_id"] != "submitting"
            c.execute("update swarm set state = 'closing', close_reason = coalesce(close_reason, ?) where id = ?",
                      (reason, swarm_id))
            self._stop_jobs(c, swarm_id, at, drain_at=drain_at if drains else None)
        elif not r["job_id"]:
            c.execute("update swarm set state = 'closed', closed_at = ?, close_reason = coalesce(close_reason, ?) "
                      "where id = ?", (at, reason, swarm_id))
            c.execute("update swarm_confirm set exchange_token = null where swarm_id = ?", (swarm_id,))
            self._close_swarm_envelopes(c, swarm_id, at)
        c.execute("update swarm_confirm set id_token = null where swarm_id = ?", (swarm_id,))
        self._retire_handles(c, swarm_id, "drained with the swarm" if drains else "ended with the swarm", at)
        self._closes(c, swarm_id, r["state"], reason, at)

    # a swarm's jobs: its first, by its name, and every other row its envelope counts for it (the swarm's id, twice)
    _ITS_JOBS = ("(job.id = (select job_id from swarm where id = ?) or (job.source = 'swarm' and job.envelope_id = "
                 "(select envelope_id from swarm where id = ?)))")
    # …and those that are not over: one the scheduler may still run, or whose end is not on its nodes yet
    _JOB_LEFT = (f"(job.state in ({', '.join(repr(s) for s in JOB_LIVE)}) or exists (select 1 from swarm_node n where "
                 "n.job_id = job.id and n.state != 'ended'))")

    def _stop_jobs(self, c: sqlite3.Connection, swarm_id: str, at: float, *, drain_at: float | None = None,
                   job_id: str | None = None) -> None:
        """The stop of each of the swarm's jobs that are not over owed from now on (of `job_id` alone, where given): a
        drain, counted from `drain_at`, for one with no stop yet; else an end now, which overtakes a drain, but never
        an end the scheduler has taken already. One still being submitted is asked to give up (`cancel_requested`)."""
        its, of = f"where {self._ITS_JOBS} and {self._JOB_LEFT}", [swarm_id, swarm_id]
        if job_id is not None:
            its, of = f"{its} and job.id = ?", [*of, job_id]
        c.execute(f"update job set cancel_requested = 1 {its} and native_id is null", of)
        if drain_at is not None:
            c.execute(f"update job set stop = 'drain_due', stop_at = ?, stop_step_at = null {its} and "
                      "coalesce(stop, 'none') = 'none'", (drain_at, *of))
        else:
            c.execute(f"update job set stop = 'qdel_due', stop_at = coalesce(stop_at, ?) {its} and "
                      "coalesce(stop, 'none') != 'qdel_sent'", (at, *of))

    @staticmethod
    def _closes(c: sqlite3.Connection, swarm_id: str, was: str | None, reason: str, at: float) -> None:
        """The swarm's one `swarm.close` event: written only as it leaves `requested` or `open` — the moment its close
        is decided, whichever path decides it (the pilot of 2026-12-08: a drain wrote it twice, a job that ended on its
        own none)."""
        if was in ("requested", "open"):
            c.execute("insert into event (at, batch_id, kind, data) values (?,?,?,?)",
                      (at, swarm_id, "swarm.close", json.dumps({"reason": reason})))

    @staticmethod
    def _release_event(c: sqlite3.Connection, h: sqlite3.Row, why: str, at: float) -> None:
        """A handle retired: `swarm.release`, beside its `swarm.assign` (a node given back and given again reads as
        assign, release, assign)."""
        c.execute("insert into event (at, batch_id, kind, data) values (?,?,?,?)",
                  (at, h["swarm_id"], "swarm.release",
                   json.dumps({"handle": h["handle"], "node": h["idx"], "worker": h["worker"], "why": why})))

    def _retire_handles(self, c: sqlite3.Connection, swarm_id: str, why: str, at: float,
                        job_id: str | None = None) -> None:
        """Every handle of the swarm still live, retired with it (`why`: what retired it), each logged. With `job_id`:
        those on that job's nodes alone."""
        q, of = "select * from swarm_handle where swarm_id = ? and released_at is null", [swarm_id]
        if job_id is not None:
            q += " and idx in (select slice_id from swarm_slice where swarm_id = ? and job_id = ?)"
            of += [swarm_id, job_id]
        for h in c.execute(q, of).fetchall():
            c.execute("update swarm_handle set released_at = ?, released_why = ? where handle = ?",
                      (at, why, h["handle"]))
            self._release_event(c, h, why, at)

    def _close_lapsed(self, c: sqlite3.Connection, at: float) -> None:
        """Close every open swarm whose time is up (and delete its token), whichever server opened it: a swarm's time
        is its newest confirmation's iat plus its terms' deadline_hours (at most SWARM_MAX_HOURS). Read from the
        columns: closing early is always safe, and opening is the server's, on the verified token."""
        for r in c.execute("select id, terms from swarm where state = 'open'").fetchall():
            hours = min(float(json.loads(r["terms"]).get("deadline_hours") or 0.0), SWARM_MAX_HOURS)
            signed = c.execute("select max(iat) from swarm_confirm where swarm_id = ? and id_token is not null",
                               (r["id"],)).fetchone()[0]
            if signed is None:
                self._close_swarm(c, r["id"], "its deadline passed", at)
            elif float(signed) + hours * 3600.0 <= at:      # D15: a drain from its deadline, never a qdel at once
                self._close_swarm(c, r["id"], "its deadline passed", at, drain_at=float(signed) + hours * 3600.0)

    def ask_swarm(self, swarm_id: str, *, facility: str | None, endpoint_id: str | None, root_id: str | None,
                  coordinator: str, identity: str, terms: dict[str, Any], digest: str, owner: Owner,
                  now: float | None = None) -> dict[str, Any]:
        """The swarm this agent asks for on these terms, through this endpoint: the one it already asked for (requested,
        or open and not yet past its time), else a new one — a swarm is collected only through the endpoint it was
        asked through. In ONE BEGIN IMMEDIATE transaction, which first closes the swarms whose time is up: two servers
        asking at once make one, and an expired swarm's token never outlives it."""
        at = time.time() if now is None else now
        with self._tx(immediate=True) as c:
            self._close_lapsed(c, at)
            r = c.execute("select * from swarm where coordinator = ? and digest = ? and endpoint_id is ? and state in "
                          "('requested', 'open') order by created_at limit 1",
                          (coordinator, digest, endpoint_id)).fetchone()
            if r is not None:
                return dict(r)
            c.execute("insert into swarm (id, created_at, facility, endpoint_id, root_id, coordinator, identity, "
                      "terms, digest, state, requested_at, owner_host, owner_pid, owner_start) "
                      "values (?,?,?,?,?,?,?,?,?,'requested',?,?,?,?)",
                      (swarm_id, at, facility, endpoint_id, root_id, coordinator, identity,
                       json.dumps(terms, sort_keys=True), digest, at, owner.host, owner.pid, owner.started))
            c.execute("insert into event (at, batch_id, kind, data) values (?,?,?,?)",
                      (at, swarm_id, "swarm.request", json.dumps({"coordinator": coordinator, "digest": digest})))
            return dict(c.execute("select * from swarm where id = ?", (swarm_id,)).fetchone())

    def swarm_of_job(self, job_id: str) -> dict[str, Any] | None:
        """The swarm that ledger job `job_id` is a job of (its row), its first or a later one; or None."""
        if not job_id or job_id == "submitting":   # (a swarm's `job_id` while its first job is submitted: no job's id)
            return None
        r = self._con.execute("select * from swarm where job_id = ? or envelope_id = (select envelope_id from job "
                              "where id = ? and source = 'swarm')", (job_id, job_id)).fetchone()
        return None if r is None else dict(r)

    def swarm_jobs(self, swarm_id: str, *, left: bool = False) -> list[dict[str, Any]]:
        """The rows of the swarm's jobs: its first job's, then the others' as they were asked for. None that was
        refused: no job came of it, and it bills nothing. `left`: those that are not over."""
        which = self._JOB_LEFT if left else "job.state != 'refused'"
        return _dicts(self._con.execute(
            f"{self._JOB} where {self._ITS_JOBS} and {which} order by "
            "job.id = (select job_id from swarm where id = ?) desc, job.created_at, job.rowid",
            (swarm_id, swarm_id, swarm_id)))

    def swarm_use(self, envelope_id: str) -> tuple[int, int]:
        """(the nodes that the jobs of a swarm's envelope hold now, one that is being ended among them until the
        scheduler has it no more; how many jobs it has had: one that the scheduler refused, or never got, is none)."""
        return self._swarm_use(self._con, envelope_id)

    def _swarm_use(self, c: Any, envelope_id: str) -> tuple[int, int]:
        r = c.execute(f"select coalesce(sum(case when {self._JOB_LEFT} then nodes else 0 end), 0), "
                      "coalesce(sum(state != 'refused'), 0) from job where envelope_id = ?", (envelope_id,)).fetchone()
        return int(r[0]), int(r[1])

    def swarm_room(self, envelope_id: str, nodes: int, *, max_nodes: int, max_jobs: int) -> None:
        """Raises SwarmFull where one more job of `nodes` nodes has no room in the swarm's terms, as `reserve_job`
        does, which decides."""
        self._swarm_room(self._con, envelope_id, nodes, max_nodes=max_nodes, max_jobs=max_jobs)

    def _swarm_room(self, c: Any, envelope_id: str, nodes: int, *, max_nodes: int, max_jobs: int) -> None:
        held, had = self._swarm_use(c, envelope_id)
        if had + 1 > max_jobs:
            raise SwarmFull("max_jobs", f"it has had {had} of the {max_jobs} job(s) that the user confirmed")
        if held + nodes > max_nodes:
            raise SwarmFull("max_nodes", f"its jobs hold {held} node(s) (one being ended counts until the scheduler "
                                         f"has it no more), and {nodes} more would pass the {max_nodes} at once that "
                                         "the user confirmed")

    def stop_swarm_job(self, swarm_id: str, job_id: str, *, why: str, drain: bool, now: float,
                       submitted: bool = False) -> bool:
        """One job of an open swarm to end, the others untouched: its stop owed (`_stop_jobs`: a drain from now, or an
        end at once), the handles on its nodes retired (`why`), and its nodes given to nobody again — in one
        transaction, so no node of it is given out meanwhile. False, with nothing done: no other job of the swarm goes
        on, so this one's end would be the swarm's (`submitted`: no other one that the scheduler has)."""
        with self._tx(immediate=True) as c:
            if c.execute(f"select 1 from job where {self._ITS_JOBS} and {self._JOB_LEFT} and job.id != ? and "
                         "coalesce(job.stop, 'none') = 'none' and coalesce(job.cancel_requested, 0) = 0"
                         + (" and job.native_id is not null" if submitted else ""),
                         (swarm_id, swarm_id, job_id)).fetchone() is None:
                return False
            self._stop_jobs(c, swarm_id, now, drain_at=now if drain else None, job_id=job_id)
            self._retire_handles(c, swarm_id, why, now, job_id=job_id)
            c.execute("update swarm_slice set handle = null, worker = null, state = 'draining' where swarm_id = ? and "
                      "job_id = ?", (swarm_id, job_id))
            c.execute("insert into event (at, batch_id, kind, data) values (?,?,?,?)",
                      (now, swarm_id, "swarm.job_stop", json.dumps({"job": job_id, "drain": drain, "why": why})))
        return True

    def set_swarm_lead(self, swarm_id: str, handle: str | None, label: str | None, *, now: float) -> bool:
        """The coordinator's one lead: a new `handle` for the agent it calls `label`, which nobody has claimed yet, or
        (both None) no lead any more. Whoever had the role or its handle before has it no more. False: the swarm is not
        open."""
        with self._tx(immediate=True) as c:
            r = c.execute("select state, lead_handle, lead_id, lead_label from swarm where id = ?",
                          (swarm_id,)).fetchone()
            if r is None or r["state"] != "open":
                return False
            c.execute("update swarm set lead_handle = ?, lead_label = ?, lead_id = null, lead_gen = lead_gen + ? "
                      "where id = ?", (handle, label, int(r["lead_handle"] is not None), swarm_id))
            c.execute("insert into event (at, batch_id, kind, data) values (?,?,?,?)",
                      (now, swarm_id, "swarm.lead", json.dumps({"label": label, "was": r["lead_label"],
                                                                "was_agent": r["lead_id"]})))
            return True

    def claim_swarm_lead(self, swarm_id: str, handle: str, agent_id: str, *, now: float) -> str:
        """The first agent to claim the lead's handle has it, in one BEGIN IMMEDIATE transaction: "ok" (it has it, from
        this call or an earlier one) | "taken" (another agent has) | "unknown" (no such handle now, or the swarm is not
        open)."""
        with self._tx(immediate=True) as c:
            r = c.execute("select lead_id from swarm where id = ? and state = 'open' and lead_handle = ?",
                          (swarm_id, handle)).fetchone()
            if r is None:
                return "unknown"
            if r["lead_id"]:
                return "ok" if r["lead_id"] == agent_id else "taken"
            c.execute("update swarm set lead_id = ?, coordinator_call = ? where id = ?", (agent_id, now, swarm_id))
            c.execute("insert into event (at, batch_id, kind, data) values (?,?,?,?)",
                      (now, swarm_id, "swarm.lead_claim", json.dumps({"agent": agent_id})))
            return "ok"

    def step_stop(self, job_id: str, was: str, stop: str, now: float) -> None:
        """The next step of a job's stop, only from the one it was read at: one asked for since (an abort's) stands."""
        with self._tx(immediate=True) as c:
            c.execute("update job set stop = ?, stop_step_at = ? where id = ? and stop = ?", (stop, now, job_id, was))

    def swarm(self, swarm_id: str) -> dict[str, Any] | None:
        r = self._con.execute("select * from swarm where id = ?", (swarm_id,)).fetchone()
        return None if r is None else dict(r)

    def add_swarm_confirm(self, swarm_id: str, *, digest: str, identity: str, nonce: str | None, id_token: str,
                          iat: float | None = None, exp: float | None = None, now: float | None = None,
                          exchange_token: str | None = None, exchange_expires: float | None = None) -> None:
        """The user's confirmation (written by `hpc-bridge confirm`), only while the swarm still waits for one on the
        terms shown (`digest`): checked and written in one BEGIN IMMEDIATE transaction. The id_token is what the server
        verifies; the other columns are for reading — but the exchange's token (the same sign-in's), kept for the
        swarm's life."""
        at = time.time() if now is None else now
        with self._tx(immediate=True) as c:
            r = c.execute("select state, digest from swarm where id = ?", (swarm_id,)).fetchone()
            if r is None or r["state"] != "requested":
                raise SwarmTermsChanged(f"swarm {swarm_id} is not waiting for a confirmation")
            if r["digest"] != digest:
                raise SwarmTermsChanged(f"swarm {swarm_id}'s terms changed since they were shown")
            c.execute("insert into swarm_confirm (swarm_id, digest, identity, nonce, iat, exp, id_token, "
                      "confirmed_at, exchange_token, exchange_expires) values (?,?,?,?,?,?,?,?,?,?)",
                      (swarm_id, digest, identity, nonce, iat, exp, id_token, at, exchange_token, exchange_expires))
            c.execute("insert into event (at, batch_id, kind, data) values (?,?,?,?)",
                      (at, swarm_id, "swarm.confirm", json.dumps({"digest": digest})))

    def swarm_exchange_token(self, swarm_id: str) -> tuple[str, float | None] | None:
        """The exchange's token the swarm's newest confirmation gave (and when it expires), or None."""
        r = self._con.execute("select exchange_token, exchange_expires from swarm_confirm where swarm_id = ? and "
                              "exchange_token is not null order by seq desc limit 1", (swarm_id,)).fetchone()
        return None if r is None else (str(r[0]), None if r[1] is None else float(r[1]))

    def newest_exchange_token(self, now: float | None = None) -> tuple[str, float | None] | None:
        """The newest unexpired exchange token of a swarm that can still bill (open or closing), or None."""
        at = time.time() if now is None else now
        r = self._con.execute("select c.exchange_token, c.exchange_expires from swarm_confirm c join swarm s on "
                              "s.id = c.swarm_id where s.state in ('open', 'closing') and c.exchange_token is not "
                              "null and (c.exchange_expires is null or c.exchange_expires > ?) order by c.seq desc "
                              "limit 1", (at,)).fetchone()
        return None if r is None else (str(r[0]), None if r[1] is None else float(r[1]))

    def swarm_confirms(self, swarm_id: str) -> list[dict[str, Any]]:
        return [dict(r) for r in self._con.execute("select * from swarm_confirm where swarm_id = ? order by seq",
                                                   (swarm_id,))]

    def open_swarm(self, swarm_id: str, *, now: float | None = None) -> dict[str, Any]:
        """requested -> open, in one BEGIN IMMEDIATE transaction (an open swarm is returned as it is)."""
        at = time.time() if now is None else now
        with self._tx(immediate=True) as c:
            r = c.execute("select * from swarm where id = ?", (swarm_id,)).fetchone()
            if r is None or r["state"] not in ("requested", "open"):
                raise SwarmNotOpen(f"swarm {swarm_id} is " + ("unknown" if r is None else str(r["state"])))
            if r["state"] == "requested":
                c.execute("update swarm set state = 'open', opened_at = ? where id = ?", (at, swarm_id))
                c.execute("insert into event (at, batch_id, kind, data) values (?,?,?,?)",
                          (at, swarm_id, "swarm.open", json.dumps({})))
            return dict(c.execute("select * from swarm where id = ?", (swarm_id,)).fetchone())

    def close_swarm(self, swarm_id: str, *, reason: str, now: float | None = None,
                    drain_at: float | None = None) -> dict[str, Any] | None:
        """End a swarm (its coordinator's cancel, the user's `hpc-bridge close`, its deadline, a confirmation that no
        longer verifies) and delete its confirmations' tokens, in one BEGIN IMMEDIATE transaction. A closed swarm stays
        closed. `drain_at`: drain it from then (its deadline) rather than end its job at once."""
        at = time.time() if now is None else now
        with self._tx(immediate=True) as c:
            self._close_swarm(c, swarm_id, reason, at, drain_at=drain_at)
            r = c.execute("select * from swarm where id = ?", (swarm_id,)).fetchone()
        return None if r is None else dict(r)

    # -- swarm phase 3: the swarm's job, its nodes, handles and commands (hpc_bridge.swarm_sched, swarm_nodes) --------
    def swarms(self, *, facility: str | None = None, states: Iterable[str] | None = None) -> list[dict[str, Any]]:
        q, args = "select * from swarm where 1=1", list[Any]()
        if facility is not None:
            q += " and facility = ?"
            args.append(facility)
        if states is not None:
            st = list(states)
            q += f" and state in ({','.join('?' * len(st))})"
            args += st
        return [dict(r) for r in self._con.execute(q + " order by created_at", args)]

    def swarms_run_by(self, owner: Owner) -> list[dict[str, Any]]:
        """The swarms `owner`'s process looks after: open or closing, with a job (or one being submitted)."""
        return [r for r in self.swarms(states=("open", "closing"))
                if r.get("job_id") and owner.same_as((held := _held(r)).host, held.pid, held.started)]

    def update_swarm(self, swarm_id: str, **fields: Any) -> None:
        if fields:
            with self._tx(immediate=True) as c:
                c.execute(f"update swarm set {', '.join(f'{k} = ?' for k in fields)} where id = ?",
                          (*fields.values(), swarm_id))

    def claim_swarm_submit(self, swarm_id: str, owner: Owner, *, now: float) -> str:
        """The one submit of a swarm's job, claimed in ONE BEGIN IMMEDIATE transaction: "claimed" (this process
        submits; job_id 'submitting', the owner and its heartbeat recorded), "in_flight" (another holds the claim),
        "done" (the job is known), or the swarm's state when it admits nothing ("closing", "closed", …)."""
        with self._tx(immediate=True) as c:
            r = c.execute("select state, job_id from swarm where id = ?", (swarm_id,)).fetchone()
            if r is None or r["state"] != "open":
                return "unknown" if r is None else str(r["state"])
            if r["job_id"] == "submitting":
                return "in_flight"
            if r["job_id"]:
                return "done"
            c.execute("update swarm set job_id = 'submitting', owner_host = ?, owner_pid = ?, owner_start = ?, "
                      "heartbeat = ? where id = ?", (owner.host, owner.pid, owner.started, now, swarm_id))
            return "claimed"

    def close_unsubmitted(self, swarm_id: str, *, reason: str, now: float | None = None) -> bool:
        """A swarm with no job yet — asked for (`requested`), or confirmed and not submitted (`open`, no job id) —
        closed in ONE BEGIN IMMEDIATE transaction, only while it still has none (a collect that claimed it meanwhile is
        that submit's to settle, and the stop asks about it as a swarm whose job can bill). True when it closed it.
        For a stop of its endpoint: nothing more starts there (PR #413 review round 4, P2)."""
        at = time.time() if now is None else now
        with self._tx(immediate=True) as c:
            r = c.execute("select state, job_id, sweep from swarm where id = ?", (swarm_id,)).fetchone()
            if r is None or r["state"] not in ("requested", "open") or r["job_id"] or r["sweep"]:
                return False   # (`sweep`: an undecided submit mid-close — its qsub may have run: PR #413 r5, C2)
            self._close_swarm(c, swarm_id, reason, at)
            return True

    def release_swarm_submit(self, swarm_id: str) -> bool:
        """A claimed submit that sent nothing to the scheduler (its qsub was never sent: swarm_sched `_not_sent`),
        released in ONE BEGIN IMMEDIATE transaction: the swarm stays open, its submit claimable again (job_id cleared,
        and envelope_id — the envelope it named was closed). False when the swarm is no longer open with its submit
        claimed (a cancel or `hpc-bridge close` came meanwhile): nothing changes here."""
        with self._tx(immediate=True) as c:
            n = c.execute("update swarm set job_id = null, envelope_id = null where id = ? and state = 'open' and "
                          "job_id = 'submitting'", (swarm_id,)).rowcount
        return n == 1

    def take_swarm(self, swarm_id: str, owner: Owner, *, now: float, stale_s: float) -> bool:
        """Take a swarm over from an owner that is gone (`_free`, as a batch's lease) in ONE BEGIN IMMEDIATE
        transaction; looked at first with no write lock, as `take_lease` does. True when this process owns it now (or
        already did). Its envelopes move with it (`approved_by` the swarm, not closed): their owner is the swarm's
        server, and one left with the gone owner read as an orphan (review of 2026-12-06)."""
        def is_mine(r: Any) -> bool:
            held = _held(r)
            return owner.same_as(held.host, held.pid, held.started)

        def is_free(r: Any) -> bool:
            beat = float(r["heartbeat"] or 0.0)
            # a submit on its way waits out the heartbeat whatever became of its server: the qsub it sent last may not
            # have reached the scheduler yet, and its taker looks for the job by name, closing the swarm if none is
            # there (`swarm_sched.settle_claim`)
            if r["job_id"] == "submitting" and now - beat <= stale_s:
                return False
            return self._free(_held(r), beat, owner, now, stale_s)

        look = self.swarm(swarm_id)
        if look is None or not (is_mine(look) or is_free(look)):
            return False
        with self._tx(immediate=True) as c:
            r = c.execute("select * from swarm where id = ?", (swarm_id,)).fetchone()
            if r is None:
                return False
            mine = is_mine(r)
            if not mine and not is_free(r):   # another server took it since the look
                return False
            c.execute("update swarm set owner_host = ?, owner_pid = ?, owner_start = ?, heartbeat = ? where id = ?",
                      (owner.host, owner.pid, owner.started, now, swarm_id))
            c.execute("update envelope set owner_host = ?, owner_pid = ?, owner_start = ? where approved_by = ? and "
                      "state != 'closed'", (owner.host, owner.pid, owner.started, swarm_id))
            if not mine:
                c.execute("insert into event (at, batch_id, kind, data) values (?,?,?,?)",
                          (now, swarm_id, "swarm.takeover", json.dumps({"pid": owner.pid})))
            return True

    def _end_nodes(self, c: sqlite3.Connection, swarm_id: str, at: float, job_id: str | None = None) -> None:
        """What ends with a swarm's jobs (with `job_id`: with that one): the handles on their nodes retired, each node
        `ended` with nothing running, and each command whose outcome never reached its agent settled as ended with the
        job (`swarm_request.ended_at`: a later poll says so, with no result)."""
        self._retire_handles(c, swarm_id, "ended with the swarm's job", at, job_id=job_id)
        one, of = ("", [swarm_id]) if job_id is None else (" and job_id = ?", [swarm_id, job_id])
        c.execute(f"update swarm_node set state = 'ended' where swarm_id = ?{one}", of)
        c.execute(f"update swarm_slice set running = 0 where swarm_id = ?{one}", of)
        its = ("" if job_id is None else
               " and idx in (select slice_id from swarm_slice s where s.swarm_id = swarm_handle.swarm_id and "
               "s.job_id = ?)")
        c.execute("update swarm_request set ended_at = ? where returned = 0 and ended_at is null and handle in "
                  f"(select handle from swarm_handle where swarm_id = ?{its})", (at, *of))

    def finish_swarm_job(self, swarm_id: str, job_id: str, *, reason: str, budget_reason: str, now: float) -> bool:
        """A job of the swarm that the scheduler lists no more: what was on its nodes ended with it (`_end_nodes`), and
        where it was the last of the swarm's jobs, the swarm with it (`finish_swarm`; its envelope for `budget_reason`).
        In ONE transaction, so of two jobs that end at once the later one closes the swarm. True when it is closed."""
        with self._tx(immediate=True) as c:
            self._end_nodes(c, swarm_id, now, job_id=job_id)
            if c.execute(f"select 1 from job where {self._ITS_JOBS} and {self._JOB_LEFT} and job.id != ?",
                         (swarm_id, swarm_id, job_id)).fetchone() is not None:
                c.execute("insert into event (at, batch_id, kind, data) values (?,?,?,?)",
                          (now, swarm_id, "swarm.job_end", json.dumps({"job": job_id, "why": reason})))
                return False
            c.execute("update envelope set state = 'closed', closed_at = ?, close_reason = ? where id = (select "
                      "envelope_id from swarm where id = ?)", (now, budget_reason, swarm_id))
            self._finish_swarm(c, swarm_id, reason, now)
            return True

    def finish_swarm(self, swarm_id: str, *, reason: str, now: float | None = None,
                     undecided_job: str | None = None) -> None:
        """A swarm whose job the scheduler lists no more (or that never had one): closed. Its job has ended, so what was
        still recorded on its nodes ended with it: each node `ended` with nothing running, and each command whose
        outcome never reached its agent settled as ended with the job (`swarm_request.ended_at`: a later poll says so,
        with no result). A swarm closed here straight from `open` — its job ended on its own, its submit failed — has
        its close decided here, so its `swarm.close` event is written here (`_closes`).

        `undecided_job`: its submit was decided WITHOUT evidence (its qsub answered no job id and no job of its name was
        listed: swarm_sched `_fail_submit(sweep=True)`), so that job may still be on the scheduler. In this same
        transaction it stays `submit_unknown`, holding its worst case, and its envelope `draining` — counted against
        HPC_BRIDGE_ENVELOPE_MAX, admitting nothing — until the sweeper finds the job (`reopen_to_end`) or the swarm's
        deadline passes with none (swarm_sched `_end_sweeps`). (RV4 F2, 2026-12-20: refused and closed, its share was
        freed for up to 47 h while its job could be running.)"""
        with self._tx(immediate=True) as c:
            self._finish_swarm(c, swarm_id, reason, time.time() if now is None else now, undecided_job=undecided_job)

    def _finish_swarm(self, c: sqlite3.Connection, swarm_id: str, reason: str, at: float, *,
                      undecided_job: str | None = None) -> None:
        r = c.execute("select state from swarm where id = ?", (swarm_id,)).fetchone()
        c.execute("update swarm set state = 'closed', closed_at = ?, "
                  "close_reason = coalesce(close_reason, ?) where id = ? and state != 'closed'",
                  (at, reason, swarm_id))
        c.execute("update swarm_confirm set id_token = null, exchange_token = null where swarm_id = ?", (swarm_id,))
        self._end_nodes(c, swarm_id, at)
        keep = None
        if undecided_job:
            c.execute("update job set state = 'submit_unknown' where id = ?", (undecided_job,))
            got = c.execute("select envelope_id from job where id = ?", (undecided_job,)).fetchone()
            keep = None if got is None else got["envelope_id"]
            c.execute("update envelope set state = 'draining', closed_at = null, close_reason = ? where id = ?",
                      ("its swarm's submit is undecided: its job is looked for by its name until the swarm's "
                       "deadline", keep))
        self._close_swarm_envelopes(c, swarm_id, at, keep=keep)
        self._closes(c, swarm_id, None if r is None else r["state"], reason, at)

    @staticmethod
    def _close_swarm_envelopes(c: sqlite3.Connection, swarm_id: str, at: float, keep: str | None = None) -> None:
        """A closed swarm's budget closes with it: every envelope it opened (`approved_by` the swarm), whether its row
        names it or not (one opened just as another path closed the swarm: live, Aurora, 2026-12-02) — but `keep`, the
        envelope of a job whose submit is undecided (`finish_swarm`'s `undecided_job`)."""
        c.execute("update envelope set state = 'closed', closed_at = ?, "
                  "close_reason = coalesce(close_reason, 'its swarm closed') "
                  "where approved_by = ? and state != 'closed' and id is not ?", (at, swarm_id, keep))

    def end_sweep(self, swarm_id: str, *, reason: str, now: float | None = None) -> bool:
        """The sweep of a closed swarm whose submit was decided without evidence, ended at its deadline with no job of
        its name found (swarm_sched `_end_sweeps`), in ONE BEGIN IMMEDIATE transaction: `sweep` cleared only while it is
        still set; its swarm job refused, and its envelope closed, only while that job is still `submit_unknown` and
        the envelope `draining` — so a job another server's sweeper has just found (`queued`, `reopen_to_end`) keeps
        its hold (review round 1 of #413, C2: separate writes from a stale read had closed it). False when there was
        no sweep left to end."""
        at = time.time() if now is None else now
        with self._tx(immediate=True) as c:
            if c.execute("update swarm set sweep = 0 where id = ? and sweep = 1", (swarm_id,)).rowcount != 1:
                return False
            r = c.execute("select envelope_id from swarm where id = ?", (swarm_id,)).fetchone()
            env = None if r is None else r["envelope_id"]
            if env is not None and c.execute(
                    "update job set state = 'refused', reason = ? where envelope_id = ? and source = 'swarm' and "
                    "state = 'submit_unknown'", (reason[:300], env)).rowcount:
                c.execute("update envelope set state = 'closed', closed_at = ?, close_reason = ? where id = ? and "
                          "state = 'draining'", (at, reason, env))
            return True

    def reopen_to_end(self, swarm_id: str) -> None:
        """A swarm closed while its job reached the scheduler (another path closed it mid-submit, or its submit was
        decided without evidence and the sweeper found the job): `closing` again, its qdel owed, its envelope
        `draining` — so its job is ended by its id, with evidence, and accounted, and the envelope admits nothing and
        counts against HPC_BRIDGE_ENVELOPE_MAX (RV4 F2: it had reopened `open`, with no check against the ceiling)."""
        with self._tx(immediate=True) as c:
            c.execute("update swarm set state = 'closing', closed_at = null where id = ? and "
                      "job_id is not null and job_id != 'submitting' and state = 'closed'", (swarm_id,))
            if c.execute("select 1 from swarm where id = ? and state = 'closing'", (swarm_id,)).fetchone() is not None:
                self._stop_jobs(c, swarm_id, time.time())
                c.execute("update swarm_node set state = 'starting' where swarm_id = ? and state = 'ended' and exists "
                          "(select 1 from job where job.id = swarm_node.job_id and job.state in "
                          f"({', '.join('?' * len(JOB_LIVE))}))", (swarm_id, *JOB_LIVE))   # their job has not ended
            c.execute("update envelope set state = 'draining', closed_at = null where id = (select envelope_id from "
                      "swarm where id = ? and state = 'closing')", (swarm_id,))

    # A swarm's nodes and what is given of them are two things. `swarm_node`: a node of one of its jobs, and the node
    # program that runs there (starting, up, lost, refused or ended). `swarm_slice`: a share of a node that one worker
    # holds at a time, the whole node where it is not cut (free, assigned or draining). A slice's number (`slice_id`)
    # is the swarm's own, across its jobs, and is the `idx` of its handles: the "node" an agent is told of.
    def add_swarm_nodes(self, swarm_id: str, job_id: str, n: int, slices: int = 1) -> None:
        """The `n` nodes of a job of the swarm, each cut into `slices`, starting. Once for each job; none of a job that
        is over, and those of one that a stop came for while its id was not known are given to nobody."""
        with self._tx(immediate=True) as c:
            job = c.execute("select state, stop from job where id = ?", (job_id,)).fetchone()
            if job is None or job["state"] not in JOB_LIVE or c.execute(
                    "select 1 from swarm_node where job_id = ?", (job_id,)).fetchone() is not None:
                return
            state = "free" if job["stop"] in (None, "none") else "draining"
            first = c.execute("select coalesce(max(slice_id) + 1, 0) from swarm_slice where swarm_id = ?",
                              (swarm_id,)).fetchone()[0]
            c.executemany("insert into swarm_node (job_id, node_idx, swarm_id, slices, state) values "
                          "(?,?,?,?,'starting')", [(job_id, i, swarm_id, slices) for i in range(n)])
            c.executemany("insert into swarm_slice (swarm_id, slice_id, job_id, node_idx, slice_idx, state) values "
                          "(?,?,?,?,?,?)", [(swarm_id, first + i * slices + k, job_id, i, k, state)
                                            for i in range(n) for k in range(slices)])

    def swarm_nodes(self, swarm_id: str) -> list[dict[str, Any]]:
        """The nodes of the swarm's jobs, in the order of their slices."""
        return _dicts(self._con.execute(
            "select n.* from swarm_node n join (select job_id, node_idx, min(slice_id) as first from swarm_slice where "
            "swarm_id = ? group by job_id, node_idx) s on s.job_id = n.job_id and s.node_idx = n.node_idx order by "
            "s.first", (swarm_id,)))

    def swarm_node(self, job_id: str, node_idx: int) -> dict[str, Any] | None:
        r = self._con.execute("select * from swarm_node where job_id = ? and node_idx = ?",
                              (job_id, node_idx)).fetchone()
        return None if r is None else dict(r)

    # A slice as it is read: its own row, and what its reader needs of its node. Its `state` is its node's while that
    # takes no command (starting, lost, refused, ended), and its own on one that is up
    _SHOWN = "case when n.state = 'up' then s.state else n.state end"
    _SLICE = (f"select s.swarm_id, s.slice_id, s.job_id, s.node_idx, s.slice_idx, {_SHOWN} as state, s.handle, "
              "s.worker, s.fence, s.running, s.acct_at, s.busy_s, s.held_s, s.free_s, s.starting_s, s.lost_s, "
              "n.slices, n.counterpart, n.host, n.last_seen, n.unanswered_at, n.refused from swarm_slice s join "
              "swarm_node n on n.job_id = s.job_id and n.node_idx = s.node_idx")

    def swarm_slices(self, swarm_id: str) -> list[dict[str, Any]]:
        """What the swarm gives out, by number."""
        return _dicts(self._con.execute(f"{self._SLICE} where s.swarm_id = ? order by s.slice_id", (swarm_id,)))

    def swarm_slice(self, swarm_id: str, slice_id: int) -> dict[str, Any] | None:
        r = self._con.execute(f"{self._SLICE} where s.swarm_id = ? and s.slice_id = ?",
                              (swarm_id, slice_id)).fetchone()
        return None if r is None else dict(r)

    def swarm_slice_states(self, swarm_id: str, agent: str | None = None, only: Collection[str] = ()) -> dict[str, int]:
        """How many of a swarm's slices are in each state; with `agent`, of those it was given, and where `only` names
        handles, of those among them. (Every wait on the swarm reads this at each look: not a row of its own for each of
        200 nodes.)"""
        return self._count_slices(self._SHOWN, swarm_id, agent, only)

    def swarm_slices_silent(self, swarm_id: str, agent: str | None = None, only: Collection[str] = ()) -> int:
        """How many of those slices are on a node that is up and gave the last call to it no answer."""
        return self._count_slices("n.state = 'up' and n.unanswered_at is not null", swarm_id, agent, only).get(1, 0)

    def _count_slices(self, by: str, swarm_id: str, agent: str | None, only: Collection[str]) -> dict[Any, int]:
        q, of = (f"select {by}, count(*) from swarm_slice s join swarm_node n on n.job_id = s.job_id and "
                 "n.node_idx = s.node_idx where s.swarm_id = ?"), [swarm_id]
        if agent is not None:
            q += " and s.handle in (select handle from swarm_handle where swarm_id = ? and agent_id = ?)"
            of += [swarm_id, agent]
        if only:
            q += f" and s.handle in ({', '.join('?' * len(only))})"
            of += only
        return dict(self._con.execute(q + " group by 1", of).fetchall())

    def swarm_unknown_nodes(self, swarm_id: str) -> set[tuple[str, int]]:
        """The nodes whose counterpart may still come up: none known, and neither refused nor ended. Each as its job
        and its index there."""
        return {(str(j), int(i)) for j, i in self._con.execute(
            "select job_id, node_idx from swarm_node where swarm_id = ? and coalesce(counterpart, '') = '' and "
            "state not in ('refused', 'ended')", (swarm_id,))}

    def update_swarm_nodes(self, swarm_id: str, nodes: Mapping[tuple[str, int], Mapping[str, Any]],
                           slices: Mapping[int, Mapping[str, Any]] | None = None) -> None:
        """The fields of several nodes, by job and index, and of several slices, by number, in ONE transaction: a look
        at a swarm changes all 200 of them."""
        alike: _Alike = {}
        for (job, idx), fields in nodes.items():
            if fields:
                alike.setdefault((f"update swarm_node set {', '.join(f'{k} = ?' for k in fields)} where swarm_id = ? "
                                  "and job_id = ? and node_idx", (*fields.values(), swarm_id, job)), []).append(idx)
        for sl, fields in (slices or {}).items():
            if fields:
                alike.setdefault((f"update swarm_slice set {', '.join(f'{k} = ?' for k in fields)} where swarm_id = ? "
                                  "and slice_id", (*fields.values(), swarm_id)), []).append(sl)
        if alike:
            with self._tx(immediate=True) as c:
                _write_alike(c, alike)

    def update_swarm_slice(self, swarm_id: str, slice_id: int, **fields: Any) -> None:
        self.update_swarm_nodes(swarm_id, {}, {slice_id: fields})

    def start_swarm_job(self, job_id: str, begun: float) -> None:
        """The start of a swarm's job, the earliest word of it: a later one changes nothing.
        The account of each of its slices runs from the first start known; the time an earlier one adds counts as
        `starting`."""
        with self._tx(immediate=True) as c:
            r = c.execute("select started_at from job where id = ?", (job_id,)).fetchone()
            if r is None or (r["started_at"] is not None and begun >= float(r["started_at"])):
                return
            c.execute("update job set started_at = ? where id = ?", (begun, job_id))
            if r["started_at"] is None:   # a renewal just now is the newer sign of life
                c.execute("update swarm_slice set acct_at = ? where job_id = ?", (begun, job_id))
                c.execute("update swarm_node set last_seen = max(coalesce(last_seen, 0), ?) where job_id = ?",
                          (begun, job_id))
                return
            for n in c.execute("select node_idx, slices from swarm_node where job_id = ? and state != 'ended'",
                               (job_id,)).fetchall():
                c.execute("update swarm_slice set starting_s = coalesce(starting_s, 0) + ? where job_id = ? and "
                          "node_idx = ?", ((float(r["started_at"]) - begun) / n["slices"], job_id, n["node_idx"]))

    def say_swarm_node(self, job_id: str, node_idx: int, said: dict[str, Any]) -> None:
        """A counterpart id read for a node (its "started" message), kept until it is confirmed or disowned — never for
        a node that has its counterpart, never twice."""
        with self._tx(immediate=True) as c:
            r = c.execute("select counterpart, said from swarm_node where job_id = ? and node_idx = ?",
                          (job_id, node_idx)).fetchone()
            if r is None or r["counterpart"]:
                return
            have = json.loads(r["said"] or "[]")
            if all(s.get("counterpart") != said.get("counterpart") for s in have):
                c.execute("update swarm_node set said = ? where job_id = ? and node_idx = ?",
                          (json.dumps([*have, said]), job_id, node_idx))

    def unsay_swarm_node(self, job_id: str, node_idx: int, counterpart: str) -> None:
        """A kept counterpart id dropped: it answered that it is not this node of this job."""
        with self._tx(immediate=True) as c:
            r = c.execute("select said from swarm_node where job_id = ? and node_idx = ?",
                          (job_id, node_idx)).fetchone()
            if r is not None:
                left = [s for s in json.loads(r["said"] or "[]") if s.get("counterpart") != counterpart]
                c.execute("update swarm_node set said = ? where job_id = ? and node_idx = ?",
                          (json.dumps(left) if left else None, job_id, node_idx))

    def assign_swarm_slice(self, swarm_id: str, worker: str, handle: str, *, per_agent: int, agents: int,
                           now: float) -> tuple[str, dict[str, Any]]:
        """One assignment, in ONE BEGIN IMMEDIATE transaction: ("per_agent_max", the worker's latest live handle, with
        every live handle it holds under `held`, oldest first) | ("swarm_full", {}) | ("assigned", the slice). Any free
        one of a node that is up or starting: the lowest number."""
        with self._tx(immediate=True) as c:
            live = [dict(r) for r in c.execute("select * from swarm_handle where swarm_id = ? and released_at is null "
                                               "order by assigned_at", (swarm_id,))]
            mine = [h for h in live if h["worker"] == worker]
            if len(mine) >= per_agent:
                return "per_agent_max", {**mine[-1], "held": mine}
            if not mine and len({h["worker"] for h in live}) >= agents:
                return "swarm_full", {}
            free = c.execute(f"{self._SLICE} where s.swarm_id = ? and s.handle is null and s.state = 'free' and "
                             "n.state in ('starting', 'up') order by s.slice_id limit 1", (swarm_id,)).fetchone()
            if free is None:
                return "swarm_full", {}
            idx = int(free["slice_id"])
            c.execute("insert into swarm_handle (handle, swarm_id, idx, worker, assigned_at) values (?,?,?,?,?)",
                      (handle, swarm_id, idx, worker, now))
            c.execute("update swarm_slice set handle = ?, worker = ?, state = 'assigned' where swarm_id = ? and "
                      "slice_id = ?", (handle, worker, swarm_id, idx))
            c.execute("insert into event (at, batch_id, kind, data) values (?,?,?,?)",
                      (now, swarm_id, "swarm.assign", json.dumps({"handle": handle, "node": idx, "worker": worker})))
            r = c.execute(f"{self._SLICE} where s.swarm_id = ? and s.slice_id = ?", (swarm_id, idx)).fetchone()
            return "assigned", dict(r)

    def bind_handle(self, handle: str, agent_id: str, *, per_agent: int) -> str:
        """The first named agent to use a handle binds it, its per-agent max checked on that agent in the same BEGIN
        IMMEDIATE transaction: "ok" | "other" (another agent's) | "per_agent_max" | "released"."""
        with self._tx(immediate=True) as c:
            h = c.execute("select * from swarm_handle where handle = ?", (handle,)).fetchone()
            if h is None or h["released_at"] is not None:
                return "released"
            if h["agent_id"] == agent_id:
                return "ok"
            if h["agent_id"]:
                return "other"
            held = c.execute("select count(*) from swarm_handle where swarm_id = ? and agent_id = ? and released_at "
                             "is null", (h["swarm_id"], agent_id)).fetchone()[0]
            if held >= per_agent:
                return "per_agent_max"
            c.execute("update swarm_handle set agent_id = ? where handle = ?", (agent_id, handle))
            return "ok"

    def bind_handles(self, swarm_id: str, handles: Iterable[str], agent_id: str, *, per_agent: int) -> tuple[str, str]:
        """Each of these handles bound to an agent before it uses any (its token names them: `grants.mint`), or none of
        them, in ONE BEGIN IMMEDIATE transaction: ("ok", ""), or why not, as `bind_handle` says it, and the first handle
        in the way. One that is not the swarm's is "released" too."""
        with self._tx(immediate=True) as c:
            live = {h["handle"]: h["agent_id"] for h in c.execute(
                "select handle, agent_id from swarm_handle where swarm_id = ? and released_at is null", (swarm_id,))}
            held, new = sum(a == agent_id for a in live.values()), list[str]()
            for handle in dict.fromkeys(handles):
                if handle not in live:
                    return "released", handle
                if live[handle] == agent_id:
                    continue
                if live[handle]:
                    return "other", handle
                if held + len(new) >= per_agent:
                    return "per_agent_max", handle
                new.append(handle)
            c.executemany("update swarm_handle set agent_id = ? where handle = ?", [(agent_id, h) for h in new])
            return "ok", ""

    # a handle, and where the slice it is for is: which job's node, and which of that node's slices
    _HANDLE = ("select h.*, s.job_id, s.node_idx, s.slice_idx from swarm_handle h left join swarm_slice s on "
               "s.swarm_id = h.swarm_id and s.slice_id = h.idx")

    def swarm_handle(self, handle: str) -> dict[str, Any] | None:
        r = self._con.execute(f"{self._HANDLE} where h.handle = ?", (handle,)).fetchone()
        return None if r is None else dict(r)

    def swarm_handles(self, swarm_id: str, *, live: bool = False) -> list[dict[str, Any]]:
        q = f"{self._HANDLE} where h.swarm_id = ?" + (" and h.released_at is null" if live else "")
        return _dicts(self._con.execute(q + " order by h.assigned_at, h.rowid", (swarm_id,)))

    def was_given_a_node(self, swarm_id: str, agent: str, *, live: bool = False) -> bool:
        """Whether `agent` ever held a node of the swarm; `live`: whether it holds one now."""
        q = "select 1 from swarm_handle where swarm_id = ? and agent_id = ?"
        return bool(agent) and self._con.execute(q + (" and released_at is null" if live else "") + " limit 1",
                                                 (swarm_id, agent)).fetchone() is not None

    def update_swarm_handle(self, handle: str, **fields: Any) -> None:
        if fields:
            with self._tx(immediate=True) as c:
                c.execute(f"update swarm_handle set {', '.join(f'{k} = ?' for k in fields)} where handle = ?",
                          (*fields.values(), handle))

    def release_swarm_handle(self, handle: str, *, why: str, now: float, slice_state: str = "free",
                             running: int = 0) -> bool:
        """A handle given back (`why`: by whom): retired (a later call with it is refused), its slice back to the pool
        with its `slice_state` and `running` count (a draining one's commands still run until the grace) — in ONE
        transaction, so another process's close never finds the count half-written (review round 2) —, logged
        (`swarm.release`). True when this call retired it; False for one already retired — by a close, the swarm's job
        ending, or another give-back, while this one was on its way — which is left as it is."""
        with self._tx(immediate=True) as c:
            h = c.execute("select * from swarm_handle where handle = ?", (handle,)).fetchone()
            if h is None or h["released_at"] is not None:
                return False
            c.execute("update swarm_handle set released_at = ?, released_why = ? where handle = ?", (now, why, handle))
            c.execute("update swarm_slice set handle = null, worker = null, running = ?, state = ? where swarm_id = ? "
                      "and slice_id = ? and handle = ?", (running, slice_state, h["swarm_id"], h["idx"], handle))
            c.execute("update swarm_request set returned = 1 where handle = ?", (handle,))
            self._release_event(c, h, why, now)
            return True

    # a slice whose job goes on: one of a job that is being ended stays `draining`, and is given to nobody again
    _JOB_GOES_ON = ("not exists (select 1 from job where job.id = swarm_slice.job_id and "
                    "coalesce(job.stop, 'none') != 'none')")

    def free_swarm_slices(self, swarm_id: str, slices: Iterable[int]) -> None:
        """Draining slices free (nothing of their last holders' runs) — only those still draining, of a job that is not
        being ended, in ONE transaction (the reviews of 2026-12-08: a close landed while one was reset)."""
        if ids := list(slices):
            with self._tx(immediate=True) as c:
                c.executemany("update swarm_slice set state = 'free', running = 0 where swarm_id = ? and slice_id = ? "
                              f"and state = 'draining' and {self._JOB_GOES_ON}", [(swarm_id, i) for i in ids])

    def note_swarm_running(self, swarm_id: str, slice_id: int, running: int) -> None:
        """A slice's `running` count as its counterpart said — never on a node that the end of its job marked `ended`
        (its commands ended with the job): a poll's answer can land just after another process's `finish_swarm` (the
        reviews of 2026-12-08)."""
        with self._tx(immediate=True) as c:
            c.execute("update swarm_slice set running = ? where swarm_id = ? and slice_id = ? and not exists (select 1 "
                      "from swarm_node n where n.job_id = swarm_slice.job_id and n.node_idx = swarm_slice.node_idx and "
                      "n.state = 'ended')", (running, swarm_id, slice_id))

    def accrue_swarm(self, swarm_id: str, now: float) -> None:
        """The swarm's node-seconds since the last look, each into one bucket of its slice by the slice's state (and
        into its handle's, for one an agent holds): `swarm_nodes.accrue`. The slices of a node share its seconds, so
        they add up to what the node bills, however it is cut. ONE transaction for all the slices, which it reads
        itself: each tick does this on the event loop, and one transaction a node took 400 for 200 nodes. A slice whose
        job has not started (no `acct_at`) or that has ended is left as it is. Where the clock was set back, `acct_at`
        goes back with it: what passes from then on is counted, not only what passes the old time."""
        buckets = {"free": "free_s", "starting": "starting_s", "lost": "lost_s", "refused": "lost_s"}
        alike: _Alike = {}
        with self._tx(immediate=True) as c:
            for idx, state, handle, running, at, cut in c.execute(
                    f"select s.slice_id, {self._SHOWN}, s.handle, s.running, s.acct_at, n.slices from swarm_slice s "
                    "join swarm_node n on n.job_id = s.job_id and n.node_idx = s.node_idx where s.swarm_id = ? and "
                    "s.acct_at is not null and n.state != 'ended'", (swarm_id,)):
                dt = max(0.0, now - float(at)) / max(1, int(cut or 1))
                if state in ("assigned", "draining"):
                    bucket = "busy_s" if int(running or 0) > 0 else "held_s"
                    if handle:   # (a draining slice has none)
                        alike.setdefault((f"update swarm_handle set {bucket} = coalesce({bucket}, 0) + ? where handle",
                                          (dt,)), []).append(handle)
                else:
                    bucket = buckets[state]
                alike.setdefault((f"update swarm_slice set acct_at = ?, {bucket} = coalesce({bucket}, 0) + ? where "
                                  "swarm_id = ? and slice_id", (now, dt, swarm_id)), []).append(idx)
            _write_alike(c, alike)

    def ran_unnamed(self, handle: str) -> bool:
        """Whether a command was sent with `handle` though its slice was never handed over to it by name: 0.2.0 and
        earlier gave their nodes out so. The slice must not be reset for it now (`swarm_nodes._take`)."""
        return self._con.execute(
            "select 1 from swarm_request r join swarm_handle h on h.handle = r.handle join swarm_slice s on "
            "s.swarm_id = h.swarm_id and s.slice_id = h.idx where h.handle = ? and s.fence is not h.handle limit 1",
            (handle,)).fetchone() is not None

    def pending_request(self, handle: str, session: str, command: str) -> dict[str, Any] | None:
        """The command's request still waiting for its outcome to reach the agent (the dedup window)."""
        r = self._con.execute("select * from swarm_request where handle = ? and session = ? and command = ? and "
                              "returned = 0 order by sent_at desc limit 1", (handle, session, command)).fetchone()
        return None if r is None else dict(r)

    def add_request(self, request: str, *, handle: str, session: str, command: str, now: float) -> None:
        with self._tx(immediate=True) as c:
            c.execute("insert or ignore into swarm_request (request, handle, session, command, sent_at) "
                      "values (?,?,?,?,?)", (request, handle, session, command, now))

    def update_request(self, request: str, **fields: Any) -> None:
        if fields:
            with self._tx(immediate=True) as c:
                c.execute(f"update swarm_request set {', '.join(f'{k} = ?' for k in fields)} where request = ?",
                          (*fields.values(), request))

    def note_ticket(self, handle: str, session: str, ticket: str) -> None:
        """The number of the command that `session` runs, as its counterpart says it, for the last one sent there whose
        own answer was lost: its agent can then ask for it (`request_by_ticket`)."""
        with self._tx(immediate=True) as c:
            c.execute("update swarm_request set ticket = ?1 where request = (select request from swarm_request where "
                      "handle = ?2 and session = ?3 and ticket is null and returned = 0 order by sent_at desc limit 1) "
                      "and not exists (select 1 from swarm_request where handle = ?2 and ticket = ?1)",
                      (ticket, handle, session))

    def request_by_ticket(self, handle: str, ticket: str) -> dict[str, Any] | None:
        r = self._con.execute("select * from swarm_request where handle = ? and ticket = ? order by sent_at desc "
                              "limit 1", (handle, ticket)).fetchone()
        return None if r is None else dict(r)

    # -- stewards (hpc_bridge.stewards): the records' mailboxes, and what each steward said ------------------------
    def add_steward_box(self, kind: str, ref: str, *, mailbox: str | None, why_none: str | None,
                        exchange: str | None, now: float | None = None) -> None:
        """A placement's row: the record's mailbox, or why it has none. A record placed before keeps its first row."""
        at = time.time() if now is None else now
        with self._tx(immediate=True) as c:
            c.execute("insert into steward_box (kind, ref, mailbox, why_none, exchange, created_at) values "
                      "(?,?,?,?,?,?) on conflict (kind, ref) do nothing", (kind, ref, mailbox, why_none, exchange, at))

    def steward_box(self, kind: str, ref: str) -> dict[str, Any] | None:
        r = self._con.execute("select * from steward_box where kind = ? and ref = ?", (kind, ref)).fetchone()
        return None if r is None else dict(r)

    def open_steward_boxes(self, kind: str) -> list[dict[str, Any]]:
        """The records of `kind` whose mailbox is open (a steward was placed, and it is not closed). Oldest first."""
        return [dict(r) for r in self._con.execute(
            "select * from steward_box where kind = ? and mailbox is not null and closed_at is null "
            "order by created_at", (kind,))]

    def hear(self, kind: str, ref: str, event: Mapping[str, Any], at: float) -> bool:
        """One event a steward of record (`kind`, `ref`) sent, read at `at` (our clock), in ONE statement: its row made
        or moved — a heartbeat moves only `last_seq` and `last_heard`; `exit` and `ending` set the state — unless its
        `seq` is at or below the newest taken from that steward (a duplicate: dropped). True when it was new."""
        k = str(event["kind"])
        task = event.get("task")
        native = event.get("job")
        ad = scheduler_named(event.get("scheduler"))
        if native is not None and task is not None and ad is not None and ad.suffixes_array_tasks:   # Slurm
            native = f"{native}_{task}"
        elif native is not None and task is not None and "[]" in str(native):   # PBS: the subjob's own id
            native = str(native).replace("[]", f"[{task}]", 1)
        t = event.get("t")
        began, ended = k == "started", k in ("exit", "ending")
        row = (str(event["agent"]), kind, ref, None if native is None else str(native), event.get("host"),
               event.get("end_time") if began else None, at if began else None, t if began else None,
               int(event["seq"]), at, STEWARD_STATE[k], event.get("rc") if k == "exit" else None,
               event.get("reason") if k == "ending" else None, at if ended else None, t if ended else None, t)
        with self._tx(immediate=True) as c:
            return c.execute(
                "insert into steward (agent, kind, ref, native, host, end_time, started_at, t_started, last_seq, "
                "last_heard, state, rc, reason, ended_at, t_ended, t_last) values (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?) "
                "on conflict (agent) do update set native = coalesce(excluded.native, steward.native), "
                "host = coalesce(excluded.host, steward.host), "
                "end_time = coalesce(excluded.end_time, steward.end_time), "
                "started_at = coalesce(steward.started_at, excluded.started_at), "
                "t_started = coalesce(steward.t_started, excluded.t_started), last_seq = excluded.last_seq, "
                "last_heard = excluded.last_heard, "
                "state = case when excluded.state = 'up' then steward.state else excluded.state end, "
                "rc = coalesce(excluded.rc, steward.rc), reason = coalesce(excluded.reason, steward.reason), "
                "ended_at = coalesce(excluded.ended_at, steward.ended_at), "
                "t_ended = coalesce(excluded.t_ended, steward.t_ended), "
                "t_last = coalesce(excluded.t_last, steward.t_last) "
                "where excluded.last_seq > steward.last_seq and steward.kind = excluded.kind "
                "and steward.ref = excluded.ref", row).rowcount == 1

    def stewards_of(self, kind: str, ref: str) -> list[dict[str, Any]]:
        """The record's stewards, in the order they were heard start (by our read clock), then made: a requeued job's
        current run's steward last."""
        return [dict(r) for r in self._con.execute("select * from steward where kind = ? and ref = ? order by "
                                                   "coalesce(started_at, last_heard), rowid", (kind, ref))]

    def boxes_to_close(self, kind: str | None = None, ref: str | None = None) -> list[dict[str, Any]]:
        """The open mailboxes whose record the scheduler says ended: a job in JOB_ENDED (the meter's reading), a block
        record with `ended_at` set — and no OPEN block record whose row has the same mailbox (a facility block's
        mailbox serves its session's successive blocks on the same terms: hpc_bridge.stewards) —, a campaign closed.
        Oldest first. `kind` and `ref`: that one row only (asked again just before a close terminates anything)."""
        ended = ", ".join(repr(s) for s in JOB_ENDED)
        one, args = ("and b.kind = ? and b.ref = ? ", (kind, ref)) if kind is not None else ("", ())
        return [dict(r) for r in self._con.execute(
            f"select b.* from steward_box b where b.closed_at is null and b.mailbox is not null {one}and ("
            f"(b.kind = 'job' and exists (select 1 from job j where j.id = b.ref and j.state in ({ended}))) or "
            "(b.kind = 'block' and exists (select 1 from block k where k.endpoint_id || '/' || k.request = b.ref "
            "and k.ended_at is not null) and not exists (select 1 from steward_box b2 join block k2 on "
            "k2.endpoint_id || '/' || k2.request = b2.ref where b2.kind = 'block' and b2.mailbox = b.mailbox "
            "and k2.ended_at is null)) or "
            "(b.kind = 'campaign' and exists (select 1 from campaign m where m.id = b.ref and m.state = 'closed'))"
            ") order by b.created_at", args)]

    def open_steward_records(self, endpoint_id: str) -> list[tuple[str, str]]:
        """The records of endpoint `endpoint_id` that carry a steward and are still open (their mailbox open, the record
        not ended): a job of an envelope on that endpoint not in JOB_ENDED, a block record of it with no `ended_at`, a
        campaign on it not closed — what the rotation rewrites the facility home's credential for with stewards on, as
        it does for a swarm's job (hpc_bridge.stewards.rotate). (kind, ref), oldest first."""
        ended = ", ".join(repr(s) for s in JOB_ENDED)
        return [(str(r[0]), str(r[1])) for r in self._con.execute(
            "select b.kind, b.ref from steward_box b where b.closed_at is null and b.mailbox is not null and ("
            f"(b.kind = 'job' and exists (select 1 from job j join envelope e on e.id = j.envelope_id where "
            f"j.id = b.ref and e.endpoint_id = ? and j.state not in ({ended}))) or "
            "(b.kind = 'block' and exists (select 1 from block k where k.endpoint_id || '/' || k.request = b.ref "
            "and k.endpoint_id = ? and k.ended_at is null)) or "
            "(b.kind = 'campaign' and exists (select 1 from campaign m where m.id = b.ref and m.endpoint_id = ? "
            "and m.state != 'closed'))) order by b.created_at", (endpoint_id, endpoint_id, endpoint_id))]

    def live_steward_boxes(self, endpoint_id: str | None = None) -> list[dict[str, Any]]:
        """Every open mailbox whose record is still live — a job not in JOB_ENDED, a block record with no `ended_at`, a
        campaign not closed — on endpoint `endpoint_id` (a job's by its envelope's; None: any endpoint): what the
        telemetry reads (hpc_bridge.telemetry, its own bound endpoint's). Newest first."""
        ended = ", ".join(repr(s) for s in JOB_ENDED)
        on = "" if endpoint_id is None else " and e.endpoint_id = :eid"
        on_k = "" if endpoint_id is None else " and k.endpoint_id = :eid"
        on_m = "" if endpoint_id is None else " and m.endpoint_id = :eid"
        return [dict(r) for r in self._con.execute(
            "select b.* from steward_box b where b.closed_at is null and b.mailbox is not null and ("
            "(b.kind = 'job' and exists (select 1 from job j left join envelope e on e.id = j.envelope_id where "
            f"j.id = b.ref and j.state not in ({ended}){on})) or "
            "(b.kind = 'block' and exists (select 1 from block k where k.endpoint_id || '/' || k.request = b.ref "
            f"and k.ended_at is null{on_k})) or "
            f"(b.kind = 'campaign' and exists (select 1 from campaign m where m.id = b.ref and m.state != 'closed'"
            f"{on_m}))) order by b.created_at desc", {"eid": endpoint_id})]

    def add_sample(self, kind: str, ref: str, sample: Mapping[str, Any], at: float) -> bool:
        """One steward's `sample` (telemetry.clean_sample's), read at `at` (our clock): kept unless a copy of it is
        (the same agent and seq); the steward's older samples past SAMPLES_KEPT dropped. True when it was new."""
        body = {k: v for k, v in sample.items() if k not in ("v", "kind", "agent", "seq", "t", "host", "record",
                                                                 "scheduler", "job", "task")}
        with self._tx(immediate=True) as c:
            new = c.execute("insert into node_sample (agent, seq, kind, ref, host, t, at, body) values "
                            "(?,?,?,?,?,?,?,?) on conflict (agent, seq) do nothing",
                            (str(sample["agent"]), int(sample["seq"]), kind, ref, sample.get("host"), sample.get("t"),
                             at, json.dumps(body, sort_keys=True))).rowcount == 1
            if new:
                c.execute("delete from node_sample where agent = ? and seq <= (select seq from node_sample where "
                          "agent = ? order by seq desc limit 1 offset ?)", (str(sample["agent"]),
                                                                            str(sample["agent"]), SAMPLES_KEPT))
            return new

    def steward_boxes_since(self, since: float) -> list[dict[str, Any]]:
        """The records a steward was placed for whose mailbox is open, or closed at or after `since`: what the node
        telemetry page shows (hpc_bridge.telemetry.view). Newest first."""
        return [dict(r) for r in self._con.execute(
            "select * from steward_box where mailbox is not null and (closed_at is null or closed_at >= ?) "
            "order by created_at desc", (since,))]

    def block_record(self, ref: str) -> dict[str, Any] | None:
        """The block record whose steward ref is `ref` ('<endpoint>/<request>')."""
        r = self._con.execute("select * from block where endpoint_id || '/' || request = ?", (ref,)).fetchone()
        return None if r is None else dict(r)

    def rows_among(self, table: str, column: str, values: Iterable[Any], *,
                   order: str = "rowid") -> list[dict[str, Any]]:
        """The rows of `table` whose `column` is one of `values`, read together: for a page of many records, where a
        query for each would hold everything else up. Rows with the same value are in `order`. (A job's has its unit,
        as `job` gives it. 500 values a statement: an older SQLite takes 999.)"""
        read = self._JOB if table == "job" else f"select * from {table}"
        wanted = sorted({str(v) for v in values if v})
        out: list[dict[str, Any]] = []
        for i in range(0, len(wanted), 500):
            some = wanted[i:i + 500]
            out += _dicts(self._con.execute(
                f"{read} where {column} in ({','.join('?' * len(some))}) order by {order}", some))
        return out

    def envelopes_held(self, envelope_ids: Iterable[str]) -> dict[str, float]:
        """`envelope_held` of each of these envelopes, read together."""
        held = {str(e["id"]): float(e["unledgered_hold"] or 0.0)
                for e in self.rows_among("envelope", "id", envelope_ids)}
        for j in self.rows_among("job", "envelope_id", held):
            held[j["envelope_id"]] += job_hold(j)
        return {i: h if math.isfinite(h) else math.inf for i, h in held.items()}

    def add_samples(self, kind: str, ref: str, samples: Iterable[tuple[Mapping[str, Any], float]]) -> int:
        """Many samples of record (`kind`, `ref`) at once — each (telemetry.clean_sample's sample, our clock at its
        read) — in ONE transaction, as `add_sample` keeps them one by one (a copy dropped; each steward's oldest past
        SAMPLES_KEPT dropped). How many were new."""
        skip = ("v", "kind", "agent", "seq", "t", "host", "record", "scheduler", "job", "task")
        rows = [(str(s["agent"]), int(s["seq"]), kind, ref, s.get("host"), s.get("t"), at,
                 json.dumps({k: v for k, v in s.items() if k not in skip}, sort_keys=True)) for s, at in samples]
        with self._tx(immediate=True) as c:
            before = c.total_changes
            c.executemany("insert into node_sample (agent, seq, kind, ref, host, t, at, body) values "
                          "(?,?,?,?,?,?,?,?) on conflict (agent, seq) do nothing", rows)
            new = c.total_changes - before
            for agent in {r[0] for r in rows}:
                c.execute("delete from node_sample where agent = ? and seq <= (select seq from node_sample where "
                          "agent = ? order by seq desc limit 1 offset ?)", (agent, agent, SAMPLES_KEPT))
            return int(new)

    def prune_samples_chunk(self, before: float, *, most: int | None = None, limit: int = 5000) -> int:
        """ONE transaction of a prune, at most `limit` rows: the oldest samples read before `before` (our clock), else
        — `most` given — the oldest past `most` rows in all (the table's bound whatever the number of stewards:
        SAMPLES_MAX). How many (0: nothing left to prune). A prune is these chunks one after the other
        (telemetry.prune / prune_async), so the write lock is held at most one chunk at a time."""
        lim = max(1, int(limit))
        with self._tx(immediate=True) as c:
            n = int(c.execute("delete from node_sample where rowid in (select rowid from node_sample where at < ? "
                              "order by at limit ?)", (before, lim)).rowcount)
            if n == 0 and most is not None:
                excess = int(c.execute("select count(*) from node_sample").fetchone()[0]) - max(0, int(most))
                if excess > 0:
                    n = int(c.execute("delete from node_sample where rowid in (select rowid from node_sample order by "
                                      "at limit ?)", (min(excess, lim),)).rowcount)
            return n

    def prune_samples(self, before: float, *, most: int | None = None) -> int:
        """`prune_samples_chunk` until nothing is left to prune: how many in all."""
        total = 0
        while (n := self.prune_samples_chunk(before, most=most)) > 0:
            total += n
        return total

    def samples_count(self) -> int:
        """How many samples the ledger keeps."""
        return int(self._con.execute("select count(*) from node_sample").fetchone()[0])

    def has_samples(self) -> bool:
        """Does the ledger keep any sample (one indexed row looked up)?"""
        return self._con.execute("select 1 from node_sample limit 1").fetchone() is not None

    def keep_services(self, kind: str, ref: str, ev: Mapping[str, Any], at: float) -> bool:
        """One node program's `services` (services.clean_services's), read at `at` (our clock) from the mailbox of
        record (`kind`, `ref`): the node's whole list, so it replaces the one before — unless its `seq` is at or below
        that one's (a copy, or an older event read late: dropped). True when it was taken."""
        body = {k: ev[k] for k in ("services", "unread", "node", "lead") if k in ev}
        with self._tx(immediate=True) as c:
            return c.execute(
                "insert into node_service (agent, kind, ref, seq, host, fabric_host, t, at, body) values "
                "(?,?,?,?,?,?,?,?,?) on conflict (agent) do update set seq = excluded.seq, host = excluded.host, "
                "fabric_host = excluded.fabric_host, t = excluded.t, at = excluded.at, body = excluded.body "
                "where excluded.seq > node_service.seq and node_service.kind = excluded.kind "
                "and node_service.ref = excluded.ref",
                (str(ev["agent"]), kind, ref, int(ev["seq"]), ev.get("host"), ev.get("fabric_host"), ev.get("t"), at,
                 json.dumps(body, sort_keys=True))).rowcount == 1

    def services_rows(self, only: Iterable[tuple[str, str]] | None = None) -> list[dict[str, Any]]:
        """The `node_service` rows of these records (`only`, each a kind and ref; None: of all), each body parsed, in
        the order they were read."""
        if only is None:
            return self._samples(self._con.execute("select * from node_service order by at, rowid"))
        rows: list[dict[str, Any]] = []
        for kind, ref in dict.fromkeys(only):
            rows += self._samples(self._con.execute("select * from node_service where kind = ? and ref = ?",
                                                    (kind, ref)))
        return sorted(rows, key=lambda r: float(r["at"]))

    def last_sample(self, agent: str) -> dict[str, Any] | None:
        """The newest sample a node program sent (one indexed row), its body parsed; None: none is kept."""
        rows = self._samples(self._con.execute("select * from node_sample where agent = ? order by seq desc limit 1",
                                               (agent,)))
        return rows[0] if rows else None

    def has_services(self) -> bool:
        """Does the ledger keep any node's services (one row looked up)?"""
        return self._con.execute("select 1 from node_service limit 1").fetchone() is not None

    def prune_services(self, before: float, *, most: int | None = None) -> int:
        """The services read before `before` (our clock) dropped where their record is over or gone, or their node
        program said its own end — a live one's are kept however old: its mailbox may be read only when someone asks —
        and, `most` given, the oldest past `most` rows in all (SERVICES_MAX). A node job's are kept under its name,
        which its script's path has (node_job.origin_of). How many."""
        live = ", ".join(repr(s) for s in JOB_LIVE)
        with self._tx(immediate=True) as c:
            n = int(c.execute(
                "delete from node_service where at < ? and (exists (select 1 from steward s where "
                "s.agent = node_service.agent and s.state != 'up') or not ("
                f"(kind = 'job' and exists (select 1 from job j where j.state in ({live}) and (j.id = node_service.ref "
                "or instr(coalesce(j.script_path, ''), '/' || node_service.ref || '/') > 0))) or "
                "(kind = 'block' and exists (select 1 from block k where k.endpoint_id || '/' || k.request = "
                "node_service.ref and k.ended_at is null)) or "
                "(kind = 'campaign' and exists (select 1 from campaign m where m.id = node_service.ref "
                "and m.state != 'closed'))))", (before,)).rowcount)
            if most is not None:
                n += int(c.execute("delete from node_service where rowid in (select rowid from node_service "
                                   "order by at desc, rowid desc limit -1 offset ?)", (max(0, int(most)),)).rowcount)
            return n

    def live_records(self) -> list[tuple[str, str]]:
        """Every record the ledger says bills now — a job `running` (not a campaign's reservation nor its blocks' rows:
        their campaign stands for them; nor a compute block's, metered `running` once its job is linked: its block
        record stands for it), a block record up and not ended (nor its job, where that is a node job with a row: its
        record stays open until a later yes or stop looks at it), a campaign not closed — whether a steward was placed
        for it or not: what the node telemetry page counts in what bills now (hpc_bridge.telemetry.timeline), each by
        its own rate. (kind, ref), as steward_box keys them."""
        over = ",".join("?" * len(JOB_ENDED))
        return [(str(r[0]), str(r[1])) for r in self._con.execute(
            "select 'job', id from job where state = 'running' "
            "and source not in ('campaign', 'campaign_block', 'pool_block') union all "
            "select 'block', endpoint_id || '/' || request from block where up_at is not null and ended_at is null "
            f"and not exists (select 1 from job where job.id = block.row and job.state in ({over})) "
            "union all select 'campaign', id from campaign where state != 'closed'", JOB_ENDED)]

    @staticmethod
    def _samples(rows: sqlite3.Cursor) -> list[dict[str, Any]]:
        """`node_sample` or `node_service` rows, each body parsed."""
        out = _dicts(rows)
        for d in out:
            try:
                d["body"] = json.loads(d["body"])
            except (TypeError, ValueError):
                d["body"] = {}
        return out

    def samples_since(self, since: float) -> list[dict[str, Any]]:
        """Every sample read at or after `since` (our clock), its body parsed: oldest first, by record, then steward."""
        return self._samples(self._con.execute("select * from node_sample where at >= ? order by kind, ref, agent, seq",
                                               (since,)))

    def newest_samples(self, since: float, each: int) -> list[dict[str, Any]]:
        """`samples_since`, but only each steward's newest `each`: what says how its node is now. (Each steward is found
        by a step in the (agent, seq) index, so an hour of a large swarm's samples is not read for its last minutes.)"""
        return self._samples(self._con.execute(
            "with recursive a (agent) as (select min(agent) from node_sample union all "
            "select (select min(agent) from node_sample where agent > a.agent) from a where a.agent is not null) "
            "select s.* from a join node_sample s on s.agent = a.agent where a.agent is not null and s.at >= ? "
            "and s.seq > coalesce((select seq from node_sample where agent = a.agent order by seq desc "
            "limit 1 offset ?), -1) order by s.kind, s.ref, s.agent, s.seq", (since, max(1, int(each)))))

    def samples_of(self, agent: str, since: float) -> list[dict[str, Any]]:
        """`samples_since` of one steward."""
        return self._samples(self._con.execute("select * from node_sample where agent = ? and at >= ? order by seq",
                                               (agent, since)))

    def sample_before(self, agent: str, at: float) -> dict[str, Any] | None:
        """A steward's newest sample taken before `at`: by its node's clock, and at the latest when we read it."""
        got = self._samples(self._con.execute("select * from node_sample where agent = ? and "
                                              "min(at, coalesce(t, at)) < ? order by seq desc limit 1", (agent, at)))
        return got[0] if got else None

    def sample_from(self, agent: str, at: float) -> dict[str, Any] | None:
        """A steward's first sample taken at or after `at` (as `sample_before` tells it)."""
        got = self._samples(self._con.execute("select * from node_sample where agent = ? and "
                                              "min(at, coalesce(t, at)) >= ? order by seq limit 1", (agent, at)))
        return got[0] if got else None

    def close_box(self, kind: str, ref: str, now: float | None = None) -> None:
        """The record's mailbox and its stewards' were terminated on the exchange."""
        at = time.time() if now is None else now
        with self._tx(immediate=True) as c:
            c.execute("update steward_box set closed_at = ? where kind = ? and ref = ? and closed_at is null",
                      (at, kind, ref))

    def read_result(self, kind: str, ref: str, *, ok: bool, error: str | None = None,
                    now: float | None = None) -> None:
        """Our read of the record's mailbox: one that succeeded sets `read_at` and clears `read_error`; one that failed
        says why, and leaves `read_at` (the last success) as it was."""
        at = time.time() if now is None else now
        with self._tx(immediate=True) as c:
            if ok:
                c.execute("update steward_box set read_at = ?, read_error = null where kind = ? and ref = ?",
                          (at, kind, ref))
            else:
                c.execute("update steward_box set read_error = ? where kind = ? and ref = ?",
                          ((error or "the read failed")[:300], kind, ref))


# rows that get the same values: {(the update up to its last column, its values): that column's, one a row}
_Alike = dict[tuple[str, tuple[Any, ...]], list[Any]]


def _write_alike(c: sqlite3.Connection, alike: _Alike) -> None:
    """Each update in one statement for all its rows, 500 at most (an older SQLite takes 999 values). A look at a swarm
    changes 200 nodes on the event loop, most of them alike, and after each statement another thread may go first."""
    for (update, values), of in alike.items():
        for i in range(0, len(of), 500):
            some = of[i:i + 500]
            c.execute(f"{update} in ({','.join('?' * len(some))})", (*values, *some))


def _dicts(rows: sqlite3.Cursor) -> list[dict[str, Any]]:
    """The rows of a select, each a dict. `dict(row)` looks every column up by its name again: on a job's 67 columns
    that was most of a read of a few hundred rows. (No two columns of the select may share a name.)"""
    names = [d[0] for d in rows.description]
    return [dict(zip(names, r, strict=True)) for r in rows]


def _busy(exc: BaseException) -> LedgerBusy | None:
    """The `LedgerBusy` for a wait for the ledger's lock given up — SQLITE_BUSY, any of its extended codes ("database is
    locked"), in a transaction or a read (`live_work.read`) — else None: every other error goes on as it is."""
    if not (isinstance(exc, sqlite3.OperationalError)
            and (getattr(exc, "sqlite_errorcode", 0) or 0) & 0xFF == sqlite3.SQLITE_BUSY):
        return None
    return LedgerBusy(f"hpc-bridge's ledger is busy: another hpc-bridge process was writing to it, and this step "
                      f"gave up after waiting up to {BUSY_TIMEOUT_MS / 1000:g} s ({exc}). Nothing of this step was "
                      "written; call it again.")


def _nobody() -> None:
    """`Ledger.on_write` of a ledger whose writes nobody waits for."""


class _Tx:
    """A transaction on an autocommit connection: BEGIN (IMMEDIATE when asked) … COMMIT, ROLLBACK on error — and when
    the COMMIT itself fails (a full disk, an I/O error), so the connection is never left inside a transaction that
    holds the write lock. A wait for the write lock given up — at BEGIN IMMEDIATE, at a deferred transaction's first
    write, at COMMIT — is rolled back and raised as `LedgerBusy` (`_busy`). `on_write` is called once a row it changed
    is committed."""

    def __init__(self, con: sqlite3.Connection, immediate: bool, on_write: Callable[[], None]) -> None:
        self._con, self._immediate, self._on_write = con, immediate, on_write
        self._changes = con.total_changes

    def __enter__(self) -> sqlite3.Connection:
        try:
            self._con.execute("begin immediate" if self._immediate else "begin")
        except sqlite3.OperationalError as exc:
            if (busy := _busy(exc)) is not None:
                raise busy from exc
            raise
        return self._con

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        if exc_type is not None:
            self._rollback()   # and the error that got here goes on (a busy wait as LedgerBusy)
            if (busy := _busy(exc)) is not None:
                raise busy from exc
            return
        try:
            self._con.execute("commit")
        except BaseException as err:
            self._rollback()
            if (busy := _busy(err)) is not None:
                raise busy from err
            raise
        if self._con.total_changes != self._changes:
            self._on_write()

    def _rollback(self) -> None:
        """Roll back what is still open — after some errors (a full disk, an I/O error) SQLite has rolled back itself —
        never hiding the error that got here behind the rollback's own."""
        if self._con.in_transaction:
            with contextlib.suppress(sqlite3.Error):
                self._con.execute("rollback")
