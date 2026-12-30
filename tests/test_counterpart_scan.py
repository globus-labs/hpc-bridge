"""The swarm role's /proc scan, bounded (S1 of the Aurora scale scenarios, 2026-12-18; vault `Modules/counterpart.md`).

A worker's poll of node 3 went unanswered for 100 s ("No answer from node 3's counterpart within 100 s (TimeoutError)")
while an xpu-smi probe — a GPU-driver call — ran on that node. The counterpart counts its node's work by reading
processes' /proc/<pid>/environ for its marker: from a renewal, a status and every poll, and it did so holding the
Node's lock. A read of a process's environment waits on that process's memory map, which a process in D state can
hold, so one such read held the lock, and every call behind it waited. Now:

(a) only this user's processes outside the commands' live groups are read: a command's own processes (the probe) are
    counted by their group and never read;
(b) the reads run in a thread of their own, bounded by `counterpart.SCAN_S`: past it the processes not read are
    `unread` (unknown: never counted as ours or not), and a read still blocked is skipped by later scans until it
    returns;
(c) the Node's lock is never held across them: the live groups are a snapshot taken under it, and the files are read
    outside it. A renewal, a status or a poll answers within its budget whatever /proc does.

A fake /proc reader that blocks stands for the process in D state: `Node.read_environ` over a /proc tree under tmp
(any OS), and on Linux the module's own `open` for a real process's environ (the read the old scan made too). Only
the standard library and the node program are imported, so the file also runs in the fake node container
(`--noconftest`).
"""
from __future__ import annotations

import builtins
import os
import signal
import sys
import threading
import time
import uuid
from pathlib import Path

import pytest

from hpc_bridge import counterpart as cp

LINUX = sys.platform.startswith("linux") and os.path.isdir("/proc/self")
MARGIN_S = 8.0          # generous: under load a thread's start, a fork or a join can lag by seconds
FAKE = 4_100_001        # made-up pids for the /proc tree under tmp: only ever read, never signalled


def _node(tmp_path: Path, **kw) -> cp.Node:
    d = tmp_path / "job"
    d.mkdir(exist_ok=True)
    n = cp.Node(swarm_id="swm-0123456789ab", job_id="job-00000000aa01", node=3, dir=str(d), dead_man_s=3600.0,
                deadline=time.time() + 86400, native="9000001.pbs-made-up", host="x9999c0s3b0n0", **kw)
    n.id = str(uuid.uuid4())   # its Academy agent id (the clock loop sets it on the node)
    return n


def _stat_line(pid: int, pgrp: int, state: str = "S", threads: int = 1, start: int = 1) -> str:
    return f"{pid} (sleep) {state} 1 {pgrp} {pgrp} 0 -1 4194304 0 0 0 0 0 0 0 0 20 0 {threads} 0 {start} 0 0\n"


def _proc(root: Path, pid: int, *, pgrp: int, env: dict[str, str]) -> Path:
    """One process in a /proc tree under tmp: its stat (its group, as the kernel writes it) and its environ."""
    d = root / str(pid)
    d.mkdir(parents=True)
    (d / "stat").write_text(_stat_line(pid, pgrp))
    (d / "environ").write_bytes(b"\0".join(f"{k}={v}".encode() for k, v in env.items()) + b"\0")
    return d / "environ"


class Hangs:
    """A /proc reader that blocks on `paths` until released, as a read behind a process in D state does; any other
    path it reads as the node program does."""

    def __init__(self, paths: set[str]) -> None:
        self.paths = paths
        self.entered = threading.Event()
        self.release = threading.Event()
        self.blocked = 0

    def __call__(self, path: str) -> bytes:
        if path in self.paths:
            self.blocked += 1
            self.entered.set()
            self.release.wait(60.0)
        return cp.read_environ(path)


def _in_thread(fn, *args) -> tuple[threading.Thread, list]:
    out: list = []

    def run() -> None:
        t0 = time.monotonic()
        got = fn(*args)
        out.append((got, time.monotonic() - t0))

    t = threading.Thread(target=run, daemon=True)
    t.start()
    return t, out


def _settle(pred, s: float = 10.0) -> bool:
    end = time.time() + s
    while time.time() < end:
        if pred():
            return True
        time.sleep(0.02)
    return pred()


@pytest.fixture
def quick(monkeypatch):
    monkeypatch.setattr(cp, "SCAN_S", 0.5, raising=False)   # (raising=False: so a build without it shows its behaviour)


# ---- any OS: a /proc tree under tmp, the read that hangs is `Node.read_environ` -------------------------------------

def test_a_read_that_hangs_is_bounded_said_unread_and_never_holds_the_node_s_lock(tmp_path, quick):
    n = _node(tmp_path)
    mark = {cp.WORK_MARKER: f"{n.id}/a"}
    root = tmp_path / "proc"
    _proc(root, FAKE, pgrp=FAKE, env={"HOME": "/home/u", **mark})                  # detached work, read in time
    hung = _proc(root, FAKE + 1, pgrp=FAKE + 1, env=mark)                           # detached work behind a D state
    _proc(root, FAKE + 2, pgrp=FAKE + 2, env={"HOME": "/home/u"})                   # another process of the user's
    n.proc, n.read_environ = str(root), Hangs({str(hung)})
    th, out = _in_thread(n.act, "status", {})
    assert n.read_environ.entered.wait(MARGIN_S)
    assert n._lock.acquire(timeout=2.0), "the Node's lock was held across a /proc read"   # (c)
    n._lock.release()
    th.join(cp.SCAN_S + MARGIN_S)
    assert not th.is_alive(), "a status waited on a /proc read past its bound"         # (b)
    (got, took), = out
    assert took < cp.SCAN_S + MARGIN_S
    assert got["running"] == 1 and got["unread"] >= 1, got                             # what was read; the rest unknown
    t0 = time.monotonic()
    again = n.act("status", {})                                                        # the hung read is skipped…
    assert time.monotonic() - t0 < cp.SCAN_S, "a later scan waited on the read still blocked"
    assert (again["running"], again["unread"]) == (1, 1), again                      # …and still said unread
    assert n.read_environ.blocked == 1
    n.read_environ.release.set()                                                       # the process leaves D state
    assert _settle(lambda: not n._stuck), n._stuck
    assert {k: n.act("status", {})[k] for k in ("running", "unread")} == {"running": 2, "unread": 0}


def test_a_renewal_and_a_poll_answer_within_their_bound_while_a_read_hangs(tmp_path, quick):
    """The request path (S1: a poll of node 3, 100 s): a renewal from hpc-bridge and a worker's poll each answer within
    the scan's bound while a /proc read hangs; neither waits on the other's scan, nor on the lock."""
    n = _node(tmp_path)
    root = tmp_path / "proc"
    hung = _proc(root, FAKE, pgrp=FAKE, env={cp.WORK_MARKER: f"{n.id}/b"})
    n.proc, n.read_environ = str(root), Hangs({str(hung)})
    ticket = n.act("run", {"session": "a", "command": "echo done"})["ticket"]
    try:
        first, _ = _in_thread(n.act, "status", {})                                  # a scan that hangs…
        assert n.read_environ.entered.wait(MARGIN_S)
        renew, renew_out = _in_thread(n.act, "renew", {})                           # …while hpc-bridge renews…
        poll, poll_out = _in_thread(n.act, "poll", {"ticket": ticket, "wait_s": 5})  # …and a worker polls
        for t in (first, renew, poll):
            t.join(5 + cp.SCAN_S + MARGIN_S)
            assert not t.is_alive()
        (lease, _), = renew_out
        (polled, took), = poll_out
        assert "lease_until" in lease and lease["unread"] == 1, lease
        assert polled["state"] == "exited" and "done" in polled["tail"] and polled["unread"] == 1, polled
        assert took < 5 + cp.SCAN_S + MARGIN_S
    finally:
        n.read_environ.release.set()


def test_only_this_users_processes_outside_the_live_groups_are_read(tmp_path, quick, monkeypatch):
    """(a): a process in a command's live group is counted by its group and never read; one of another user's is never
    read either (its /proc files are not its owner's to read)."""
    n = _node(tmp_path)
    root = tmp_path / "proc"
    in_group = _proc(root, FAKE, pgrp=FAKE + 50, env={cp.WORK_MARKER: f"{n.id}/a"})
    theirs = _proc(root, FAKE + 1, pgrp=FAKE + 1, env={cp.WORK_MARKER: f"{n.id}/a"})
    _others(monkeypatch, {theirs.parent})
    n.proc, n.read_environ = str(root), Hangs({str(in_group), str(theirs)})
    scan = n._marked(None, {FAKE + 50})
    assert scan == cp.Scan([], 0) and n.read_environ.blocked == 0, scan


def _others(monkeypatch, dirs: set[Path]) -> None:
    """The node program's `os`, but the /proc directories `dirs` are another user's."""
    names = {str(d) for d in dirs}

    class _Os:
        def __getattr__(self, name):
            return getattr(os, name)

        def stat(self, path, *a, **kw):
            st = os.stat(path, *a, **kw)
            if str(path) in names:
                return os.stat_result((*tuple(st)[:4], os.getuid() + 1, *tuple(st)[5:10]))
            return st

    monkeypatch.setattr(cp, "os", _Os())


# ---- review round 1 of #405: what was not read is never called idle, never killed blind -----------------------------

def test_a_reset_never_kills_what_it_could_not_read_and_says_what_is_left(tmp_path, quick):
    """A detached process behind a hung /proc read: a reset cannot prove it is the swarm's, so it never signals it —
    and its answer says what is left (`running`, `unread`), so hpc-bridge keeps the node draining instead of freeing
    it. Once the read returns, the next reset reads it and kills it."""
    n = _node(tmp_path)
    root = tmp_path / "proc"
    hung = _proc(root, FAKE, pgrp=FAKE, env={cp.WORK_MARKER: f"{n.id}/a"})
    n.proc, n.read_environ = str(root), Hangs({str(hung)})
    try:
        got = n.act("reset", {})
        assert got["killed"] == 0 and (got["running"], got["unread"]) == (0, 1), got
    finally:
        n.read_environ.release.set()


def test_the_counterpart_s_own_group_is_never_read(tmp_path, quick):
    """Its own children — the sampler's nvidia-smi, which can be the call stuck in a GPU driver — share its process
    group, and no command's work does (each command starts a session of its own): never read, never unread."""
    n = _node(tmp_path)
    root = tmp_path / "proc"
    own = _proc(root, FAKE, pgrp=os.getpgrp(), env={cp.WORK_MARKER: f"{n.id}/a"})
    n.proc, n.read_environ = str(root), Hangs({str(own)})
    try:
        assert n._marked(None, set()) == cp.Scan([], 0) and n.read_environ.blocked == 0
    finally:
        n.read_environ.release.set()


def test_unread_counts_only_this_users_processes(tmp_path, quick, monkeypatch):
    """A scan cut short by a hung read leaves other users' processes unread too; they are never ours, so `unread`
    never counts them (it said 4 here: the node then read as busy with other users' work)."""
    n = _node(tmp_path)
    root = tmp_path / "proc"
    hung = _proc(root, FAKE, pgrp=FAKE, env={cp.WORK_MARKER: f"{n.id}/a"})
    theirs = {_proc(root, FAKE + i, pgrp=FAKE + i, env={"HOME": "/home/other"}).parent for i in (1, 2, 3)}
    _others(monkeypatch, theirs)
    n.proc, n.read_environ = str(root), Hangs({str(hung)})
    try:
        assert n._marked(None, set()) == cp.Scan([], 1)
    finally:
        n.read_environ.release.set()


# ---- a killed process counts until it is over (CI, 2026-12-30) -------------------------------------------------------

class Dying:
    """A detached process of the node's slice `at`, in a /proc tree under tmp, and the `os` that signals it. A SIGKILL
    takes its memory at once, its marker with it (the kernel then refuses its environ), and it is not over before
    `then`: it lets go of its files, so of a port or a GPU, after its memory. (Linux: 1 kill in 6 seen so, for up to
    28 ms.) With `reads`, it is over once its stat has been read that many times since."""

    def __init__(self, n: cp.Node, root: Path, monkeypatch: pytest.MonkeyPatch, at: int = 0, reads: int = 0) -> None:
        self.env = _proc(root, FAKE, pgrp=FAKE, env={cp.WORK_MARKER: f"{n.id}/{at}/a" if n.sliced else f"{n.id}/a"})
        self.kills, self.reads, real = 0, reads, cp._stat
        dying = self

        class _Os:
            def __getattr__(self, name):
                return getattr(os, name)

            def getpgid(self, pid):
                return pid

            def kill(self, pid, sig):
                assert (pid, sig) == (FAKE, signal.SIGKILL)
                dying.kills += 1
                dying.then("R")

        def stat(proc, pid):
            got = real(proc, pid)
            if pid == FAKE and self.kills and self.reads:
                self.reads -= 1
                if not self.reads:
                    self.then("Z")
            return got

        def environ(path):
            if self.kills:
                raise PermissionError(13, "Permission denied", path)
            return cp.read_environ(path)

        monkeypatch.setattr(cp, "os", _Os())
        monkeypatch.setattr(cp, "_stat", stat)
        n.proc, n.read_environ = str(root), environ

    def then(self, state: str, **kw: int) -> None:
        new = self.env.with_name("new")
        new.write_text(_stat_line(FAKE, FAKE, state, **kw))
        new.replace(self.env.with_name("stat"))

    @property
    def state(self) -> str:
        return cp._stat(str(self.env.parent.parent), FAKE)[0]


@pytest.mark.parametrize("args", [{"slice": 1}, {"slice": 0, "session": "a"}, {}, {"session": "a"}, {"next_fence": "h-1"}])
def test_a_reset_answers_once_what_it_killed_is_over(tmp_path, monkeypatch, args):
    """A slice's next holder found its port or its GPU still held: the reset had said that nothing ran."""
    monkeypatch.setattr(cp, "SETTLE_S", 60.0)
    n = _node(tmp_path, slices_per_node=2 if "slice" in args else 1)
    dying = Dying(n, tmp_path / "proc", monkeypatch, at=args.get("slice", 0), reads=6)
    got = n.act("reset", args)
    assert (got["killed"], got["running"], got["unread"]) == (1, 0, 0), got
    assert dying.state == "Z", "it still lets go of its files"
    assert n._killed == {}


def test_one_that_is_long_in_going_is_counted_until_it_has_and_its_slice_takes_nothing(tmp_path, monkeypatch):
    """Every count says it, not the first reset's alone: hpc-bridge gives a node away once a renewal counts nothing."""
    monkeypatch.setattr(cp, "SETTLE_S", 0.0)
    n = _node(tmp_path, slices_per_node=2)
    dying = Dying(n, tmp_path / "proc", monkeypatch, at=1)

    def counts() -> tuple[int, list[tuple[int, bool]]]:
        st = n.act("status", {})
        return n.act("renew", {})["running"], [(s["running"], s["cleared"]) for s in st["slices"]]

    for killed in (1, 0):   # the second finds nothing to kill, and knows it all the same
        got = n.act("reset", {"slice": 1})
        assert (got["killed"], got["running"]) == (killed, 1), got
        assert counts() == (1, [(0, True), (1, False)])
        assert n.act("run", {"slice": 1, "session": "a", "command": "echo x"})["refused"] == "not_cleared"
    dying.then("Z")
    assert counts() == (0, [(0, True), (0, False)])
    assert n.act("reset", {"slice": 1})["running"] == 0 and counts() == (0, [(0, True), (0, True)])


def test_one_killed_while_another_call_counts_is_not_missed(tmp_path, monkeypatch):
    """A renewal's count, at its scan as a reset kills: the process is no longer seen there, and was not known before."""
    n = _node(tmp_path)
    dying, real = Dying(n, tmp_path / "proc", monkeypatch), n._marked
    monkeypatch.setattr(cp, "SETTLE_S", 0.0)

    def marked(*a, **kw):
        monkeypatch.setattr(n, "_marked", real)
        assert n.act("reset", {})["killed"] == 1
        return real(*a, **kw)

    monkeypatch.setattr(n, "_marked", marked)
    assert n.act("renew", {})["running"] == 1
    dying.then("Z")
    assert n.act("renew", {})["running"] == 0


@pytest.mark.parametrize("then, left", [
    ({"state": "D"}, 1),
    ({"state": "Z"}, 0),                    # only to be collected, which not every node does
    ({"state": "Z", "threads": 2}, 1),      # its first thread ended before the others
    ({"state": "S", "start": 2}, 0),        # another's by now: the number was used again
    (FileNotFoundError(2, "gone"), 0),
    (ProcessLookupError(3, "gone"), 0),
    (PermissionError(13, "another user's, and hidden"), 0),
    (OSError(24, "no descriptor to read it with"), 1),
], ids=lambda v: str(v))
def test_what_counts_as_over(tmp_path, monkeypatch, then, left):
    monkeypatch.setattr(cp, "SETTLE_S", 0.0)
    n = _node(tmp_path)
    dying = Dying(n, tmp_path / "proc", monkeypatch)
    assert n.act("reset", {})["running"] == 1
    if isinstance(then, dict):
        dying.then(**then)
    else:
        def fails(proc, pid):
            raise then
        monkeypatch.setattr(cp, "_stat", fails)
        monkeypatch.setattr(n, "_marked", lambda *a: cp.Scan([], 0))
    assert n.work() == (left, 0) and len(n._killed) == left


# ---- Linux: the real /proc; the read that hangs is the module's own `open` of one process's environ ------------------

def _hang_environ(monkeypatch, which) -> Hangs:
    """The node program's `open` of /proc/<pid>/environ blocks for every pid `which(pid)` names (the old scan read
    through the same `open`); anything else opens as it does."""
    gate = Hangs(set())
    real = builtins.open

    def fake_open(path, *a, **kw):
        p = str(path)
        if p.startswith("/proc/") and p.endswith("/environ"):
            try:
                pid = int(p.split("/")[2])
            except ValueError:
                pid = -1
            if which(pid):
                gate.blocked += 1
                gate.entered.set()
                gate.release.wait(60.0)
        return real(path, *a, **kw)

    monkeypatch.setattr(cp, "open", fake_open, raising=False)
    return gate


def _pid_of(path: Path, s: float = 10.0) -> int:
    assert _settle(lambda: path.exists() and path.read_text().strip().isdigit(), s), path
    return int(path.read_text().strip())


def _group_of(pid: int) -> int:
    try:
        return os.getpgid(pid)
    except OSError:
        return -1


@pytest.mark.skipif(not LINUX, reason="the real /proc: Linux")
def test_on_linux_a_command_s_own_process_in_d_state_is_never_read(tmp_path, quick, monkeypatch):
    """S1's node 3: the probe (xpu-smi) ran in a command of the worker's own, so it was in that command's live group.
    It is counted by its group, and its environ is never read: a status answers at once, with nothing unread."""
    n = _node(tmp_path)
    ticket = n.act("run", {"session": "probe", "command": "exec sleep 300"})["ticket"]
    group = n.commands[ticket].proc.pid
    try:
        gate = _hang_environ(monkeypatch, lambda pid: _group_of(pid) == group)
        th, out = _in_thread(n.act, "status", {})
        th.join(cp.SCAN_S + MARGIN_S)
        assert not th.is_alive(), "a status waited on a /proc read of the command's own process"
        (got, _), = out
        assert got["running"] >= 1 and got["unread"] == 0 and gate.blocked == 0, (got, gate.blocked)
    finally:
        gate.release.set()
        n.act("reset", {})


@pytest.mark.skipif(not LINUX, reason="the real /proc: Linux")
def test_on_linux_detached_work_whose_read_hangs_is_unread_and_the_node_still_answers(tmp_path, quick, monkeypatch):
    """A process a command detached (setsid) whose environ read hangs: a renewal and a poll answer within their bound,
    the process said unread, the lock free; once its read returns it is counted, and a reset kills it."""
    n = _node(tmp_path)
    pidfile = tmp_path / "detached"
    d = n.act("run", {"session": "b", "command": f"{sys.executable} -c 'import os, time; os.setsid(); time.sleep(300)' "
                                                 f">/dev/null 2>&1 & echo $! > {pidfile}"})["ticket"]
    pid = _pid_of(pidfile)
    assert n.act("poll", {"ticket": d, "wait_s": 10})["state"] == "exited"
    assert _settle(lambda: _group_of(pid) == pid)                                     # its own session: detached
    other = n.act("run", {"session": "c", "command": "echo still"})["ticket"]
    gate = _hang_environ(monkeypatch, lambda p: p == pid)
    try:
        renew, renew_out = _in_thread(n.act, "renew", {})
        assert gate.entered.wait(MARGIN_S)
        assert n._lock.acquire(timeout=2.0), "the Node's lock was held across a /proc read"
        n._lock.release()
        poll, poll_out = _in_thread(n.act, "poll", {"ticket": other, "wait_s": 5})
        for t in (renew, poll):
            t.join(5 + cp.SCAN_S + MARGIN_S)
            assert not t.is_alive(), "a call waited on a /proc read past its bound"
        (lease, _), = renew_out
        (polled, _), = poll_out
        assert "lease_until" in lease and lease["unread"] >= 1, lease
        assert polled["state"] == "exited" and "still" in polled["tail"], polled
        gate.release.set()
        assert _settle(lambda: not n._stuck), n._stuck
        assert n.act("status", {})["running"] >= 1                                     # read now: its work counts
        got = n.act("reset", {"session": "b"})
        assert got["killed"] >= 1, got
        assert _settle(lambda: _group_of(pid) == -1 or _zombie(pid)), pid
    finally:
        gate.release.set()
        try:
            os.kill(pid, signal.SIGKILL)
        except OSError:
            pass


def _zombie(pid: int) -> bool:
    try:
        with open(f"/proc/{pid}/stat") as fh:
            return fh.read().rsplit(")", 1)[1].split()[0] == "Z"
    except OSError:
        return True


def test_the_scan_s_bound_sits_well_inside_a_call_s_bound():
    """The scan answers inside the server's bound on every call to a counterpart (swarm_sched.CALL_TIMEOUT_S, 10 s),
    with room for the call's own round trip."""
    assert 0 < cp.SCAN_S <= 3.0
    assert cp.POLL_MAX_S == 60.0
