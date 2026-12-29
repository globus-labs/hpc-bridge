"""State durability (code review 2026-12, fix PR C: #7, #11, #12, #21, #22; and psutil for liveness).

Each test is one of the review's hermetic probes (`_live/code-review-2026-12/slice-1.md`, `slice-3.md`), made a test:
- #11 (slice 3 C3): `endpoints.json` and `facilities.json` were read-modified-written with no lock and truncated in
  place. 300 puts from 2 processes left 7; a torn file read as `{}`, and the next put wiped every other record.
- #12 (slice 1 C2): dropping a dead login-node pin removed the whole endpoint record: `seeded_credentials` (which
  token store teardown wipes) and `login_node` (#265) went with it.
- #21 (slice 3 E1): a COMMIT that raised left the transaction open on the shared connection: every later call failed
  ("cannot start a transaction within a transaction") and the WAL write lock stayed held.
- #22 (slice 3 C5): env tunables parsed outside config's one idiom crashed the import, every meter tick, or every
  stop_endpoint before its cancel.
- #7 (slice 3 C2): with the state dir on a network filesystem (or any write failure) the record of billed blocks
  wrote nothing and said nothing, so the next session said "nothing billed" while a block billed.
- psutil (the user's decision, 2026-12-03): process liveness, start time and the state dir's filesystem type.
"""
from __future__ import annotations

import os
import sqlite3
import stat
import subprocess
import sys
from pathlib import Path

import psutil
import pytest

import hpc_bridge
from hpc_bridge import connect, ledger, meter, server
from hpc_bridge.facility import remote
from hpc_bridge.facility.remote import MachineProfile, RemoteEndpointCLI, SlurmFacility, SshTarget
from hpc_bridge.ledger import Ledger, Owner
from hpc_bridge.server import _ensure_endpoint_up
from hpc_bridge.state import EndpointRecord, FacilityStore, LoginNodeStore
from tests.support.runners import _FakeRunner, _Res
from tests.test_remote_facility import _BootstrapCLI, _FakeRemoteCLI, _kinds, _no_endpoints
from tests.test_remote_facility import _profile as _remote_profile
from tests.test_restart_block_record import _mep_server

SRC = str(Path(hpc_bridge.__file__).resolve().parents[1])   # the code under test, for a child process


def _child_env(**extra: str) -> dict[str, str]:
    return {**os.environ, "PYTHONPATH": SRC + os.pathsep + os.environ.get("PYTHONPATH", ""), **extra}


def _rec(endpoint_id: str, alias: str, **kw) -> EndpointRecord:
    return EndpointRecord(endpoint_id=endpoint_id, login_host=kw.pop("login_host", "h"), alias=alias, user=None,
                          key_path=None, name=kw.pop("name", "ep"), provisioned_at="2026-12-03T00:00:00+00:00", **kw)


# --- #11: the JSON stores --------------------------------------------------------------------------------------------

_WRITER = """
import sys
from hpc_bridge.state import EndpointRecord, LoginNodeStore
store = LoginNodeStore(sys.argv[1])
for i in range(int(sys.argv[3])):
    store.put(EndpointRecord(f"{sys.argv[2]}-{i}", "h", f"{sys.argv[2]}{i}", None, None, "ep", "t"))
"""


def test_two_processes_writing_the_endpoint_store_lose_no_record(tmp_path):
    """Probe P2a: 150 distinct puts from each of 2 processes at once — the store holds all 300."""
    path = tmp_path / "endpoints.json"
    procs = [subprocess.Popen([sys.executable, "-c", _WRITER, str(path), tag, "150"], env=_child_env())
             for tag in ("a", "b")]
    assert [p.wait(timeout=120) for p in procs] == [0, 0]
    assert len(LoginNodeStore(path).all()) == 300


def test_a_torn_facility_store_fails_the_write_and_is_left_as_it_is(tmp_path):
    """Probe P2b: a crash mid-write (or a reader catching half a file) left a torn file; the next put read it as empty
    and wrote only its own record. Now the put fails, naming the file, and the file is left for the user to recover."""
    path = tmp_path / "facilities.json"
    fs = FacilityStore(path)
    fs.put("anvil.example", {"ssh_host": "anvil.example"})
    fs.put("delta.example", {"ssh_host": "delta.example"})
    torn = path.read_text()[: len(path.read_text()) // 2]
    path.write_text(torn)
    with pytest.raises(OSError, match=r"facilities\.json"):
        fs.put("expanse.example", {"ssh_host": "expanse.example"})
    assert path.read_text() == torn


def test_a_corrupt_endpoint_store_is_never_reset_by_a_write(tmp_path):
    """Slice 1 P5: records `a` and `b` (seeded_credentials) were lost to one put on a corrupt file. A removal leaves
    such a file alone (review round 2: no read sees its records anyway, and a teardown must not fail on it)."""
    store = LoginNodeStore(tmp_path / "endpoints.json")
    store.put(_rec("e0", "c", name="a", seeded_credentials=True))
    store.put(_rec("e1", "c", name="b", seeded_credentials=True))
    corrupt = store.path.read_text()[:-5]
    store.path.write_text(corrupt)
    with pytest.raises(OSError, match=r"endpoints\.json"):
        store.put(_rec("e9", "c", name="z"))
    store.remove(alias="c", name="a")
    assert store.path.read_text() == corrupt


def test_write_private_is_atomic_and_owner_only(tmp_path, monkeypatch):
    """The one atomic 0600 write: a fresh file is never readable by others (whatever the umask), a write that fails
    part-way leaves the old file whole, and no temp file is left behind either way."""
    from hpc_bridge.state import write_private

    old = os.umask(0o022)
    try:
        path = tmp_path / "d" / "x.json"
        path.parent.mkdir()
        write_private(path, "old")
        assert path.read_text() == "old" and stat.S_IMODE(path.stat().st_mode) == 0o600

        def broken(_fd):
            raise OSError(28, "No space left on device")

        monkeypatch.setattr(os, "fsync", broken)
        with pytest.raises(OSError, match="No space"):
            write_private(path, "new" * 1000)
        assert path.read_text() == "old"
        assert sorted(p.name for p in path.parent.iterdir()) == ["x.json"]
    finally:
        os.umask(old)


def test_the_stores_and_the_state_dir_they_create_are_owner_only(tmp_path):
    """Slice 3 P3: LoginNodeStore created the state dir 0755 (the ledger makes its own 0700)."""
    old = os.umask(0o022)
    try:
        base = tmp_path / "fresh"
        LoginNodeStore(base / "endpoints.json").put(_rec("e", "h"))
        FacilityStore(base / "facilities.json").put("h", {"ssh_host": "h"})
        assert stat.S_IMODE(base.stat().st_mode) == 0o700
        for name in ("endpoints.json", "facilities.json"):
            assert stat.S_IMODE((base / name).stat().st_mode) == 0o600
    finally:
        os.umask(old)


# --- #12: a dead pin is dropped, the record kept ---------------------------------------------------------------------

NAME = "hpc-bridge-x"


def test_dropping_a_dead_pin_keeps_who_placed_the_token_store_and_the_login_node(monkeypatch, tmp_path):
    """Slice 1 P2: the record came back None, so teardown never wiped the token store hpc-bridge placed, and the #265
    node check was off. Now only the pin (`login_host`) goes."""
    store = LoginNodeStore(tmp_path / "endpoints.json")
    store.put(_rec("eid-1", "cluster", name=NAME, login_host="10.0.0.9", seeded_credentials=True,
                   login_node="login36"))
    cli = RemoteEndpointCLI(SshTarget("cluster", "u"), "true")
    cli.rebind("10.0.0.9", remote.SshRoute(hostname="cluster.site.edu"))
    fac = SlurmFacility(MachineProfile(name="m", endpoint_name=NAME, env_setup="true", interface="eth0",
                                       partition="debug", account="", worker_init="true"),
                        cli, store=store, alias="cluster")
    monkeypatch.setattr(connect, "_alias_answers", lambda route: True)   # the facility's own host answers
    monkeypatch.setattr(connect, "_ssh_route", lambda alias: remote.SshRoute(hostname="cluster.site.edu"))
    assert connect._drop_dead_pin(fac) is True
    rec = store.get(alias="cluster", name=NAME)
    assert rec is not None, "the whole endpoint record was removed"
    assert rec.login_host is None and rec.seeded_credentials and rec.login_node == "login36"
    assert rec.endpoint_id == "eid-1"


# --- #21: a failed COMMIT ------------------------------------------------------------------------------------------


class _CommitFails:
    """The ledger's connection, whose next COMMIT raises (a full disk, an I/O error)."""

    def __init__(self, con: sqlite3.Connection) -> None:
        self.con, self.fail = con, True

    def execute(self, sql: str, *args):
        if sql == "commit" and self.fail:
            self.fail = False
            raise sqlite3.OperationalError("disk I/O error")
        return self.con.execute(sql, *args)

    def __getattr__(self, name: str):
        return getattr(self.con, name)


def test_a_failed_commit_rolls_back_and_the_ledger_goes_on(tmp_path):
    """Slice 3 E1: the open transaction wedged the process's ledger until restart and held the WAL write lock, so
    other processes' writes timed out."""
    led = Ledger.open(tmp_path / "s")
    real = led._con
    led._con = _CommitFails(real)
    with pytest.raises(sqlite3.OperationalError, match="disk I/O"):
        led.event(None, "probe", {"n": 1})
    assert not real.in_transaction, "the failed transaction was left open"
    led.event(None, "probe", {"n": 2})                       # the next transaction starts
    other = Ledger.open(tmp_path / "s")
    other._con.execute("pragma busy_timeout = 200")
    other.event(None, "probe", {"n": 3})                     # and another process's write is not locked out
    kinds = [r[0] for r in other._con.execute("select data from event where kind = 'probe' order by seq")]
    assert kinds == ['{"n": 2}', '{"n": 3}']


# --- #22: env tunables ---------------------------------------------------------------------------------------------


def test_invalid_tunables_never_crash_the_server_import():
    """Slice 3 C5(a): the import failed, so the user saw "no hpc-bridge tools"."""
    bad = {k: "thirty" for k in ("HPC_BRIDGE_LEASE_STALE_S", "HPC_BRIDGE_BATCH_MARGIN_S",
                                  "HPC_BRIDGE_BATCH_MIN_FREE_MB", "HPC_BRIDGE_SYNC_WAIT_S",
                                  "HPC_BRIDGE_METER_TIMEOUT_S")}
    res = subprocess.run([sys.executable, "-c", "import hpc_bridge.server"], env=_child_env(**bad),
                         capture_output=True, text=True, timeout=120)
    assert res.returncode == 0, res.stderr[-2000:]


@pytest.mark.parametrize("value", ["thirty", "nan"])
def test_an_invalid_sync_wait_never_breaks_the_meters_command(monkeypatch, value):
    """Slice 3 C5(b): config said "ignoring … using 120", but the meter read the variable again with no try, so every
    Jobs-mode meter tick raised. It reads config's value now."""
    monkeypatch.setenv("HPC_BRIDGE_SYNC_WAIT_S", value)
    monkeypatch.setenv("HPC_BRIDGE_METER_TIMEOUT_S", value)
    assert meter.timeout_s() == 15
    assert "sacct" in meter.slurm_cmd("2026-12-03T00:00:00")


# --- psutil: liveness, start time, filesystem type -------------------------------------------------------------------


def test_liveness_and_start_time_come_from_psutil():
    """A live pid is alive and has a start; a pid that has exited is gone and has none."""
    done = subprocess.Popen([sys.executable, "-c", "pass"])
    done.wait()
    assert ledger._pid_alive(os.getpid()) and not ledger._pid_alive(done.pid)
    start = ledger._read_start(os.getpid())
    assert start is not None and start.startswith(("linux:", "start:", "psutc:"))
    assert start == ledger._read_start(os.getpid()) == ledger.proc_start(os.getpid())
    assert ledger.proc_start(done.pid) is None


@pytest.fixture
def reads(monkeypatch):
    """What `proc_start` keeps, emptied for the test and put back after it; the clock it goes by, stopped; and the
    kernel's word for each pid (`table`), its readings listed (`pids`)."""
    from types import SimpleNamespace

    r = SimpleNamespace(table={}, pids=[], now=100.0)

    def read(pid: int) -> str | None:
        r.pids.append(pid)
        return r.table.get(pid)

    monkeypatch.setattr(ledger, "_own_start", None)
    monkeypatch.setattr(ledger, "_starts", {})
    monkeypatch.setattr(ledger, "_read_start", read)
    monkeypatch.setattr(ledger.time, "monotonic", lambda: r.now)
    return r


def test_this_processs_own_start_is_read_once_and_a_forked_child_reads_its_own(reads, monkeypatch):
    """On macOS each reading is a `ps`, on the event loop: a process's own start never changes."""
    me = os.getpid()
    reads.table.update({me: "start:1", me + 1: "start:2"})
    assert Owner.here().started == Owner.here().started == ledger.proc_start(me) == "start:1"
    reads.now += 100 * ledger.START_KEPT_S
    assert ledger.proc_start(me) == "start:1" and reads.pids == [me]
    monkeypatch.setattr(ledger.os, "getpid", lambda: me + 1)     # what a forked child finds: its parent's kept start
    assert Owner.here().started == "start:2" and reads.pids == [me, me + 1]


def test_an_own_start_that_could_not_be_read_is_read_again(reads):
    me = os.getpid()
    assert ledger.proc_start(me) is None
    reads.table[me] = "start:1"
    assert ledger.proc_start(me) == "start:1" and reads.pids == [me, me]


def test_a_live_holders_start_is_read_at_most_once_a_period(reads, tmp_path):
    """Every server looks at every live holder on each tick."""
    led = Ledger.open(tmp_path / "s")
    led.pid_alive = lambda pid: True
    reads.table[7] = "start:900"
    held = Owner("h", 7, "start:900")
    for _ in range(50):
        assert led.holder_alive(held)
    assert reads.pids == [7]
    reads.now += ledger.START_KEPT_S
    assert led.holder_alive(held) and led.holder_alive(held) and reads.pids == [7, 7]


def test_a_dead_pids_start_is_forgotten(reads, tmp_path):
    led = Ledger.open(tmp_path / "s")
    led.pid_alive = lambda pid: pid in reads.table
    reads.table[7] = "start:900"
    assert led.holder_alive(Owner("h", 7, "start:900"))
    del reads.table[7]
    assert not led.holder_alive(Owner("h", 7, "start:900"))
    reads.table[7] = "start:901"                                  # the pid handed on, within the period
    assert ledger.proc_start(7) == "start:901" and reads.pids == [7, 7]


def test_a_kept_start_never_makes_the_pids_new_holder_read_as_gone(reads, tmp_path):
    """The pid was handed on within the period, unseen, and its new process wrote its own start in the lease: against
    the start kept of the old one it read as another process, and its lease was taken over at once."""
    led = Ledger.open(tmp_path / "s")
    led.pid_alive = lambda pid: True
    reads.table[7] = "start:900"
    old, new = Owner("h", 7, "start:900"), Owner("h", 7, "start:901")
    assert led.holder_alive(old)
    reads.table[7] = "start:901"
    assert led.holder_alive(new) and reads.pids == [7, 7]
    assert led.holder_alive(new) and reads.pids == [7, 7]          # the second reading is the one kept now
    assert not led.holder_alive(old) and reads.pids == [7, 7, 7]    # gone, and only ever on a fresh reading


def test_the_seams_are_never_answered_from_what_was_kept(reads, tmp_path, monkeypatch):
    led = Ledger.open(tmp_path / "s")
    led.pid_alive = lambda pid: True
    reads.table[7] = "start:900"
    held = Owner("h", 7, "start:900")
    assert led.holder_alive(held)                                 # kept
    led.proc_start = lambda pid: "start:901"
    assert not led.holder_alive(held)
    monkeypatch.setattr("hpc_bridge.ledger.proc_start", lambda pid: "start:902")
    assert Owner.here().started == Ledger.open(tmp_path / "s").proc_start(7) == "start:902"


@pytest.mark.parametrize(("ns", "name"), [
    ("pid:[4026531836]", "login-1.example"),                      # the machine's own
    ("pid:[4026532345]", "login-1.example.pidns-4026532345"),     # a container's, on the host's network
    (None, "login-1.example"),                                    # no such thing here (macOS)
], ids=["machine", "container", "no-namespaces"])
def test_a_holder_is_recorded_with_its_pid_namespace_in_its_host_name(monkeypatch, tmp_path, ns, name):
    """Two processes can share the state dir and the host name and still each read the other's pid as dead: under one
    name the live holder's lease would be taken over at once."""
    (tmp_path / "proc" / "self" / "ns").mkdir(parents=True)
    if ns is not None:
        (tmp_path / "proc" / "self" / "ns" / "pid").symlink_to(ns)
    monkeypatch.setattr(ledger, "_PROC", tmp_path / "proc")
    monkeypatch.setattr(ledger.socket, "gethostname", lambda: "login-1.example")
    monkeypatch.setattr(ledger, "_own_start", (os.getpid(), "start:1"))
    assert Owner.here().host == Ledger.open(tmp_path / "s").host == name


def test_a_start_in_another_form_is_no_evidence(tmp_path):
    """A start in the reader's own form that differs is another process (the pid was handed on); a start an earlier
    build recorded in another form (`psutc:` ps time) is no evidence."""
    led = Ledger.open(tmp_path / "s")
    led.pid_alive = lambda pid: True
    led.proc_start = lambda pid: "start:1000"
    assert led.holder_alive(Owner("h", 7, "start:1000"))
    assert not led.holder_alive(Owner("h", 7, "start:900"))
    assert led.holder_alive(Owner("h", 7, "linux:12345"))
    assert led.holder_alive(Owner("h", 7, "psutc:Thu Dec  3 10:00:00 2026"))


def _fake_proc(root: Path, pid: int, ticks: int) -> Path:
    """A /proc with `pid`'s stat: its starttime (field 22) is `ticks` clock ticks after boot."""
    (root / str(pid)).mkdir(parents=True)
    (root / str(pid) / "stat").write_text(f"{pid} (python3 (x)) S " + "0 " * 18 + f"{ticks} 0 0\n")
    return root


def test_a_clock_step_never_makes_a_live_holder_read_as_gone(monkeypatch, tmp_path):
    """Review round 2 (blocker): on Linux psutil's create_time is /proc's starttime ticks plus the boot time, which it
    re-reads on every call, so a wall-clock step (NTP, a VM resynced after its host slept, `date -s`) moved it: 1.6 s
    made a live server read as gone, and another server took its lease. Linux's start is the ticks themselves."""
    monkeypatch.setattr(ledger, "_PROC", _fake_proc(tmp_path / "proc", os.getpid(), 4242), raising=False)
    led = Ledger.open(tmp_path / "s")
    led.proc_start = ledger._read_start                        # read at each look, as another server's first one is
    me = Owner("h", os.getpid(), ledger._read_start(os.getpid()))
    led.add_batch("batch-0000000000c1", command="echo {x}", rows=[{"x": 1}], task_walltime_s=60, capacity=1,
                  results_dir="/tmp/x", idempotent=False, endpoint_id="e", uec_hash="u", session_id="default",
                  owner=me, now=1_000.0)                       # its heartbeat is stale: its loop is in a long call
    real = psutil.Process.create_time
    for step in (1.6, 30.0, -3600.0):                          # what Linux psutil returns once btime moved by `step`
        monkeypatch.setattr(psutil.Process, "create_time", lambda self, s=step: real(self) + s)
        assert led.holder_alive(me), f"a {step} s clock step made a live holder read as gone"
        assert not led.take_lease("batch-0000000000c1", Owner("h", os.getpid() + 100_000, "linux:1")).ok
    assert led.holder_alive(Owner("h", os.getpid(), "linux:4242"))      # an earlier build's row: still comparable
    assert not led.holder_alive(Owner("h", os.getpid(), "linux:4000"))  # ...and a handed-on pid still reads as such


def test_the_state_dirs_filesystem_is_read_from_psutils_mount_table(monkeypatch, tmp_path):
    """The longest mount point that is a prefix of the path names its filesystem; no `mount` subprocess runs."""
    from types import SimpleNamespace

    parts = [SimpleNamespace(mountpoint="/", fstype="apfs"),
             SimpleNamespace(mountpoint="/home", fstype="nfs4"),
             SimpleNamespace(mountpoint="/home/u/local", fstype="ext4")]
    monkeypatch.setattr(ledger.psutil, "disk_partitions", lambda **_kw: parts)
    monkeypatch.setattr(ledger.os.path, "realpath", lambda p: p)

    def no_subprocess(*a, **kw):
        raise AssertionError("a subprocess ran")

    monkeypatch.setattr(subprocess, "run", no_subprocess)
    assert ledger.fs_type("/home/u/.hpc-bridge") == "nfs4"
    assert ledger.fs_type("/home/u/local/x") == "ext4"
    assert ledger.fs_type("/homeward") == "apfs"


# --- #7: the record of billed blocks, when it cannot be kept (on a facility endpoint; a node job is not submitted
# without a row of its own: tests/test_block_budget.py) ---------------------------------------------------------------


async def test_a_block_that_could_not_be_recorded_on_a_network_filesystem_is_said(monkeypatch):
    """Probe p_nfs: with the state dir on NFS the record wrote nothing and said nothing; connect said "Nothing is
    started or billed yet" to a session that could not know. Now connect and the confirming answer both say it."""
    app = _mep_server(monkeypatch, earlier_dead=False)
    app.ledger.close()
    app.ledger = None
    monkeypatch.setattr(ledger, "fs_type", lambda _p: "nfs4")      # what the mount table says for an NFS home
    res = await server._connect_facility(app, "globus1")
    assert "Nothing is started or billed yet" not in res.notice
    assert "cannot record billed blocks for later sessions" in res.notice and "nfs4" in res.notice
    out = await _ensure_endpoint_up(app, partition="compute", confirm_spend=True)
    assert "This block could not be recorded for later sessions" in (out.notice or "")
    assert "stop it (stop_endpoint) before you leave" in out.notice and "HPC_BRIDGE_STATE_DIR" in out.notice


async def test_a_block_whose_record_write_failed_is_said_once(monkeypatch):
    """Any other write failure printed one stderr line per process, which reaches neither the user nor the agent."""
    app = _mep_server(monkeypatch, earlier_dead=False)

    def full(*_a, **_kw):
        raise sqlite3.OperationalError("database or disk is full")

    monkeypatch.setattr(Ledger, "record_block", full)
    await server._connect_facility(app, "globus1")
    out = await _ensure_endpoint_up(app, partition="compute", confirm_spend=True)
    assert "This block could not be recorded for later sessions" in (out.notice or "")
    assert "database or disk is full" in out.notice
    again = await _ensure_endpoint_up(app)
    assert "could not be recorded" not in (again.notice or "")


async def test_a_block_whose_record_failed_is_said_on_the_login_expired_answer_too(monkeypatch):
    """Review round 2 (7): the confirming call can end on an early answer (the stored Globus login expired at its
    check): the note is said there, never left for a later confirmation that may not come."""
    from hpc_bridge.runner import CanaryResult

    dead = CanaryResult(ok=False, error="AuthAPIError: ('POST', 'https://auth.globus.org/v2/oauth2/token', None, 400)",
                        login_expired=True)
    app = _mep_server(monkeypatch, earlier_dead=False)
    app.runner_factory = lambda eid, user_endpoint_config=None, **_kw: _FakeRunner(eid, _Res(0, "", ""),
                                                                                   canary_result=dead)

    def full(*_a, **_kw):
        raise sqlite3.OperationalError("database or disk is full")

    monkeypatch.setattr(Ledger, "record_block", full)
    await server._connect_facility(app, "globus1")
    out = await _ensure_endpoint_up(app, partition="compute", confirm_spend=True)
    assert "log" in (out.notice or "").lower()                  # the login-expired answer
    assert "This block could not be recorded for later sessions" in out.notice


# --- review round 2: the stores before and after remote side effects -------------------------------------------------

ALIAS = "anvil.rcac.purdue.edu"


def test_an_empty_store_file_holds_no_records_and_takes_a_write(tmp_path):
    """P1: a zero-byte file (what the old in-place write left on a crash or a full disk) is an empty store."""
    p = tmp_path / "endpoints.json"
    p.write_text("")
    store = LoginNodeStore(p)
    assert store.get(alias="a", name="b") is None
    store.put(_rec("e", "a", name="b"))
    assert store.get(alias="a", name="b").endpoint_id == "e"


async def test_an_unreadable_store_stops_the_bring_up_before_it_acts(monkeypatch, tmp_path):
    """P2/P4: the record was read leniently, the token store seeded and the manager started over SSH, and only then did
    the write fail — so a retry recorded seeded_credentials=False (never wiped) or reused the endpoint with no record.
    Now a bad file stops the bring-up before anything runs on the login node, naming the file."""
    from hpc_bridge.profile import Profile
    from hpc_bridge.state import StoreUnreadable

    path = tmp_path / "endpoints.json"
    path.write_text('{"x::y": {"endpoint_id": "e"')          # torn
    cli = _BootstrapCLI(status=None, remote_db_present=False)
    fac = SlurmFacility(_remote_profile(), cli=cli, store=LoginNodeStore(path), alias=ALIAS,
                        client_factory=_no_endpoints)
    made = tmp_path / "trimmed.db"
    made.write_bytes(b"db")
    monkeypatch.setattr(remote, "build_minimal_storage_db", lambda **kw: made)
    with pytest.raises(StoreUnreadable, match=r"endpoints\.json"):
        await fac.bootstrap(Profile(mode="interactive"))
    assert cli.seeded is None and _kinds(cli) == [], _kinds(cli)
    cli.target = SshTarget("login03.anvil.rcac.purdue.edu", "x-u", "/tmp/k")   # pinned: the repair restarts there
    cli.venv = None
    with pytest.raises(StoreUnreadable, match=r"endpoints\.json"):      # a restart is recorded: the same rule
        await fac.repair_endpoint_env(Profile(mode="interactive"), "fake-eid")
    assert _kinds(cli) == [], _kinds(cli)                               # stopped nothing
    assert path.read_text() == '{"x::y": {"endpoint_id": "e"'


async def test_a_repair_that_records_nothing_is_not_refused_over_an_unreadable_store(tmp_path):
    """Review round 3 (4): with no pin the repair rebuilds the venv and writes no record, yet the store check refused
    it — each refusal using up one of warmth's repair tries. The check guards only a restart, which is recorded."""
    from hpc_bridge.profile import Profile

    path = tmp_path / "endpoints.json"
    path.write_text('{"x::y": {"endpoint_id": "e"')          # torn
    cli = _BootstrapCLI(status="running", remote_db_present=True)       # its target is the alias: no pin
    cli.venv = "/home/x-u/hpc-bridge/venv"
    fac = SlurmFacility(_remote_profile(), cli=cli, store=LoginNodeStore(path), alias=ALIAS,
                        client_factory=_no_endpoints)
    what, eid = await fac.repair_endpoint_env(Profile(mode="interactive"), "eid-1")
    assert "not restarted (no pin" in what and eid == "eid-1"


async def test_a_teardown_that_did_its_work_never_fails_over_the_local_record(tmp_path):
    """P3: the remote teardown finished (stop, cancel, delete, wipe), then the record's removal raised, so the tool
    said the teardown failed and the SSH master stayed open. Now the record's trouble is said as that one thing.
    Review round 3 (2): over a record that cannot be read, whether hpc-bridge placed the token store there is not
    known — it is not wiped (it may be the user's own), and the report says why, instead of "none of ours"."""
    path = tmp_path / "endpoints.json"
    store = LoginNodeStore(path)
    store.put(_rec("eid-1", ALIAS, name="hpc-bridge", login_host="login03", seeded_credentials=True))
    path.write_text(path.read_text()[:-3])                    # torn later (an old build, a hand edit)
    cli = _FakeRemoteCLI(status="running")
    fac = SlurmFacility(_remote_profile(), cli=cli, store=store, alias=ALIAS, client_factory=_no_endpoints)
    report = await fac.teardown("eid-1", wipe_credentials=True)
    # the shared SSH connection is never closed (2026-12-11: hpc-bridge borrows it)
    assert report["deleted"] and "close" not in _kinds(cli) and "wipe" not in _kinds(cli)
    assert report.get("credentials_unknown") is True
    assert "endpoints.json" in report.get("record_error", "") and "could not be read" in report["record_error"]

    from hpc_bridge import server
    from tests.fakes import FakeFacility
    from tests.test_plugin_review_fixes import _ssh_app

    class _Reports(FakeFacility):
        async def teardown(self, eid, *, wipe_credentials=False):
            return report

    res = await server._finish_teardown(_ssh_app(_Reports()), "eid-1")
    assert res.status == "down" and "no token store of ours was removed" not in res.notice
    assert "is not known" in res.notice and "may be the user's own" in res.notice and "could not be read" in res.notice

    store2 = LoginNodeStore(tmp_path / "e2.json")
    store2.put(_rec("eid-1", ALIAS, name="hpc-bridge", login_host="login03"))

    def held(**_kw):
        raise OSError("e2.json's lock is held by another process")

    store2.remove = held
    cli2 = _FakeRemoteCLI(status="running")
    fac2 = SlurmFacility(_remote_profile(), cli=cli2, store=store2, alias=ALIAS, client_factory=_no_endpoints)
    report2 = await fac2.teardown("eid-1")
    assert report2["deleted"] and "close" not in _kinds(cli2)
    assert "lock is held" in report2["record_error"]


async def test_an_empty_store_file_still_records_the_pin_at_bring_up(tmp_path):
    """P4: with an empty file the bring-up started the manager and then failed, and the retry reused it over the web
    with no record. An empty file is an empty store: the pin and the node are recorded."""
    from hpc_bridge.profile import Profile

    path = tmp_path / "endpoints.json"
    path.write_text("")
    store = LoginNodeStore(path)
    cli = _BootstrapCLI(status=None, remote_db_present=True)
    fac = SlurmFacility(_remote_profile(), cli=cli, store=store, alias=ALIAS, client_factory=_no_endpoints)
    await fac.bootstrap(Profile(mode="interactive"))
    rec = store.get(alias=ALIAS, name="hpc-bridge")
    assert rec is not None and rec.login_host == "login03.anvil.rcac.purdue.edu"


@pytest.mark.skipif(sys.platform == "win32", reason="flock")
@pytest.mark.parametrize("code", ["ENOLCK", "EOPNOTSUPP"])
def test_a_filesystem_with_no_locks_still_takes_the_stores_writes(monkeypatch, capsys, tmp_path, code):
    """Review round 2 (3): a state dir whose filesystem has no lock service failed every write with a bare errno;
    those writes had worked, unlocked, before. They are written unlocked (still atomic), said once on stderr."""
    import errno
    import fcntl

    def no_locks(fd, op):
        raise OSError(getattr(errno, code), os.strerror(getattr(errno, code)))

    monkeypatch.setattr(fcntl, "flock", no_locks)
    LoginNodeStore(tmp_path / "endpoints.json").put(_rec("e", "h"))
    FacilityStore(tmp_path / "facilities.json").put("h", {"ssh_host": "h"})
    assert LoginNodeStore(tmp_path / "endpoints.json").get(alias="h", name="ep") is not None
    assert FacilityStore(tmp_path / "facilities.json").get("h") == {"ssh_host": "h"}
    err = capsys.readouterr().err
    assert err.count("no file locks") == 1 and str(tmp_path) in err and "lose an update" in err


# --- review round 2: one read-modify-write under the lock --------------------------------------------------------------


def test_dropping_a_pin_never_writes_back_an_older_record(monkeypatch, tmp_path):
    """Review round 2 (5): drop_pin read the record outside the lock and wrote the whole old record back, so a newer
    record another server put meanwhile (a fresh bootstrap's endpoint id, pin and node) was overwritten."""
    from hpc_bridge import state

    path = tmp_path / "endpoints.json"
    a, b = LoginNodeStore(path), LoginNodeStore(path)
    a.put(_rec("old-eid", "cluster", name="hpc-bridge-cluster", login_host="login01", seeded_credentials=True,
               login_node="login01"))
    real, landed = state._locked, []

    def b_lands_first(p, **kw):        # B's put lands between A's decision and A's write
        if not landed:
            landed.append(True)
            b.put(_rec("new-eid", "cluster", name="hpc-bridge-cluster", login_host="login02",
                       seeded_credentials=True, login_node="login02"))
        return real(p, **kw)

    monkeypatch.setattr(state, "_locked", b_lands_first)
    a.drop_pin(alias="cluster", name="hpc-bridge-cluster")
    rec = LoginNodeStore(path).get(alias="cluster", name="hpc-bridge-cluster")
    assert rec.endpoint_id == "new-eid" and rec.login_node == "login02", rec


# --- review round 2: the ledger's transaction, Windows' replace --------------------------------------------------------


def test_a_full_database_says_it_is_full(tmp_path):
    """Review round 2 (4): on SQLITE_FULL SQLite has already rolled back, so the unconditional ROLLBACK raised "cannot
    rollback - no transaction is active" and hid the cause; the record of billed blocks then said that."""
    led = Ledger.open(tmp_path / "s")
    pages = led._con.execute("pragma page_count").fetchone()[0]
    led._con.execute(f"pragma max_page_count = {pages}")
    with pytest.raises(sqlite3.OperationalError, match="full"):
        led.record_block("e" * 36, "r" * 50_000, facility="f", entry="x" * 50_000, mep=False, scheduler="slurm",
                         uec_hash="u", partition="p", account="a", walltime_s=60.0, session="s", owner_host="h",
                         owner_pid=1, owner_start="start:1")
    assert not led._con.in_transaction
    led._con.execute(f"pragma max_page_count = {pages + 1000}")
    led.event(None, "probe", {})                              # the connection goes on


def test_a_replace_refused_for_a_moment_is_tried_again(monkeypatch, tmp_path):
    """Review round 2 (6): on Windows os.replace raises PermissionError while another process has the target open."""
    from hpc_bridge.state import write_private

    path = tmp_path / "x.json"
    real, refused = os.replace, []

    def busy(src, dst):
        if len(refused) < 2:
            refused.append(dst)
            raise PermissionError(13, "The process cannot access the file because it is being used by another process")
        real(src, dst)

    monkeypatch.setattr(os, "replace", busy)
    write_private(path, "new")
    assert path.read_text() == "new" and len(refused) == 2
    monkeypatch.setattr(os, "replace", lambda s, d: (_ for _ in ()).throw(PermissionError(13, "denied")))
    with pytest.raises(PermissionError):
        write_private(path, "newer")
    assert path.read_text() == "new" and sorted(p.name for p in tmp_path.iterdir()) == ["x.json"]


# --- review round 3 ----------------------------------------------------------------------------------------------------


@pytest.mark.skipif(sys.platform == "win32", reason="ps")
def test_off_linux_a_start_does_not_move_with_psutils_create_time(monkeypatch, tmp_path):
    """Review round 3 (blocker): off Linux the start came from psutil's create_time, which on macOS shifts with
    kern.boottime — moved by any wall-clock step, truncated to whole seconds — so a live holder read as gone. Off Linux
    (no /proc) the start is the kernel's own, read by `ps -o lstart=` in C/UTC (`psutc:`), which nothing moves."""
    monkeypatch.setattr(ledger, "_PROC", tmp_path / "no-proc")          # the branch a Mac takes, on any POSIX host
    holder = subprocess.Popen(["sleep", "60"])                          # the live server that holds the lease
    try:
        rec = Owner("mac", holder.pid, ledger._read_start(holder.pid))
        assert rec.started is not None and rec.started.startswith("psutc:"), rec.started
        led = Ledger.open(tmp_path / "s")
        led.proc_start = ledger._read_start                             # read at each look, never kept
        led.add_batch("batch-0000000000p1", command="echo {x}", rows=[{"x": 1}], task_walltime_s=60, capacity=1,
                      results_dir="/tmp/x", idempotent=False, endpoint_id="e", uec_hash="u", session_id="default",
                      owner=rec, now=1_000.0)                           # its heartbeat is stale
        real = psutil.Process.create_time
        for step in (0.6, 1.6, -30.0):
            monkeypatch.setattr(psutil.Process, "create_time", lambda self, s=step: real(self) + s)
            assert led.holder_alive(rec), f"a {step} s step made a live holder read as gone"
            assert not led.take_lease("batch-0000000000p1", Owner("mac", 999_999, "psutc:x")).ok
    finally:
        holder.kill()
        holder.wait()


@pytest.mark.skipif(sys.platform != "darwin", reason="psutil's macOS boot-time adjustment")
def test_on_macos_a_moved_boot_time_never_makes_a_live_session_read_as_earlier(monkeypatch, tmp_path):
    """Review round 3 probe P1b, on the real macOS path: psutil's create_time adds how far kern.boottime moved since it
    was imported; a session still running read as an earlier, gone one (named, reused, released here)."""
    from types import SimpleNamespace

    from psutil import _psosx

    from hpc_bridge import earlier

    other = subprocess.Popen(["sleep", "60"])                           # session A's live server
    try:
        app = SimpleNamespace(clients=[SimpleNamespace(session_token="session-B")], left_tokens=set(),
                              ledger=Ledger.open(tmp_path / "s"))
        app.ledger.proc_start = ledger._read_start                      # read at each look, never kept
        me = earlier._me()
        r = {"session": "session-A", "owner_machine": earlier._machine_id(), "owner_host": me.host,
             "owner_ns": earlier._me_ns(), "owner_pid": other.pid, "owner_start": ledger._read_start(other.pid)}
        assert earlier._whose(app, r) == "live"
        real_boot = _psosx.boot_time()
        for shift in (1.0, 1.6, -1.0):
            monkeypatch.setattr(_psosx, "boot_time", lambda s=shift: real_boot + s)
            assert earlier._whose(app, r) == "live", f"a {shift} s boot-time shift made a live session 'earlier'"
    finally:
        other.kill()
        other.wait()


def test_a_comm_cut_mid_character_still_reads_the_linux_start(monkeypatch, tmp_path):
    """Review round 3 (5): the kernel keeps 15 BYTES of a process's name, so one can end in half a UTF-8 character;
    read as text, /proc/<pid>/stat raised and the start fell through to another form — no evidence of a handed-on pid."""
    pid = os.getpid()
    (tmp_path / "proc" / str(pid)).mkdir(parents=True)
    (tmp_path / "proc" / str(pid) / "stat").write_bytes(
        f"{pid} (".encode() + ("abcdefghijklmn" + "é").encode()[:15] + b") S " + b"0 " * 18 + b"9999 0 0\n")
    monkeypatch.setattr(ledger, "_PROC", tmp_path / "proc")
    assert ledger._read_start(pid) == "linux:9999"
    led = Ledger.open(tmp_path / "s")
    led.proc_start = ledger._read_start                                 # (this process's own start is kept)
    assert not led.holder_alive(Owner("h", pid, "linux:4242"))          # the pid was handed on


@pytest.mark.skipif(sys.platform == "win32" or os.geteuid() == 0, reason="POSIX permissions, not root")
async def test_a_store_that_cannot_be_written_stops_the_bring_up_before_it_acts(monkeypatch, tmp_path):
    """Review round 3 (3): the check read the file only, so a lock file that cannot be opened (left by a sudo run), a
    read-only state dir or a full disk passed it, and the write failed after the token store was seeded. The check is
    a real write now: the lock taken, the file written back."""
    from hpc_bridge.profile import Profile

    made = tmp_path / "trimmed.db"
    made.write_bytes(b"db")
    monkeypatch.setattr(remote, "build_minimal_storage_db", lambda **kw: made)
    locked_out = tmp_path / "a"
    locked_out.mkdir()
    (locked_out / "endpoints.json").write_text("{}")
    (locked_out / "endpoints.json.lock").write_text("")
    (locked_out / "endpoints.json.lock").chmod(0o000)
    read_only = tmp_path / "b"
    read_only.mkdir()
    LoginNodeStore(read_only / "endpoints.json").put(_rec("old-eid", ALIAS, name="hpc-bridge"))
    read_only.chmod(0o500)
    try:
        for d in (locked_out, read_only):
            cli = _BootstrapCLI(status=None, remote_db_present=False)
            fac = SlurmFacility(_remote_profile(), cli=cli, store=LoginNodeStore(d / "endpoints.json"), alias=ALIAS,
                                client_factory=_no_endpoints)
            with pytest.raises(PermissionError):
                await fac.bootstrap(Profile(mode="interactive"))
            assert cli.seeded is None and _kinds(cli) == [], (d.name, _kinds(cli))
    finally:
        read_only.chmod(0o700)
        (locked_out / "endpoints.json.lock").chmod(0o600)
