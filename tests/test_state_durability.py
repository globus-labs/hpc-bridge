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

import pytest

import hpc_bridge
from hpc_bridge import config, connect, ledger, meter
from hpc_bridge.facility import remote
from hpc_bridge.facility.remote import MachineProfile, RemoteEndpointCLI, SlurmFacility, SshTarget
from hpc_bridge.ledger import Ledger, Owner
from hpc_bridge.server import _ensure_endpoint_up
from hpc_bridge.state import EndpointRecord, FacilityStore, LoginNodeStore
from tests.test_restart_block_record import _connect, _server, _Slurm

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
    """Slice 1 P5: records `a` and `b` (seeded_credentials) were lost to one put on a corrupt file. A removal is a
    write too."""
    store = LoginNodeStore(tmp_path / "endpoints.json")
    store.put(_rec("e0", "c", name="a", seeded_credentials=True))
    store.put(_rec("e1", "c", name="b", seeded_credentials=True))
    corrupt = store.path.read_text()[:-5]
    store.path.write_text(corrupt)
    with pytest.raises(OSError, match=r"endpoints\.json"):
        store.put(_rec("e9", "c", name="z"))
    with pytest.raises(OSError, match=r"endpoints\.json"):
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
                                  "HPC_BRIDGE_METER_TIMEOUT_S", "HPC_BRIDGE_RELEASE_ATTEMPTS",
                                  "HPC_BRIDGE_RELEASE_BACKOFF_S")}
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


def test_an_invalid_release_retry_budget_falls_back_and_says_so(monkeypatch, capsys):
    """Slice 3 C5(c): every stop_endpoint raised ValueError before its cancel."""
    monkeypatch.setenv("HPC_BRIDGE_RELEASE_ATTEMPTS", "three")
    monkeypatch.setenv("HPC_BRIDGE_RELEASE_BACKOFF_S", "6s")
    assert config.release_attempts() == 3
    assert config.release_backoff_s() == 6.0
    err = capsys.readouterr().err
    assert "HPC_BRIDGE_RELEASE_ATTEMPTS" in err and "HPC_BRIDGE_RELEASE_BACKOFF_S" in err


# --- psutil: liveness, start time, filesystem type -------------------------------------------------------------------


def test_liveness_and_start_time_come_from_psutil():
    """A live pid is alive and has a start; a pid that has exited is gone and has none."""
    done = subprocess.Popen([sys.executable, "-c", "pass"])
    done.wait()
    assert ledger._pid_alive(os.getpid()) and not ledger._pid_alive(done.pid)
    start = ledger.proc_start(os.getpid())
    assert start is not None and start.startswith("start:")
    assert ledger.proc_start(done.pid) is None


def test_a_start_read_a_second_apart_is_the_same_process_and_another_form_is_no_evidence(tmp_path):
    """create_time is compared rounded, within a second (Linux's is the boot time plus the start, and the boot time
    moves with the clock's adjustments); a start an earlier build recorded (`linux:` ticks, `psutc:` ps time) is no
    evidence the pid was handed on."""
    led = Ledger.open(tmp_path / "s")
    led.pid_alive = lambda pid: True
    led.proc_start = lambda pid: "start:1000"
    assert led.holder_alive(Owner("h", 7, "start:1001"))
    assert not led.holder_alive(Owner("h", 7, "start:900"))
    assert led.holder_alive(Owner("h", 7, "linux:12345"))
    assert led.holder_alive(Owner("h", 7, "psutc:Thu Dec  3 10:00:00 2026"))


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


# --- #7: the record of billed blocks, when it cannot be kept ---------------------------------------------------------


async def test_a_block_that_could_not_be_recorded_on_a_network_filesystem_is_said(monkeypatch):
    """Probe p_nfs: with the state dir on NFS the record wrote nothing and said nothing; connect said "Nothing is
    started or billed yet" to a session that could not know. Now connect and the confirming answer both say it."""
    app = _server(monkeypatch, _Slurm(), earlier_dead=False)
    app.ledger.close()
    app.ledger = None
    monkeypatch.setattr(ledger, "fs_type", lambda _p: "nfs4")      # what the mount table says for an NFS home
    res, _ = await _connect(app)
    assert "Nothing is started or billed yet" not in res.notice
    assert "cannot record billed blocks for later sessions" in res.notice and "nfs4" in res.notice
    out = await _ensure_endpoint_up(app, confirm_spend=True)
    assert "This block could not be recorded for later sessions" in (out.notice or "")
    assert "stop it (stop_endpoint) before you leave" in out.notice and "HPC_BRIDGE_STATE_DIR" in out.notice


async def test_a_block_whose_record_write_failed_is_said_once(monkeypatch):
    """Any other write failure printed one stderr line per process, which reaches neither the user nor the agent."""
    app = _server(monkeypatch, _Slurm(), earlier_dead=False)

    def full(*_a, **_kw):
        raise sqlite3.OperationalError("database or disk is full")

    monkeypatch.setattr(Ledger, "record_block", full)
    await _connect(app)
    out = await _ensure_endpoint_up(app, confirm_spend=True)
    assert "This block could not be recorded for later sessions" in (out.notice or "")
    assert "database or disk is full" in out.notice
    again = await _ensure_endpoint_up(app)
    assert "could not be recorded" not in (again.notice or "")
