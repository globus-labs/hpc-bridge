"""`transfer_file`: one small file to or from a facility over its endpoint (hpc_bridge.transfer).

The function that reads or writes the file on the facility really runs, as Globus Compute runs it: `_Site` gives another
Python process its source (`runner.function_source`) and arguments, with a home directory of its own and, on a block, a
scheduler job's id. So a name the source does not carry fails here too.

What is kept, each with its test:
- the bytes that arrive are the bytes that were sent, whatever they are, and no answer holds any of them;
- a file is put in its place whole or not at all, and one that is there stays without `overwrite`;
- nothing over 1 MiB is read, sent or unpacked;
- no link, directory or pipe is read or written, and nothing in a directory that holds credentials;
- no call starts a billed block: a facility's own endpoint gets a transfer only while its block is known to be up;
- a swarm's worker moves nothing.
"""
from __future__ import annotations

import asyncio
import base64
import gzip
import hashlib
import os
import pickle
import random
import stat
import subprocess
import sys
import threading
import time
import tracemalloc
from pathlib import Path
from types import SimpleNamespace
from typing import ClassVar

import pytest

from hpc_bridge import server, stopping, swarm, transfer, warmth
from hpc_bridge.agents import IMPLICIT, Agent
from hpc_bridge.ledger import LedgerError
from hpc_bridge.models import TransferResult
from hpc_bridge.runner import CanaryResult, function_source
from hpc_bridge.transfer import MAX_BYTES
from tests.support.facility_world import _mep_app
from tests.support.runners import _DoneFuture, _FakeRunner, _PendingFuture, _Res
from tests.support.sessions import _ssh_app, _unbound_app

JOB = "41"
RUNS = """
import pickle, sys
source, name, args = pickle.load(sys.stdin.buffer)
task = {"__name__": "task"}
exec(source, task)
sys.stdout.buffer.write(pickle.dumps(task[name](*args)))
"""


class _Site(_FakeRunner):
    """A runner whose function tasks run on a "facility": a Python process with the home directory `home`, in the
    scheduler job `runs_in` (None: a login node). `sent`: each task's function and arguments, `on_the_way` and
    `on_the_way_back` change them; `holds`: tasks stay out, unanswered; `env`: more of its environment."""

    env: ClassVar[dict[str, str]] = {}

    def __init__(self, eid, home: Path, job: str | None = None, *, up: bool = True) -> None:
        answer = CanaryResult(ok=True, worker_host="n1", worker_python="3.11.7", worker_dill="0.3.9", worker_job=job)
        super().__init__(eid, _Res(0, "ok\n", ""), canary_result=answer if up else CanaryResult(ok=False, error="timeout"))
        self.home, self.runs_in = home, job
        self.sent: list[tuple] = []
        self.out: list[_PendingFuture] = []
        self.holds = False
        self.on_the_way = self.on_the_way_back = lambda x: x

    def prepare_function(self, fn):
        return "fid"

    def submit_function(self, fn, *args):
        self.sent.append((fn.__name__, args))
        if self.holds:
            self.out.append(_PendingFuture())
            return self.out[-1]
        return _DoneFuture(self.on_the_way_back(self.run_there(fn, *self.on_the_way(args))))

    def run_there(self, fn, *args):
        env = {"HOME": str(self.home), "PATH": os.environ["PATH"], **self.env} | ({"SLURM_JOB_ID": self.runs_in} if self.runs_in else {})
        p = subprocess.run([sys.executable, "-I", "-c", RUNS], input=pickle.dumps((function_source(fn), fn.__name__, args)),
                           capture_output=True, env=env, cwd=self.home, timeout=60)
        assert p.returncode == 0, p.stderr.decode()
        return pickle.loads(p.stdout)


async def _world(kind: str, tmp_path, monkeypatch) -> SimpleNamespace:
    """A session on a route of the user's own ("personal") or on a facility's endpoint with its block up ("facility");
    `here` and `there`: the home directories of this computer and of the facility."""
    here, there = tmp_path / "here", tmp_path / "there"
    here.mkdir()
    there.mkdir()
    monkeypatch.setenv("HOME", str(here))
    w = SimpleNamespace(here=here, there=there, built=[], kind=kind)

    def factory(eid, user_endpoint_config=None, **_kw):
        w.site = _Site(eid, there, None if kind == "personal" else JOB)
        w.built.append(w.site)
        return w.site

    if kind == "personal":
        w.app = _ssh_app()
        w.app.runner_factory = factory
    else:
        w.app = await _mep_app(tmp_path, monkeypatch)
        w.app.runner_factory = factory
        st = await server._ensure_endpoint_up(w.app, shape="compute", account="hpcb", partition="debug", confirm_spend=True)
        assert st.status == "up", st
    return w


@pytest.fixture(params=["personal", "facility"])
async def w(request, tmp_path, monkeypatch):
    return await _world(request.param, tmp_path, monkeypatch)


@pytest.fixture
async def mep(tmp_path, monkeypatch):
    return await _world("facility", tmp_path, monkeypatch)


async def _move(w, direction, here, there, *, agent=IMPLICIT, **kw) -> TransferResult:
    return await transfer.transfer_file(w.app, agent, direction, str(here), str(there), **kw)


def _left(*homes: Path) -> list[str]:
    """What a transfer left beside the files."""
    return [str(p) for h in homes for p in h.rglob("*") if ".hpcb-" in p.name]


def _random(n: int) -> bytes:
    return random.Random(n).randbytes(n)


# ---- there and back --------------------------------------------------------------------------------------------------

@pytest.mark.parametrize("body", [b"", b"#!/bin/bash\necho a-script-of-mine\n", bytes(range(256)) * 40, _random(MAX_BYTES)],
                         ids=["empty", "text", "binary", "exactly 1 MiB"])
async def test_a_file_goes_there_and_comes_back_as_it_was(w, body):
    (w.here / "in.dat").write_bytes(body)
    put = await _move(w, "put", w.here / "in.dat", w.there / "kept.dat")
    got = await _move(w, "get", w.here / "out.dat", w.there / "kept.dat")
    sha, shape = hashlib.sha256(body).hexdigest(), "login" if w.kind == "personal" else "compute"
    for out in (put, got):
        assert (out.phase, out.reason, out.notice) == ("complete", None, None), out
        assert (out.size_bytes, out.sha256, out.shape) == (len(body), sha, shape), out
        assert out.remote_path == os.path.realpath(w.there / "kept.dat"), out
    assert (w.there / "kept.dat").read_bytes() == (w.here / "out.dat").read_bytes() == body
    assert not _left(w.here, w.there) and len(w.built) == 1 and w.site.commands == []   # one runner, no shell
    said = put.model_dump_json() + got.model_dump_json()
    assert "a-script-of-mine" not in said and transfer.pack(body)[:40] not in said
    rt = w.app.shapes[shape]
    assert (rt.inflight, rt.block.waiting) == (0, 0) and not w.app.sessions_waiting


async def test_a_script_can_still_be_run_and_a_replaced_file_keeps_its_mode(w):
    script, there = w.here / "job.sh", w.there / "job.sh"
    script.write_text("true\n")
    script.chmod(0o755)
    assert (await _move(w, "put", script, there)).phase == "complete"
    assert stat.S_IMODE(there.stat().st_mode) & 0o700 == 0o700
    for mode in (0o600, 0o444):
        there.chmod(mode)
        assert (await _move(w, "put", script, there, overwrite=True)).phase == "complete"
        assert stat.S_IMODE(there.stat().st_mode) == mode


async def test_a_remote_path_is_from_the_home_directory_and_no_variable_is_expanded(w):
    (w.there / "runs").mkdir()
    (w.here / "a").write_text("a")
    for there in ("runs/a", "~/runs/b"):
        out = await _move(w, "put", "~/a", there)
        assert out.phase == "complete" and out.remote_path.startswith(os.path.realpath(w.there)), out
    out = await _move(w, "put", w.here / "a", "$SCRATCH/a")
    assert (out.phase, out.reason) == ("refused", "no_directory") and "expands no variable" in out.notice, out
    assert sorted(p.name for p in w.there.rglob("*")) == ["a", "b", "runs"]


async def test_two_transfers_at_once_go_one_after_the_other(w, monkeypatch):
    """The SDK sends what waits as one submission, which Globus Compute refuses past 10 MB with every task in it; and on
    a facility's block the second would find the first there."""
    for name in "abc":
        (w.here / name).write_text(name)
    out, most, answers = 0, 0, transfer.wait_result

    async def slow(fut, within):
        nonlocal out, most
        out, most = out + 1, max(most, out + 1)
        await asyncio.sleep(0.02)
        out -= 1
        return await answers(fut, within)

    monkeypatch.setattr(transfer, "wait_result", slow)
    done = await asyncio.gather(*(_move(w, "put", w.here / name, w.there / name) for name in "abc"))
    assert [d.phase for d in done] == ["complete"] * 3 and most == 1, (done, most)


# ---- what is there already -------------------------------------------------------------------------------------------

@pytest.mark.parametrize("direction", ["put", "get"])
async def test_a_file_that_is_there_stays_without_overwrite(w, direction):
    here, there = w.here / "f", w.there / "f"
    here.write_text("mine")
    there.write_text("the facility's")
    source, target = (here, there) if direction == "put" else (there, here)
    was = target.read_text()
    out = await _move(w, direction, here, there)
    assert (out.phase, out.reason, out.size_bytes, out.sha256) == ("refused", "exists", None, None), out
    assert target.read_text() == was and "overwrite=True" in out.notice, out
    assert direction == "put" or not w.built or w.site.sent == []   # known here before anything is sent
    out = await _move(w, direction, here, there, overwrite=True)
    assert out.phase == "complete" and "replaced" in out.notice, out
    assert target.read_text() == source.read_text() and not _left(w.here, w.there)
    if direction == "put":   # sent again, as after an answer that was lost: it is there
        out = await _move(w, direction, here, there)
        assert out.reason == "exists" and "very same content" in out.notice, out


async def test_a_file_made_meanwhile_is_not_written_over(tmp_path, monkeypatch):
    """Between the look and the write, somebody else's file is there."""
    target = tmp_path / "f"
    real = os.link

    def later(a, b, **kw):
        target.write_text("theirs")
        return real(a, b, **kw)

    monkeypatch.setattr(os, "link", later)
    out = transfer.write_file(str(target), b"mine", hashlib.sha256(b"mine").hexdigest(), 0o600, False, [], [])
    assert out["why"] == "exists" and target.read_text() == "theirs" and not _left(tmp_path), out
    monkeypatch.setattr(os, "link", lambda *_a, **_kw: (_ for _ in ()).throw(PermissionError(1, "no hard links here")))
    target.unlink()
    out = transfer.write_file(str(target), b"mine", hashlib.sha256(b"mine").hexdigest(), 0o600, False, [], [])
    assert out["size"] == 4 and target.read_text() == "mine" and not _left(tmp_path), out


async def test_a_write_that_fails_leaves_the_old_file_and_nothing_else(tmp_path, monkeypatch):
    target = tmp_path / "f"
    target.write_text("old")

    def full(*_a):
        raise OSError(28, "No space left on device")

    monkeypatch.setattr(os, "fsync", full)
    out = transfer.write_file(str(target), b"new", hashlib.sha256(b"new").hexdigest(), 0o600, True, [], [])
    assert (out["why"], out["failed"]) == ("io_error", True) and "No space left" in out["words"], out
    assert target.read_text() == "old" and not _left(tmp_path)


# ---- how much, and whether it is whole -------------------------------------------------------------------------------

async def test_more_than_1_mib_is_refused_on_both_sides(w):
    (w.here / "big").write_bytes(bytes(MAX_BYTES + 1))
    (w.there / "big").write_bytes(bytes(MAX_BYTES + 1))
    put = await _move(w, "put", w.here / "big", w.there / "new")
    assert not w.built or w.site.sent == []   # not even sent
    got = await _move(w, "get", w.here / "new", w.there / "big")
    for out in (put, got):
        assert (out.phase, out.reason, out.size_bytes) == ("refused", "too_large", None), out
        assert "1,048,577 bytes" in out.notice, out.notice
        assert all(way in out.notice for way in ("scp", "rsync", "Globus Transfer")), out.notice
    assert not (w.there / "new").exists() and not (w.here / "new").exists()


async def test_what_changes_on_the_way_is_written_nowhere(w):
    (w.here / "f").write_text("what was sent")
    (w.there / "g").write_text("what is there")
    other = transfer.pack(b"something else")
    assert (await _move(w, "put", w.here / "f", w.there / "first")).phase == "complete"
    w.site.on_the_way = lambda args: tuple(other if a == args[2] else a for a in args)
    put = await _move(w, "put", w.here / "f", w.there / "new")
    w.site.on_the_way = lambda args: args
    for text in (other, "not base64 at all", other[:20], base64.b64encode(b"not gzip").decode(), None):
        w.site.on_the_way_back = lambda got, text=text: {**got, "text": text}
        got = await _move(w, "get", w.here / "new", w.there / "g")
        assert (got.phase, got.reason, got.sha256) == ("failed", "checksum_mismatch", None), (text, got)
    assert (put.phase, put.reason, put.sha256) == ("failed", "checksum_mismatch", None), put
    assert "nothing was written" in put.notice and "nothing was written" in got.notice
    assert not (w.there / "new").exists() and not (w.here / "new").exists() and not _left(w.here, w.there)
    w.site.on_the_way_back = lambda got: {**got, "sha256": "0" * 64}   # a put whose answer names another file
    put = await _move(w, "put", w.here / "f", w.there / "second")
    assert (put.phase, put.reason) == ("failed", "checksum_mismatch") and "look before" in put.notice, put


async def test_a_few_kilobytes_that_hold_gigabytes_are_never_unpacked(w):
    bomb = base64.b64encode(gzip.compress(bytes(64 * MAX_BYTES))).decode()
    assert len(bomb) < MAX_BYTES // 8
    tracemalloc.start()
    try:
        with pytest.raises(ValueError, match="more than 1,048,576 bytes"):
            transfer.unpack(bomb, MAX_BYTES)
        assert tracemalloc.get_traced_memory()[1] < 4 * MAX_BYTES
    finally:
        tracemalloc.stop()
    (w.there / "g").write_text("g")
    (w.here / "f").write_text("f")
    assert (await _move(w, "put", w.here / "f", w.there / "first")).phase == "complete"
    w.site.on_the_way_back = lambda got: {**got, "text": bomb}
    got = await _move(w, "get", w.here / "new", w.there / "g")
    assert (got.phase, got.reason) == ("failed", "checksum_mismatch") and not (w.here / "new").exists(), got
    assert transfer.unpack(transfer.pack(_random(MAX_BYTES)), MAX_BYTES) == _random(MAX_BYTES)
    for text in (transfer.pack(bytes(MAX_BYTES + 1)), "A" * (2 * MAX_BYTES), transfer.pack(b"a") + transfer.pack(b"b")):
        with pytest.raises(ValueError):
            transfer.unpack(text, MAX_BYTES)


# ---- what is no file, and what is nobody's to copy -------------------------------------------------------------------

def _odd(at: Path) -> dict[str, tuple[Path, str]]:
    """Paths under `at` that are not regular files, each with what its refusal says."""
    (at / "real").write_text("real")
    (at / "dir").mkdir()
    (at / "link").symlink_to(at / "real")
    (at / "dangling").symlink_to(at / "nothing")
    os.mkfifo(at / "pipe")
    return {"dir": (at / "dir", "a directory"), "link": (at / "link", "a symbolic link"),
            "dangling": (at / "dangling", "a symbolic link"), "pipe": (at / "pipe", "a pipe")}


@pytest.mark.parametrize("name", ["dir", "link", "dangling", "pipe"])
async def test_only_a_regular_file_is_read_or_written(w, name):
    """A pipe would hold the call up, and a link lead somewhere else: neither is opened, read or written over."""
    (here, said), (there, _) = _odd(w.here)[name], _odd(w.there)[name]
    for direction in ("put", "get"):
        for paths in ((w.here / "real", there), (here, w.there / "real")):   # as the source, and as the destination
            out = await _move(w, direction, *paths, overwrite=True)
            assert (out.phase, out.reason) == ("refused", "not_a_file") and said in out.notice, (direction, paths, out)
    assert (w.here / "real").read_text() == (w.there / "real").read_text() == "real"
    assert here.is_symlink() == there.is_symlink() == (name in ("link", "dangling"))
    assert not (w.here / "nothing").exists() and not (w.there / "nothing").exists()


@pytest.mark.parametrize("side", ["here", "there"])
@pytest.mark.parametrize("name", transfer.PROTECTED)
async def test_nothing_goes_in_or_out_of_a_directory_that_holds_credentials(w, name, side):
    """By whatever name it is reached; and where the file or the directory is not there, that is not said."""
    at, other = (w.here, w.there) if side == "here" else (w.there, w.here)
    (at / name / "deep").mkdir(parents=True)
    (at / name / "deep" / "key").write_text("SECRET")
    (at / "work").mkdir()
    (at / "work" / "dir").symlink_to(at / name)
    (at / "work" / "file").symlink_to(at / name / "deep" / "key")
    (at / "work" / "gone").symlink_to(at / name / "new")
    (other / "mine").write_text("mine")
    ways = [at / name / "deep" / "key", at / name / "new", at / "work" / "dir" / "deep" / "key", at / "work" / "file",
            at / "work" / "gone", f"~/work/../{name}/deep/key", at / name, at / name / "no-such-directory" / "key"]
    if (at / name.upper()).exists():   # a filesystem that does not tell them apart
        ways.append(at / name.upper() / "deep" / "key")
    for path in ways:
        for direction in ("put", "get"):   # as the source, and as the destination
            pair = (path, other / "mine") if side == "here" else (other / "mine", path)
            out = await _move(w, direction, *pair, overwrite=True)
            assert (out.phase, out.reason) == ("refused", "protected_path"), (direction, pair, out)
            assert "SECRET" not in out.model_dump_json() and out.sha256 is None
    assert (at / name / "deep" / "key").read_text() == "SECRET" and not (at / name / "new").exists()
    assert (other / "mine").read_text() == "mine"


async def test_hpc_bridges_own_state_is_protected_where_it_was_moved_to(w, tmp_path, monkeypatch):
    monkeypatch.setenv("HPC_BRIDGE_STATE_DIR", str(tmp_path / "elsewhere"))
    (tmp_path / "elsewhere").mkdir()
    (tmp_path / "elsewhere" / "ledger.sqlite").write_text("x")
    out = await _move(w, "put", tmp_path / "elsewhere" / "ledger.sqlite", w.there / "new")
    assert (out.phase, out.reason) == ("refused", "protected_path") and not (w.there / "new").exists(), out


@pytest.mark.parametrize("form", ["absolute", "~"])
@pytest.mark.parametrize("variable", ["GLOBUS_COMPUTE_USER_DIR", "HPC_BRIDGE_STATE_DIR"])
async def test_a_directory_that_its_variable_has_moved_is_protected_on_both_sides(w, tmp_path, monkeypatch, variable,
                                                                                  form):
    for home in (w.here, w.there):
        (home / "moved").mkdir()
        (home / "moved" / "storage.db").write_text("SECRET")
        (home / "mine").write_text("mine")
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv(variable, str(w.here / "moved") if form == "absolute" else "~/moved")
    monkeypatch.setattr(_Site, "env", {variable: str(w.there / "moved") if form == "absolute" else "~/moved"})
    for direction, here, there in (("put", "moved/storage.db", "new"), ("get", "new", "moved/storage.db"),
                                   ("get", "moved/new", "mine"), ("put", "mine", "moved/new")):
        out = await _move(w, direction, w.here / here, w.there / there)
        assert (out.phase, out.reason) == ("refused", "protected_path"), (direction, here, there, out)
        assert "SECRET" not in out.model_dump_json(), out


def test_a_directory_named_with_a_tilde_is_protected_as_written_too(tmp_path, monkeypatch):
    """What reads the variable may not expand it: then the directory is "~", where that program runs."""
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    for at in (tmp_path / "home" / "moved", tmp_path / "~" / "moved"):
        at.mkdir(parents=True)
    monkeypatch.chdir(tmp_path)
    for variable, more in (("GLOBUS_COMPUTE_USER_DIR", []), ("HPC_BRIDGE_STATE_DIR", []), (None, ["~/moved"])):
        with monkeypatch.context() as m:
            if variable:
                m.setenv(variable, "~/moved")
            for at in (tmp_path / "home", tmp_path / "~"):
                assert transfer.find_file(str(at / "moved" / "key"), [], more).get("why") == "protected_path", (variable, at)
                assert transfer.find_file(str(at / "key"), [], more) == {"path": os.path.realpath(at / "key"), "stat": None}


@pytest.mark.parametrize("becomes", ["a link", "a pipe"])
@pytest.mark.parametrize("does", ["read_file", "may_write"])
def test_a_file_replaced_after_it_was_looked_at_is_not_followed(tmp_path, monkeypatch, does, becomes):
    """By a link, whose target is then not read nor compared; or by a pipe, which would hold the call up."""
    target, secret, look = tmp_path / "f", tmp_path / "secret", transfer.find_file
    for p in (target, secret):
        p.write_text("SECRET")

    def then_replaced(*a):
        at = look(*a)
        target.unlink()
        target.symlink_to(secret) if becomes == "a link" else os.mkfifo(target)
        return at

    monkeypatch.setattr(transfer, "find_file", then_replaced)
    late = threading.Timer(10, lambda: os.close(os.open(target, os.O_WRONLY)))   # ends a call that a pipe holds up
    if becomes == "a pipe":
        late.start()
    try:
        out = (transfer.read_file(str(target), 100, [], []) if does == "read_file" else
               transfer.may_write(str(target), hashlib.sha256(b"SECRET").hexdigest(), 6, False, [], []))
    finally:
        late.cancel()
    assert out["why"] == ("io_error" if becomes == "a link" else "not_a_file"), out
    assert "body" not in out and "same content" not in out["words"], out


async def test_a_path_that_names_no_file_is_refused(w):
    (w.here / "f").write_text("f")
    (w.there / "f").write_text("f")
    for here, there, why in (("f", w.there / "n", "invalid_path"), ("./f", w.there / "n", "invalid_path"),
                             ("", w.there / "n", "invalid_path"), (w.here / "f", "", "invalid_path"),
                             (w.here / "f", " ", "invalid_path"), (w.here / "f", "a\0b", "invalid_path"),
                             (w.here / "f", f"{w.there}/", "invalid_path"), (w.here / "f", "~", "not_a_file"),
                             (w.here / "f", "..", "invalid_path"), (w.here / "f", "x" * 5000, "invalid_path"),
                             (w.here / "f", "\ud800", "invalid_path"), (w.here / "f", "x" * 300, "io_error"),
                             (w.here / "no" / "f", w.there / "n", "no_directory"),
                             (w.here / "f", w.there / "no" / "n", "no_directory"),
                             (w.here / "gone", w.there / "n", "not_found")):
        out = await _move(w, "put", here, there)
        assert out.reason == why and out.phase == ("failed" if why == "io_error" else "refused"), (here, there, out)
        assert out.notice, out
    out = await _move(w, "get", w.here / "n", w.there / "gone")
    assert (out.phase, out.reason) == ("refused", "not_found") and "On the facility" in out.notice, out
    assert not (w.here / "n").exists() and [p.name for p in w.there.iterdir()] == ["f"]


# ---- where it runs, and that it bills nothing ------------------------------------------------------------------------

async def test_on_a_route_of_the_users_own_only_the_free_login_shape_comes_up(tmp_path, monkeypatch):
    w = await _world("personal", tmp_path, monkeypatch)
    (w.here / "f").write_text("f")
    built = []

    def cold(eid, user_endpoint_config=None, **_kw):
        built.append(_Site(eid, w.there, up=False))
        return built[-1]

    w.app.runner_factory = cold
    out = await _move(w, "put", w.here / "f", w.there / "f")
    assert (out.phase, out.reason, out.shape) == ("cold_start", "login_starting", "login"), out
    assert "Nothing was sent" in out.notice and built[0].sent == [] and set(w.app.shapes) == {"login"}, out
    assert w.app.shapes["login"].inflight == 0 and not w.app.sessions_waiting
    built[0]._canary = _Site("e", w.there)._canary   # it is up now
    assert (await _move(w, "put", w.here / "f", w.there / "f")).phase == "complete"
    assert set(w.app.shapes) == {"login"}

    async def refused(_profile):
        raise RuntimeError("the endpoint did not start")

    w.app.shapes.clear()
    w.app.state.endpoint_id = None
    monkeypatch.setattr(w.app.facility, "provision", refused)
    out = await _move(w, "put", w.here / "f", w.there / "g")
    assert (out.phase, out.reason) == ("failed", "not_connected") and "did not start" in out.notice, out


def _never_yes(app, rt):
    rt.spend_confirmed = False


def _never_seen(app, rt):
    rt.block.warm_confirmed_at = None


def _idle_long(app, rt):   # the fake facility releases an idle block after 240 s
    rt.block.warm_confirmed_at = time.monotonic() - 200
    rt.block.last_proof_at = None


def _at_its_end(app, rt):
    rt.block.since = time.monotonic() - 15 * 60 + 30
    rt.user_endpoint_config["walltime"] = "00:15:00"


def _job_unknown(app, rt):
    rt.block.job = None


def _other_settings(app, rt):
    rt.runner_stale = True


def _no_shape(app, rt):
    app.shapes.clear()


def _check_out(app, rt):   # a check with no answer: where the block has gone, the endpoint starts another for it
    rt.runner.canary_pending = True


@pytest.mark.parametrize("change", [_never_yes, _never_seen, _idle_long, _at_its_end, _job_unknown, _other_settings,
                                    _no_shape, _check_out])
async def test_with_no_warm_block_a_facility_endpoint_is_sent_nothing(mep, change):
    """A task sent to a facility endpoint whose block has gone makes it start another, billed one."""
    (mep.here / "f").write_text("f")
    (mep.there / "g").write_text("g")
    change(mep.app, mep.app.shapes["compute"])
    canaries = mep.site.canaries
    for direction, here, there in (("put", "f", "new"), ("get", "new", "g")):
        out = await _move(mep, direction, mep.here / here, mep.there / there)
        assert (out.phase, out.reason, out.shape) == ("refused", "no_warm_block", "compute"), out
        assert "never starts a billed one" in out.notice and "ensure_endpoint_up" in out.notice, out.notice
    assert (mep.site.sent, mep.site.commands, mep.site.canaries, len(mep.built)) == ([], [], canaries, 1)
    assert not (mep.here / "new").exists()


async def test_a_block_another_conversation_approved_takes_no_file_of_ours(mep):
    (mep.here / "f").write_text("f")
    out = await _move(mep, "put", mep.here / "f", mep.there / "f", agent=Agent("ag-other", root="root-other"))
    assert (out.phase, out.reason) == ("refused", "no_warm_block") and "another conversation" in out.notice, out
    assert mep.site.sent == []


async def test_a_block_at_work_takes_no_file(mep):
    """Behind a command the transfer could still be queued when the block ends, and would start another."""
    (mep.here / "f").write_text("f")
    mep.site.pending = True
    run = await server._run_shell(mep.app, "sleep 60", shape="compute")
    assert run.phase == "running", run
    out = await _move(mep, "put", mep.here / "f", mep.there / "f")
    assert (out.phase, out.reason) == ("refused", "block_busy") and "poll_task" in out.notice, out
    assert mep.site.sent == []


@pytest.mark.parametrize("direction", ["put", "get"])
async def test_a_refusal_that_nobody_has_polled_yet_is_the_block_gone(mep, direction):
    """A command that found another job there says that the approved block has gone. Its end, unread, is no proof that
    the block is up: a transfer sent on it would start one more."""
    (mep.here / "f").write_text("f")
    (mep.there / "g").write_text("g")
    mep.site.pending = True
    run = await server._run_shell(mep.app, "sleep 60", shape="compute")
    left, rt = mep.app.tasks[run.task_id], mep.app.shapes["compute"]
    left.future.finish(_Res(86, "", f"HPCB_WRONG_BLOCK {left.guard.nonce} 42\n"))
    here, there = ("f", "new") if direction == "put" else ("new", "g")
    out = await _move(mep, direction, mep.here / here, mep.there / there)
    assert (out.phase, out.reason, mep.site.sent) == ("refused", "no_warm_block", []), out
    assert not rt.spend_confirmed and not (mep.here / "new").exists() and not (mep.there / "new").exists()
    st = await server._ensure_endpoint_up(mep.app, shape="compute", confirm_spend=True)   # asked after it is told
    assert st.status == "needs_confirmation" and "42" in st.notice, st
    said = await server._poll_task(mep.app, run.task_id)   # and the command's own end is still there to be read
    assert said.phase == "needs_confirmation" and "did NOT run" in said.notice, said


async def test_a_command_that_ended_with_its_block_and_was_not_polled_yet_lets_no_transfer_out(mep):
    """Its poll would say that the block may be gone, and until then its end is no proof that the block is up. A later
    answer of the block is."""
    (mep.here / "f").write_text("f")
    mep.site.pending = True
    run = await server._run_shell(mep.app, "sleep 60", shape="compute")
    mep.app.tasks[run.task_id].future.fail(RuntimeError("loss of manager"))
    out = await _move(mep, "put", mep.here / "f", mep.there / "f")
    assert (out.phase, out.reason, mep.site.sent) == ("refused", "no_warm_block", []) and "poll_task" in out.notice, out
    mep.site.pending = False
    assert (await server._run_shell(mep.app, "true", shape="compute")).phase == "complete" and run.task_id in mep.app.tasks
    assert (await _move(mep, "put", mep.here / "f", mep.there / "f")).phase == "complete"


async def test_in_another_job_than_the_blocks_nothing_is_written(mep):
    """The block went while the transfer was on its way, and the endpoint started another for it."""
    (mep.here / "f").write_text("f")
    (mep.there / "g").write_text("g")
    mep.site.runs_in = "42"
    for direction, here, there in (("put", "f", "new"), ("get", "new", "g")):
        mep.app.shapes["compute"].spend_confirmed = True
        mep.app.shapes["compute"].block.warm_confirmed_at = time.monotonic()
        mep.app.shapes["compute"].block.job = JOB
        out = await _move(mep, direction, mep.here / here, mep.there / there)
        assert (out.phase, out.reason) == ("refused", "no_warm_block") and "42" in out.notice, out
        assert "transfer" in out.notice and not (mep.there / "new").exists() and not (mep.here / "new").exists()
    assert len(mep.site.sent) == 2 and mep.app.shapes["compute"].inflight == 0


async def _left_out(w, monkeypatch, direction="put") -> str:
    """A transfer whose answer does not come while its call waits: the id of the task it is from then on."""
    (w.here / "f").write_text("the-file's-own-words")
    assert (await _move(w, "put", w.here / "f", w.there / "first")).phase == "complete"
    monkeypatch.setattr(transfer, "ANSWER_S", 0.05)
    w.site.holds = True
    out = await _move(w, direction, w.here / "f", w.there / "f", overwrite=True)
    (task,) = w.app.tasks
    assert (out.phase, out.reason, out.sha256) == ("failed", "no_answer", None), out
    assert f'poll_task("{task}")' in out.notice and "do not send the file again" in out.notice, out
    return task


async def test_a_transfer_with_no_answer_is_a_task_until_it_has_one(w, monkeypatch):
    """It may still arrive: poll_task says how it ended, a stop finds it there, and nothing else goes out behind it on a
    facility's block."""
    task = await _left_out(w, monkeypatch)
    rt = w.app.shapes["login" if w.kind == "personal" else "compute"]
    assert (rt.inflight, rt.block.waiting, rt.block.warm_confirmed_at) == (0, 0, None)
    assert (await server._poll_task(w.app, task)).phase == "running"
    if w.kind == "facility":
        st = await server._stop_endpoint(w.app)
        assert (st.status, st.spend_stopped) == ("up", False) and task in st.notice and "poll_task" in st.notice, st
        assert "a run_shell" not in st.notice, st   # (no call is waiting any more)
        assert (await _move(w, "put", w.here / "f", w.there / "f")).reason == "block_busy" and len(w.site.out) == 1
    sha = hashlib.sha256((w.here / "f").read_bytes()).hexdigest()
    w.site.out[0].finish({"path": "/there/f", "sha256": sha, "size": 20})
    said = await server._poll_task(w.app, task)
    assert (said.phase, said.exit_code) == ("complete", 0) and "/there/f" in said.stdout and sha in said.stdout, said
    assert not w.app.tasks and rt.block.warm_confirmed_at is not None   # and it is proof of life, as a command's is


@pytest.mark.parametrize(("direction", "answer", "says"), [
    ("put", {"why": "exists", "words": "there is a file 'f' already."}, "there is a file 'f' already"),
    ("get", {"path": "/there/f", "text": "the-file's-own-words", "mode": 0o600}, "Call transfer_file again"),
    ("get", "no dict", "not one of transfer_file's"),
    ("put", {"path": "/there/f", "sha256": "ab" * 32, "size": 20}, "does not name the file that was sent"),
    ("put", {"path": "/there/f"}, "does not name the file that was sent"),
])
async def test_a_late_answer_says_what_became_of_the_file_and_nothing_in_it(w, monkeypatch, direction, answer, says):
    task = await _left_out(w, monkeypatch, direction)
    w.site.out[0].finish(answer)
    said = await server._poll_task(w.app, task)
    assert (said.phase, said.exit_code, said.stdout) == ("complete", 1, "") and says in said.stderr_snippet, said
    assert "own-words" not in said.model_dump_json(), said


@pytest.mark.parametrize("by", ["a poll", "a stop"])
async def test_a_block_that_a_late_transfer_started_is_named(mep, monkeypatch, by):
    """The block went, and the endpoint started another for the transfer, after its call had ended: job 42 bills."""
    task = await _left_out(mep, monkeypatch)
    mep.site.out[0].finish({"other_job": "42"})
    if by == "a poll":
        said = await server._poll_task(mep.app, task)
        assert (said.phase, said.exit_code) == ("needs_confirmation", None), said
        assert "Your transfer did NOT run" in said.notice and "job 42" in said.notice, said
        assert not mep.app.shapes["compute"].spend_confirmed
    st = await server._stop_endpoint(mep.app)
    assert (st.status, st.block_job_id) == ("draining", "42") and "42" in st.notice, st


async def test_a_transfer_presumed_lost_is_named_by_the_stop_that_leaves_it(mep, monkeypatch):
    """It may only be queued, and then the endpoint starts a block for it: the stop is not the end of that."""
    task = await _left_out(mep, monkeypatch)
    mep.app.tasks[task].submitted_at -= 3600
    seen = []
    real = stopping._facility_drained
    monkeypatch.setattr(stopping, "_facility_drained", lambda *a: seen.append(real(*a)) or seen[-1])
    monkeypatch.setattr(stopping.stewards, "lay_down_done", lambda *_a: True)
    mep.app.stewards = True
    st = await server._stop_endpoint(mep.app)
    assert st.status == "draining" and task in st.notice and "presumed lost" in st.notice and seen == [False], (st, seen)


async def test_after_a_transfer_that_failed_with_its_block_no_other_is_sent(mep):
    """A task sent to a block that has gone starts another, billed one: a failure leaves no block known to be up, as a
    command's does."""
    (mep.here / "f").write_text("f")
    mep.site.holds = True
    call = asyncio.create_task(_move(mep, "put", mep.here / "f", mep.there / "f"))
    await asyncio.wait_for(_until(lambda: mep.site.out), 10)
    mep.site.out[0].fail(RuntimeError("loss of manager"))
    out = await call
    assert (out.phase, out.reason) == ("failed", "no_answer") and "loss of manager" in out.notice, out
    assert "look at the destination" in out.notice and not mep.app.tasks, out
    out = await _move(mep, "put", mep.here / "f", mep.there / "f")
    assert (out.phase, out.reason, len(mep.site.sent)) == ("refused", "no_warm_block", 1), out


async def test_a_sleep_while_the_call_was_on_its_way_sends_nothing_to_a_facility(mep, monkeypatch):
    """This computer slept while the function was being registered: the block may have gone meanwhile."""
    (mep.here / "f").write_text("f")
    slept = 0.0
    monkeypatch.setattr(warmth, "sleep_counter", lambda: slept)
    mep.app.sleep_mark = 0.0

    def register(_fn):
        nonlocal slept
        slept = 3600.0

    monkeypatch.setattr(mep.site, "prepare_function", register)
    out = await _move(mep, "put", mep.here / "f", mep.there / "f")
    assert (out.phase, out.reason, mep.site.sent) == ("refused", "no_warm_block", []), out


async def _until(true) -> None:
    while not true():
        await asyncio.sleep(0.01)


async def test_a_cancelled_call_leaves_the_transfer_as_a_task(w):
    (w.here / "f").write_text("f")
    assert (await _move(w, "put", w.here / "f", w.there / "first")).phase == "complete"
    rt = w.app.shapes["login" if w.kind == "personal" else "compute"]
    w.site.holds = True
    call = asyncio.create_task(_move(w, "put", w.here / "f", w.there / "f"))
    await asyncio.wait_for(_until(lambda: w.site.out), 10)
    call.cancel()
    with pytest.raises(asyncio.CancelledError):
        await call
    (task,) = w.app.tasks
    assert (rt.inflight, rt.block.waiting) == (0, 0) and not w.app.transferring.locked() and not w.app.sessions_waiting
    if w.kind == "facility":
        assert task in (await server._stop_endpoint(w.app)).notice
    w.site.out[0].finish({"sha256": hashlib.sha256(b"f").hexdigest(), "size": 1})   # (it names no path)
    assert (await server._poll_task(w.app, task)).exit_code == 0


async def test_an_error_on_the_way_is_an_answer(w):
    (w.here / "f").write_text("f")
    assert (await _move(w, "put", w.here / "f", w.there / "first")).phase == "complete"
    rt = w.app.shapes["login" if w.kind == "personal" else "compute"]

    def broken(*_a):
        raise RuntimeError("made to fail")

    for step in ("run_there", "prepare_function", "submit_function"):
        with pytest.MonkeyPatch.context() as m:
            m.setattr(w.site, step, broken)
            out = await _move(w, "put", w.here / "f", w.there / "new")
        assert out.phase == "failed" and out.reason in ("not_sent", "error"), (step, out)
        assert (rt.inflight, rt.block.waiting) == (0, 0), (step, out)
    w.site.on_the_way_back = lambda got: "no dict"
    out = await _move(w, "put", w.here / "f", w.there / "other")
    assert (out.phase, out.reason, out.sha256) == ("failed", "error", None), out


async def test_a_login_that_landed_in_the_call_is_said_by_its_answer(w):
    """Who it landed as is seen at once, whatever became of the file."""
    (w.here / "f").write_text("f")
    for there, phase in (("new", "complete"), ("no/new", "refused")):
        w.app.call.login_landed = "Globus login landed as someone@example.org. "
        out = await _move(w, "put", w.here / "f", w.there / there)
        assert out.phase == phase and out.notice.startswith("Globus login landed as someone@example.org. "), out
        assert w.app.call.login_landed == ""


# ---- who may ---------------------------------------------------------------------------------------------------------

@pytest.mark.parametrize("direction", ["put", "get"])
async def test_a_swarms_worker_moves_no_file(w, direction, monkeypatch):
    """Refused before any path is looked at, here or there; so is everyone where the ledger that says who is a worker
    cannot be read."""
    (w.here / "f").write_text("f")
    (w.there / "g").write_text("g")

    def touched(*_a, **_kw):
        pytest.fail("a path was looked at")

    def unread(*_a):
        raise LedgerError("made to be unreadable")

    sent = len(w.site.sent) if w.built else 0
    for says, reason in ((lambda *_a: frozenset({"swm-1"}), "swarm_worker"), (unread, "ledger_unreadable")):
        with monkeypatch.context() as m:
            m.setattr(swarm, "worker_in", says)
            for name in ("read_file", "may_write", "write_file", "find_file", "_usable"):
                m.setattr(transfer, name, touched)
            out = await _move(w, direction, w.here / "f", w.there / "g", overwrite=True)
        assert (out.phase, out.reason, out.facility, out.shape) == ("refused", reason, None, None), out
        assert "nothing was read or sent" in out.notice, out
        assert reason != "swarm_worker" or "`hpc-bridge close swm-1`" in out.notice, out   # the way on without a coordinator
    assert (len(w.site.sent) if w.built else 0) == sent
    assert ((w.here / "f").read_text(), (w.there / "g").read_text()) == ("f", "g")


async def test_with_no_facility_nothing_is_read(tmp_path, monkeypatch):
    monkeypatch.setattr(transfer, "read_file", lambda *_a: pytest.fail("the file was read"))
    out = await transfer.transfer_file(_unbound_app(), IMPLICIT, "put", str(tmp_path / "f"), "f")
    assert (out.phase, out.reason) == ("refused", "no_facility") and "connect_facility" in out.notice, out
