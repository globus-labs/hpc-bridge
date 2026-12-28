"""One small file to or from a facility, over its Globus Compute endpoint (the tool `transfer_file`): no SSH.

What it is: `transfer_file` copies one regular file of at most MAX_BYTES. It is for a script, a config, a small input or
result; scp, rsync and Globus Transfer are for the rest.

How it works: the file travels as the argument, or the answer, of a function task (`GlobusRunner.submit_function`),
compressed, and both ends check its size and SHA-256. The bytes are never in an answer: an agent reads only
what became of the file. The same few functions read, check and write a file here and there: they are sent as their
source, so each imports what it uses and names nothing of this module but the functions it is sent with (`sent_with`).

Where it runs, so that it never starts a billed block:
- a route with a login channel (an endpoint of the user's own): the free login shape, brought up where it is not;
- a facility's endpoint: the compute block the user has approved, only while it is known to be up and does nothing else
  (`_block_problem`). A task sent to a block that has gone makes the endpoint start another, so what is not sure is
  refused; and the function runs in that block's own job and in no other (`other_job`).

What it refuses: a swarm's worker; a path in a directory that holds credentials (PROTECTED), by whatever name or
symbolic link it is reached; a link, a directory or anything else that is not a regular file; and a file already there,
without `overwrite`.
"""
from __future__ import annotations

import asyncio
import hashlib
import os
import secrets
import sqlite3
import sys
import time
from typing import Any, Literal, cast

from . import calls, commands, sched_channel, session_shell, state, stewards, swarm, warmth
from .agents import Agent
from .config import CANARY_TTL_S
from .context import DEFAULT_SHAPE, AppCtx, Block, ShapeRuntime, _no_facility_bound, facility_caps, facility_key
from .ledger import LedgerError
from .models import ShellOutcome, TransferResult
from .notices.block import _block_left_s
from .notices.connect import _no_facility_notice
from .runner import stream_broke, wait_result

Direction = Literal["put", "get"]

MAX_BYTES = 1_048_576   # of the file itself, before it is compressed: 1 MiB
PROTECTED = (".ssh", ".globus_compute", ".hpc-bridge")   # in the home directory: keys, tokens, hpc-bridge's own state
REGISTER_S = 30.0       # the function's registration with Globus Compute, at most
ANSWER_S = 60.0         # the file's trip, at most: a second or two when nothing is in its way
LEFT_OUT_S = 300.0      # a trip with no answer still counts as work on its shape for this long (`_counted_until`)
BLOCK_LEFT_S = 60.0     # a facility's block with less of its walltime left takes no transfer
IDLE_PART = 0.8         # …nor one that has been idle for more than this part of the facility's idle window

HERE, THERE = "On this computer", "On the facility"
ELSEWHERE = ("transfer_file moves files of at most 1 MiB (1,048,576 bytes). For a bigger one the user can run scp or "
             "rsync over their own SSH login, or use Globus Transfer; a download can run on the facility itself.")


class _NotDone(Exception):
    """The transfer ends here: its answer's phase and reason, and what its notice says."""

    def __init__(self, phase: Literal["refused", "failed", "cold_start"], reason: str, words: str) -> None:
        super().__init__(words)
        self.phase, self.reason, self.words = phase, reason, words


# ---- a file, here or there -------------------------------------------------------------------------------------------
# Sent as source: imports in the body, annotations of built-in types only. Each answers a dict: what it did, or `why`
# (the answer's reason), `words`, and `failed` where it was an error and not a refusal.

def protected_dir(path: str, names: list, more: list) -> str:
    """The protected directory that the real path `path` is, or is in, or "". `names`: those in the home directory;
    `more`: others, by path. Compared by what they are, not only by name: a filesystem may not tell .ssh from .SSH."""
    import os

    homes = [os.path.expanduser("~")]
    try:
        import pwd

        homes.append(pwd.getpwuid(os.getuid()).pw_dir)   # HOME may say another
    except (ImportError, KeyError):   # Windows; a user with no entry
        pass
    above = [path]
    while os.path.dirname(above[-1]) != above[-1]:
        above.append(os.path.dirname(above[-1]))
    for d in [os.path.join(h, n) for h in homes for n in names] + list(more):
        real = os.path.realpath(d).casefold()
        for at in above:
            if at.casefold() == real:
                return str(d)
            try:
                if os.path.samefile(at, d):
                    return str(d)
            except OSError:   # one of the two is not there
                pass
    return ""


def find_file(path: str, names: list, more: list) -> dict:
    """Where `path` leads ("~" and a relative path: from the home directory), as `path` with its directory's links
    followed, and what is there: `stat`, None where there is nothing. A link at the end is not followed."""
    import os
    import stat

    asked = os.path.join(os.path.expanduser("~"), os.path.expanduser(path))
    name = os.path.basename(asked)
    if name in ("", ".", ".."):
        return {"why": "invalid_path", "words": f"{path!r} names no file."}
    real = os.path.join(os.path.realpath(os.path.dirname(asked)), name)
    for at in (real, os.path.realpath(real)):
        if d := protected_dir(at, names, more):
            return {"why": "protected_path",
                    "words": f"{path!r} is in {d}, which holds credentials or hpc-bridge's own state: "
                             "transfer_file neither reads nor writes there."}
    if not os.path.isdir(os.path.dirname(real)):
        return {"why": "no_directory",
                "words": f"there is no directory {os.path.dirname(asked)!r}. transfer_file makes none, and expands no "
                         "variable such as $SCRATCH."}
    try:
        there = os.lstat(real)
    except FileNotFoundError:
        return {"path": real, "stat": None}
    if not stat.S_ISREG(there.st_mode):
        kind = ("a directory: name the file itself" if stat.S_ISDIR(there.st_mode) else
                "a symbolic link: name the file it points to" if stat.S_ISLNK(there.st_mode) else
                "a pipe, a socket or a device")
        return {"why": "not_a_file", "words": f"{path!r} is not a regular file, but {kind}."}
    return {"path": real, "stat": there}


def read_file(path: str, limit: int, names: list, more: list) -> dict:
    """The regular file `path`, whole, where it has at most `limit` bytes: `body`, `sha256`, `mode`."""
    import hashlib
    import os
    import stat

    try:
        at = find_file(path, names, more)
        if "why" in at:
            return at
        if at["stat"] is None:
            return {"why": "not_found", "words": f"there is no file {path!r}."}
        # (looked at again once open: it may have been replaced since)
        fd = os.open(at["path"], os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0)
                     | getattr(os, "O_BINARY", 0))
        with os.fdopen(fd, "rb") as fh:
            now = os.fstat(fd)
            if not stat.S_ISREG(now.st_mode):
                return {"why": "not_a_file", "words": f"{path!r} is not a regular file."}
            body = fh.read(limit + 1) if now.st_size <= limit else b""
        if now.st_size > limit or len(body) > limit:
            return {"why": "too_large", "words": f"{path!r} has {max(now.st_size, len(body)):,} bytes."}
        return {"path": at["path"], "body": body, "sha256": hashlib.sha256(body).hexdigest(),
                "mode": stat.S_IMODE(now.st_mode) & 0o777}
    except OSError as exc:
        return {"why": "io_error", "failed": True,
                "words": f"{path!r} could not be read: {exc.strerror or type(exc).__name__}."}


def may_write(path: str, sha256: str, size: int, overwrite: bool, names: list, more: list) -> dict:
    """Whether a file can be written at `path`: `find_file`'s answer, or why not. A file that is there already and not
    to be overwritten: whether it is the same one (`sha256`, `size`; -1: not known yet)."""
    import hashlib

    try:
        at = find_file(path, names, more)
        if "why" in at or at["stat"] is None or overwrite:
            return at
        words = f"there is a file {path!r} already, and it was left as it is"
        if at["stat"].st_size == size:
            with open(at["path"], "rb") as fh:
                if hashlib.sha256(fh.read(size + 1)).hexdigest() == sha256:
                    return {"why": "exists",
                            "words": f"{words}: it has the very same content, so there is nothing to do."}
        return {"why": "exists", "words": f"{words}. overwrite=True replaces it."}
    except OSError as exc:
        return {"why": "io_error", "failed": True,
                "words": f"{path!r} could not be looked at: {exc.strerror or type(exc).__name__}."}


def write_file(path: str, body: bytes, sha256: str, mode: int, overwrite: bool, names: list, more: list) -> dict:
    """`body` written as the file `path`: to a new file beside it, read back and checked, then put in its place in one
    step, so nobody reads half of it. A file it replaces keeps its mode; a new one gets `mode`, less the umask."""
    import hashlib
    import os
    import stat

    at = may_write(path, sha256, len(body), overwrite, names, more)
    if "why" in at:
        return at
    was, real = at["stat"], at["path"]
    part = os.path.join(os.path.dirname(real), f".hpcb-{os.urandom(8).hex()}.part")
    try:
        try:
            fd = os.open(part, os.O_CREAT | os.O_EXCL | os.O_WRONLY | getattr(os, "O_NOFOLLOW", 0)
                         | getattr(os, "O_BINARY", 0), mode & 0o777)
            with os.fdopen(fd, "wb") as fh:
                fh.write(body)
                fh.flush()
                os.fsync(fd)
            os.chmod(part, 0o600 | (stat.S_IMODE(os.stat(part).st_mode) if was is None else stat.S_IMODE(was.st_mode)))
            with open(part, "rb") as fh:
                if hashlib.sha256(fh.read(len(body) + 1)).hexdigest() != sha256:
                    return {"why": "checksum_mismatch", "failed": True,
                            "words": f"what was written for {path!r} did not read back the same, so it was removed."}
            if overwrite:
                os.replace(part, real)
            else:   # never over a file made meanwhile
                try:
                    os.link(part, real)
                except FileExistsError:
                    return {"why": "exists", "words": f"a file {path!r} was made meanwhile, and it was left as it is."}
                except OSError:   # a filesystem with no hard links
                    if os.path.lexists(real):
                        return {"why": "exists",
                                "words": f"a file {path!r} was made meanwhile, and it was left as it is."}
                    os.replace(part, real)
            return {"path": real, "sha256": sha256, "size": len(body), "replaced": was is not None}
        finally:
            try:
                os.unlink(part)
            except FileNotFoundError:   # (in its place now, or never made)
                pass
    except OSError as exc:
        return {"why": "io_error", "failed": True,
                "words": f"{path!r} could not be written: {exc.strerror or type(exc).__name__}."}


def pack(body: bytes) -> str:
    """`body` compressed, as text."""
    import base64
    import gzip

    return base64.b64encode(gzip.compress(body, mtime=0)).decode()


def unpack(text: str, limit: int) -> bytes:
    """`pack`'s bytes. ValueError where they are more than `limit`, found with no more than that in memory (a few
    kilobytes can hold gigabytes), or where the text is not whole."""
    import base64
    import zlib

    if len(text) > 4 * (limit // 3) + 65536:
        raise ValueError("it is too long")
    z = zlib.decompressobj(31)   # gzip's own format
    try:
        body = z.decompress(base64.b64decode(text, validate=True), limit + 1)
    except zlib.error:
        raise ValueError("it is damaged") from None
    if len(body) > limit:
        raise ValueError(f"it holds more than {limit:,} bytes")
    if not z.eof or z.unused_data:
        raise ValueError("it is not whole")
    return body


def other_job(job: str) -> str:
    """The scheduler job this runs in, where it is not `job` ("": any job will do); else "". On a node where the
    scheduler names none, it is not known to be another: as for a command (session_shell's guard)."""
    import os

    here = os.environ.get("SLURM_JOB_ID") or os.environ.get("PBS_JOBID") or ""
    return here if job and here != job else ""


def put_there(job: str, path: str, text: str, sha256: str, mode: int, overwrite: bool, limit: int, names: list) -> dict:
    """On the facility: the file that `text` holds, written to `path`."""
    import hashlib

    if here := other_job(job):
        return {"other_job": here}
    try:
        body = unpack(text, limit)
        why = "" if hashlib.sha256(body).hexdigest() == sha256 else "its SHA-256 is another"
    except ValueError as exc:
        why = str(exc)
    if why:
        return {"why": "checksum_mismatch", "failed": True,
                "words": f"what arrived is not the file that was sent ({why}), so nothing was written."}
    return write_file(path, body, sha256, mode, overwrite, names, [])


def get_there(job: str, path: str, limit: int, names: list) -> dict:
    """On the facility: the file `path`, as text."""
    if here := other_job(job):
        return {"other_job": here}
    got = read_file(path, limit, names, [])
    return got if "why" in got else {"text": pack(got.pop("body")), **got}


put_there.sent_with = (other_job, protected_dir, find_file, may_write, write_file, unpack)   # type: ignore[attr-defined]
get_there.sent_with = (other_job, protected_dir, find_file, read_file, pack)   # type: ignore[attr-defined]


# ---- the transfer ----------------------------------------------------------------------------------------------------

async def transfer_file(app: AppCtx, agent: Agent, direction: Direction, local_path: str, remote_path: str,
                        overwrite: bool = False) -> TransferResult:
    """One file from this computer to the facility ("put") or back ("get"). A swarm's worker is refused before any path
    is looked at, here or there; so is everyone where the ledger that says who is one cannot be read."""
    out = TransferResult(phase="complete", direction=direction, local_path=local_path, remote_path=remote_path)
    try:
        _no_worker(app, agent)
        if _no_facility_bound(app):
            raise _NotDone("refused", "no_facility", _no_facility_notice(app))
        out.facility = facility_key(app)
        warmth.note_wake(app)   # a sleep since the last call: a block confirmed before it is not known to be up
        return await _counted(app, agent, out, overwrite)
    except _NotDone as no:
        out.phase, out.reason, out.notice = no.phase, no.reason, no.words
    except Exception as exc:  # noqa: BLE001 - every failure is an answer
        print(f"hpc-bridge: transfer_file failed: {type(exc).__name__}: {exc}", file=sys.stderr)
        out.phase, out.reason = "failed", "error"
        out.notice = (f"The transfer failed ({type(exc).__name__}: {str(exc)[:300]}). Whether the file arrived is not "
                      "known: look before you send it again.")
    out.size_bytes = out.sha256 = None   # of a file that was moved, only
    return out


def _no_worker(app: AppCtx, agent: Agent) -> None:
    try:
        if not swarm.worker_in(app, agent):
            return
    except (LedgerError, sqlite3.Error) as exc:
        raise _NotDone("refused", "ledger_unreadable", (
            f"Refused, nothing was read or sent: hpc-bridge's ledger could not be read ({type(exc).__name__}). It says "
            "who is a swarm's worker, and a worker moves no files. Call again; if it still cannot be read, tell the "
            "user.")) from exc
    raise _NotDone("refused", "swarm_worker", (
        "Refused, nothing was read or sent: until its swarm has closed, a worker moves no files to or from the user's "
        "computer. Ask its coordinator, or work on the facility's own files with run_shell on your node."))


def _held_off(exc: Exception, _app: AppCtx, _agent: Agent, out: TransferResult, _overwrite: bool) -> TransferResult:
    out.phase, out.reason, out.notice = "refused", sched_channel.CALL_IN_FLIGHT, f"Nothing was sent: {exc}."
    return out


@sched_channel.counts_call("transfer_file", _held_off)
async def _counted(app: AppCtx, agent: Agent, out: TransferResult, overwrite: bool) -> TransferResult:
    """The transfer, counted in flight: a connect_facility or a teardown waits for it. `out`: its answer, filled in."""
    for path in (out.local_path, out.remote_path):
        _usable(path)
    if not os.path.isabs(os.path.expanduser(out.local_path)):
        raise _NotDone("refused", "invalid_path", (
            f"local_path must be absolute, or begin with ~: hpc-bridge may run in another directory than yours, so "
            f"{out.local_path!r} could be another file."))
    names, more = list(PROTECTED), [str(state._state_dir())]
    if out.direction == "put":
        mine = _took(await asyncio.to_thread(read_file, out.local_path, MAX_BYTES, names, more), HERE)
        body, sha = cast(bytes, mine["body"]), str(mine["sha256"])
        got = await _there(app, agent, out, put_there, out.remote_path, await asyncio.to_thread(pack, body), sha,
                           mine["mode"], overwrite, MAX_BYTES, names)
        if (got.get("sha256"), got.get("size")) != (sha, len(body)):
            raise _NotDone("failed", "checksum_mismatch", (
                "The facility's answer does not name the file that was sent, so it is not known to be there: look "
                "before you send it again."))
        out.local_path, out.remote_path = str(mine["path"]), str(got["path"])
    else:   # a local path that cannot be written is known before anything is sent
        _took(await asyncio.to_thread(may_write, out.local_path, "", -1, overwrite, names, more), HERE)
        kept = await _there(app, agent, out, get_there, out.remote_path, MAX_BYTES, names)
        try:
            body = await asyncio.to_thread(unpack, str(kept.get("text")), MAX_BYTES)
        except ValueError as exc:
            raise _NotDone("failed", "checksum_mismatch", (
                f"What arrived is not the facility's file ({exc}), so nothing was written.")) from exc
        sha, mode = hashlib.sha256(body).hexdigest(), kept.get("mode")
        if sha != kept.get("sha256"):
            raise _NotDone("failed", "checksum_mismatch", (
                "What arrived is not the facility's file (its SHA-256 is another), so nothing was written."))
        got = _took(await asyncio.to_thread(write_file, out.local_path, body, sha,
                                            mode if type(mode) is int else 0o600, overwrite, names, more), HERE)
        out.local_path, out.remote_path = str(got["path"]), str(kept["path"])
    out.size_bytes, out.sha256 = len(body), sha
    out.notice = "It replaced the file that was there." if got.get("replaced") else None
    return out


def _usable(path: str) -> None:
    """Refused: a path that no system call takes."""
    try:
        whole = bool(path.strip()) and "\0" not in path and len(path.encode()) <= 4096
    except UnicodeEncodeError:
        whole = False
    if not whole:
        raise _NotDone("refused", "invalid_path", "Both local_path and remote_path must name a file.")


def _took(got: dict[str, Any], where: str) -> dict[str, Any]:
    """What `read_file`, `may_write` or `write_file` did, or why it did not."""
    why = got.get("why")
    if why is None:
        return got
    words = f"{where}, {got.get('words')}" + (f" {ELSEWHERE}" if why == "too_large" else "")
    raise _NotDone("failed" if got.get("failed") else "refused", str(why), words)


# ---- one function task, where it bills nothing more ------------------------------------------------------------------

async def _there(app: AppCtx, agent: Agent, out: TransferResult, fn: Any, *args: Any) -> dict[str, Any]:
    """`fn(job, *args)` run on the facility, and what it did. One file at a time: the SDK sends the tasks that are
    waiting as one submission, which Globus Compute refuses past 10 MB with every task in it, and a facility's block
    takes a transfer only while nothing else is on it."""
    out.shape = "login" if facility_caps(app).has_login_channel else DEFAULT_SHAPE
    guard = None
    async with app.transferring:
        if out.shape == "login":
            rt, block, fut = await _on_the_login_node(app, agent, fn, args)
        else:
            rt, block, fut, guard = await _on_the_block(app, agent, fn, args)
        got = await _answer(app, rt, block, fut)
    if guard is not None and isinstance(job := got.get("other_job"), str):
        refusal = session_shell.Refusal(job if session_shell._JOB_ID.fullmatch(job) else None)
        async with app.lock:
            words = warmth._wrong_block_outcome(app, out.shape, rt, guard, refusal, what="transfer").notice
        raise _NotDone("refused", "no_warm_block", str(words))
    async with app.lock:   # it answered: the shape is up
        if warmth._same_block(app.shapes.get(out.shape), block):
            warmth._note_dispatch(rt, ShellOutcome(phase="complete", block_state="warm"))
    return _took(got, THERE)


async def _on_the_login_node(app: AppCtx, agent: Agent, fn: Any, args: tuple[Any, ...],
                             ) -> tuple[ShapeRuntime, Block, Any]:
    """Sent to the free login shape, brought up first where it is not (as run_shell brings it up)."""
    session = f"{calls._RESERVED_SESSION_PREFIX}-transfer-{secrets.token_hex(4)}"   # its own: it holds up no other
    try:
        ready = await commands._ready_session(app, "login", session, agent, agent_call=True)
    except Exception as exc:
        raise _NotDone("failed", "not_connected", (
            f"Nothing was sent: the login node was not reached ({type(exc).__name__}: {str(exc)[:300]}).")) from exc
    if isinstance(ready, ShellOutcome):
        if ready.phase == "cold_start":
            raise _NotDone("cold_start", "login_starting", (
                f"Nothing was sent: the free login shape is still coming up. Call again. {ready.notice or ''}").strip())
        raise _NotDone("failed", ready.reason or "not_connected",
                       f"Nothing was sent: {ready.notice or 'not connected'}")
    runner, _session, rt, _guard = ready
    block = rt.block
    app.sessions_waiting.discard(session)
    try:
        await _registered(runner, fn)
        return rt, block, cast(Any, runner).submit_function(fn, "", *args)
    except BaseException:   # a cancelled call too: nothing went out
        commands._hand_back(rt, block)
        raise


async def _registered(runner: Any, fn: Any) -> None:
    """`fn` known to Globus Compute: a web call, made off app.lock and off the event loop."""
    try:
        await asyncio.wait_for(asyncio.to_thread(runner.prepare_function, fn), REGISTER_S)
    except Exception as exc:
        raise _NotDone("failed", "not_sent", (
            f"Nothing was sent: Globus Compute did not take the transfer ({type(exc).__name__}). Call again.")) from exc


async def _on_the_block(app: AppCtx, agent: Agent, fn: Any, args: tuple[Any, ...],
                        ) -> tuple[ShapeRuntime, Block, Any, session_shell.Guard]:
    """Sent to the facility's compute block. It is looked at and the task is sent in one step under app.lock, where the
    task is also counted as work on the block, so that a stop waits for it."""
    if (no := _block_problem(app, agent)) is not None:   # before the web call
        raise no
    runner = app.shapes[DEFAULT_SHAPE].runner
    await _registered(runner, fn)
    async with app.lock:
        if (no := _block_problem(app, agent)) is not None:
            raise no
        rt = app.shapes[DEFAULT_SHAPE]
        guard = warmth._new_guard(rt)
        if rt.runner is not runner or guard is None:
            raise _no_block("the block changed while this call was on its way")
        fut = cast(Any, runner).submit_function(fn, guard.job, *args)   # registered: no web call
        rt.inflight += 1
        rt.block.waiting += 1
        return rt, rt.block, fut, guard


def _no_block(why: str) -> _NotDone:
    return _NotDone("refused", "no_warm_block", (
        f"Refused, nothing was sent: {why}. A facility's own endpoint has no free login node, so a file goes through "
        "the compute block, and transfer_file never starts a billed one. Bring the block up first where the user wants "
        "it (ensure_endpoint_up asks them), run what needs it there, and transfer while it is up."))


def _block_problem(app: AppCtx, agent: Agent) -> _NotDone | None:
    """Why no file can go through the facility's compute block now, or None: it is approved, its job is known, it
    answered lately enough that the facility cannot have released it for being idle, its walltime is not about to end,
    and nothing of ours is on it (behind a command, the task could still be queued when the block ends). It only
    looks."""
    rt = app.shapes.get(DEFAULT_SHAPE)
    if rt is None or rt.runner is None or not rt.spend_confirmed or rt.block.warm_confirmed_at is None:
        return _no_block("no compute block is known to be up")
    if rt.runner_stale or rt.runner.endpoint_id != app.state.endpoint_id or warmth._guard_job(rt) is None:
        return _no_block("the compute block is not known by its job, or its settings have changed")
    if calls._agent_not_covered(app, DEFAULT_SHAPE, agent) is not None:
        return _no_block("the compute block that is up was approved in another conversation")
    if not stewards._idle(app, DEFAULT_SHAPE, rt):
        return _NotDone("refused", "block_busy", (
            "Refused, nothing was sent: the compute block is running something of this session's, and the file would "
            "wait behind it. Transfer it once that has ended (poll_task, or status of a batch)."))
    idle, last = warmth._idle_window(app), warmth._last_activity(app, DEFAULT_SHAPE, rt, late=False)
    left = _block_left_s(rt)
    quiet_for = idle * IDLE_PART if idle else CANARY_TTL_S
    if (last is None or time.monotonic() - last > quiet_for or (left is not None and left < BLOCK_LEFT_S)
            or warmth._presumed_reaped(app, DEFAULT_SHAPE, rt) is not None):
        return _no_block("the compute block has been idle for a while or is at its end, so it may be gone. If it is "
                         "up, any command there (run_shell) says so, and the transfer can follow it")
    return None


async def _answer(app: AppCtx, rt: ShapeRuntime, block: Block, fut: Any) -> dict[str, Any]:
    """The answer of a task that is out, waited for at most ANSWER_S; its count handed back. One with no answer by then,
    or whose call was cancelled, stays counted for a while (`_counted_until`)."""
    left_out = False
    try:
        got = await wait_result(fut, ANSWER_S)
    except asyncio.CancelledError:
        left_out = _leave_out(app, rt, block, fut)
        raise
    except Exception as exc:
        if not fut.done():
            left_out = _leave_out(app, rt, block, fut)
            why = f"no answer came within {ANSWER_S:.0f} s"
        else:
            if stream_broke(fut) and callable(renew := getattr(rt.runner, "renew", None)):
                renew("the result stream failed on this machine's side", fut)
            why = f"{type(exc).__name__}: {str(exc)[:300]}"
        raise _NotDone("failed", "no_answer", (
            f"The transfer was sent, but what became of it is not known ({why}). It may still arrive: look at the "
            "destination before you send it again.")) from exc
    finally:
        if not left_out:
            commands._hand_back(rt, block)
    if not isinstance(got, dict):
        raise _NotDone("failed", "error", "The facility's answer was not one of transfer_file's.")
    return got


def _leave_out(app: AppCtx, rt: ShapeRuntime, block: Block, fut: Any) -> bool:
    return app.reconciler.start_or_none("transfer", _counted_until(rt, block, fut),
                                        context=sched_channel.detached_context()) is not None


async def _counted_until(rt: ShapeRuntime, block: Block, fut: Any) -> None:
    """A transfer that its call no longer waits for: work on its shape until it answers, for at most LEFT_OUT_S."""
    try:
        await wait_result(fut, LEFT_OUT_S)
    except Exception:  # noqa: BLE001 - nobody reads it: it answered, or it is given up
        pass
    finally:
        commands._hand_back(rt, block)

