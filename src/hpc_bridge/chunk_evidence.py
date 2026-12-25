"""What a chunk of a batch's rows left behind, and what that proves of each row.

A chunk's own output has a result line for every row it ran. When that output is cut short, or its block died before
the chunk was done, the rows' files answer instead: every attempt has a directory of its own on the facility's shared
disk (row_wrapper.sh), made when it starts, and its exit code is written there when it ends. So of a chunk that runs
no more, a row is one of three things:

- its exit code is there: it ran to its end, and its report is put together from its files;
- it has no directory: it never started, and goes back to the backlog;
- it has a directory and no exit code: it was cut off, and is lost, once the job that ran it is over.

What the rows left decides on its own: the directory of the block that ran them may be gone (a purge, a tidy-up), and
only adds to it. But a missing directory proves something only where the disk is there to say so: the batch's `tasks`,
where every row that starts makes its directory, or the block's own directory can be listed. Where neither can, a row
that left nothing is not judged.

`read` asks the login node for the files of several chunks in one task; `account` draws the conclusion and is a plain
function of what was read."""

from __future__ import annotations

import asyncio
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

from . import node_install, node_job, row_engine, sched_channel, stewards, warmth
from .context import AppCtx
from .pool_backend import Answer, NearEnd, RowRef

CHUNKS_A_READ = 16                 # chunks one login task reads the files of
READ_MAX_BYTES = 4_000_000         # ...and the most it brings back: what is left over comes with the next read
NO_DISK = "neither the batch's directory nor its block's is there"


@dataclass(frozen=True)
class Ask:
    """One chunk to read of: its key, its job's directory, and each row's attempt directory."""

    key: str
    job_dir: str
    rows: Mapping[RowRef, str]


@dataclass(frozen=True)
class RowFiles:
    """What one attempt left. `state`: "none" (it has no directory), "started" (no exit code), "over", or "unknown" (it
    has no directory where nothing says that the disk is there). `job`: the scheduler's id of the job that ran it, where
    it says one. `line`: its result line, put together from its files; "" where its chunk's output has one."""

    state: str
    job: str | None = None
    line: str = ""


@dataclass(frozen=True)
class ChunkFiles:
    """What one chunk left. `text`: the result lines of its output. `taken`: the node has a trace of the chunk.
    `unread`: why something of it could not be read; its rows are not all told then."""

    text: str = ""
    taken: bool = False
    rows: Mapping[RowRef, RowFiles] = field(default_factory=dict)
    unread: str | None = None


def attempt_dir(results_dir: str, row: RowRef) -> str:
    """Where row_wrapper.sh keeps this attempt (`results_dir`: the batch's results_dir as it was given)."""
    return f"{row_engine.batch_dir(results_dir, row.batch_id)}/tasks/{row.idx}/attempt-{row.attempt}"


def chunk_files(chunks: list, max_bytes: int) -> list:
    """On the login node (a function task, sent as its source: self-contained). For each {"key", "dir", "rows": [[index,
    attempt, directory], …]}: {"text", "taken", "rows": [{"state", "job", "line"}, …]}; {"error"} where a row's
    directory cannot be listed though it may be there; {"later": true} once `max_bytes` is reached. A row whose result
    is in the chunk's output is told from there: its directory is not read."""
    import base64
    import glob
    import json
    import os

    def text_of(path: str, last: int = 0) -> bytes:
        try:
            with open(path, "rb") as fh:
                if last:
                    fh.seek(max(0, os.fstat(fh.fileno()).st_size - last))
                return fh.read()
        except OSError:
            return b""

    def lists(path: str) -> bool:   # NFS: what is looked up in a directory listed just now is not a stale answer
        try:
            os.listdir(path)
        except OSError:
            return False
        return True

    def number(raw: bytes) -> object:
        word = raw.decode("ascii", "replace").strip()
        return int(word) if word.isdigit() else None

    def results(text: str) -> dict:   # by (index, attempt), as row_engine.parse_chunk reads them
        found = {}
        for line in text.splitlines():
            if line.startswith("HPCB_RESULT "):
                try:
                    d = json.loads(line[len("HPCB_RESULT "):])
                except ValueError:
                    continue
                if isinstance(d, dict) and not d.get("duplicate"):
                    at = d.get("index"), d.get("attempt")
                    if all(isinstance(n, int) for n in at):
                        found[at] = d
        return found

    def row(index: int, attempt: int, where: str, *, block: bool) -> dict:
        if (told := said.get((index, attempt))) is not None:
            return {"state": "over", "job": told.get("job")}
        where = os.path.expanduser(os.path.expandvars(where))
        batch = os.path.dirname(os.path.dirname(where))
        if batch not in there:
            there[batch] = lists(batch)
        try:
            names = set(os.listdir(where))
        except (FileNotFoundError, NotADirectoryError):
            return {"state": "none" if there[batch] or block else "unknown"}
        try:
            meta = json.loads(text_of(os.path.join(where, "meta.json")) or b"{}")
        except ValueError:
            meta = {}
        meta = meta if isinstance(meta, dict) else {}
        job = meta.get("job")
        code = number(text_of(os.path.join(where, "rc"))) if "rc" in names else None
        if code is None:
            return {"state": "started", "job": job}
        why = text_of(os.path.join(where, ".why")).decode("ascii", "replace").strip()
        got = {"index": index, "attempt": attempt, "job": job, "host": meta.get("host"), "started": meta.get("start"),
               "ended": os.path.getmtime(os.path.join(where, "rc")), "rc": code, "why": why}
        if "stdout" in names:
            path = os.path.join(where, "stdout")
            tail = text_of(os.path.join(where, ".stdout.tail")) or text_of(path, 4096)
            err = text_of(os.path.join(where, ".stderr.tail")) or text_of(os.path.join(where, "stderr"), 1024)
            got.update({"stdout_path": path, "stdout_bytes": os.path.getsize(path),
                        "truncated": bool(number(text_of(os.path.join(where, ".stdout.dropped")))),
                        "tail_b64": base64.b64encode(tail[-4096:]).decode(),
                        "stderr_tail_b64": base64.b64encode(err[-1024:]).decode(),
                        "peak_rss_kb": number(text_of(os.path.join(where, ".peak")))})
        else:   # the wrapper ended it before its command: cancelled, no slot, no space
            got.update({"ran": False, "cancelled": code == 143, "slot_busy": code == 76, "no_space": code == 75})
        return {"state": "over", "job": job, "line": "HPCB_RESULT " + json.dumps(got)}

    answers: list = []
    there: dict = {}   # each batch's `tasks` directory: can it be listed?
    spent = 0
    for c in chunks:
        if spent >= max_bytes:
            answers.append({"later": True})
            continue
        block = lists(os.path.join(c["dir"], "counterparts"))
        out = os.path.join(c["dir"], "chunks", c["key"] + ".out")
        here = os.path.join(c["dir"], "node0", c["key"])
        lists(os.path.dirname(out))
        paths = [out] if os.path.exists(out) else sorted(glob.glob(os.path.join(glob.escape(here), "*.out")))
        lines = [line for p in paths for line in text_of(p).splitlines() if line.startswith(b"HPCB_")]
        text = b"\n".join(lines).decode("utf-8", "replace")
        said = results(text)
        try:
            got: dict = {"text": text,
                         "taken": bool(paths) or os.path.isdir(here), "rows": [row(*r, block=block) for r in c["rows"]]}
        except OSError as exc:
            answers.append({"error": exc.strerror or type(exc).__name__})
            continue
        spent += len(json.dumps(got))
        answers.append(got)
    return answers


async def read(app: AppCtx, asks: Sequence[Ask]) -> dict[str, ChunkFiles]:
    """The files of these chunks, by key, over the login shape. A chunk that is not in the answer was not looked at,
    there being too much for one task: ask again. NoAnswer where the login shape gave none, or no endpoint is bound,
    or not the one this call is for: none is stood up for it."""
    asks = asks[:CHUNKS_A_READ]
    if not asks:
        return {}
    if (moved := sched_channel.call_changed(app)) is not None:
        raise node_job.NoAnswer(str(moved))
    if not sched_channel._can_reach(app):
        raise node_job.NoAnswer("no login shape is bound here")
    sent = [{"key": a.key, "dir": a.job_dir, "rows": [[r.idx, r.attempt, path] for r, path in a.rows.items()]}
            for a in asks]
    try:
        fut = warmth._runner_for(app, "login").submit_function(chunk_files, sent, READ_MAX_BYTES)
        got: list[dict[str, Any]] = await asyncio.to_thread(fut.result, node_install.UPLOAD_S)
    except Exception as exc:
        raise node_job.NoAnswer(stewards._why(exc)) from exc
    found: dict[str, ChunkFiles] = {}
    for a, g in zip(asks, got, strict=True):
        if "rows" in g:
            rows = {r: RowFiles(str(f["state"]), str(f["job"]) if f.get("job") else None, str(f.get("line") or ""))
                    for r, f in zip(a.rows, g["rows"], strict=True)}
            found[a.key] = ChunkFiles(str(g["text"]), bool(g["taken"]), rows,
                                      NO_DISK if any(f.state == "unknown" for f in rows.values()) else None)
        elif "error" in g:
            found[a.key] = ChunkFiles(unread=str(g["error"]))
    return found


def _key(job: str | None) -> str:
    """A scheduler job id without its server: `12.pbs` and `12` are one job."""
    return str(job or "").split(".", 1)[0]


def same_job(a: str | None, b: str | None) -> bool:
    return bool(_key(a)) and _key(a) == _key(b)


def account(key: str, rows: Sequence[RowRef], text: str, files: ChunkFiles | None,
            is_over: Callable[[str], bool], *, sure: bool = True, cancelled: bool = False,
            outlived: bool = False) -> Answer | None:
    """The answer of a chunk that runs no more, for all of `rows`; None while that cannot be told yet. `text`: its
    output, as far as it came; `files`: what it left, None when that was not read. `is_over`: does this scheduler job
    run no more? A row two copies of the chunk were sent for may be another job's: it is judged once that one is over.
    `sure` False: the chunk may still run, or its last files may not be here yet, so a missing directory or a missing
    exit code proves nothing. `cancelled`: the user's cancel ended it, so a row that was cut off is not `lost`.
    `outlived`: its block ran on after it, so it was not the block's end that cut a row off."""
    got = row_engine.parse_chunk(text if files is None else f"{text}\n{files.text}")
    if got.failed and not got.reports and not got.unstarted:
        return Answer(key=key, error=f"the chunk could not run: {got.failed}")
    ours = {(r.idx, r.attempt): r for r in rows}
    reports = {(rep.index, rep.attempt): rep for rep in got.reports
               if not rep.duplicate and (rep.index, rep.attempt) in ours}
    unstarted = {i for i in got.unstarted if any(i == r.idx for r in rows)}
    cut_off = False
    for at, row in ours.items():
        if at in reports or row.idx in unstarted:
            continue
        left = files.rows.get(row) if files is not None else None
        if left is None or left.state == "unknown" or (left.state != "over" and not sure):
            return None
        if left.state == "none":
            unstarted.add(row.idx)
        elif left.state == "over":
            rep = row_engine.parse_result(left.line)
            if rep is None:
                return None
            reports[at] = rep
        elif left.job and not is_over(left.job):
            return None
        elif cancelled:
            unstarted.add(row.idx)
        else:
            cut_off = True
    near = NearEnd(got.late_job, max(0.0, float(got.late_left or 0))) if got.late else None
    error = ("it was killed on its node, whose block ran on" if outlived else "its block ended before it did"
             ) + ": it started, and left no exit code"
    return Answer(key=key, reports=list(reports.values()), unstarted=sorted(unstarted), near_end=near,
                  error=error if cut_off else None, lost=cut_off, outlived=cut_off and outlived)
