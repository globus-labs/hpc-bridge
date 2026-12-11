"""The `facility-status` branch: an ORPHAN branch (no code history, never merged) that holds the results, worked on in
a worktree of its own that the runner creates and reuses — never the checkout the runner runs from.

- `prepare` (before the sweep, so a git problem stops it before any connect): `git worktree prune` first (a worktree
  whose folder was removed is still registered), then the worktree, made or reused, cleaned of anything uncommitted.
- `sync` (before the commit): this worktree's own documents are read (an unpushed sweep's included), then the worktree
  is reset to origin's branch. The runner rebuilds every public file from both sides' results and its own, so its
  commit always fast-forwards origin's — the daily re-colour may have pushed meanwhile. Never a force-push.
- `commit`, and `push` only with `--push`.
"""
from __future__ import annotations

import subprocess
from pathlib import Path
from typing import Any

from live import status

BRANCH = "facility-status"
REMOTE_REF = f"refs/remotes/origin/{BRANCH}"


class BranchError(RuntimeError):
    pass


def _git(cwd: Path, *args: str, check: bool = True) -> subprocess.CompletedProcess[str]:
    out = subprocess.run(["git", *args], cwd=cwd, capture_output=True, text=True, check=False)
    if check and out.returncode != 0:
        raise BranchError(f"git {' '.join(args)} failed in {cwd}: {(out.stderr or out.stdout).strip()[-400:]}")
    return out


def _has(cwd: Path, ref: str) -> bool:
    return _git(cwd, "rev-parse", "--verify", "--quiet", ref, check=False).returncode == 0


def _fetch(repo: Path) -> bool:
    """origin's branch into REMOTE_REF; False when origin has none yet (the first sweep makes it)."""
    _git(repo, "fetch", "--quiet", "origin", f"+refs/heads/{BRANCH}:{REMOTE_REF}", check=False)
    return _has(repo, REMOTE_REF)


def prepare(repo: Path, wt: Path, *, fetch: bool = True) -> Path:
    """The branch's worktree at `wt`, clean (nothing uncommitted). Made the first time: from origin's branch when there
    is one, else as an orphan holding only its README. BranchError for anything git refuses."""
    _git(repo, "worktree", "prune")
    remote = _fetch(repo) if fetch else False
    if wt.exists():
        head = _git(wt, "symbolic-ref", "--quiet", "--short", "HEAD", check=False).stdout.strip()   # unborn too
        if head != BRANCH:
            raise BranchError(f"{wt} is not a worktree of {BRANCH} (it is on {head!r}): move it away")
    elif _has(repo, f"refs/heads/{BRANCH}"):
        _git(repo, "worktree", "add", "--quiet", str(wt), BRANCH)
    elif remote:
        _git(repo, "worktree", "add", "--quiet", "-b", BRANCH, str(wt), REMOTE_REF)
    else:
        _git(repo, "worktree", "add", "--quiet", "--detach", str(wt), "HEAD")
        _git(wt, "checkout", "--quiet", "--orphan", BRANCH)
        if _git(wt, "ls-files").stdout.strip():   # the code checked out with it: none of it belongs here
            _git(wt, "rm", "-r", "-f", "--quiet", ".")
        (wt / "README.md").write_text(status.BRANCH_README, encoding="utf-8")
        return wt
    if _has(wt, "HEAD"):   # what an earlier run left uncommitted (a refused check, a failed commit) goes
        _git(wt, "reset", "--quiet", "--hard", "HEAD")
    _git(wt, "clean", "-f", "-d", "-q")
    return wt


def sync(repo: Path, wt: Path, *, fetch: bool = True) -> list[dict[str, Any]]:
    """This worktree's own facility documents (unpushed sweeps included), read before the worktree is reset to
    origin's branch, when origin has one. The caller merges them with origin's (`status.merge_docs`)."""
    mine = status.load_docs(wt)
    if fetch and _fetch(repo):
        _git(wt, "reset", "--quiet", "--hard", REMOTE_REF)
        _git(wt, "clean", "-f", "-d", "-q")
    return mine


def commit(wt: Path, message: str) -> bool:
    """Commit everything in the worktree. False when nothing changed (no empty commit)."""
    _git(wt, "add", "-A")
    if _git(wt, "diff", "--cached", "--quiet", check=False).returncode == 0:
        return False
    _git(wt, "commit", "--quiet", "-m", message)
    return True


def push(wt: Path) -> None:
    """A fast-forward of origin's branch (`sync` made it one), never forced."""
    _git(wt, "push", "--quiet", "origin", f"{BRANCH}:{BRANCH}")
