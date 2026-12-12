"""The `facility-status` branch: an ORPHAN branch (no code history, never merged) that holds the results, worked on in
a worktree of its own that the runner creates and reuses — never the checkout the runner runs from.

- `prepare` (before the sweep, so a git problem stops it before any connect): the runner's own worktree registration,
  if its folder was removed, is dropped (that one alone: never a repo-wide prune, which would touch the maintainer's
  other worktrees); then the worktree, made or reused, cleaned of anything uncommitted.
- `sync` (before the commit): ORIGIN IS THE SOURCE OF TRUTH (review round 2). The worktree is reset to origin's
  branch and the runner puts only this sweep's results on top, so the commit always fast-forwards origin's (the daily
  re-colour may have pushed meanwhile) and a result removed there by hand stays removed. Local commits origin does not
  have (sweeps run without `--push`) are set aside, and said: their results come back only by an explicit `--apply`
  of their kept file. Never a force-push.
- `commit`, and `push` only with `--push`.
"""
from __future__ import annotations

import json
import os
import subprocess
from pathlib import Path
from typing import Any

from live import status

BRANCH = "facility-status"
REMOTE_REF = f"refs/remotes/origin/{BRANCH}"


class BranchError(RuntimeError):
    pass


def _git(cwd: Path, *args: str, check: bool = True) -> subprocess.CompletedProcess[str]:
    """git, never prompting on the terminal for credentials (GIT_TERMINAL_PROMPT=0): a push that needs the maintainer
    fails fast, and the runner says how to publish later (review round 4). It runs with the terminal as the
    maintainer has it (never inside the runner's Ctrl-C watcher), so an ssh passphrase or a pinentry still asks."""
    env = {**os.environ, "GIT_TERMINAL_PROMPT": "0"}
    out = subprocess.run(["git", *args], cwd=cwd, capture_output=True, text=True, check=False, env=env)
    if check and out.returncode != 0:
        raise BranchError(f"git {' '.join(args)} failed in {cwd}: {(out.stderr or out.stdout).strip()[-400:]}")
    return out


def _has(cwd: Path, ref: str) -> bool:
    return _git(cwd, "rev-parse", "--verify", "--quiet", ref, check=False).returncode == 0


def _fetch(repo: Path) -> bool:
    """origin's branch into REMOTE_REF; False when origin has none yet (the first sweep makes it)."""
    _git(repo, "fetch", "--quiet", "origin", f"+refs/heads/{BRANCH}:{REMOTE_REF}", check=False)
    return _has(repo, REMOTE_REF)


def _registered(repo: Path, wt: Path) -> bool:
    """Whether git still registers a worktree at `wt` (the runner's own path)."""
    listed = _git(repo, "worktree", "list", "--porcelain").stdout.splitlines()
    want = wt.resolve()
    return any(ln.startswith("worktree ") and Path(ln[len("worktree "):]).resolve() == want for ln in listed)


def prepare(repo: Path, wt: Path, *, fetch: bool = True) -> Path:
    """The branch's worktree at `wt`, clean (nothing uncommitted). Made the first time: from origin's branch when there
    is one, else as an orphan holding only its README. BranchError for anything git refuses."""
    if not wt.exists() and _registered(repo, wt):   # its folder removed (a reset of the runner's dir): this one only
        _git(repo, "worktree", "remove", "--force", str(wt))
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


def sync(repo: Path, wt: Path, *, fetch: bool = True) -> int:
    """The worktree reset to origin's branch, when origin has one: the base the runner puts this sweep's results on.
    Returns how many local commits origin does not have were set aside (0 when none, or when origin has no branch
    yet: then the local branch, the only copy, is the base)."""
    if not (fetch and _fetch(repo)):
        return 0
    ahead = 0
    if _has(wt, "HEAD"):
        out = _git(wt, "rev-list", "--count", f"{REMOTE_REF}..HEAD", check=False)
        ahead = int(out.stdout.strip() or 0) if out.returncode == 0 else 0
    _git(wt, "reset", "--quiet", "--hard", REMOTE_REF)
    _git(wt, "clean", "-f", "-d", "-q")
    return ahead


def origin_docs(repo: Path) -> list[dict[str, Any]] | None:
    """origin's facility documents as last fetched (read-only: no fetch, no worktree), or None when origin has no
    branch (as far as this clone knows)."""
    if not _has(repo, REMOTE_REF):
        return None
    listed = _git(repo, "ls-tree", "--name-only", f"{REMOTE_REF}:{status.FACILITIES_DIR}", check=False)
    docs = []
    for name in listed.stdout.split() if listed.returncode == 0 else []:
        if name.endswith(".json"):
            shown = _git(repo, "show", f"{REMOTE_REF}:{status.FACILITIES_DIR}/{name}", check=False)
            try:
                docs.append(json.loads(shown.stdout))
            except ValueError:
                continue
    return docs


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
