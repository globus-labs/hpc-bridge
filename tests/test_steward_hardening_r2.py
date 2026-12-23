"""Steward hardening, review round 2 of PR #400 (vault `Planned/Stewards.md` §17). Written failing first, on 6e15326;
the reviewer's repros (rev400b: R1, R2, R3, R5 failed there) are turned around here.

1. "Whole" trusted `.ready` alone: a build that lost its files (a prune cut short after `bin/` went, or a concurrent
   install's prune deleting a build in progress, which uv then half recreates and exits 0) was switched to, answered
   READY, and was never built again. Now a build is whole only with its marker AND an executable `bin/python`, checked
   on the link (so a broken build heals) and on this build's own directory (before building, and again before the
   switch); a prune removes a build's `.ready` before the rest; and it never touches a build in progress.
2. A third build deleted the build a running steward was pinned to (the prune kept only the current one and the one
   before). Now a build is pruned only once it has been out of use for KEEP_BUILD_DAYS (its `.ready` is touched when
   the link switches away from it).
3. A mailbox made reset the breaker's count but not its cool-down: it now closes it, as before round 1.

The install's shell runs under this machine's bash, or the Linux image's (tests/test_steward_hardening.py's `_sh`).
"""
from __future__ import annotations

import os
import shutil
import time
from pathlib import Path

import pytest

from hpc_bridge import node_install, stewards
from tests.support import node_home
from tests.test_steward_hardening import (  # noqa: F401 - `no_login` and `on`: fixtures, by name
    LINUX_IMAGE,
    NH,
    _place,
    _sh,
    no_login,
    on,
)
from tests.test_steward_hardening_r1 import _UV, _as_an_older_version_left_it, _calls, _home, _install, _other_build

pytestmark = [pytest.mark.skipif(shutil.which("bash") is None and not LINUX_IMAGE, reason="needs bash")]
DAY = 86400.0


def _builds(d: Path) -> list[str]:
    return sorted(p.name for p in d.glob("venv-*"))


def _age(path: Path, days: float) -> None:
    t = time.time() - days * DAY
    os.utime(path, (t, t))


# ---- 1. whole: its marker AND its python ------------------------------------------------------------------------------

def test_a_marker_without_its_venv_is_never_switched_to_and_heals(tmp_path, monkeypatch):
    """The reviewer's R2: link → Y, X kept as the one before, X's `bin/` gone but its `.ready` left (an `rm -rf`
    cut short). Server X's next install must not switch to it as it is: it builds X again, and `venv/bin/python` —
    what every steward execs — is there."""
    home, env = _home(tmp_path)
    _, d = _as_an_older_version_left_it(home)
    _install(tmp_path, env)
    x, real = node_install.venv_dir(), node_install.constraints
    _other_build(monkeypatch, 1)
    _install(tmp_path, env)
    shutil.rmtree(d / x / "bin")
    monkeypatch.setattr(node_install, "constraints", real)
    n = len(_calls(home))
    assert "HPCB_CP_READY" in _install(tmp_path, env)
    assert os.readlink(d / "venv") == x and (d / "venv" / "bin" / "python").exists()
    assert len(_calls(home)) == n + 2                                     # built again: venv, pip


def test_a_link_to_a_build_that_lost_its_python_heals(tmp_path):
    home, env = _home(tmp_path)
    _, d = _as_an_older_version_left_it(home)
    _install(tmp_path, env)
    ((d / "venv").resolve() / "bin" / "python").unlink()                  # the build in use lost its python (never
                                                                          # through the link)
    assert "HPCB_CP_READY" in _install(tmp_path, env)
    assert (d / "venv" / "bin" / "python").exists()


def test_a_marker_without_its_python_is_not_ready_to_the_block_checks_either(tmp_path, monkeypatch):
    """node_install.home_ready (a small block's check) and counterpart.lay_down's `ready` read "whole" as the install
    does: a marker alone would let a small block take the home as ready, and its lay-down would build in it."""
    from hpc_bridge import counterpart

    monkeypatch.setenv("HOME", str(tmp_path))
    for k in ("SLURM_JOB_ID", "PBS_JOBID"):
        monkeypatch.delenv(k, raising=False)
    tag = node_install.venv_tag()
    (node_home.whole_venv(tmp_path).resolve() / "bin" / "python").unlink()
    assert node_install.home_ready(NH, tag) == {"ready": False}
    assert counterpart.lay_down(NH, {}, cmd="true", tag=tag)["install"] == "started"


# a stub uv slow to install into a build marked `~/slow-<its directory>` (an install still under way)
_SLOW_UV = _UV.replace(
    "  pip)\n",
    "  pip)\n"
    "    for a in \"$@\"; do case \"$a\" in */bin/python) b=\"${a%/bin/python}\";; esac; done\n"
    "    [ -e \"$HOME/slow-${b##*/}\" ] && sleep 4\n",
)


@pytest.mark.slow
def test_two_installs_of_other_builds_at_once_never_leave_venv_without_its_python(tmp_path, monkeypatch):
    """The reviewer's R3: the lock gave way (`flock -w` timed out: the login shape never kills the first install), so
    install B runs while A still builds. B's prune must leave A's build in progress alone, and whichever finishes, the
    link names a whole build — and A's next install answers READY over a whole one."""
    home, env = _home(tmp_path)
    _, d = _as_an_older_version_left_it(home)
    stubs = tmp_path / "stubs"
    (stubs / "uv").write_text(_SLOW_UV)
    (stubs / "flock").write_text("#!/bin/sh\nexit 1\n")
    (stubs / "flock").chmod(0o755)
    root = tmp_path.resolve()
    cmds = []
    for n in (1, 2):
        _other_build(monkeypatch, n)
        node_home.stage(home)
        (root / f"{n}.sh").write_text(node_install.install_cmd({"exchange": "https://exchange.example.invalid"}))
        cmds.append((root / f"{n}.sh", node_install.venv_dir()))
    (home / f"slow-{cmds[0][1]}").write_text("")
    out = _sh(f'bash {cmds[0][0]} > {root}/a.out 2>&1 & sleep 1.5; bash {cmds[1][0]}; wait; cat {root}/a.out',
              env, root)
    assert out.count("HPCB_CP_READY") == 2, out                          # neither pruned the other's build
    assert set(_builds(d)) >= {cmds[0][1], cmds[1][1]}
    assert (d / "venv" / "bin" / "python").exists()
    assert "HPCB_CP_READY" in _sh(f"bash {cmds[0][0]}", env, root)
    assert os.readlink(d / "venv") == cmds[0][1] and (d / "venv" / "bin" / "python").exists()


# ---- 2. a build out of use is kept KEEP_BUILD_DAYS ----------------------------------------------------------------------

def test_a_third_build_keeps_a_build_a_running_steward_may_be_pinned_to(tmp_path, monkeypatch):
    """The reviewer's R1: X, then Y, then Z. A steward (or the node's shared process) started under X runs on, pinned
    to venv-X: X stays until it has been out of use KEEP_BUILD_DAYS."""
    assert node_install.KEEP_BUILD_DAYS == 7
    home, env = _home(tmp_path)
    _, d = _as_an_older_version_left_it(home)
    builds = []
    for n in (1, 2, 3):
        _other_build(monkeypatch, n)
        assert "HPCB_CP_READY" in _install(tmp_path, env)
        builds.append(node_install.venv_dir())
    assert set(builds) <= set(_builds(d)) and (d / "venv-0").exists()   # nothing out of use for a week yet


def test_a_build_out_of_use_for_a_week_is_pruned_by_a_later_switch(tmp_path, monkeypatch):
    home, env = _home(tmp_path)
    _, d = _as_an_older_version_left_it(home)
    builds = []
    for n in (1, 2, 3):
        _other_build(monkeypatch, n)
        _install(tmp_path, env)
        builds.append(node_install.venv_dir())
    _age(d / builds[0] / ".ready", node_install.KEEP_BUILD_DAYS + 1)    # out of use since the second build
    _age(d / "venv-0" / ".ready", node_install.KEEP_BUILD_DAYS + 1)
    _other_build(monkeypatch, 4)
    assert "HPCB_CP_READY" in _install(tmp_path, env)
    assert _builds(d) == sorted([builds[1], builds[2], node_install.venv_dir()])


def test_the_switch_marks_when_the_build_before_went_out_of_use(tmp_path, monkeypatch):
    """A build's age is counted from when the link left it, not from when it was built: a build in use for a month,
    replaced today, is kept another KEEP_BUILD_DAYS."""
    home, env = _home(tmp_path)
    _, d = _as_an_older_version_left_it(home)
    _install(tmp_path, env)
    x = node_install.venv_dir()
    _age(d / x / ".ready", 30)                                            # built a month ago, in use since
    _other_build(monkeypatch, 1)
    _install(tmp_path, env)
    _other_build(monkeypatch, 2)
    _install(tmp_path, env)
    assert x in _builds(d) and time.time() - (d / x / ".ready").stat().st_mtime < DAY


def test_a_build_in_progress_is_never_pruned_and_an_abandoned_one_is(tmp_path, monkeypatch):
    """A directory with no `.ready` is a build under way (another install's), or one abandoned: left alone while it
    changed within KEEP_BUILD_DAYS, pruned after."""
    home, env = _home(tmp_path)
    _, d = _as_an_older_version_left_it(home)
    (d / "venv-0000000000aa" / "bin").mkdir(parents=True)                 # under way: just made
    (d / "venv-0000000000bb" / "bin").mkdir(parents=True)                 # abandoned a week and a day ago
    _age(d / "venv-0000000000bb", node_install.KEEP_BUILD_DAYS + 1)
    _install(tmp_path, env)
    assert (d / "venv-0000000000aa").exists() and not (d / "venv-0000000000bb").exists()


# a stub rm whose `rm -rf` of a build fails (a prune cut short); everything else is the system's own rm
_RM = r"""#!/bin/sh
case "$*" in "-rf "*/venv-0) echo "rm: cut short" >&2; exit 1;; esac
exec /bin/rm "$@"
"""


def test_a_prune_cut_short_never_leaves_a_build_marked_whole(tmp_path, monkeypatch):
    home, env = _home(tmp_path)
    _, d = _as_an_older_version_left_it(home)
    _install(tmp_path, env)
    _other_build(monkeypatch, 1)
    _install(tmp_path, env)                                               # venv-0 now two back
    _age(d / "venv-0" / ".ready", node_install.KEEP_BUILD_DAYS + 1)
    (tmp_path / "stubs" / "rm").write_text(_RM)
    (tmp_path / "stubs" / "rm").chmod(0o755)
    _other_build(monkeypatch, 2)
    _install(tmp_path, env)
    assert (d / "venv-0").exists() and not (d / "venv-0" / ".ready").exists()   # its marker went first


@pytest.mark.skipif(not LINUX_IMAGE, reason="dash: in HPCB_TEST_LINUX_IMAGE")
def test_the_whole_install_runs_under_dash(tmp_path):
    """A compute node with no bash runs the lay-down's install under /bin/sh (counterpart.lay_down)."""
    home, env = _home(tmp_path)
    _, d = _as_an_older_version_left_it(home)
    root = tmp_path.resolve()
    node_home.stage(home)
    (root / "a.sh").write_text(node_install.install_cmd({"exchange": "https://exchange.example.invalid"}))
    assert "HPCB_CP_READY" in _sh(f"dash {root}/a.sh", env, root)
    assert os.readlink(d / "venv") == node_install.venv_dir() and (d / "venv" / "bin" / "python").exists()


# ---- 3. a mailbox made closes the breaker -------------------------------------------------------------------------------

async def test_a_mailbox_made_closes_an_open_breaker(on):  # noqa: F811
    """The reviewer's R5: a placement that passed `_breaker_open` before three others failed and opened it, then got
    its mailbox — the breaker closes (count and cool-down), so the next placements try again."""
    await _place(on, "job-0000000000w0")
    loc = stewards.local(on.app)
    loc.exchange_failures = stewards.BREAKER_FAILURES
    loc.exchange_skip_until = stewards._now() + stewards.BREAKER_COOL_S
    assert await stewards._new_mailbox(on.app, "job", stewards.CALL_TIMEOUT_S)
    assert loc.exchange_failures == 0 and not stewards._breaker_open(on.app)
    assert (await _place(on, "job-0000000000a1")).mailbox is not None
