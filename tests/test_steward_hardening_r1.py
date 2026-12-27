"""Steward hardening, review round 1 of PR #400 (vault `Planned/Stewards.md` §17). Written failing first, on 83bd188;
the reviewer's repros (they passed there, showing each bug) are turned around here.

1. A rebuild deleted a working venv before building the new one (`rm -rf "$d/venv" && …`), while the home's `laid`
   marker — which a facility pool block's steward waits for, then execs `venv/bin/python` — still vouched for it; a
   rebuild that failed or was cut short left the home with no venv at all. Now each build has its own directory beside
   the others (`node_install.venv_dir()`: `venv-<12 hex of the tag>`), `venv` is a link switched to it only once it is
   whole, the node program (counterpart.py) is replaced only after that, and older builds are pruned keeping the
   current one and the one before. A failed build leaves the working venv and its node program as they were; two
   builds taking turns on one home switch the link and build nothing; a running steward keeps its own build's files
   (`counterpart.pin_venv`).
2. The breaker counted a mailbox call that ran out of the PLACEMENT's time (a slow credential write left it 0.1 s) as
   the exchange failing, and its count never decayed: three blips days apart opened it. Now only the exchange's own
   failure counts (the call raised, or timed out with its whole CALL_TIMEOUT_S), and a failure more than
   BREAKER_QUIET_S after the one before counts afresh.
3. The fake MEP profile's boot build is run, not grepped (in the Linux image, under HPCB_TEST_LINUX_IMAGE), and its
   constraints are copied by profile.py from the package (no symlink); the shipped and hashed files check out with LF.

The install's shell runs under this machine's bash, or the Linux image's (tests/test_steward_hardening.py's `_sh`).
"""
from __future__ import annotations

import asyncio
import os
import shutil
import subprocess
import sys
import time
from pathlib import Path

import pytest

from hpc_bridge import counterpart, node_install, stewards
from tests.support import node_home
from tests.test_steward_hardening import (  # noqa: F401 - `no_login` and `on`: fixtures, by name
    ARCH,
    HOUR,
    LINUX_IMAGE,
    NH,
    _hang,
    _place,
    _sh,
    no_login,
    on,
)
from tests.test_stewards import _settled

ROOT = Path(__file__).resolve().parent.parent
pytestmark = [pytest.mark.skipif(shutil.which("bash") is None and not LINUX_IMAGE, reason="needs bash")]
OLDER = "# an older node program\n"


# ---- 1. a build beside the working one, switched to only once it is whole --------------------------------------------

# a stub uv: `uv venv <dir>` makes <dir>/bin/python; `uv pip install` records what the facility home looks like DURING
# the build (the old venv's package, the home's `laid`, what `venv` is), then fails while ~/.pypi_down exists (PyPI
# unreachable) and otherwise marks the new venv's package
_UV = "#!/bin/sh\n" + node_home.UV_VERSION + r"""
d="$HOME/.hpc-bridge/counterpart"
printf '%s\n' "uv $*" >> "$HOME/uv.calls"
case "$1" in
  venv) mkdir -p "$2/bin" && printf '#!/bin/sh\nexit 0\n' > "$2/bin/python" && chmod 755 "$2/bin/python";;
  pip)
    { [ -e "$d/$(uname -m)/venv/lib/academy-old" ] && echo "old_venv=present" || echo "old_venv=gone"
      [ -e "$d/laid" ] && echo "home_laid=present" || echo "home_laid=gone"; } >> "$HOME/during.build"
    if [ -e "$HOME/.pypi_down" ]; then echo "error: Failed to fetch https://pypi.org/simple/academy-py/" >&2; exit 1; fi
    p=""; for a in "$@"; do [ "$p" = --python ] && mkdir -p "${a%/bin/python}/lib" && : > "${a%/bin/python}/lib/academy-new"; p="$a"; done;;
esac
exit 0
"""


def _home(tmp_path: Path) -> tuple[Path, dict[str, str]]:
    home = tmp_path / "home"
    home.mkdir()
    stubs = tmp_path / "stubs"
    stubs.mkdir()
    (stubs / "uv").write_text(_UV)
    (stubs / "uv").chmod(0o755)
    return home, {"HOME": str(home), "PATH": f"{stubs}:/usr/bin:/bin", "HPCB_PY": "/nonexistent"}


def _as_an_older_version_left_it(home: Path) -> tuple[Path, Path]:
    """A facility home as an older version left it: a WORKING venv (its build `venv-0`, the link to it, its package, a
    marker that names no build), an older node program, and the home's lay-down marker `laid` (every facility pool
    block's steward waits for it, then runs `node-python`: stewards.snippet). The home's directory, and its
    architecture's within it."""
    d = home / NH
    a = d / ARCH
    (a / "venv-0" / "lib").mkdir(parents=True)
    (a / "venv-0" / "lib" / "academy-old").write_text("")
    (a / "venv-0" / ".ready").write_text("")
    (a / "venv").symlink_to("venv-0")
    (d / "counterpart.py").write_text(OLDER)
    (d / stewards.LAID).write_text("")
    return d, a


def _install(tmp_path: Path, env: dict[str, str]) -> str:
    node_home.stage(Path(env["HOME"]))
    return _sh(node_install.install_cmd({"exchange": "https://exchange.example.invalid"}), env, tmp_path.resolve())


def _calls(home: Path) -> list[str]:
    f = home / "uv.calls"
    return f.read_text().splitlines() if f.exists() else []


def test_a_failed_rebuild_leaves_the_working_venv_and_its_node_program_as_they_were(tmp_path):
    """The reviewer's repro, turned around: the first install of this build after an older version's rebuilds,
    and PyPI is unreachable. The working venv is never touched — during the build or after — and the node program is
    not replaced, so the home's `laid` vouches for an install that is still whole and of one piece."""
    home, env = _home(tmp_path)
    d, a = _as_an_older_version_left_it(home)
    (home / ".pypi_down").write_text("")
    out = _install(tmp_path, env)
    assert "HPCB_CP_FAILED the counterpart venv" in out and "HPCB_CP_READY" not in out, out
    assert (home / "during.build").read_text().split() == ["old_venv=present", "home_laid=present"]
    assert (a / "venv" / "lib" / "academy-old").exists() and (a / "venv" / ".ready").read_text() == ""
    assert (d / "counterpart.py").read_text() == OLDER                   # never new code on the old venv
    assert (d / stewards.LAID).exists()


def test_a_rebuild_switches_only_once_the_new_venv_is_whole_and_keeps_the_one_before(tmp_path):
    home, env = _home(tmp_path)
    d, a = _as_an_older_version_left_it(home)
    out = _install(tmp_path, env)
    v = node_install.venv_dir()
    assert "HPCB_CP_READY" in out, out
    assert (home / "during.build").read_text().split() == ["old_venv=present", "home_laid=present"]
    assert os.readlink(a / "venv") == v                                  # the switch: a link to this build
    assert (a / "venv" / ".ready").read_text() == node_install.venv_tag() + "\n"
    assert (a / "venv" / "lib" / "academy-new").exists()
    assert (a / "venv-0" / "lib" / "academy-old").exists()               # the one before, kept
    assert (d / "counterpart.py").read_bytes() == node_install.shipped()   # replaced only after the venv
    out = _install(tmp_path, env)
    assert "HPCB_CP_READY" in out and [c.split()[1] for c in _calls(home)] == ["venv", "pip"], out   # idempotent


def _other_build(monkeypatch, n: int) -> None:
    """Another build of the venv: other constraints, so another tag and another directory."""
    text = node_install.constraints() + f"# another dependency set {n}\n".encode()
    monkeypatch.setattr(node_install, "constraints", lambda: text)


def test_a_further_build_prunes_all_but_the_current_one_and_the_one_before(tmp_path, monkeypatch):
    """…of the builds out of use for KEEP_BUILD_DAYS (review round 2: tests/test_steward_hardening_r2.py)."""
    home, env = _home(tmp_path)
    _d, a = _as_an_older_version_left_it(home)
    _install(tmp_path, env)
    first = node_install.venv_dir()
    t = time.time() - (node_install.KEEP_BUILD_DAYS + 1) * 86400
    os.utime(a / "venv-0" / ".ready", (t, t))                           # out of use a week and a day
    _other_build(monkeypatch, 1)
    out = _install(tmp_path, env)
    second = node_install.venv_dir()
    assert "HPCB_CP_READY" in out and second != first, out
    assert os.readlink(a / "venv") == second and (a / first / ".ready").exists()   # the one before: kept
    assert not (a / "venv-0").exists()                                    # two builds back: pruned
    assert sorted(p.name for p in a.glob("venv-*")) == sorted([first, second])


def test_two_builds_taking_turns_on_one_home_switch_and_build_nothing(tmp_path, monkeypatch):
    """Two server versions sharing a facility home (the reviewer's P6): each install switches the link to its own
    build, which is still there, and builds nothing — neither deletes the other's venv."""
    home, env = _home(tmp_path)
    _d, a = _as_an_older_version_left_it(home)
    _install(tmp_path, env)
    first, real = node_install.venv_dir(), node_install.constraints
    _other_build(monkeypatch, 1)
    _install(tmp_path, env)
    second, n = node_install.venv_dir(), len(_calls(home))
    for want, build in ((first, real), (second, node_install.constraints), (first, real)):
        monkeypatch.setattr(node_install, "constraints", build)
        assert "HPCB_CP_READY" in _install(tmp_path, env)
        assert os.readlink(a / "venv") == want and len(_calls(home)) == n    # switched; nothing built


def test_a_build_cut_short_is_built_again_while_the_current_one_stays(tmp_path):
    home, env = _home(tmp_path)
    _d, a = _as_an_older_version_left_it(home)
    v = node_install.venv_dir()
    (a / v / "bin").mkdir(parents=True)
    (a / v / "half-built").write_text("")                                # no `.ready`: an idle release cut it short
    (home / ".pypi_down").write_text("")
    assert "HPCB_CP_FAILED" in _install(tmp_path, env)
    assert os.readlink(a / "venv") == "venv-0" and (a / "venv" / "lib" / "academy-old").exists()
    (home / ".pypi_down").unlink()
    assert "HPCB_CP_READY" in _install(tmp_path, env)
    assert os.readlink(a / "venv") == v and not (a / v / "half-built").exists()


def test_a_running_steward_keeps_its_own_builds_files_after_a_switch(tmp_path):
    """Python reaches a venv's packages through the `venv` link (sys.prefix is the link's path): a switch would hand a
    running process's later imports another build's files. `counterpart.pin_venv`, first in its main(), pins them to the
    build the link named at its start."""
    root = tmp_path.resolve()
    (root / "cp").mkdir()
    shutil.copy(counterpart.__file__, root / "cp" / "counterpart.py")
    probe = ("import os, sys; sys.path.insert(0, 'cp'); import counterpart; "
             "counterpart.pin_venv() if sys.argv[1] == 'pin' else None; "
             "os.symlink('venv-b', 'venv.new'); os.replace('venv.new', 'venv'); "   # an install switches it meanwhile
             "import marker_mod; print('X', marker_mod.X)")
    cmd = (f'set -e; cd "{root}"; "$PY" -m venv --without-pip venv-a; "$PY" -m venv --without-pip venv-b; '
           'a=$(echo venv-a/lib/python3*/site-packages); echo X=1 > "$a/marker_mod.py"; '
           'echo X=2 > "${a/venv-a/venv-b}/marker_mod.py"; '
           f"for m in loose pin; do ln -sfn venv-a venv; venv/bin/python -c \"{probe}\" $m; done")
    out = _sh(cmd, {"PY": "python3" if LINUX_IMAGE else sys.executable, "PATH": "/usr/bin:/bin"}, root)
    assert out.split() == ["X", "2", "X", "1"], out   # unpinned: the new build's file; pinned: its own


# ---- 2. the breaker counts only the exchange's own failure, in a row ---------------------------------------------------

@pytest.mark.slow
async def test_a_mailbox_call_cut_short_after_a_slow_install_counts_nothing(on, monkeypatch):  # noqa: F811
    """A healthy exchange (1.5 s a mailbox) after an install that leaves the call 1 s of the placement's budget: that is
    the placement's time running out, not the exchange failing. One failure short of the breaker's limit it stays
    closed, and the next placement, whose install is quick again, gets its mailbox."""
    assert (await _place(on, "job-0000000000w0")).mailbox is not None    # warm: the install done, as in use
    on.exchange.mailbox_fails = "a blip"
    for i in range(stewards.BREAKER_FAILURES - 1):
        assert (await _place(on, f"job-00000000000{i}")).why_none == "mailbox"
    on.exchange.mailbox_fails = None
    monkeypatch.setattr(stewards, "PLACE_BUDGET_S", 2.8)                 # (30 s in use; the shape is the same)
    install, made_by = stewards._install, on.exchange.new_mailbox

    async def slow_install(app, deadline):
        await asyncio.sleep(deadline - time.monotonic() - 1.0)
        return await install(app, deadline)

    async def healthy(kind: str = "swarm") -> str:
        await asyncio.sleep(1.5)
        return made_by(kind)

    on.exchange.new_mailbox = healthy
    monkeypatch.setattr(stewards, "_install", slow_install)
    assert (await _place(on, "job-0000000000a1")).why_none == "mailbox"
    await _settled(on.app)                                               # (the call's own task may end just after it)
    assert stewards.local(on.app).exchange_failures == stewards.BREAKER_FAILURES - 1
    monkeypatch.setattr(stewards, "_install", install)
    got = await _place(on, "job-0000000000a2")
    assert got.mailbox is not None and stewards.local(on.app).exchange_failures == 0, got


@pytest.mark.slow
async def test_a_placement_whose_own_budget_ends_at_the_mailbox_counts_nothing(on, monkeypatch):  # noqa: F811
    """An exchange that hangs, but a placement budget shorter than CALL_TIMEOUT_S: every mailbox call is cut by the
    placement's own time, never given its whole call — so nothing is counted, and every placement still tries."""
    await _place(on, "job-0000000000w0")
    calls = _hang(on)
    # well under CALL_TIMEOUT_S (10 s), yet room for the steps before the mailbox on a loaded CI runner: at 0.3 s the
    # budget once ran out in the install step there (`install_failed`, py3.11/ubuntu-latest, train C)
    monkeypatch.setattr(stewards, "PLACE_BUDGET_S", 2.0)
    for i in range(stewards.BREAKER_FAILURES + 1):
        assert (await _place(on, f"job-00000000000{i}")).why_none == "mailbox"
    assert len(calls) == stewards.BREAKER_FAILURES + 1 and stewards.local(on.app).exchange_failures == 0


async def test_blips_further_apart_than_the_quiet_spell_never_add_up(on, monkeypatch):  # noqa: F811
    """The reviewer's P4, turned around: three one-off failures, days apart (placements between them never reaching
    the exchange), are not "in a row": a failure more than BREAKER_QUIET_S after the one before counts afresh."""
    assert stewards.BREAKER_QUIET_S == 1200.0
    monkeypatch.setattr(stewards, "CALL_TIMEOUT_S", 0.2)
    for i in range(stewards.BREAKER_FAILURES):
        on.exchange.mailbox_fails = "a one-off blip"
        assert (await _place(on, f"job-00000000000{i}")).why_none == "mailbox"
        on.exchange.mailbox_fails = None
        on.clock.advance(2 * 24 * HOUR)
        stewards.hand_token(on.app, "tok-made-up", on.clock.t + 48 * HOUR)   # a fresh token each time
    assert (await _place(on, "job-0000000000a1")).mailbox is not None


async def test_failures_within_the_quiet_spell_are_in_a_row(on, monkeypatch):  # noqa: F811
    monkeypatch.setattr(stewards, "CALL_TIMEOUT_S", 0.2)
    on.exchange.mailbox_fails = "the exchange is unreachable"
    for i in range(stewards.BREAKER_FAILURES):
        if i:
            on.clock.advance(stewards.BREAKER_QUIET_S - 1)                # each within the quiet spell of the last
        assert (await _place(on, f"job-00000000000{i}")).why_none == "mailbox"
    on.exchange.mailbox_fails = None
    assert (await _place(on, "job-0000000000a1")).why_none == "exchange_unavailable"


# ---- 3. the fake MEP profile: run, not grepped; no symlink; LF ----------------------------------------------------------

PROF = ROOT / "agentic" / "fakecluster" / "profiles" / "stewards_pbs_mep"


def _merged(tmp_path: Path) -> Path:
    out = tmp_path / "merged"
    subprocess.run([sys.executable, str(ROOT / "agentic" / "fakecluster" / "bin" / "profile.py"), "build",
                    "stewards_pbs_mep", str(out)], check=True, capture_output=True, text=True)
    return out


def test_profile_py_copies_the_constraints_from_the_package_and_no_profile_holds_a_link(tmp_path):
    out = _merged(tmp_path)
    assert (out / "node_constraints.txt").read_bytes() == node_install.constraints()
    assert not (out / "node_constraints.txt").is_symlink()
    assert not [p for p in (ROOT / "agentic" / "fakecluster" / "profiles").rglob("*") if p.is_symlink()]


@pytest.mark.skipif(not LINUX_IMAGE, reason="runs the profile's boot build as root in HPCB_TEST_LINUX_IMAGE")
def test_the_fake_mep_profiles_boot_build_marks_the_venv_as_the_install_reads_it(tmp_path):
    """The profile's setup.d/login-stewards.sh, sourced as its entrypoint sources it (root, `set -euo pipefail`), with a
    made-up mapped user and a stub uv, in the Linux image, offline: its venv's marker is venv_tag()'s, and the
    product's own install after it (its files uploaded), as that user, builds nothing (no uv call)."""
    root = tmp_path.resolve()
    merged = _merged(root)
    (root / "uv").write_text("#!/bin/sh\nprintf '%s\\n' \"uv $*\" >> /tmp/uv.calls\ncase \"$1\" in venv) mkdir -p "
                             "\"$2/bin\" && printf '#!/bin/sh\\n' > \"$2/bin/python\" && chmod 755 \"$2/bin/python\";; "
                             "esac\nexit 0\n")
    (root / "uv").chmod(0o755)
    (root / "install.sh").write_text(node_install.install_cmd({"exchange": "https://exchange.example.invalid"}))
    (root / "uploaded").mkdir()
    node_home.stage(root / "uploaded")
    inner = (f"set -euo pipefail; useradd -m hpcbmep; : > /tmp/uv.calls; chmod 666 /tmp/uv.calls; "
             f". /etc/hpcb/profile/setup.d/login-stewards.sh; wait; "
             f"echo \"MARKER=$(cat /home/hpcbmep/.hpc-bridge/counterpart/$(uname -m)/venv/.ready)\"; "
             f"echo \"BOOT=$(wc -l < /tmp/uv.calls)\"; : > /tmp/uv.calls; "
             f"cp -R {root}/uploaded/{NH}/staged /home/hpcbmep/{NH}/; chown -R hpcbmep /home/hpcbmep/{NH}/staged; "
             f"su - hpcbmep -c 'bash {root}/install.sh' | tail -1; echo \"AFTER=$(wc -l < /tmp/uv.calls)\"")
    p = subprocess.run(["docker", "run", "--rm", "--network", "none", "-v", f"{root}:{root}:ro",
                        "-v", f"{merged}:/etc/hpcb/profile:ro", "-v", f"{root}/uv:/usr/local/bin/uv:ro",
                        "--entrypoint", "bash", LINUX_IMAGE, "-c", inner], capture_output=True, text=True, timeout=180)
    out = p.stdout.split("\n")
    assert f"MARKER={node_install.venv_tag()}" in out and "BOOT=2" in out, p.stdout + p.stderr
    assert "HPCB_CP_READY" in out and "AFTER=0" in out, p.stdout + p.stderr


def test_the_shipped_and_hashed_files_check_out_with_lf_on_every_os():
    """counterpart.py (shipped byte for byte, its sha256 checked on the node) and node_constraints.txt (hashed into
    the venv's tag) read the same on a Windows checkout with autocrlf: else a user on two OSes rebuilds back and forth."""
    for rel in ("src/hpc_bridge/counterpart.py", "src/hpc_bridge/node_constraints.txt"):
        got = subprocess.run(["git", "check-attr", "eol", rel], cwd=ROOT, capture_output=True, text=True).stdout
        assert got.strip() == f"{rel}: eol: lf", got
