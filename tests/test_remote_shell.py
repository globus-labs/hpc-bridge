"""Every script hpc-bridge sends over ssh reaches bash as written, whatever the user's login shell (code review 2026-12,
#10). sshd runs the remote command with the login shell, `$SHELL -c "<command>"`; tcsh and csh refuse a newline inside
single quotes and expand `!` even there, so a multi-line or `!`-bearing script never reached bash. These tests run the
real `ssh_exec` against a stub `ssh` that does what sshd does (`venv_stubs.sshd`), under each login shell installed
here; the ones not installed skip."""
from __future__ import annotations

import os
import pwd
import shlex
import shutil
import subprocess
from pathlib import Path

import pytest

from hpc_bridge import discovery
from hpc_bridge.facility import remote
from hpc_bridge.facility.remote import RemoteEndpointCLI, SshTarget
from tests import venv_stubs as vs


def _login(tmp_path: Path, monkeypatch, shell: str, path: str = "/usr/bin:/bin") -> Path:
    """Point `ssh` at a stub sshd whose user logs in with `shell`. The remote HOME is a fresh one whose ~/.bash_profile
    keeps `path` (Debian's /etc/profile resets PATH, macOS's path_helper reorders it). Returns that HOME."""
    sh = shutil.which(shell)
    if not sh:
        pytest.skip(f"{shell} not installed")
    home = tmp_path / "home"
    home.mkdir()
    (home / ".bash_profile").write_text(f'export PATH="{path}"\n')
    d = vs.sshd(tmp_path, sh, {"HOME": home, "PATH": path, "LANG": "C"})
    monkeypatch.setenv("PATH", f"{d}{os.pathsep}{os.environ.get('PATH', '')}")
    return home


def _tool(d: Path, name: str, body: str) -> None:
    p = d / name
    p.write_text(f"#!/bin/sh\n{body}\n")
    p.chmod(0o755)


# What the login shells choke on: `!` (tcsh history), newlines and quotes inside quotes, `$` and backquotes; and stdin.
_SCRIPT = ("x='a!b'; echo \"$x\"\n"
           "printf '%s\\n' \"it's\" 'two\nlines' \"\\$HOME stays\" `echo back`\n"
           "[ ! -e /nonexistent ] && echo 'not there'\n"
           "cat\n"
           'echo "done $#"')


@pytest.mark.parametrize("login", [False, True])
@pytest.mark.parametrize("shell", ["sh", "dash", "bash", "zsh", "ksh", "tcsh", "csh", "bsd-csh", "fish"])
async def test_a_script_reaches_bash_as_written_through_any_login_shell(shell, login, tmp_path, monkeypatch):
    home = _login(tmp_path, monkeypatch, shell)
    want = subprocess.run(["bash", "-c", _SCRIPT], input="from stdin\n", capture_output=True, text=True, check=False,
                          env={"HOME": str(home), "PATH": "/usr/bin:/bin", "LANG": "C"})
    assert want.returncode == 0 and "a!b" in want.stdout and "from stdin" in want.stdout, want.stderr
    rc, out, err = await remote.ssh_exec(SshTarget("login"), _SCRIPT, login=login, stdin="from stdin\n")
    assert (rc, out) == (0, want.stdout), err
    assert max(map(len, shlex.split(remote.remote_bash(_SCRIPT, login=login)))) <= remote._B64_WORD


def test_the_command_a_login_shell_sees_is_one_inert_line():
    cmd = remote.remote_bash(_SCRIPT, login=True)
    assert cmd.startswith("bash -lc '") and cmd.count("'") == 2 and "\n" not in cmd and "!" not in cmd
    assert remote.remote_bash("true").startswith("bash -c '")


# Larger than the discovery probe (about 10.7 KB of base64), which BSD csh refused as one word: "Word too long"
_BIG = "\n".join(f"echo 'line {i}: {'x' * 80}!'" for i in range(200)) + '\necho "done $# $0"'


@pytest.mark.parametrize("shell", ["sh", "dash", "bash", "zsh", "ksh", "tcsh", "csh", "bsd-csh", "fish"])
async def test_a_script_larger_than_the_probe_reaches_bash_intact_through_any_login_shell(shell, tmp_path, monkeypatch):
    # PR #270's CI: Ubuntu's /bin/csh is BSD csh, and it refused the probe. The words the login shell splits the command
    # into (shlex here, as csh does for a quoted word and plain ones) stay short, whatever the script's size.
    assert max(map(len, shlex.split(remote.remote_bash(_BIG, login=True)))) <= remote._B64_WORD
    home = _login(tmp_path, monkeypatch, shell)
    want = subprocess.run(["bash", "-c", _BIG], capture_output=True, text=True, check=False,
                          env={"HOME": str(home), "PATH": "/usr/bin:/bin", "LANG": "C"})
    assert want.stdout.endswith("done 0 bash\n"), want.stderr
    rc, out, err = await remote.ssh_exec(SshTarget("login"), _BIG, login=True)
    assert (rc, out) == (0, want.stdout), err[-300:]


@pytest.mark.parametrize("shell", ["sh", "tcsh", "csh", "bsd-csh"])
async def test_a_script_that_never_reached_bash_is_a_failure_with_its_cause(shell, tmp_path, monkeypatch):
    # review round 2: with no `base64` on the login node's PATH, or one that refuses -d, the decode gave nothing and
    # `eval ""` exited 0: every step read as done, and wipe_storage_db said a token copy it never touched was removed
    bin_ = tmp_path / "bin"
    bin_.mkdir()
    for tool in ("bash", "rm", "uname"):
        (bin_ / tool).symlink_to(shutil.which(tool))
    home = _login(tmp_path, monkeypatch, shell, path=str(bin_))
    store = home / ".globus_compute" / "storage.db"
    store.parent.mkdir()
    store.write_text("tokens")
    assert await RemoteEndpointCLI(SshTarget("login"), "true").wipe_storage_db() is False and store.exists()
    rc, _out, err = await remote.ssh_exec(SshTarget("login"), "true")
    assert rc != 0 and "base64" in err, (rc, err)
    _tool(bin_, "base64", 'echo "base64: invalid option -- d" >&2; exit 64')   # an old BSD one took only -D
    rc, _out, err = await remote.ssh_exec(SshTarget("login"), "true")
    assert rc != 0 and "invalid option" in err, (rc, err)


EID = "6f1f8a1e-1111-4222-8333-944455556666"
# `qstat -f` wraps a long value onto lines that start with a tab — here in the middle of the endpoint's marker
_QSTAT_F = ("Job Id: 4711.pbs01\n"
            "    Job_Name = parsl.htex.block-0\n"
            f"    Output_Path = login:/home/u/.globus_compute/uep.{EID[:20]}\n"
            f"\t{EID[20:]}.0/submit_scripts/parsl.htex.block-0.stdout\n"
            "\n"
            "Job Id: 4712.pbs01\n"
            "    Output_Path = login:/home/u/other.stdout\n")


@pytest.mark.parametrize("shell", ["tcsh", "csh", "bsd-csh", "sh"])
async def test_a_pbs_teardown_cancels_its_blocks_through_any_login_shell(shell, tmp_path, monkeypatch):
    # the cancel is the teardown's "blocks released" backstop: under tcsh its `sed '$!ba'` never ran qstat
    bin_ = tmp_path / "bin"
    bin_.mkdir()
    (bin_ / "qstat.out").write_text(_QSTAT_F)
    _tool(bin_, "qstat", f'cat "{bin_}/qstat.out"')
    _tool(bin_, "qdel", f'echo "$@" >> "{bin_}/qdel.log"')
    _login(tmp_path, monkeypatch, shell, path=f"{bin_}:/usr/bin:/bin")
    cli = RemoteEndpointCLI(SshTarget("login"), "true")
    assert await cli.cancel_blocks(EID, "pbs") == ["4711.pbs01"]
    assert (bin_ / "qdel.log").read_text().split() == ["4711.pbs01"]


@pytest.mark.parametrize("shell", ["tcsh", "csh", "bsd-csh", "sh"])
async def test_the_discovery_probe_runs_through_any_login_shell(shell, tmp_path, monkeypatch):
    # the real probe, on this machine (read-only: it finds no scheduler here): a BYO user on tcsh got no proposal.
    # It must run to its end and read its facts, not merely start (review round 2)
    home = _login(tmp_path, monkeypatch, shell)
    said: list[str] = []
    real = discovery.ssh_exec

    async def watched(*args, **kw):
        rc, out, err = await real(*args, **kw)
        said.append(out)
        return rc, out, err

    monkeypatch.setattr(discovery, "ssh_exec", watched)
    draft, notes = await discovery.discover_facility_details(SshTarget("login"))
    facts = discovery._collect(said[0])
    assert "HPCB_PROBE_END" in said[0], said[0][-300:]
    assert facts["USER"] == pwd.getpwuid(os.getuid()).pw_name and facts["HOME"] == str(home)
    assert draft.ssh_host == "login" and any(n.startswith("scheduler:") for n in notes)
