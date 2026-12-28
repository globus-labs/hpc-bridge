"""Two of what the second review of PR #400 found: a mailbox made closes an open breaker, its count and its cool-down
(tests/test_steward_hardening.py); and installs at once on one facility home, where the lock gave way, each leave it
whole.
"""
from __future__ import annotations

import shutil
import subprocess

import pytest

from hpc_bridge import node_install, stewards
from tests.support import node_home
from tests.test_steward_hardening import (  # noqa: F401 - `no_login` and `on`: fixtures, by name
    _place,
    no_login,
    on,
)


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


@pytest.mark.skipif(shutil.which("bash") is None, reason="needs bash")
def test_installs_at_once_that_the_lock_let_through_each_leave_a_whole_home(tmp_path):
    """An install may give way on the lock (`flock -w` timed out: the login shape never kills the first), so several
    run at once on a home with nothing in place. Each records a Python and puts the files there by a rename of its own:
    all answer READY, no temporary file is left, and a launch runs."""
    home, stubs = tmp_path / "home", tmp_path / "stubs"
    home.mkdir()
    node_home.stage(home)
    node_home.program(stubs / "flock", "#!/bin/sh\nexit 1\n")
    python = node_home.python(tmp_path / "opt" / "python3", "echo ran\n")
    env = {"HOME": str(home), "PATH": f"{stubs}:/usr/bin:/bin", "HPCB_PY": str(python)}
    cmd = node_install.install_cmd({"exchange": "https://exchange.example.invalid"})
    said = [subprocess.Popen(["bash", "-c", cmd], env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
            for _ in range(6)]
    assert [p.communicate(timeout=60)[0].splitlines()[-1] for p in said] == ["HPCB_CP_READY"] * 6
    d = node_home.root(home)
    assert node_home.recorded(home).resolve() == python.resolve()
    assert not list(d.rglob("*.new.*")) and not list((d / "staged").glob("new.*"))
    assert (d / "counterpart.py").read_bytes() == node_install.shipped()
    p = subprocess.run([d / "node-python", d / "counterpart.py"], env=env, capture_output=True, text=True, timeout=60)
    assert (p.returncode, p.stdout) == (0, "ran\n"), p
