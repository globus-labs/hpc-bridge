#!/usr/bin/env python3
"""A by-hand check of the SSH fallback (#367, #368) against the fake cluster's REAL OpenPBS — not part of the unit tier.

The cancel's qdel and the meter's read ride an SSH connection already open when hpc-bridge's login channel cannot run
them. This drives the product's own code — `SlurmFacility.open_master` / `over_open_master` (the literal socket from
`ssh -G`, `ssh -O check` on it, then `ssh -F /dev/null … ControlMaster=no ProxyCommand=false`), `sched_channel._scancel` (the
cancel tool's path: a cold login channel, then the open connection) and `meter.pbs_cmd` / `parse_pbs` (the reduction on
the node's own python3) — over a ControlMaster this script opens as the "user", and checks that a master which closes
between the check and the run never causes a login (sshd's own log). Free: no Globus, nothing billed.

    HPCB_FAKE_PROFILE=pbs agentic/fakecluster/bin/up.sh        # the PBS stack (builds its image the first time)
    PYTHONPATH=src:. python agentic/fakecluster/bin/ssh_fallback_cell.py
    agentic/fakecluster/bin/down.sh                            # when done

Environment: HPCB_FAKE_SSH_PORT (default 2222), HPCB_FAKE_KEY (default ~/.ssh/hpcb-fake), HPCB_FAKE_LOGIN_CONTAINER
(default hpcb-fake-login-1: whose `docker logs` count sshd's logins). Prints one RESULT line per check; exits 1 if any
failed. Its socket directory and known_hosts are temporary, and removed at the end.
"""
from __future__ import annotations

import asyncio
import os
import shutil
import subprocess
import sys
import tempfile
from dataclasses import dataclass
from pathlib import Path
from types import SimpleNamespace

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "src"), str(ROOT)]

from hpc_bridge import meter, sched_channel  # noqa: E402
from hpc_bridge.facility.remote import SlurmFacility, SshTarget  # noqa: E402
from hpc_bridge.models import ShellOutcome  # noqa: E402

PORT = os.environ.get("HPCB_FAKE_SSH_PORT", "2222")
KEY = os.path.expanduser(os.environ.get("HPCB_FAKE_KEY", "~/.ssh/hpcb-fake"))
LOGIN = os.environ.get("HPCB_FAKE_LOGIN_CONTAINER", "hpcb-fake-login-1")
USER = "hpcbridge-test"
WORK = tempfile.mkdtemp(prefix="hpcb-cell-", dir="/tmp")   # short: a ControlPath must fit ~104 bytes
CM = os.path.join(WORK, "cm")
KH = os.path.join(WORK, "known_hosts")
EXTRA = ["-p", PORT, "-o", f"UserKnownHostsFile={KH}", "-o", "StrictHostKeyChecking=accept-new"]


@dataclass(frozen=True)
class CellTarget(SshTarget):
    """The fake login node's port and a temporary known_hosts (the user's ~/.ssh/config is never touched), added to the
    commands that resolve and check the socket; the run itself goes through the socket alone (`mux_argv`)."""

    def control_argv(self, request):
        a = super().control_argv(request)
        return a[:1] + EXTRA + a[1:]

    def _config_argv(self, config=None):
        a = super()._config_argv(config)
        return a[:2] + EXTRA + a[2:]


@dataclass(frozen=True)
class ClosingTarget(CellTarget):
    """The race: the master answers its check, then closes before the run."""

    def mux_alive(self, socket, timeout=10.0):
        alive = super().mux_alive(socket, timeout)
        ssh_master("exit")
        return alive


T = CellTarget(host="127.0.0.1", user=USER, key_path=KEY, control_dir=CM)
TC = ClosingTarget(host="127.0.0.1", user=USER, key_path=KEY, control_dir=CM)


def logins() -> int:
    """How many logins the fake login node's sshd has accepted so far."""
    return subprocess.run(["docker", "logs", LOGIN], capture_output=True, text=True).stderr.count("Accepted publickey")


def ssh_master(op: str) -> int:
    base = ["ssh", *EXTRA, "-i", KEY, "-o", "IdentitiesOnly=yes", "-o", f"ControlPath={CM}/%C"]
    if op == "open":
        return subprocess.run([*base, "-fN", "-o", "ControlMaster=yes", "-o", "ControlPersist=10m",
                               f"{USER}@127.0.0.1"], capture_output=True, timeout=30).returncode
    return subprocess.run([*base, "-O", op, f"{USER}@127.0.0.1"], capture_output=True, timeout=30).returncode


def over_master(target: SshTarget = T):
    fac = SimpleNamespace(cli=SimpleNamespace(target=target), alias="127.0.0.1", _alias_target=lambda: target)
    fac.open_master = lambda kept=None, *, deadline=None: SlurmFacility.open_master(fac, kept, deadline=deadline)
    return lambda script, *, timeout, kept=None: SlurmFacility.over_open_master(fac, script, timeout=timeout, kept=kept)


async def main() -> int:
    from tests.fake_sched import FakeSched
    from tests.test_batch_phase2a import _app

    os.makedirs(CM, mode=0o700)
    results = []
    assert ssh_master("open") == 0, "could not open a ControlMaster to the fake login node"
    run = over_master()
    got = await run("cd ~ && echo 'sleep 600' | qsub -h -N hpcb-cell -l walltime=00:05:00", timeout=60)
    native = (got[2].strip().splitlines() or [""])[-1] if got else ""
    results.append(("qsub over the master", bool(native[:1].isdigit()), native))
    # the cancel tool's path: a cold login channel, then the open connection
    tmp = Path(tempfile.mkdtemp(dir=WORK))
    app = _app(tmp, FakeSched(tmp / "sched", scheduler="pbs", user=USER), scheduler="pbs")
    app.facility.over_open_master = run

    async def cold(_app, _cmd):
        return ShellOutcome(phase="cold_start", block_state="cold", est_wait_s=60, notice="allocating nodes…")

    sched_channel._login = cold
    sched_channel.SSH_RIDES.set([])   # (this script is one "tool call": its rides are collected here)
    said = await sched_channel._scancel(app, [native], listing=True, ssh=True)
    rides = list(sched_channel.SSH_RIDES.get() or [])
    results.append(("the cancel went over the open connection", said.unrun is None
                    and rides == [sched_channel.Ride("cancel", "127.0.0.1", "done")], rides))
    results.append(("the scheduler no longer lists it as current", said.listed is not None
                    and native.split(".")[0] not in said.listed, sorted(said.listed or [])))
    got = await run(meter.pbs_cmd(), timeout=60)
    out = f"{got[2]}\n{got[3]}" if got else ""
    view = meter.parse_pbs(out)
    row = (view.rows.get(native.split(".")[0]) or [None])[0]
    results.append(("the meter's read: ok, reduced to one line", view.ok and len(out.splitlines()) < 10,
                    f"{len(out)} bytes, {len(out.splitlines())} lines"))
    results.append(("the qdel'd queued job reads CANCELLED (F, no Exit_status)", row is not None
                    and row.state == "CANCELLED", row and row.state))
    # the race: the master answers its check, then closes before the run — mux only: no login at all
    before = logins()
    got = await over_master(TC)("echo SHOULD-NOT-RUN", timeout=30)
    after = logins()
    results.append(("a master that closes between the check and the run: the run ends, no new login",
                    got is not None and got[1] == 255 and "SHOULD-NOT-RUN" not in got[2] and after == before,
                    f"rc {got and got[1]}, sshd logins {before} -> {after}"))
    got = await run("echo SHOULD-NOT-RUN", timeout=30)   # no master open: `ssh -O check` alone, nothing sent
    results.append(("no master open: nothing sent", got is None and logins() == before, got))
    for what, ok, detail in results:
        print(f"RESULT {'OK  ' if ok else 'FAIL'} {what} — {detail}")
    return 0 if all(ok for _, ok, _ in results) else 1


if __name__ == "__main__":
    try:
        code = asyncio.run(main())
    finally:
        ssh_master("exit")
        shutil.rmtree(WORK, ignore_errors=True)
    sys.exit(code)
