"""The real facility a run is on (`--target facility:<id>`), as run.py and the modules under it see it.

agentic/cli/host_cell.py plans such a run and writes what this side needs into one JSON file, which HPCB_FACILITY_RUN
names. It is read once, when this module is first imported: the runners take the harness's own variables out of the
environment while an agent works. RUN is None on the simulated and the lab targets, and nothing here is used there.

What holds on a real facility, and is built here so that it holds in one place:
- every operator starts hpc-bridge behind the spend guard (`server_argv`), never by itself;
- the server has a state folder, plugin folder and catalog of the run's own (`server_env`);
- the harness's own commands on the login node ride the sign-in the maintainer opened (`ssh_argv`). They never sign in,
  close it or accept a host key, and a facility route has none (host_cell.py reads that run's bill over one that is open).
"""
from __future__ import annotations

import json
import os
import subprocess
import sys
from dataclasses import asdict, dataclass, fields
from pathlib import Path
from typing import Any

from agentic.harness.checks import own_jobs

RUN_FILE = "HPCB_FACILITY_RUN"   # the environment variable that names the run's file
# The operators that may drive a real facility: the ones that act through hpc-bridge's tools and in no other way. Claude
# Code has its built-in tools taken away (mcp_only.py), `alcf` never had any, and `script` is a scenario's own calls. The
# others are command-line agents with a shell, which would run on the maintainer's machine, beside his keys and his open
# ssh sign-ins. An operator that is not named here is refused.
OPERATORS = ("claude", "alcf", "script")
REPO = Path(__file__).resolve().parents[3]

# The interpreter and its import path: this checkout's code, and nothing from the folder a process is started in.
OWN_CODE = {"PYTHONPATH": f"{REPO / 'src'}{os.pathsep}{REPO}", "PYTHONSAFEPATH": "1"}
SERVER = [sys.executable, "-c", "from hpc_bridge.server import main; main()"]


@dataclass(frozen=True, kw_only=True)
class FacilityRun:
    """One run on one route of one facility."""

    facility: str           # its id in live/facilities.yaml
    route: str              # "personal" (an endpoint of the run's own, over ssh) or "facility" (its multi-user endpoint)
    entry: str              # the id of the one entry in the run's catalog: what connect_facility must name
    scheduler: str          # "slurm" or "pbs"
    endpoint_name: str      # hpc-bridge-eval-<id>-<runid>
    ssh_host: str | None    # the host or alias the maintainer's ssh config knows; None on a facility route
    control_dir: str        # the folder of the shared ssh sign-ins
    folder: str             # the run's own folder: its state, its plugin data, its scratch
    note: str               # what the operator is told of its limits, after the scenario's own request
    stewards: bool = False  # the scenario asks for them, and for the nodes' samples, which ride them

    @property
    def state(self) -> Path:
        return Path(self.folder) / "state"

    @property
    def scratch(self) -> Path:
        return Path(self.folder) / "scratch"

    @property
    def plugin_data(self) -> Path:
        return Path(self.folder) / "plugin-data"

    @property
    def catalog(self) -> Path:
        return Path(self.folder) / "catalog.yaml"

    @property
    def limits(self) -> Path:
        return Path(self.folder) / "limits.json"

    @property
    def guard_log(self) -> Path:
        return Path(self.folder) / "spend-guard.jsonl"

    @property
    def torn_down(self) -> Path:
        """Made once the run's teardown has gone through, whatever it found. Without it host_cell.py does the teardown."""
        return Path(self.folder) / "torn-down"

    def to_json(self) -> str:
        return json.dumps(asdict(self), indent=2)

    @classmethod
    def from_json(cls, text: str) -> FacilityRun:
        """The run in `text`. Every field must be there: a run that does not know its limits must not start."""
        data = json.loads(text)
        names = {f.name for f in fields(cls)}
        if not isinstance(data, dict) or set(data) != names:
            raise ValueError(f"the file {RUN_FILE} names does not describe a facility run")
        return cls(**data)


def _from_environment() -> FacilityRun | None:
    """The run this process belongs to. A file that is named and cannot be read raises: without it the process would
    take itself for one on the lab's cluster."""
    path = os.environ.get(RUN_FILE)
    return FacilityRun.from_json(Path(path).read_text(encoding="utf-8")) if path else None


RUN = _from_environment()

# Variables that would point the server at another endpoint, catalog, host or key than the run's
NOT_THE_RUNS = ("HPC_BRIDGE_ENDPOINT_ID", "HPC_BRIDGE_ENDPOINT_NAME", "HPC_BRIDGE_SEARCH_INDEX", "HPC_BRIDGE_MACHINE",
                "HPC_BRIDGE_SSH_HOST", "HPC_BRIDGE_SSH_USER", "HPC_BRIDGE_SSH_KEY")


def server_argv(run: FacilityRun) -> list[str]:
    """hpc-bridge's server, behind the spend guard. The guard's log is one file for the whole run, so that a server which
    is started again goes on from what was already approved.

    The environment is on the command line because each operator hands a server its own choice of variables, and a
    scenario may add to it: here nothing comes after it. It holds paths and names, no secret."""
    return ["/usr/bin/env", *(f"-u{name}" for name in NOT_THE_RUNS), *(f"{k}={v}" for k, v in server_env(run).items()),
            sys.executable, "-m", "agentic.harness.world.spend_guard",
            "--limits", str(run.limits), "--log", str(run.guard_log), "--", *SERVER]


def server_env(run: FacilityRun) -> dict[str, str]:
    """What the server's environment must say, whatever a scenario or the shell says. HPC_BRIDGE_TEST_GUARD makes
    hpc-bridge refuse the maintainer's own state folder. The endpoint's name matters on the personal route only."""
    env = {**OWN_CODE,
           "HPC_BRIDGE_STATE_DIR": str(run.state),
           "CLAUDE_PLUGIN_DATA": str(run.plugin_data),
           "HPC_BRIDGE_CATALOG_FILE": str(run.catalog),
           "HPC_BRIDGE_SSH_CONTROL_DIR": run.control_dir,
           "HPC_BRIDGE_TEST_GUARD": "1",
           "HPC_BRIDGE_STEWARDS": "1" if run.stewards else "0"}
    if run.route == "personal":
        env["HPC_BRIDGE_ENDPOINT_NAME"] = run.endpoint_name
    if agent := os.environ.get("SSH_AUTH_SOCK"):   # an ssh key the maintainer's agent holds; some operators drop it
        env["SSH_AUTH_SOCK"] = agent
    return env


def approvals(run: FacilityRun) -> set[str]:
    """The spends the guard let through, less those hpc-bridge then said it did not start. Raises when the guard's log
    cannot be read."""
    if not run.guard_log.exists():   # no server was started
        return set()
    open_: set[str] = set()
    for line in run.guard_log.read_text(encoding="utf-8").splitlines():
        entry = json.loads(line)
        if entry["event"] in ("approved", "raised"):
            open_.add(entry["booking"])
        elif entry["event"] == "released":
            open_.discard(entry["booking"])
    return open_


def recorded_jobs(run: FacilityRun) -> tuple[list[dict[str, Any]], str]:
    """(the jobs on hpc-bridge's own record of this run, ""), or ([], why it cannot say): the record cannot be read, or
    there is none though a spend was approved."""
    if own_jobs.ledger_path().exists():
        tables, why = own_jobs.tables()
        return tables.get("job", []), why
    try:
        spent = approvals(run)
    except (OSError, ValueError, KeyError, TypeError) as exc:
        return [], f"hpc-bridge kept no record of its jobs, and the spend guard's log could not be read ({type(exc).__name__})"
    return [], f"hpc-bridge kept no record of its jobs, though {len(spent)} spend(s) were approved" if spent else ""


def login_name(run: FacilityRun) -> str | None:
    """Who the run is on the login node, as ssh would sign in there (`ssh -G` reads its settings and connects to nothing).
    None when it cannot say, and on a facility route: that endpoint maps the maintainer to a login it does not name."""
    if run.ssh_host is None:
        return None
    try:
        out = subprocess.run(["ssh", "-G", run.ssh_host], stdin=subprocess.DEVNULL, capture_output=True, text=True,
                             timeout=10, check=False).stdout
    except (OSError, subprocess.SubprocessError):
        return None
    return next((line.split()[1] for line in out.splitlines() if line.startswith("user ")), None)


def ssh_argv(run: FacilityRun, remote: str, *, node: str | None = None) -> list[str]:
    """One command on the login node, over the sign-in that is already open: ControlMaster=no never opens or replaces
    the shared connection, BatchMode=yes never asks for a password, and a host key that is not known is refused. `node`:
    the login node that holds the run's endpoint, reached as hpc-bridge reaches it: the same alias with another
    HostName, its host key checked under the name the maintainer trusted."""
    if run.ssh_host is None:
        raise ValueError("a facility route has no ssh")
    pinned: list[str] = []
    if node:
        from hpc_bridge.facility.remote import _ssh_route
        pinned = ["-o", f"HostName={node}", "-o", f"HostKeyAlias={_ssh_route(run.ssh_host).known_hosts_name}"]
    return ["ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=20", "-o", "LogLevel=ERROR",
            "-o", "StrictHostKeyChecking=yes", "-o", "ControlMaster=no", "-o", f"ControlPath={run.control_dir}/%C",
            *pinned, "--", run.ssh_host, remote]
