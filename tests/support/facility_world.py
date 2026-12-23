"""The world a facility-endpoint test runs in (moved out of tests/test_handoff_phase2b.py, whose tests built it first).

A facility endpoint whose template and schema are the fake `pbs_mep` profile's own files (Polaris-shaped, strict
schema), or one in the shape of ALCF's published Polaris template (open schema), or hpc-bridge's own SSH template as
`SlurmFacility.config_template` writes it. A billed canary lands on a "block" that is this machine's bash, run as
ShellFunction runs it, with the environment a scheduler gives a worker (its job id, a GPU pin, the user endpoint's
directory as the working directory): what a record says is what the canary command really reports.
"""
from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
from datetime import UTC, datetime
from pathlib import Path

from globus_compute_sdk.errors import TaskExecutionFailed

from hpc_bridge import binding, server
from hpc_bridge.catalog.entry import CatalogEntry
from hpc_bridge.facility import remote
from hpc_bridge.facility.mep import MEPFacility
from hpc_bridge.profile import Profile
from hpc_bridge.server import AppCtx
from tests.fakes import MEP_UUID, FakeCatalog
from tests.support.runners import _DoneFuture, _FakeRunner, _PendingFuture

_BASH = shutil.which("bash")

REPO = Path(__file__).resolve().parents[2]
PBS_MEP = REPO / "agentic" / "fakecluster" / "profiles" / "pbs_mep" / "mep"
FAKE_TEMPLATE = (PBS_MEP / "pbs_user_config_template.yaml.j2").read_text()
FAKE_SCHEMA = json.loads((PBS_MEP / "pbs_user_config_schema.json").read_text())
UEP_ID = "4b1c0a52-8d3e-4f6a-9b7c-2e5d8f0a1c33"
SSH_EID = "7e0f6c1a-2b3d-4e5f-8a9b-0c1d2e3f4a5b"

# loam's Polaris-shaped user endpoint config, in the facility's own key names (as loam's HPC_ENDPOINT_CONFIG_JSON is)
LOAM_UEC = {"queue": "debug", "account": "hpcb", "walltime": "00:15:00", "nodes_per_block": 1, "init_blocks": 0,
            "min_blocks": 0, "max_blocks": 2, "max_workers_per_node": 2, "available_accelerators": 2,
            "scheduler_options": "#PBS -l filesystems=home"}

# A template in the shape of ALCF's published Polaris one (the registry's `polaris` entry; additionalProperties: true)
POLARIS_TEMPLATE = """engine:
  type: GlobusComputeEngine
  available_accelerators: {{ available_accelerators|default(4) }}
  max_workers_per_node: {{ max_workers_per_node|default(4) }}
  job_status_kwargs:
    max_idletime: {{ max_idletime|default(240) }}
  provider:
    type: PBSProProvider
    account: {{ account }}
    queue: {{ queue }}
    walltime: {{ walltime|default("01:00:00") }}
    nodes_per_block: {{ nodes_per_block|default(1) }}
    scheduler_options: {{ scheduler_options|default("#PBS -l filesystems=home:eagle") }}
    worker_init: {{ worker_init|default("") }}
    init_blocks: {{ init_blocks|default(0) }}
    min_blocks: {{ min_blocks|default(0) }}
    max_blocks: {{ max_blocks|default(1) }}
"""
POLARIS_SCHEMA = {"type": "object", "additionalProperties": True, "required": ["account", "queue"],
                  "properties": {"account": {"type": "string"}, "queue": {"type": "string"}}}


# ---- the world --------------------------------------------------------------------------------------------------------

class _Meta:
    """The web client the facility binds with: endpoint status and its published metadata."""

    def __init__(self, template: str, schema: dict | None = None, version: str = "4.18.0", python: str = "3.13.11"):
        self.template, self.schema, self.version, self.python = template, schema, version, python
        self.metadata_reads = 0

    def get_endpoint_status(self, eid):
        return {"status": "online"}

    def get_endpoint_metadata(self, eid):
        self.metadata_reads += 1
        return {"user_config_template": self.template, "user_config_schema": self.schema,
                "endpoint_version": self.version, "python_version": self.python, "display_name": "fake facility"}

    def get_task(self, tid):
        """The web service's view of a task by id (SDK 4.18's `Client.get_task`), for every canary any runner sent."""
        fut = TASKS.get(tid)
        if fut is None or not fut.done() or fut.cancelled():
            return {"pending": True, "status": "waiting-for-nodes"}
        exc = fut.exception()
        if isinstance(exc, TaskExecutionFailed):
            raise exc
        if exc is not None:   # failed on the client's side alone: the service still has it
            return {"pending": True, "status": "running"}
        return {"pending": False, "status": "success", "task_id": tid, "result": fut.result()}


# Every canary sent in this test process, by task id: what the service knows (the `_Meta.get_task` stand-in).
TASKS: dict[str, object] = {}


class _Block:
    """What the scheduler gives the canary's worker: its job id, a GPU pin, the worker count, and the user endpoint's
    own directory (the worker runs in a sandbox under it)."""

    def __init__(self, tmp: Path, manager: str, *, scheduler: str = "pbs", job: str = "12.fakepbs",
                 pin: str | None = "0", workers: int = 2, uep: str | None = UEP_ID, sched=None):
        self.scheduler, self.job, self.pin, self.workers, self.sched = scheduler, job, pin, workers, sched
        name = f"uep.{manager}.{uep}" if uep else "endpoint"
        self.cwd = tmp / "home" / ".globus_compute" / name / "tasks_working_dir" / "task-1"
        self.cwd.mkdir(parents=True, exist_ok=True)
        self.home = tmp / "home"
        # the login node's scheduler commands, for a stop's release: an empty queue (nothing of ours listed)
        self.bin = tmp / "bin"
        self.bin.mkdir(exist_ok=True)
        for cmd in ("squeue", "scancel", "qstat", "qdel", "qselect"):
            (self.bin / cmd).write_text("#!/bin/sh\nexit 0\n")
            (self.bin / cmd).chmod(0o755)

    def env(self) -> dict[str, str]:
        env = {"PATH": f"{self.bin}:{Path(sys.executable).parent}:{os.environ.get('PATH', '/usr/bin:/bin')}",
               "HOME": str(self.home), "TMPDIR": str(self.home), "PARSL_WORKER_COUNT": str(self.workers)}
        if self.scheduler == "pbs":
            env["PBS_JOBID"] = self.job
        else:
            env["SLURM_JOB_ID"] = self.job
            env["SLURM_JOB_END_TIME"] = str(int(datetime.now(UTC).timestamp()) + 900)
        if self.pin is not None:
            env["CUDA_VISIBLE_DEVICES"] = self.pin
        if self.sched is not None:   # the login node's scheduler: the fake Slurm (tests/fake_sched.py) first on PATH
            senv = self.sched.env()
            env.update({k: v for k, v in senv.items() if k != "PATH"})
            env["PATH"] = f"{self.sched.bin}:{env['PATH']}"
        return env


class _Runner(_FakeRunner):
    """A runner as the server builds them: records the endpoint and config it was built for and what it was sent. A
    submitted command runs on the block (bash, the script as written, as ShellFunction runs it); the handoff's
    canary (the one command carrying the canary's sentinel) may instead stay queued (`pending`) or fail as the
    endpoint's verdict (`fail`). A warmth check (`canary()`) answers, as a live worker does."""

    def __init__(self, world: _Runners, eid: str, uec: dict):
        super().__init__(eid, _Out(0, "", ""))
        self.world, self.user_endpoint_config = world, uec

    def submit(self, command):
        from hpc_bridge.runner import _CANARY_SENTINEL

        self.commands.append(command)
        w = self.world
        canary = _CANARY_SENTINEL in command
        if canary and w.fail is not None:
            fut = _DoneFuture(exc=w.fail)
            if w.fail_tid:
                fut.task_id = f"canary-{len(w.futures) + 1}-{id(w)}"
                w.futures.append((fut, command))
                TASKS[fut.task_id] = _PendingFuture()   # the service still has it queued
            return fut
        if canary and w.pending:
            fut = _PendingFuture()
            fut.task_id = f"canary-{len(w.futures) + 1}"
            w.futures.append((fut, command))
            self.futures.append(fut)
            TASKS[fut.task_id] = fut
            return fut
        p = subprocess.run([_BASH, "-c", command], capture_output=True, text=True, env=w.block.env(), cwd=w.block.cwd,
                           timeout=60)
        fut = _DoneFuture(_Out(p.returncode, p.stdout, p.stderr))
        if canary:
            fut.task_id = f"canary-{len(w.futures) + 1}"
            w.futures.append((fut, command))
            self.futures.append(fut)
            TASKS[fut.task_id] = fut
        return fut


class _Out:
    def __init__(self, rc, out, err):
        self.returncode, self.stdout, self.stderr = rc, out, err


class _Runners:
    """app.runner_factory: every runner the server asks for, with the endpoint and the config it was built for."""

    def __init__(self, block: _Block):
        self.block = block
        self.built: list[_Runner] = []
        self.futures: list[tuple[object, str]] = []
        self.pending = False
        self.fail: BaseException | None = None
        self.fail_tid = False   # the failure is the client's alone: the task was registered (it has an id)

    def __call__(self, eid, user_endpoint_config=None, **_kw):
        r = _Runner(self, eid, dict(user_endpoint_config or {}))
        self.built.append(r)
        return r

    def run_pending(self) -> None:
        """The queued canary's block starts: run it now, resolving its future."""
        for fut, command in self.futures:
            if isinstance(fut, _PendingFuture) and not fut.done():
                p = subprocess.run([_BASH, "-c", command], capture_output=True, text=True, env=self.block.env(),
                                   cwd=self.block.cwd, timeout=60)
                fut.finish(_Out(p.returncode, p.stdout, p.stderr))


def _pbs_entry(**over) -> CatalogEntry:
    """The fake `pbs_mep` profile's catalog entry (hpcb-pbs-mep-catalog), Polaris's shape."""
    raw = {
        "id": "fake-pbs-mep", "facility_key": "fake-pbs", "facility": "hpc-bridge fake PBS cluster",
        "description": "the fake PBS cluster (Polaris-shaped) via its facility multi-user endpoint",
        "display_name": "fake PBS cluster MEP (Polaris-shaped)", "compute_mep_uuid": MEP_UUID, "ssh_host": None,
        "auth_method": "ssh-key", "allocation": None, "account_required": True,
        "account_hint": "your project on the fake PBS cluster",
        "compute": {"scheduler": "pbs", "interface": "eth0", "env_setup": "", "key_map": {"partition": "queue"},
                    "scratch_root": "$HOME/.hpc-bridge", "endpoint_name": "hpcb-mep-pbs"},
        "defaults": {"partition": "debug", "walltime": "00:15:00", "max_workers_per_node": 2, "nodes_per_block": 1,
                     "init_blocks": 1, "max_blocks": 1},
        "provenance": "session", "last_validated": "2026-11-02",
    }
    raw.update(over)
    return CatalogEntry.model_validate(raw)


async def _mep_app(tmp: Path, monkeypatch, *, template: str = FAKE_TEMPLATE, schema: dict | None = None,
                   entry: CatalogEntry | None = None, block: _Block | None = None) -> AppCtx:
    """A facility endpoint bound through the real connect path (zero SSH)."""
    entry = entry or _pbs_entry()
    meta = _Meta(template, FAKE_SCHEMA if schema is None else schema)
    fac = MEPFacility.from_entry(entry, client_factory=lambda: meta)
    app = AppCtx(facility=fac, profile=Profile())
    app.meta = meta
    app.runners = _Runners(block or _Block(tmp, MEP_UUID, scheduler=entry.compute.scheduler))
    app.runner_factory = app.runners
    monkeypatch.setattr(binding, "make_catalog", lambda: FakeCatalog([entry]))
    monkeypatch.setattr(binding, "_facility_from_entry", lambda e, *, account, **_: fac)
    res = await server._connect_facility(app, entry.id, route="facility")   # Anvil's seed offers a personal one too
    assert app.state.endpoint_id == MEP_UUID, res
    return app


def _ssh_app(tmp: Path, *, scheduler: str = "slurm", partitions=(), block: _Block | None = None) -> AppCtx:
    """An endpoint hpc-bridge stood up over SSH (its own template), bound and up."""
    prof = remote.MachineProfile(name="fakehpc", endpoint_name="hpc-bridge-fakehpc", env_setup="true",
                                 interface="eth0", partition="main", account="", worker_init="true",
                                 scheduler=scheduler, partitions=tuple(partitions))
    tmpl, _defaults = remote.SlurmFacility(prof, cli=None).config_template(Profile())
    meta = _Meta(tmpl)
    fac = remote.SlurmFacility(prof, cli=None, client_factory=lambda: meta)
    app = AppCtx(facility=fac, profile=Profile())
    app.meta = meta
    app.state.endpoint_id = SSH_EID
    app.machine = "fakehpc"
    app.runners = _Runners(block or _Block(tmp, SSH_EID, scheduler=scheduler, job="4242", pin=None, workers=2))
    app.runner_factory = app.runners
    return app


def _within(schema: dict, uec: dict) -> list[str]:
    """What of `uec` the facility's JSON schema would refuse (the subset the fake's schema uses)."""
    bad, props = [], schema.get("properties") or {}
    if schema.get("additionalProperties") is False:
        bad += [f"{k}: not in the schema" for k in uec if k not in props]
    bad += [f"{k}: required" for k in schema.get("required") or [] if k not in uec]
    kinds = {"string": str, "integer": int, "number": (int, float), "boolean": bool}
    for k, v in uec.items():
        p = props.get(k) or {}
        if "type" in p and not isinstance(v, kinds[p["type"]]):
            bad.append(f"{k}: not {p['type']}")
        if ("minimum" in p and v < p["minimum"]) or ("maximum" in p and v > p["maximum"]):
            bad.append(f"{k}={v}: outside {p.get('minimum')}..{p.get('maximum')}")
    return bad
