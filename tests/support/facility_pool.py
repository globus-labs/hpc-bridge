"""A campaign on a facility's own endpoint (`mep_pool.MepPool`), whose tasks wait in the queue until the test runs them:
for the queue's tests, and those of what a task of Globus Compute says of its rows. The endpoint's template is a small
Slurm one with an open schema: it renders all that a pool needs, `drain_period` too, so no row checks its block's time."""
from __future__ import annotations

import os
import shutil
import subprocess
import time
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from hpc_bridge.facility.mep import MEPFacility
from hpc_bridge.ledger import Ledger, Owner
from hpc_bridge.profile import Profile
from hpc_bridge.server import AppCtx
from tests.fakes import MEP_UUID
from tests.support.facility_world import _Meta, _pbs_entry
from tests.support.runners import _Res
from tests.test_batch_phase1 import _BatchRunner

_BASH = shutil.which("bash")

TEMPLATE = """idle_heartbeats_soft: 10
engine:
  type: GlobusComputeEngine
  max_workers_per_node: {{ max_workers_per_node|default(4) }}
  drain_period: {{ drain_period|default() }}
  job_status_kwargs:
    max_idletime: {{ max_idletime|default(240) }}
  provider:
    type: SlurmProvider
    account: {{ account }}
    partition: {{ partition }}
    walltime: {{ walltime|default("01:00:00") }}
    nodes_per_block: {{ nodes_per_block|default(1) }}
    worker_init: {{ worker_init|default("") }}
    init_blocks: {{ init_blocks|default(0) }}
    min_blocks: {{ min_blocks|default(0) }}
    max_blocks: {{ max_blocks|default(1) }}
"""
SCHEMA = {"type": "object", "additionalProperties": True, "required": ["account", "partition"],
          "properties": {"account": {"type": "string"}, "partition": {"type": "string"}}}
# up to 2 one-node blocks of an hour, 4 workers each, rows of at most 5 min
POOL = {"max_blocks": 2, "walltime": "01:00:00", "task_walltime_s": 300, "account": "hpcb", "workers_per_node": 4}


class _BlockRunner(_BatchRunner):
    """A compute runner (a pool's, or the session's block): its submits stay queued until the test runs them on a
    "block" — this machine's bash, as ShellFunction runs a command, with what a scheduler and parsl give a worker (its
    job id and end time, the worker count). Whatever the product's wrapper prints is the result: nothing here knows
    its format."""

    def run_queued(self, w, *, workers: int = 4, job: str = "1001", limit: int | None = None) -> int:
        ran = 0
        for fut, cmd in zip(list(self.futures), list(self.commands), strict=False):
            if fut.done() or (limit is not None and ran >= limit):
                continue
            env = {"PATH": os.environ["PATH"], "HOME": str(w.home), "TMPDIR": str(w.home), "SLURM_JOB_ID": job,
                   "SLURM_JOB_END_TIME": str(int(time.time()) + 3000), "PARSL_WORKER_COUNT": str(workers)}
            p = subprocess.run([_BASH, "-c", cmd], capture_output=True, text=True, env=env, timeout=120)
            fut.finish(_Res(p.returncode, p.stdout, p.stderr))
            ran += 1
        return ran


def _entry() -> Any:
    return _pbs_entry(
        id="fakehpc", facility_key="fakehpc", facility="a fake Slurm cluster", description="its multi-user endpoint",
        display_name="fake Slurm cluster (MEP)",
        compute={"scheduler": "slurm", "interface": "eth0", "env_setup": "", "scratch_root": "$HOME/.hpc-bridge",
                 "endpoint_name": "fakehpc-mep"},
        defaults={"partition": "main", "walltime": "01:00:00", "max_workers_per_node": 4, "nodes_per_block": 1,
                  "init_blocks": 1, "max_blocks": 1})


def facility_world(tmp: Path) -> SimpleNamespace:
    """A server bound to the facility's endpoint, every runner it builds kept in `w.compute`."""
    home = tmp / "home"
    home.mkdir(parents=True, exist_ok=True)
    meta = _Meta(TEMPLATE, SCHEMA)
    app = AppCtx(facility=MEPFacility.from_entry(_entry(), client_factory=lambda: meta), profile=Profile())
    app.state.endpoint_id = MEP_UUID
    app.machine = "fakehpc"
    app.batch_autoloop = False
    w = SimpleNamespace(tmp=tmp, home=home, app=app, compute=[], again=lambda: facility_world(tmp))

    def factory(eid, user_endpoint_config=None, **_kw):
        r = _BlockRunner()
        r.endpoint_id, r.user_endpoint_config = eid, dict(user_endpoint_config or {})
        w.compute.append(r)
        return r

    app.runner_factory = factory
    return w


@pytest.fixture
def world(tmp_path):
    return facility_world(tmp_path)


async def _open(app, pool=None, *, envelope=None, confirm_spend=False, **kw):
    from hpc_bridge import server

    return await server._open_campaign(app, pool=dict(POOL if pool is None else pool),
                                       envelope=dict(envelope or {"deadline_hours": 24}),
                                       confirm_spend=confirm_spend, **kw)


async def _opened(app, pool=None, **kw):
    """A campaign as an agent opens it: the call asks; the user's yes is the same call with confirm_spend=True (an
    envelope with room for a few pools, unless the test names one)."""
    kw.setdefault("envelope", {"deadline_hours": 24, "cap": 1000})
    out = await _open(app, pool, **kw)
    if out.phase == "needs_confirmation":
        out = await _open(app, pool, confirm_spend=True, **kw)
    assert out.phase == "open" and out.campaign is not None, out
    return out


def _pool_runners(w, token) -> list:
    return [r for r in w.compute if r.user_endpoint_config.get("hpcb_pool") == token]


def _sent(w) -> int:
    return sum(len(r.commands) for r in w.compute)


async def _rows(app, cid, n=40, *, walltime=60.0, command="echo {x}", **kw):
    from hpc_bridge import server

    return await server._run_batch(app, command=command, rows=[{"x": i} for i in range(n)],
                                   task_walltime_s=walltime, campaign_id=cid, **kw)


async def _with_rows(w, n=10):
    c = (await _opened(w.app)).campaign
    return c, await _rows(w.app, c.campaign_id, n)


def _new_app(w):
    """Another server on the same state dir (a later chat, or this one restarted): its own session; the first server's
    process is gone. What the first one had out is still at the service."""
    if w.app.ledger is not None:
        w.app.ledger.close()
    w2 = w.again()
    w2.compute = w.compute
    w2.app.batch_owner = Owner(host=Owner.here().host, pid=os.getpid() + 100_000)
    w2.app.ledger = Ledger.open()
    w2.app.ledger.pid_alive = lambda pid: pid != os.getpid()
    assert w2.app.session_token != w.app.session_token
    return w2
