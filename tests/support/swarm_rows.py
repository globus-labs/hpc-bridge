"""What the tests of a swarm's jobs share: a server that writes their scripts, and its nodes' rows in the ledger."""
from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace
from typing import Any

from hpc_bridge.context import AppCtx
from hpc_bridge.ledger import Ledger
from hpc_bridge.models import PartitionShape
from hpc_bridge.profile import Profile
from tests.fakes import FakeFacility

_NODES = {"counterpart", "host", "lead", "began", "timings", "last_seen", "said", "refused"}


def script_app(tmp_path: Path, scheduler: str, options: str | None = None) -> AppCtx:
    """A server bound to a facility of this scheduler, with these scheduler directives of its own (`options`)."""
    f = FakeFacility()
    f.profile = SimpleNamespace(scheduler=scheduler, scheduler_options=options)
    f.partitions = [PartitionShape(name=q, kind="whole_node", cores=4, memory_gb=16.0) for q in ("workq", "q")]
    app = AppCtx(facility=f, profile=Profile())
    app.scratch_root = str(tmp_path / "scratch")
    return app


def renew_nodes(led: Ledger, swarm_id: str, n: int, slices: int = 1) -> None:
    """The swarm's first job has `n` nodes, each cut into `slices`, in place of those it had."""
    with led._tx(immediate=True) as c:
        c.execute("delete from swarm_slice where swarm_id = ?", (swarm_id,))
        c.execute("delete from swarm_node where swarm_id = ?", (swarm_id,))
    job = led.swarm(swarm_id)
    assert job is not None
    led.add_swarm_nodes(swarm_id, job["job_id"], n, slices)


def job_row(led: Ledger, job_id: str) -> str:
    """A job's row alone, running: what its nodes are added to (`Ledger.add_swarm_nodes`)."""
    with led._tx(immediate=True) as c:
        c.execute("insert into job (id, envelope_id, state, source, worst_case, created_at) values "
                  "(?, 'env-of-it', 'running', 'swarm', 1.0, 0.0)", (job_id,))
    return job_id


def set_node(led: Ledger, swarm_id: str, idx: int, **fields: Any) -> None:
    """Number `idx` of what the swarm gives out, with these fields: each on its slice or on its node, as the ledger
    keeps them. A `state` that is a slice's own (free, assigned, draining) is one of a node that is up."""
    at = led.swarm_slice(swarm_id, idx)
    assert at is not None
    node = {k: fields.pop(k) for k in _NODES & fields.keys()}
    if (state := fields.get("state")) is not None:
        node["state"] = "up" if state in ("free", "assigned", "draining") else fields.pop("state")
    led.update_swarm_nodes(swarm_id, {(at["job_id"], at["node_idx"]): node}, {idx: fields})
