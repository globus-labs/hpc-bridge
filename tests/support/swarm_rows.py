"""What the tests of a swarm's jobs share: a server that writes their scripts, and its nodes' rows in the ledger."""
from __future__ import annotations

import json
import time
import uuid
from pathlib import Path
from types import SimpleNamespace
from typing import Any

from hpc_bridge import services
from hpc_bridge.context import AppCtx
from hpc_bridge.ledger import Ledger, Owner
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


def another_swarm(led: Ledger, sid: str, *, coordinator: str, root: str | None, serves: str = "",
                  now: float = 0.0) -> str:
    """Another open swarm of the ledger, as `sid` is but for who asked for it (`root` None: no conversation known), its
    id. `serves`: it has a running job of one node, where a program advertises a service of that name."""
    row = led.swarm(sid)
    assert row is not None
    other = f"swm-{uuid.uuid4().hex[:12]}"
    terms = {**json.loads(row["terms"]), "coordinator": coordinator}
    led.ask_swarm(other, facility=row["facility"], endpoint_id=row["endpoint_id"], root_id=root, identity=row["identity"],
                  coordinator=coordinator, terms=terms, digest=uuid.uuid4().hex, owner=Owner.here())
    with led._tx(immediate=True) as c:   # (one that nobody confirmed is closed at the next swarm that is asked for)
        c.execute("insert into swarm_confirm (swarm_id, digest, identity, iat, id_token, confirmed_at) values "
                  "(?, 'd', 'someone', ?, 'made up', ?)", (other, time.time(), time.time()))
    led.update_swarm(other, state="open", envelope_id=f"env-{other[4:]}")
    if serves:
        job, agent = f"job-{other[4:]}", str(uuid.uuid4())
        with led._tx(immediate=True) as c:
            c.execute("insert into job (id, envelope_id, state, source, worst_case, created_at, native_id, started_at) "
                      "values (?, ?, 'running', 'swarm', 1.0, ?, '9001', ?)", (job, f"env-{other[4:]}", now, now))
        led.update_swarm(other, job_id=job, mailbox=str(uuid.uuid4()))
        led.add_swarm_nodes(other, job, 1)
        set_node(led, other, 0, state="free", counterpart=agent, host="y9001")
        assert services.take(led, "job", job, {
            "v": 1, "kind": "services", "agent": agent, "seq": 1, "t": now - 5, "host": "y9001", "node": 0,
            "swarm": other, "job": job, "fabric_host": "10.30.0.1", "services": [
                {"name": serves, "port": 7000, "protocol": "http", "ready": True, "listening": True,
                 "loopback_only": False, "meta": {}}]}, now)
    return other


def set_node(led: Ledger, swarm_id: str, idx: int, **fields: Any) -> None:
    """Number `idx` of what the swarm gives out, with these fields: each on its slice or on its node, as the ledger
    keeps them. A `state` that is a slice's own (free, assigned, draining) is one of a node that is up."""
    at = led.swarm_slice(swarm_id, idx)
    assert at is not None
    node = {k: fields.pop(k) for k in _NODES & fields.keys()}
    if (state := fields.get("state")) is not None:
        node["state"] = "up" if state in ("free", "assigned", "draining") else fields.pop("state")
    led.update_swarm_nodes(swarm_id, {(at["job_id"], at["node_idx"]): node}, {idx: fields})
