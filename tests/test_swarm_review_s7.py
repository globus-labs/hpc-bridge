"""Swarms: the 2026-12 code review's slice 7 (its probes p1–p9, made tests; each written failing first against 8497de8).

1. (C3) No ledger means no swarm: on a state dir the ledger cannot live on (a network filesystem) a single agent's
   stop and billed bring-up still answer, and a single agent's look for swarms never creates the ledger.
"""
from __future__ import annotations

import pytest

from tests.swarm_world import pbs_world
from tests.test_swarm_phase3 import _as
from tests.test_swarm_phase3 import pytestmark as _phase3_marks

pytestmark = _phase3_marks


# ---- 1. (C3) no ledger means no swarm ------------------------------------------------------------------------------------

async def test_on_a_network_filesystem_the_single_agents_stop_and_bring_up_still_answer(tmp_path, monkeypatch):
    from hpc_bridge import ledger, server

    w = pbs_world(tmp_path)
    w.app.ledger = None                                       # a single agent: nothing opened the ledger yet
    monkeypatch.setattr(ledger, "fs_type", lambda p: "nfs")  # its state dir is on NFS (a lab workstation's home)
    st = await server._stop_endpoint(w.app)                  # the spend-stopping path: never an exception
    assert st.status in ("down", "draining"), st
    w.app.ledger = None
    out = await _as(w.app, None, "ensure_endpoint_up")       # the billed shape, asked with no yes
    assert out.status == "needs_confirmation", out


async def test_a_single_agents_look_for_swarms_never_creates_the_ledger(tmp_path, monkeypatch):
    import os

    from hpc_bridge import swarm, swarm_nodes
    from hpc_bridge.agents import resolve

    w = pbs_world(tmp_path)
    w.app.ledger = None
    path = os.path.join(os.environ["HPC_BRIDGE_STATE_DIR"], "ledger.sqlite3")
    if os.path.exists(path):
        os.remove(path)
    assert swarm.spend_refusal(w.app, resolve(None)) is None
    assert swarm_nodes.live(w.app) == []
    assert not os.path.exists(path) and w.app.ledger is None
