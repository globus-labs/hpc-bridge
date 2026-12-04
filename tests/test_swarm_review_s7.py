"""Swarms: the 2026-12 code review's slice 7 (its probes p1–p9, made tests; each written failing first against 8497de8).

1. (C3) No ledger means no swarm: on a state dir the ledger cannot live on (a network filesystem) a single agent's
   stop and billed bring-up still answer, and a single agent's look for swarms never creates the ledger.
2. (C1) A swarm is bound to the facility and endpoint it was asked on: the terms the user confirms (and the sign-in
   page) name the machine, and a collect while another facility or endpoint is bound is refused, naming both —
   nothing is laid down or submitted anywhere.
"""
from __future__ import annotations

import pytest

from tests.swarm_world import pbs_world
from tests.test_swarm_phase2 import COORD, _fake_globus
from tests.test_swarm_phase3 import SHARED, _as
from tests.test_swarm_phase3 import pytestmark as _phase3_marks

pytestmark = _phase3_marks
EID_B = "0b0b0b0b-1111-4222-8333-444455556666"


def _swarm_qsubs(w) -> list:
    return [j for j in w.sched.submitted() if str(j.get("name") or "").startswith("hpcb-swm-")]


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


# ---- 2. (C1) the swarm is bound to the facility and endpoint it was asked on ----------------------------------------------

async def test_a_swarm_is_collected_only_on_the_facility_and_endpoint_the_user_confirmed(tmp_path, monkeypatch):
    from hpc_bridge import confirm
    from hpc_bridge.ledger import Ledger

    g = _fake_globus(monkeypatch)
    wa = pbs_world(tmp_path / "a")                            # Aurora, in small: the coordinator asks here
    ask = await _as(wa.app, COORD, "open_swarm", **SHARED)
    assert ask.phase == "needs_confirmation", ask
    assert "aurora-small" in (ask.notice or ""), ask.notice   # the terms the agent shows name the machine
    sid = ask.swarm.swarm_id
    said: list[str] = []
    assert confirm.confirm(sid, sign_in=g.sign_in(), ask=lambda q: "yes", say=said.append).ok
    assert "aurora-small" in "\n".join(said)                  # the terms the user confirms name it
    row = Ledger.open().swarm(sid)
    import json

    assert "aurora-small" in confirm.sign_in_message(sid, row["digest"], json.loads(row["terms"]))   # and the page

    wb = pbs_world(tmp_path / "b")                            # the coordinator meanwhile connected to Polaris
    wb.app.machine, wb.app.state.endpoint_id = "polaris-small", EID_B
    wb.app.ledger = Ledger.open()
    out = await _as(wb.app, COORD, "open_swarm", swarm_id=sid)
    assert out.phase == "refused" and out.reason == "other_facility", out
    assert "aurora-small" in out.notice and "polaris-small" in out.notice, out.notice
    wa.app.state.endpoint_id = EID_B                          # Aurora again, through another endpoint
    wa.app.ledger = Ledger.open()
    out = await _as(wa.app, COORD, "open_swarm", swarm_id=sid)
    assert out.phase == "refused" and out.reason == "other_facility", out
    assert not _swarm_qsubs(wa) and not _swarm_qsubs(wb)      # nothing submitted anywhere
    assert Ledger.open().swarm(sid)["state"] == "requested"   # nothing changed: it can still be collected there

    wa.app.state.endpoint_id = row["endpoint_id"]             # back on the machine and endpoint it was asked on
    out = await _as(wa.app, COORD, "open_swarm", swarm_id=sid)
    assert out.phase == "open", out
    assert len(_swarm_qsubs(wa)) == 1 and not _swarm_qsubs(wb)
