"""Fix PR A of the 2026-12 code review ("spend honesty"): a bill or spend figure must never understate, and "not known"
beats a wrong 0. One section per finding (the review's SUMMARY.md Tier 1, #1–#9 minus #7), each written from its
hermetic probe and run red on main at d10391c first.

- #1 (slice 3 C1): `session_spend` read 0.0 on every billed result unless HPC_BRIDGE_CHARGE_FACTOR was set, and no
  facility sets it. Now: null ("not known") once a billable block has run and no factor is configured.
- #2 (slice 6 C2): submit_job(adopt=…) of a job with no time limit reserved 0, freeing envelope room while it ran.
- #3 (slice 6 C3): the handoff's worst case ignored drain_period (the pool's formula had the fix).
- #4 (slice 6 C1): on PBS, cancel('job-…', 'drain') ran qdel and killed a running job.
- #5 (slice 6 C5): a campaign opened on a dead session's envelope skipped HPC_BRIDGE_ENVELOPE_MAX.
- #6 (slice 6 C6): an adopted job took the envelope's deadline, so the user's own earlier job was cancelled at it.
- #8 (slice 2 C3): the per-task ceiling returned 124 but never killed the command.
- #9 (slice 4 E2): the canary's nvidia-smi and qstat -f had no time limit, so a hung one made each fresh check take
  its whole walltime, past the client's wait.
"""
from __future__ import annotations

import json
import os
import shutil
import subprocess
import time
from pathlib import Path
from types import SimpleNamespace

import pytest

from hpc_bridge import config, cost
from hpc_bridge.context import AppCtx, ShapeRuntime
from hpc_bridge.models import EndpointStatus, PartitionShape, ShellOutcome
from hpc_bridge.profile import Profile
from tests.fake_sched import FakeSched
from tests.fakes import FakeFacility
from tests.test_batch_phase2a import WORKQ, _app, _confirmed, _new_session

_BASH = shutil.which("bash")
pytestmark = [pytest.mark.skipif(_BASH is None, reason="needs bash")]


# ---- #1: session_spend says "not known", never a wrong 0 ------------------------------------------------------------

def _billed_hour(monkeypatch, app: AppCtx, nodes: int = 4) -> ShapeRuntime:
    """A billable block of `nodes` nodes, warm for one hour on the spend clock."""
    clock = {"t": 1000.0}
    monkeypatch.setattr(cost.time, "monotonic", lambda: clock["t"])
    rt = ShapeRuntime(user_endpoint_config={"nodes_per_block": nodes, "provider_type": "SlurmProvider"})
    app.shapes["compute"] = rt
    cost._settle_billing(rt, app, "warm")
    clock["t"] += 3600
    return rt


def test_1_charge_factor_is_not_known_unless_configured(monkeypatch):
    monkeypatch.delenv("HPC_BRIDGE_CHARGE_FACTOR", raising=False)
    assert config.charge_factor() is None
    monkeypatch.setenv("HPC_BRIDGE_CHARGE_FACTOR", "2.5")
    assert config.charge_factor() == 2.5
    monkeypatch.setenv("HPC_BRIDGE_CHARGE_FACTOR", "0")      # local dev, said explicitly: free
    assert config.charge_factor() == 0.0
    monkeypatch.setenv("HPC_BRIDGE_CHARGE_FACTOR", "lots")   # not a number: not known, never 0
    assert config.charge_factor() is None


def test_1_a_billed_block_with_no_charge_factor_reads_not_known(monkeypatch):
    monkeypatch.delenv("HPC_BRIDGE_CHARGE_FACTOR", raising=False)
    app = AppCtx(facility=FakeFacility(), profile=Profile(), charge_factor=config.charge_factor())
    _billed_hour(monkeypatch, app)                           # 4 nodes, warm 1 h
    assert cost._total_session_spend(app) is None
    out = cost._with_spend(app, ShellOutcome(phase="complete", block_state="warm"))
    assert out.session_spend is None and json.loads(out.model_dump_json())["session_spend"] is None
    st = EndpointStatus(status="up", block_state="warm", session_spend=cost._total_session_spend(app))
    assert json.loads(st.model_dump_json())["session_spend"] is None


def test_1_it_stays_not_known_after_the_block_is_released(monkeypatch):
    monkeypatch.delenv("HPC_BRIDGE_CHARGE_FACTOR", raising=False)
    app = AppCtx(facility=FakeFacility(), profile=Profile(), charge_factor=config.charge_factor())
    rt = _billed_hour(monkeypatch, app)
    cost._settle_billing(rt, app, "cold")                    # banked: the clock stops, the hour stays held
    assert rt.warm_since is None and cost._total_session_spend(app) is None


def test_1_a_configured_factor_prices_the_node_hours(monkeypatch):
    app = AppCtx(facility=FakeFacility(), profile=Profile(), charge_factor=2.0)
    _billed_hour(monkeypatch, app)
    assert cost._total_session_spend(app) == pytest.approx(8.0)   # 4 nodes × 1 h × 2.0


def test_1_nothing_billed_is_a_known_zero(monkeypatch):
    monkeypatch.delenv("HPC_BRIDGE_CHARGE_FACTOR", raising=False)
    app = AppCtx(facility=FakeFacility(), profile=Profile(), charge_factor=config.charge_factor())
    login = ShapeRuntime(user_endpoint_config={"provider_type": "LocalProvider"})
    app.shapes["login"] = login
    cost._settle_billing(login, app, "warm")                 # the free login shape never starts the clock
    assert cost._total_session_spend(app) == 0.0


async def test_1_a_warm_billed_block_says_its_spend_is_not_known(monkeypatch):
    from tests.test_mep_server import _app as _mep_app
    from tests.test_mep_server import _connect, _ensure_endpoint_up

    app = _mep_app()
    await _connect(app, monkeypatch)
    res = await _ensure_endpoint_up(app, shape="compute", confirm_spend=True)
    assert res.status == "up" and res.session_spend is None, res
    assert "not known" in (res.notice or "") and "not a free tier" in (res.notice or ""), res.notice
