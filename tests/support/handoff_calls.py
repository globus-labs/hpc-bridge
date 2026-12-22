"""`export_handoff` as the tests drive it, in the world of tests/support/facility_world.py (moved out of
tests/test_handoff_phase2b.py and tests/test_handoff_phase2b_r1.py). Used only by handoff tests: it goes with
`export_handoff`."""
from __future__ import annotations

from pathlib import Path

from hpc_bridge import server
from hpc_bridge.server import AppCtx
from tests.support.facility_world import SSH_EID, UEP_ID, _Block, _ssh_app

SSH_UEC = {"partition": "main", "walltime": "00:10:00", "max_blocks": 1}


async def _export(app: AppCtx, uec: dict, **kw):
    return await server._export_handoff(app, user_endpoint_config=uec, **kw)


async def _yes(app: AppCtx, uec: dict, **kw):
    """The handoff as an agent drives it: the call asks; the user's yes is the same call with confirm_spend=True."""
    ask = await _export(app, uec, **kw)
    assert ask.phase == "needs_confirmation", ask
    return ask, await _export(app, uec, confirm_spend=True, **kw)


def _sent(app: AppCtx) -> list[str]:
    """Every handoff canary sent, on any runner."""
    from hpc_bridge.runner import _CANARY_SENTINEL

    return [c for r in app.runners.built for c in r.commands if _CANARY_SENTINEL in c]


# ---- a stop or teardown while a handoff of the endpoint is unexpired --------------------------------------------------

SESSION_UEP = "9d8c7b6a-5f4e-4d3c-8b2a-1f0e9d8c7b6a"


async def _ssh_with_handoff(tmp: Path, *, lag: int = 0):
    """hpc-bridge's own endpoint with a fake Slurm on its login node: the session's block (job 2001, its own user
    endpoint) and loam's, exported through a handoff whose canary saw loam's user endpoint (job 2002)."""
    from tests.fake_sched import FakeSched

    sched = FakeSched(tmp / "sched", user="u")
    if lag:
        sched.knob(cancel_lag=lag)
    home = tmp / "home" / ".globus_compute"
    mine = sched.add_job(state="RUNNING", name="parsl.mine",
                         stdout=f"{home}/uep.{SSH_EID}.{SESSION_UEP}/submit_scripts/parsl.mine.stdout")
    loam = sched.add_job(state="RUNNING", name="parsl.loam",
                         stdout=f"{home}/uep.{SSH_EID}.{UEP_ID}/submit_scripts/parsl.loam.stdout")
    block = _Block(tmp, SSH_EID, scheduler="slurm", job=loam, pin=None, workers=2, sched=sched)
    app = _ssh_app(tmp, block=block)
    _ask, out = await _yes(app, {"partition": "main", "walltime": "00:10:00", "max_blocks": 1})
    assert out.phase == "exported" and out.record.endpoint.uep_id_seen == UEP_ID, out
    return app, sched, mine, loam, out
