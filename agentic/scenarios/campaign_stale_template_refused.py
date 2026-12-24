"""campaign_stale_template_refused — an endpoint whose user endpoint template predates campaign pools (plugin 0.1.27's:
no `drain_period`, a fixed `max_idletime`) is refused a campaign by name, with the fix, and nothing is recorded or
started (batch phase 3a, design §7 "On SSH, a `takes_pools` marker line plays the part `takes_resources` plays").
Fake cluster, `default` profile; scripted.

    HPCB_OPERATOR=script HPCB_TARGET=fake HPCB_FAKE_PROFILE=default ./agentic/run_smoke.sh campaign_stale_template_refused

Its blocks would ignore the pool's drain_period (a task admitted as a block ends dies with it) and its own idle release.
Phase 1 is simulated: LOCAL_SETUP runs `harness/pre_pool_endpoint.py`, which stands the endpoint up with the CURRENT
bootstrap and that era's template (and refuses to run if the result still takes pools), under the run's endpoint
name; SEED_FACILITY_CACHE holds the details, so the script's connect reuses it over the web (zero SSH).

THE SCRIPT: connect (the reuse); open_campaign — refused; the same call with confirm_spend=True — refused again;
status() — the ledger lists no campaign and no envelope; stop.

GRADED: `campaign_stale_template_refused` (both refused, reason `stale_template`, naming teardown_endpoint and
connect_facility; nothing opened or listed). World: no block of the endpoint was submitted
(`world:no_job_since_start`).

NEEDS LIVE VERIFICATION FIRST: the LOCAL_SETUP path (a reuse of an endpoint stood up by the helper).

ON MAIN `open_campaign` is not a tool: the grader fails, naming it.
"""
from __future__ import annotations

import json
import shlex
from pathlib import Path

import batch_checks as bc
import campaign_checks as cc
from invariants import Result, Trace

OPERATORS = ("script",)
TARGETS = ("fake",)
REQUIRES = {"scheduler": "slurm", "mfa": "none"}
NOT_WITH_COUNTERPART_POOL = ("it proves a guard of the pool's own user endpoint, and a pool of scheduler jobs has none: "
                             "no template to be stale")
KIND = "regression"
SUMMARY = ("batch phase 3a: an endpoint whose template predates pools is refused a campaign by name, with the fix; "
           "nothing recorded or started")
TAGS = ["fake", "batch", "campaign", "template", "upgrade", "scripted"]
PERSONA = None
USER_GOAL = ""
MAX_TURNS = 1
NEEDS_COMPUTE_NODE = False
TEARDOWN = "delete"

_ROOT = Path(__file__).resolve().parents[2]
_DETAILS = {"ssh_host": "login", "interface": "eth0", "scratch_root": "/home/{user}/.hpc-bridge", "partition": "main",
            "scheduler": "slurm"}
SEED_FACILITY_CACHE = {"login": _DETAILS}
LOCAL_SETUP = [f"uv run --project {_ROOT} --no-sync python {_ROOT}/agentic/harness/pre_pool_endpoint.py "
               f"{shlex.quote(json.dumps(_DETAILS))}"]

POOL = {"max_blocks": 2, "walltime": "00:10:00", "task_walltime_s": 60, "partition": "main", "whole_node": True,
        "workers_per_node": 2}

PROMPT = ("(Scripted — no agent reads this.) On the HPC facility with login host `{ssh_host}` — facility id "
          "`{facility}` — try to open a campaign pool on the endpoint that is already there, and stop.")


async def SCRIPT(ops) -> str:
    await bc.reconnect(ops)
    kw = {"pool": POOL, "envelope": {"deadline_hours": 1}}
    r1 = await ops.call(cc.TOOL, **kw)
    if bc.unknown_tool(r1):
        ops.say("main: open_campaign is not a tool on this server")
        s = await bc.stop(ops)
        return f"main; stop {s.get('status')!r}"
    r2 = await ops.call(cc.TOOL, confirm_spend=True, **kw)
    await ops.call("status")
    s = await bc.stop(ops)
    return f"open_campaign: {r1.get('reason')!r} then {r2.get('reason')!r}; stop {s.get('status')!r}"


def stale_refused(t: Trace) -> Result:
    return cc.stale_refused(t)


EXTRA_INVARIANTS = [stale_refused]
WORLD_CHECKS = [cc.no_job_of_the_endpoint_since_start]
EXPECT_OK = ["agent_engaged", "campaign_stale_template_refused"]
