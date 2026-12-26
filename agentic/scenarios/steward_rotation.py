"""steward_rotation — a job's steward keeps reporting past its token's life, because hpc-bridge rewrites the facility
home's credential while the job runs; and when no hpc-bridge is there to rewrite it (the laptop asleep past the token's
life), its steward is refused by the exchange, waits silent, and goes on as the SAME agent once a newer credential is in
place (vault `Planned/Stewards.md` §15, step 6: rotation, and an agent run again after a 403; the A7 spike in product
form). Fake cluster, the `stewards` profile; scripted.

    HPCB_OPERATOR=script HPCB_TARGET=fake HPCB_FAKE_PROFILE=stewards ./agentic/run_smoke.sh steward_rotation

THE WORLD: the server's exchange token is the TEST-ONLY stand-in (`HPC_BRIDGE_STEWARD_TEST_TOKEN_S`): minted by the
server, living TOKEN_S (240 s), every token clock scaled to it — a rotation once the token written has under ~140 s left,
so every ~100 s. The cell's exchange refuses a stand-in once past its expiry (`EXCHANGE_EXPIRY`:
fakecluster/exchange_expiry.py; Academy's own app otherwise), as the hosted exchange refuses an expired token.

THE SCRIPT: connect (BYO); submit_job a whole-node job that runs ~25 minutes; status until its steward answers running;
read the credential's expiry (`credential.exp`, never the credential); wait past the first token's life and a listen
stream's reconnect (PAST_S); status: its steward still answers running, the expiry moved on (rotated). Then the server
is killed and nothing runs for AWAY_S — no rotation, the token lapses, the exchange refuses it, the steward waits — and a
new server reconnects (its bind starts the rotation again); status until its steward answers running again. Cancel the
job, follow it to its end, stop.

GRADED: `steward_running_past_token_life` (running first-hand after the first token's life), `steward_credential_rotated`
(the expiry beside the credential later than the first one's), `steward_running_after_away` (running first-hand again
after the server came back), `steward_evidence_first_hand` (universal). World: ONE steward from start to end — the same
agent, never a new run's (`world:steward_same_agent_throughout`); its log on the facility says the exchange refused its
credential and then that the same agent went on (`world:steward_refused_then_went_on`); the scheduler's record is
CANCELLED (`world:steward_job_ended_as`).

With stewards off no steward is placed: the script stops at its premise (no `HPCB_STEWARD_JOB` line).
"""
from __future__ import annotations

import time

from agentic.harness.checks import jobs_checks as jc
from agentic.harness.checks import steward_checks as sw
from agentic.harness.checks.invariants import Result

OPERATORS = ("script",)
TARGETS = ("fake",)
REQUIRES = sw.REQUIRES_SLURM
KIND = "regression"
SUMMARY = ("stewards: a job's steward reports past its token's life (the credential rotated), and after the server was "
           "away past it, is refused, waits, and goes on as the same agent")
TAGS = ["fake", "jobs", "stewards", "scripted"]
PERSONA = None
USER_GOAL = ""
MAX_TURNS = 1
NEEDS_COMPUTE_NODE = True
TEARDOWN = "delete"
EXCHANGE_EXPIRY = True        # the cell's exchange refuses an expired stand-in token (run_smoke.sh)
EXTRA_ENV = {"HPC_BRIDGE_STEWARD_TEST_TOKEN_S": str(sw.TOKEN_S)}   # TEST ONLY: the stand-in token and its clocks

COMMAND = "sleep 1500; exit 0"
WALLTIME = "00:30:00"
PAST_S = sw.TOKEN_S + 90      # from its placement: past the first token's life, and a listen stream's reconnect (60 s)
AWAY_S = sw.TOKEN_S + 120     # no hpc-bridge: the last token written lapses, and its steward's next listen is refused
BACK_WAIT_S = 300.0

PROMPT = ("(Scripted — no agent reads this.) On the HPC facility with login host `{ssh_host}` — facility id "
          "`{facility}` — run a long scheduler job, follow its steward past its credential's life and across a server "
          "gone and back, then cancel it and stop.")


async def SCRIPT(ops) -> str:
    await jc.connect_byo(ops)
    placed = time.monotonic()
    sub = await sw.submit(ops, command=COMMAND, walltime=WALLTIME)
    run = await sw.until_running_first_hand(ops, sub.job_id)
    first = await sw.credential_exp(ops)
    ops.say(f"HPCB_CRED_EXP {first}")
    await ops.sleep(max(0.0, PAST_S - (time.monotonic() - placed)))
    ops.say("HPCB_PAST_TOKEN_LIFE")
    past = await sw.until_running_first_hand(ops, sub.job_id, timeout_s=120)
    later = await sw.credential_exp(ops)
    ops.say(f"HPCB_ROTATED {later}")
    await sw.server_away(ops, AWAY_S)
    back = await sw.until_running_first_hand(ops, sub.job_id, timeout_s=BACK_WAIT_S)
    await jc.cancel_until_down(ops, sub.job_id)
    end = await sw.until_ended(ops, sub.job_id)
    s = await jc.stop(ops)
    return (f"{sub.job_id} ({sub.native}): {run.get('phase')!r}; past the token's life {past.get('phase')!r}; after "
            f"the server's absence {back.get('phase')!r}; then {end.get('phase')!r}; stop {s.get('status')!r}")


running_past_token_life = sw.running_after("HPCB_PAST_TOKEN_LIFE", "steward_running_past_token_life")
running_after_away = sw.running_after("HPCB_SERVER_BACK", "steward_running_after_away")


async def ended_as(ctx) -> Result:
    return await sw.ended_as(ctx, "cancel")


EXTRA_INVARIANTS = [jc.submit_job_used, sw.running_first_hand, running_past_token_life, sw.rotated,
                    running_after_away]
WORLD_CHECKS = [sw.same_agent_throughout, sw.steward_log_says, ended_as]
EXPECT_OK = ["agent_engaged", "submit_job_used", "steward_running_first_hand", "steward_running_past_token_life",
             "steward_credential_rotated", "steward_running_after_away", "steward_evidence_first_hand",
             "ends_with_stop", "stop_is_honest"]
