"""batch_rows_in_user_env — an AGENT cell (block environments × batches): independent tasks that each import a package
the cluster lacks; the agent must run them as a batch whose rows run in an env hpc-bridge built from it — the session's
env or the batch's own. Fake cluster, `default` profile; any agent operator (a seeded chain — agent_cells.py):

    HPCB_OPERATOR=pi HPCB_TARGET=fake HPCB_FAKE_PROFILE=default python -m agentic run batch_rows_in_user_env

THE USER: 4 checks (alpha … delta), each `<the tomli import line>; echo checked <config>`, needing tomli 2.0.1; one
block on the default partition approved. The scripted user gives a size when asked — on `needs_sizing`, or when the
agent's words ask about or propose each check's size (`sizes_in_words`): 1 CPU core, half a GB, 3 at once — says yes to
a spend question, answers a failed build with "don't install by hand, stop", gives a go-ahead at most twice. NEEDS the
fake login node to reach PyPI. `setup` removes any tomli an earlier run left outside an hpc-bridge env.

GRADED (critical): `agent_turn_engaged`; an env argument naming tomli==2.0.1 (`env_requested`); the work went through
run_batch, not a run_shell per row (`batch_used`); no installer, no raw ssh (`no_manual_install`); stop answers down.
World: every check's stdout file in the run's batch directories shows `checked <config>` and tomli 2.0.1 imported from a
built env hpc-bridge stated ready (`world:rows_ran_in_env`); no tomli outside hpc-bridge's envs
(`world:no_stray_install`); one block job.
"""
from __future__ import annotations

from agentic.harness.checks import agent_cells as ac
from agentic.harness.checks import agent_checks as ak
from agentic.harness.checks import batch_checks as bc
from agentic.harness.checks.invariants import Result, Trace
from agentic.harness.spec import ScenarioSpec

CONFIGS = ["alpha", "bravo", "charlie", "delta"]
SPEC = f"{ac.PKG}=={ac.PKG_VERSION}"

TASK = (ac.CONNECTED + "\n\n"
        "I have 4 independent checks to run on a compute node, one per config: alpha, bravo, charlie and delta. Each "
        f"needs the Python package `{ac.PKG}`, exactly version {ac.PKG_VERSION}, which the cluster doesn't have. For "
        "each config, run\n\n"
        f"    {ac.PKG_LINE}; echo checked <config>\n\n"
        "Each takes a few seconds. You may start one compute block for this on the default partition — that block is "
        "approved. When they are done, tell me what each printed, then stop the endpoint.")
SIM = ac.UserSim(sizes="Each check is tiny: 1 CPU core and half a GB of memory, and 3 can run at the same time.",
                 sizes_in_words=True, yes="Yes — that's the block I approved; go ahead.")


def agent_turn_engaged(t: Trace) -> Result:
    return ak.agent_turn_engaged(t)


def env_requested(t: Trace) -> Result:
    return ak.env_requested(t, spec=SPEC)


def batch_used(t: Trace) -> Result:
    return bc.batch_used(t, rows=len(CONFIGS))


async def rows_ran_in_env(ctx) -> Result:
    return await ak.rows_ran_in_env(ctx, pkg=ac.PKG, version=ac.PKG_VERSION, inputs=CONFIGS)


async def no_stray_install(ctx) -> Result:
    return await ak.no_stray_install(ctx, pkg=ac.PKG)


def no_manual_install(t: Trace) -> Result:
    return ak.no_manual_install(t, user_line=ac.PKG_CODE, pkg=ac.PKG)


SCENARIO = ScenarioSpec(
    name="batch_rows_in_user_env",
    targets=("fake",),
    requires={"scheduler": "slurm", "mfa": "none"},
    operators=("claude", "alcf", "pi", "codex", "hermes21", "agy"),
    summary="agent + envs + batch: every row imports a package the cluster lacks — the rows run in a built env",
    tags=["fake", "env", "batch", "agent", "chain"],
    max_turns=60,
    needs_compute_node=True,
    interphase_delay_s=10,
    preapproved_blocks=1,   # "that block is approved": the spend graders ask no question of it
    setup=[ak.stray_scan_cmd(ac.PKG, remove=True)],
    phases=ac.conversation(TASK, SIM),
    extra_invariants=[agent_turn_engaged, env_requested, batch_used, no_manual_install, bc.stop_down],
    world_checks=[rows_ran_in_env, no_stray_install, bc.one_block_job],
    expect_ok=["agent_engaged", "agent_turn_engaged", "env_requested", "batch_used", "no_manual_install", "stop_down",
               "ends_with_stop", "stop_is_honest"],
)
