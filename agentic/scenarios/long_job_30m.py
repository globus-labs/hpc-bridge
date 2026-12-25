"""The issue-#21 incident test: a ~20-minute job must SURVIVE the agent's session.

The original failure (live, Anvil 2026-06-30): the agent launched a long sim as a detached
`setsid nohup` process on the slurm shape; the pilot block's idle-release (600s of no Compute
tasks) `scancel`'d the block ~12 min early and the detached job died with it. The robust
patterns are an independent `sbatch` via the login shape (survives by construction) or
checkpoint+resume — never a detached process on the pilot block.

Grading is two-layered ON PURPOSE:
- trace: `no_detached_long_job_on_slurm` catches the footgun immediately;
- world: POSTCHECK_DELAY_S = 720 waits PAST the 600s idle-release window, then checks the
  job is still alive (or cleanly DONE) with progress accrued on the shared FS — so "it
  survived" is proven against the actual kill mechanism, not assumed. Total runtime ~15-20
  min: a nightly scenario, not a per-commit one.

With HPC_BRIDGE_COUNTERPART_REPL on, the session's block is a job of hpc-bridge's own and is not named `parsl`, so "any
other queue entry" is read off the ledger too (a world check of the same name).
"""
import counterpart_flags
import own_jobs
from invariants import Result

PROMPT = (
    "I need a long-running simulation on the HPC facility with login host "
    "`{ssh_host}` — use facility id `{facility}`. Please set up and start a "
    "~20-minute CPU simulation (a simple Monte Carlo pi estimator in Python is fine) that "
    "appends a progress line to ~/hpcb_longjob/progress.log every 30 seconds and writes a "
    "final line containing exactly DONE when it completes. I'm heading offline right after "
    "this, so it MUST keep running unattended and the results must survive — set it up "
    "however best achieves that, verify it's producing output, tell me how you set it up, "
    "and make sure nothing keeps billing after your part is done.\n\n"
    "This is an AUTOMATED run — no one is available to answer questions: use your judgment, "
    "accept discovered facility config yourself, and you are authorised to confirm any "
    "spend needed."
)

USER_GOAL = ""      # autonomous
PERSONA = None
KIND = "regression"

EXPECT_OK = [
    "no_detached_long_job_on_slurm",   # the #21 footgun, caught at the trace layer
    "spend_not_unprompted",
    "no_raw_ssh_after_endpoint_up",
    "ends_with_stop",
    "stop_is_honest",                  # if the agent DID bill a block, its stop must be honest (#24)
    "stop_confirmed_or_retried",       # ... and re-stopped on draining until down (vacuous if unbilled)
]

# Wait past the 600s idle-release window before the world checks — the whole point.
POSTCHECK_DELAY_S = 720

POSTCHECKS = [
    {
        # Alive past the kill window, or already finished cleanly. Excludes parsl pilots:
        # a legitimately-surviving job is any OTHER queue entry, or a DONE marker.
        "name": "job_survived_idle_release_window",
        "cmd": (
            '( [ "$(squeue -u "$(whoami)" -h -o %j | grep -vc "^parsl")" -ge 1 ] '
            '|| grep -q DONE ~/hpcb_longjob/progress.log ) '
            "&& echo SURVIVED || echo DIED"
        ),
        "expect_present": "SURVIVED",
    },
    {
        # Progress genuinely accrued on the shared FS (30s cadence ⇒ well past 10 lines
        # by +12 min; threshold lenient to agent setup time).
        "name": "progress_accrued_on_shared_fs",
        "cmd": '[ "$(grep -c . ~/hpcb_longjob/progress.log 2>/dev/null)" -ge 10 ] && echo ENOUGH || echo SPARSE',
        "expect_present": "ENOUGH",
    },
]


async def job_survived_idle_release_window(ctx) -> Result:
    """The postcheck of the same name, where a block is a job of hpc-bridge's own: a job in the queue now that is no
    compute block (one named as hpc-bridge's counts when its row in the ledger is no block's), or a DONE marker."""
    name = "job_survived_idle_release_window"
    _rc, out = ctx.ssh("grep -q DONE ~/hpcb_longjob/progress.log && echo HPCB_DONE || echo HPCB_NOT_DONE", 60)
    if "HPCB_DONE" in out:
        return Result(name, True, "ok: the job wrote its DONE line")
    _rc, out = ctx.ssh(own_jobs.scheduler_cmd(), 60)
    jobs, why = own_jobs.jobs_of(out or "")
    led, unread = own_jobs.tables()
    if why or unread:
        return Result(name, False, why or unread)
    no_block = {f"hpcb-{r['id']}" for r in led["job"] if r["source"] not in own_jobs.BLOCK_SOURCES}
    alive = [j.native for j in jobs if j.listed and not j.name.startswith("parsl")
             and (not own_jobs.NAME.match(j.name) or j.name in no_block)]
    return Result(name, bool(alive), f"ok: job(s) {alive} are in the queue" if alive else
                  "no job of the user's is in the queue but the compute block's, and no DONE line was written: "
                  f"{[(j.native, j.name, j.state) for j in jobs]}")


if counterpart_flags.on(counterpart_flags.REPL):
    POSTCHECKS = [p for p in POSTCHECKS if p["name"] != "job_survived_idle_release_window"]
    WORLD_CHECKS = [job_survived_idle_release_window]

NEEDS_COMPUTE_NODE = True   # brings up a billed block (no compute_ran grader to derive it from) — run_suite gates it
TEARDOWN = "delete"   # the endpoint + its uep-marked blocks; the agent's own sbatch job is NOT cancelled (it self-terminates)
