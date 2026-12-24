# sched_adapter.py

> [!abstract] Role
> The batch scheduler as one typed seam: what differs between Slurm and PBS Pro — the commands hpc-bridge sends, how it reads their answers, the directive a job script carries, and the facts readers branch on — said once, here, instead of `"qdel" if sched == "pbs" else "scancel"` at every reader.

## Why
Consolidation Stage 5 (PR 1a, [[Consolidation blueprint 2026-12]] Part 2 item 4, [[Consolidation critique 2026-12]] §3.2): about a hundred `== "pbs"` / `== "slurm"` branches were scattered across [[jobs]], [[swarm_sched]], [[work_queue]], [[queues]] and a dozen other modules, each choosing a command word or a rule on its own. The adapter is the one place a reader asks, and the place a third scheduler would be added.

## How it works
- **`SchedulerAdapter`** (a Protocol) and its two implementations, **`SlurmAdapter`** and **`PbsAdapter`** (frozen dataclasses; the singletons `SLURM` and `PBS`). Each has:
  - its **words**: `submit` (sbatch | qsub), `cancel` (scancel | qdel), `accounting` (sacct | qstat), `directive` (#SBATCH | #PBS), `queue_word` (partition | queue), `user_jobs_listing` (`squeue -u $USER` | `qstat -u $USER`), `start_plan_words`, `job_id_env` (the job's own id inside it), `default_block_walltime` (what parsl's provider gives a block whose config sets none: 00:10:00 | 00:20:00);
  - its **commands**: `meter_cmd(since, now)` and `parse_meter(raw)` ([[meter]]'s sacct or qstat read and its parser), `meter_mark` (that read's first line), `list_ids(user)` (the user's job ids, one a line), `pick_waiting(marker)` (from a release's own listing, the jobs that had not started: [[scheduler_ops]]; on PBS a job with a start time, `stime`, has started, though it may be held or queued again), `job_name_directive(name)`, `end_command(ids)` (the user's own cancel);
  - its **facts**: `has_deadline` (a job can carry a deadline the scheduler enforces: Slurm's `--deadline`; PBS has none), `pool_overrun_blocks` (how many blocks a campaign pool may start past its horizon: 1 | 2), `states_billing` (Slurm states a job's billing; PBS never does, so [[sched_channel]] `held_rate` costs it), `accounting_misses_queued` (sacct has no row for an array's pending tasks; squeue fills them), `arrays_must_rerun` (qsub refuses a non-rerunable array), `has_select` (PBS sizes a chunk with a select), `bare_walltime_is_seconds` and `binds_worker_cpus` (how parsl's provider reads a rendered config: [[uep_template]]), `lists_ended_jobs` (PBS's `qstat -x`), `suffixes_array_tasks` (Slurm's `<job>_<task>`), `reads_foreign_directives` (sbatch translates `#PBS` lines; qsub reads only its own), `tests_a_submit` (sbatch `--test-only`), `plans_array_starts`, `route_gpus_per_node` (a route's default GPUs per node is a Slurm option of its own).
- **`adapter_for(name)`**: the reader's entry point — PBS's for "pbs", Slurm's for anything else (None, "" or a name it does not know), the default every reader had. **`scheduler_named(name)`** is the strict one (None for a name that is neither), for the readers that asked `== "slurm"`. **`of(name)`** maps the `SchedulerName` literal exhaustively. On the bound facility: [[context]] `sched_of(app)`.
- **Whole-body differences** — a job script's header, the sampler launch, the cancel script ([[sched_jobs]], [[sched_channel]]); a swarm's listing, its parse and its job script's hosts ([[swarm_sched]]); a pool's listing ([[parsl_pool]] `listing_cmd`) — dispatch on `adapter.name` with `match` and `typing.assert_never`: a third scheduler is a type error at every such site.
- **A leaf.** It imports nothing of hpc_bridge at import time (the meter is read when its methods run), so the strict leaves [[uep_template]] and [[resources]] read it too. It is strict under mypy.

## What it does not hold
- [[counterpart]]'s own scancel / qdel (`Steward.end_command`): the node program is uploaded to the nodes and cannot import hpc_bridge.
- The Parsl provider templates and the pilot and release queries of the SSH personal route ([[facility-remote]], [[scheduler_ops]]): Stage 11 of the consolidation deletes that stack, so they keep their own branches.
- [[discovery]]'s parse of what a login node printed (the boundary where the scheduler's name is learnt), the PBS directive grammar ([[uep_template]] `_directive_problem`) and PBS's queue-placed sizing rule ([[resources]] `effective`).

These 18 comparisons on the raw name are held at a per-module ceiling by `tests/test_typed_seams.py`; lower it when one goes.

## See also
[[facility-base]] (the facility seams beside it) · [[sched_channel]] · [[sched_jobs]] · [[swarm_sched]] · [[work_queue]] · [[meter]] · [[queues]]
