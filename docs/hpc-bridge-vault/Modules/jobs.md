# jobs.py (retired)

> [!info] Split in consolidation Stage 6 ([[Consolidation blueprint 2026-12]])
> `jobs.py` (about 6.3k lines) was split, with no change of behaviour, into three strict-mypy modules; each imports only the ones below it:
> - [[sched_channel]] — the login channel bound to the endpoint a tool call started on, the re-bind guard, an SSH connection already open, the scheduler's cancel and the read of jobs' requests, the facility's directives, pricing and figures.
> - [[governance]] — the budget envelope (opening, ownership, ceilings, admission), the meter's ledger side (`tick`, `record_reading`, the walltime bound, catch up on connect) and the reservations held against it (a compute block's, a campaign's).
> - [[sched_jobs]] — `submit_job` (arrays, dependencies, the frozen job.sh), `status` / `cancel` of `job-` and `env-` ids, D2's gate and adopt, and the stop's and teardown's Jobs-mode step.
>
> A `jobs.X` in an older note (the Planned/ designs, the CHANGELOG) is the same name in one of the three. `tests/test_sched_layers.py` holds the layering: each imports alone, none imports one above it, and a test's patch names the layer whose code reads the name.
