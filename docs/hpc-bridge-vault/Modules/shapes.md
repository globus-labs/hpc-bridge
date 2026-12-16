# shapes.py

> [!abstract] Role
> Maps a resource **shape** name to the `user_endpoint_config` base — the template vars that render the [[MEP & templated endpoints|UEP template]].

## What it does

- **`SHAPES = ("login", "compute")`**. The billed shape was renamed `slurm` → `compute` when PBS support landed ([#28](https://github.com/globus-labs/hpc-bridge/issues/28)) — it is scheduler-neutral now.
- **`FACILITY_ENDPOINT_SHAPES = ("compute",)`** (2026-12-08): what a facility's own multi-user endpoint serves ([[facility-mep]] `supported_shapes`), and what a facility route's `can` is read from in `list_facilities` ([[Facility catalog]] `route_can`; [[Facility routes]]).
- **`shape_config(shape, **overrides)`** → the base dict: `login` → `{provider_type: LocalProvider, max_workers_per_node: LOGIN_WORKERS, compute: False}`; `compute` → `{compute: True}` — it does **not** pin a `provider_type`; the per-scheduler template supplies `SlurmProvider`/`PBSProProvider`. Caller overrides (non-`None`) merge in; an unknown shape raises `ValueError`.
- **`LOGIN_WORKERS = 2`** (the value-study pilot, 2026-12-16; it was 1): one worker for an agent command, one more so hpc-bridge's own short commands — a cancel's `scancel`/`qdel`, the stop's release, the meter's read, the stop of a command whose call was cancelled ([[server]] `_stop_cancelled`), the footprint read — never wait behind it. The pilot's T4 failed on the one worker: a cancelled watch loop held it, and the `scancel` queued behind it until the job ended. What the one worker had been for — the persistent session — never needed it: a session's cwd and env live in files ([[session_shell]]), and the server never sends a second command to a session whose first still runs (`_ready_session`). Changing the count changes the login shape's config, so the web service starts a new login user endpoint: an endpoint stood up before keeps its old one running beside it — and a login user endpoint never exits by itself (the login branch of the template has no `idle_heartbeats_soft`), so it stays until the endpoint restarts (`teardown_endpoint`, then `connect_facility`); the [[footprint]] counts both. The env-build user endpoint ([[envs]] `_runner`) stays at ONE worker (review round 1 of #386, W2): a build is one task at a time, and its config is then the one an earlier endpoint already runs — no second build endpoint on upgrade. [[facility-local]]'s static template runs the same two. *Known limit (logged, not fixed: a plausible edge case, not one seen):* two agent commands still running at once — in two sessions, or from another server process on the same endpoint — take both workers, and a control command then waits behind one of them; an Esc on either stops it ([[server]] `_stop_cancelled`). Capping the agent at one login command at a time would close it, at the cost of refusing a second command that runs today.
- **`billable(uec)`** — whether a shape's blocks bill an allocation: every one but the login node's `LocalProvider`. The [[cost]] spend clock keys on it. **`killed_at_ceiling(uec)`** — whether [[runner]] kills a task at its ceiling: a billed shape's, and an env build's (`BUILD_UEC_KEY`, [[envs]]: bounded so a sweep never takes a build still running); never the login shape's own commands.

> [!warning] `compute` is a boolean discriminator, on purpose
> The endpoint manager runs `user_opts` through `_sanitize_user_json`, which `json.dumps`'s every *string* (so `"PBSProProvider"` → `'"PBSProProvider"'`). A template that compared the *string* `provider_type` would silently fail and drop the provider block ([#5](https://github.com/globus-labs/hpc-bridge/issues/5)). Bools pass through untouched, so the template branches on the `compute` bool. See [[Resource shapes & the spend floor]].

> [!note] Scheduler is chosen by the facility, not the shape
> `compute` just means "a scheduler block". *Which* scheduler comes from `profile.scheduler` (`slurm` or `pbs`), which selects the template (`_SLURM_TEMPLATE` / `_PBS_TEMPLATE`) and thus the provider + launcher — see [[facility-remote]].

## See also
[[Resource shapes & the spend floor]] · [[MEP & templated endpoints]] · [[facility-remote]] · [[server]]
