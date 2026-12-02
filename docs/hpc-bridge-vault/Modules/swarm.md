# swarm.py

> [!abstract] Role
> Swarms, phase 2: the swarm's budget, opened only on the user's own confirmation. `open_swarm` states what a swarm may start, as the scheduler line a user would write, with its worst case. It opens only after the USER confirms those exact terms in their own terminal (`hpc-bridge confirm`, [[confirm]]). While a swarm is open in this server, only the agent that asked for it (its coordinator) may start spend. Nothing is submitted in phase 2. Design: [[Agent swarms]] §5–§7, §13 "Phase 2, as built".

## What it does

- **`terms_for`** (`:110`) checks the arguments, in HPC words, and refuses by name (`invalid`, the fix in the notice).
  - **Required:** `agents` and `walltime` (`HH:MM:SS`).
  - **Shape:** `nodes_per_agent` (default 1). `job_per_agent`: False is one job of agents × nodes_per_agent nodes that the agents share (Aurora's mode, the pilot's); True is one job of nodes_per_agent nodes per agent.
  - **Defaults:** `queue` and `account` are the session's ([[jobs]] `spec_of`, which also gives the rate and the queue's minimum charge). `deadline_hours` defaults to the walltime and may be at most 168. `cap` defaults to the worst case and may not be below one job's worst case.
  - **The terms** ([[models]] `SwarmTerms`): `request` (`sbatch --nodes=N --exclusive --time=… --partition=… [--account=…]`, or `qsub -l select=N -l place=excl …`), `jobs`, `nodes_per_job`, `hours_per_agent` (its nodes × the walltime), `worst_case` = jobs × the job's cost, `rate` per node-hour, `at_deadline` (`drain`), `dead_man_minutes` (60: D19, phase 3's) and `binds`.
- **`terms_digest`** (`:55`) is the sha256 of the terms' canonical JSON. **`confirm_nonce`** (`:60`) is sha256(`swarm_id:digest`), cut to 32 characters, and binds the user's sign-in to these terms.
- **`open_swarm`** (`:259`) has three paths:
  - **A worker** is refused (`swarm_worker`).
  - **A new request** needs a bound facility (`no_facility`), the terms, and hpc-bridge's Globus login (`login_identity`, `:65`: the token storage's `identity_id`, local only; `no_login` without it). It writes a `swarm` row ([[ledger]]) in state `requested`, unless this agent already asked on the same digest: the same request again is the same swarm, in its current state, never a second one. It answers `needs_confirmation` with the terms, the digest and `confirm_command` (`:189`: the plugin venv's own `hpc-bridge confirm <id>`, else `python -m hpc_bridge.confirm`, plus `--state-dir` when the state directory is not the default). The notice adds the `uv run --directory <plugin> hpc-bridge confirm <id>` form.
  - **`swarm_id=`** (`_collect`, `:300`): only its coordinator collects. `_confirmation_problem` (`:235`) checks every `swarm_confirm` row again: the digest, the nonce, the identity (as asked and as hpc-bridge's login is now), and an `auth_time` no earlier than the request's second. A row that passes opens it (`Ledger.open_swarm`, BEGIN IMMEDIATE; the coordinator's `swarm_agent` row). No row means `out_of_band`; rows that fail mean `confirmation_invalid`, naming why.
- **Roles** (`worker_refusal`, `:175`): `AppCtx.swarms` ([[context]]) holds the swarms this process opened, each until its deadline. While one is open, every agent but its coordinator — one with no `_meta` included — is refused every spend path ([[server]]): `ensure_endpoint_up` on the compute shape, `submit_job`, `run_batch`, `open_campaign`, `export_handoff`, `run_shell`'s `confirm_spend`, and `open_swarm`. The answer is `refused`, reason `swarm_worker`, and the notice says to ask the coordinator. A worker's free calls run. A worker's command on the coordinator's block is refused too (`_another_agents_yes_outcome`).

> [!warning] A relayed yes never opens a swarm
> `open_swarm` takes no `confirm_spend` (FastMCP drops an argument a tool does not take). Only a confirmation row the user's own sign-in wrote opens one. Harnesses run tool calls with no prompt (Turbo, always-proceed, Remote Agents), so a tool call proves nothing about the user (D16, D18).

> [!warning] What the confirmation check is, and is not
> No id_token is kept (the checkpoint's ruling: less identity data at rest), so the server cannot verify Globus's signature again. It checks the row's fields. An agent that writes the ledger itself with every field right is beyond this check: guard rails, not security (D13). What the check stops is an agent running `hpc-bridge confirm` itself, which needs the user's password and MFA.

## See also
[[agents]] · [[confirm]] · [[ledger]] · [[server]] · [[jobs]] · [[Agent swarms]] · [[The MCP tools]]
