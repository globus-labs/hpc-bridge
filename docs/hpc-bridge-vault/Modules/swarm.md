# swarm.py

> [!abstract] Role
> Swarms: the swarm's budget, opened only on the user's own confirmation. `open_swarm` states what a swarm may start, as the scheduler line a user would write, with its worst case and its dead-man time. It opens only after the USER confirms those exact terms in their own terminal (`hpc-bridge confirm`, [[confirm]]); collecting that confirmation submits the swarm's ONE job ([[swarm_nodes]], phase 3). While a swarm is open, its workers may not start spend and its coordinator's other billed paths are refused (`swarm_open`). It ends at its deadline, by `cancel("swm-…")` from its coordinator, or by `hpc-bridge close` from the user, each ending its job. Design: [[Agent swarms]] §5–§7, §13 "Phase 2, as built" and "Phase 3, as built".
>
> **Phase 3 changes:** refused at ask — a separate-mode swarm (`separate_mode`), no exchange to reach the nodes through (`no_exchange`), a client with no per-agent `_meta` (`one_agent`), a cap over `HPC_BRIDGE_ENVELOPE_MAX` (`envelope_ceiling`), a `dead_man_minutes` outside 15–1440 (`invalid`); the PBS line asks `-l place=scatter:excl`; `_settle` and `open_swarm` are async (the submit, and `swarm_nodes.end_due` after a close path); roles are `spend_refusal` (below the old `worker_refusal`), read from the ledger in any process.

## What it does

- **`terms_for`** checks the arguments, in HPC words, and refuses by name (`invalid`, the fix in the notice).
  - **Required:** `agents` and `walltime` (`HH:MM:SS`).
  - **Shape:** `nodes_per_agent` (default 1). `job_per_agent`: False is one job of agents × nodes_per_agent nodes that the agents share (Aurora's mode, the pilot's); True is one job of nodes_per_agent nodes per agent.
  - **Defaults:** `queue` and `account` are the session's ([[jobs]] `spec_of`, which also gives the rate and the queue's minimum charge). `deadline_hours` defaults to the walltime and may be at most 47 (the exchange token minted at the submit lives 48 h; stage B round 1). `cap` defaults to the worst case and may not be below one job's worst case.
  - **The terms** ([[models]] `SwarmTerms`): `request` (`sbatch --nodes=N --exclusive --time=… --partition=… [--account=…]`, or `qsub -l select=N -l place=excl …`), `jobs`, `nodes_per_job`, `hours_per_agent`, `worst_case`, `rate` per node-hour, `cap` (stored only here) and `binds`.
- **`terms_digest`** is the sha256 of the terms' canonical JSON. **`confirm_nonce`** is sha256(`swarm_id:digest`), cut to 32 characters, and binds the user's sign-in to these terms.
- **`open_swarm`** has three paths:
  - **A worker** is refused (`swarm_worker`).
  - **A new request** needs a bound facility (`no_facility`), the terms, and hpc-bridge's Globus login (`login_identity`: the token storage's `identity_id`, local only; `no_login` without it). `Ledger.ask_swarm` finds this agent's swarm on the same digest — requested, or open and before its deadline — or writes a new one, in one transaction. The answer is `needs_confirmation` with the terms, the digest and `confirm_command` (the plugin venv's own `hpc-bridge confirm <id>`, plus `--state-dir` when the state directory is not the default). The notice adds the `uv run --directory <plugin> hpc-bridge confirm <id>` form.
  - **`swarm_id=`:** only its coordinator collects (`_settle`, `collect=True`).
- **`_settle` and `_consent`: when a swarm counts as open.**
  - Every answer that would say open — opening a requested swarm, collecting an open one, the same request asked again — first hashes the terms again against the digest. It then needs a `swarm_confirm` row whose id_token verifies.
  - **`verify_id_token`** checks Globus's signature, audience and issuer. The decoder (`_new_decoder`) is pinned to production Auth whatever `GLOBUS_SDK_*` says, keeps the keys, and fetches them once more when a signature fails; `exp` is not checked.
  - The token's own claims must hold: the nonce for this swarm and digest, `sub` = the identity it was asked under and hpc-bridge's login identity now, `iat` and `last_authentication` (Globus's time of the user's last sign-in; required) between the request and now, each widened by `SKEW_S` (300 s: `fresh`), and `exp` after `iat`; `auth_time` is not read (Globus does not send it). The row's columns are never read for this.
  - **The deadline** is the verified `iat` plus the terms' `deadline_hours` (at most 47 h); no column holds it. (Globus's id_tokens carry no `auth_time`: the live check of 2026-12-02.) Past it, the swarm is closed (`close_swarm`, which deletes its tokens) and answers `refused`, reason `closed`; with a job, it drains from its deadline (D15: TERM, the grace, then the job ends — never a qdel at once).
  - **Globus unreachable** (`GlobusUnavailable`, a network error): nothing changes, roles included, and the answer is `refused`, reason `globus_unreachable`, naming how to end the swarm.
  - **A bad confirmation:** an open swarm is closed (`closed`, so it can be asked for again); a requested one answers `needs_confirmation` (`confirmation_invalid`), naming how to end it.
- **Roles** (`worker_refusal`): `AppCtx.swarms` ([[context]]) holds the swarms this process opened, each with its coordinator (from the signed terms) and its verified deadline. Each is read again from the ledger on every check (`_held`): closed elsewhere, or past its deadline, its roles lift. While one is open, every agent but its coordinator — one with no `_meta` included — is refused every spend path ([[server]]): `ensure_endpoint_up` on the compute shape, `submit_job`, `run_batch`, `open_campaign`, `export_handoff`, `run_shell`'s `confirm_spend`, and `open_swarm`. The answer is `refused`, reason `swarm_worker`; the notice says to ask the coordinator and names `cancel("swm-…")` and `hpc-bridge close swm-…`. A worker's free calls run.
- **`close`**: `cancel("swm-…")` by its coordinator closes the swarm, lifts its roles and deletes its tokens. Another agent is refused.

> [!warning] A relayed yes never opens a swarm
> `open_swarm` takes no `confirm_spend` (FastMCP drops an argument a tool does not take). Only a confirmation whose Globus-signed token verifies opens one. Harnesses run tool calls with no prompt (Turbo, always-proceed, Remote Agents), so a tool call proves nothing about the user (D16, D18).

> [!warning] Guard rails, not a boundary
> The checks stop a relayed yes, a state flipped in the ledger, terms edited after the user's yes, and a token from another sign-in or identity. They do not stop an agent that holds the user's own shell and can drive the user's own browser session (D13).

## See also
[[agents]] · [[confirm]] · [[ledger]] · [[server]] · [[jobs]] · [[Agent swarms]] · [[The MCP tools]]
