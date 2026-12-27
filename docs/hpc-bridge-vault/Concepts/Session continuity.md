# Session continuity

> [!abstract] In one line
> `ShellFunction` runs every command in a fresh subprocess, so the server **wraps** each command to rehydrate and persist `cwd`/env in `<scratch>/sessions/<id>/{.cwd,.env}` on the shared filesystem — a bare `cd build` then `make` just works.

## How

`wrap()` ([[session_shell]]) rewrites a command so that, under `/bin/bash`:

0. on a confirmed billed block behind Globus Compute, **refuse on the wrong block first**: if the worker's scheduler job (`${SLURM_JOB_ID:-${PBS_JOBID:-}}`) is set and is not the block's, print `HPCB_WRONG_BLOCK <nonce> <job>` to stderr and exit 86. Nothing below runs and the session state is untouched ([[Cost control]]: the wrong-block guard);
1. `cd` into the session's saved `.cwd` (or the session dir on first call);
2. source the saved `.env`;
3. run the user's command — **base64-carried and `eval`'d in the current shell**, so arbitrary shell (braces, quotes, `${VAR}`) can't textually break out of the wrapper;
4. persist the new `cwd` and any env the command changed.

`session_id` comes from an untrusted MCP parameter, so `Session` ([[session_shell]]) validates it against a strict allowlist (no `../`, no metacharacters). `reset_session` clears the state files, behind the same guard.

> [!note] The guard is the session's too
> A refused command leaves the session exactly as it was, so after the user confirms the replacement block the same `session_id` picks up its saved `cwd` and env on the new block. The state lives on the shared filesystem, not on the block.

> [!warning] Don't freeze scheduler runtime vars
> The env diff drops volatile, scheduler-injected names (`SLURM*`, `HOSTNAME`, `PBS_*`, … — `_VOLATILE_NAME_GLOBS`). Otherwise the first command's `$SLURM_JOB_ID` would be frozen into `.env` and replayed into a *later, different* allocation. The same goes for what hpc-bridge tells one job or node (`HPCB_METRICS_*`, `HPCB_SERVICES_*`, `HPCB_FABRIC_HOST`): a carried `HPCB_METRICS_FILE` would have the next job write its numbers into the last one's directory. A node keeps its sessions itself and leaves out the same `HPCB_*` names ([[counterpart]] `_SKIP_ENV`).

> [!warning] Record-safe env persistence
> The env is diffed per-variable via base64 fingerprints and re-emitted with `printf %q`, so a multi-line value can't leave an orphan line that breaks the next `. .env` (which would silently drop the whole session env).

> [!note] `<scratch>` follows the bound facility
> The session root is the *facility's* remote scratch (e.g. Anvil `$SCRATCH`) — each connected facility keeps its own (`FacilityContext.scratch_root`), set by `connect_facility` or the startup pin. One `session_id` on two facilities is two sessions ([[Several facilities at once]]). Without that, the shim runs at the local `~/.hpc-bridge` path on the remote node ([[Facility catalog]]). A root written as `$HOME/…` (or `${HOME}/…`, `~/…`) is expanded **on the worker** by `Session.quoted_state_dir` (`"$HOME"'/rest'`), which is what lets a [[facility-mep|multi-user endpoint]] — whose local username we can't know client-side — use a home-relative scratch; `~` is expanded client-side only for a `LocalFacility` (`_resolve_scratch_root`, [[binding]]).

## See also
[[session_shell]] · [[server]] · [[The MCP tools]]
