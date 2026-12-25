# profile.py

> [!abstract] Role
> The **session-level** profile: how this run behaves (interactive vs batch, block sizing, idle grace). Distinct from a facility's `MachineProfile`.

## What it does

`Profile` is a frozen dataclass with three fields: `mode` (`interactive` | `batch`, from `HPC_BRIDGE_PROFILE`), `nodes_per_block` (the spend clock's node count) and `max_idletime_s` (default 600 — the [[Cost control|idle-release]] grace). It validates `mode` against `MODES` and rejects a sub-1s idle time. The account, partition and queue are **not** here — they are per-facility (`MachineProfile`) and per-session selections threaded into `user_endpoint_config` ([[warmth]] `_apply_account` / `_apply_partition`), kept across a stop in `AppCtx.compute_choice`. `mode` changes only the local facility, where `interactive` keeps one block up ([[facility-local]]); `batch` is the default.

> [!note] Two different "profiles"
> `Profile` (here) is **session policy** and applies to any facility. `MachineProfile` ([[facility-remote]]) is **per-facility data** (host, modules, interface, …). Don't conflate them.

## See also
[[server]] · [[facility-remote]] · [[Cost control]]
