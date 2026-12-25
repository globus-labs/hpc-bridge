# Two-channel architecture

> [!abstract] In one line
> SSH is the **control plane** — bootstrap, the un-indexed-facility **discovery probe**, and the `login_shell` escape hatch — reused over **one authenticated connection** (ControlMaster: authenticate once, not once-per-call). All *work* travels with a scoped Globus token, never SSH material: **Globus Compute over AMQP** for the login shape (which carries the scheduler commands, a stop's cancel among them) and for a facility endpoint; the **Academy exchange** for the commands of a personal route's compute block, which is a node job ([[counterpart_driver]]). (Catalogued-facility discovery also rides AMQP, via the login shape.) A **facility multi-user endpoint** ([[facility-mep]]) has no control plane at all: the facility's identity mapping *is* the access, so it is AMQP only — zero SSH, ever.

## What & why

hpc-bridge keeps two strictly separate paths to a facility:

- **Control plane — SSH.** Used for the irreducible: the bootstrap, the **un-indexed-facility discovery probe** (raw SSH, *before* an endpoint exists — `discover_facility_details`), and the `login_shell` escape hatch. SSH identity defers to your `~/.ssh/config` (key optional), and a **ControlMaster** multiplexes every call over **one authentication** — so an MFA facility prompts once, not per-call (reuse, not avoidance). (An *explicit full teardown* — `gce stop` the manager, since you can't stop the daemon through itself — also needs SSH, but `stop_endpoint` doesn't do that; it releases the block over AMQP and leaves the manager up for reuse.)
- **Hot path — Globus, never SSH.** A login-shape command, a facility endpoint's `run_shell` and its *canary*, and a stop's `scancel` ride Globus Compute's AMQP path. A node job's commands go to its lead node over the Academy exchange, which the user consents to once; compute nodes that cannot reach it are said before the spend question. No SSH credential ever touches the work path. **Once an endpoint exists, these are the first port of call for runtime comms** — compute, catalogued-facility discovery (the login shape), and the stop's `scancel`. The one exception is *bootstrapping an un-indexed facility*: discovering its config necessarily happens over raw SSH *before* the endpoint is up. The login-node endpoint exists precisely so that, once up, we talk to the cluster over Compute, not a fresh SSH.

```mermaid
flowchart LR
  A[Claude Code laptop] -- MCP stdio --> B[hpc-bridge server]
  B -- "SSH (ControlMaster)<br/>bootstrap · discovery probe · login_shell" --> C[Login node]
  B == "AMQP<br/>ShellFunction + canary" ==> D[Globus Compute web]
  D == AMQP ==> E[Endpoint manager on login node]
  E -- "facility: sbatch" --> F[Worker on compute node]
  F == "result via AMQP" ==> B
  E -- "personal: sbatch from the login shape" --> N[Node job]
  B == "commands over the Academy exchange" ==> N
```

## How it shows up in the code

- **SSH transport:** `ssh_exec()` ([[facility-remote]]) — every script as one base64 line bash decodes (`remote_bash`: any login shell, tcsh included), `BatchMode`, ControlMaster-multiplexed, key optional (defers to `~/.ssh/config`), reaps the child on timeout. Drives `bootstrap`, the un-indexed `discover_facility_details` ([[discovery]]) probe, `login_exec` (the `login_shell` tool), and — only for an *explicit full teardown* — `gce stop` (the facility's `teardown()`, **not** called by `stop_endpoint`). A stop's cancel of the block's job goes over the login channel, which is AMQP ([[sched_channel]], [[stopping]]); an SSH connection already open is ridden only when that did not run it.
- **AMQP hot path:** `GlobusRunner` ([[runner]]) submits a `ShellFunction` through a long-lived Globus Compute `Executor`; the same Executor runs the canary ([[Warmth, the canary & cold-start]]). Reached from `run_shell` via [[server]] → `_run_shell`. The Globus token it carries comes from the in-terminal login ([[login]]) — the one credential hpc-bridge needs.
- **No control plane on a facility MEP:** `MEPFacility` ([[facility-mep]]) has no `bootstrap`/`login_exec`/`teardown`; `connect_facility` attaches to the catalogued UUID and every call is an AMQP dispatch. The price is the missing release channel — stop is draining-only ([[Cost control]]).

> [!warning] The load-bearing invariant
> The hot path carries a **scoped Globus Auth token, never SSH material** — the invariant that doesn't move. SSH is the control plane (bootstrap, the un-indexed discovery probe, the `login_shell` escape hatch), reused over one ControlMaster authentication. Routing *work* — `run_shell`, the canary, the stop's block-release — and *catalogued-facility discovery* through AMQP is what keeps a warm session SSH-free once the endpoint is up — see [[Discovery today]].

## See also
[[Standing up the endpoint]] · [[MEP & templated endpoints]] · [[Credential seeding]] · [[server]] · [[facility-remote]] · [[facility-mep]] · [[runner]] · [[login]]
