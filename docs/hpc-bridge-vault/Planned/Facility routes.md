# Facility routes: the facility's endpoint, or your own

> [!abstract] In one line
> A registry entry can offer two routes into one facility: the facility's own multi-user endpoint (no SSH, compute only) and a personal endpoint hpc-bridge stands up over SSH (everything works). The agent proposes a route from what the user wants to do, and the user confirms. Decided 2026-12-08 (maintainer); **built** on branch `feat/facility-routes` (below, "As built"). **Pending:** the seeds' ingest, with the maintainer's OK. The free live checks of D6 have all passed: Anvil's on 2026-12-08, Polaris's and Delta's on 2026-12-09.

## Why

A campaign on Anvil's multi-user endpoint (2026-12-08) could not be managed. It could not list or cancel its pool's blocks. The cause is the route, not the campaign:

- **Every facility multi-user endpoint we know is compute-only, by design.** The facility's schema refuses a `LocalProvider` block, because its user endpoints run on the login node with no memory limit ([[facility-mep]]: `supported_shapes = ("compute",)`). With no login shape ([[context]] `_has_login_shape`):
  - Jobs mode is refused (`sched_jobs.submit_job`, reason `mep`).
  - A campaign's pool is drain-only: nothing can read or end its blocks (`pool._facility_plan`, `pool.channel_for`; now [[mep_pool]] `plan` and `why_no_end`).
  - A swarm can't start (`swarm.open_swarm`, `no_login_shape`).
  - Discovery that is free elsewhere (`sinfo`, balances) runs on a billed block.
  - A stop drains and never cancels (`server._stop_mep`).
- **Four of the five registry entries are multi-user endpoints only:** Polaris, Anvil, Delta and globus-labs. Only Expanse is reached over SSH. On 2026-09-04 the registry was set to prefer the facility endpoint ([[V1 release]], "Registry shape"), and Anvil's SSH entry was retired. It is kept as `tests/catalog_fixtures/anvil-ssh.yaml`.
- **What a facility endpoint gives:** no SSH (no keys, no MFA), a template the facility maintains, and identity mapping. That is the right route for quick compute.

## Decisions (maintainer, 2026-12-08)

- **D1. Keep the registry.** Removing it was considered. Its curated facts (partitions and billing, template key maps, worker pins, account hints) are costly to find again, and it already acts as a cache in front of discovery ([[Discovery channel model]]).
- **D2. Up to two routes per facility:** `facility` (its multi-user endpoint) and `personal` (an endpoint hpc-bridge stands up over SSH). What a route can do comes from its shapes, never from a hand label. There is no "good" or "badly configured" endpoint list. A facility endpoint that ever offers a login shape is a full route with no registry change ([[Facility self-description via Compute]]).
- **D3. Propose by intent.** The agent proposes a route from what the user asked to do: campaigns, jobs or swarms → personal; quick compute → facility. It says why in one line, and the user confirms.
- **D4. On a facility endpoint, say the limit up front.** Campaigns still run, drain-only, with the limit in their terms and the personal route named. Jobs and swarms are refused with the same pointer.
- **D5. No login-node policy field.** Recording each facility's login-node rules (Expanse forbids workflow tools there) was proposed and declined: it stays the user's responsibility.
- **D6. First personal routes: Anvil, Delta and Polaris,** proven live with free checks only. A billed compute check comes later, with the maintainer's OK.

## Design

### The entry

Today an entry may set both `compute_mep_uuid` and `ssh_host` (`catalog/entry.py` `_reachable` allows it), but `binding._facility_from_entry` always builds the facility endpoint from it. Nothing reaches its SSH side.

The change: an entry whose top-level fields describe the facility endpoint may also carry a `personal:` block, the SSH route:

```yaml
- id: anvil
  compute_mep_uuid: 5aafb4c1-…           # the facility route, as today
  compute: {scheduler: slurm, env_setup: '… worker-side …', endpoint_name: anvil-mep}
  defaults: {partition: shared, walltime: "00:15:00", partitions: [...]}
  personal:                               # the personal route: an endpoint hpc-bridge stands up over SSH
    ssh_host: anvil.rcac.purdue.edu
    auth_method: ssh-key
    allocation: {command: mybalance, parser: mybalance}
    compute: {scheduler: slurm, interface: ib0, env_setup: '… source {venv}/bin/activate', scratch_root: '/anvil/scratch/{user}/.hpc-bridge'}
    defaults: {partition: debug, walltime: "00:30:00"}   # merged over the entry's; partitions inherited
    verified_on: 2026-12-…                # the free check's date
```

- `CatalogEntry.route("personal")` returns a plain single-route entry: `compute_mep_uuid` empty, the block's fields in place, and `defaults` merged over the entry's.
- Everything downstream sees one route, exactly as today: `_facility_from_entry`, the validators, `profile_from_catalog_entry`, `catalog/health.py`, and `earlier._facility` (which rebuilds from the recorded entry).
- The personal route's entry has an id of its own (`anvil-personal`). Ledgers, envelopes, spend and the endpoint name (`hpc-bridge-anvil-personal`) never mix the two routes, just as when they were separate entries.
- An entry reached only over SSH (Expanse) keeps its top-level `ssh_host` and is a single personal route.

### Choosing a route

- **`connect_facility(facility=…, route="facility" | "personal")`.**
  - On a facility with two routes and no `route`, it answers `choose_route` before anything is done, login gate included. The answer lists both routes with what each can do and what it needs, plus the rule (D3): propose from what the user wants, and ask once.
  - A facility with one route connects as today.
  - A route that isn't there is refused, naming the ones that are.
  - The personal route's own id names both (2026-12-28): `connect_facility('crux-personal')` is `connect_facility('crux', route='personal')` ([[connect]]).
- **Within the personal route, the reuse ladder is unchanged:** our online endpoint before any SSH, then the bootstrap ([[Endpoint reuse and MEP integration]] tiers 2–3). Tier 1 (the facility's endpoint) is now a route the user picks, not a rung above the others.
- **Switching routes is a rebind,** as switching facility is. A campaign stays on the endpoint it started on.

### What `list_facilities` shows

Each summary has `routes`: one item per route, with `route`, `can` (what works there, from its shapes) and `needs` (today's `access_note`). This replaces `access` and `access_note` (no backward compatibility; the format change goes in the CHANGELOG).

### The limit up front (D4)

One helper, in [[notices]], gives the pointer on a facility endpoint. When the bound facility has a personal route, it names it: "your own endpoint over SSH does this: `connect_facility('anvil', route='personal')`". When it has none, it says to bring the cluster as your own (`connect_facility(ssh_host=…)`). It is used by:
- the facility route's connect notice;
- a campaign's terms there (`pool._facility_plan`, now [[mep_pool]] `plan`) and its abort refusals;
- `submit_job`'s `mep` refusal, replacing its ALCF line;
- `open_swarm`'s `no_login_shape` refusal;
- `login_shell` and `warmth._shape_reject`.

### What the agent is taught

`skills/driving-hpc/SKILL.md` gets a short "Choosing a route" section (D3), and its stale campaign line ("a facility multi-user endpoint refuses it") is corrected. `commands/hpc-connect.md` step 2 is updated to match.

## Registry data and the live checks (D6)

| Facility | Personal route from | Sign-in | Free check |
|---|---|---|---|
| Anvil | the retired entry `tests/catalog_fixtures/anvil-ssh.yaml`, refreshed by the probe | SSH key | bootstrap; `sinfo`, `mybalance`; teardown |
| Delta | nothing on file: discovered by the login-node probe (`connect_facility(ssh_host=…)`) | Duo, in the user's terminal (ControlMaster) | bootstrap; `sinfo`; teardown |
| Polaris | the probe; the PBS fixtures in `tests/` are test doubles, not known-good | MobilePASS+, in the user's terminal; needs a `polaris` SSH alias like Aurora's | bootstrap; `qstat -Q`; teardown |

- **Nothing is billed:** no block starts.
- **The check is run by hand.** It needs the user's credentials. The check's date goes in `personal.verified_on`.
- **Allocation listings stay where a parser exists:** Anvil's `mybalance`. Polaris's `sbank` and Delta's listing are follow-ups.
- **Publishing the index is outward-facing.** The seeds are ingested after merge, with the maintainer's OK.
- **Follow-up for the billed check (review round 1):** Anvil's personal `defaults` set no `exclusive`, so a block on its per-core `debug` partition is parsl's default whole node unless a request sizes it; whether the block should carry `exclusive: false` is data for the billed check, not the free one.
- **Status (2026-12-08):** Anvil's `personal:` block is in the seed, from the retired entry, proven by tonight's free check (`verified_on: 2026-12-08`; its route summary says "proven live on 2026-12-08"). Delta's and Polaris's wait (below). **2026-12-09:** Polaris's is in the seed too, proven that day (below); later that day, Delta's (below). A probe of a registry facility runs under a name of your own (`connect_facility('delta-probe', ssh_host=…)`): a connect naming the registry's id reaches the registry's entry, whatever `ssh_host` it gives.
- **Tonight's live checks (2026-12-08, free: nothing billed):**
  - **Anvil and Polaris, facility route:** attach — pass.
  - **Anvil, personal route:** pass — over SSH by key to login04, the endpoint up, `sinfo` and `mybalance` through the login shape, then a full teardown; nothing started or billed.
  - **Polaris, personal route:** a probe only. It proposed `hsn0`, PBS whole-node queues and a `/home` scratch. The bring-up needs the maintainer's second MobilePASS+ passcode: the pin to a named login node is a new connection. Follow-up for discovery: the probe read 3 GPUs per node, where Polaris has 4.
  - **Delta:** paused (NCSA Duo on a new phone). Not republished: its registry health check FAILs on the endpoint version (4.19.0 live, proven on 4.16.0).
  - **Publishing:** only main's seeds and the placeholder account hints were published tonight. Anvil's personal route goes out after merge and release.
- **Polaris's personal route, 2026-12-09 (free: nothing billed):** pass.
  - **Probe.** hpc-bridge's bring-your-own probe of the maintainer's `polaris` SSH host, under a name of its own, proposed the config. The maintainer confirmed it: interface `hsn0` (the high-speed network; the login node's own hostname resolves to its hsn0 address) and scratch root `/home/{user}/.hpc-bridge` (no `$SCRATCH` or `$WORK` is set; `/home` is the shared Lustre). The env_setup is the probe's: hpc-bridge's own venv line, which the bring-up builds over SSH.
  - **Bring-up.** hpc-bridge stood up its own endpoint on a login node. The second MobilePASS+ passcode was not needed: the pin landed on the node the maintainer's open connection reached.
  - **Login shell.** `qstat -Q` and `pbsnodes -a` ran through the login shape.
  - **Teardown:** `down`. No block started.
  - **Seeded** as Polaris's `personal:` block (`verified_on: 2026-12-09`), branch `feat/polaris-personal-route`. Its sign-in is `auth_method: mfa-otp`, as on Expanse: with no shared connection open, a connect hands the login to the user before any SSH. The block also carries `#PBS -l filesystems=home`, the facility template's default, since Polaris holds a job that names no filesystems. The free check does not exercise it; the billed check will. No allocation listing (`sbank` has no parser yet).
- **Delta's personal route, 2026-12-09 (free: nothing billed):** pass.
  - **Probe.** hpc-bridge's bring-your-own probe of the maintainer's `delta` SSH host, under a name of its own, proposed the config. The maintainer confirmed it: scratch root `/u/{user}/.hpc-bridge` (no `$SCRATCH` or `$WORK` is set; the home is the shared NFS) and interface `hsn0`, of `eth2`, `hsn0`, `eth6.560` and `hsn0.561`. The env_setup is the probe's: hpc-bridge's own venv line, which the bring-up builds over SSH.
  - **Bring-up.** hpc-bridge stood up its own endpoint on a login node.
  - **Login shell.** `hostname` and `sinfo` ran through the login shape.
  - **Teardown:** `down`. No block started.
  - **The interface, read again that day (free):** compute nodes route via hsn0.561, read live 2026-12-09, and none via `hsn0`, a separate network. So the seed takes `hsn0.561`, not the probe's proposal: workers bound to `hsn0` would never register while their block billed. The probe ranks a fabric's interfaces by name (`hsn…` first) and cannot tell a VLAN that carries the compute traffic from its parent; a route check (`ip route get` to a compute node) is a follow-up for discovery.
  - **Seeded** as Delta's `personal:` block (`verified_on: 2026-12-09`), branch `feat/partition-shapes-delta-route`, with `ssh_host: login.delta.ncsa.illinois.edu` and `auth_method: mfa-otp`. A route's `needs` for `mfa-otp` now says "a second factor … (a one-time passcode from an authenticator app or token, or a push you approve)", true of Duo's push as of a TOTP or MobilePASS+ passcode. Its blocks default to `gpuA40x4`, as the facility route's, with 1 GPU: Delta's GPU partitions refuse a job that asks none, and the facility route's GPU line is its template's own key (`extra`, not carried), so the route sets a new default, `defaults.gpus_per_node` (Slurm SSH routes only), sent as `gpus=` is and counted in the terms. Every block of the route takes it — the session's, a campaign's pool, a Job's, a swarm's (`terms.with_default_gpus`) — on a partition not known to have none: on `cpu` none, so a switch there needs no `gpus=0`; `gpus=0` asks none; the login shape never carries it. A refusal names it as the route's default, never the session's choice. Its own `account_hint` points at `accounts` through the login shape. No allocation listing (`accounts` has no parser yet).
  - **Partitions.** The same branch describes Delta's `cpu`, `gpuA40x4`, `gpuA100x4`, `gpuA100x8` and `gpuH200x8` (both routes inherit them), and Anvil's `wide`, `standard`, `gpu` and `highmem`, read live that day. Delta bills by PriorityFlags=MAX_TRES — the largest of a node's weighted TRES, not their sum — which a new catalog fact, `PartitionShape.max_tres`, says ([[resources]] `charge`). Its partitions set no per-core memory cap (MaxMemPerNode=UNLIMITED, no MaxMemPerCPU, read live that day).

## As built (2026-12-08)

The design above is built as written; `tests/test_facility_routes.py` proves it (62 tests red on fc34f00; review round 1 added 25 more, red on 681bdba or guards killing the review's surviving mutations), and the implemented notes are ground truth: [[Facility catalog]] ("Routes"), [[connect]] ("Which route into a facility"), [[binding]], [[earlier]], [[notices]] (`personal_route_pointer`). What the design left open, and how it was settled:

- **A top-level `ssh_host` beside `compute_mep_uuid` is refused** (`_reachable`): the SSH side of a facility endpoint's entry goes in `personal:`. No published entry had both. A `personal:` block on an entry reached only over SSH is refused too.
- **The `personal:` block is read leniently**, as `worker_env` and `verification` are: a block this client cannot read, or whose route breaks a rule, costs the facility that route, never the entry (`_personal_route_holds`); the ingest refuses it (`personal_raw_problems`). Older plugins ignore the key and keep the facility route.
- **The personal route's `defaults`** are the entry's, minus `extra` (the facility template's own keys), with the block's over them; `partitions` inherited. Its `display_name` is its endpoint name (`hpc-bridge-<id>-personal`), as a bring-your-own entry's is; its `verification` (the facility endpoint's) is not carried.
- **Ids:** the personal route is `<id>-personal` (subject `<key>:<id>-personal`); the facility route keeps the entry's id. `facility_key`, the ledger's recorded entry, envelopes, spend and the endpoint name follow the bound route's entry. `earlier._of_session` matches the bound or pinned route's subject exactly, so a personal pin never claims the facility route's records (whose id is the machine's).
- **The startup pin:** `HPC_BRIDGE_ROUTE` (`facility` | `personal`); unset, the facility route where there is one (what a pin of Anvil always was). A route not offered fails the pin, naming the routes. The pinned route — set or defaulted — is each client's choice to start with (`binding.pinned_choice` seeds `ClientCtx.route_chosen`), so a connect of that facility naming no route is not asked (review round 1). The presets belong to the pinned route alone: under a personal pin, `HPC_BRIDGE_ACCOUNT` never reaches the facility route, though its id is the machine's (`binding._PINNED_ROUTE`); unpinned, a personal route's own id is never the machine's.
- **choose_route reads the registry before the login gate** — anonymously, as `list_facilities` does (`_make_search_client` never prompts; review round 1 verified no prompt is possible) — and hands its answer, or its failure, to the ladder: one read per connect, an outage included (its SDK retries took 11–22 s per read). Only a login that lands during the connect has a failed read made again, since it may have failed on the stored login the gate replaced. This changed the invariant "no registry read before the gate" (the review MERGE-BLOCKER it came from was the SDK's own login on `Client()`, gone since `do_version_check=False`); the gate still precedes every other step. Every connect clears a pending proposal first, a `choose_route` or a refused route included.
- **The client keeps its user's choice** (`ClientCtx.route_chosen`, by registry id), so a later connect without `route` — after a `needs_login`, a pre-auth, a reconnect — is not asked again; an explicit route replaces it.
- **The pointer with no personal route** says to bring the cluster as your own *under a name of your own*: a connect naming the registry's id reaches the registry's entry whatever `ssh_host` it gives (the design's `connect_facility(ssh_host=…)` alone would have attached the facility endpoint again).
- **`can`** is `route_can(shapes)`: `MEPFacility.supported_shapes` is `shapes.FACILITY_ENDPOINT_SHAPES`, which a facility route's `can` reads; a login shape reads as everything. It is true with the reach tools off (the default): the personal route adds free login-node commands and a stop that cancels, and, with `HPC_BRIDGE_REACH=1`, Jobs, abortable campaigns and swarms; the choose_route rule names campaigns, Jobs and swarms only on a server with the reach tools on (`AppCtx.reach`). The facility route's connect notice says compute-only once, then `route_limits`, then the pointer ("Your own endpoint over SSH lifts these limits: …").
- **`proven`, per route** (review round 1): a personal route without `verified_on` says "not yet proven live"; the summary no longer carries the entry's `last_validated`, which never covers a personal route.
- **A facility campaign's abort refusal** says it stays drain-only wherever the session connects next (a campaign stays on the endpoint it started on — following the pointer would leave its block billing, still drain-only) and that a campaign opened on your own endpoint can be aborted; the pointer is for that one, and only while a facility endpoint is bound.
- **The ingest** refuses a key `Defaults` or `Compute` lack inside the personal block (`partiton`, `scratch_rot`): read leniently, the route would silently take the facility's value.
- **Per route, spend too:** the session's spend, its unit and `HPC_BRIDGE_CHARGE_FACTOR` are keyed by the route's id, so a session billing on both routes of one facility counts two facilities, though both bill the same allocation.
- The live runner proves a seed's facility route (`entry.route("facility")`); `catalog/health.py` checks each route on its own.

## Out of scope

- Login-node policy (D5).
- A billed compute check on the personal routes.
- Moving a running campaign between routes.
- Personal routes for Expanse (already one) and globus-labs (a testbed).

## Docs to update when built

Done on the branch (2026-12-08), with the skill's "Choosing a route", `commands/hpc-connect.md`, the module notes touched and the CHANGELOG.

- [[Facility catalog]], including its stale index box (`purdue:anvil ← anvil.yaml (SSH-bootstrap…)`).
- [[MEP & templated endpoints]] and [[Discovery today]].
- [[V1 release]]: the 2026-09-04 "Registry shape" decision is superseded.
- [[Endpoint reuse and MEP integration]]: the ladder.
- [[Discovery channel model]]: "a MEP entry … carries no `ssh_host`".
- `docs/adding-a-facility.md`: it calls `anvil.yaml` an SSH entry.
- The `anvil.yaml` header comment, and `tests/test_catalog_bundled.py::test_default_bundled_catalog_has_anvil_as_its_multi_user_endpoint`.

## See also
[[Facility catalog]] · [[facility-mep]] · [[connect]] · [[binding]] · [[Endpoint reuse and MEP integration]] · [[V1 release]] · [[Discovery channel model]] · [[Batch and swarm execution]] · [[Agent swarms]]
