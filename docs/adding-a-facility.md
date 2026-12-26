# Adding a facility to the registry

The facility registry is public, curated data: a Globus Search index the plugin reads anonymously, so a
fresh install can list facilities with no login. The plugin never writes to it. Executable configuration
(the `env_setup` shell line, endpoint UUIDs) is an injection vector, so new machines arrive by review.

1. Copy a seed under `src/hpc_bridge/catalog/seed/`: `sdsc-expanse.yaml` for an **SSH-bootstrap** facility
   (hpc-bridge stands up a personal endpoint on the login node: `ssh_host` at the top level), or
   `globus-cluster.yaml` for a **facility-run multi-user endpoint** (zero SSH: `compute_mep_uuid`, no `ssh_host`,
   `$HOME`-relative scratch, a version-pinned `env_setup`). A facility reached **both ways** offers two routes in
   one entry, as `anvil.yaml` does: the multi-user endpoint at the top level and the SSH side in a `personal:`
   block (`ssh_host`, `auth_method`, `allocation`, `compute`, `defaults` merged over the entry's, and `verified_on`
   once a live free check has proved it). A top-level `ssh_host` beside `compute_mep_uuid` is refused. An entry
   reached only over SSH records its free check as `verification: {verified_on: <date>}` (`nersc-perlmutter.yaml`,
   `alcf-aurora.yaml`, `alcf-sophia.yaml` and `ncsa-deltaai.yaml`, added 2026-12-11, are recent examples).
2. Fill in the scheduler, network interface, `env_setup`, scratch root, defaults and `last_validated`,
   then run `python -m pytest tests/test_catalog_bundled.py tests/test_facility_routes.py -q`; the schema
   validates the seed, each route on its own (the client drops a `personal:` block it cannot read, and the ingest
   refuses one). For an
   SSH facility with no endpoint installed, use the line hpc-bridge itself proposes:
   `python -c "from hpc_bridge.facility.endpoint_venv import short_env_setup; print(short_env_setup())"`,
   with any site `module load …; ` in front. It only activates hpc-bridge's own environment; hpc-bridge builds and
   repairs that over SSH when it starts the endpoint, at the endpoint version and Python of the user's client. Do not
   hand-write `[ -d {venv} ] ||` / `command -v globus-compute-endpoint ||` guards: they keep a broken install. (The
   Expanse seed still holds the guarded line earlier releases generated; hpc-bridge reads such a line as its own.)
   If you know whether the compute nodes reach the internet, say so in `compute.node_exchange`: `direct`,
   `proxy` (through the entry's `compute.node_proxy`) or `none`. The steward beside each job and block
   ([The steward beside your work](user/stewards.md)) reports from the compute node to the hosted Academy
   exchange; with `none` hpc-bridge starts no steward there, and on the personal route offers no compute block or
   campaign, since their commands travel over the exchange (`submit_job` still works). Unset means unknown: a steward
   that cannot connect costs the job nothing, but a personal block there would bill and never answer, so say `none` or
   `direct` where you know.
   On the personal route a compute block is one batch job hpc-bridge submits: `env_setup` serves the login-node
   endpoint (a job runs only the site's own part of it), `scheduler_options` go into the job's script, and
   `max_blocks`, `init_blocks` and `available_accelerators` do nothing there (`max_workers_per_node` is only a
   fallback).
3. Open a pull request. A curator ingests it with `hpc-bridge-catalog <index-uuid> <seed>.yaml`
   (idempotent, keyed by subject) and it is live for everyone at the next `list_facilities()`.

Because an entry is trusted code, write access to the index is the trust root. Today the index is a
Globus Search trial index owned by one maintainer identity; before the first stable release it moves to
a production index owned by a maintainers group, and the seeds in this repository remain the public,
reviewable record of what it contains.

An un-catalogued cluster works today without any of this: give the agent an SSH login host and it
discovers the configuration and caches it locally. For a catalogued id the registry always wins over that
local cache, so curated entries are the stable ones.

For a facility multi-user endpoint, read its published template and schema first (they are public: the
endpoint's metadata), map hpc-bridge's keys onto the template's names with `compute.key_map` (ALCF's PBS template
calls the partition `queue`), and prove it with `python -m live.run --only <id> --level runs`, which runs one
small billed block within the cap you set and writes what it met into the seed (the account, the block and its cap go
in `live/facilities.local.yaml`: see [`live/README.md`](../live/README.md)). `alcf-crux.yaml` (added 2026-12-10) is a recent example of both
routes. Facilities that run one but are not yet in the registry (NeSI's, in early access) are tracked in the vault's
[MEP facilities survey](hpc-bridge-vault/Reference/MEP%20facilities%20survey.md).
