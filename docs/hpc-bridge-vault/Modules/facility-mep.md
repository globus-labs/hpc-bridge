# facility-mep.py — `facility/mep.py`

> [!abstract] Role
> `MEPFacility` — a **facility-run multi-user endpoint** (MEP) consumed with **zero SSH**: the facility already runs the manager, owns the UEP template and maps our Globus identity to a local account; we only dispatch a `user_endpoint_config` to its catalogued UUID over AMQP. The third [[facility-base|Facility]] implementation — M1 of [[Endpoint reuse and MEP integration]], merged in [#41](https://github.com/globus-labs/hpc-bridge/issues/41).

## What it does

- **`supported_shapes = ("compute",)`** — the one capability the server reads ([[facility-base]] `capabilities_of`: the `"facility"` route) and **derives everything else from**: no login shape ⇒ no free channel for the allocation listing, the [#32](https://github.com/globus-labs/hpc-bridge/issues/32) pilot query, or the `scancel` release ⇒ **stop is draining-only, teardown is a detach, every shape is billed** ([[context]] `_supported_shapes`, [[warmth]] `_shape_reject`, [[connect]] `_connect_mep`, [[stopping]] `_stop_mep`). `SlurmFacility` / `LocalFacility` don't declare it and get every shape. The value is [[shapes]] `FACILITY_ENDPOINT_SHAPES`, which [[Facility catalog]] `route_can` reads for a facility route's `can` in `list_facilities` (2026-12-08): what a route can do comes from these shapes, so a facility endpoint that ever served a login shape would read as a full route. Every refusal these shapes cause carries the one pointer to where they are lifted ([[notices]] `personal_route_pointer`; [[Facility routes]]). A registry entry built into this class is ONE route's entry: its facility route (`CatalogEntry.route("facility")`), never a top-level `ssh_host` beside `compute_mep_uuid` (refused since 2026-12-08).
- **`scheduler`** — the entry's `compute.scheduler`, kept (not for the template, which the facility owns) for the commands a stop hands the user to end the block it cannot cancel: `scancel`/`squeue` on Slurm, `qdel`/`qstat` on PBS ([#178](https://github.com/globus-labs/hpc-bridge/issues/178), [[Cost control]]).
- **`from_entry(entry, account=…)`** — builds one from a catalog entry carrying `compute_mep_uuid` ([[Facility catalog]]): the pinned `compute.interface` and `compute.env_setup` (→ `worker_init`) plus the tunables `defaults.*` (partition, walltime, workers, nodes, **`init_blocks`** — the warm-block knob — `max_blocks`) and the account when given (the startup-pin path's `HPC_BRIDGE_ACCOUNT`; the agentic path supplies it per user via `ensure_endpoint_up(account=…)`). The constructor **drops empty/None values**: the manager `json.dumps`'s every string, so an `account: ""` would arrive as the truthy two-char string `'""'` and `sbatch` would reject an empty `--account`. The entry's `account_required` tells `_connect_mep` whether to ask for one at all.
- **`provision(profile)`** — does **no work**: returns `EndpointHandle(endpoint_id=<catalogued UUID>, reused=True)` (there was never anything to bootstrap; the connect result reports a zero-SSH attach). There is no `bootstrap`, no `teardown`, no `login_exec`.
- **`manager_online(endpoint_id)`** — a best-effort web check that **degrades to `True` on any error**: the authoritative liveness signal on a MEP is the dispatch [[Warmth, the canary & cold-start|canary]], so a status-API hiccup — or a foreign-endpoint read we aren't authorized for — must not strand us as `provisioning`. A manager that *reports* offline is still honoured: `_connect_mep` returns `failed` naming the facility as the owner, and `poll_task`'s ORPHANED check ([[The MCP tools]]) keys on it.
- **`idle_release_s(uec)`** — the block's idle-release window for the compute config `uec`: the registry entry's `max_idletime_s` where it states one, else what the facility's template renders for what this facility receives (`template_idle_s(template, dispatch_uec(uec))`, with hpc-bridge's own client runtime as `user_runtime`, read under `engine.job_status_kwargs` where parsl reads it, [[template_render]]), else None, said as unknown. Rendered per config, because a template can set the window by queue. [[context]] `_idle_release_s` reads it for the session meter and every "idle-releases after …"; [[warmth]] `_provision` reads it first (`warm_template_reads`, in a thread), so the render is cached by the time the meter asks.
- **`load_template()`** — reads the facility's published template contract once, best-effort (template text, schema, endpoint version, display name), then renders the template once for no config in a worker thread, so a first notice finds it cached. A failure leaves a note for the connect result, "facility template not readable (…): sending the entry's config as-is". When the failure is the stored Globus login that Globus refuses to renew ([[login]] `login_expired`), the note says so instead and names `authenticate(force=True)`: live 2026-10-14 the bare note hid a dead login while the attach carried on. With no Globus login stored at all (`login.require_stored_login` refused the Client), it leaves no note: the template is unread, not unreadable (`unread_for_login` — the verdict of that read alone: each read clears it first, so a read that fails otherwise once a login is stored is never taken for "no login"), read again at the next call, and no size is refused on what it would say — [[bring_up]] `_template_refusal` asks for the login instead. `manager_online` lets that refusal out rather than read it as a status hiccup.
- **`config_template(profile)`** — `("", user_opts)`: only the compute-shape `user_endpoint_config` defaults; the template slot is empty because the *facility* owns the template (`_shape_runtime` reads element `[1]` only). `shape_config("compute")` ([[shapes]]) merges `compute=True` over these.
- **`user_opts`** (consolidation Stage 5) — the compute-shape defaults from the catalog entry (`_user_opts`, read through [[facility-base]] `UepContract.user_opts`: [[terms]] names the entry's default in a size refusal, [[issue_report]] scrubs its account). Everything else of the facility endpoint's template contract — `dispatch_uec`, `sanitize_uec`, `takes_size_key`, `idle_release_s`, `load_template`, `stale_worker_note`, the template text, schema and key map — is read through `UepContract` too.
- **`scratch_root`** — kept in worker-side form (`$HOME/.hpc-bridge`), expanded by the mapped user's shell through `Session.quoted_state_dir` ([[session_shell]]); we cannot know the local username client-side.

> [!warning] No login shape — the facility's schema rejects it
> A facility MEP refuses `LocalProvider` / `compute: false` (its forked UEPs run in `system.slice` with no memory cgroup, so an unbounded task on the controller node is refused outright). The server must never request `shape="login"` against it: `_shape_reject` ([[warmth]]) returns a notice *before* any `ShapeRuntime` exists, because a refused submit would shut the SDK Executor down (`Executor is shutdown`). Low latency comes from a warm block (`init_blocks: 1` + the facility's idle-release), not a free login node.

> [!warning] No account = a terminal failure, not a queue wait
> Attaching never tests the identity mapping — only the first submit does. The manager's failure notices (`Identity failed to map to a local user name`, `… local user does not exist`, `untrusted identity` — `_NO_ACCOUNT_MARKERS` in [[server]]) arrive as the canary's error text (the API error's `.message`, kept whole by [[runner]] `dispatch_error_text`); `_no_account_failure` turns them into a terminal `down` (`ensure_endpoint_up`) / `failed` (`run_shell`) naming the refused identity, and the verdict is **sticky** on `ShapeRuntime.no_account` — a rapid re-submit got a transient `RESOURCE_CONFLICT` that flipped it back to "allocating nodes…" (live, 2026-09-03). Cleared by a re-bind/teardown or a new login (`_forget_identity_verdicts`). Live record: [[Endpoint reuse and MEP integration]] § *No account at the facility*.

> [!warning] Worker version pin is the client's job
> The MEP's endpoint and our workers must match; the seed's `env_setup` → `worker_init` pins `globus-compute-endpoint==4.15.0` **unconditionally** (a `command -v … ||` guard silently keeps a wrong-version venv → cryptic `process_worker_pool.py: -P/--port` failures). Client-side templating (`{user}`/`{venv}`) is refused on a MEP entry by `CatalogEntry._reachable` — nothing client-side can resolve it.

> [!note] The worker's parsl under `match` (2026-12-09)
> Nothing here rewrites it: a `match` entry's `env_setup` (Delta, Anvil) already starts with the reader, plain shell
> that finds the block's own user endpoint by its job's submit script and installs the parsl that endpoint runs
> ([[Facility catalog]] `worker_env`, `catalog.entry.match_env_setup`), so `sanitize_uec` resolves only
> `{gce_version}`/`{python_version}`, as every plugin version does. One difference: with no globus-compute-endpoint
> version to pin, `sanitize_uec` normally drops our worker_init so the facility's default runs; on a `match` entry it
> sends `_NO_GCE_REFUSAL` instead (one `hpc-bridge: …` line, `exit 1`), because the default floats parsl. What a dying
> pilot does next: [[Registry health]] "The worker's parsl".

> [!note] One fixed config shape — a known model gap
> `from_entry` builds one `user_endpoint_config` shape (`partition`/`account`/`walltime`/…). Real MEP templates disagree and are case-sensitive (`queue` at ALCF, `ACCOUNT_ID` at NeSI, `qos` on Anvil) — see [[MEP facilities survey]]. A per-facility key map is needed before any of those enters the registry.

> [!note] Facility-named config keys — `compute.key_map` (2026-09-17)
> A facility's template picks its own names for the keys hpc-bridge fixes (`account`, `partition`, `walltime`, …): NeSI's `reannz-slurm` wants `ACCOUNT_ID` / `WALL_TIME`, ALCF reportedly `queue`. `key_map` in the entry renames them, and the rename happens **only at the wire** (`dispatch_uec`). The runtime config keeps hpc-bridge's names because the server writes the user's confirmed `account` / `partition` into it *after* construction (`warmth._apply_account` / `_apply_partition`) and the account floor reads `account` from it; a construction-time rename silently lost a confirmed account. `sanitize_uec` keeps a key whose renamed form the strict schema accepts; a `None` value is never sent under the facility's name. Facility-native keys with no hpc-bridge equivalent stay in `defaults.extra`.

> [!note] A block's size on a facility endpoint (2026-10-24, [[Resource requests]])
> Only the facility template's own keys size its block. `takes_size_key`: a STRICT schema must
> list the key (under its `key_map` name — `cores_per_node`, `mem_per_node`, `gpus_per_node` and `exclusive` are now
> renameable); where the published template was read (`template_text`, by `load_template`) it must also render it
> (`renders`: a name the template looks up, [[template_render]] `names`; review round 2 — a schema listing, or the
> registry entry sending the key, is no evidence the template uses it; a template that does not parse renders
> nothing). With no template read, the schema listing it or the registry entry sending it
> (`defaults.extra`) lets the request through. Anything else is refused — "this facility's endpoint sets the block
> size: …" — never dropped.
> `partitions` (from the entry's `defaults.partitions`) validates a request and prices it; there is no default slice
> (the entry's defaults are the facility's). `block_size` reads the size from what the facility RECEIVES
> (`dispatch_uec`, key_map undone), as its template RENDERS it (`_rendered_size`, with hpc-bridge's own client
> runtime; review round 2 of the jinja work): a slice only where the rendered `exclusive` is false, and the cores and
> memory the template renders where they differ from the ones sent, and its rendered `scheduler_options` and
> `select_options` as the block runs with them (`resources.options_size` counts `--exclusive`, `--mem=0` or
> `place=excl` as a whole node, and the GPUs a line asks for; round 3 of the jinja review). Round 4: parsl's job script
> writes its own `--nodes`, `--time` and `--ntasks-per-node` BEFORE the template's lines and its `--mem` only where
> mem_per_node renders, so a template's own `--mem=<n>` is the block's memory where it renders no mem_per_node (Slurm
> bills its cores' share: 200 GB is 109 cores on Anvil's `shared`), a `--nodes=N` and a longer `--time` are counted by
> the terms (an unreadable one, `UNLIMITED`, leaves the charge not known; on PBS a `-l select=N` / `-l nodes=N` is
> N nodes), and a line read nowhere here — a memory per CPU or GPU, a CPU or task count (`--mincpus`, `--ntasks`,
> `--cpus-per-gpu`, `--ntasks-per-node`), a PBS chunk of its own — costs the whole node (`why_whole` `unsized`). Where the template does
> not render for the config, or renders one of those as unread, the block is the whole node, never the slice; where
> the name it fails on is the account and none is set yet, the terms say so (`why_whole` `account_first`: "read from
> the facility's template once an account is set: it renders nothing without one"; any other failure says nothing
> of the account). The render is the one the idle
> window reads (the same request), and [[warmth]] `warm_template_reads` makes it in a thread before a block starts.
> **A partition's block memory** (`with_block_memory`, PR #383, the user's call of 2026-12-16; only with stewards on, the
> facility's `block_memory`, set where a server binds it — [[stewards]] `bind_facility`): where the partition
> states one (`PartitionShape.block_memory_mb`: Delta's 2000 MB), a compute block that asks no memory, whose cores'
> default is less and whose rate stays the same, asks it in this template's whole GB (2 GB) — `block_size` (the
> terms, the footprint) and `dispatch_uec` (the wire) both read the config with it, so they agree. On Delta's `cpu`
> 2 GB bills 1024 against one core's 1000: none is added there. The render `block_size` reads goes through `dispatch_uec(…, block_memory=False)`: its config
> already carries it.
> A slice also needs a partition the entry calls per-core (review round 2); a curated whole-node partition is whole, and is sent
> `exclusive: true` (where the template takes it) and none of the entry's slice (`cores_per_node: 1`, `mem_per_node`);
> else the template's own default, costed as a whole node (review round 1). A whole node's cores: see the next note. Several nodes are not offered. The Anvil entry
> sends no `exclusive` (round 2: on every partition it read as a slice, `wide` and `gpu` too). A memory above the
> cores' per-core share, on a partition the entry knows that share for, raises the `cores_per_node` sent beside the
> whole-GB memory (`_wire(cover=True)`; [[resources]] `cores_for_memory`, the Anvil live test of 2026-11-10): Anvil's
> 8 cores with 15.5 GB go as 9 cores and 16 GB, 1 core with 1.9 GB as 2 cores and 2 GB. `block_size` reads the keys
> before that raise (`cover=False`) and `effective` makes it by the same rule, so the terms say from what.

> [!warning] A whole node sends the node's cores (the Anvil field report, 2026-12-09)
> parsl's `cores_per_node` is the job's `--cpus-per-task` and `PARSL_CORES`, and SrunLauncher's step — the worker
> pool — is bound to those CPUs however many the job holds. Anvil's and Delta's templates render
> `cores_per_node: {{ cores_per_node | default(1) }}`, so a whole node sent with no core count (as `_wire` did until
> then) ran every command and row on CPU 0, with one worker (`PARSL_CORES=1`), of a 128-core node billed whole: a
> campaign on `wholenode` lost two blocks, 340.9 core-hours at about 1/128. Now `_wire` sends a whole node — a
> whole-node partition, or `exclusive: true` asked (`whole_node=True`) — the node's cores from the registry's partition
> data (`shape.cores`) as `cores_per_node`, where the template takes the key; at most a partition's MaxCPUsPerNode
> (`shape.max_cores_per_node`; more pends forever — review round 1: the node still bills whole, and `usable_cpus` is
> the capped count); never a slice's cores, and none where the node's count is not known. One rule for every path that sends a facility block, since all of them go through
> `dispatch_uec`: the session's block, a batch's, a campaign's pool (`mep_pool.fit_facility_pool`), an env build.
> `block_size` reads what the worker then gets from the same render (`_rendered_size` → [[uep_template]] `usable_cpus`:
> the rendered `cores_per_node` on Slurm; `Size.usable_cpus`) for the terms ([[terms]] `block_terms`,
> `BlockTerms.usable_cpus`). Where it is below what the block may bill — a template with a core count of its own, a
> MaxCPUsPerNode, or a node the registry does not size (Delta's partitions, Anvil's `wide`, whose default block is
> sent 1 core and may bill the whole node) — the terms say what a command or row can use and how to get more
> ([[notices]] `_usable_cpus_sentence`). PBS: not read (whether a chunk's `ncpus` binds is the site's cgroup setup).
> Proofs: `tests/test_facility_cores.py`.

**A block's steward** ([[stewards]] step 5). `dispatch_uec` pops the steward key (`stewards.KEY`) from the runtime config, maps the rest as before (`_wire`), then hands the wire to `stewards.into_facility_wire`: the snippet's facility form becomes the first line of worker_init (under the facility's name for it), before the config's own — or alone, where it sends none (Polaris, Crux) — and nothing is added where a strict schema takes no worker_init. A config without the key is sent exactly as before. `from_entry` also keeps the entry's `node_exchange` and `node_proxy` (`MEPFacility.node_exchange`, `.node_proxy`) for the stewards' placement, the snippet's proxy and the install's counterpart.json. Proofs: `tests/test_stewards_mep.py` (Anvil's, Delta's and Polaris's published templates).

## See also
[[facility-base]] · [[facility-remote]] · [[server]] · [[Facility catalog]] · [[MEP & templated endpoints]] · [[Endpoint reuse and MEP integration]] · [[MEP facilities survey]] · [[Cost control]] · [[shapes]]
