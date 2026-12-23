# facility-remote.py — `facility/remote.py`

> [!abstract] Role
> Everything machine-specific for a remote **Slurm or PBS** cluster, behind one [[facility-base|Facility]]: the SSH transport, the per-facility `MachineProfile`, the `globus-compute-endpoint` CLI driver, and `SlurmFacility` (bootstrap / provision / teardown / config template). Despite the name, `SlurmFacility` drives **both** schedulers — the template split, not the class, is scheduler-specific.

## The pieces

- **SSH transport** — `SshTarget` + `ssh_exec()`: every remote script goes through `remote_bash`, one line, `bash -c '__hpcb_s=$(printf %s "$@" | base64 -d) && set -- && eval "$__hpcb_s"' bash <base64, in words of 1,000 characters>` (the words are bash's arguments, outside the quotes: BSD csh, Ubuntu's `/bin/csh`, refuses a word over about 8 KB, and the discovery probe's base64 is about 10.7 KB as one — "Word too long", PR #270's CI; `set --` clears them before the script runs) (`-lc` with `login=True`: a login bash, the site's profile and modules, for every step that needs gce, the scheduler or the probe's PATH). sshd hands the command to the user's login shell, and tcsh/csh refuse a newline inside single quotes and expand `!` even there: until code review 2026-12 (#10) a tcsh user's bring-up built a whole venv and then failed to claim it, and a PBS teardown's `sed '$!ba'` cancelled nothing. Base64 passes every shell untouched (sh, bash, zsh, tcsh, csh, fish), so no script needs a per-shell rule. A decode that fails (no `base64`, one that refuses `-d`) fails the step with its own words; it never runs an empty script as a success. **What a site sees:** every hpc-bridge SSH step runs `base64 -d` and `eval`s the result. That is this transport, not an intrusion: `ps` or an IDS rule on decode-and-eval shows it, and decoding the argument shows the step's script. `SshTarget.master_alive()` is the one `ssh -O check` (no new login). `BatchMode` (never prompts), reaps the child on timeout/cancel (no process/FD leak), and gives ssh `/dev/null` for stdin when there is no payload: the server's own stdin is the MCP channel, and an ssh that inherited it either read the agent's next request or set the pipe non-blocking so the server read end-of-input (2026-10-15; `tests/test_subprocess_stdin.py` keeps every subprocess off it). **Identity defers to `~/.ssh/config`** — `user`/`key_path` are optional; absent ⇒ a bare `host` so OpenSSH resolves `User`/`IdentityFile` **and `ProxyJump`** itself (`-i`/`IdentitiesOnly` only with an explicit key). That `ProxyJump` deferral is why a **bastion two-hop** (ALCF Aurora: `bastion.alcf.anl.gov` → login node) is transparent — no new code ([[Aurora (PBS + bastion) bring-up]]). Also drives the un-indexed [[discovery]] probe (`ssh_exec` on a bare target, pre-endpoint). The control channel of [[Two-channel architecture]]; see *Persistent SSH* below.
- **Interactive-auth hand-off** — `is_interactive_auth_failure` recognises a `BatchMode` denial where the server *offers* `password`/`keyboard-interactive` (vs a plain `publickey` refusal or a dead host); the probe raises `NeedsPreauth`, which the server turns into `phase="needs_preauth"` carrying `SshTarget.preauth_command()` — the `ssh -fN -o ControlMaster=yes …` line the **user** runs in their own terminal, on the same `%C` ControlPath, so the server's later calls multiplex over the master they opened ([[MFA and interactive SSH auth]]).
- **Per-facility data** — `MachineProfile`: host, `env_setup` (module + venv), `interface`, partition, account, scratch, plus **`scheduler`** (`slurm`/`pbs`), **`cpus_per_node`** (PBS) and **`account_required`** (the entry's flag; `SlurmFacility.account_required` exposes it to the server's account floor, as `MEPFacility` does — False for a bring-your-own facility or a profile built by hand) — supplied by the [[Facility catalog|catalog]] (`profile_from_catalog_entry`, which derives `endpoint_name` = `hpc-bridge-<id>` when a seed omits it and resolves `{user}` / `$USER` / `{venv}`), no longer hardcoded per machine.
- **hpc-bridge's endpoint venv** — `RemoteEndpointCLI.venv` is the `ManagedVenv` parsed from env_setup (None for a hand-written one). `ensure_venv` runs `endpoint_venv.ensure` once per process, from `bootstrap` after the web reuse check and from `provision`; `use_working_venv` serves `teardown`, which never builds and runs the CLI where the endpoint was STARTED: `teardown` passes the endpoint's own worker_init when `adopt_endpoint` read it or `provision` started it, so a reconnect that emptied or rewrote env_setup (live on globus1, 2026-10-13: `command not found`, the manager left running) does not lose the CLI. A hand-written started line, or none, is used as given with no search; hpc-bridge's line activates the first working candidate (its keyed venv, its unkeyed one, the default `$HOME/hpc-bridge/gce-venv`, then any `-endpoint-*`; `_env_prefix`). A search that can't tell, or finds nothing of hpc-bridge's when nothing says the endpoint is ours, falls back to the started line, else env_setup. None of hpc-bridge's runs for a line of hpc-bridge's ⇒ it cancels the blocks and reports that no CLI is left. The choice lasts one teardown: `end_teardown` runs in the teardown's `finally` and at the start of every `ensure_venv`. `profile_from_catalog_entry` resolves `{venv}` to `HPC_BRIDGE_REMOTE_VENV`, else `<venv_dir>/gce-venv` for the route's `compute.venv_dir` (its `{user}` / `$USER` resolved as scratch_root's, by `endpoint_venv.with_user`: `$USERNAME` and the like are other variables, left as they are in every template; #324, [[Standing up the endpoint]] § *Where it lives*), else the default `$HOME/hpc-bridge/gce-venv`, left for the login node to expand (`/home/{user}/…` until 2026-10-29: not NERSC's home, the Perlmutter report, item 4), applies the upgrade-on-read (`migrate_env_setup`) and refuses an unsafe `{venv}` for hpc-bridge's line, naming where it came from (the variable, the facility's venv_dir or the default). See [[facility-endpoint_venv]].
- **Blocks run their manager's venv** — every task's config carries `worker_init`; `adopt_endpoint` (called by `warmth._provision` before the first runner) reads the endpoint's OWN configured one from its published template (`facility.base.endpoint_metadata`, shared with the MEP; `configured_worker_init` parses our template line's default, encoded once or twice) and `dispatch_uec` sends it. Unreadable ⇒ the profile's; only a successful read is cached. After a `start` it did itself, `provision` marks the endpoint adopted with the profile's own line and reads nothing (a same-id restart re-registers seconds later, so the web would still serve the old template). `worker_init_note` says when it differs from the facility's env_setup beyond the upgrade-on-read (which includes the default venv as plugins up to 0.1.25 spelled it, `/home/<login user>/hpc-bridge/gce-venv`: `endpoint_venv.spelled_as_default`), with a WARNING when hpc-bridge's line was replaced by an empty or hand-written one on the running endpoint.
- **gce driver** — `RemoteEndpointCLI`: runs `globus-compute-endpoint` over SSH via `_gce`; also `login_exec` (backs the `login_shell` tool), `seed_storage_db` ([[Credential seeding]]), `configure`/`start`/`stop`, `clean_uep_pidfiles` (removes stale per-UEP `daemon.pid` files scoped to the endpoint UUID so a rebuilt worker doesn't hit "Another instance is running" → exit 73 — [#37](https://github.com/globus-labs/hpc-bridge/issues/37); `provision` calls it before a restart), `cancel_blocks` (scheduler-aware — `scancel`, or `qdel` via `_cancel_blocks_pbs`), and `close` (drops the ControlMaster; a teardown calls it only once it finished). `stop`, `delete`, `remove_uep_dirs` and `wipe_storage_db` run only on the endpoint's login node (see *Teardown on a load-balanced login pool* below).
- **Orchestration** — `SlurmFacility`: `bootstrap`, `provision`, `config_template` (picks `_SLURM_TEMPLATE` / `_PBS_TEMPLATE` by `profile.scheduler` — [[MEP & templated endpoints]]), `teardown`, `manager_online` (web), `find_online_endpoint` (web reuse).
- **How the server reads it** (consolidation Stage 5) — through the typed seams of [[facility-base]], never by attribute name: its route is `"personal"` (`capabilities_of`: both shapes, so every capability); its profile-backed properties (`scheduler`, `partitions`, `quick_partition`, `allocation_units`, `account_required`, `scratch_root`) and `alias` / `auth_method` are `FacilityMeta`; `dispatch_uec`, `block_size`, `adopt_endpoint` and what the adopted template renders (`fresh_ueps`, `logs_block_requests`, `compute_init_blocks`, `takes_resources`, `takes_pools`, `block_memory`) are `UepContract`; the CLI, the profile's SSH-side settings and the operations that must reach the login node (`login_exec`, `bootstrap`, `repair_endpoint_env`, `teardown`, `ride_master_on_node`, `over_open_master`, `find_online_endpoint`, the seeded store's two) are `SshGateway`. Its own Slurm/PBS template branches stay here: Stage 11 collapses this stack to one LocalProvider template.

## How a stand-up flows

`bootstrap` is the entry point, and it is **reuse-or-SSH**: it first asks the Globus *web* service whether we already own an online endpoint (`find_online_endpoint`) → reuse over AMQP, **zero SSH**. Only if none is online does it seed credentials (when needed) and call `provision`: `configure` if absent → write the engine-free manager `config.yaml` + the scheduler's UEP template → `start` (detached) → capture & **pin** the login node. See [[Standing up the endpoint]] — including how the server rewrites a refused first SSH into `NO SSH ACCESS to <host> as <user>` for a newcomer (`_explain_provision_error`, [[notices]]).

> [!note] A compute user endpoint per block request, which exits when idle (#24, 2026-10)
> Both templates open with a compute-only block: `idle_heartbeats_soft: <Profile.uep_idle_heartbeats>` (20 × 30 s = 10 min after its last task; the hard idle limit then applies too) and a comment naming `hpcb_block`, the token [[warmth]] `_fresh_block` changes per block request. The web service keys a user endpoint on its config, so each block request gets a fresh compute user endpoint and its pilot is that endpoint's first — a first pilot a stop cancels, or one that dies before it connects, fails our queued check instead of being replaced (live 2026-10-16, `queued_check_relaunch`). The number also reaches that user endpoint's OWN log: `endpoint_setup: "true hpcb_block={{ hpcb_block | default(0) | int }}"` (both templates, compute branch) is a no-op that globus-compute-endpoint 4.18 logs at the user endpoint's start (`Endpoint._run_command`: `running endpoint_setup command: …`, `BLOCK_REQUEST_LOG`; a block request is a number only by `block_number` (below `BLOCK_MAX`), the one rule [[warmth]] and [[scheduler_ops]] read it by), rendered `| int` so only digits ever reach that shell, whatever a config carries. Nothing else in a user endpoint's directory names its config: the rendered config reaches the process on stdin and its log only under `debug: true` (globus-compute-endpoint's `core_endpoint.py`), `endpoint.json` holds only its own id (its `endpoint.py`), and the uuid in `uep.<eid>.<uuid>` is the service's. That line is how a stop finds the user endpoint a check of ours went to ([[stopping]] `_settle_by_evidence`). `compute_init_blocks` (`compute_init_blocks()`: the compute branch's `init_blocks` default, `@@EAGER@@`, read once or None) says how many blocks each new compute user endpoint starts by itself — 0 in batch mode, 1 in interactive; the stop's evidence runs only at 0. `logs_block_requests` says whether the bound endpoint's template has it — `provision` sets it when it writes the template, `adopt_endpoint` reads it from the published one (`logs_block_requests()`); an endpoint configured before it keeps fresh user endpoints but gives a stop nothing to match there. The login user endpoint is unchanged. `fresh_ueps` says whether the bound endpoint's template is such a one: `provision` sets it when it writes the template (with a heartbeat count above 0), `adopt_endpoint` reads it from the published template (`gives_fresh_ueps`, zero-SSH, once per endpoint; unreadable ⇒ False). An endpoint configured by an earlier plugin keeps one compute user endpoint (one per block request would never exit there) until it is torn down and connected afresh. Each user endpoint leaves a directory on the login node (`~/.globus_compute/uep.<eid>.*`: logs, runinfo, submit scripts) that stays until the endpoint's teardown — one per block request now; removing them is a follow-up, not done here.

> [!note] `strategy_period: 5` — the first result's latency (2026-10)
> Both templates (`_SLURM_TEMPLATE`, `_PBS_TEMPLATE`) set `job_status_kwargs: {max_idletime: <profile>, strategy_period: 5}`. 5 s is Globus Compute's own default; the templates had 30 s from when idle-release landed, with no latency reason recorded. **Only new endpoints get 5 s.** An endpoint configured before this change and still running keeps 30 s: reuse (`bootstrap`'s web reuse, `provision`'s early return for a running endpoint) never rewrites the template, so it changes only when the endpoint is torn down or its manager is restarted. `warmth._IDLE_GRACE_S` is sized to the 5 s pass; a test ties it to the rendered templates. `strategy_period` is how often parsl's `JobStatusPoller` runs the scaling strategy. A new user endpoint cannot submit a block before the first pass that knows its executor, one period after the UEP starts: the poller's timer fires its first pass inside its constructor, before `GlobusComputeEngine.start` calls `add_executors`. A first SSH result starts two UEPs (login shape, then compute), so 30 s cost about a minute. UEP start → first scale-out measured 30.5 s on the fake cluster and 30.9–31.0 s on globus1, while sbatch → worker answering took ≤ 5 s.
> The period is **not** the scheduler query rate. A pass calls the provider's `status()` only once per `status_polling_interval`, which parsl fixes at 60 s for Slurm/PBS/Torque (`squeue`/`sacct`/`qstat`). For `LocalProvider` it is 5 s, an in-process `os.kill(pid, 0)`. Otherwise a pass counts outstanding tasks in memory, and `sbatch`/`scancel` run only on a scale-out or scale-in. Idle-release timing: [[Cost control]]. A facility MEP's period is the facility's (the fake MEP's template has 15 s); hpc-bridge never writes it.

> [!warning] Login-node pinning
> The manager lives on ONE login node, but HPC SSH aliases round-robin. `start` captures the FQDN *in the same SSH connection* that launches the daemon (a separate probe could resolve a different node), records it via [[state]]'s `LoginNodeStore`, and the CLI `rebind`s straight there next session. **`_routable_pin` first drops a FQDN that isn't reachable from the client** — an internal suffix (`.local`/`.internal`), a single label, or a **management-plane** name (`hostmgmt`/`cm`/`mgmt`/`ipmi`/`bmc` labels, e.g. Aurora's `aurora-uan-0009.hostmgmt.cm.aurora.alcf.anl.gov`) — falling back to the alias, so a non-routable pin can't break teardown/reconnect ([#33](https://github.com/globus-labs/hpc-bridge/pull/33)).
>
> **The client's vantage (2026-11-03).** Everything the login node says about itself — `hostname -f` (`HPCB_HOST`) and `$SSH_CONNECTION`'s server field (`HPCB_ADDR`) — is the NODE's view. Behind NAT, a port-forward, a ProxyJump bastion or a VIP that address is internal: a user driving the fake cluster from the host (`hpcb-fake` → `localhost:2222`, a Docker port-forward) got pinned to `172.20.0.7`, a Docker address the Mac cannot reach, and every later op failed. So `_routable_pin(host, addr, *, route)` is now the ONE gate between facility-side names and an ssh command, and it reads the alias's route as the client's ssh resolves it (`_ssh_route` → `SshRoute`, from `ssh -G`: HostName, Port, ProxyJump, ProxyCommand, HostKeyAlias):
> - **Direct alias:** a name (after the suffix/label rules, and resolving here) or an address is pinned only if a TCP connect to `(candidate, the alias's port)` answers from the client (`_tcp_answers`, which has no default port). The Docker case: `172.20.0.7:2222` does not answer → no pin.
> - **ProxyJump, or a ProxyCommand that reads `%h`:** no probe from here means anything. A name is pinned as a HostName override the proxy resolves; an address never. A ProxyCommand that ignores `%h` gets no pin at all (a HostName override would not steer it).
> - **A pin overrides HostName only.** `rebind` keeps the alias as the ssh destination (`SshTarget.ssh_alias`) and adds `-o HostName=<pin>` to `argv`, `control_argv` and `preauth_argv`, so the alias's Port, User, ProxyJump and IdentityFile still apply; before, it replaced the destination and lost them. The key is checked against `HostKeyAlias=` the name known_hosts keeps the alias's key under (`SshRoute.known_hosts_name`: the alias's own HostKeyAlias, else its HostName, `[HostName]:port` off port 22). `%C` hashes the overridden HostName, so the pinned node still gets its own master, and `ssh -O` finds it. **After a one-time code for the alias (the value-study pilot, 2026-12-16, product finding 2; review round 1 of #386, S1):** `complete_preauth` opens the ALIAS's master; the bring-up rides it and pins the node it started on, so `login_shell` to the pin found no master of its own and met the second factor again. Now `login_exec` on a pinned target with no master of its own rides the alias's master — `mux_exec`, never a new login — only while it is open AND reaches the endpoint's login node, asked each time (`alias_master_on_node`: `node_over_master` of the unpinned target against `login_node`). Never sharing the socket outright: the control dir is shared by every hpc-bridge process and the discovery probe, and another session's master for the alias may sit on another node (round 0 shared it, and a pinned target then ran its unchecked steps there and its node-checked ones failed). A bring-up on a pinned target with its node known checks the node in each step's own command (`steps_on_node`, set by `SlurmFacility.provision` around `_provision`: `list`, `configure`, the pid-file sweep, the config writes, `start`), so a pin that lands elsewhere — a load-balanced address — raises WrongLoginNode before anything changes there; #265's pin-drop (`ride_master_on_node`) is unchanged.
> - **A recorded pin is checked again on every facility build** (`binding._slurm_facility`): a usable one is rebound; an unusable one is cleared from the record (the record kept: `seeded_credentials`) when the alias's own host answers or sits behind a proxy. Through a client outage (the alias's own host does not answer either) it is kept AND still used, on the rules that need no network (review 2: a reuse over the web needs no SSH, and the teardown once the network is back must reach the manager's node). So a pin saved before this fix clears itself on the next connect, even one that reuses an online endpoint with zero SSH.
> - `tests/test_login_pin_nat.py` holds the rules, and an AST scan (the vantage rule) fails any other path from `HPCB_HOST`/`HPCB_ADDR`, `start`'s report or a recorded `login_host` to `rebind`, an `SshTarget` or a re-pointing `replace`.
> - **The record is checked before the login node is touched** (code review 2026-12, rounds 2 and 3). `bootstrap` (after the web reuse check) and a repair that restarts the manager (before its stop, or before the start past a dead pin; the no-pin repair writes no record and is not checked) call `_check_store` first: a real write of `endpoints.json` (`LoginNodeStore.check`), so an unreadable file (`StoreUnreadable`, naming it), a lock file that cannot be opened, a read-only state dir or a full disk stops them before a token store is placed or a manager started — not after, when the retry recorded `seeded_credentials=False` (so teardown never wiped hpc-bridge's own store) or reused the endpoint with no record. A teardown whose work on the login node is done never fails over the local record: a record it cannot read or update is its report's `record_error`, said after "endpoint fully torn down". Over a record it cannot read it wipes no token store (whose it is is not known: it may be the user's own) and the notice says so (`credentials_unknown`), never "no token store of ours was removed". A repair's `_record_start` and teardown's `seeded_credentials=False` change the record from what is on disk, under its lock (`LoginNodeStore.update`, [[state]]).

> [!note] `select_options` — a PBS chunk's resources (2026-10-20)
> `MachineProfile.select_options` (from the entry's `Defaults.select_options`: a cluster you bring sets it in `details=`, a registry PBS SSH entry may carry it) rides every task's config, and `_PBS_TEMPLATE`'s compute branch renders it as `select_options:` for parsl's `PBSProProvider`, which appends `:<select_options>` to its own `select=<nodes_per_block>:ncpus=<cpus_per_node>` — e.g. `select_options="ngpus=4"`, `cpus_per_node=64` → `#PBS -l select=1:ncpus=64:ngpus=4`. The node count stays hpc-bridge's (a `-l select=` line in scheduler_options is refused for it, [[binding]]). Only endpoints configured after this change render it: `adopt_endpoint` reads the published template (`takes_select_options`) and, where the profile carries select_options a template it READ does not render, sets `select_note` (metadata with no template says nothing either way: no note; review round 4, #7), which the connect says (teardown and connect again to apply them). The Slurm template has no such key.
>
> **The placement (2026-12-15).** parsl's `PBSProProvider` has no placement setting (read from its source and docs: its script is `#PBS -l select=<nodes_per_block>:ncpus=<cpus_per_node><select_options>`, then `scheduler_options`), so `dispatch_uec` (through [[resources]] `pbs_wire`) appends a `#PBS -l place=` line to the scheduler_options it sends: whole nodes `scatter:excl` — each chunk a host of its own, no other job there — however many, so a 10-node block on Polaris's personal route is `select=10:ncpus=32` on 10 hosts; PBS counts 64 CPUs on a Polaris node, so 32-CPU chunks with no placement could have shared hosts (the user's report of 2026-12-14, on a job). `cpus_per_node` stays the catalog's cores. A single whole-node block gets the line too (the same host, now asked exclusively), so a block confirmed before an upgrade is another user endpoint's config after it. A facility endpoint's template writes its own select and place: hpc-bridge adds none there — a facility endpoint's block is one node (nodes= is refused there, [[terms]] `size_refusal`), its campaign pools one-node blocks, and Jobs and swarms are SSH-only — and a `scheduler_options` sent to it replaces the facility's own (Polaris's `filesystems=` default).

> [!warning] PBS cancel reads bare `qstat -f`, never `-u`
> Slurm block-release matches `squeue -u`, but PBS Pro's `-u` filter suppresses full-format output entirely — so `_cancel_blocks_pbs` uses bare `qstat -f` (unwrapping its 80-col line continuations) scoped by the endpoint-unique `uep.<eid>` marker → `qdel`. A `-u` filter would silently no-op and let the block burn to walltime (caught in live Polaris validation, [#28](https://github.com/globus-labs/hpc-bridge/issues/28)). The marker scoping means it never touches another endpoint's jobs, same as the Slurm path.

> [!warning] `gce list` parsing is fail-loud
> `status`/`endpoint_id` parse `gce list`'s ASCII pipe-table via `_parsed_rows`; a gce version/format change **raises** rather than being misread as "no endpoints" (which would trigger a wrong re-provision). See [#8](https://github.com/globus-labs/hpc-bridge/issues/8).

> [!warning] A `list` that fails says why (texttable 1.7.2, 2026-10-20)
> texttable 1.7.2 broke `list` itself (a traceback ending `AttributeError: 'Texttable' object has no attribute '_width'`; the pin and the venv check's repair are in [[facility-endpoint_venv]]). `endpoint_id` raised `remote list failed: <the whole traceback>`, and the notice kept a message's first 500 characters (both ends since 2026-10-29, [[notices]] `_ends`), so the agent read only "Traceback (most recent call last): … line 12, in". `_cli_said` now turns a traceback into its last line (the exception) plus the frame that raised it, keeps any other text by its END — its last meaningful lines that fit in 400 characters, after a cut mark (`said_end`, [[facility-base]]; since 2026-10-29, when a user's noisy `.bashrc` — Lmod's swaps, a stale `.gitconfig.lock` — filled the 500 characters ahead of the real error: the Perlmutter report, item 5), where an ssh verdict the notices classify sits — and adds one line saying what this break is and its fix: hpc-bridge repairs the venvs it builds; in an environment it does not manage (a hand-written env_setup, a facility's own install) `pip install 'texttable<1.7.2'` there. `status` still reads a failed `list` as None (teardown's re-checks rely on it never raising) but keeps its words in `last_list_error`, which a refused `start` quotes — gce's second-start refusal is exit 73 with no output, so before, that error said only "no output". The decisive words come last, where the notice's cut never reaches ([[notices]] `_ends`): the start's own words after the `list` note when the start said anything, else "no output" and then the `list` note. How the endpoint id is found is unchanged (reading `endpoint.json` instead is #8's follow-up, out of scope here). `configure` and `start` quote their failure through `_cli_said` too (they quoted the whole output); their `ConfigStepFailed.said`/`tail` are still read from the whole output. Teardown's ssh failures (`use_working_venv`'s `ssh: …`, `stop`'s) keep the end the same way, so a denial behind a banner still reads as one.

> [!note] Persistent SSH (ControlMaster) — authenticate once
> `SshTarget.argv` appends `ControlMaster=auto` + a `%C`-keyed `ControlPath` + `ControlPersist` (configured by `_control_settings`, [[config]]) when a socket dir is set, so all of a facility's SSH — the ~10-call cold bootstrap *and* the [[discovery]] probe — rides **one authenticated connection**. On a key facility the master opens non-interactively; on an MFA facility the user pre-opens it once (one Duo) and the server's `BatchMode` calls multiplex over it. `close` tears it down (`ssh -O exit`); `ControlPersist` self-reaps regardless. *(Honest nuance: the post-`start` `rebind` to the pinned node means a cold bootstrap ends with two masters — alias + node — so 2 auths, not 1; still decisive vs ~10.)* The socket dir is kept **short** by `_short_control_dir` ([[config]]): ssh checks the whole expanded `ControlPath` against the Unix socket cap (~104 bytes on macOS), so a deep `HPC_BRIDGE_STATE_DIR` would fail every SSH with `ControlPath too long` before authentication ([#50](https://github.com/globus-labs/hpc-bridge/issues/50)).

> [!note] Endpoint reuse (zero-SSH reconnect)
> `find_online_endpoint` reuse is the keystone that lets a reconnect session avoid SSH **entirely** — one of two MFA mitigations (the other is persistent SSH, above) ([#3](https://github.com/globus-labs/hpc-bridge/issues/3)). It gates on `manager_online` **alone — no liveness probe** (a probe can't tell a dead ghost from a cold-starting fresh worker); a dead "online" ghost is instead recovered downstream, where the robust [[Warmth, the canary & cold-start|canary]] maps its shut-down Executor to `provisioning` ([#37](https://github.com/globus-labs/hpc-bridge/issues/37)). See [[Two-channel architecture]] and [[Discovery today]].

> [!note] A block's size (2026-10-24, [[Resource requests]])
> `MachineProfile.partitions` (what discovery or the registry knows of each partition) rides the profile. The Slurm
> compute branch renders parsl's `cores_per_node` / `mem_per_node` beside `exclusive`, and both templates pick the
> launcher from `nodes_per_block` — SimpleLauncher for more than one node (one worker, in the batch script on the first
> node), SrunLauncher / SingleNodeLauncher for one. That launcher line is `takes_resources`, read by
> `adopt_endpoint` from a published template and set by `provision` when it writes one (`SlurmFacility.takes_resources`,
> None until known). `dispatch_uec` maps the compute config's size at the wire through
> [[resources]] (`block_size`, `slurm_wire` / `pbs_wire`): the runtime config keeps hpc-bridge's keys and the session's
> choice. An endpoint configured before this change renders none of it: no default slice there, and a size request is
> refused (teardown and connect again).
>
> **A block's steward** ([[stewards]], step 4): the runtime config may carry `hpcb_steward` (a mailbox and a label);
> `dispatch_uec` pops it first (never sent as it is) and, on a compute config, after the endpoint's own worker_init is
> chosen, sends `worker_init = <stewards.snippet>; <that worker_init>` (`stewards.into_wire`; the snippet alone where it
> is empty). A config without the key is sent exactly as before (pinned against a frozen copy). The snippet runs in
> parsl's batch shell: it defers a SIGTERM that comes with a grace (Slurm's walltime or preemption, PBS's qdel or
> walltime) and, after one, waits at most 15 s for a registered steward to report, then dies of the same signal, so
> the job is not reaped before its `ending` (live on Anvil, 2026-12-14). A plain Slurm scancel kills at once: no
> `ending`, no wait. On PBS a block ends a few seconds later after a qdel, at kill_delay at the latest.
>
> **The workers follow the block** (batch row sizing, 2026-11-04): `dispatch_uec` renders `max_workers_per_node` as a
> batch-derived block's slots + 1 ([[resources]] `WORKERS`, `hpcb_workers` in the runtime config, dropped at the wire),
> else the cores the block holds (asked, or a whole node's as the partition says), else `sizing.WORKER_CEILING` for a
> whole node of unknown cores — parsl caps the pool at the CPUs it counts there, and the idle workers' memory is
> measured and taken off what rows may use. It was the profile's fixed 2 before, and every SSH batch ran one row at a
> time.

## Teardown on a load-balanced login pool (NERSC Perlmutter, 2026-12-02)
`perlmutter.nersc.gov` has 15 addresses, and each address is itself load-balanced over the login nodes. hpc-bridge
bootstrapped over the user's ControlMaster for the alias `perlmutter`, on login node login36, and pinned the address that
connection reached (`$SSH_CONNECTION`: 128.55.126.1). Later the user opened a master to that address, and it landed on
another login node. There the teardown's `globus-compute-endpoint stop` read the shared home's `daemon.pid` and failed
(`NoSuchProcess`: the pid lives on login36), after `remove_uep_dirs` had removed the live endpoint's `uep.*` dirs. An
address pin (or any pin) is a ROUTE to a node; it does not say which node a connection reaches.

- **The login node, by hostname.** `start` prints `HPCB_NODE=$(uname -n)` in the same connection that starts the
  manager; the CLI keeps it as `login_node`, the handle and the endpoint record carry it ([[state]] `login_node`), and
  `binding._slurm_facility` loads it with the record. An adopted manager (already running) keeps the node recorded for
  the same endpoint; one an older plugin started has none, and nothing below changes for it.
- **Each state-changing step checks the node in the same command.** `stop`, `delete`, `remove_uep_dirs` and
  `wipe_storage_db` start with `[ "$(uname -n)" = "<node>" ] || [ ! -e "<dir>/<name>/daemon.pid" ] || { echo
  "HPCB_WRONG_NODE=$(uname -n)" >&2; exit 86; }` (`_node_check`). So a step runs on the
  endpoint's node, or on ANY node once its manager is known stopped: its `daemon.pid` gone from the shared home.
  globus-compute's own stop removes that file (gce 4.18 `Endpoint.stop_endpoint` unlinks it if the daemon did not), and
  a running manager always has one; a stale one (a crash) still refuses. Never `list` or psutil from another node:
  there a live manager reads as not running. Elsewhere the step does nothing and raises `WrongLoginNode` (reached,
  node). `cancel_blocks` is not checked: the scheduler is the cluster's, and the teardown runs it even when the stop was
  refused on another node. Nor are the bring-up's writes (`clean_uep_pidfiles`, the config, the token store's seed):
  they come before a start, on the node the start then records.
- **A stop that failed removes nothing after it.** When `stop` failed and `list` still says running (`stopped` False),
  `delete`, `remove_uep_dirs` and the token wipe are skipped, whatever node the ssh reached — the guard for an endpoint
  with no login node recorded (one started before this), whose answer says so. An unconfirmed stop (`stopped` None, a
  slow filesystem's timeout) goes on as before.
- **Riding a master that lands there.** Before the teardown's gate, `ride_master_on_node` asks each ControlMaster that
  is ALREADY open — the pinned route's, then the alias's — which node it reaches (`node_over_master`: `ssh -O check`, then
  `uname -n` over it; never a new login) and rides the first on the endpoint's node. Live, the user's alias master was
  on login36. A pinned route whose master reached another node names no node: its pin is dropped (`_drop_pin`; the
  record and its `login_node` are kept). A pin that was not seen elsewhere is put back when the teardown ends
  (`_ridden_from`), so a per-node pin (Midway's kind) still serves the session's retries and repairs.
- **An SSH connection already open, for two commands only (`open_master`, `over_open_master`, `mux_exec`, `same_login`; #367, #368, approved by the user 2026-12-15; reworked in review round 1).** When hpc-bridge's login channel certainly did not run the cancel's qdel/scancel of our job ids or the meter's read ([[sched_channel]] `_over_users_ssh`), they run over a shared connection that is ALREADY open. `open_master` works out each candidate's LITERAL socket path with `ssh -G` (`resolved_control_path`: the user's config as it is plus our ControlPath and HostName override — `%C` hashes the ProxyJump too, so it is worked out BEFORE any override; `ssh -G` opens no connection but EVALUATES that config like every ssh hpc-bridge runs, a `Match exec` included; its `config` argument, `-F`, is for tests, which never read the developer's own) and asks `ssh -O check` on that path alone (`mux_alive`); the candidates are the CLI's target (the pinned login node, when pinned), the alias's (`_alias_target`), then a pinned one this session kept (`AppCtx.pinned_masters`) of the same sign-in (`same_login`: alias, user, socket directory — the predicate 5c7244f's `_ride_pinned_master` shares). The run goes ONLY through that socket (`mux_argv`: `ssh -F /dev/null -o BatchMode=yes -o ControlMaster=no -o ControlPath=<literal> -o ProxyCommand=false`): a master that closed since its check, or refuses another session (MaxSessions), ends the run at once ("Connection closed", 255) with no connection anywhere — never a fresh login on a key host, never a jump host's prompt, never a bastion master (review round 1, A: with ControlMaster=no alone ssh had connected directly; proven on the fake cluster: a master closed between the check and the run, sshd logged no new login). `mux_argv` refuses to build anything without a socket (G). The checks and the run share one bound (`timeout`, [[sched_channel]] `SSH_FALLBACK_S` 60 s; F). It finds only masters opened under hpc-bridge's own control directory with its `%C` naming — the one `preauth_command` opens, or one hpc-bridge's SSH left (ControlPersist); a master the user opened with a ControlPath of their own is never found, which fails closed (nothing is sent). The master may be the user's or one hpc-bridge's own SSH left open (ControlPersist): they share the path, so the answers say "an SSH connection already open" (D), and a run is a session on it: it restarts that master's idle timer. Nothing else calls it.

> [!todo] Logged, not changed (review round 1): a user's master configured `ControlMaster ask`/`autoask` prompts through its own askpass when a session joins it — the user's choice; left as it is.
- **On the wrong node, the teardown does nothing but cancel the blocks, and says so.** `_teardown` cancels the
  endpoint's scheduler blocks (cluster-wide), then returns `wrong_node` with an error naming both nodes, the blocks
  cancelled, and how the user opens hpc-bridge's connection so that it lands on the right one (`preauth_command('uname
  -n')`: over the master already open, else a new one left open; `ssh -O exit …` to try again) — each new login lands
  on one of the pool's nodes, so it may take several tries. A pinned route is dropped and the alias used from there.
  The tool answers `up` + TEARDOWN FAILED ([[server]]).
- **A teardown never closes a shared SSH connection** (2026-12-11; the CLI has no `close`). hpc-bridge borrows the
  ControlMaster: the user's own terminal, another session or a sweep may ride the same socket — an ALCF alias's
  `ControlPath` is hpc-bridge's `cm` dir on purpose, so the user's `ssh crux` IS hpc-bridge's connection — and a
  teardown that closed it ended the user's MFA sign-in (Crux, 2026-12-10; on Perlmutter a closed master had needed a
  fresh MFA login, 2026-12-02). Its own `ControlPersist` ends it: 60 s idle for one hpc-bridge's ssh opened
  (`HPC_BRIDGE_SSH_CONTROL_PERSIST`), an hour for one the sign-in command opened (`preauth_argv`), the user's own
  config's for theirs. The report's
  `ssh_kept` is the command that closes it now (`ssh -O exit …`, "" with multiplexing off), and the `down` notice
  says the connection was left open and gives it as the user's to run (an agent that ran it would end the sign-in).

Tests: `tests/test_teardown_wrong_login_node.py` (a hermetic two-node pool on one shared home: each ssh runs as a local
shell on the node its connection lands on). Live tier: the scripted cell `lb_login_teardown` (fake `site` under the
`vip` topology, whose haproxy balances per connection).

## A pid file a killed manager left (2026-10-30, the returning-user cells)
A manager killed hard (an OOM kill, a crash) leaves `~/.globus_compute/<name>/daemon.pid` on the shared home.
globus-compute's own start (`_pidfile_check`) refuses with EX_CANTCREAT (73) while the file's mtime is within three
heartbeats (`heartbeat_period`, default 30 s: 90 s) and removes a staler one itself; a live instance touches it every
15 s. Before, `RemoteEndpointCLI.start` reported rc 73 as a failure and its notice quoted the login shell's `.bashrc`
noise (`could not lock config file …/.gitconfig`), so a killed endpoint was never brought up again (c03, c05, c12, c18
of the first table).

`start()` now runs `_start_once`; on rc 73 (not "another instance" adopted, not running) `_outwait_pid_file` reads the
file with one probe (`pid_file(name)`: the node's clock, the file's mtime, `heartbeat_period` from the endpoint's
`config.yaml`, the endpoint log's last ERROR/CRITICAL line; `PidFile.parse` keeps the markers and sets the noise
apart). It waits until the file is older than the window plus a margin, polling every 10 s, inside the call when the
wait is at most `_PID_WAIT_CAP_S` (150 s: a bring-up already takes minutes, and the tool is heartbeated) — else it
raises "connect_facility again in N s" without waiting. If the mtime ADVANCES while it waits, an instance is alive
(perhaps on the other login node): it raises saying so and does not retry. Otherwise it starts once more and says so in
`start_note` (`connect._start_note` puts it in the connect's notice). hpc-bridge never deletes `daemon.pid`: globus-
compute removes a stale one itself, and one that is not stale belongs to a live instance. `_start_failed` strips the
shell's noise and, when the start said nothing of its own, quotes the endpoint log's line instead.

## A venv deleted under a running manager (2026-10-30, the returning-user cells)
`SlurmFacility.repair_endpoint_env(hpc, endpoint_id)` (called by `warmth._repair_broken_env`): the venv this endpoint's
manager runs from is broken or gone, so its user endpoints cannot import. Over the bring-up's own channel it checks
hpc-bridge's venv afresh (`venv_ready = None`, `_ensure_venv`: built again when the check fails), then — on the login
node the endpoint is pinned to — stops the manager through the rebuilt CLI and runs `provision` (configure + start).
Where no pin names the node (the round-robin alias) it does not stop anything: a stop sent there could reach the other
node and act on the shared pid file; the rebuilt venv at the same path serves the next user endpoints. Returns (what it
did, the endpoint id).

## A repair past a dead pin (2026-10-30, the returning-user cell c08)
`repair_endpoint_env` used to check the venv on the pinned login node only. With that node closed to new logins
(sshd off, its processes running on) the check met "Connection refused" and the repair gave up.

`_ensure_venv_past_a_dead_pin` now retries a check that does not reach the pin at all (`_UNREACHABLE`: ssh's
connect-to-host verdicts, never a refused login) through the facility's own host. It re-targets the CLI to the alias
with no HostKeyAlias and no HostName override (`ssh_alias=None`), as before a pin; the venv is on the shared home.
- The pin is dropped once that host answered: its check ran, or asked for the user's login. A host that does not
  answer either is the client's network (connect._drop_dead_pin's rule) and the pin is kept.
- `_restart_past_a_dead_pin` then reads the pid file through that host. Refreshed within the stale window, the manager
  on the dead node still runs: it is left running and starts its next user endpoints from the venv rebuilt at the same
  path. A second manager elsewhere would be refused by `_pidfile_check`. Otherwise the endpoint is started again
  (`provision`) on the node the facility's host reaches.
- `online_endpoint_named(name, client_factory, skip)`: the one web reuse check. `find_online_endpoint` is it, with
  the session's ghosts skipped and its error said on stderr before the SSH fallback; a caller with no facility yet
  (the new laptop's reattach, [[connect]]) uses it directly. Every web error — building the SDK Client, listing, one
  registration's status — is caught and named, so one unreadable registration never hides an online one, and a failed
  check falls back to SSH instead of failing the bring-up (code review 2026-12, #23). The SDK Client is built in a
  worker thread here and in every `manager_online` (SSH, local and MEP): its constructor opens the token store and
  checks the service's version over HTTPS, which on the event loop froze every tool call on a slow network.

**Review round 1 (2026-10-31).**
- **The pinned restart** (`repair_endpoint_env` → `_manager_exited`) no longer runs `provision` right after `stop`.
  `stop` asks, and the daemon exits later (Expanse); provision would have taken its reuse branch, started nothing and
  still claimed a restart. Now it waits for the exit: the pid file gone, or `list` not running and the file no longer
  moving. It gives up after `_STOP_EXIT_WAIT_S` (60 s) and raises.
- **`_start_again`** claims a restart only when provision did not reuse and `list` shows the manager running, and
  then records the node it started on (`_record_start`). The repair is done only then; otherwise it raises and is
  tried once more (warmth `_REPAIR_TRIES`).
- **"Still runs on the dead node"** is `watch_pid_file`'s verdict: the mtime watched across `_PID_TOUCH_WATCH_S`
  (20 s, one 15 s touch interval and a margin), "alive" only when it moves. One read of its age called a manager
  killed seconds ago "running".
- **`_drop_pin`** clears `login_host` and keeps the record, so `seeded_credentials` survives.
- **`pid_file`** maps an ssh timeout (`ssh_exec` raises a bare `TimeoutError()`) or an OSError to None ("unknown"),
  as it maps rc 255.

**Review round 2 (2026-10-31).**
- **`wanted`.** `repair_endpoint_env(..., wanted=)` asks it (`_still_wanted`) before the pinned `stop` and before
  `_start_again`'s `provision`. When the session no longer holds the endpoint (a teardown claimed it, a connect
  re-bound), it raises "torn down or replaced meanwhile", and nothing is stopped or started.
- **`_past_dead_pin`** is cleared only after `_start_again` returns. Before, it was cleared first, so a failed start
  left the retry with no pin. The retry then took the unpinned path, answered "not restarted (no pin says which
  login node runs it)", and warmth counted that as a repair done.
- **`online_endpoint_named`** reads the status of every registration with the name. An error is returned only when
  none of them is online.

**Campaign pools (batch phase 3a).** Both templates render the engine's `drain_period` (only when a config carries one) and `max_idletime: {{ max_idletime | default(<the endpoint's>) | float }}`; `takes_pools` reads both lines, and `SlurmFacility.takes_pools` is set by `provision` and learnt by `adopt_endpoint` as `takes_resources` is. An endpoint configured before is refused a campaign ([[parsl_pool]] `takes_pools`, reason `stale_template`).

> [!note] Known limits (logged, not fixed: plausible, not seen — review round 2 of #386)
> - **P2.** `login_exec` checks that the alias's master reaches the endpoint's node (`alias_master_on_node`), then runs the command over it with no node check in the command itself: a master replaced by one on another node in between would run that read-only command there.
> - **P3.** `node_over_master` runs `uname -n` with `ssh_exec` (ControlMaster=auto) after its `ssh -O check`: a master that closes in between makes that one ssh a new BatchMode login (on a one-time-code host, a refused attempt).

## The footprint after a teardown (the value-study pilot, 2026-12-16; review round 1 of #386, F3)

`RemoteEndpointCLI.footprint(eid)` runs [[footprint]]'s read ONLY over a shared connection already open that reaches the endpoint's login node — this target's own, else the alias's (`alias_master_on_node`) — by `mux_exec` (no config, BatchMode, ControlMaster=no: never a new login, so never a one-time-code host's failed attempt or a fail2ban strike), its command checking the node again (`_node_check()`), and only a read whose node is `login_node` counts. `_teardown` calls it once the manager is known stopped and its record deleted (no `delete_error`), after its steps; it returns it as `report["footprint"]` (absent when not read). A teardown that reached another node (WrongLoginNode) reads nothing, so "no process" is never said of the wrong node. [[server]] says it as "Read after the teardown: …" and sets the answer's `login_footprint`.

## See also
[[Standing up the endpoint]] · [[Credential seeding]] · [[MEP & templated endpoints]] · [[facility-base]] · [[facility-mep]] · [[state]] · [[credentials]] · [[MFA and interactive SSH auth]]

## Issue #39 — the "registration lag" that was a wrapped table (fixed 2026-09-04)

`globus-compute-endpoint list` renders an 80-column table when there is no TTY (how `_gce` runs it over SSH) and wraps
an Endpoint Name longer than ~27 characters onto a second row. `_list_rows` parses per line and matches the name cell
exactly, so `hpc-bridge-<fqdn>` names (and the harness's per-run names) were never found: the first `details=` connect
failed with "could not find endpoint … in `list` output", the retry's `status()` missed too, re-ran `start` and hit
"Another instance is running". Recovery only worked because `find_online_endpoint` asks the web service by name.
Measured live on globus1 (gce 4.13); reproduced hermetically with the captured table (`tests/test_remote_facility.py`,
the `test_39_*` tests). Three changes in `RemoteEndpointCLI`: `_gce` exports `COLUMNS=400` (honoured without a TTY);
`start` polls for the UUID for up to 30 s (the detached daemon registers ~3.6 s after `start` returns) via
`_await_endpoint_id`; a refused `start` whose manager is already running adopts it instead of failing (gce 4.13 exits 73 with
NOTHING on either stream, so the check is `status(name) == "running"`, not the "Another instance" text). The robust follow-up remains issue #8: read `endpoint.json` / the pid file instead of parsing the table.

## Host trust (security review 2026-09-04)

`SshTarget.argv` no longer overrides `StrictHostKeyChecking` (it was `accept-new`): hpc-bridge trusts exactly what the
user's own `ssh` trusts — OpenSSH's default refuses an unknown host under `BatchMode`, and any relaxation in
`~/.ssh/config` applies. An unknown/changed key surfaces as `UNKNOWN HOST KEY` (notices) with the remedy in the user's
own terminal; while a pin is in use the pin is dropped like `CANNOT REACH`. A login-node PIN (`rebind`) sets
`HostKeyAlias=<resolved HostName of the alias>` (via `ssh -G`, because known_hosts is keyed by the resolved name, found
live; `[HostName]:port` off port 22 since 2026-11-03) so a pin can never redirect the seeded credential to a machine
whose key differs. The pin is only a `-o HostName=` override on the alias (2026-11-03, above). `--` precedes the destination
in every argv; hosts are allowlisted at the model boundary (`models.SAFE_HOST`) and again in `SshTarget.__post_init__`;
`preauth_command` is shell-quoted. `teardown(wipe_credentials=True)` is what `teardown_endpoint` now calls.

`teardown()` (2026-09-04, live): stop → cancel blocks → `delete --yes` (directory + registration) → remove the
`uep.<uuid>.*` dirs → wipe the token store only if we seeded it → drop the endpoint record; it RETURNS what it did and
`_teardown_endpoint` composes its notice from that. Before, it only stopped: the endpoint stayed registered and the next
connect re-adopted it, while the tool claimed 'deleted'. The endpoint record is now written even with no routable pin,
so the seeded-credentials flag survives connect rebuilding the facility object. **0.1.18:** that write keeps the previously stored `login_host` when the handle has none (an adopted, already-running endpoint), and `seed_storage_db` refuses on the node itself when a `storage.db` is already there (`RemoteTokenStoreExists`, quoting the failed `whoami`) — `whoami` failing does not mean there is no store, and a store we did not create is never replaced or wiped.

## Teardown reports what was measured (2026-09-05)
`SlurmFacility.teardown()` returns `{stopped, deleted, credentials_wiped, ssh_kept, ssh_failed, error}` — every
key from the remote op's own result (`stop` → `(rc, stderr)`, `wipe_storage_db` → bool); `ssh_kept` is the command
that closes the shared connection, which the teardown leaves open (above). An rc 255
from the first op (ssh itself failed: no connection, or a one-time-code facility whose master expired) aborts the
rest with `ssh_failed`; the `LoginNodeStore` record survives unless the delete happened. The tool (`stopping._finish_teardown`)
answers `up` + "TEARDOWN FAILED …" for `ssh_failed`/not-stopped/raised, keeps the endpoint bound so a retry can
finish, and arms the one-time-code handoff when the denial offers a second factor. The teardown gate no longer
depends on the curated `auth_method`: with no master open it probes once (`_probe_login_node`, BatchMode `true`) —
rc 0 proceeds, a second-factor denial hands off, anything else is a failed teardown. (Review 2026-09-05, Fix-now #1.)

## A manager still shutting down after its stop (the first billed runs sweep, 2026-12-12)
On Anvil the teardown answered TEARDOWN FAILED while the manager was still in its own shutdown. gce 4.12's `stop`
signals the manager, waits 10 s for it (psutil) and, if it is not gone, exits non-zero with psutil's `TimeoutExpired`
traceback (4.15 catches it and kills the processes itself). The manager force-killed its child at 10 s and finished
half a second later, but the teardown's single `list` re-check had already read it running. `_teardown` now judges a
`stop` that did not exit 0 by `_stop_settled`: `list` read again every `_STOP_SETTLE_POLL_S` (5 s) while it says
running, with no new read started past `_STOP_SETTLE_S` (30 s) in real time (`time.monotonic`). Each read keeps
`_gce`'s own timeout (120 s), so the whole wait is at most 30 s plus one read, and N is measured, never assumed.
Review round 3: a read cut at 30 s made a slow stop that had worked (the stop's ssh timed out, its `list` took longer
and said "configured": Expanse) NOT CONFIRMED on every retry, where f0d38fd tore down. A read that times out removes
nothing anyway (below). The sleeps' own sum ends it too, so where a test's `_sleep` returns at once the loop never
spins on the real clock. A manager gone by then is torn down as usual. One still running is `stopped: False` with
`stop_waited` (how long after the stop it was last read running) and `shutting_down` (the stop's own words carry
`TimeoutExpired`, so gce signalled it). **A manager read running once is never taken for stopped** unless a later read
says so (review round 1: a read that timed out after a "running" one made it "unconfirmed", and the teardown removed
its files). A FIRST read that times out is "unconfirmed" (`stopped: None`). **Only a read that says stopped allows a
removal** (`stopped is True`: rc 0, or `list` says "configured"). Unconfirmed is not known: a read cut at 30 s may
have been about to say "running", so nothing is removed (review round 2: unconfirmed had gone on to delete and wipe,
"the delete went through"); [[server]] says TEARDOWN NOT CONFIRMED, nothing removed. A first read that is not "running" or
"configured" (`list` failed, or did not show the endpoint) measured nothing: `state_unknown` says which, the stop is
not stopped, and nothing is removed. A manager signalled and seen running past the wait on a second teardown of the
same endpoint is `stuck` (`_outlived_stop`, kept on the facility object, which a teardown retry keeps): it is not
shutting down by itself. The count is cleared for an endpoint once a teardown stops its manager and whenever
`provision` starts one (review round 2: a later manager of the same id, re-adopted or started again, was "stuck" on
its first slow stop). [[stopping]] `_finish_teardown` says a `shutting_down` stop as "TEARDOWN NOT DONE YET … still
shutting down N s after `globus-compute-endpoint stop` gave up waiting for it". It says `stuck` as TEARDOWN FAILED with
the manual step (stop its globus-compute-endpoint process on its login node; the pid file named), and `state_unknown`
as TEARDOWN NOT CONFIRMED "… whether the manager stopped is not known". Any other is TEARDOWN FAILED "… still reported
running N s later". All keep the endpoint bound for the retry. The "no login node is recorded" hint is left out only
when gce said it signalled the manager.

## The store a failed first bring-up seeded (#219)
`bootstrap` seeds the token store when `whoami` fails and records `seeded_credentials=True` before `provision`
(above). When the bring-up then fails (at `configure`, under a broken env_setup: the `lmod_bootstrap` case), no
endpoint id is known, and no endpoint's teardown would ever remove that store. `remove_seeded_store` is what
`teardown_endpoint` with nothing bound calls ([[stopping]] `_teardown_seeded_store`): where the record says hpc-bridge
placed the store for THIS login (`seeded_store`: `bootstrap`'s own test of "ours", the record's `seeded_credentials`
and the same user; local, no SSH), `wipe_storage_db_if_stopped` removes it in one command that first checks for
ANY `~/.globus_compute/*/daemon.pid` touched in the last `_PID_LIVE_MIN` (3) minutes (`find -H … -mmin`, GNU and BSD
alike; `-H` because the dir may be a symlink to project space, a small home quota, and `find` does not otherwise
descend into a symlinked starting point: review round 3): the store is the home's, shared by every endpoint there whatever its name (review round 1: another name's
running manager was left with no store). Live is judged by the file's age, as globus-compute judges it: a live
instance touches its pid file every 15 s, and one older than three heartbeats (90 s by default) is stale. So an older
one, such as a `uep.*` one a killed worker left (#37), is ignored (review round 2: one of an endpoint long deleted
refused every teardown). If a fresh one is there, a process may be running on that store, so nothing is removed
(`manager`). The answer names the file and the manual step: a teardown of the endpoint it belongs to, or, if no
globus-compute process runs there, remove the file. A `find` that fails checks nothing and removes nothing. Its SSH
first passes the bound teardown's sign-in gate ([[server]] `_login_gate`). The record then says the
store is gone (`seeded_credentials=False`, under its lock),
so a second call finds nothing and sends no SSH. Never a store the record does not say is ours: none recorded, not
seeded, or seeded for another user (the user's own tokens are never touched; an EMPTY store `whoami` left was
already ours to replace at the seed, `seed_storage_db`). A record that cannot be read raises (whose the store is is
not known), and the tool says so. `stop_endpoint` never removes it ([[stopping]] `_seeded_store_kept`).

