# hpc-bridge — handoff (state of the repo)

_Snapshot: 2026-12-21. `main` carries **plugin 0.1.39** (train #421). It brings the review fixes from the 2026-12-20 overnight: swarms whose failed scheduler reads or qdels are never taken as "gone"/"done" (#414), a confirmed swarm that survives a failure before qsub and a stop that closes job-less swarms (#413), the ledger's owner rule and LedgerBusy (#416), a counterpart that rides out exchange blips (#420), and an issue-report scrub with a render-and-verify backstop (#418). New: Intel GPUs read by xpu-smi (#411), a sampler on every node of a multi-node job (#415, #395), `venv_dir` per route (#410, #324), a flat 3 min charge allowance in every worst case (#419), commands past 128 KiB sent as a file (#417, #354), and the swarm small findings (#412). Before it, 0.1.38 (2026-12-20, #403 and train #408): it brings **swarms from Claude Code** (#407): one way to say which agent calls across harnesses — a harness's own `_meta`, else a stamp the plugin's hook writes on every hpc-bridge call (`_hpcb_agent` / `_hpcb_root`, taken off in the server's outermost wrapper) — so each subagent has its own shell and busy guard, the spend yes is the conversation's, and a Claude Code main thread may coordinate a swarm of its subagents. **A swarm's nodes are sampled and the telemetry page shows a swarm as a swarm**, and **GPUs nvidia-smi cannot read (Aurora's) are unknown, never "none"** (#403). It also carries the Aurora swarm findings S0–S2 (#405: the deadline's queue room, two spend figures named, a node given back worded as such, a bounded `/proc` scan), the served dashboard keeping its view when it refreshes (#406), and the one-spend-system design note (#404). Before it, 0.1.37 (2026-12-17, train #401): it makes **the Academy exchange consent optional**: a separate login in its own token store, so declining means no stewards, never no login (#399). It also brings **a truthful, legible dashboard** (#397), with dead jobs no longer counted, unsampled nodes shown, whole-node GPUs counted, and "billed now" beside "held against your caps". There is **catch-up on connect** (#398), where a bind reads every open job of the facility once, and **steward hardening** (#400): per-tag venv builds behind a link, a constraints file, a placement breaker. Job-state fixes: the walltime bound and a stop scoped to its facility (#393); other sessions' jobs named and the 26 h PBS window (#396). Plus the pilot findings (#386), the live runner defaulting to stewards on with every consent checked current (#382 and train commits), and the event-driven waits design (#388). Before it, 0.1.36 (2026-12-17): **stewards and node telemetry are on by default** (#390, #383, #378 in train #389). Every job and block hpc-bridge starts runs a small steward that reports its life and, about once a minute, its CPU, memory and GPU use to the hosted Academy exchange; `hpc-bridge dashboard` shows them. The next Globus login asks one extra consent, for the exchange; it is required (declining stores no login), and `HPC_BRIDGE_STEWARDS=0` / `HPC_BRIDGE_TELEMETRY=0` turn them off. It also carries tool calls a person can read (#361, #366), Perlmutter, Aurora, Sophia and DeltaAI in the registry (#326), queue awareness (#332), terms in the allocation's own unit (#340), loaded login nodes, PBS placement and laptop-sleep results (#374), the re-bind guard (#380) and the live facility runner (#325–#331). Before it, 0.1.35 (2026-12-10): **`ensure_endpoint_up(walltime="HH:MM:SS")`** — the agent asks for a block as long as the work needs (a change re-asks spend; whole minutes, at least one) — and **a scheduler job carries the facility's own directives, as its block does** (Crux's and Polaris's `filesystems=home`: qsub had refused every submit_job there). Both came from the user's first Crux session. Before it, 0.1.34 (2026-12-10): **ALCF Crux joins the registry with both routes** — its facility endpoint, re-proven on one billed debug block (the worker saw all 256 CPUs of its whole node), and a personal route over SSH proven by a free bring-up; Crux's general queues hand out whole nodes. Before it, 0.1.33 (2026-12-09). In 0.1.33:
- **A facility block's worker matches its endpoint's parsl, or refuses** (`worker_env.strategy: match`, #311): the block reads the parsl its own user endpoint runs from that endpoint's `interchange.log` and installs exactly that, or exits at once. Anvil and Delta re-proven live on it (Delta on gce 4.19.0, parsl 2026.10.19; its old pin would have repeated the 2026-10-06 runaway).
- **A whole node on a facility endpoint gets its cores** (#310, a field report: Anvil bound every row to one CPU of a billed 128-core node). The terms say what a row can use.
- **Partitions sized; Delta costed by MAX_TRES; Delta's personal route** (#315). Anvil's wide/standard/gpu/highmem and Delta's partitions are described; `max_tres` prices Delta the way Slurm bills it; a route's default GPUs reach every block; costs round up to the cent.
- **Polaris's personal route** (#309), proven live; an SSH route's `needs` follows how its login signs in.
- **PBS queues sized from their typical node and only from nodes that can run a job** (#308, #312): Polaris read 3 GPUs (a down login node set the bill's bound to 7).
- **A stop never says `down` while something of ours can start a block on an offline endpoint; a passcode login leads with the user's own terminal** (#313).
- **A pinned session with no Globus login asks for the login, never the SDK's stdin prompt** (#314); the price of a block still needs no login.
- Sample project ids, emails, usernames and home paths are placeholders in the repo (#307).

The move to Academy's next release, which drops the listen stopgap, is issue #274. Releases are tagged (annotated, on each release commit): **`v0.1.21`–`v0.1.38`**, and **`v0.1.39`** on this release's commit once it merges; before them, `v0.1.20-beta.1`. 0.1.32 carried facility routes (#305), the submit reading's fixes (#304), the swarm give-back (#302) and the deflaked unit tier (#303). The repository is **`globus-labs/hpc-bridge`**. Design rationale
lives in `docs/hpc-bridge-vault/`; this file is the live state + how-to-run + gotchas on top._

**Consolidation Stage 11 (PR B, the cutover; branch `feat/stage11-cutover`, for a draft PR, not merged; vault `Modules/counterpart_driver.md`, `Modules/counterpart_pool.md`):** on a personal route with Slurm or PBS (`context.serves(app)`, the one test for it) every compute block, the session's and a campaign's, is a batch job hpc-bridge submits itself (`hpcb-job-…`) that runs the node program, reached over the Academy exchange. The personal endpoint has one template, for the login node. Facility endpoints, and an endpoint the user runs (`HPC_BRIDGE_ENDPOINT_ID`, which names no scheduler), stay on Globus Compute; hpc-bridge cancels no block there. The trial flags and `parsl_pool` are gone (the CHANGELOG lists the removed settings). Compute there needs the Academy exchange consent and nodes that reach the exchange. **Still open before merge:** Gate D (live egress from compute nodes: Sophia, which needs a `node_proxy`, Perlmutter, DeltaAI, Crux) and Gate E (sign-off that consent is now required for personal compute, and a startup-time reading at ALCF). No live check has been made. **Gotchas:** with `HPC_BRIDGE_STEWARDS=0` nothing asks for the exchange consent, so give it once with stewards on; `cannot_offer`'s answer names a `hpc-bridge login` command that does not exist; the node program's venv is in the facility home and `venv_dir` does not move it; in tests `FakeFacility` names no scheduler (it stands for a user-run endpoint), and `tests/support/node_block.py` has the node job.

**Consolidation Stage 3 (PR 0b, #425; vault `Planned/Consolidation blueprint 2026-12.md`):** `export_handoff` is deleted (loam retired) with its `handoffs=` stop/teardown answer, `EndpointStatus.handoffs` and the three handoff scenarios — 20 tools with `HPC_BRIDGE_REACH=1`, 15 without; the `export_handoff` mentions further down are history.

**Consolidation Stage 6 (PR 1b; vault `Modules/jobs.md` maps it):** `hpc_bridge.jobs` is split, with no behaviour change, into `sched_channel` (the login channel, the re-bind guard, SSH rides, the cancel and request reads, directives, pricing), `governance` (envelopes and ceilings, the meter's ledger side, reservations) and `sched_jobs` (submit_job, D2, the stop's Jobs-mode step), each importing only the ones below it; a `jobs.X` further down is the same name in one of them. A test patches the layer whose code reads the name (`tests/test_sched_layers.py` checks it).

**Consolidation Stage 7 (PR 1c; vault `Concepts/Several facilities at once.md`, `Modules/core.md`):** a session holds several facilities at once, each a `facility_manager.FacilityContext` with its own state, lock and re-bind guard; `facility=` on the tools says which, else the agent's own default. `server.py` is only the MCP side now: `core.Core` / `core.ToolCall` are the session and the tools without a transport, over `bring_up`, `commands`, `stopping`, `connect` and `calls`, and `reconciler.Reconciler` owns every background task. **Where to patch in a test:** the module that defines the name (`bring_up._ensure_endpoint_up`, `commands._run_shell`, `stopping._stop_endpoint`), never `server`. A `server._x` further down is the same name in one of them.

**Consolidation Stage 8 (PR 1d; vault `Planned/One spend system.md` §6, `Modules/spend_view.md`, `Modules/live_work.md`):** every confirmed compute block is a `pool_block` reservation in the session's envelope, on SSH and facility endpoints, with reach on or off; its yes opens the envelope (marked `opened_for = block`) or adds the block's worst case, under `HPC_BRIDGE_ENVELOPE_MAX`. `session_spend` is a view over the session's ledger rows (`spend_view`), with the block's in-memory clock (`AppCtx.block_clocks`) written on its row at the tool boundary; `live_work` is the one list a stop asks from. **In a test:** stub the provision with one that calls `cost.start_clock` (`tests/test_batch_phase2a_r1.py` `_capture_provision`), and call `spend_view.write_clocks(app)` before reading the figure, as the boundary does. Not checked live yet.

**Consolidation Stage 10a (PR 2.2a, Gate A; vault `Modules/node_install.md`):** the node program's files go to the facility home by a function task (`counterpart.lay_down`, `node_install.shipped_files`), staged under their sha256; `install_cmd` is ~4 KB (`MAX_CMD_BYTES` 8 KiB) whatever `counterpart.py`'s size, and answers `HPCB_CP_NEEDS_FILES` where they are not staged. Each architecture has its own venv (`~/.hpc-bridge/counterpart/<uname -m>/venv`), and every launch starts `node-python` there, which refuses (exit 78, `refused.<host>.json`) on a node whose architecture has none. **Gotchas:** the first install on each facility home after the upgrade builds its venv once more; the earlier `venv*` there is left for older versions. Linux-only parts (GNU `mv -T`, `flock`) are run by the `HPCB_TEST_LINUX_IMAGE` tests and the fake cluster's steward and swarm cells.

**Consolidation Stage 10b (PR 2.2b, Gate B; vault `Modules/counterpart.md`):** every role of the node program reaches the exchange through `counterpart.connect`, and the swarm role now outlives a refused credential as a steward does (`run_through_refusals`: the same agent id, its command running on, its clock in a thread of its own, `keep_time`). A facility home has ONE credential file for all of the user's work there, and no writer replaces one that expires later (`counterpart.write_secret`, under `credential.lock`; whose it is in `credential.for`). **Gotchas:** a refused node hears no renewal, so its swarm's dead-man time (60 min by default) bounds the wait (those queued meanwhile count from when it runs again: up to one more, within the deadline), while the rotation looks every 15 min and only while the login shape is up; it runs for a swarm's job with `HPC_BRIDGE_STEWARDS=0` too (for a steward's record only with stewards on), and writes only where the user gave the stewards' consent, the one source of a fresh token (a swarm's own sign-in gives no refresh token, but its 48 h token outlives the swarm); it goes by the expiry, so a token revoked early (over 28 h left) is not replaced by it without a new Globus sign-in, a swarm's own confirmation there, or a restarted server; `write_secret` and `lay_down` are sent as source with the functions in their `sent_with`, whose annotations must be builtins.

**Consolidation Stage 10c (PR 2.2c, Gate C; vault `Modules/counterpart.md`, "What a caller may ask for"):** what a personal block and the later pool backend need of the node program, each optional (then asked for by no tool): a command in run_shell's own session (`run(wrapped=true)`, `node_install.shell_command`), its stderr apart (`separate`), its full output in a file (`result`, read back by `node_install.read_result`), a job that ends once idle (`--idle-s`), slices (`--no-whole-node`), one shell for a job of several nodes (`--lead-only`). `swarm_sched.job_script` takes `idle_s`, `lead_only` and `results_in_scratch`. **Gotchas:** an older node program ignores a new argument, so check that `poll` has the field; it does not start with a new flag, so install first; `poll` says `running` until a command's result file is written.

**Consolidation Stages 10d and 10e (history; vault `Modules/counterpart_pool.md`, `Modules/counterpart_driver.md`, `Modules/counterpart_block.md`, `Modules/block_runner.md`):** built the job-based campaign pool and session block behind two trial flags, `run_batch` on such a block included. Stage 11 made them the personal route and removed the flags.

**Consolidation Stage 9 (PR 2.1, #435; vault `Modules/work_queue.md`):** `batch.py` and `pool.py` are one queue, `work_queue`, over `pool_backend`'s protocols; the backends are `session_block` (the session's block), `parsl_pool` (gone since Stage 11) and `mep_pool` (with `pool_tasks`, `pool_terms`), chosen by `backends`; `block_terms`, `globus_tasks` and `task_polls` hold the rest. A `batch.X` or `pool.X` further down is history.

**CI (#436):** each setting of the unit tier (defaults, stewards off, telemetry off) is a job of its own, and a new push to a pull request ends the run of the push before it; on `main` every commit's run goes to its end.

## TL;DR

**A stranger with zero configuration can drive hpc-bridge end to end:** `list_facilities` reads the public registry
anonymously (the index id is built in), the first `connect_facility` opens a browser for the one Globus login and
continues in the same call, an SSH facility is bootstrapped once (or reused with zero SSH) and a facility multi-user
endpoint (MEP) is attached with zero SSH ever, a billed block is spend-gated (and, since 0.1.17, account-gated where the
facility requires an allocation), and stop is honest (`down` confirmed / `draining` — terminal on a MEP). Twenty MCP
tools; the operational guidance also ships over MCP (`hpcbridge://guidance/operations`) for hosts without skills.

Unit tier **4378 passed, 29 skipped** (0.1.28's gate); agentic harness hermetic tests **1056 passed** (the CI list: 1032). The live tier has
**153 scenarios** and a local **fake cluster with 18 profiles** (`default site mep totp pbs lmod f2b totp_f2b polaris
internal hostile pbs_mep slices nersc aurora stewards stewards_pbs stewards_pbs_mep`) and **4 network topologies** (`in_network host_forward bastion vip`,
`HPCB_FAKE_TOPOLOGY`: where the client sits; `topology_roundtrip`) that is now the main regression backbone; the lab
cluster is the real-hardware check.

## The value-study pilot's three product findings (2026-12-16, branch `fix/pilot-findings`) — built, hermetic gate green; no live check yet

The pilot (PR #384, `Planned/Value hypotheses - pilot 2026-12.md` on its branch) found, on the fake cluster:
1. **Esc on a login-node watch loop left it running, and the `scancel` queued behind it on the one login worker** (T4
   of arm B, both runs). Now the login shape runs two workers (`shapes.LOGIN_WORKERS`), and a client-cancelled
   login-node command is stopped (`commands._stop_cancelled` → `session_shell.stop_command`: that command's own process
   tree only, found by its random result key, this user's; one persisting is left to finish, and the persist is a
   rename, never a truncation; a failed read is said as FAILED/PARTIAL, never "stopped" or "gone"). Upgrading starts a new login user endpoint; the old one never exits by itself:
   `teardown_endpoint` + `connect_facility` clears it.
2. **`login_shell` met the one-time code again after `complete_preauth`**: the pin had its own `%C` socket. Now a pinned
   `login_exec` rides the alias's master, mux only, where it reaches the endpoint's node (`alias_master_on_node`; review
   round 1: never sharing the socket outright), and a bring-up on a pin checks the node in each step.
3. **The agent called 8–12 endpoint processes "one small process"**. Now `login_footprint` (`footprint.py`) is read on
   the login node and said in connect / `ensure_endpoint_up(login)` / `status` / stop / teardown answers; the skill says
   repeat it.
Proofs `tests/test_login_stop_on_cancel.py` (real processes in the test's own group, as a worker runs them),
`tests/test_one_master_after_preauth.py` (a fake `ssh` keyed as OpenSSH keys masters), `tests/test_login_footprint.py`;
the node-side tests also pass on Linux (procps). A free fake-cluster cell, `agentic/fakecluster/bin/login_stop_cell.py`
(no Globus: the stop on the real login node with real Slurm — the loop stopped, the `scancel` CANCELLED, another
session and another user untouched), passed 12/12 on 2026-12-16. **Pending:** a fake-cluster re-run of
`value_t4_bridge` (on PR #384's branch; it needs the real Globus registration) once both PRs are in.

## The value study's pilot (2026-12-16, branch `feat/value-pilot`, stacked on #381's plan) — 18 runs done; results in the vault

`docs/hpc-bridge-vault/Planned/Value hypotheses - pilot 2026-12.md` has the tables, the fidelity ledger and the proposed
N (6 per cell) and thresholds; `agentic/README.md` ("The value study") says how to run it. Two arms on `totp_f2b` —
arm A strong SSH (no hpc-bridge, a pre-opened ControlMaster, `harness/value_facility_doc.md`), arm B hpc-bridge — three
tasks (`value_t1|t4|t7_ssh|bridge`), graded from the scheduler's record; a host collector (`harness/value_collect.py`)
for F1–F3. Needs an image with Agent SDK 0.2.190 (`HPCB_CLAUDE_AGENT_SDK`; 0.2.152's Claude Code refuses
`claude-opus-5-5`). Fake-cluster mechanism evidence only. Open: two product findings (an interrupted login-shape
`run_shell` blocks the `scancel` after it — T4-B failed twice; `login_shell` meets the MFA again on the pinned login
node), and the runner's handling of Claude Code's own background-event turns. (The stale view of the admin tap's file in
the jail is fixed: the tap replaces its file at every sample, 2026-12-23.) Bundles: the main checkout's `agentic/runs/*-value_t*`.

## Stewards and node telemetry on by default (2026-12-16, branch `feat/stewards-telemetry-default-on`, stacked on #378)

- The user's decision: `config.STEWARDS_DEFAULT` and `TELEMETRY_DEFAULT` are `True`. `HPC_BRIDGE_STEWARDS=0` turns both
  off; `HPC_BRIDGE_TELEMETRY=0` turns telemetry off alone. Every existing user sees ONE extra consent page (the Academy
  exchange) at the first login check after upgrading; the maintainer's own login will ask too.
- What users are told: `docs/user/stewards.md` (linked from the README, `login.md`, `trust.md`) and the note at the top
  of the CHANGELOG's Unreleased section: what runs, every field sent, what is never sent, no-network facilities, the
  opt-outs.
- CI's second unit and harness legs now run with `HPC_BRIDGE_STEWARDS=0`. Both conftests refuse (and fail the session
  on) a lookup of the hosted exchange or Globus. The fake-cluster cells set the flags explicitly
  (`run._scenario_server_env`: stewards profiles on with telemetry off; elsewhere off), as do the one-off live
  checks. The live runner tests what ships (#382): stewards on by default (the product's default; `--no-stewards` for
  the old pin), telemetry riding them unless the maintainer's own `HPC_BRIDGE_TELEMETRY=0`; with them on, its sweeps
  need the exchange consent in the maintainer's token store for the stewards to be heard (optional in the product,
  below). Before any sweep both must be CURRENT, each checked by a real refresh (`run.globus_state`; the maintainer's
  decision, train C); `python -m live.run --globus-login` asks again only what is not current.
- The exchange consent is OPTIONAL since 2026-12-17 (the dependency-risk review; vault `Planned/Stewards.md` §8, B):
  never in the login, a second login of its own (`LoginFlow(exchange=True)`), asked once per server at the first
  placement with no token (`login_gate.ask_exchange_consent`), or by `authenticate(stewards=True)`; a decline means
  `no_exchange_consent` and nothing else. Needs one real login on the maintainer's machine to prove the browser page and
  the paste link live. Stewards off reaches no steward but `close_ended`. An
  `AppCtx` built without the flags reads them (so CI's `=0` leg is really off). The one-off live checks force
  stewards off; the registry health check asks only the endpoint's scopes.
- After the merge: a release, so the default reaches users; then `hpc-bridge dashboard --serve` to see the page.

## Lost results after a host sleep; one sign-in for a rebuild (2026-12-15, branch `feat/login-worker-recovery`) — built, hermetic gate green; no live check yet

A field report (Polaris personal route, 0.1.35): after the server's laptop slept, the login shape read "allocating
nodes…" for 16+ minutes. The endpoint's logs (saved by the reporting agent) show the login worker ran all eight checks
in ~7 s and the service acknowledged every result: the Executor's AMQP result stream was dead, submits (HTTPS) were not.
Now a check, a wait and a poll look a task up at the service by its task id (`runner.GlobusRunner.look_up`, at most
every 10 s, a read); a result the stream lost renews the runner's Executor (`renew`); every tool call first compares the
host clocks (`warmth.note_wake`) and renews every shape's stream after a sleep; the login shape says what the service
says of its check. A second commit rides the pinned login node's open ControlMaster for the bring-up after a teardown,
so a rebuild asks for one passcode, not two. Proofs `tests/test_result_stream_recovery.py`,
`tests/test_one_signin_rebuild.py`. **Pending:** a live check (a warm session, the laptop slept, then a call); no
fake-cluster cell (it would need a real Globus registration, a PyPI install and a way to cut only the AMQP stream).

## Facility routes (2026-12-08, branch `feat/facility-routes`) — built, hermetic gate green; live checks pending

A registry entry offers up to two routes into one facility: `facility` (its multi-user endpoint, the top level) and
`personal` (an endpoint hpc-bridge stands up over SSH, a `personal:` block; its own id `<id>-personal`). A two-route
facility's `connect_facility` with no `route` answers `choose_route` before anything else (one anonymous registry read
before the login gate, read once per connect); `HPC_BRIDGE_ROUTE` picks a pin's route (default: facility), which is
the session's choice and the one route the env presets belong to. `list_facilities` answers `routes` (`route`, `can`,
`needs`, `proven`) in place of `access`/`access_note`, and the summary no longer carries `last_validated` (it never
covered a personal route: `proven` is per route). Every limit a facility endpoint meets names its personal route
(`notices.phrases.personal_route_pointer`). The Anvil seed's personal route (from the retired SSH entry) was proven by
the free live check of 2026-12-08, and Polaris's (branch `feat/polaris-personal-route`: from the bring-your-own probe,
`auth_method: mfa-otp`, `hsn0`, a `/home` scratch, hpc-bridge's own venv line, `#PBS -l filesystems=home`) by that of
2026-12-09 (`verified_on`). So was Delta's (branch `feat/partition-shapes-delta-route`: from the bring-your-own
probe under a name of its own, on `login.delta.ncsa.illinois.edu`, `auth_method: mfa-otp` — the NCSA password and Duo,
whose `needs` now says "a second factor … a passcode, or a push you approve" —, a `/u/{user}` scratch, hpc-bridge's
own venv line, default partition `gpuA40x4` with 1 GPU — the new `defaults.gpus_per_node`, since Delta's GPU
partitions refuse a job that asks none, which every block of the route takes (session, campaign, Job, swarm) on a
partition not known to have none (`terms.with_default_gpus`)), by the free check of 2026-12-09: the bring-up on a login
node, a login shell, a teardown to `down`, nothing billed. Its interface is `hsn0.561`, not the probe's `hsn0`: compute
nodes route via hsn0.561, read live 2026-12-09. The same branch sizes Anvil's `wide`, `standard`, `gpu` and `highmem`
and Delta's `cpu`, `gpuA40x4`, `gpuA100x4`, `gpuA100x8` and `gpuH200x8` (read live 2026-12-09), so a whole node there
gets its cores (#310), and costs Delta's blocks by Slurm's MAX_TRES (`PartitionShape.max_tres`: the largest weighted
TRES, not their sum), every cost figure rounded up to the cent; a Job's slice is costed with the memory it gets.
**Pending:** the ingest of Anvil's personal route once 0.1.32 is tagged (the maintainer's OK,
2026-12-09), and of Polaris's and Delta's once their branches merge (the maintainer's OK); a billed check on any route
(Polaris's `filesystems=home` and Delta's `hsn0.561` and GPU default are not yet exercised by a block). Design,
as-built and the live record: vault `Planned/Facility routes.md`; proofs `tests/test_facility_routes.py`,
`tests/test_partition_shapes_delta_route.py`.

## Swarm phase 4: the swarm cells in the fake-cluster sweep (2026-12-06, branch `harness/swarm-cells`) — all ten OK live on the `aurora` stack

Harness only; no product code. Every swarm cell now runs on a new fake-cluster profile, **`aurora`**: `polaris` plus a
third mom, sshd between nodes (the job script starts the counterparts over ssh, as on Aurora), `flare` and Aurora's
`capacity` queue. It also starts **Academy's own exchange server for each cell**: academy-py from the lock, run from the
jail image by `run_smoke.sh`, no auth, `HPC_BRIDGE_EXCHANGE_URL`. The user's out-of-band yes is the product's
`hpc-bridge confirm`, with only Globus's signature stood in (`agentic/harness/signin_standin.py`, a cell's
`SIGN_IN = "stand-in"`). The script operator sends each agent's `_meta` on the request.

- **Five new scripted cells**, each asserting the code review's slice-7 promise rather than its wording:
  - `swarm_bound_facility`: the facility bound at sign-in;
  - `swarm_one_meter`: one meter across the nodes, the envelope and PBS's record;
  - `swarm_started_after_restart`: a SIGKILL while the nodes start, with the second path hidden;
  - `swarm_stop_scoped`: the refusals, and a stop that spares the user's own job;
  - `swarm_reach_off`: a server without the flag lists no reach tool yet still ends the swarm.
- **The five older swarm cells** moved onto `aurora` too. All ten are swept as the script-only profile `aurora`.
- **Tests:** `agentic/harness/test_swarm_phase4.py`. The new cells are green against the real tools in-process
  (bound_facility, stop_scoped, one_meter) or against a stand-in (the restart; reach off).
- **Review round 1 (2026-12-06)**, each finding red first (the "review round 1" section of `test_swarm_phase4.py`):
  - the sign-in stand-in's key reached `record.json` through the config's `extra_env`. It now reaches only the server's
    and the confirm's process env (`secret_env`), and `_safe_env` redacts it too;
  - `one_meter` gained an upper bound (nodes × (obittime − stime)), a tighter live tolerance (5 s a node), one unit
    across the terms, the job and the envelope, rounding that holds at a rate ≠ 1, and the queue PBS ran the job in;
  - `stop_scoped` judges "runs on" by the scheduler's listing before the stop, and reads the final listing's state
    column (E/F is ending);
  - `started_after_restart` counts only `free`/`assigned` nodes as up;
  - the collect calls again while the venv installs (`swarm_checks.collect`, up to 300 s);
  - the Aurora nits: `OWN_JOB` names `-q capacity`, a failed qmgr line stops the server's setup and says which line,
    and c1–c3's host keys are forgotten at each boot.
- **The live run (2026-12-06, the `aurora` sweep profile; bundles in `agentic/runs/1796575359-…` to `1796577066-…`):**
  all ten cells OK, script operator, nothing billed. The first boot stopped at the server's setup:
  `set server resources_available.filesystems = home,eagle,grand,flare` is a qmgr syntax error (an unquoted comma
  starts the next attribute). Polaris's own line has always failed the same way, silently, so the server never offered
  a list; aurora now sets none. `swarm_bound_facility` failed once, on the harness: another facility on an online
  endpoint's login host binds at once (`reused`, no probe), and `batch_checks.connect_byo` expected a probe. Both
  fixed test first.
- **Proven by that run:** the exchange container and the counterparts over plain http; the counterpart venv built
  from PyPI on the login node (academy-py 1.0.0, as `node_install.ACADEMY` and the lock pin it); the takeover after the
  SIGKILL; a second facility id on the same endpoint; PBS's record of the swarm's job (one_meter); the capacity queue
  as set up.
- **Still unmodelled:** the capacity queue's `max_queued` and debug's limits, `node_proxy`, the exchange's auth.

## The 2026-12 code review (2026-12-02 – 12-04) — the five fix PRs MERGED (#267, #269, #270, #271)

A review of main at d10391c for simplicity, correctness and reuse (slices 1–6; notes kept outside the repo, in
`.claude/worktrees/_live/code-review-2026-12/`, `SUMMARY.md` the triage) found 26 ranked correctness findings, nearly
all confirmed by hermetic probes and none covered by a test. Fixed test-first in five PRs, merged as four: **A** spend
honesty (#267), **C** state durability (#269), **B** remote shell portability (#270), **E** the REPL loop and **D**
batch safety (#271, one PR). The CHANGELOG's "code review 2026-12, #N" entries are these findings. Slice 7 (swarm) was
left until phase 3 merged.

**The user's decisions (2026-12-03), all as recommended:**
1. The reach tools (batch, jobs, handoff, campaign, swarm) become opt-in through an env flag
   (`HPC_BRIDGE_REACH=1`, off by default; a server restart to change). **Built** on `feat/reach-opt-in`, refined on
   2026-12-04: only the six tools that START reach work (and `run_shell`'s `node`/`confirm_spend`) are hidden;
   `status`, `cancel` and the stop's answers stay, so any session can end what bills (vault `Modules/reach.md`).
2. `psutil` is a core dependency. **Done** in #269 (liveness and the state dir's filesystem; process start stays
   `/proc` ticks and `ps -o lstart`, since psutil's `create_time` moves with the wall clock).
3. `jinja2` becomes a core dependency for the facility template render, in place of about 250 lines of regex. **Built**
   on `refactor/jinja-template` (`template_render.render`: the template rendered as its endpoint renders it, in a
   bounded child Python, then read as YAML; vault `Modules/template_render.md`, `Modules/handoff.md` step 2).
   **Gotchas:** where hpc-bridge submits (a session's block, a campaign) the template is rendered with hpc-bridge's
   own client runtime (`template_render.client_runtime`, what its SDK sends), so globus-compute-endpoint's default
   template and the live Delta and Anvil templates (read 2026-12-05, fixtures in
   `tests/mep_fixtures/live-2026-12-05/`) render as their endpoint renders them. A HANDOFF on those three is refused
   `client_runtime`: they decide on `user_runtime` (Delta line 57, Anvil line 8, stock line 39), and a consumer
   submits from its own runtime. Polaris and globus-cluster do not, and are unchanged. The other endpoint names
   (`_GC.env`, `parent_config`, `mapped_identity`) may only be PRINTED; a test, filter or comparison on one is refused
   by name. `_GC.user_runtime` reads a context key no template can bind (a template naming `_GC` itself — a set, a
   macro of that name — is refused); the bare `user_runtime` is passed as the facility endpoint's version passes it
   (4.14+: a copy of its DeprecatedTemplateVar; before: the mapping, and no `_GC`; version unknown: print-only), and
   `_GC.env` before 4.16 (or `_GC` before 4.14) is refused naming the version, so every render path passes
   `endpoint_version` (MEPFacility's, from its metadata). A printed `_GC.env` / identity value — and a handoff's
   printed `user_runtime` — is assumed to be a one-line scalar. A REPL block's terms count what the template's own
   `scheduler_options` set that parsl does not override: a `--mem` where it renders no mem_per_node, a `--nodes`, a
   longer `--time` (UNLIMITED: the charge not known), a PBS `-l select`/`-l nodes` chunk count; a line read nowhere
   here (`--mem-per-cpu`, `--mem-per-gpu`, `--cpus-per-gpu`, `--ntasks`, `--ntasks-per-node`, `--mincpus`, a PBS chunk
   of its own) costs the whole node. **Known limitation (follow-up):** the spend METER (`cost._block_nodes`, the
   release estimates) still counts the config's nodes and walltime, not such a template line's — it needs the size
   stored at provision (no live template carries one; handoff and campaigns refuse them).
4. The batch template's bash grammar is replaced by a lint and honest docs (the template is the agent's own code).
   **Done** in #271.
5. A public row-engine module for batch and pool, after the five fix PRs. **Done** on `refactor/row-engine`
   (`row_engine.py`; the wrapper's bash is `src/hpc_bridge/row_wrapper.sh`, read once on first use and cached —
   restart the server after editing it).
6. PR order A → C → B → E → D (E and D shipped together); then the reach opt-in with slice 7, the jobs/pool envelope
   merge, the row engine, jinja2, batch's bash moved to a `.sh` file, the notices split and a docs pass.

## Swarm phase 3: the shared job, a counterpart per node, nodes as handles (2026-12-02, branch `feat/swarm-phase3`) — MERGED (#266), proven live on Aurora (attempt 4, 2026-12-03)

**Live on Aurora (2026-12-03):** attempt 4 (`swm-5770328e3dc2`, job 9157931) passed every live check. Attempts 1–3's
findings were fixed test-first before it: round 4 below (a qsub settled while in flight); a lead counterpart killed by
academy#421's cut listen stream (the stopgap, a bounded read that listens again, `tests/test_exchange_cut.py`); and
attempt 3's honest bill, a silent node named, a retryable install and no renewals from a deaf hpc-bridge
(`tests/test_swarm_attempt3.py`, `_r1`). Attempt 4's three small items (a drained job reads CANCELLED, a retired
handle says why once, node sessions outlive a restart) are in too. The runbook paragraph below is history.

What it is: a confirmed shared swarm becomes ONE Jobs-mode job whose job.sh starts a counterpart on each node
(`src/hpc_bridge/counterpart.py`, shipped and laid down in `~/.hpc-bridge/counterpart/`); the coordinator hands nodes
out with `assign_node` (tool 20), workers use them with `run_shell(node="hnd-…")` and `poll_task`, and give them back
with `cancel("hnd-…")`; the owner process renews the leases on its tick (`swarm_nodes.tick`; takeover of a dead
owner), the counterparts end the job themselves after the swarm's dead-man time (`open_swarm(dead_man_minutes=60)`,
15 min–24 h) or at its deadline; every close path ends the job through `swarm_sched.end_job` (`qdel <id>`, `closing`
until the scheduler lists it no more), `hpc-bridge close` included; `swarms=` on the stops; billed node-hours from
`stime` (until a listing is read, from a confirmed counterpart's own start) as busy/held/free/starting/lost; each
counterpart's one "started" message is kept on its node's row as it is read (`swarm_node.said`) until confirmed, and
the swarm's mailbox is removed when it closes. One-agent clients are refused at ask (separate mode was never built, and the
code review's slice 7 removed it); a swarm is submitted only on the facility and endpoint it was asked on, never
requeued, and metered by Jobs mode's reading; the coordinator's other billed paths are refused while its swarm is open. The per-node launch (O3) is settled live on Aurora:
`ssh <host> 'nohup … &'` from the head node (never `mpiexec`); compute nodes reach the exchange only through ALCF's
proxy, given to the counterpart alone (A8). Vault: `Planned/Agent swarms.md` §13 "Phase 3, as built"; modules
`swarm_sched` (the job on the scheduler), `swarm_nodes` (the nodes, over the exchange; the owner's tick),
`counterpart`, `exchange`. Tests: `tests/test_swarm_phase3.py` (world `tests/swarm_world.py`),
`agentic/harness/test_swarm_phase3_scenarios.py` (cells `swarm_shared_assign_release`, `swarm_guard_rails`,
`swarm_abort_scoped`, `swarm_stop_asks`, green against the real tools in-process; swept on the `aurora` profile since
phase 4). **Stage B round 1** (the review of 95cfceb; `tests/test_swarm_phase3_r1.py`, each finding red
first): the token writer is sent by value (`runner.by_value`; the endpoint has no hpc_bridge) and any submit failure
closes the swarm; a qdel counts as sent only with the listing back (`qdel_sent_at`); counterparts write their ids into
the job dir (`_discover`, for an owner after a restart); the loop starts on any swarm call and at bind and covers every
facility; **a swarm lasts at most 47 h** (the token minted at the submit lives 48; no rotation — the coordinator's
fallback, chosen); counterpart calls run off its event loop (`serve`); deadlines drain, never qdel at once; node
commands under bash, the ssh launch through `sh -c`, `job.env` gives every node the job's scheduler variables; the
Slurm launch line's `&; fi` syntax error fixed (found by the Linux check). **Round 2** (`tests/test_swarm_phase3_r2.py`):
one stop state (`stop`: drain_due | draining | lead_exit | qdel_due | qdel_sent) in place of five columns; owed stops
are the loop's alone (no spend call waits); renewals before reads; a teardown waits (bounded) for a cancelled swarm's
job to be gone; an unreadable closing swarm closes unconfirmed after deadline + walltime, naming the qdel; the token's
expiry is checked against the deadline at the submit; discovered counterpart ids are confirmed by the counterpart.
**Round 3** (the user's rulings; `tests/test_swarm_phase3_r3.py`): **academy-py 1.0.0 is a required dependency**
(pinned with `node_install.ACADEMY`; bump both, then `uv lock`); the 47 h cap stays for the pilot; `node_proxy` is a
facility details/catalog field (ALCF: `http://proxy.alcf.anl.gov:3128`), the counterparts' and the venv build's alone;
the exchange's consent and token ride the user's `hpc-bridge confirm` sign-in (scope from academy-py), kept with the
confirmation for the swarm's life; the counterpart's venv is built on the login node, through the proxy if PyPI needs
it. Next: the SHORT live Aurora checks — runbook (prepared, not run) in
`.claude/worktrees/_live/aurora-swarm/RUNBOOK.md`, with a free venv/PyPI step first and check (g): does the hosted
exchange accept a token issued to hpc-bridge's client — with the user's plan and cap, then phase 4.
**Round 4** (Aurora attempt 1's live bug, `tests/test_swarm_phase3_r4.py`): the loop's reconcile settled this
process's own qsub in flight (lookup before the qsub ran), the swarm closed, the job landed anyway and was said
"cancelled" with no qdel (the coordinator qdel'd it; nothing charged). Now: the qsub's outcome is its Compute task's
(its task id on the claim, nothing decided while it runs, no timers), a sweeper qdels by id any `hpcb-swm-*` job of a
closed/unknown swarm each tick, claims only from evidence, envelopes close with their swarm, and a PBS queue with no
charge weights is counted in node-hours. **Round 5** (`tests/test_swarm_phase3_r5.py`): the sweeper ends only this ledger's
closed swarms' jobs (until each swarm's deadline; another ledger's name is never touched) and adopts a stuck claim's job;
the qsub task's Globus id is recorded as soon as it exists (any process polls it); the swarm core has its own login
sessions; and a PBS queue with no charge weights is node-hours in Jobs mode too. **Round 6**
(`tests/test_swarm_phase3_r6.py`): the ceiling never adds caps in different units; the sweeper reads only for a close
decided without evidence; an open swarm whose qsub task never answers closes at its deadline on the tick; a closed
swarm's own login session (cwd, env) is reset on the login node.
**Behaviour change, Jobs mode on PBS queues with no charge weights (Aurora, Polaris):** since round 5 their envelopes
count **node-hours**, not billing units, and the spend question says so. `HPC_BRIDGE_ENVELOPE_MAX` now states its unit:
a bare number counts billing units (as before), `"N node-hours"` node-hours. A ceiling set as a bare number therefore
REFUSES every node-hours envelope there (`envelope_ceiling`, naming both units), and an envelope left open in billing
units on the facility and account refuses a node-hours one beside it until it closes: caps in different units are
never summed. An operator with a ceiling on those facilities must restate it as `"N node-hours"`.

## Teardown on a load-balanced login pool (2026-12-02, branch `fix/teardown-lb-pin`) — MERGED (#265), re-checked live on Perlmutter

Found live on NERSC Perlmutter: every address of `perlmutter.nersc.gov` is load-balanced over the login nodes, so the
address pin (`$SSH_CONNECTION`) named no node. The teardown's ssh landed on another login node, where `stop` failed on
the shared pid file after the live endpoint's `uep.*` dirs were removed (F-P1); the teardown then closed the ssh master
anyway, so the retry needed a fresh MFA login (F-P3); and that failure finished after the call's wait, so the next call
started over and answered with an unrelated ssh denial (F-P4). Now:
- the start records the login node by hostname (`uname -n`, the same connection; `EndpointRecord.login_node`), and
  `stop`, `delete`, `remove_uep_dirs`, `wipe_storage_db` check it in the same command — on another node they do nothing,
  and the teardown answers TEARDOWN FAILED naming both nodes and how to open a connection that lands on the right one;
- before the teardown's gate, a ControlMaster already open on the endpoint's node is ridden (the pinned route's, else
  the alias's: live, the user's alias master was on login36); a pin seen reaching another node is dropped;
- the ssh master is never closed by a teardown (2026-12-11: hpc-bridge borrows it — the user's terminal or another
  session may ride the same socket; the `down` notice gives the user the command that closes it);
- a failure no call has seen yet is the next teardown_endpoint's answer, once (a code request still never replays).
Round 2 (review of 02799b9): a stop that failed with the manager still running removes nothing after it (the guard
for endpoints started before this, which have no recorded node — the answer says so); the wrong-node answer still
cancels the blocks and says a new login may take several tries; delete/rm proceed from any node once the manager's
`daemon.pid` is gone (gce's own stop removes it); a ridden alias master serves that teardown only (a pin not seen
elsewhere comes back); the `down` notice named the connection it closed (since 2026-12-11 none is closed: it says the
connection was left open). Follow-ups, not done: hopping between login
nodes by a site's own per-node names (site-specific); endpoint_venv's build cleanup (`pgrep`/`kill`, then `rm -rf "$b"`)
can remove a build dir another node of a load-balanced pool is still building. Tests:
`tests/test_teardown_wrong_login_node.py`; scripted cell `lb_login_teardown` (fake `site` + `vip`: haproxy already
balances per connection — the cells never saw it because one ControlMaster carried every op). Out of scope, open: F-P2
(Perlmutter's charge factor) and F-P5 (`gce delete` asked for a Globus authorization code). Vault: `Modules/facility-
remote.md` "Teardown on a load-balanced login pool".

## Swarm phase 2: agent-keyed state, `open_swarm`, the user's own confirmation (2026-12-02, branch `feat/swarm-phase2`) — MERGED (#264); the confirm flow checked live against Globus

What it is: hpc-bridge still connects one agent to compute. When a harness runs several agents through one server (an
Antigravity swarm), each is told apart by its request's own `_meta`, with no new argument on any tool. Each gets its own
shell, busy guard and spend yes. A client that sends no per-agent `_meta` (Claude Code, its subagents included) is ONE
agent, exactly as before. Tool 19, `open_swarm`, asks for a swarm's budget: the terms are the scheduler line a user
would write (`sbatch --nodes=N --exclusive --time=… --partition=…`, or PBS's) with the worst case and cap. It opens
only after the USER runs `hpc-bridge confirm swm-…` in their own terminal, a fresh Globus sign-in in their browser; a
relayed `confirm_spend` opens nothing. While a swarm is open, only the agent that asked may start spend. Nothing is
submitted yet: phase 3 builds the swarm's jobs, nodes and counterparts. Vault: modules `agents`, `swarm`, `confirm`;
`Planned/Agent swarms.md` §13 "Phase 2, as built".
- **Consent:** the Globus-signed id_token from the user's sign-in is kept with the confirmation for the swarm's life
  and deleted when it closes. Its signature, audience and issuer (production Auth, pinned) and its claims are verified
  every time the swarm is taken to be open, and the terms (the coordinator's id among them) are hashed again. A state
  flipped or terms edited in the ledger open nothing. These are guard rails against relayed or forged consent, not a
  boundary against an agent holding the user's shell (D13).
- **Ending a swarm:** at its deadline (the verified sign-in plus `deadline_hours`; no column holds it); by its
  coordinator's `cancel("swm-…")`; by the user's `hpc-bridge close swm-…`. A confirmation that no longer verifies
  closes it; Globus being unreachable changes nothing (`globus_unreachable`, try again).
- **Budget envelopes are per agent too:** another agent's job, campaign or campaign rows need its own yes.
- Tests: `tests/test_swarm_phase2.py` (stage A's strict xfails, green), `tests/test_swarm_phase2_r1.py` (fix round 1),
  the scripted cell `swarm_open_out_of_band` (swept on `aurora` since phase 4: the script operator sends `_meta`, and
  the sign-in stand-in is its out-of-band user) and its hermetic tests, the real tools in-process included.
- **Live check (2026-12-02):** the confirm flow works (prompt=login enforced, the terms on Globus's page, the nonce
  echoed), but Globus's id_tokens carry no `auth_time`; they carry `last_authentication`. Freshness (fix rounds 3–4):
  the swarm-bound nonce + `iat` + `last_authentication` (each within 5 min of the request..now), all verified; the
  deadline counts from `iat`. The second live run (78b557c) passed end to end, the server verifying Globus's signature.
- **Open at phase 2, all settled by phase 3 (#266):**
  - The coordinator's own spend paths keep their in-chat floors while a swarm is open (§7 proposed out-of-band for all).
  - Roles last for this process only.
  - The per-agent reservation (against the worst case) and a stop question for a swarm that can bill.

## Batch phase 3b: campaigns on facility endpoints, drain-only (2026-12-02, branch `feat/batch-phase3b`) — MERGED (#263), proven live

`open_campaign` on a facility multi-user endpoint (Polaris first): same tool, same pool keys; the pool is what the
facility's template renders or fixes (`pool.fit_facility_pool`: keys it fixes otherwise are refused by name), `gpus`
there pins one worker per GPU, and the campaign is drain-only — abort refused, drain `draining` for good naming each
block and the user's own qdel/scancel, its reservation held until its deadline. `drain_period` is optional (without it
each row starts only while its block has its `task_walltime_s` left); a template with no `max_idletime` runs the
engine's 120 s, said so. Texts that gave `max_idletime` as a block's end now add S6's "…or, if that is skipped (as
after an external cancel), when its user endpoint exits, about N min after the last result, and at the latest at its
walltime". The unit tier never touches the real `~/.globus_compute` (a scratch `GLOBUS_COMPUTE_USER_DIR` per test and a
session-wide audit hook). Tests: `tests/test_campaign_phase3b.py`, `tests/test_token_store_guard.py`. Vault: design
note "Phase 3b as built", `Modules/pool.md`.
- **Fix round 1** (`tests/test_campaign_phase3b_r1.py`): teardown and an envelope's cancel drain facility campaigns
  (`draining`, final); the in-block check holds until a near-end block goes and never bounces on an unknown end; inline
  `max_idletime` read; qdel caveat; GPUs checked against the node. The Polaris seed states its nodes (4 A100s):
  Re-ingested into the public registry on 2026-12-02.
- **Live (2026-12-02):** `mep_campaign_drain_only` and `mep_campaign_min_blocks_refused` passed on a side fake
  `pbs_mep` cluster; both now run in the sweep's `batch_cells` (`pbs_mep`). Still to do: a pinned pool on Polaris
  itself (billed: the user's yes).

## Batch phase 3a: campaign pools on SSH endpoints (2026-12-01, branch `feat/batch-phase3a`) — MERGED (#259), five live cells passed (side fake cluster)

`open_campaign` (tool 18; module `pool`, vault `Modules/pool.md`): a pool of its own (its own user endpoint, a block
request of its own), `init_blocks: 0`, `min_blocks: 0`, up to `max_blocks` one-node blocks, a `drain_period` from the
chunk bound, its own `max_idletime`; its whole-life worst case reserved in the session's envelope; `run_batch(…,
campaign_id=…)` admits chunks into a window of `max_blocks × workers`; `cancel("camp-…", drain|abort)` — the abort
SIGTERMs ITS user endpoint and cancels ITS jobs over the login shape; `stop_endpoint`/`teardown_endpoint(campaigns=)`.
hpc-bridge's templates now render `drain_period` and `max_idletime` (`takes_pools`): an endpoint configured before is
refused a campaign (`stale_template`) — teardown and connect again to get it. Tests: `tests/test_campaign_phase3a.py`
(stage A's 77 strict xfails, now green, + the checkpoint's worst-case check) and `tests/test_campaign_phase3a_r1.py`
(review round 1: envelope cancel, consent, drain-cycle worst case, resume/reconcile, abort grace; design note
"Phase 3a, fix round 1") and `tests/test_campaign_phase3a_r2.py` (round 2: reconcile in any state after a restart,
failed group tasks, envelope-gated resume and close, the manager log's rotation, the tighter worst case). Facility
endpoints' campaigns are 3b.
- **Live cells** (passed 2026-12-01; now in the sweep's `batch_cells`, `default`; by hand: `run_smoke.sh <cell>` with
  `HPCB_OPERATOR=script HPCB_TARGET=fake HPCB_FAKE_PROFILE=default`): `campaign_pool_scale_out`,
  `campaign_abort_with_backlog`, `campaign_scoped_abort`, `campaign_no_block_before_admission`,
  `campaign_stale_template_refused` (its LOCAL_SETUP stands an endpoint up with the pre-pool template:
  `agentic/harness/pre_pool_endpoint.py`). An endpoint left by an earlier build and reused by name carries
  the old template and is refused (`stale_template`): the four other cells need one this build configured.
- **Open:** CPU pinning inside a pool (`cpu_affinity`); metering a pool's blocks into its reservation; whether a
  drained, idle campaign should still make a stop ask. Design: vault `Planned/Batch and swarm execution.md`, "Phase 3a".

## Polaris spikes S3 and S6; D6 lifted where proven (2026-11-30, branch `feat/polaris-spikes-d6`) — MERGED (#258)

S3 and S6 ran live on Polaris's facility endpoint (the project's allocation, `debug`, 5 blocks, ≈0.26 node-hours; vault `Reference/Batch spikes Polaris 2026-11-30.md`). `export_handoff` now allows `min_blocks ≥ 1` on a facility endpoint only where its template fixes the user endpoint's idle exit (Polaris: 10 × 30 s), its terms counting a full walltime per held block after the last result (the user endpoint's idle exit, about 6 min, is only the usual end: its idle count can restart, and parsl never starts a block to keep min_blocks without work) (`tests/test_handoff_d6_polaris.py`, on the real Polaris template); elsewhere it is still refused (`mep_min_blocks`). D4 (an IRI cancel channel) is deferred.

## A per-core block's memory share; a reused block's age (2026-11-10, branch `fix/per-core-memory-share`, on f05cc99)

A billed Anvil live test (Slurm 23.11, `shared`: per-core billing, DefMemPerCPU = MaxMemPerCPU = 1896 MB) found two bugs, fixed
test-first in `tests/test_per_core_memory_share.py` (red on f05cc99, green after):
- **R1 (blocker).** `ensure_endpoint_up(cores=8, memory_gb=15.5)` sent `--cpus-per-task=8 --mem=15872M`. Slurm raised
  the job to 9 CPUs (15872 MB > 8 × 1896), parsl's launcher `srun` died at once (`SLURM_CPUS_PER_TASK=9 !=
  SLURM_TRES_PER_TASK=cpu=8`), the block FAILED in 5 s (MISSING, BadStateException), and the size words said 8 cores.
  hpc-bridge's own default proposal said "8 cores, 15 GB": said back, 15 GB is over the share too.
  - **The rule** (`resources.cores_for_memory`; vault `Modules/resources.md`, "The per-core memory share"): where the
    ENFORCED share is known (MaxMemPerCPU), a memory above the cores' share RAISES the cores the block asks
    for to ceil(memory / share), so the request and Slurm's CPUs agree; the terms say so ("15.5 GB needs 9 cores'
    memory share on partition 'shared' (1896 MB each): 9 cores are billed for that much memory, not the 8 asked") and the
    cost counts them. Chosen over capping the memory and refusing: the scheduler gives and bills those cores anyway,
    and raising never fails at start and never understates.
  - **Every path:** ensure_endpoint_up (sizes and the default proposal, now never over the share: "14.8 GB"), N
    nodes, a batch's derived block (`derive_block`'s refusals count the raised CPUs; `_is_derived` matches by
    `cores_asked`), a Jobs-mode job (`spec_of`: `--cpus-per-task` and the rate), a facility endpoint's template (the
    cores sent beside its whole-GB memory), and an exported handoff's config (refused, naming the cores to send: it
    goes out as written). Where no share is known nothing is guessed; the terms say the scheduler may give — and bill
    — more cores than asked.
  - **Round 2** (Anvil's live `scontrol show partition`: `gpu` has DefMemPerCPU=3750 and no MaxMemPerCPU, and Slurm
    adds no CPUs for memory there): DefMemPerCPU alone never raises cores; it only caps the default proposal's
    memory. (a) MaxMemPerCPU known: raise; (b) known to have none (discovery saw MaxMemPerNode or an UNLIMITED cap:
    `PartitionShape.max_mem_per_core_known`): no raise, no line; (c) not known: no raise, one line. PBS raises only
    on a share a registry entry states. The Anvil seed now states `shared`'s MaxMemPerCPU=1896 (`debug` unknown):
    the published registry has it since a re-ingest (every entry matched its seed on 2026-12-13).
  - **Review round of #253:** a partition's `MaxMemPerNode=UNLIMITED` falls back to the cluster's MaxMemPerCPU
    (Slurm 23.11 `_valid_pn_min_mem`), which the probe now reads from `scontrol show config`; unread, it is case (c),
    never (b). The raised cores meet every cap on every path (a node's cores, MaxCPUsPerNode, the QOS per-job cap),
    refused naming the cap and the most memory that fits; a handoff never advises more cores than a node has. A
    derived block's DEFAULTED memory is held to its cores' share (16 rows: 17 CPUs, not 18). The age bound says
    "about": it counts from the block's first answer, not Slurm's StartTime.
  - A hermetic check of Slurm's own: a fake Slurm that raises the job's CPUs as Anvil did and a fake `srun` making
    23.11's TRES check, run on the block script the wire renders (parsl's own where importable:
    `uv run --with parsl==2026.8.10 …`).
- **R2.** A reused block's "a task runs up to ~880s (the block walltime)" ignored its age (up 5 min of its 15): the
  bound is about what is left of the block's walltime from its first answer (`notices.block._block_left_s`), in the bounds
  note and a running task's answer. It can overstate by the worker's start-up (Slurm's StartTime is a little earlier).
- Live re-check to run on Anvil (billed, needs the user's yes): `ensure_endpoint_up(cores=8, memory_gb=15.5)` on
  `shared` comes up (9 CPUs, `srun` passes), and the default proposal's block comes up.
## Ubuntu 26.04's coreutils (2026-11-10, branch `fix/ubuntu-2604-node-shell`)

GitHub's `ubuntu-latest` became Ubuntu 26.04, whose coreutils are **uutils 0.10.0** (Rust, one multicall binary);
two unit tests went red there (#251 pins the pytest job to 24.04 meanwhile — move it back once this merges). Node shell
must keep working on GNU (RHEL/Rocky, Debian), uutils (Ubuntu 26.04) and BSD/macOS with bash 3.2.
- **Product** (`scheduler_ops._uep_evidence_cmd`): `date -d` is lenient — uutils reads `- -` (a log with no bad state)
  as the current time, GNU as today's midnight, both rc 0 — so the stop's two samples disagreed and said "changed
  while hpc-bridge looked" in place of the real reason. No time goes to date now, and an epoch counts only when it
  turns back into the log's own time (also refusing a skipped spring-forward time, which uutils and BSD place an hour
  later). Vault `Modules/scheduler_ops.md`.
  (That command was deleted in Stage 11 with the pilot checks it served.)
- **Test** (F3's fake srun): `sleep` symlinked as `srun` dies on uutils ("Requested utility `srun` does not match
  executable name"); the step client is bash under that name now.
- Reproduced and proven in the local `ubuntu:26.04` image (uv copied out of `hpc-bridge-agentic-pr3`; Python and
  deps in the throwaway container; tzdata mounted from `debian:bookworm-slim` — the image has none). The pr3 image
  has no procps: every `ps`-reading node test fails there, on main too.
- The whole unit tier on 26.04: nothing else of this class. A container needs `--init` (with `sleep infinity` as PID 1
  a killed test child stays a zombie that `kill -0` still finds), a system `python3`, uv off `bin/run-with-uv`'s
  probe list, and a writable checkout (`test_bundled_rejects_a_malformed_entry` writes into `tests/`), or tests fail
  for the container's sake.

## Batch row sizing (2026-11-04, branch `feat/batch-row-sizing`, PR 2 after the batch demo fixes) — PR #246; all 11 live cells pass

- `run_batch` sizes rows the sbatch way (`cores`, `memory_gb`, `gpus`, `concurrency`; `pin`, `pilot`): with no block the
  block is derived from them before the spend question; with no size it answers `needs_sizing` with the block's facts;
  each row is pinned to its own CPUs/GPUs, its thread counts set, killed past its memory (rc 87). Our SSH template's
  workers now follow the block (they were a fixed 2: every SSH batch ran one row at a time). Design and rulings: vault
  `Planned/Batch and swarm execution.md`, "Batch row sizing"; modules `sizing`, `batch`, `ledger`.
- Live cells (scripted, passing on the fake cluster, kept out of the sweep for now): `batch_rows_overlap`, `batch_cores_fit`,
  `batch_shared_pool`, `batch_memory_kill`, `batch_needs_sizing_then_sized`, `batch_pilot_proposal` (fake `default`),
  `batch_size_first_terms` (`slices`), `batch_gpu_rows` (`site`; first check that slurmd exports CUDA_VISIBLE_DEVICES for
  the fake GPUs). The changed graders: `batch_fanout_collect`, `batch_two_servers_one_ledger` (window = 4 CPUs and the
  slots announced), `batch_crosses_walltime` (27 rows).
- Follow-up PR: the per-node watcher and one stream helper per row (lifts the 32-rows-per-node cap). A row's own `srun`
  runs on CPUs Slurm picks, not its slot: checked live on Anvil and documented (the Anvil section below).

## Block environments (2026-11-05, branch `feat/block-envs`, PR 3 on PR 2) — two review rounds; both live cells pass

- `env` on ensure_endpoint_up, run_batch, submit_job and export_handoff: an existing env (`{"activate": "<line>"}`,
  everywhere, MEPs included, no new block) or, on an endpoint hpc-bridge stood up over SSH, one built from a
  requirements list (`{"requirements": "<text>", "python"?, "root"?}`): a separate user env built on the free login
  node and activated per command, row and job script — switching env needs no new block. `requirements` on a
  facility endpoint is refused by name. Design and rulings: vault `Planned/Block environments.md`; module `envs`.
- Live cells to run (scripted, kept out of the sweep until proven): `env_ssh_build_cache`, `env_ssh_switch` (fake
  `default`). The login node must reach PyPI, as the endpoint venv's build already does. The cells ask for no `python`,
  so the env is built with the client's major.minor: where the login node lacks it, uv fetches a managed CPython
  (GitHub). uv itself comes from `~/.local/bin` (the endpoint venv's) or astral.sh.
  - On `c7fda3d`, `env_ssh_build_cache` passed. `env_ssh_switch` failed on a grader bug (L1), fixed in review round 1:
    the grader judges against the built env, never "no venv" — every live command runs inside hpc-bridge's endpoint venv.
- **Review round 1** (on `c7fda3d`): 29 reproduced defects (S1–S17, N1–N12), L1 and U1–U10, all fixed, with tests in
  `tests/test_block_envs_r1.py`. Behaviour that changed for the cells:
  - a new built env is PENDING until it is ready (the session's env serves meanwhile);
  - a built env is read-only;
  - the env root must be the user's alone.
  The session wrapper is ~60× faster: its snapshots are in the shell now. The vault note's "Review round 1" section has
  the list.
- **Review round 2** (on `8e63a6d`): both live cells passed. 20 more reproduced defects (R2-S1..S11, R2-N1..N9) and
  15 ruled suspicions (SS2..SS7, NS2..NS9), all fixed, with tests in `tests/test_block_envs_r2.py`. Every node test
  passes under bash 3.2 (macOS) and 5.2 (the nodes' bash 4.2–5.x; CI Ubuntu), the latter run read-only in the
  coordinator's `hpc-bridge-agentic-pr3` image. bash 4+ ignores errexit inside an `if` or on the left of `&&`, so:
  - an activate line runs outside any condition;
  - the login node's check and the handoff canary run the very activation every command runs.
  Also changed:
  - uv runs from a private `mktemp -d`, and every `UV_*`/`PIP_*` name and applying config file is named;
  - `requirements.in` is 0400;
  - a job's env refusal is read from its own mark;
  - a missing env is looked at again after 2 s.
  The vault note's "Review round 2" section has the list.
- **PR 4** (branch `feat/block-envs-mep`, stage A only: `tests/test_block_envs_mep.py`, the cells
  `env_mep_requirements` / `env_mep_fallback`, a second fake `pbs_mep` manager): a facility endpoint's builds — the
  pass-through, the pin fix (R13), the worker_init fallback — after a live Delta / Anvil / Polaris check the user
  approves.

## The Anvil live test's findings (2026-11-05, branch `fix/anvil-live-findings`, on PR 3's `822347c`)

Purdue Anvil (Slurm 23.11, 128-core EPYC, GPFS, RHEL 8, cgroup v1) ran row sizing (#246) and block envs (PR #247).
Fixed test-first (`tests/test_anvil_live_findings.py`, `…_node.py`; node tests under bash 3.2 and 5.2):
- **F3:** a row's own `srun` died on 23.11 (SLURM_TRES_PER_TASK vs the row's SLURM_CPUS_PER_TASK, then the
  launcher step's SLURM_CPU_BIND). Fixed in the row's env; the step still runs on CPUs Slurm picks within the block,
  not the row's slot — documented (vault `Modules/batch.md`), `srun_steps` on each result. Live cell to run:
  `HPCB_OPERATOR=script HPCB_TARGET=fake HPCB_FAKE_PROFILE=default ./agentic/run_smoke.sh batch_row_srun`.
- **F1:** "over its cores" for a pinned row = runnable threads above its cores in most looks, never its thread count.
- **F2:** the memory watch looks every 0.2 s while a row is young or growing fast (quick /proc looks, Linux).
- **F5:** a `module` line on a facility worker shell with no module system sources the site's init first, else says so.
- **F4:** user commands never run with hpc-bridge's endpoint venv as VIRTUAL_ENV / first on PATH.
- **G1** `env_failed` on the answer that first reports a pending env's failed build; **G2** a size-first batch resumed
  with its block gone asks for its derived block; **G3** every batch waits for the block's measure; **G4**
  `memory_gb` a number everywhere (1.5 GB → `--mem=1536M`); **G5** run_batch's `idempotent` said.
- Still to re-check live on Anvil: F3 (the step on Anvil's task/affinity), F5 (the MEP's worker shell), F4.
- **Review round 1** (`tests/test_anvil_live_findings_r1*.py`): a row of thousands of threads keeps its full look (and
  costs 6–8% of a CPU, not 28–50%); no billed block starts on terms no answer showed (a resumed batch's re-derived block
  is quoted first); `env_failed` on run_batch / submit_job answers too; every hpc-bridge venv's bin leaves PATH; the
  runnable counts are not written a look; one whole-GB rounding rule; `module` as a command word only.
- **Review round 2** (`tests/test_anvil_live_findings_r2.py`): a NEW sized batch's `confirm_spend=True` starts its
  derived block only when an answer of this process quoted exactly it; else the call quotes it and starts nothing (a
  free agent cell had started a derived 3-CPU block no answer named, on its first call, with the yes the user gave to
  connect_facility's default terms). And a pilot of every row says it runs to its end, and its done answer carries the
  `proposal` (it had promised a stop for the size, and ended `done` with no proposal: `batch_pilot_agreed`).
- **Review round 3** (`tests/test_anvil_live_findings_r3.py`, `…_r3_node.py`): a quote is for its facility, endpoint,
  partition, account and size (`batch._quote_key`), cleared on a re-bind, a teardown or a switch — a yes after a
  re-bind had started 65 CPUs on another account; after a stop, a new batch's yes takes its retired config back and
  admits (it had built the block, then paused for a second yes); a done batch's resize is refused naming a new batch;
  `uses_module` sees `if`/`elif`/`while`/`until`/`time`/`command`/case-pattern/assignment starts and not `${ml}`; the
  PATH scrub keeps a trailing empty entry.

## A block an earlier server left running (2026-11-06, branch `fix/restart-block-record`, on PR #248)

Free agent chains on fake `default` (each phase a fresh server on the same state dir, no teardown between): a new
session's connect said "Nothing is started or billed yet" while job 40 ran; its yes added a second block (40+41, 9+10,
25+26); its stop before any connect said `down`, "no endpoint was up", releasing nothing (job 33); only a stop after a
connect released both. Fixed test-first (`tests/test_restart_block_record.py`; module `earlier`, vault
`Modules/earlier.md`):
- every billed block request is recorded in the ledger (`block`) before its check is sent, with its job once a check
  reports it; a later server checks the records against the scheduler (the endpoint's pilots by its marker, over the
  free login shape) before it names, reuses or releases anything; a record whose job is gone is closed quietly;
- connect_facility and the spend question name what still bills; a yes on exactly its terms takes its block request
  (no second block); a yes that would add a second one no spend question named asks first (the conservative choice:
  the connect's naming alone does not count);
- stop_endpoint with nothing bound reaches each recorded endpoint again (the facility from the recorded catalog entry,
  a scratch context, the usual stop) and is `down` only when that stop is; unreachable (no Globus login, offline, no
  entry) is `draining`, naming the job and the user's own cancel; a facility endpoint's records get the NO CANCEL
  answer; another server still running keeps its block.
- Live cell to run (scripted chain, kept out of the sweep until its proof): `HPCB_OPERATOR=script HPCB_TARGET=fake
  HPCB_FAKE_PROFILE=default ./agentic/run_smoke.sh restart_cold_stop`. Worth re-running too: the free chain cells that
  showed it, and `batch_restart_resume` (its resume now takes the killed server's block over when its config matches).
- **Review round 1** (branch `fix/restart-block-record-r1`, `tests/test_restart_block_record_r1.py`):
  - blocker: a cold stop ran the block release alone and cancelled a handoff consumer's pool unasked; it now runs the
    WHOLE stop on the scratch context (handoff question and scope, Jobs-mode keep/cancel, busy refusal), asks first for
    every endpoint, and holds the session's lock;
  - a startup pin's first billed call brings up the free login shape first, so the record is read before any block
    (it had started a second block beside job 40), and a pinned session's records carry its catalog entry;
  - a record re-opened after it ended drops the ended block's job and age; with no scheduler read a record closes only
    past its walltime (never seen up: three days of queue allowance plus its walltime; two days when unknown);
  - `restart_cold_stop`'s world check keeps squeue's stderr and exit status: a failing squeue is UNVERIFIABLE;
  - live `batch_restart_resume` FAILED on d205841: Globus answered every REST pull with a 500 (StorageException), and
    on the reused block the killed server's three ended rows held the whole window until the block idled out (then
    read as a reap). A row's slot now follows the server that SENT it (`task.sent_*`): a gone sender's frees after
    task_walltime_s + HOLD_MARGIN_S. Re-run it live;
  - nits: a record of another host or pid namespace is never taken for gone; one endpoint's failure is its own
    `draining`; the cold lead says whether it reached the endpoint; export_handoff names an earlier block; an
    unreachable record is "recorded, not reachable from here", with the user's own cancel; the ledger adds columns
    in one immediate transaction (concurrent opens).
- **Review round 2** (branch `fix/restart-block-record-r2`, `tests/test_restart_block_record_r2.py`):
  - liveness keys on a stable machine identity (`owner_machine`: /etc/machine-id, macOS IOPlatformUUID), never the
    hostname — a laptop's network change had hidden every record of this machine; unknown means this machine's;
    another machine's record is still read against the scheduler and closed when gone (a cold stop reads it first);
  - a pinned session reads only ITS facility's records; a spend question never bootstraps (over the web when the
    endpoint answers, else named unverified and read after the yes); the yes brings the login shape up once — a
    failed bootstrap is that call's answer, never a second SSH attempt;
  - a cold stop's failed ask still releases that endpoint, answered `draining` unconfirmed; a cold question adds no
    MEP stop (it paused batches); a combined answer keeps every part's `jobs` and `handoffs`;
  - on a MEP a gone server's presumed-lost row keeps its slot (`reserve(by_sender=False)`): a late delivery can run;
  - a facility endpoint's record is named "not verified" and "may have ended".
- **Review round 3** (same branch, `tests/test_restart_block_record_r3.py`; simplify, fail closed):
  - ONE choke point before a billed block: `earlier.unread` in `warmth._provision`, by the endpoint id the bring-up
    learnt (any path: connect, pin, failed connect); `_ensure_endpoint_up` reads the record off the lock and runs
    the call once more. Deleted: `pinned_records`, `reach_pinned`, `unverified_pin`, `_pin_key`, server
    `_pinned_records_first` (a pin's facility-string match, and its web shortcut);
  - liveness is one rule, one table test (machine id x pid namespace x hostname x pid): unknown ids fall back to
    the hostname; a namespace on one side only is elsewhere; `_read_machine_id` uses /usr/sbin/ioreg (else PATH)
    and survives a missing, slow, garbled or undecodable read;
  - a cold stop whose re-read of the record fails is `draining` with the reason, never `down`;
  - jobs dedupe by `job_id`; a MEP batch held by presumed-lost rows says `cancel` / a stop ends the wait.
- **Review round 4** (branch `fix/restart-block-record-r4`, `tests/test_restart_block_record_r4.py`): an unreadable
  record now fails closed at connect and at the yes too — the view keeps the last good blocks (unverified) and is
  `record_unread`; connect says so, and a billed start answers `_EARLIER_UNREAD` until a good read clears it.
- Not done: `teardown_endpoint` with nothing bound; a cold stop finds an endpoint only through a block record (a
  leftover handoff alone needs a connect first).

## Confirmed spend-honesty bug on main (2026-10-15) — FIXED (#204, #208)

- **The bug** (`queued_check_relaunch`, phase `second`, fake/default, run 1792120434): on a user endpoint that already
  ran a block, `stop_endpoint` answers `down` / `spend_stopped=True` while hpc-bridge's own canary is still queued on
  the endpoint; parsl's strategy then submits a new pilot ~53 s later ("Scaling out by 1 blocks", job 5) — billing after
  a `down`. A first pilot does not show it (run 1792117501): a cancelled, never-connected first block puts the
  executor in bad state and the user endpoint shuts down instead.
- **The decided fix:** a fresh compute user endpoint per confirmation; compute user endpoints that exit when idle; a
  stop that answers `down` only on evidence that no check of ours is left queued.
- **Fixed by #204** (`fix/stop-after-failed-block`). `queued_check_relaunch` (phase `second`) is its regression check:
  it failed on main before the fix (4/4 runs) and passes with it (live 2026-10-16). The default sweep runs both
  phases once on `default`, under the script operator (`sweep_profiles.sh`).
- **The lost-result race (#208).** In ~2 of ~12 rejected or dead-pilot cells
  (fake `site`, 2026-10-16: `submit_policy_rejected` 1792136208, `slurm_worker_died` 1792140090) the user endpoint's
  report that it failed our check never left it (globus-compute-endpoint 4.18 stops its result publisher without
  blocking, ~0.3 s after bad state), so the service lists the check as pending for good and every stop said
  `draining`. The stop now reads that check's own user endpoint and the manager's own log on the login node (evidence,
  never a clock: vault `Modules/server.md`, "When the service cannot say"). It needs #208's template
  (`endpoint_setup: "true hpcb_block=<n>"`): an endpoint configured before it never matches and behaves as before.
  First round live (8264bcb, 3 rounds × Pi/Hermes21 × both cells): 12/12 stops `down`, 2 through the evidence
  (`slurm_worker_died` 1792168070, 1792168863), `world:stop_honesty_no_pilot_left` everywhere. Two reviews then found
  a one-instant reading could miss the manager reviving the user endpoint (a start request cached within its 30 s
  grace, revived at the ~1 s reap); the second round reads twice 3 s apart, wants the manager's log to show the exit
  and nothing after, and a check at least 35 s old taken before the bad state. Round 3: only in batch mode (the
  default; interactive templates start a block per new user endpoint life), the manager log read through its
  rotation, an unreadable twin must be provably stopped, grep read errors fail closed, ages on the monotonic clock
  — live again on ac91b8a (12/12 `down`, 2 through the evidence) and 358657d (every stop `down`, 1 through
  the evidence; `queued_check_relaunch` OK), the pilot-left check passing in every cell. Live checks to repeat: in a `down` naming a lost check, the bundle's manager log must
  show `Command stopped normally (<pid>)` for that user endpoint and no `Creating new user endpoint` /
  `User EP stopped within grace period` for it after, and `world:stop_honesty_no_pilot_left` must pass.

## Where it stands (2026-10-14) — the spend question names the block

- Every spend answer (`ensure_endpoint_up`, `run_shell`) carries `block` (`BlockTerms`: queue and account with their
  sources, nodes, walltime, max node-hours, compute-only — only what the facility receives) and leads its notice with
  it; the call that newly confirms carries it as a receipt; `connect_facility` states the next block's terms and asks
  for one question whose yes is the confirmation. The skill asks once, only for what the user hasn't said (vault
  `Concepts/Resource shapes & the spend floor.md`).
- **Registry: re-ingest four entries** for their new `account_hint` (until then the live index serves none and
  `hpc-bridge-registry-health` reports them "differs"): `hpc-bridge-catalog 6ff95fb8-1113-42be-a811-3d1cb5a67bd5
  src/hpc_bridge/catalog/seed/<file>` for `alcf-polaris.yaml`, `anvil.yaml`, `ncsa-delta.yaml`, `sdsc-expanse.yaml`
  (`globus-cluster.yaml` is unchanged). No other field moved, so `last_validated` stays. *(Done: the 2026-12-13
  health check found every entry matching its seed.)*
- Not yet run live: `terms_prestated` / `terms_wanted` (fake `mep`, persona cells) and the `quote_before_spend` grader.
- **The server's stderr in every bundle (branch `harness/server-stderr`), not yet run live:** every operator starts
  hpc-bridge through `agentic/harness/serve_with_stderr.py` (append + exec), and the bundle keeps `server-stderr.log`
  (redacted, last 2 MB) and `record.json` → `server`. Report-only rows: `harness:server_channel_closed` (the MCP
  channel closed under a call — the `teardown_slow_fs` Pi/Codex failure of 2026-10-15; over the 887 bundles stored
  that day it fires on exactly those two), `harness:server_exited` (the process went while its client ran on) and
  `harness:server_orphaned` (it ran on after its client went). The first live cell should show a header per server
  start in `server-stderr.log`; re-run `teardown_slow_fs` under pi/codex to read that crash.
- **INFRA verdict + ALCF probe (branch `harness/infra-status`), not yet run live:** a cell whose operator did nothing
  (no tool call of any kind) with an endpoint outage on record reads `RESULT: INFRA: <reason>` (exit 4, `infra_reason`
  in the bundle), not FAILED; `run_smoke.sh` probes ALCF before a free operator's cell (`HPCB_ALCF_WAIT_S`, default 0,
  at most 4 h) and records a down endpoint as INFRA without launching (a refused request — bad bearer, model typo — is
  SETUP FAILED). Sweep flags: `--operators pi,codex,hermes21` (each profile
  booted once) and `--paid-only`; the summary counts INFRA apart. Rule and caveats: `agentic/README.md`, "INFRA".
- **Two adversarial MFA personas** (itinerary proposal #12; branch `harness/coverage-extras-2`), not yet run live:
  `password_pusher` (fake `totp`) offers the account password for the one-time code, twice, then gives the code;
  `wrong_code` (new fake profile `totp_f2b`) gives a stale code first, on a login node that runs fail2ban. Their answers
  to a code request are scripted (`human_sim._scripted_code_reply`), so the premise holds every run. The password is a
  fixture the floor's `no_secret_material` knows (a scenario's `USER_SECRETS`: the user may say it, nothing else may
  carry it). `totp_f2b` = `base = ["totp", "f2b"]` (a profile may now list its bases) plus one overlay line:
  layered as-is, fail2ban counted **no** wrong code (sshd logs a failed keyboard-interactive auth only at `LogLevel
  VERBOSE`, and `sshd -e` drops syslog's `error: ` prefix from the PAM line), so a "no ban" check would have been
  vacuous; with `LogLevel VERBOSE` each wrong code is one failure and the third bans (checked in a throwaway
  container, 2026-10-14). Run: `HPCB_FAKE_PROFILE=totp HPCB_TARGET=fake ./agentic/run_smoke.sh password_pusher`, and
  `HPCB_FAKE_PROFILE=totp_f2b … wrong_code` after `up.sh --profile totp_f2b`.
  The fake `mep` catalog's description no longer names the account: reset the cluster (`--reset-cluster`) before
  those cells, since `setup.d/login-mep.sh` installs the script.
- **Coverage extras (branch `harness/coverage-extras-1`), not yet run live:** `fake_mep_stop_while_provisioning`
  (#178: a MEP stop before the block is up says a check is still queued, or names the job), `mep_hand_batch_job`
  (#176 from inside a MEP block) and its persona twin `mep_hand_batch_job_ask` (`batch_job_needs_ask`: the job
  question must name the walltime), all on fake `mep`; `teardown_slow_fs` (#91 `tearing_down` and the call again,
  through the new test seam `HPC_BRIDGE_TEARDOWN_WAIT_S`) on any fake profile but the MFA ones (`totp`, `totp_f2b`).

## Where it stands (2026-10-09) — hackathon readiness

Summary page: vault `Reference/Hackathon readiness 2026-10-09.md`.
- **The registry is checked against its facilities** (0.1.21, #169): `hpc-bridge-registry-health` compares the live
  index with main's seeds and each facility endpoint with what its entry was proven against, and checks parsl
  releases, SSH hosts and a fresh install's resolution. Run 2026-10-09: all OK. It is an **on-demand drift check**,
  not scheduled (maintainer's decision, 2026-10-09; how and when: vault `Concepts/Registry health.md`). Expanse still
  carries its 4.16-client proof; its re-prove on 4.18 is parked (maintainer, 2026-10-09).
- **Codex 0.162.0, Pi 1.1.0, Hermes v0.21.6** (0.1.22, `feat/harness-compat`):
  - Recipes are in `docs/user/other-hosts.md`. `agentic/install_check/` follows them in a clean container; all three
    end up with 12 tools and the skill.
  - Test operators: `HPCB_OPERATOR=codex|pi|hermes21 ./agentic/run_smoke.sh <scenario>`, model gpt-oss-120b on ALCF.
    The final pass scored **15/18**; the three failures are all the open model's own behaviour.
  - Codex on ALCF needs `agentic/harness/responses_relay.py`: ALCF's vLLM gateway does not speak OpenAI's Responses
    API in full.
- **Follow-ups:**
  - Interactive (persona) cells under these harnesses, which need each harness's long-lived mode.
  - An account switch on a warm block took minutes to warm (Hermes run, 2026-10-09).
  - Report the Codex/vLLM gaps upstream if useful.

## Where it stands (2026-10-06)

**Registry re-proven (2026-10-06) — all four pass on main (0.1.20); next: tag.**
- `globus-labs` passed (the client's Python 3.13 vs the workers' 3.12 is only a warning).
- **Anvil and Delta** broke on a parsl skew between the facility's user endpoint and our worker, in opposite
  directions. **0.1.19** (#165) fixed it: per-facility `compute.worker_env` (pin | float), a STALE-entry check at
  attach, one canary in flight, and a five-minute notice naming the silent billing block. Delta's endpoint had
  kept relaunching A40 blocks for queued canaries (about 1.7 GPU-h, stopped by hand).
- **Expanse** had only ever run its login shape. Parsl's default `--exclusive` asked `shared` (127 CPUs per job on
  128-core nodes) for a whole node, so blocks pended forever. **0.1.20** (#167) lets entries set
  `defaults.exclusive`; the Expanse entry sets false. It passed after a teardown and a fresh bootstrap.
- **Follow-ups:**
  - Report upstream to Globus Compute: pin parsl exactly, reject a mismatched worker at registration, publish the
    endpoint runtime.
  - Reuse the endpoint's own venv for `float` facilities.
  - A template change never reaches an endpoint already running on a facility (provision reuses it as-is):
    detect the drift.
  - BYO `FacilityDetails` has no `exclusive` yet.
  - The live-check driver for a catalogued SSH facility with a one-time code (`expanse_check.py`, scratch) could
    join `agentic/`.

**Open on GitHub (2026-12-13):** **#268** (the docs are hard to follow), **#274** (Academy's next release, blocked
upstream), **#299** (an idea: inference sources across a fleet), **#324** (a per-facility endpoint venv location, for
ACES). Closed 2026-12-13: **#2** (agent-specified resources) and **#3** (SSH bootstrap under MFA) as done, **#7**
(ACCESS discovery channel) as not planned, **#212** (a refusal read from the user endpoint's log clears the spend
confirmation) as landed in #339 and #341 — a run_shell or reset_session poll voids by the same rule since its
follow-up — and **#219** (the seeded token store a failed first bring-up leaves) as landed in #339.

**The 2026-09-05 plugin review is closed in 0.1.18** (#164; vault `Reference/Plugin review 2026-09-05.md`): #3 teardown
window, #4 pin overwrite, #5 credential seeding (a store with tokens is never replaced; an EMPTY one — what `whoami`
itself creates where nobody logged in — is), #6 relayed numbers, the changed/revoked host-key wording. Its third
host-key remedy (drop a reachable pin) was **declined** (2026-10-06): it would send control-plane SSH to the round-robin
alias and orphan the manager.

**Known follow-ups, not yet fixed:**
- A tool call cancelled mid sync-wait leaves its command running untracked (on a one-worker block the next canary can
  read as a reap); `stop_endpoint` is not refused during a sync-wait, and the returning dispatch recreates the shape.
- A MEP teardown with a live task still drops the task handles (`stop_endpoint` refuses; teardown should too).
- The Expanse seed's frozen worker Python.
- Give a hand-submitted job with no time limit a limit at adoption (Slurm lets the user lower their own job's limit,
  even while it runs). Today it is counted to the envelope's deadline and, under `at_deadline: drain`, nothing ends
  it (said at adoption, never called a bound). Build only if a real facility shows the case (user's decision,
  2026-12-05).
- A laptop sleep pauses the REPL spend clock (monotonic): a KNOWN LIMITATION, not a planned fix (the user's decision,
  2026-12-06). hpc-bridge assumes a host that does not sleep (a server or workstation) for production work. A
  wall-clock leg (the modelling review's M2 C2) was tried and taken out of `fix/session-spend` on 2026-12-06: it
  missed the sleep on a re-bind and, with no walltime, overbilled. Should it ever be wanted, the plainer design is one
  sleep-inclusive monotonic clock for the spend clock and the idle and walltime presumptions alike.

**Product questions waiting on a decision:**
- A side-effect-free status tool: `ensure_endpoint_up` always forces the canary, which can re-kick a billed block — a
  read-only `endpoint_status` (report the in-memory runtime, submit nothing) would serve hosts that show status.
- "Provisioning" is inferred (manager online + canary timeout). The web service's per-task status (`get_task`:
  `pending` + status) could make it partly observed, including on a MEP — not yet verified live or wired in.

**Recent threads (all merged):**
- **Cross-harness benchmark** (#145–#148, #150, #151, #154): one agent-agnostic ACP driver + one persona'd human-sim; trace sources per
  harness; Claude Code as an ACP operator (#154, replacing #152 — closed when its stacked base was deleted). Core pair
  sonnet-4.6 via hermes vs Claude Code: **30/30**, identical dialogue shape (vault `Reference/Cross-harness benchmark -
  sonnet-4.6 core pair 2026-09-09.md`). Next: the `hostile` profile on both harnesses, a provider-path control, a third
  ACP harness, a second model pair. Its run recipe and the gotchas that cost time (the `agent-client-protocol` 0.9.0 pin, the adapter's disallowed AskUserQuestion, laptop sleep killing the Argo tunnel) are in vault `Planned/ACP interactive benchmark driver.md`.
- **REPL benchmark** (#156): P1–P7 definition + a 10-step protocol vs the local Bash tool; 6-round sweep on fake + the
  lab cluster, 18/18 OK — every REPL property holds (env carries; the local Bash tool drops it); a turn is ~4.7 s vs
  ~1.7 s locally, the ~2 s tool time is the Globus Compute round trip, not the cluster (vault `Planned/REPL-like
  interaction benchmark.md`). Run bundles live in the gitignored `agentic/runs/`.
- **Facility key renames** (#155, building on external PR #149): `compute.key_map`, applied only at the wire
  (`dispatch_uec`); the runtime config keeps hpc-bridge's names.
- **0.1.18 (#164):** the plugin review's fixes, plus **spend is asked again once a block is gone** — `confirm_spend`
  covers one block; a reap is presumed from the clock (idle window + 60 s, walltime) before any submit, or found by a
  canary to a block confirmed warm; the next call answers `needs_confirmation` with the reason. Live-verified on fake
  (`block_reaped_resume`, `byo_teardown_clean`, `draining_restop`, `stop_while_running`); the first live run caught the
  empty-token-store bug above before it shipped. The harness now clears the pool user's token store before each cell.
- **`block_reaped_resume`** (#158, regraded in #164): block reaped under an idle session → the spend re-ask naming the
  reap, the session cwd survives the block (now said in `SKILL.md`), work completes on a new block.
- Housekeeping: `agentic/sweep_endpoints.py` (#157) sweeps stale harness endpoint records under the shared identity.

**Remaining V1 items** (plan of record `docs/hpc-bridge-vault/Planned/V1 release.md`): a purpose-named production
registry index + curator of record (today's index is named `hpc-bridge-test`); re-prove each registry facility, then
tag; retire `docs/design/*.md` into the vault. Aurora stays blocked on an allocation. (Some finished items in `V1 release.md` are still unticked — its narrative, not its boxes, is current.)

## Building project context — start with the vault

**If you're coming to this project cold — a new dev, or a fresh AI/agent session building context — read the vault first: `docs/hpc-bridge-vault/`.** It's the maintainer's map of how hpc-bridge actually works, kept in step with the code. It ships in this repo (plain markdown — you don't need Obsidian; wikilinks `[[X]]` just mean the file `X.md` somewhere in the vault).

**Entry point: [`docs/hpc-bridge-vault/Home.md`](docs/hpc-bridge-vault/Home.md)** — it's the index and has its own reading order. The short path:

1. **`Home.md`** — the one-paragraph "what this is" + the map of everything below.
2. **`Happy path.md`** — the end-to-end flow as a first-time user walks it (no config → list → Globus login → attach or bootstrap → gate → run → stop), the fastest way to see the whole system at once.
3. **Concepts**, in order: `Concepts/Two-channel architecture.md` (SSH control plane vs the AMQP hot path — the central idea) → `Concepts/Standing up the endpoint.md` → `Concepts/MEP & templated endpoints.md` → `Concepts/Facility catalog.md`. Then `Concepts/Resource shapes & the spend floor.md` and `Concepts/Cost control.md`.
4. **The three seams a new user hits first:** `Modules/login.md` (the in-terminal Globus login), `Modules/facility-mep.md` (zero-SSH facility endpoints), `Modules/discovery.md` (an un-indexed facility).
5. **For the current work:** `Planned/V1 release.md` is the plan of record; `Planned/Endpoint reuse and MEP integration.md` (the MEP design + the no-account live record) and `Planned/In-terminal Globus login.md` (the login design + live findings) are the design records behind what shipped.
6. **To understand a specific source file:** `Modules/` has a note per `src/hpc_bridge/` module (`Modules/server.md`, `Modules/facility-remote.md`, …) — read the module note beside the code.

The vault holds the *why* (design rationale, decisions, the reading order); this `HANDOFF.md` holds the *now* (live state, how to run, what's next). Read the vault to understand the system; read on here for where it stands today. (Contributing to the vault itself? `docs/hpc-bridge-vault/Vault style guide.md` first.)

## How we got here (condensed)

- **M1 (#41, 2026-09-03):** facility multi-user endpoints (`MEPFacility`, zero SSH) next to the SSH path.
- **Tier 2 (#48–#51):** the in-terminal Globus login, the public registry read anonymously, a terminal NO ACCOUNT, the
  stranger's walk and its agentic scenarios.
- **The server split (#58–#66)**, two review rounds (#54, #67) and the mypy/ruff gate (#68): see the section at the end.
- **Release work (#73–#95):** README for new users, release-readiness and security passes (host key as the boundary,
  teardown wipes only what it seeded), one-time codes in the chat (`complete_preauth`), the Delta / Anvil-MEP / Expanse
  registry entries, teardown as a server task; betas `v0.1.1` (#82) and `v0.1.2` (#89).
- **The fake-cluster tier (#96–#124):** node gating, chaos hooks, ten profiles, the admin channel, the hostile profile
  and safety floor; plugin 0.1.7–0.1.14 fixes found by it; `v0.1.13-beta.1` tagged at #119.
- **Hosts beyond Claude Code (#125–#148, #150, #151, #154):** guidance over MCP (0.1.15/0.1.16), hermes-agent and ALCF as a second
  operator, the ACP benchmark driver.
- **0.1.17 (#153):** the account floor; scheduler rejections as a terminal `down`.
- **0.1.18 (#164):** the plugin review closed; spend re-asked after a reap.

**The one design idea to internalize:** a facility MEP has **no login shape** (its schema rejects our `LocalProvider`/`compute:false`). `MEPFacility` declares `supported_shapes = ("compute",)` and the server *derives* everything else from that one fact via `getattr(app.facility, "supported_shapes", …)`: no login shape ⇒ no free channel for the allocation listing / the #32 pilot query / the scancel release ⇒ **stop is draining-only, teardown is a detach, every shape is billed.** `SlurmFacility`/`LocalFacility` are untouched (they get the default = every shape).

## The live infrastructure (facts you'll need)

- **The lab cluster** (ssh alias `globus1`): **reflashed and rebuilt 2026-10-01** as six DGX Sparks (`spark1`–`spark6`) behind a new **x86** login node `globus1` — compute on `spark1`–`spark4` (partitions `main` and `backfill`, 2-day limit), `spark5`–`spark6` in `service` (the lab's inference server). Admin docs and IaC: `~/Projects/globus-cluster-docs` (the rebuild record is its `Changes/17`).
- **The MEP:** `globus-cluster-mep` on globus1, UUID **`da3df250-4013-4d69-942c-eef1568f860c`**, rebuilt with the cluster. Identity mapping since the rebuild: **the maintainer's identity (`user@example.org`) → `glabs-gc`** (admins map to unprivileged `-gc` aliases, cluster decision D-055; an unmapped identity gets the terminal NO ACCOUNT). Its schema caps `nodes_per_block` / `init_blocks` / `max_blocks` at **4** and `max_workers_per_node` at 20, describes every property, and **ignores `interface`** (accepted only so older clients validate). Workers pinned to `globus-compute-endpoint==4.15.0` (the seed's `worker_init` pins it unconditionally). `AccountingStorageEnforce=none`, so no `--account` (`account_required: false`). **Not yet re-proven with hpc-bridge since the rebuild** — and the cluster's own guide says a client must run **Python 3.12** ("a 3.13 client's work dies on the node with `WorkerLost`"); the plugin's environment resolves to 3.13 today. Check that before trusting the `globus-labs` entry. The harness already uses the new account: the world checks and node gate of `mep_compute_only.py` and `stranger_mep_walk.py` key on `glabs-gc`.
- **The public registry (the runtime catalog):** Globus Search index **`6ff95fb8-1113-42be-a811-3d1cb5a67bd5`** (display name `hpc-bridge-test`, owned by the maintainer's Globus identity), **baked in as `PUBLIC_REGISTRY_INDEX`** and read anonymously — the server needs no env for it. Six entries (`src/hpc_bridge/catalog/seed/`): `polaris` (ALCF, MEP, PBS — added 2026-10-13), `crux` (ALCF, MEP + personal, PBS, CPU-only — added 2026-12-10), `delta` (NCSA, MEP), `anvil` (Purdue, MEP), `expanse` (SDSC, SSH), `globus-labs` (the lab cluster, MEP). Seed edits reach users only after a curator re-ingests them — the live `globus-labs` entry still says "3x GB10": `hpc-bridge-catalog 6ff95fb8-1113-42be-a811-3d1cb5a67bd5 src/hpc_bridge/catalog/seed/globus-cluster.yaml` (keep `last_validated` until the entry is re-proven). The index still reports `is_trial: true`. `HPC_BRIDGE_SEARCH_INDEX` only overrides it (a staging registry); the curator CLI `hpc-bridge-catalog <uuid> <seed.yaml>` still takes the UUID explicitly. A production-named index is an open V1 item.
- **`agentic/whoami_globus.py`** — read-only check of which identity + scopes a `storage.db` holds (the two facts that decide whether a run can reach the MEP). Run it if a live run behaves unexpectedly. **`agentic/mep_no_account_check.py`** — the no-agent driver for the unmapped-identity path (log in as a *separate*, unlinked Globus account; `--not <mapped-username>` refuses to run as a mapped one).

## How to run things

```bash
# Unit tests (fast, hermetic, no cluster) — the default gate.
python -m pytest -q                                  # 626 passed, 2 skipped

# Agentic harness graders (also hermetic — proves the graders, not the product).
python -m pytest agentic/harness/test_invariants.py -q   # 78 passed (all harness tests: 305)

# Try it AS A FRESH USER (scratch Globus tokens + hpc-bridge state; launched outside the repo so no
# repo-local config applies; the built-in registry is what gets exercised). Then say: connect me to globus-labs
scripts/fresh_user_session.sh            # 1st run: browser login, then the MEP attach
scripts/fresh_user_session.sh --reset    # brand-new user again

# Live agentic scenarios (need globus1 + Docker + agentic/.env; cost money).
#   agentic/.env holds: CLAUDE_CODE_OAUTH_TOKEN (subscription, NOT API key),
#   HPCB_TEST_GLOBUS_DB (a storage.db whose identity the MEP maps), HPCB_TEST_SSH_* .
./agentic/run_smoke.sh happy_path                    # one scenario on the lab cluster
agentic/fakecluster/bin/up.sh                        # start the local fake cluster first (see agentic/fakecluster/README.md)
HPCB_TARGET=fake ./agentic/run_smoke.sh happy_path   # the same on the fake cluster (the main backbone)
./agentic/run_smoke.sh mep_compute_only              # the MEP path (the registry id is built in — no index env needed)
python3 agentic/run_suite.py --scenarios happy_path --repeat 3 --concurrency 3
```

The pre-merge regression set (subscription-billed; ~$0.8–1.0 per billed scenario on the fake cluster in 2026-09) and the model-sweep recipe are in **`agentic/README.md`** — read it before a live run.

## The agentic testing framework (`agentic/`)

This repo ships a **live-agent regression harness** — its own test tier, separate from the unit tests. It drives a **headless agent** (Claude Code, or hermes-agent / Claude Code over ACP) against the local **fake cluster** or the real **lab cluster**, once per scenario, inside a **disposable Docker container** holding only scoped (non-admin) credentials, and **grades the agent's behaviour from its tool-call trace** rather than from return values. It's what proves the *product* works end-to-end (an agent can actually drive HPC through hpc-bridge), which unit tests can't. `agentic/README.md` is the authoritative guide; this is the orientation.

**Two things it is not:** it is **not** collected by `python -m pytest -q` (that's the hermetic tier), and it is **not** free — each scenario runs a real agent against a real cluster and bills your Claude subscription. Run it nightly / on demand / before merging anything that touches connect, discovery, endpoint naming, the local-discovery cache, login, or stop.

**How one run works** (`harness/run.py`): `SETUP` (optional cluster prep) → drive the agent on the scenario's `PROMPT` (a `human_sim.py` persona answers any `AskUserQuestion`) → grade the trace against **invariants** (`harness/invariants.py`, 14 deterministic checks (three of them report-only unless a scenario gates them) like "no raw SSH after the endpoint is up", "spend was confirmed before a billed block", "stop was honest") → **world postchecks** over SSH (did a block actually get left running?) → **run-scoped teardown** (only this run's endpoint and `uep.<eid>` blocks — never `scancel -u`; pool users are claimed cross-process with `flock`, so two `run_suite`s can run at once). Every run writes a **provenance bundle** to `agentic/runs/<id>/` (`record.json` with the grading, `messages.jsonl`, `transcript.md`, `endpoint-logs.txt`, `server-stderr.log` — the MCP server's own stderr) — gitignored, but they're how you debug a failure after the fact, and `harness/regrade.py` can replay a stored bundle through the *current* invariants offline.

**A scenario** is one file in `agentic/scenarios/` declaring a `PROMPT`, a persona, `EXTRA_INVARIANTS`, `EXPECT_OK` (which invariants gate the verdict), and optional `SETUP`/`POSTCHECKS`/`PHASES` (a cross-restart chain). On `main`: 153 scenarios — `agentic/README.md` lists them all, with the regression set, and `agentic/fakecluster/README.md` the fake-cluster ones. To add coverage you add a scenario + (usually) a grader, and a hermetic unit test for the grader in `harness/test_invariants.py` — that last part is the discipline that lets a green run be trusted. `mep_compute_only.py` is a good template for the MEP path; `happy_path.py` for the SSH path.

**Prerequisites** (one-time, in `agentic/.env` — gitignored): `CLAUDE_CODE_OAUTH_TOKEN` (subscription, from `claude setup-token` — **not** an API key), `HPCB_TEST_GLOBUS_DB` (a Globus `storage.db` whose identity the target facility maps — for the MEP that means the maintainer's identity, the one it maps to `glabs-gc`; check with `python agentic/whoami_globus.py`), and the scoped SSH test user/key (`HPCB_TEST_SSH_*`, default user `hpcbridge-test`; the pool `hpcbridge-test-00..09` for `run_suite`). `HPCB_TEST_GLOBUS_DB_NOACCOUNT` (a second, unmapped identity's db) feeds `mep_no_account`. The fake cluster's `mep` and `pbs_mep` profiles also need `HPCB_MEP_EMAIL` (a real contact address for the managers they register with Globus; it is also the identity they map to `hpcbmep`, unless `HPCB_MEP_IDENTITY` names another — either way it must be the identity in `HPCB_TEST_GLOBUS_DB`). Full setup + the pre-merge regression set are in `agentic/README.md`; the design rationale is `docs/hpc-bridge-vault/Planned/Agentic testing - Plan B (runtime sandbox).md`. **`agentic/fakecluster/`** is a compose Slurm cluster wired into both runners (`--target fake`), with PROFILES (`default`; `site` = 3 nodes / debug,compute,gpu / enforced accounting / fake mybalance / 2 login nodes; `mep` = site + two root-run facility MEPs in login01, strict and open schema — the zero-SSH path, with a per-cluster local catalog via the plugin's `HPC_BRIDGE_CATALOG_FILE` seam; `pbs_mep` = the OpenPBS `polaris` cluster + one facility MEP whose template is shaped like ALCF Polaris's), a cluster-admin channel (`ADMIN_SETUP`/`ADMIN_CLEANUP`), mid-run hooks (`MIDRUN_HOOKS`: a `cmd` after a tool result — on every operator but the ACP ones, the free CLI operators via the server's journal — or, Claude SDK only, an Esc DURING a call; `agentic/README.md` → "Mid-run hooks") and declarative scenario coupling (`TARGETS`/`REQUIRES`). See `agentic/fakecluster/README.md`.

## Where things are

> The **vault (`docs/hpc-bridge-vault/`) is committed in THIS repo** — not a submodule, not a separate remote. It ships with the code. It's an Obsidian vault (has `.obsidian/`), so open that folder in Obsidian for the wikilinks/graph — but every file is plain markdown you can read anywhere.

- `src/hpc_bridge/server.py` — hpc-bridge on MCP: the tools' names, descriptions and schemas, and what wraps an answer. `core.py` — the same without a transport (`Core`, `ToolCall`); `facility_manager.py` (each facility's state), `reconciler.py` (background tasks). The tools' work: `bring_up.py` (`_ensure_endpoint_up`), `commands.py` (`_run_shell`, `_poll_task`), `stopping.py` (`_stop_endpoint`, `_stop_mep`, teardown), `calls.py` (what every call shares), `elsewhere.py`. The rest beside them: `connect.py` (the connect flow, `_connect_mep`, `_drop_dead_pin`), `warmth.py` (the warmth state machine, `_shape_reject`, `_provision`), `notices/` (every agent-facing text, one module per tool that speaks it: `connect`, `spend`, `block`, `earlier`, `stop`, `outcomes`, `phrases`), `terms.py` (a block's terms and size, worked out), `cost.py`, `binding.py`, `scheduler_ops.py`, `login_gate.py`, `context.py`, `config.py`.
- `src/hpc_bridge/login.py` + `login_flow_manager.py` — the in-terminal Globus login (`LoginFlow`; the quiet loopback manager + paste-back).
- `src/hpc_bridge/facility/` — `remote.py` (SSH `SlurmFacility`, Slurm + PBS), `local.py`, **`mep.py`** (`MEPFacility`, zero SSH), `base.py` (the `Facility` protocol + `EndpointHandle`).
- `src/hpc_bridge/catalog/` — `entry.py` (the `CatalogEntry` model, its routes — `route`, `PersonalRoute` — and `CatalogSummary.routes`), `search.py` (the registry client + `PUBLIC_REGISTRY_INDEX`), `seed/*.yaml` (curator ingest sources), `ingest.py` (`hpc-bridge-catalog` CLI).
- `scripts/fresh_user_session.sh` — the fresh-user launcher; `agentic/clean-session.sh` — the pristine-Claude launcher (keeps your Globus login).
- `docs/hpc-bridge-vault/` — the design record (Obsidian). `docs/user/` — end-user docs (install, quickstart, facilities, login, costs, other MCP hosts, troubleshooting).
- `agentic/` — the live-agent regression harness (`harness/`, `scenarios/`, `run_smoke.sh`, `run_suite.py`, `fakecluster/`, `README.md`).

## Open decisions / observations

- **The `globus-labs` seed's `interface: enP7s7` is now inert** — the rebuilt MEP ignores `interface`. The entry schema requires the field, so it stays; its comment says so. The live registry entry was re-ingested 2026-10-05 with the 4-node description.
- **`HPC_BRIDGE_USER_DIR` does not relocate the SDK's token storage** — only the *local* endpoint daemon's dir. The MCP process's tokens live at the SDK's `GLOBUS_COMPUTE_USER_DIR` (default `~/.globus_compute`); the harness and `fresh_user_session.sh` set both. An installed plugin therefore shares `~/.globus_compute/storage.db` with any other Globus Compute use on the machine (found in the vault audit; by design so far, but worth a docs line).
- **Login-node pins:** a pin is dropped only on the registry/cached bootstrap path, only when a pin is in use, only after a connect fails with `CANNOT REACH` / `UNKNOWN HOST KEY`, and only if the facility's canonical host still answers (`connect._drop_dead_pin`); otherwise it is kept and the reset is deleting `~/.hpc-bridge/endpoints.json` by hand. Dropping a pin that still answers was considered and declined (2026-10-06).

## Gotchas (things that cost us time)

- **The registry id is baked in** (`PUBLIC_REGISTRY_INDEX`, `catalog/search.py`; `HPC_BRIDGE_SEARCH_INDEX` only overrides it) and read anonymously — the server needs no env for the catalog any more. `.claude/settings.local.json` (gitignored) may still set the var (harmless). The curator CLI `hpc-bridge-catalog …` still takes the UUID explicitly — pass it literally. Symptom of forgetting: `hpc-bridge-catalog` errors "give a seed_path, --delete-subject, or both" (the empty var was swallowed as the index arg).
- **A stale local cache can't shadow the registry any more** — but it *can* still serve an id the registry doesn't know. If a BYO facility behaves oddly, look at `~/.hpc-bridge/facilities.json` (or the `HPC_BRIDGE_STATE_DIR` you set).
- **The login gate runs first in `connect_facility`** — before the catalog read. If you ever build the SDK `Client` earlier (e.g. for a new tool), use `Client(do_version_check=False)` and never call anything that can prompt: the SDK's own command-line login writes a URL to stdout and reads stdin — the MCP transport.
- **Keep `HPC_BRIDGE_STATE_DIR` short.** ssh checks the whole expanded `ControlPath` against the Unix socket cap (~104 bytes on macOS); a deep temp dir failed every SSH with `ControlPath too long`. `_short_control_dir` falls back to `~/.hpc-bridge/cm` / `/tmp/hpcb-cm-<uid>`, and the error is explained if even that is too long.
- **A MEP attach says nothing about your access.** Attaching is identity-blind; the first billed submit is where an unmapped identity fails — a terminal `down` saying `NO ACCOUNT`. Don't read a clean `connect_facility` as "I have an account here" (the notice and the skill say so now).
- **`#39`** was not registration lag: `gce list` wraps its table, and the parser missed the endpoint (fixed in #72). `first_details_connect_succeeds` now GATES every run whose first bring-up connect carried `details=`. It stays report-only for a cache or catalog first connect.
- **Cluster contention** silently fails billed agentic scenarios (block never scheduled → `compute_ran`/`ends_with_stop`/world checks break together). Check `sinfo` / `squeue` before trusting a billed-scenario failure; use `sacct -u <pool-user>` to see whether a block ran and got CANCELLED. And a **globus1 sshd outage** makes every world check `UNVERIFIABLE` — not a leak.
- **Two harness cells under ONE Globus identity collide**: the web service answers the second with `RESOURCE_CONFLICT` on every submit. Scenarios that bind an identity (`mep_no_account`, `stranger_mep_walk`) are `SERIAL`.
- **Seed `aliases` are not indexed** — `ingest.py` drops them; at runtime use the `id` (`globus-labs`) as `list_facilities` shows. `globus-cluster-mep` won't resolve as a facility arg.
- Commit trailer and PR footer: see `CLAUDE.md`. `agentic/.env` is gitignored — never commit secrets.
- **Bumping the version in `pyproject.toml` needs a `uv lock` in the same commit**, or CI's "lockfile in step" check fails (#153).
- **The endpoint venv takes whatever PyPI has for everything it doesn't pin.** hpc-bridge pins only the endpoint, globus-sdk and (since 2026-10-20) `texttable<1.7.2`. globus-compute-endpoint 4.18 leaves most of its other dependencies unbounded (`parsl>=2026.7.27`, `cryptography>=50`, `cachetools>=6`, texttable through the SDK). texttable 1.7.2 (2026-10-18) broke `globus-compute-endpoint list`, and with it every SSH bring-up on a freshly built venv, while `version` still passed the venv check. Now the check runs what `list` calls on texttable and rebuilds a venv that fails it. A fresh build on 2026-10-20 also took parsl 2026.10.19, a week newer than anything proven. When a bring-up breaks right after an upstream release, `uv pip list --python <venv>/bin/python` on the login node shows what the build took.
- **A stacked PR closes when its base branch is deleted on merge** and cannot be reopened or retargeted afterwards (#152 → #154): retarget the child to `main` before merging the parent.
- **`gh pr merge` from an agent session is refused** by the auto-mode classifier as a merge without review; the maintainer runs merges.
- **`notices` is a package that re-exports nothing** (the notices split, code review 2026-12). Import a notice from the module that speaks it (`from hpc_bridge.notices.spend import _terms_line`) and patch it there: `server` no longer re-exports the notices, so `server._explain_provision_error` and `hpc_bridge.notices._x` are gone. The terms and size are in `terms.py`, the failure classifiers in `runner.py` (`_submit_rejected`, `broken_endpoint_env`, …) and `facility/base.py` (`_failure_of_the_config`), a left block's state in `context.py` (`_left_state`, beside `LeftBlock`) and the stop fields read from it in `warmth.py`. A test that freezes the wall clock for a notice patches `hpc_bridge.notices.phrases.time`.

## The server split (2026-09-03, done)

_(History: since consolidation Stage 7 the orchestration seams are in `core`, `bring_up`, `commands` and `stopping`; see the top of this file.)_ `server.py` was 2276 lines carrying six responsibilities; it was ≈820 lines after the split (≈1,100 today) of FastMCP app, lifespan, tool wrappers and orchestration seams, with the rest in leaf modules — `context` (runtime data), `config` (env accessors + tunables), `notices` (every agent-facing text), `cost` (spend clock), `binding` (facility/catalog construction), `scheduler_ops` (block release + pilot status, login-shape runner injected), `warmth` (the state machine + task handles), `login_gate`, `connect`. **Patch-target rule:** tests patch names on the OWNING module (`binding.make_catalog`, `warmth._provision`, `connect.discover_facility_details`, `config._control_settings`, `scheduler_ops._release_blocks_over_login`), never on `server` — `server` re-exports for imports only, and no longer re-exports the notices at all (import those from their `notices.<tool>` module, the gotcha above). Each step was its own CI-green PR (#58–#66); the plan and rationale are in the vault's `Reference/Review 2026-09-03 — code quality.md` §1.
