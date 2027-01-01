# hpc-bridge: handoff

_Snapshot: 2026-12-30, `main` at the 0.3.0 release. The repository is `globus-labs/hpc-bridge`._

The vault (`docs/hpc-bridge-vault/`) holds the why. This file holds the now. History is in git,
[`CHANGELOG.md`](CHANGELOG.md) and the vault.

## Where things stand

- **The latest release is 0.3.0** (tag `v0.3.0`, on the release commit). The CHANGELOG's "In short" sums it up, and its
  "Before you upgrade" list is what users must be told.
- **What it carries:** the consolidation of `agentic/` in seven stages (#446 to #453, #457, #458), node telemetry, services
  and waits (Wave 3A, #460 to #467), a node program on the standard library alone (Wave 3B, #465, #469), `transfer_file`
  (#470), Expanse's minimum charge (#473, #475), and one session for many clients (Wave 3C, #477, #478).
- **On `main` since, not released:** a swarm can grow by jobs added within what the user confirmed, a node can be shared by
  several agents (`slices_per_node`), and an agent can manage a swarm for the one that opened it (its lead). That is
  Wave 3C-2 (#479, #481, #483, #484). And the local daemon (Wave 3C-3a, #486): one server process for all of a user's
  sessions, met at a Unix socket, with a thin shim that each MCP host starts
  (`docs/hpc-bridge-vault/Modules/daemon.md`).
  Then tokens for the daemon (Wave 3C-3b, #487): an agent that a program starts is held to one role in one swarm, and a
  socket of its own that can be mounted in a sandbox (`docs/hpc-bridge-vault/Modules/grants.md`).
- **Next** is Wave 3C-4, the evaluation harness. Its first layer is there: `python -m agentic stress` measures the daemon
  and its swarms under load and faults, with no model (`agentic/README.md`, "The stress run"). The second layer (3C-4b) is
  built and proven with a scripted model: one agent against one that leads others, on a task over two fake facilities with
  two faults in it (`agentic/README.md`, "The Tandem Fault A/B"). Its runs with real models wait for the user's word.
- **What 0.2.0 changed most:** on a personal route, compute blocks are now batch jobs of hpc-bridge's own. The Parsl pilot
  path, `export_handoff` and the two trial flags are gone.

### Live checks for 0.3.0

| Facility | Date | Result |
|---|---|---|
| Anvil, over SSH and on Purdue's endpoint | 2026-12-30 | Passed on the release's base commit: every critical check, 0.096 SU in all, one job each. |
| Expanse, over SSH | 2026-12-28 | Passed. It showed the minimum charge and the shared CPU accounting that #473 handles. |
| Crux | 2026-12-26 and 2026-12-27 | Passed, before the node program lost its environment (#469). |

Not checked live: slices, a swarm of several jobs, GPUs, and more than one node on this release; an upgrade over a block that 0.2.0 started.

### Live checks of Stage 11 (2026-12-25, one small block each)

| Facility | Result |
|---|---|
| Crux | Passed, over SSH and on ALCF's endpoint. Its nodes reach the exchange through the facility's proxy only. |
| Anvil | Passed, over SSH and on Purdue's endpoint; a two-row campaign too. Its nodes reach the exchange directly. |
| Perlmutter | Passed. Its node reached the exchange directly. |
| DeltaAI | Passed. Its node reached the exchange directly. |
| Sophia | Login-node steps passed. The block never left the queue, so **whether its nodes reach the exchange is not known.** |

Polaris, Delta, Expanse, Aurora and the other routes have not been checked live since Stage 11; the `facility-status`
branch has each one's last date. ALCF's Polaris, Crux and Sophia share one home directory, so each script says its own
facility's way to the exchange (`node_install.proxy_word`): the settings file there holds whichever machine's was
installed last. Checked live on Crux: a job queued before Sophia's install took the proxy out of that file still had its
steward heard.

## The architecture in one page

hpc-bridge is a Claude Code plugin and FastMCP server that makes a batch machine feel like a REPL. It reaches a facility
in one of two ways. Start with vault [`Home.md`](docs/hpc-bridge-vault/Home.md), then `Happy path.md`.

| Route | Login node | Session's compute block | Campaign's blocks |
|---|---|---|---|
| Personal (SSH once, Slurm or PBS) | a personal Globus Compute endpoint, login shape only | `counterpart_driver.NodeBlock`: a job `hpcb-job-…` | `counterpart_pool`: jobs |
| Facility endpoint (MEP, no SSH) | none | Globus Compute (`session_block`) | `mep_pool`, drain only |
| Your own endpoint (`HPC_BRIDGE_ENDPOINT_ID`) | yours | Globus Compute (`session_block`) | none: `open_campaign` is refused |

- **One test for the first row:** `context.serves(app)`.
- **The personal route's block** is an ordinary job hpc-bridge submits itself. It runs the standalone node program
  `counterpart.py`, which takes commands over the Academy exchange. A stop is `scancel` or `qdel`, and says `down` only
  once the scheduler lists the job no more. Vault `Modules/node_job.md`, `Modules/counterpart_driver.md`,
  `Modules/counterpart_pool.md`, `Modules/counterpart.md`.
- **Compute there requires the user's Globus consent to the Academy exchange,** and compute nodes that reach it. The
  first call that needs a block asks for the consent. Login commands, `submit_job` and facility endpoints do not need it.
- **An older client** that asks an upgraded personal endpoint for compute is refused and told what to upgrade.
- **A teardown is refused** while another live session has a block on the endpoint. It names the job.
- **A facility endpoint** is compute only. Every command bills. There is no cancel channel, so a stop is `draining` for
  good. An endpoint you run yourself also answers `draining`.
- **One queue** for batches and campaigns (`work_queue`; vault `Modules/work_queue.md`).
- **One spend ledger.** Every billed thing is a reservation in an envelope (`ledger`, `governance`, `spend_view`,
  `live_work`; vault `Modules/governance.md`, `Planned/One spend system.md`).
- **Several facilities in one session** (`facility_manager`; vault `Concepts/Several facilities at once.md`). Tools take
  `facility=`.
- **Layers.** `server.py` is only the MCP side. `core.py` is the session without a transport, over `connect`,
  `bring_up`, `commands`, `stopping` and `calls`. `reconciler.py` owns the background tasks.
- **Tools:** 18 by default; 23 with `HPC_BRIDGE_REACH=1`, which adds the ones that start batches, jobs, campaigns and
  swarms. `status`, `cancel`, `wait_for`, `node_telemetry` and `transfer_file` are always there. Vault `Reference/The MCP tools.md`.
- **Waits:** `status(id, wait_s)` waits for every kind of id, and `wait_for(ids, wait_s)` for several at once, up to 90 s a
  call. Vault `Modules/waits.md`.
- **Files:** `transfer_file` moves one file of at most 1 MiB over the endpoint, and never starts a billed block. Vault
  `Modules/transfer.md`.
- **Stewards and node telemetry** are on by default (`HPC_BRIDGE_STEWARDS=0`, `HPC_BRIDGE_TELEMETRY=0` turn them off).
  `hpc-bridge dashboard` shows the nodes. Vault `Modules/stewards.md`, `Modules/telemetry.md`;
  [`docs/user/stewards.md`](docs/user/stewards.md).

## Running and testing

```bash
uv sync --extra dev
python -m pytest -q -n auto                    # unit tier, fast and slow: the gate before a commit
python -m pytest -m "not slow" -q -n auto      # the fast loop
python -m pytest agentic/tests -q -n auto      # hermetic harness tests; CI runs them, and they pin product wording
uv run ruff check .
uv run --with mypy python -m mypy
claude --plugin-dir .                          # Claude Code with this checkout as the plugin
scripts/fresh_user_session.sh                  # as a brand-new user (scratch tokens and state); --reset to start over
```

**Sizes on `main`:**

| What | Count |
|---|---|
| Unit tests | 12,403 collected: 11,455 not marked `slow`, 948 marked |
| `agentic/tests` | 4,083 passed |
| Live-agent tier (`agentic/scenarios/`) | 160 scenarios in eight folders by domain, of which 82 define a script (no model); `python -m agentic sweep --tier smoke` runs a dozen of them on two clusters |
| Fake cluster | 18 profiles (`agentic/fakecluster/profiles/`); 4 network topologies |

The `returning` sweep profile also runs one scenario once for each of the 22 rows of
`agentic/harness/checks/returning_cells.tsv`.

**CI** (`.github/workflows/ci.yml`, `windows.yml`): 17 jobs on a pull request, more on `main`. Each setting of the unit
tier is a job of its own, in a fast and a slow half. A new push ends the previous run of the same pull request.
`advisories in the lock` is **red on purpose**: a `filelock` advisory, waiting for parsl to allow `filelock>=4.2.1`.
Read its package list each time, in case something else is in it.

### The live-agent tier (`agentic/`)

It drives a headless agent against the fake cluster or the lab cluster (`globus1`) in a container, and grades the tool
trace. It is not part of `pytest`, and it costs money unless the operator is free or scripted. Read
[`agentic/README.md`](agentic/README.md) before any run, and do not start a live run unasked.

```bash
agentic/fakecluster/bin/up.sh                                   # see agentic/fakecluster/README.md
HPCB_TARGET=fake python -m agentic run happy_path
HPCB_OPERATOR=script HPCB_TARGET=fake python -m agentic run repl_core_scripted   # no model
python -m agentic sweep                                         # every profile
```

`agentic/.env` (gitignored) holds the credentials. `agentic/whoami_globus.py` shows which identity a token store holds.

### The live facility runner (`live/`)

A script, no model, run by the maintainer against real facilities. Levels: `connects` (free) and `runs` (billed, one
small block per route, under a cap). `full` is not built. Results go to the `facility-status` branch. See
[`live/README.md`](live/README.md).

```bash
python -m live.run --dry-run                              # the plan; nothing remote
python -m live.run --globus-login                         # in your own terminal; needed for personal-route runs
python -m live.run --only crux --level runs --dry-run     # show partition, size, walltime and cap first
```

- A billed run needs the maintainer's approval.
- The default `--root` on macOS is under `~/Library/Caches`, which the system has purged before. Pass `--root` to a
  directory that survives.

## What you need to know about the live services

- **The public registry** is a Globus Search index, `6ff95fb8-1113-42be-a811-3d1cb5a67bd5` (`PUBLIC_REGISTRY_INDEX`,
  `catalog/search.py`), read anonymously. Its display name is still `hpc-bridge-test`.
- **Seeds** are in `src/hpc_bridge/catalog/seed/`. An edit reaches users only after a curator runs
  `hpc-bridge-catalog <index-uuid> <seed.yaml>`. `hpc-bridge-registry-health` compares the index with the seeds. It is
  an on-demand check (vault `Concepts/Registry health.md`).
- **The login gate** is one Globus login in the terminal. The exchange consent is a second, separate login.
- **Releases** are annotated tags on the release commit.

## Open limits and follow-ups

### Found by the Anvil check (2026-12-30)

- **A teardown's clean-up of the login worker is not checked live yet.** Globus Compute's `stop` (4.16.0) waits 10 s for the
  manager, and the manager waits 10 s for its own child, which hung at `Shutting down EndpointInterchange` each time, so the
  login worker outlived the endpoint. The teardown now ends it (`footprint.end_script`), and the harness's check for
  leftovers finds one. Both are tested on processes shaped like those that Anvil showed. The next live run on a personal
  endpoint should confirm it.
- **An approval is dropped when the login node does not answer a submit's first step in time**
  (`counterpart_driver._submit_with`: `login_unanswered`). Nothing is submitted, and the user is asked again. `submit_job`
  answers `busy` there instead. It is no small fix: a job's script is written once and never replaced, and a write that
  was slow to answer may still have landed. A second try with the same row then finds that script, which names a mailbox
  already ended. So it needs a new row under the same yes, or a script that may be used again with its mailbox kept.

### Stage 11 and personal-route blocks

- Sophia: find out whether its compute nodes reach the exchange. The seed names ALCF's proxy (2026-12-28, from ALCF's
  docs) and leaves `node_exchange` unset until a block there says.
- **A stop from another machine that shares one state directory** can take a running block for a closed session's, and
  end it. Liveness of a session is judged on this computer. The teardown check has the same limit.
- The node program is in the facility home (`~/.hpc-bridge/counterpart/`). `venv_dir` does not move it. Where the login
  node's own Python is older than 3.10, its first install needs a way for `uv` to fetch one (from GitHub).
- **A login node with a new enough Python records none for the compute nodes.** Where theirs is older, a block's job ends
  at once and says to run `uv python install 3.12` on the login node. No registry facility is known to need it.
- A block or campaign left by an older version is named, never cancelled or reused. It bills until it ends.
- **Two machines with one `$HOME` need endpoint names of their own.** The default name has the machine in it. With one
  `HPC_BRIDGE_ENDPOINT_NAME` for both, the second connect finds the first's endpoint there and waits on it.
- **Shared `$HOME` and the proxy:** a facility endpoint whose entry names no proxy does not say so to its block's
  steward, which would keep its blocks' config as it is. That matters only if such a home is shared with a machine that
  has a proxy; none is today.
- A batch that the yes's block cannot hold (its rows are longer than the block's walltime) is refused after the block was
  asked for. The answer names the block; checking the rows before the yes would be better.
- On PBS without job history an ended job is never listed, so its worst case stays held.
- With PBS, `nodes=2` on nodes of unknown size may put both on one host.
- A stop that first waits for a submit can take up to 90 s.
- A block's "time left" compares the scheduler's start time with this computer's clock.
- A block taken over from an earlier session shows the cost from this session's yes until the scheduler has been read.
- A switch of terms gives its cancel 10 s; after that it says the cancel may have gone, and tries again.
- After an upgrade, a batch an older version left on a personal route is not `done` until aborted. An older campaign with
  a row still out does not close once its endpoint is torn down.
- Wording: a campaign block waiting on a site limit shows no reason; the note on a dead block omits its exit status;
  "It may have run part of the way" is said of a command sent after the job had gone.

### Facility endpoints

- A tool call cancelled during the sync wait leaves its command running on a Globus Compute block.
- The spend meter counts the config's nodes, not a size set by a template's own `scheduler_options` line
  (`cost._block_nodes`). No live template carries one.
- A laptop sleep pauses the clock-based spend figure. Known limit, not planned: hpc-bridge assumes a host that does not
  sleep.
- A template change never reaches a personal endpoint that is already running, until it next starts.
- Worker environments: report upstream that Globus Compute should pin parsl exactly, refuse a mismatched worker and
  publish the endpoint runtime. Consider reusing the endpoint's own venv where a facility floats.
- Building an env from requirements on a facility endpoint is not built (vault `Planned/Block environments.md`); it
  needs an approved live check first.

### Checks still owed

- Crux (both routes) with `filesystems=home:eagle` (the seed's line since 2026-12-27, on ALCF's endpoint since
  2026-12-28): its live checks ran with `home`. The registry takes both lines, and Aurora's `prod` minimum, at the next
  upload.
- Polaris (both routes) and Sophia with `filesystems=home:eagle` (their seeds' line since 2026-12-28): checked live with
  `home` only. The registry has their old entries, without Polaris's `prod` minimum too, until the next upload.
- Lost results after a host sleep: no live check of the recovery (warm session, sleep, then a call).
- `value_t4_bridge` on the fake cluster has not been re-run since the login-stop fixes.
- The value study's runner does not expect Claude Code's own background-event turns.
- Swarms: the capacity queue's `max_queued`, debug's limits, `node_proxy` and the exchange's auth are not modelled by
  the fake cluster.
- The Expanse seed freezes the worker's Python and pins an older endpoint than other entries.

### Smaller product work

- A hand-submitted job with no time limit is counted to the envelope's deadline, and nothing ends it.
- Teardown on a load-balanced login pool: no hopping by a site's per-node names; the endpoint venv's build cleanup can
  remove a build another login node is still making; Perlmutter's charge factor is not set; `gce delete` once asked for
  a Globus authorization code.
- Batches: at most 32 rows at once per node (`sizing.WIDTH_CAP`). Lifting it needs a per-node watcher.
- A swarm's worker is not shown the swarm's budget in `status`, but still each job's own cost (`job`, `jobs`: `worst_case`,
  `billed`, the account).
- Campaigns: whether a drained, idle campaign should still make a stop ask; CPU pinning and block metering for
  facility-endpoint pools.
- `FacilityDetails` (bring your own) has no `exclusive`.
- A read-only status of a block with no canary: `ensure_endpoint_up` always forces one on a Globus Compute block.
- "Provisioning" is inferred on a facility endpoint; the service's task status could make it partly observed.
- A production-named registry index with a named curator (vault `Planned/V1 release.md`).
- Retire `docs/design/` into the vault.
- Cross-harness: interactive persona cells under Codex, Pi and Hermes (only `claude` and `alcf` drive a persona);
  report the Codex and vLLM gaps upstream.

### On GitHub

#268 (docs are hard to follow), #274 (Academy's next release, then drop the listen stopgap), #299 (idea: inference
sources across a fleet), #343 to #347 and #353 (Academy upstream), #357 (data sharing across sessions and swarms), #395
(dashboard and multi-node or whole-node jobs).

## Gotchas

### Developing

- **In a git worktree, set `PYTHONPATH=$PWD/src`,** or the tests import the main checkout's code.
- **Manual probes and agent test runs** set `HPC_BRIDGE_TEST_GUARD=1` and a scratch `HPC_BRIDGE_STATE_DIR`, so they
  never write the real ledger.
- **Keep `HPC_BRIDGE_STATE_DIR` short.** ssh checks the whole `ControlPath` against the Unix socket limit.
- **A state directory on a network filesystem** starts no personal-route block. Use a local one.
- **Patch a name where it is defined** (`bring_up._ensure_endpoint_up`, `commands._run_shell`,
  `stopping._stop_endpoint`), never on `server`. `notices` re-exports nothing: import from `notices.<module>`.
  `tests/test_sched_layers.py` checks the three `sched_*` / `governance` layers.
- **In tests,** `FakeFacility` names no scheduler, so it stands for a user-run endpoint. `tests/support/node_block.py`
  has the node job.
- **Node code needs a Linux run** (`/proc`, signals, GNU tools): the unit tests in a Linux container, the fake cluster or
  CI. CI meets both GNU and uutils coreutils.
- **The node program:** an older one ignores a new argument of a call, so check that `poll` has the field. It does not
  start with a new flag, so install first. `poll` says `running` until a command's result file is written.
- **`counterpart.write_secret` and `lay_down` are sent as source** with the functions in their `sent_with`, whose
  annotations must be builtins.
- **A refused swarm node hears no renewal,** so the swarm's dead-man time bounds its wait.
- **`row_wrapper.sh` is read once and cached.** Restart the server after editing it.
- **A version bump needs `uv lock` in the same commit,** or CI's lockfile job fails. The `academy-py` pin is
  hpc-bridge's own side only: the node program speaks the exchange's HTTP API itself, so move the pin with the three
  real-exchange test files (`test_exchange_cut.py`, `test_steward_exchange.py`, `test_counterpart_exchange_blips.py`).
- Commit trailer and PR footer: see `CLAUDE.md`. Work on a branch and open a PR. Never commit secrets.
- A stacked PR closes when its base branch is deleted on merge. Retarget the child first.

### Running

- **The login gate runs first in `connect_facility`.** Build the SDK client with `do_version_check=False` and call
  nothing that can prompt: the SDK's own login reads stdin, which is the MCP transport.
- **`HPC_BRIDGE_USER_DIR` does not move the SDK's tokens.** They follow `GLOBUS_COMPUTE_USER_DIR`
  (default `~/.globus_compute`), shared with any other Globus Compute use on the machine.
- **A facility endpoint attach says nothing about your access.** The first billed submit does.
- **Login-node pins** are dropped only on a failed connect while the canonical host answers. Otherwise delete
  `endpoints.json` in the state directory.
- **A stale local cache** (`facilities.json` in the state directory) cannot shadow the registry, but can serve an id the
  registry does not know.
- **Seed `aliases` are not indexed.** Use the `id` that `list_facilities` shows.
- **PBS queues with no charge weights count node-hours.** A bare number in `HPC_BRIDGE_ENVELOPE_MAX` counts billing
  units, so it refuses such an envelope. Write `"N node-hours"`.
- **The endpoint venv takes the newest of what hpc-bridge does not pin.** A bring-up that breaks just after an upstream
  release: list the venv's packages on the login node.

### Harness

- **Cluster contention** can fail a billed scenario because no block is scheduled. Check the queue before you trust the
  failure. An sshd outage makes world checks `UNVERIFIABLE`, which is not a leak.
- **Two cells under one Globus identity collide** (`RESOURCE_CONFLICT`). Scenarios that bind an identity are `serial`.
- **A live cell's Docker mount of a file appended on a Mac host can be stale** for minutes. Replace the file whole.

## Where to look next

- [`docs/hpc-bridge-vault/Home.md`](docs/hpc-bridge-vault/Home.md): the map and reading order. `Modules/<name>.md`
  documents each module; keep it in step with the code.
- [`docs/user/README.md`](docs/user/README.md): the user guide.
- [`CHANGELOG.md`](CHANGELOG.md): what 0.3.0 changes.
- `skills/driving-hpc/SKILL.md`: what an agent is told. It and `Happy path.md` change together.
