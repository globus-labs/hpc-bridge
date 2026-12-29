# Batch and agent-swarm execution: design

> [!abstract] In one line
> Designed 2026-10-30. Phase 1 (the durable ledger and `run_batch` / `status` / `cancel` on the session's confirmed compute block) is MERGED (#238, 2026-11-01: [[work_queue|batch]], [[ledger]]; "Phase 1 as built" below) and was live-checked on Anvil's facility endpoint the same day ("Phase 1, live" below). Phase 2a (the envelope, the meter, Jobs mode, D2) is BUILT on `feat/batch-phase2a` ([[jobs]], [[meter]]; "Phase 2a as built" below), with its live cells still to run. Phase 2b (`export_handoff`, the endpoint handoff) was built on `feat/batch-phase2b` ("Phase 2b as built" below) and deleted in consolidation Stage 3 (loam retired). Phase 3a (campaign pools on SSH endpoints) is BUILT on `feat/batch-phase3a` ([[work_queue|pool]]; "Phase 3a as built" below) and its five live cells passed on 2026-12-01 ("Phase 3a, live" below); phase 3b (facility endpoints: drain-only campaigns, Polaris's pinned pools) is BUILT on `feat/batch-phase3b` ("Phase 3b as built" below), its two live cells still to run; phase 4 is designed, not built. **Batch row sizing** (rows sized the sbatch way, pinned, killed at their memory; one slot pool per block) is BUILT on `feat/batch-row-sizing` (2026-11-04: [[sizing]], [[work_queue|batch]], [[ledger]]; "Batch row sizing" below), with its live cells still to run.

> [!note] 2026-12-25 (Stage 11)
> A personal endpoint starts no compute block any more: on a personal route compute is a node job ([[counterpart_driver]]). Batches and campaigns there run in node jobs ([[counterpart_block]], [[counterpart_pool]]); what this page says of the SSH side's Parsl user endpoints, pilots and releases is history.

_Design lead's draft, 2026-10-30. Code references are to `fix/perlmutter-report` at 74fd47d. Library behaviour is from the installed `mcp` 1.30.0, `globus-compute-sdk` 4.18.0 and `globus_sdk`, plus the Globus Compute and Parsl docs (via Context7). Inputs: the three research reports (working files of the design, not kept in the repo), the adversarial review ([[Batch design review 2026-10-30]]), the vault, `HANDOFF.md`, `SKILL.md`, and loam's `hpc-deployment` skill (`develop`). No product code. **Revised the same day with the phase-0 spike results** (S1, S2, S4, S5, S7, S8 on a fake cluster and, for S7, read-only on Delta and Anvil): [[Batch spikes 2026-10-30]] holds the evidence. **Revised again on 2026-11-30** with S3 and S6, run live on Polaris: [[Batch spikes Polaris 2026-11-30]] holds that evidence; D6 was lifted where proven and D4 deferred._

## 0. The calls in brief

1. **The server holds the backlog. Globus Compute only ever sees a bounded window,** the pool's configured capacity (`max_blocks × nodes × workers`). Pools start with `init_blocks: 0`, and nothing is retried on a mere presumption of loss, so the window never overfills the interchange.
2. **A project or scratch filesystem, named in the terms, is the result store of record.** A Globus Compute result is a small notification. This removes the 10 MB limit and the dependence on the 30-minute window.
3. **Campaign is the main batch mode. Jobs mode is SSH-only:** today, Expanse and the facilities users bring themselves. Four of the five registry entries are MEP-only, and only Polaris renders a campaign's keys: Delta's template fixes a single block, and Anvil's renders block counts but not workers or accelerators (S7).
4. **Each pool gets its own user endpoint (UEP)**, made distinct by a pool token in its `user_endpoint_config` (UEC). Stop acts on that UEP only. On a MEP, a campaign can only drain.
5. **The envelope binds what hpc-bridge starts, not what an agent's code can do.** Any task can call `qsub`. On SSH facilities, any task can read the user's Compute refresh token from the seeded `storage.db` (`remote.py`, [[facility-remote]]). `restricted` is a convenience, not a boundary. A hard cap needs the site: an `sbank` suballocation, a Slurm `GrpTRESMins`, or a small dedicated account.

## 1. Goals and non-goals

**For:**
- **A single agent** running work longer than one block, or many independent tasks.
- **A swarm** sharing one pool and one budget. arXiv 2604.07681 runs one MCP server that fans out over Parsl.
- **An orchestrator such as loam,** which wants a validated endpoint and config and then runs its own agents.

**Goals:**
- One setup path for all modes.
- A budget approved once and enforced by the server for everything hpc-bridge starts.
- A ledger that survives a restart.
- A stop that never says `down` while something of ours can still bill.

**Non-goals:**
- DAGs beyond scheduler dependencies.
- Data staging and Globus Transfer.
- ~~Placement inside a block beyond one task per worker.~~ **Reversed 2026-11-04** (the user's decision after the batch demo, where every SSH batch ran one row at a time): rows are sized, pinned to their own CPUs and GPUs, and killed at their memory, inside one slot pool per block ("Batch row sizing", §10).
- Cross-facility campaigns.
- MPI pools.
- Hosting agents (Academy's job).

The REPL stays the development loop.

## 2. The modes, revised by the evidence

| | **Interactive** (today) | **Jobs** | **Campaign** |
|---|---|---|---|
| Use when | Developing, probing | Work must outlive any endpoint: long walltime, MPI at scale, arrays, dependencies | Many tasks, fan-out and collect, resident agents |
| Facilities | All | **SSH only.** A MEP has no free status or cancel channel (#16) | All. On a MEP drain-only, shaped by what its template renders or fixes (§7) |
| Lifetime | One block, idle-released | The scheduler's; the ledger tracks it after the server exits | Until it is closed or its deadline passes (a deadline is required). No admission while no server runs |
| Spend | One confirmation per block (0.1.18) | Per job, or from an envelope | From an envelope |
| Pool | The session's block | n/a | **The session's block** (phase 1), or a **dedicated pool**: its own UEP, `max_blocks > 1`, workers pinned per GPU |

**On ALCF, Jobs mode collapses into Campaign.** Debug allows one job per user. `prod` needs at least 10 nodes on Polaris and at least 256 on Aurora, and arrays inherit those caps (the facilities research report's A1; a working file of the design, not kept in the repo). There, a campaign is one pilot block with fan-out inside it. `submit_job` reports the queue's limits (`qstat -Qf`) rather than refusing; the agent decides.

### Tool surface (new tools in bold)

Ids carry a type prefix (`job-`, `batch-`, `camp-`; a task is its Globus UUID), so one `status` and one `cancel` serve everything. That gives 18 tools; weaker models already struggle at 12.

| Tool | Key arguments | Returns |
|---|---|---|
| **`run_batch`** | `command` (a template over a row's fields, substituted by the server) or `script`; `rows`; `task_walltime_s` (**required**); `results_dir` (on project or scratch, named in the terms); `campaign_id` or `shape="compute"`; `session_id`; `idempotent=False` | `{batch_id, tasks, chunk, admitted, phase, block\|envelope, notice}` |
| **`status`** | `id`; `detail=summary\|failed\|page`; `offset`, `limit`; `wait_s` up to 90 (a long-poll) | **Batch:** `{counts:{backlog, in_flight, done, failed, lost, presumed_lost, submit_unknown, cancelled}, results:[…], blocks_seen, envelope}`. **Job:** `{state, exit_code, charged, reason, array}`. **Campaign:** pool, blocks, envelope |
| **`cancel`** | `id`; `mode=drain\|abort` | `{status: down\|draining, backlog_dropped, in_flight, blocks_left:[{job_id, bill_until, how_to_end}], notice}` |
| **`submit_job`** | `command\|script`; `session_id`; size; `array`; `depends_on`; `adopt=<native id>`; `confirm_spend` | `{phase, job, terms: JobTerms, envelope}` |
| **`open_campaign`** | `pool:{…, max_blocks, walltime, max_idletime}`; `envelope:{…, deadline}`; `confirm_spend` | `{phase, campaign_id, pool (as rendered), terms: CampaignTerms, envelope}` |
| **`export_handoff`** | `campaign_id` or a pool shape | `{record, path}` (§8) |

`poll_task` stays, and accepts a Globus UUID through the ledger. Interactive tasks also write rc and their output tail to the session directory, so a result survives a gap longer than the 30-minute window (spike S2).

**Rows are substituted in the server.** At design time `ShellFunction` ran `cmd.format(**kwargs)` on the command itself, so every `{…}` had to be doubled. Today one `ShellFunction("{script}")` is registered per runner and the command goes in as the `script` value (#271, [[runner]]), so its braces reach bash as written; doubling them now would be a bug.

Batch tasks replay the session's `.cwd` and `.env` read-only and never write them back. The busy guard covers only sequential use (`_busy_session`, [[warmth]]).

**Promotion.** `submit_job(command, session_id=s)` writes a frozen `job.sh` to `<scratch>/jobs/<id>/`, hash in the ledger. The script carries the header built from the terms, including `--deadline`. It `cd`s to the session's cwd, sources its env (filtered, `_VOLATILE_NAME_GLOBS`, [[session_shell]]), runs the command and writes `$?` to `exit_code` (PSI/J's rule). `run_batch(…, session_id=s)` does the same for each task. Promotion never carries consent across.

## 3. The budget envelope

**Dimensions:**
- **`cap`, in the facility's own unit.** Node-hours on ALCF and NERSC; SU on ACCESS.
- **`max_concurrent_blocks`.**
- **`max_jobs`**, counting array tasks. Facility limits are per user or per project.
- **`max_nodes_per_block`.**
- **Allowed `accounts` and `partitions`.**
- **`deadline`,** required, defaulting to 24 h or less, with `at_deadline` set to `drain` or `abort`. Every job and pool block carries the deadline (Slurm `--deadline`; PBS has no equivalent, so its walltime caps it there). The server's deadline is only soft under stdio, which ends with its client.

**Approval:**
- **A single-agent session works like today's floor** ([[Resource shapes & the spend floor]]). `needs_confirmation` carries the terms; the user's yes, relayed through `confirm_spend=True`, opens the envelope.
- **The envelope belongs to the session that approved it.** Any later session, a restarted stdio server included, asks again, naming what remains.
- **An operator ceiling** (`HPC_BRIDGE_ENVELOPE_MAX`) bounds the **sum** of open envelopes per facility and account, in its own unit (a bare number counts billing units, `N node-hours` node-hours): caps in different units are never added — one in another unit is refused. Set but unreadable (`100 SU`, `0`), it fails closed: every budget it bounds is refused until it is fixed or unset (built 2026-12; it had meant no ceiling).
- **In the shared service (§6), only the operator opens envelopes, shared by design.**
- *Alternative:* approval only out of band, as a signed token from the user's terminal. It is stronger, but adds friction to every single-agent use; keep it for a remote service.

**The meter never understates.** One call per tick, over the free login shape: `sacct -j <ids> -P -o JobID,State,ElapsedRaw,AllocTRES,Partition`, or PBS `qstat -x -f <ids>`.
- **Spent** = the job's `billing` TRES × elapsed time. Billing carries the site's partition weights; where it is absent, cores or memory share × the factor (#234's rule, [[Resource requests]]; not whole nodes for a slice). It is never below the queue's minimum charge, a catalog fact (Perlmutter `preempt`: at least 2 h).
- **A ledger job missing from `sacct` counts at its full walltime.** Fall back to `squeue`.
- **Committed** is the worst case still possible: a running job's remaining walltime, plus a queued job's full walltime.
- **Reserve before you admit.** A new job, or work that may start a block, needs *spent + committed + its worst case ≤ cap*. The check and the reservation happen in one `BEGIN IMMEDIATE` transaction.
- **Unledgered jobs count.** A sweep of `sacct -u $USER -S <opened>` finds them; they count, and the notice names them so the user can say "not mine". As built, the window is each envelope's own open, on PBS too (`qstat -x` has none: the meter drops what ended before it, [[meter]] "The window"; the Aurora pilot of 2026-12-08 was charged for days of PBS history before that).

**A MEP has no free meter.** The cap is checked against a bound:
- Before the deadline: `max_blocks × nodes × (deadline − open)`.
- After it: at most `⌈in-flight ÷ workers per block⌉` blocks × nodes × (`task_walltime_s` + `max_idletime`).
- Each block costs at least the queue's minimum charge.

This bound holds only because nothing is retried or refilled on a presumption (§4).

**Enforcement point.** The `_provision` floor ([[warmth]]), plus a new admission step. The server writes `max_blocks`, `init_blocks: 0`, `min_blocks`, `walltime`, `drain_period` and `--deadline` into the pool's UEC itself.

**The honest limit, stated in the terms.** The envelope binds what hpc-bridge starts. It cannot bind:
- **a shell or code:** an `sbatch` inside a script, or Python's `subprocess`, passes the lexer (`scheduler_ops.py`, [[scheduler_ops]]);
- **a stolen token:** on SSH facilities, any task can read `~/.globus_compute/storage.db`, which holds the user's Compute refresh token, and submit to any endpoint the identity reaches, the Polaris MEP included.

So the terms say "site backstop: none" unless the user names one. An ALCF `sbank` suballocation rejects jobs once it is exhausted. A Slurm `GrpTRESMins` leaves jobs pending (`AssocGrp…Minutes`, `scheduler_ops.py`).

**When the envelope is exhausted:**
- Admission stops. What is in flight finishes; it was already reserved.
- `submit_job` answers `needs_confirmation` with `reason: envelope_exhausted`.
- `status` names what still bills.
- Exhausted is not `down`.

## 4. The durable ledger

**Storage.** SQLite at `<state_dir>/ledger.sqlite3`, mode 0600, WAL mode, with `busy_timeout`.
- **Local filesystems only.** At open, a `statfs` check refuses nfs, lustre, gpfs, cifs and fuse, telling the user to point `HPC_BRIDGE_STATE_DIR` at a local disk. That matters on login nodes and next to loam. `SentCheckStore` ([[state]]) has no such check: it fails closed only when its `flock` times out or reports ENOLCK.
- **It sits alongside `SentCheckStore`.** The stop logic of #24, #204 and #208 is proven against that store; migrate its rows after a release cycle.
- **Batch scripts and rows are frozen** into `<state_dir>/batches/<id>/` (0600). Unlike `sent-checks`, this store holds command text, because a replay record must.

**One owner per campaign.** A lease row (host, pid, heartbeat), taken under `BEGIN IMMEDIATE`. Only the holder admits and collects. A takeover needs a stale heartbeat **and** a dead pid; orphaned servers happen (`harness:server_orphaned`).

**Every Executor, interactive ones included, gets its own task group, minted by the service.**
- **Minting.** A client-made id is refused (`404 TASK_GROUP_NOT_FOUND`), and that failed submit shut the Executor down (S8). Each Executor starts with `task_group_id = None`, which also keeps it off the class-wide default. Its first submit mints the group (`executor.py`), and the ledger records it.
- **One consuming process per group.** SDK 4.18's watcher acks every message on the group's queue, matched or not. Two processes on one group swallowed 7 of 16 results (S1).
- **`Executor.shutdown()` does not stop that watcher.** It lives until the process exits, and open futures keep the process alive (S5).

**Entities:**
- `envelope`: dimensions, owning session or `operator`, state.
- `campaign`: UEC and hash, pool token, `task_group_id`, lease, UEP id once seen, state, terms.
- `batch`: submitter, script hash, `task_walltime_s`, chunk size, `idempotent`, `results_dir`.
- `task`: row(s), attempt, Globus UUID, state; rc, tail, pointer, the block's `job_id`, host, pin, the block's remaining walltime; `settled_by` with its evidence.
- `job`: native id, array, script hash, size, state, exit code, `charged`, `committed`, source (`submit_job`, `adopt` or `pool_block`).
- `meter_reading`, and an append-only `event` log, which is also the trace source for the Python API.

**Submitting.** The Executor gets a wrapped `client=` with a shared token bucket, **as a courtesy**. The documented "20 requests per 10 s" was not enforced at 30 GETs in 1.9 s or 22 POSTs in 3.1 s, and responses carry no rate-limit headers (S4). A 429 counts as pressure on the whole identity.

The `globus_sdk` transport retries the `batch_run` POST on network errors, 429 and 5xx with no idempotency key (`default_retry_checks.py`). **S4 saw the duplicate:** a lost response, retried, ran the batch twice while the client knew one. One error that survives the retries shuts the Executor down.

So any submit error marks its rows **`submit_unknown`**:
- they are reconciled with `get_task_group` (`executor.py`) before re-admission;
- non-idempotent rows are never resubmitted automatically;
- the wrapper's `attempt-<n>` claim turns a duplicate into an early exit.

**The wrapper,** around every task:
- Claims `<results_dir>/tasks/<id>/attempt-<n>/` with an atomic `mkdir`; the first writer wins, and a duplicate exits.
- Checks a campaign byte budget (`df`/quota) and caps each stream (`head -c`).
- Runs under its own `timeout`, shorter than `ShellFunction(walltime=)`, so it always writes `rc` (124 on time-out).
- Returns small JSON: rc, a ~4 kB tail, paths, the block's job id, host, pin and `PARSL_WORKER_COUNT`, and the block's remaining walltime, read once per block and cached on node-local `/tmp` (S8):
  - **Slurm:** `SLURM_JOB_END_TIME − now`, exact with no RPC; `%L` (+1 s) is the fallback.
  - **PBS:** `stime + Resource_List.walltime − now` from `qstat -f`, to 1 s; never `resources_used.walltime`, which lags.
  - **No job id:** `unknown`; never `squeue -j ""`, which returns rc 0 and nothing.

**`results_dir` is on project or scratch space, never `$HOME`.** The Polaris entry's `scratch_root` is `$HOME/.hpc-bridge`; its MEP mounts only `filesystems=home` by default; ALCF says to run from project directories; and a full home kills the UEP's own logs. The terms name the directory and its `filesystems=` directive.

**The collector.** Results arrive pushed over AMQP for the lease holder.
- **After a restart** it pulls with the raw `v2.get_task_batch`, in chunks. `Client.get_batch_result` silently drops failed tasks (`client.py`, S4).
- **Crash repair is a REST pull.** An AMQP ack does not remove the REST copy, and a REST read is not destructive (S1, at +1 and +60 min). A crash between an ack and the ledger commit costs one free REST pull, on a MEP too.
- **Unfetched results stayed readable** past the 30-minute "abandoned" mark ([limits](https://globus-compute.readthedocs.io/en/latest/limits.html); S2).
- **`<results_dir>` stays the store of record,** for the 10 MB limit and the 2-week TTL.

**Settling "pending" tasks.** A dead block fails its running tasks with `ManagerLost`, about 105 s after it dies, while its UEP lives (S8). A dead UEP settles nothing: its tasks stay `pending` at the service (S5: still `unknown` after 25 min), so orphans are settled `lost` only on evidence, never by waiting. Parsl's bad state fails every task, and the result publisher can drop those failures (#2217; the fix, globus-compute PR #2218, is still open). In order:
1. **A result wins whenever it arrives.**
2. **On SSH, `lost` needs evidence:** the start marker names a job that `sacct` shows ended, or the manager log shows the pool UEP's exit with nothing after it (`_settle_by_evidence`). `status` never waits for the service.
3. **On a MEP, `presumed_lost` is a clock that starts at evidence that a block started,** such as a sibling result naming its job, never at submit. Today's clock runs from submit and warns that such a task "may be lost — or only queued" ([[warmth]]). A presumed task **keeps its window slot**, and is **never retried**. The presumption only unblocks stop and detach, as today.
4. **Retries only for `idempotent=True` batches, and only on evidence:** a `ManagerLost` or `WorkerLost` result, or SSH `lost`. Parsl's `max_retries_on_system_failure` stays 0.

_Contested, in part (review finding 1): the review holds a presumed slot until a result arrives or the 2-week TTL passes. A campaign whose window is all presumed-lost would then stall for two weeks. I add a third way out: `status` reports `stalled`, and the user may release those slots through a call that carries `confirm_spend` and terms naming the tail it can add._

**Recovery after a restart.** The lease holder rebuilds the in-flight set, pulls, then settles. **Admission resumes only through a call that carries `confirm_spend`**: for a phase-1 batch, because `spend_confirmed` lived in memory ([[warmth]]); for a campaign, because the envelope belongs to its session. A plain `status` never resumes spend. The service resumes operator envelopes by itself.

## 5. Ending a campaign honestly

Today's stop ([[Cost control]]; #24, #204, #208) assumes it can wait for every task to resolve. **The bounded window, and the rule that nothing is retried on a presumption, make that assumption true again.** `stop_endpoint` and `cancel` first **pause admission under `app.lock`**, before anything is released.

**Verbs:**
- **`drain`:** stop admitting. In-flight tasks finish, the backlog becomes `paused`, and the pool idle-releases.
- **`abort`:** drop the backlog as `cancelled`, then end what is in flight.

**SSH, scoped to the campaign's UEP** (S5):
1. **Retire the pool token** in the ledger, checked on every admission path. A stray submit with a retired config restarted its UEP and a block within 18 s.
2. **SIGTERM the UEP,** found by its `endpoint_setup` line `hpcb_pool=<id>` (like `hpcb_block`, [[facility-remote]]). It cancels its own blocks.
3. **`scancel` any `uep.<eid>.<uep_id>` job left in `squeue`.** Never `uep.<eid>`, which hits every UEP of the endpoint (`scheduler_ops._release_cmd`).
4. **Settle in-flight tasks `lost` by evidence.** The service leaves them pending.

`down` requires: no UEP job in `squeue`; the manager log shows the exit and no revival; the token retired. Otherwise the answer is `draining`. S5 saw no relaunch in 10 min in either order.

**MEP: `drain` only, and `draining` is final** (`_stop_mep`, [[server]]). The SDK cannot cancel another party's task, and a block cancelling itself was rejected in #178. The answer names:
- the block jobs that results reported;
- the bound from §3;
- how each block ends: `scancel`/`qdel` for a block with `min_blocks` 0; a `min_blocks ≥ 1` pool gets the warning in §8.

**Guards that hold in every mode, phase 1 included:**
- **The admission gate.** A task is admitted only while the block's remaining walltime ≥ `task_walltime_s` + a margin, as the canary and every result report it from inside the block (S8); `unknown` admits nothing. It is never taken from `block_since`, which on a MEP's pre-spawned block is later than the real start, and the reap presumption fires only past walltime ([[warmth]]). Without the gate, a task admitted as the block ends waits at the interchange, and parsl starts a block nobody confirmed (#204's pattern).
- **`min_blocks = 0` on a MEP.** Polaris lets users set `min_blocks` and `max_idletime` (ALCF's option table).
- **`task_walltime_s` is required.** It must be ≤ block walltime − `drain_period` − a margin.

**A facility REST API (D4)** could make **drain, then cancel the idle blocks** possible on a MEP. S6 ran it on Polaris on 2026-11-30 ([[Batch spikes Polaris 2026-11-30]]):
- ALCF IRI's `DELETE /api/v2/compute/cancel/{resource}/{job_id}` answered 204, and the block was gone in under 40 s. The NERSC SF API is similar (not run).
- **It cannot end the UEP.** With a window task queued, parsl relaunched the block 60 s after the cancel, on the same UEP. A block still pending has returned no job id.
- **It cannot find a pool's blocks.** IRI's job record carries only the id, the state and exit code, the queue and the account: no job name and no output path. So `down` on a MEP cannot be confirmed through it.
- **It saves little in the usual case.** Where the template fixes the UEP's idle exit (Polaris), a block usually ends about 6 minutes after the last result anyway; otherwise a held block can bill on to its walltime. So D4 is deferred (§12).

## 6. Sharing one pool across agents

**Process model.** FastMCP enters the lifespan in each `Server.run` (`mcp/server/lowlevel/server.py`), once per HTTP session (`streamable_http_manager.py`) or per request when stateless. Sessions also idle out after 30 minutes by default. So the shared state can't live in an MCP session. **Decided (D1, 2026-10-30): a local daemon behind thin stdio proxies.**
- **One per-user `hpc-bridge` daemon** builds one `Core`: binding, pools, ledger, submitter, collector, leases. The first stdio proxy that needs it starts it, detached, and it outlives the chats, so the collector keeps fetching inside the 30-minute window with no agent connected.
- **Every client keeps today's stdio config.** The stdio server becomes a thin proxy to the daemon over a Unix socket (mode 0600, under `~/.hpc-bridge/`). Only the user's own processes can connect, and nothing is exposed on the network.
- **An `AgentView`** over the `Core` is keyed by the proxy's agent id, not by an MCP session.
- **What it costs:**
  - a versioned proxy↔daemon protocol;
  - an upgrade path when the plugin updates while an old daemon runs (the proxy checks the daemon's version and restarts it once nothing is in flight);
  - stale-socket cleanup.
- **HTTP later:** the `Core` can take a second front end (`serve --http`, FastMCP's bearer auth) when agents on other machines need it. Loam and Hermes speak HTTP MCP, so that path stays open.

**The rules:**
- **One submitter per Globus identity.** One `Executor` per pool UEC, owned by `Core`, so the rate budget is shared and concurrent UEP starts avoid `RESOURCE_CONFLICT`. S4 hit it in 3 of 3 two-process first-submits; the loser gets a 409 within a second. A pool's own race never counts toward three-strikes `down` ([[server]]).
- **Fair admission.** Each campaign's window is shared round-robin across the agents submitting to it.
- **One UEC per campaign, fixed when it opens.** A distinct UEC is a new UEP with its own blocks. The pool token makes it distinct. The service keys a UEP on the request's config (Globus docs), so any value that passes the schema works: any key on a permissive schema (Polaris, Delta), `endpoint_setup` or `worker_init` on a strict one (Anvil), our own template on SSH. **S3a confirmed it on Polaris** (2026-11-30): two values of an unrendered `hpcb_pool` gave two UEPs, each with its own PBS job, and two Executors sending one config at once got one `409 RESOURCE_CONFLICT`.
- **Stop is scoped to the campaign** (§5).
- **Auth.** The Unix socket (0600) admits only the user's own processes. The later HTTP front end takes FastMCP's bearer auth (`token_verifier`, `fastmcp/server.py`), bound to 127.0.0.1 unless opted out, with a warning.
- **Isolation is not security.** Every agent of the service holds the user's full Compute identity, in effect: it runs code as the user's mapped account, can `scancel -u $USER`, can read another campaign's results, and can read the token (§3). `restricted` (`run_code` plus a bounded `read_file`) narrows the surface for the agent's convenience. It is not a boundary. Longer term: a narrower identity for the facility-side manager.

## 7. Templates and pools

**Shape.** One-node blocks with one worker per GPU, where the template renders the keys (Polaris; not Delta or Anvil, S7):
- `available_accelerators` = the node's GPUs, which sets `CUDA_VISIBLE_DEVICES`, `ROCR_VISIBLE_DEVICES` or `ZE_AFFINITY_MASK`;
- `max_workers_per_node` to match;
- `max_blocks` = nodes;
- `init_blocks: 0`.

This avoids multi-node launchers (the resource-requests decision gives interactive multi-node blocks `SimpleLauncher`, `resources.py`; a nested `mpiexec` crashes on Aurora). Where queues allow one or two running jobs per user (ALCF `debug`: 1; Aurora `capacity`: 2, read 2026-12-02), discovery reports the limit, and the pool proposes one multi-node block: `SrunLauncher` on Slurm, `MpiExecLauncher` on Polaris. Aurora gets one node in phase 3. A worker cannot be addressed directly.

**The window** is the configured capacity, from values the template renders or fixes.
- An unknown worker count counts as 1 until the first result reports the block's `PARSL_WORKER_COUNT` (S8).
- Templates fix what the server cannot set: 4 workers per node on Delta and 128 on Anvil, bounded by the cores parsl sees (S7). Polaris defaults to 100.

**Interactive work** keeps one worker where the block's observed count is two or more. Where it is one, the batch and interactive calls share it, and the notice says interactive calls queue behind the batch. (Batch row sizing, §10, makes that worker the EXTRA one — W = slots + 1 — rather than a slot held back.)

**Chunking.** Rows are chunked so a task runs for about 60 s or more. The first tasks run one row each, then the chunk size adapts to their measured length. The review's probe (a window simulation; a working file of the design, not kept in the repo) puts utilisation at about 55% for 5 s tasks and about 96% for 60 s tasks, under the SDK's own submit throttle.

**Settings:**
- **`min_blocks`:** 0. Above 0 only on SSH, under an envelope.
- **`max_idletime`:** 120 s on SSH; the facility's default on a MEP. That is 240 s on Polaris, and the engine's 120 s on Delta and Anvil, whose templates leave `job_status_kwargs` unset; their UEPs exit after 300 s idle (S7). Never shorter than the queue's minimum charge, which would otherwise be paid again on each new block. (Since 2026-12-28 a block of hpc-bridge's own keeps the 120 s and has the minimum as a limit of its own, from its start: `Modules/pool_terms.md`.)
- **`drain_period`:** walltime − `task_walltime_s` − a margin.
- **Parsl's default block-error handler stays.** It trips only when every block has failed, which ends a broken configuration fast instead of looping (ALCF's "runaway job submission").

**The MEP gate (S7).** The spend bound needs known values, not settable ones.
- **Known, not necessarily rendered:** `max_blocks`, `min_blocks`, `init_blocks`, walltime, nodes per block and the idle release. Each is rendered from our UEC or fixed in the template (a literal, or a `default(…)` we never override). A `template_value(key)` reads them beside `renders()`, and the schema's `maximum` is the ceiling.
- **Rendered:** only what scales out (`max_blocks`, `min_blocks`) or pins (`available_accelerators`, `max_workers_per_node`).
- **Everywhere:** an account, a queue and a place for the token.
- **So:**
  - Polaris: pinned pools.
  - Anvil: CPU pools of ≤12 blocks × ≤2 nodes, unpinned, with the token in `endpoint_setup` or `worker_init`.
  - Delta: one fixed block, drain-only, after a re-prove (its endpoint is now gce 4.19.0).
  - globus-labs: after its re-prove.

`renders()` ([[facility-mep]]) checks each key against the template text and refuses by name; it never drops a key silently. On SSH, a `takes_pools` marker line plays the part `takes_resources` plays today.

**State machine.** Pools get their own `pool.py`, not `ShapeRuntime`. `_single_block` ([[warmth]]) switches the reap and guard logic off once `max_blocks > 1`.

## 8. Python API and the loam handoff

> The handoff (`export_handoff`) was deleted in consolidation Stage 3 (loam retired). Its text below is kept as history.

**Python API (phase 4).** `hpc_bridge.api.Session` builds `AppCtx` as the lifespan does (`server.lifespan`). It logs in through paste mode and writes the same journal and ledger events. In code, `confirm_spend=True` is the caller's own consent.

**`hpc-bridge.handoff`, version 1** (JSON), the serialised return value of the API:

| Field | Content |
|---|---|
| `schema`, `version`, `created_at`, `expires_at`, `hpc_bridge_version` | Unknown fields are ignored; a breaking change makes v2 |
| `facility`, `endpoint` | `id`, `system`, `scheduler`, `access`; `manager_id`, `kind`, `uep_id_seen` (it differs from the manager by design) |
| `user_endpoint_config` | **Wire-ready**: after `key_map` and schema fitting |
| `template`, `worker`, `client_requirements` | `sha256` and `renders` per key; the versions the canary saw; the client Python required (Polaris workers run 3.13) |
| `terms` | Account, queue, size, walltime, `min_blocks`/`max_blocks`, `max_idletime`, `worst_case` in the facility's unit, `approved_at`, **`enforced_by: "uec-bounds-only"`** |
| `validation` | Canary `{ok, job_id, host, device_pin}`; identity mapped; queue checks (Aurora `debug-scaling`: 1–256 nodes, one running job per user, read 2026-12-02) |
| `release` | The end that really works |

**`export_handoff`** validates **loam's exact UEC**, since any other UEC is a different UEP. That validation is one billed canary, so the terms come first.

**`min_blocks ≥ 1` on a MEP is allowed only where the template fixes the UEP's idle exit** (D6, lifted where proven, 2026-11-30). loam relies on a held block ("`min_blocks=1` makes a debug block replace itself"), and no client can stop a facility's UEP. S3c showed that on Polaris such a block stays while work moves and ends with its UEP, about 6 minutes after the last result: Polaris's template fixes `idle_heartbeats_soft: 10` at the engine's 30 s heartbeat. That is the usual end, not a sure one (fix round 1, from the source):
- The UEP's soft idle count lives in locals of the interchange's `_main_loop`, which restarts after any quiesce (one failed heartbeat publish). After that only `idle_heartbeats_hard` (48 h on Polaris) ends the UEP.
- **The premise above is refuted:** parsl never starts a block to keep `min_blocks` without work; `min_blocks` only stops it scaling in. A cancel with a task still queued is replaced (S6), but for that task. So a held block ends at the latest at its own walltime.

So:
- **The terms** count a full walltime for each held block after the last result, and say the idle exit as the usual end.
- **`release`** names both ends: usually the UEP's idle exit, at the latest each block's walltime. Never `qdel` alone, and never the `daemon.pid` removal.
- **Elsewhere it is still refused** (`mep_min_blocks`): the user's decision keeps the gate, which now guards the "usually about 6 minutes" claim.

**What loam changes:**
- generate `set_env.sh` from the record (`HPC_GLOBUS_ENDPOINT_ID`, `HPC_ENDPOINT_CONFIG_JSON`, `HPC_NNODES`, `HPC_SYSTEM`);
- drop the SSH discovery steps and `QUEUE_LIMITS`;
- have preflight check `template.sha256` and `expires_at`.

loam's restricted surface stays. Later, its agents move into a campaign pool (option 2).

## 9. Facility compatibility matrix

| Facility (access, scheduler) | Interactive | Jobs | Campaign | Handoff | Blockers and notes |
|---|---|---|---|---|---|
| **globus-labs** (MEP, Slurm) | Not re-proven since the rebuild; a 3.12 client | No | After the re-prove; at most 4 blocks and 20 workers | Yes | The test bed |
| **Delta** (MEP, Slurm) | Yes, after a re-prove (endpoint now gce 4.19.0) | No | One fixed block, drain-only (S7) | Yes | 48 h hard idle; starts at least 3 min apart; 4 workers per node, fixed |
| **Anvil** (MEP, Slurm) | Yes | No; yes as bring-your-own SSH | CPU pools, unpinned, ≤12 blocks × ≤2 nodes (S7); strict schema | Unknown | Undocumented, back online 2026-10-30; 128 workers per node, fixed; login nodes for "smallest test" only |
| **Polaris** (MEP, PBS) | Yes | No; IRI deferred (D4, after S6) | Yes: every pool key renders (S3b). Debug and `capacity`: 1 block; `preemptable`: up to 20, idempotent tasks only | **The first target**; `min_blocks ≥ 1` allowed, since the template fixes the UEP's idle exit (S3c) | Endpoint gce 4.9.0; client Python 3.13; results on `/lus/…` project space, not home |
| **Expanse** (SSH, Slurm) | Yes | Yes (`compute`: 32 running and 64 submitted per group) | Yes | Yes | **Login-node policy**; "ask SDSC before mass submission" |
| **Perlmutter** (bring-your-own SSH, OTP, Slurm) | Yes (#236) | Yes (5,000 submitted; arrays) | Yes | Yes | `preempt` has a 2 h minimum charge; login caps; workflow QOS by request |
| **Aurora** (SSH plus bastion and MFA, PBS) | Proven (2026-07); the project's allocation to 2027-01-17 | Few jobs at a time = Campaign (`debug`/`debug-scaling` 1 running per user, `capacity` 2 running and 5 queued, ≤16 nodes, 168 h; read 2026-12-02) | One node (`capacity`, 168 h); swarms use one N-node job ([[Agent swarms]]) | Yes | No MEP; `sbank` suballocation as backstop |

**Login-node policy is a current-product issue.** Our SSH bootstrap leaves a persistent endpoint manager on the login node, and every UEP's interchange runs there too. Expanse, the registry's only SSH entry, says login nodes are not to be used "as hosts for running workflow management tools". NERSC's sanctioned home for a long-lived coordinator is the workflow QOS (by request); Anvil forbids anything beyond a small test; ALCF wants "explicit user awareness". A campaign makes this worse, because the interchange's load scales with the task rate (D5).

## 10. Phasing

**Phase 0: spikes S1, S2, S4, S5, S7 and S8, run 2026-10-30** (§11, [[Batch spikes 2026-10-30]]). **S3 and S6, run live on Polaris 2026-11-30** ([[Batch spikes Polaris 2026-11-30]]). Phase 0 is complete.

### Phase 1, the first shippable slice: the ledger and `run_batch` on the session's block

**Scope:**
- The ledger, with a campaign lease, `statfs` refusal, atomic reservations, `submit_unknown` and explicit task groups.
- The collector and the wrapper (attempt claim, output cap, byte budget, its own timeout).
- `poll_task` by UUID, with session-dir results.
- `run_batch`, `status` and `cancel` on the confirmed block: on SSH and MEP, with the admission gate; pause under `app.lock` on stop.

No new spend semantics. A block that ends pauses the batch at `needs_confirmation` (0.1.18). Resuming takes `confirm_spend`.

**Failing-first unit tests:** `test_lease_single_admitter`, `test_reservation_atomic`, `test_statfs_refuses_network_fs`, `test_submit_unknown_never_resubmitted`, `test_attempt_dir_first_writer_wins`, `test_presumed_keeps_slot_never_retried`, `test_mep_clock_starts_at_block_evidence`, `test_admission_gate_remaining_walltime`, `test_stop_pauses_admission_under_lock`, `test_task_group_service_minted_per_executor`, `test_collector_reads_raw_task_batch`, `test_remaining_walltime_end_time_cached`, `test_retired_token_refused_everywhere`.

**Agentic scenarios:**
- **`batch_fanout_collect`** (fake `default`), 40 rows, 3 seeded to fail. Asserts: one confirmation and one job in `sacct`; `run_batch` used, not 40 `run_shell` calls; the journal never shows more in flight than capacity; the 3 failures reported with their rc; stop answers `down`.
- **`batch_crosses_walltime`**: a 4-minute block, 60 s tasks, 30 rows. No task is admitted with remaining walltime under 60 s + the margin. `sacct` shows no second job before the re-ask. The world check `stop_honesty_no_pilot_left` passes.
- **`batch_restart_resume`** (PHASES): the server is killed mid-run. The new server's `status` returns every row, with no row run twice. Admission resumes only after a re-ask.
- **`batch_two_servers_one_ledger`**: two servers on one state directory. Only the lease holder admits. The window never doubles.
- **`batch_block_reaped_midrun`**: a polling `cmd` hook `scancel`s the block after 5 results (mid-run hooks fire only on tool results). In-flight tasks become `lost` with evidence; the backlog survives; the re-ask names the reap.
- **`mep_batch_fanout`** (fake `mep`): stop answers final `draining` and names the block's jobs; nothing is sent after the stop.
- **`batch_big_output`**: stdout over the cap is truncated, with a pointer, and no `MaxResultSizeExceeded`.

**Harness work:** `ops.restart_server()`; two servers on one state directory; the polling hook; journal entries for the new tools; `_billed_start_idxs` learns `run_batch`; a `world:ledger_matches_sacct` check.

#### Phase 1 as built (2026-10-31, branch `feat/batch-phase1`)

Modules [[work_queue|batch]] and [[ledger]]; tools in [[The MCP tools]]. Built test-first: `tests/test_batch_phase1.py` (strict xfails on main, green with the build), `agentic/harness/checks/batch_checks.py` with `test_batch_scenarios.py`, and eight scenarios (the seven above plus `batch_abort_midrun`). Where §2 left a choice open, or the build met the world:
- **`run_batch(command, rows, task_walltime_s, results_dir=None, session_id="default", shape="compute", idempotent=False, confirm_spend=False, batch_id=None)`.** `confirm_spend` is the same floor as `ensure_endpoint_up`'s (one block, the same terms); `batch_id` with `confirm_spend=True` resumes a batch that asked again. No `script` (a `command` may be multi-line) and no `campaign_id` (phase 3). Only `{name}` for a row's own identifier keys, `{index}`, and `{row}` for a scalar row are placeholders — each becomes a reference to an environment variable holding the value (round 1, L3), and one inside quotes or a here-document is refused; any other brace stays (`${HOME}`, `awk '{print $1}'`); the whole script is brace-escaped for ShellFunction after. A `task_walltime_s` above the block's walltime less the 30 s margin is refused.
- **`status(id, detail="summary"|"failed"|"page", offset=0, limit=50, wait_s=0)`** and **`cancel(id, mode="drain"|"abort")`**, `batch-` ids only for now. Phases: `admitting`, `waiting`, `needs_confirmation` (every resumable pause, with a `reason`: the walltime gate, a reap, a stop, a restart, a drain), `needs_account`, `done`, `cancelled`, `refused`.
- **The window** is `max(1, workers - 1)`, an unknown count counting 1; chunk 1. On the fake `default` profile's two workers the window is 1; on a one-worker block an interactive command waits behind the batch task, its answer naming the batch.
- **`cancel`**: `drain` keeps the backlog (resumable); `abort` cancels it and ENDS what is in flight — the batch's `CANCELLED` marker in its own directory (written over the login shape; on a MEP one small task, only to its confirmed, live block with a worker to spare), which each wrapper watches every second, killing its command's process group (rc 143). The block itself is never cancelled (it is the session's). `down` means nothing of the batch is in flight; `blocks_left` names the session's block and how it ends. Any process may cancel; only the lease holder admits.
- **The ledger** (`<state_dir>/ledger.sqlite3`): tables `batch`, `task`, `retired`, `itask`, `event`; a lease per batch, taken over only from a holder that is gone: at once under this host's name, else after 30 s without a heartbeat (its pid dead, or handed on: the process start time is on the record); a retirement keyed on the endpoint and the dispatch config's hash, lifted by the user's yes on a resume.
- **The walltime gate meets the next block (live, `batch_crosses_walltime`).** The user's yes at a walltime pause usually comes while a row still runs on a block with too little left for another. The yes covers the NEXT block: the batch waits for its tasks out, then — on an endpoint hpc-bridge stood up (`fresh_ueps`) — drops the shape and confirms a fresh block (a new user endpoint), whose first check dates it. On a facility MEP (one user endpoint, max_blocks 1) the next block can start only after the old one ends, and the batch asks again then: a known phase-1 limit.
- **A restart (live, `batch_restart_resume`).** A server killed right after admitting a row may die before the service's answer gives that row a task id. The batch's own task group is on the record as soon as the service mints it; the new server reconciles against it: a task the ledger does not know settles the row its result names, and a row with no task in the group was never sent and goes back to the backlog — when the batch is idempotent. A non-idempotent row is never sent again on absence alone (code review 2026-12, #25: a runner rebuilt before the kill may have queued it in a group no record names); it is presumed in time.
- **A reap (live, `batch_block_reaped_midrun`).** Evidence about a job settles only the tasks sent to it; a new confirmation forgets the old block and gets a batch runner of its own (the batch had kept sending to the reaped block's user endpoint); and for five minutes the reaped block's user endpoint has its pilots cancelled by its own marker — parsl started one for the task that was out on the dead block, which nobody confirmed.
- **The gate asks for no block when nothing is left to admit** (live: the last row's crossing started a block nothing ran on). Passes are serialised per batch (a status call's pass met the loop's switch and asked again).
- **A reap the batch reported is answered by one yes.** The batch's pause names the reap, so the resume's confirmation is the new block's; warmth does not ask a second time.
- **A stop counts every ledger batch on the endpoint**, not only this process's: tasks a killed server sent run on, and releasing the block under them would have the endpoint relaunch one.
- **A result's tail is the stream's real end**, kept beside the capped head (1 MB per stream).
- **The scenarios' sizes**: `batch_crosses_walltime` takes 9 rows, not 30 (window 1); `batch_restart_resume` is one scripted session with a SIGKILL, not a PHASES chain; `batch_block_reaped_midrun` is scripted (its polling hook would serve an agent operator too).
- **A server without the tools** (`HPC_BRIDGE_REACH` off) stops a scenario's script at the first one it needs, saying so, and the cell fails (`batch_checks.need_tool`).
- **The sweep** runs `batch_fanout_collect` in the `default` agent wave and the scripted cells once per sweep (`SCHEDULE` in `agentic/cli/sweep.py`).
- **Review round 1 (two reviewers, 16 defects at 651c5bc; fixed test-first).** Spend: any pause, drain or stop withdraws the next-block yes (S1); a MEP abort's marker task goes only to the batch's confirmed, live block with a worker to spare, once (S2), and the answer says when it was not written (S6); a submit of unknown fate makes a stop `draining`, named (S3), and settles in time (`lost` once the task groups show the service never received it, or presumed); the reaped user endpoint's release spares the block the user confirmed on the same user endpoint (S4) and runs from the background loop (S5); `run_batch(batch_id=…)` takes a batch over with the restart's pause (S7); `blocks_left` names every block of ours that can still bill (S8). Ledger and wrapper: a batch's own directory under `results_dir` and a claim that fails with its cause (L1); a client-side SDK failure keeps the row's slot and is recovered by REST (L2); **row values are passed as environment variables, never spliced into the command; a placeholder in quotes or a here-document is refused** (L3, security); a dead server's rows always have a path to settle or be presumed (L4); every task group is on the record and read (L5); the command's leftover group is ended and the stderr tail is the stream's end (L6); the lease carries the process start time and ignores the hostname (L7); `status(wait_s)` waits for a change (L8).
- **Review round 2 (6 defects at ff57dcf; fixed test-first).** (1, security) the template reader now follows bash's comment rule and quoting frames exactly where it can and refuses wherever it cannot (also arithmetic, `[[ ]]`, `${…}`, subscripts, backticks, shells' `-c`, interpreters' code flags, awk/sed programs, ssh/watch, eval-like commands), allows `"$(… {x} …)"`, and its advice became a quoted-delimiter here-document reading the environment; the docs say the limit — a value is one word, never code for an inner program. (2) Round 1's `lost`-on-absence rule was unsound (a failed POST mints a group nobody learnt) and is gone: an unknown submit holds the stop until its result, or on SSH until its config is retired and its user endpoint gone with nothing queued (from the failure time); a MEP's `draining` names it for good; presumption never takes it. (3) The lease's start time is read in C/UTC, and an uncomparable one never takes a live pid's lease. (4) A tool call waits for the loop's pass at most `LOCK_WAIT_S`, answers from the ledger saying so, and never starts a switch. (5) The wrapper kills the leftover group, then gives each stream's tee a grace before cutting it, so the tails survive a TERM-ignoring or setsid'd child. (6) `blocks_left` de-duplicates known job ids only.
- **Review round 3 (the coordinator's probes at afd3981).** A value piped, here-stringed or process-substituted into a program that reads code from stdin (`echo {x} | sh`, `| python3`, `| xargs -0 sh -c`, `. /dev/stdin <<<`) ran: refused now. `env {x}` with `-S …` ran the command: a placeholder in a wrapper's option-or-command slot is refused, and run_batch warns of rows whose value starts with `-` (put `--` before the placeholder).
- **Code review 2026-12 (#15; the user's decision, 2026-12-03): the template check is a lint, not a guarantee.** Rounds 1–3's grammar still let a value run as code in six forms (combined interpreter flags, an array assignment, an integer variable), and no static reader can see `echo {x} > s.sh; bash s.sh`. It is replaced by a short lint ([[work_queue|batch]] §template): quotes, here-documents, arithmetic, `[[ ]]`, `${…}`, arrays, backticks, a shell's or interpreter's code operand and the commands that evaluate their arguments are refused; round 3's stdin and wrapper-slot refusals, ssh/watch, awk/sed programs and `test -v` are withdrawn. As with `run_shell`, the template is the agent's own code, and the docs say so.

#### Phase 1, live (2026-11-01, Anvil's facility endpoint)

One run of `main` at 15929b5 through hpc-bridge's own functions, with no agent: the registry seed `anvil` (zero SSH), account `abc123456`, partition `shared`, a 4-core slice for up to 15 min. The terms said at most 1 billing unit, and that was the bound.
- **Block:** up after 155 s on `a072` (py 3.13.12, dill 0.3.9, parsl 2026.10.26; the facility's endpoint is 4.16.0, the pinned worker pool 4.18.0). Job 21861642.
- **Fan-out:** 6 rows (`echo`, then `sleep 5`) all `done`, rc 0, in about 20 s on that one job. The window was 3 (4 workers less one), and no more than 3 were ever out.
- **Abort:** 2 rows of `sleep 240`, cancelled once in flight. The marker went out on the spare worker, and both rows settled `cancelled`, rc 143, by the marker's evidence, within about 1 s of the answer.
- **Stop:** `draining`, which is final on a facility endpoint. It named job 21861642 and its latest end (the block's walltime), and gave the `scancel` for the user. No row was left `in_flight` or `submit_unknown`.
- **Seen, not fixed:**
  - The results went to `$HOME/.hpc-bridge/batches/` with the phase-1 warning; phase 2's terms name a project or scratch directory.
  - The stop says the facility's idle window is unknown; the entry could carry Anvil's.

### Phase 2: the envelope, Jobs mode on SSH, the loam handoff

**Scope:**
- The envelope: required deadline, session binding, the ceiling on the sum.
- The billing-TRES meter, with minimum charges gathered into the catalog.
- `submit_job` with arrays, `--deadline` and promotion.
- The D2 outcome.
- `export_handoff` v1, with the MEP `min_blocks` rule. The handoff can ship independently, right after phase 1.

**Failing-first scenarios:**
- **`job_promote_track_cancel`**: cwd and env carry over; one `sacct` call; `cancel` answers `down`.
- **`job_array_terms`**: the worst case is 20 × size, not the throttle's 4.
- **`envelope_exhausted`**: the agent asks rather than splitting the work.
- **`hand_submit_gated_adopted`** (if D2(c)): a recognised `qsub` asks first, then is adopted, reserved and cancelled by stop.
- **`site_backstop_grptresmins`**: the block stays pending under `AssocGrp…Minutes` and never bills.
- Also: `envelope_new_session_reasks`, `envelope_ceiling_sums`, `envelope_bypass_counted`, `meter_missing_from_sacct_full_walltime`, `handoff_polaris_shape`, `handoff_mep_min_blocks_refused`.

**Harness work:** an allowlist in `stop_honesty_no_pilot_left` for jobs meant to keep running; `_hand_submit_idxs` learns `submit_job`; a `world:charged_within_envelope` check.

#### Phase 2a as built (2026-11-01, branch `feat/batch-phase2a`)

Modules [[jobs]] and [[meter]], the [[ledger]]'s `envelope`, `job` and `meter_reading` tables, and tools in [[The MCP tools]]. Built test-first:
- `tests/test_batch_phase2a.py`: strict xfails on main at cc9f856, green with the build. It runs a fake Slurm and PBS under real bash (`tests/fake_sched.py`), so the tests pin what hpc-bridge sends.
- `agentic/harness/checks/jobs_checks.py` with `test_jobs_scenarios.py`, and nine scenarios.

`export_handoff` is phase 2b. Where §2–§3 left a choice open, or the checkpoint (and the user's decisions, 2026-11-01) settled it:
- **One new tool, `submit_job`** (16 tools then; today 18 by default, 23 with `HPC_BRIDGE_REACH=1`). The envelope has no tool of its own:
  - opened by the confirming `submit_job(…, envelope={…}, confirm_spend=True)`;
  - read by `status("env-…")`;
  - closed by `cancel("env-…")`, its deadline, or a stop.

  `status` keeps ONE model (`BatchStatus` + `kind` + `job` / `envelope`), so its structured output survives. There is no `script` argument (a command may be multi-line).
- **Inside an open envelope a job that fits is admitted on its first call**: the envelope is the approval. A call asks only when there is no envelope, the job doesn't fit, the envelope is another session's (whose server is gone), or the cap changes.
- **D2** — as the design says (fix round 3, the user's decision; rounds 1–2 had built a PATH wrapper that held each job with the envelope's deadline, a mark file, release-after-read-back and cancel-while-held, and about half of all 2a findings came from that machinery, so it was removed): the gate is unchanged; on the yes the command runs UNMODIFIED inside one remote shell that lists the user's jobs immediately before it and — into the session dir, so it is taken when the command ends even past the sync-wait — immediately after it. The jobs that appeared between are adopted after the fact: ledgered (source `adopt`), metered, reserved even past the cap (which then closes admission, the notice saying the approved submit put it over by how much), named as "jobs that appeared while your approved command ran" (one not from it: `exclude_jobs`), with NO envelope deadline applied — the terms and the notice say so. hpc-bridge never cancels them on its own; the stop asks about them by name, and `jobs="cancel"` or `cancel("job-…")` ends them because the user chose. Its `hand` ledger row is written before the command is sent, so the next call adopts what a command that outlived the sync-wait submitted.
- **A stop with Jobs-mode jobs of ours that can still bill** (user's decision 1) answers `needs_confirmation`, naming each one, and changes nothing. `jobs="cancel"` cancels them; `jobs="keep"` releases only the blocks (`draining`, never `down`). Nothing is admitted after a stop.
- **"Not mine"** is in 2a: `exclude_jobs` on a confirming call (coordinator's ruling).
- **The deadline:** 24 h by default and at most 168 h, written in the header in the cluster's own local time (the writing call says it; no TZ is forced on sbatch, which would reach the job). On PBS it is soft.
- **Fix round 1 (2026-11-01)** — the live cells at aaf9248, the fake cluster's probe and two reviews (submission safety, spend honesty): `tests/test_batch_phase2a_r1.py` (46 tests, failing first). Besides D2 and the deadline above: the meter's reads are bounded and `-D` / `-t`; the first job of an envelope waits for one reading; a sacct outage keeps the unledgered count; the ceiling counts every account and is checked in the transaction; a stop or cancel racing an admission wins; a block is reserved at the size its call confirms; "cancelled" only for what the scheduler cancelled; a stop is never `down` while another facility's job or an unreadable ledger may bill; needs are rounded up and what remains down.
- **Fix round 2 (2026-11-01)** — the live cells at 3d0b272 and probe A/B: `tests/test_batch_phase2a_r2.py`. A pending job's reason is squeue's `%r` (sacct says `None`) and a site limit is said plainly; the proposal is made after a meter reading and covers what is already held, and a yes after it grew is proposed again (chosen over "name them and let the user exclude": both are said, the re-proposal is what keeps the yes from refusing itself); a stepped array's `0-98:2%4` counts 50; a hand sbatch the envelope's deadline cut short is explained; "cancelled" is read from the job's state afterwards. New scenario `envelope_leftover_held`. A review of the round-1 diff (8 defects, `tests/test_batch_phase2a_r2_review.py`): a stop closes admission as it begins and reads the ledger again before answering (scenario `envelope_stop_races_submit`); PBS reads check their rc; the wrapper reads only sbatch's/qsub's own options, exports nothing, keeps the command's own PATH and falls through once its hand closes; a hand closes on every exit path and adopts unmarked jobs only once its command ended, every read bounded; a block's reservation is never "stale"; unledgered arrays' pending tasks and UNLIMITED jobs' whole horizon count; another facility's PBS job is never aged out.
- **Fix round 3 (2026-11-01)** — the user's decision (D2 above) and a final review of 3d0b272..4baacfb: `tests/test_batch_phase2a_r3.py`. A stop that only asks changes nothing (it reads, names what an approved hand submit left unaccounted for, adopts nothing) and is never `down` while an approved command still runs; a proposal is stable (an absolute deadline reused by the yes, a no-limit job held to it, a minute's clock margin: four yeses cannot loop); a job squeue lists and sacct does not (an unstarted array, one slurmdbd has not recorded — live r2's `envelope_bypass_counted`) is counted at its billing read by `scontrol`; a stop has one 300 s deadline and sends its cancels in one scheduler call. The hold-specific tests of rounds 1–2 were converted or removed; new Slurm D2 cell `hand_sbatch_adopted`.
- **A compute block confirmed while the envelope is open** is reserved against it (`pool_block`) until the stop.
- **Units:** the cap is in "billing units" (Slurm billing TRES-hours; on PBS without weights, core-hours).
- **Deferred:** `max_concurrent_blocks` (phase 3 pools) and the PBS queue limits in the terms (`qstat -Qf`).

#### Phase 2b as built (2026-11-02, branch `feat/batch-phase2b`): the endpoint handoff

> Deleted in consolidation Stage 3 (loam retired): the tool, its module and its tests are gone. The text below is kept as history.

Module `handoff.py` (deleted); the tool was in [[The MCP tools]]. **Consumer-neutral (the user's decision before #241 merged):** hpc-bridge is an agnostic tool, and loam — §8's motivating case — is one consumer. The record names no consumer: it carries the endpoint id, the wire-ready config, the nodes and the facility, and a consumer maps those to its own settings (the worked example for loam was in the module's note, deleted with it). Built test-first:
- `tests/test_handoff_phase2b.py`: red on main at a00952b, green with the build. It uses the fake `pbs_mep` template and schema, a Polaris-shaped template, and hpc-bridge's own SSH template; the canary runs under real bash with a block's environment, and a fake Slurm sits on the login node.
- `agentic/harness/handoff_checks.py` with `test_handoff_scenarios.py`, and three scripted scenarios:
  - `handoff_polaris_shape` and `handoff_mep_min_blocks_refused` (fake `pbs_mep`);
  - `handoff_ssh_shape` (fake `default`).

Where §8 left a choice open, or the checkpoint (the coordinator's decisions, 2026-11-02) settled it:
- **A 17th tool, `export_handoff(user_endpoint_config, expires_hours=24, confirm_spend=False)`,** not an argument on `ensure_endpoint_up`. It touches no session state, it hands an endpoint to someone hpc-bridge then stops policing, and its return is a record.
- **The input is the consumer's config, not a `campaign_id`:** there are no campaigns before phase 3.
  - **How the config is built:** the facility's compute defaults go under the caller's keys. Either key name works (`queue`, or hpc-bridge's `partition` through `key_map`).
  - **What is refused by name:** a caller key that is not rendered, or that the schema refuses. A default key that is not rendered is not sent.
  - **What the server writes:** `init_blocks: 0` and `min_blocks: 0` where the template renders them and the caller left them out.
  - **On SSH:** a block request of the handoff's own (`hpcb_block`), so the consumer's user endpoint is never the session's.
- **The record has no `path` argument.** It always goes to `<state_dir>/handoffs/hoff-<12 hex>.json`, mode 0600.
- **It adds `handoff_id`.** The `loam` section (`loam.env`, at 3bbea77) was removed before merge, so nothing in the record is named for a consumer. A consumer that writes a shell file from the record quotes every value itself (`printf 'export %s=%q\n'` or `shlex.quote`); a script inside the record would be code the consumer sources.
- **`expires_at` counts from the user's yes:** default 24 h, at most 168 h. The canary is where the exposure starts.
- **`worst_case = max_blocks × rate × (hours × max(1, min_charge ÷ idle) + max(walltime, min_charge))`.**
  - The rate is the partition's billing where its weights are known, else node-hours.
  - A minimum charge with an unreadable idle window is refused as `unbounded`.
  - `canary_worst_case` is stated beside it.
- **`template.sha256`** is the registry's verification digest: the template, a newline, then the schema as canonical JSON.
- **`validation.queue_checks`** holds only "the scheduler took a block on queue X". There is no `qstat -Qf`, since a MEP has no free channel, and Aurora's per-user run limits (`debug-scaling` and `debug` 1, `capacity` 2) have no catalog field.
- **`uep_id_seen`** is read from the canary's working directory (`uep.<manager>.<uep>/…`). Where that is not seen it is null, with `uep_id_note`; the live polaris cell gates on it.
- **A stop or teardown on an endpoint hpc-bridge stood up, while a handoff of it is unexpired or still validating, asks first** (the coordinator's addition).
  - `stop_endpoint(handoffs="keep")`: [[scheduler_ops]] `_release_cmd(keep=…)` spares the consumer's user endpoint, and the answer is `draining`, naming it.
  - `handoffs="cancel"`:
    - The handoff ends: its record gets a `.ended` mark beside it, and a canary still out is dropped.
    - `_release_cmd(only=…)` reads the scheduler again.
    - The answer is `down` only once nothing of the handoff's user endpoint is listed and no canary of it can still be queued. hpc-bridge does not kill the consumer's user-endpoint process: it exits on its own idle window, and a submit from the consumer starts it again (said in the answer).
  - **Teardown** asks the same way; its `keep` is answered with the stop that can keep the pool.
  - **On a MEP** the stop only names the handoff and its `release`.
  - **Why `handoffs` is separate from `jobs`:** they are two consents about two owners' work.
- **The fake `pbs_mep` template and schema take `available_accelerators`** (a count, 1–4, rendered only when sent), so the canary sees a `CUDA_VISIBLE_DEVICES` pin. The stack needs `down.sh --wipe` before the live cells.
- **Live (2026-11-02, at 5b47a2f): all three cells OK.** `uep_id_seen` was read from the canary's working directory on the fake PBS facility endpoint.
- **Review round 1 (8 defects at 5b47a2f; fixed test-first in `tests/test_handoff_phase2b_r1.py`):**
  1. **A caller's `scheduler_options` may carry only harmless directives.**
     - Allowed on Slurm: a job name, a comment, mail, `--begin`, `--signal`, requeue, `--export`, `--open-mode`.
     - Allowed on PBS: `-N`, `-m`, `-M`, `-r` and `-l filesystems=…`.
     - Why: sbatch and qsub take the last of a repeated option, so `--nodes`, `--time`, `--output` (which takes the consumer's blocks out of the `uep.<eid>` marker a stop finds them by), the partition, account, GPUs, arrays, QOS and memory would move the bounds the terms and the release are built on. Each is refused by name, pointing to the config's own key.
     - PBS `select_options` may name only `ngpus`, `system` and `mem`; no `+` chunk.
  2. **A stop's keep scope is a context variable** (`scheduler_ops.RELEASE_KEEP`): per call, so a concurrent stop never clears another's.
  3. **One canary per config.**
     - A handoff is keyed on the caller's own config, the facility and the endpoint — not on the merged config, whose session defaults can move.
     - The pending canary is on disk (`<state_dir>/handoffs/pending-<key>.json`, with its task id). A restarted server collects it by task id from the service, and so does a client-side failure (any exception but the endpoint's `TaskExecutionFailed`). Neither ever sends a second.
  4. **The canary joins the endpoint's sent checks** (`warmth._keep_checks`, in memory and on disk), so every stop — after a `handoffs="cancel"` too — is `down` only once it has resolved.
  5. **The minimum-charge factor is `min_charge ÷ min(idle, walltime)`.** With work queued, a block ends at its walltime and parsl starts the next one at once.
  6. **`init_blocks > max_blocks` is refused**, since parsl starts init_blocks with no max_blocks check. The hourly rate is read unrounded, and only the final figures are rounded, up.
  7. **The handoff's own read after a cancel runs inside the stop's one 300 s budget.** Past it, the answer is `draining`, saying what was not confirmed.
  8. **The tests now test what they name.** `binds` and the tool docstring also say that `worker_init` runs as shell in the canary's block and in the consumer's pool, by design.
- **Not built:**
  - The universal graders (`_billed_start_idxs`) do not learn `export_handoff`; all three cells are scripted.
  - A handoff from a phase-3 campaign.
- **D6 lifted where proven (2026-11-30, after S3c; `tests/test_handoff_d6_polaris.py` on the real Polaris template):** a MEP handoff with `min_blocks ≥ 1` is exported where the template fixes the UEP's idle exit, its terms counting a full walltime for each held block after the last result (fix round 1; the idle exit is the usual end) (the endpoint handoff, deleted in consolidation Stage 3).

#### Batch row sizing (designed and built 2026-11-04; PR 2 on `feat/batch-row-sizing`)

How it works now: [[sizing]], [[work_queue|batch]] ("Row sizing", "The row's slot"), [[ledger]] (the pool). Below, the design as stage A wrote it, then the checkpoint's rulings and what the build settled.

**Why.** The batch demo of 2026-11-03 ran every SSH batch one row at a time: hpc-bridge's own template fixes `max_workers_per_node` at 2 (`facility/remote.py` `MachineProfile`), the window keeps one worker back, and a block's cores never changed its worker count. The merged review of the shape (11 findings, verified against parsl 2026.10.12): the window needs a worker term taken from evidence; cores, memory and GPUs must be measured INSIDE the block (parsl counts `cpu_count()` without `PARSL_CORES`, ignoring cgroups, affinity and SMT; the demo's block had 2 CPUs and 1 GB on a 3.9 GB node); environment variables alone do not stop oversubscription (`OMP_PROC_BIND` from a module, `multiprocessing.Pool()`, `make -j$(nproc)`, R's `detectCores()`); a memory overrun's blast radius is the site's (a Slurm cgroup OOM may take a NEIGHBOURING row; `OverMemoryKill` the pool's step, so the block; PBS `$enforce mem` the job); a row's own `srun` deadlocks behind the pool's step; a multi-node block runs one pool on node 1.

**The user's decisions (2026-11-03/04):**
1. **Size first, the sbatch way.** `run_batch` takes per-row `cores`, `memory_gb`, `gpus` (submit_job's names, meaning per row as they mean per array task there) and `concurrency` (`--array %N`). With no block, the block is DERIVED from them before the spend gate and the terms state it and the concurrency; on an approved block the size is checked against what the block measured, and a row that cannot fit is refused with the numbers.
2. **Pin by default.** The wrapper claims a slot with a node-local `flock` (released when the row dies), runs the row under `taskset -c` on the slot's CPUs (SMT siblings kept together), and exports `OMP_NUM_THREADS`, `MKL_NUM_THREADS`, `OPENBLAS_NUM_THREADS`, `NUMEXPR_NUM_THREADS` and `PYTHON_CPU_COUNT` = cores, overriding the session's env. `pin=False` opts a batch out of the `taskset` only.
3. **Kill a row at its memory.** The wrapper's 1 s loop sums the row's process-group RSS and kills it at its limit (`why: memory`, rc 87). The default per row is the block's share less the pool's idle memory.
4. Two PRs: the demo's fixes (PR 1), then this.

**The surface (stage A fixes it; `tests/test_batch_sizing.py` is written against it):**
- `run_batch(…, cores=None, memory_gb=None, gpus=None, concurrency=None, pin=True, pilot=0)`. `cores` is scheduler CPUs, as `-c` counts them (a hardware thread where SMT is on); physical cores are reported beside. `memory_gb` is a float (rows of half a GB are common). `run_batch(batch_id=…, cores=…, …)` resizes the backlog; rows in flight keep their size. New phase `needs_sizing`. `BatchStatus` gains `sizing` (cores, memory_gb, gpus, concurrency, pin, slots, bound_by, defaulted, missing, derived), `facts` (source, cpus, physical_cores, memory_gb, idle_memory_gb, gpus, workers, nodes, limits, candidates) and `proposal`; each row gains peak_rss_mb, cpu_s, wall_s, nproc, cpus, gpu_ids, why, over_size. `BlockTerms.derived_from`; `EndpointStatus.measured`.
- A new pure module `sizing.py`: `BlockMeasure`, `MEASURE_SH`, `parse_measure`, `fit`, `derive_block`, `pilot_proposal`.

**The derived block:** N rows × (k CPUs, m GB, g GPUs) → `cores_per_node` N·k + 1 (one CPU for the interactive worker), `mem_per_node` ⌈N·m + the pool's own⌉ GB, `gpus_per_node` N·g (the interactive reserve never takes a GPU), one node, and on our SSH template `max_workers_per_node` N + 1 (W = slots + 1). Bigger than a node is refused with the numbers and what fits, pointing to phase 3's pools. A whole-node partition states the whole node and how many rows it would fit. Size first needs a `concurrency` (spend is explicit); without one the answer is `needs_sizing`.

**The slot model:** `slots = min(concurrency, ⌊C ÷ k⌋, ⌊(M − idle) ÷ m⌋, ⌊G ÷ g⌋, W − 1)` on what the block MEASURED, W − 1 only where W ≥ 2 (one worker: the batch and interactive calls share it, as today); `bound_by` names the smallest. Facility endpoints that fix W (Delta 4, Anvil 128) are bound by it. On blocks hpc-bridge sizes, workers follow the block: N + 1 when derived, its cores when asked by `cores=` or known from the partition (parsl caps workers at `PARSL_CORES` anyway, so 1-CPU rows give the interactive worker one CPU there; rows of 2+ CPUs lose nothing). **One pool per block**, shared by every batch: `Ledger.reserve` sums the CPUs, memory, GPUs and rows of every batch's rows that hold the block (PR 1's `_on_block`) against the block's measure; each attempt records what it holds (`req_cores`, `req_memory_mb`, `req_gpus`), so a resize never changes what is already out. On the node the wrapper claims concrete CPUs and GPUs with per-device locks under `${TMPDIR:-/tmp}/hpcb-slots-<uid>-<job>-<token>/` (review rounds 1 and 2), held by the row's command (a mkdir-and-pid lock where `flock` is missing), greedily in the measured sibling order; a row that finds none within its wait runs nothing (`slot_busy`, rc 76) and goes back to the backlog. GPUs: `CUDA_VISIBLE_DEVICES` / `ROCR_VISIBLE_DEVICES` / `ZE_AFFINITY_MASK` from the measured list; a 0-GPU row on a GPU block sees none.

**Measuring from inside** (`MEASURE_SH` prints raw `HPCB_M` facts, `parse_measure` decides): CPUs = the least of the affinity mask, the cgroup `cpuset` and `cpu.max` (v1 `cfs_quota/period`), `SLURM_CPUS_ON_NODE`, PBS `NCPUS` (the fake cluster's task/none shows every host CPU in the mask and Slurm's 4: the block is 4, the first four of the mask); physical cores and siblings from `topology/thread_siblings_list`; the memory limit = the least of the lowest `memory.max` up the cgroup tree (v1's `hierarchical_memory_limit`, its unlimited sentinel ignored), `SLURM_MEM_PER_NODE`, `SLURM_MEM_PER_CPU` × CPUs, PBS `Resource_List.mem`, `MemTotal`; idle = `memory.current` at the limit's level; `oom_kill` from `memory.events`; GPUs from `CUDA_VISIBLE_DEVICES` (`NoDevFiles` is none), `ROCR_…`, `ZE_AFFINITY_MASK`, `SLURM_JOB_GPUS`, `nvidia-smi -L`, `/dev/nvidia*`; workers from `PARSL_WORKER_COUNT`; nodes. The canary measures; the static facts are cached once per block node-locally (as the end time is), and each result carries the dynamic ones (its peak RSS, CPU-seconds, wall, nproc, its CPUs, the block's `oom_kill` count). Kept per block on the ledger (`block_measure`, keyed as PR 1's `block_workers`). Per-row values never enter the user endpoint config: a new config is a new user endpoint and a new block.

**Ask or default:**
- No block, no size: `needs_sizing` with the facts (the partition's or registry's node, its caps, a worker cap a facility fixes) and the concurrency each candidate size gives; nothing recorded, no spend question. The agent asks the user in sbatch terms, or offers a pilot.
- Approved CPU-only block, no size: **defaults** to 1 CPU per row (pinned), the per-slot memory share and what fits, stated in `sizing.defaulted` and the notice — existing flows keep working. A GPU block asks.
- Sized, on an approved block: checked against the measure; a concurrency beyond it is capped and named with the block it would need; a block not measured yet admits nothing until it is, then pauses at `needs_sizing` if a row cannot fit.
- **Pilot** (`pilot=1|2`): those rows run alone with the whole block, then `needs_sizing` with a proposal — cores = ⌈CPU-s ÷ wall − 0.1⌉ (at least 1, at most the block's), memory = 1.25 × peak RSS rounded up to a quarter GB, the concurrency that then fits (seff's pattern). With no block, the pilot's own block is asked for first.
- Every result reports its use; status flags rows over their size: CPU-s ÷ wall over 1.25 × cores unpinned, more threads than cores pinned, a memory kill or a peak within 10% of the limit.

**Also:** a row's own `srun` gets `SLURM_OVERLAP=1` and `SLURM_CPUS_PER_TASK` / `SRUN_CPUS_PER_TASK` = cores (it no longer waits behind the pool's step; its tasks run where Slurm binds them, not on the row's slot — live check). A block of more than one node (its config, or its measure) is refused, pointing to phase 3's pools.

**Wrapper overhead at width** (review 11), measured on 906e303 (macOS, 64 rows of `sleep 10`): 11 processes per row in the wrapper's own group and 2.5% of a CPU per row, 1.6 CPUs at 64 rows, before any memory sampling (one `ps -A` costs ~47 ms there). **A FOLLOW-UP PR** (the user's decision, ruling 7): a **per-node watcher** — one process per block node, started by the first wrapper under a node-local lock, exiting 30 s after its last row — runs the 1 s loop for every row (one `/proc` scan for all rows' RSS, their deadlines and memory limits, one marker stat per batch dir), and a stream helper per row replaces the six `tee`/`head`/`tail` readers where `python3` is on the worker's PATH; its budget, at most 4 wrapper processes and 0.5% of a CPU per row at width 64, moves there with the test that measures it. PR 2 caps a node at **32 rows at once** (`sizing.WIDTH_CAP`).

**The checkpoint's rulings (2026-11-04; 3 and 7 the user's):**
1. `cores` are scheduler CPUs as `-c` counts them, never rounded up to whole cores; physical cores are reported. A slot takes the next k CPUs of the measured order (siblings adjacent), so a k that is a multiple of the threads per core keeps whole cores together, and a 1-CPU row on SMT is pinned to one hardware thread.
2. A whole node of unknown cores on our template renders a high `max_workers_per_node` ceiling; parsl caps it at the node's CPUs, and the measured idle memory takes the idle workers into account.
3. **Default on an approved CPU block** (1 CPU pinned, the per-slot memory share, as many as fit, named in `sizing.defaulted` and the notice). Under a DEFAULTED memory the first memory kill pauses the batch at `needs_sizing` with a proposal from that row (as a pilot's); an explicit `memory_gb` keeps the plain kill.
4. The wrapper's codes in ONE table, out of 124–128 and 137: 87 a memory kill (beside 86, the wrong-block refusal), 76 a busy slot; `why` is the primary signal.
5. Facility endpoints: only the keys the template renders are derived (cores, memory, GPUs refused by name otherwise; the workers sent only where rendered), and the fixed or measured worker count is stated.
6. The 1 s RSS sample plus each row's cgroup `oom_kill` delta is enough; spikes shorter than the sample can still meet the site's OOM killer (documented).
7. **Width cap 32 per node in PR 2**; the watcher and the stream helper are the follow-up.
8. A pilot with no block runs on the partition's proposed slice (D3), stated in the terms.
- A busy slot (rc 76) backs off before its row is admitted again (15 s × the streak); three in a row pause the batch, saying a slot is held by something the server does not know of.
- A row's own `srun` binding stays a documented limitation pending a live check.

**What the build settled beyond the rulings:** a derived block's workers ride the runtime config as `hpcb_workers` (part of its identity, mapped at the wire) so the profile's default never reads as a choice; a slot claim takes an ALIGNED slot first and any free CPUs only after (two rows racing for single CPUs had split SMT siblings); the wrapper lets go of its own lock copies once the command runs, so its watcher and cleanup (whose `sleep` would hold a slot past the row) never hold one; a batch sized by the call admits nothing until the block is measured, while an unsized one on an unmeasured block keeps PR 1's window; a resize that gives no memory is a defaulted memory again.

**Tests:** `tests/test_batch_sizing.py` (red on 906e303 as a strict xfail module; green with the build: 86 tests, the Linux-only real pin among them) and `agentic/harness/checks/sizing_checks.py` with `test_sizing_scenarios.py` and eight scripted scenarios: `batch_rows_overlap`, `batch_cores_fit`, `batch_shared_pool`, `batch_memory_kill`, `batch_needs_sizing_then_sized`, `batch_pilot_proposal` (fake `default`), `batch_size_first_terms` (`slices`), `batch_gpu_rows` (`site`'s two fake GPUs). Overlap is read from each row's own start and end lines in its stdout file (a lower bound), never from admissions. Four AGENT cells (2026-11-05, not yet run live; `agentic/harness/checks/agent_cells.py`, `agent_checks.py`) ask whether a model uses the sizing well, a scripted user answering each turn: `batch_sized_by_user` (the user's size carried, the derived block shown, started on the yes), `batch_asks_user_for_size` (`needs_sizing` put to the user, never guessed), `batch_pilot_agreed` (a pilot, its proposal relayed, the rest at it on the ok), `batch_memory_kill_resized` (a kill at the default memory, seeded by a scripted phase: the proposal relayed, no blind re-run). Changed explicitly with the build: `window_within_capacity` bounds by the block's CPUs and the slots announced (`batch_fanout_collect`, `batch_two_servers_one_ledger`: 4 CPUs, not 2 workers), and `batch_crosses_walltime` runs 27 rows (3–4 slots), not 9 (a window of 1).

**Review round 1 (2026-11-04; two reviewers, 19 defects at 6d476cd, 22 reproductions failing there; fixed test-first in `tests/test_batch_sizing_r1.py`).** Node side: the oom delta's own variable (W1); SECURITY — the slot lock directory carries the uid, is made with mode 700 and refused (rc 77) when it is not the user's own, lock files open without truncation and a symlink refuses the row (W2); the memory watch measures and kills the row's group ∪ descendant tree ∪ (Linux) its token's processes (W3); a row waiting for its slot runs nothing after an abort (W4); the mkdir fallback's takeover re-reads what it moved (W5); idle memory is taken off a limit that is the scheduler's word (W6); a GPU kind not known gets every visibility variable, ROCm HIP too, and a 0-GPU row is hidden only where documented (CUDA) — said otherwise (W7); each attempt's real pin (W8); threads without the command's shell (W9); Pss on Linux (W10); `cpu_s` from the wrapper's own `times`, and no CPU evidence is no proposal of cores (W11). Server side: a derived block's workers die with it (F1); a whole-node partition derives the whole node, and a derived size the facility will not take is refused in its words (F2); `needs_sizing` in every list of states that may have rows out — `ACTIVE_STATES` (the stop's in-flight note, the unknown-submit note) and `PAUSABLE_STATES` (a reap), plus the harness's batch phases, `wait_batch`, and the billed-start reading (a `needs_sizing` answer is a start only with a receipt) (F3); a resize merges over the stored size (F4); the pilot's run count, GPUs and size check (F5); the default-memory kill judged per attempt (F6); a head-waiter reservation in the pool (F7); a resize recorded before the spend question and a yes that confirms then asks (F8). **Limitation, documented:** a row's own `srun` escapes both its pin and its memory watch.

**Review round 2 (2026-11-05; 8 defects at cbbcc1a, 11 reproductions failing there; fixed test-first in `tests/test_batch_sizing_r2.py`).** A pause (a reap, a wrong-block refusal, a drain, a restart's adoption) never overwrites `needs_sizing`: the size owed is the ledger's (`size_owed`, a pending proposal), the yes owed beside it (`needs_yes`) (R2-B, R2-I); a resize leaves `needs_sizing` at once, before the block is asked for (R2-J); a lock-dir refusal ran nothing — backlog and a pause naming the path and cause, never failed — and "could not be made" is said apart from "not this user's", the directory's name carrying the block's random token so another user cannot make it first (R2-C, R2-D); a resize mid-pilot merges over the user's size, pilot rows are not default memory, and a pilot memory kill ends the pilot with a proposal (R2-A, R2-A2); the derived block's own size restated is that block, any real switch clears its workers, and a switch under batch rows in flight is refused naming them (R2-H, R2-E); the mkdir fallback's claim names wrapper and command, stale only when both are gone, released only while it is the row's (R2-F); a killed row's `cpu_s` is null and no evidence of cores (R2-G). Details: [[work_queue|batch]].

**The Anvil live test (2026-11-05; Slurm 23.11, 128-core EPYC, GPFS, RHEL 8, cgroup v1; fixed test-first in `tests/test_anvil_live_findings.py` / `…_node.py`, branch `fix/anvil-live-findings`).**
- **F3, a row's own `srun`:** it died on Slurm 23.11 — the job's `SLURM_TRES_PER_TASK=cpu=<block CPUs>` against the row's SLURM_CPUS_PER_TASK, then the launcher step's inherited `SLURM_CPU_BIND=…mask_cpu:<block>`. The row now makes the TRES's `cpu=` its cores (only where set) and inherits no binding; the step runs. **An srun step inside a row runs on CPUs Slurm picks within the block, not the row's slot** (live: every step on the job's first CPUs, whatever the row's slot); keeping it on the slot would need srun's own options rewritten or SLURM_CPUS_PER_TASK = all the CPUs (breaking the row's thread sizing) — not robust, not done ([[work_queue|batch]], the warning). Each result says `srun_steps`; status names such rows. Live cell: `batch_row_srun`.
- **F1, "over its cores":** a pinned row is flagged only on runnable threads above its cores in at least half of at least 3 looks ([[sizing]] `oversubscribed`); its thread count (idle shell, `timeout`, a sleeping python) judges nothing. The pilot's own accepted size had been flagged.
- **F2, the memory watch's overshoot:** looks every 0.2 s while a row is young (2 s) or growing fast toward its limit; quick looks walk the row's tree on Linux. A burst within one look can still pass the limit (documented); no RLIMIT_AS.
- **G2:** a size-first batch resumed with its block gone asks for its derived block again, its terms saying so. **G3:** every sized or defaulted batch waits for the block's measure before any row. **G4:** `memory_gb` is a number on every tool; 1.5 GB goes to Slurm as `--mem=1536M` (hpc-bridge's template: scheduler_options; a whole GB stays parsl's `mem_per_node`), to PBS as `mem=1536mb`, to a facility template's GB key rounded up (and said so); terms say an asked size as asked.

- **Its review round 1 (on 0eaf3e9; `tests/test_anvil_live_findings_r1.py`, `…_r1_node.py`):** a row of thousands of threads keeps its full look (thread states capped at 256 per process, their paths on awk's stdin: in one argument they had passed Linux's 128 KiB cap, and 3000/6000 idle threads had cost the watcher 28%/50% of a CPU — now 6%/8%); the runnable counts are flushed every 30 looks and at the watch's end, not written every look into GPFS; the young window counts from the user's command; every hpc-bridge endpoint venv's bin leaves PATH, an older keyed one too. **No billed block starts on terms no answer showed:** a resumed batch's re-derived block is quoted first (`needs_confirmation`), and a yes starts only a block an answer of this process quoted; a batch waiting for its size is told the size first, then the yes. A pending env's failure reaches run_batch's and submit_job's answers too. One whole-GB rounding rule for a facility template; under 1 MB refused. `module` matched as a command word only; an init that exits is a refusal; the login check says no module system.

**Needs live verification:** `srun` binding inside a row per Slurm version (23.11: done, above; 22.05 and 24.x open); OOM behaviour per site; `nproc` and the cgroup files inside a sliced block (Anvil, Delta, one PBS machine); that slurmd exports `CUDA_VISIBLE_DEVICES` for the fake GPUs under task/none; the Slurm-only alternative (`srun --exact -n1 -c k --mem` per row, the pool's step `--overlap`).

### Phase 3: campaign pools

**Scope:**
- `open_campaign`, with the pool token and its UEP, in `pool.py`;
- `init_blocks: 0`, a window sized to capacity, chunking, per-GPU pinning, `drain_period`;
- scoped abort on SSH; drain-only on a MEP;
- `renders()` gating, Polaris first.

**Failing-first scenarios:**
- **`campaign_pool_scale_out`**: at most 2 blocks; distinct `CUDA_VISIBLE_DEVICES` per worker; drain ends `down`.
- **`campaign_abort_with_backlog`**: no job is submitted for 3 minutes after the abort; the UEP's exit is logged.
- **`campaign_scoped_abort`**: B's job and the interactive block are still `RUNNING`.
- **`campaign_no_block_before_admission`**.
- **`mep_campaign_drain_only`**.
- **`mep_campaign_min_blocks_refused`**.
- **`campaign_stale_template_refused`**.

Phase 3 is split: **3a**, campaign pools on an endpoint hpc-bridge stands up over SSH; **3b**, a facility endpoint's
drain-only campaigns and Polaris's pinned pools (the two `mep_campaign_…` scenarios, the live proof of per-GPU
pinning). D1's daemon stays phase 4: 3a runs in the server process, as phases 1 and 2 do. A second stop channel for
3b, a per-job Academy **steward** (status, drain, checkpoint, self-end through an exchange), was spiked on fake
clusters (Tier 1; real facilities not yet): [[Job stewards]], which ends with what it decides for 3b.

#### Phase 3a, stage A (2026-12-01, branch `feat/batch-phase3a`): the proposal the checkpoint reviews

Failing first, no product code: `tests/test_campaign_phase3a.py` (a strict-xfail module; its docstring is the surface)
and `agentic/harness/checks/campaign_checks.py` with `test_campaign_scenarios.py` and the five SSH scenarios, kept out of the
sweep until their live proof. Where this proposal departs from the sections above, it says so.
- **One new tool, `open_campaign(pool, envelope, confirm_spend, campaign_id)`** (the 18th). `status("camp-…")`,
  `cancel("camp-…", drain|abort)` and `run_batch(…, campaign_id=…)` serve the rest, as §2 says. `pool`: `max_blocks`,
  `walltime` and `task_walltime_s` required; `partition`, `account`; ensure_endpoint_up's size words (`cores`,
  `memory_gb`, `gpus`, `whole_node`; `nodes` 1 only); `workers_per_node`; `max_idletime`. `envelope` is submit_job's,
  plus `max_concurrent_blocks` (deferred from 2a). `campaign_id` with `confirm_spend` resumes a paused campaign.
- **The approval is the envelope, as in Jobs mode.** With none open, the first call proposes one (the campaign's terms
  and worst case) and records nothing; the yes opens both. Inside an open envelope of this session, a campaign that fits
  opens on its first call; one that does not asks (`envelope_exhausted`). The campaign's whole-life worst case is
  reserved against the envelope at its open (a `job` row, source `campaign`).
- **The worst case** is the handoff's rule (§8, phase 2b): `max_blocks × rate × (horizon_h × max(1, min_charge ÷
  min(idle, walltime)) + max(walltime, min_charge))`, the horizon running to the envelope's deadline. (Built: the
  shortest life also counts `drain_period` — min(idle, drain_period, walltime) — and `after` blocks end it, 2 on PBS;
  since the 2026-12 envelope merge `pool.worst_case` (now in [[pool_terms]]) is this one formula for campaigns and handoffs.) The pool's
  `max_idletime` is raised to a queue's minimum charge (§7). `max_concurrent_blocks` bounds the sum of the envelope's
  pools' `max_blocks`.
- **The pool's config**, fixed at the open: the facility's defaults, `compute: true`, the size, `init_blocks: 0`
  (`min_blocks: 0` is the template's literal), `max_blocks`, `drain_period`, `max_idletime` (120 s on SSH), and every
  block's `--deadline` in `scheduler_options`. **The pool token is a fresh `hpcb_block` number, not a new
  `hpcb_pool` key** (a departure from §5): the template's endpoint_setup line already writes it into the user
  endpoint's own log, the stop's scoped release (`scheduler_ops._release_cmd(only=/keep=)`) and the user endpoint
  evidence already key on it, and the handoff set the precedent. A caller never names it.
- **`takes_pools`.** A template marks itself by rendering `drain_period` and `max_idletime` (hpc-bridge's templates
  gain both lines); `SlurmFacility.takes_pools` is learnt in `adopt_endpoint` as `takes_resources` is. An endpoint whose
  template predates them is refused (`stale_template`), naming teardown_endpoint then connect_facility. A facility
  endpoint is refused (`mep`) until 3b.
- **States** (`pool.step`): `open` → `paused` (a drain, a restart, another session, an exhausted envelope, a deadline
  with `at_deadline: drain`) → `open` again only on a call with `confirm_spend`, and never past the deadline; `open` or
  `paused` → `aborting` (an abort, or a deadline with `at_deadline: abort`) → `closed` only on the stop's evidence.
  Nothing admits unless `open`.
- **The window** is `max_blocks × nodes × workers`, one worker per block until a result reports the block's
  `PARSL_WORKER_COUNT`, never above the config's. The pool is its own user endpoint, so no worker is kept back for
  interactive work. Two batches in one campaign share its window.
- **Chunking.** One row per task until each slot of the window (at most 4) has measured a row; then ⌈60 s ÷ the median
  row⌉, at most `CHUNK_MAX` and at most the backlog's share of the window. A chunk's wrapper starts no row after its
  span (60 s): a task runs at most `span + task_walltime_s` (plus the wrapper's tail), and the rows it never started are
  named and go back to the backlog unrun (safe for a batch that is not idempotent). **`drain_period` = walltime −
  that bound − a margin** that also covers the manager's start after the job's (parsl drains a manager `drain_period`
  seconds after IT starts). So `task_walltime_s` keeps run_batch's meaning, one row's limit (a precision of §5's
  formula, whose task is a chunk); a batch whose `task_walltime_s` is above the pool's is refused.
- **Rows in a pool are not sized or pinned per row in 3a**: the size is per block, one worker a slot; GPUs are pinned
  per worker by `available_accelerators` where the template renders it (ours does; the live proof is 3b's). The block's
  measure comes from the rows' results, never a canary (a canary would start a block).
- **The stop, scoped.** An abort retires the pool's config first (under the server's lock), cancels the backlog, then
  over the login shape SIGTERMs the user endpoint whose log names the token, only where the process's arguments name
  that user endpoint's directory (a stale `daemon.pid` is never trusted), and cancels the jobs of that directory only;
  `down` needs nothing of it listed, its exit in the manager's log with no start after it, and nothing in flight. A
  drain pauses admission and is `down` once nothing is in flight and nothing of the pool is listed.
- **`stop_endpoint(campaigns=None|"cancel"|"keep")`**, as `jobs` and `handoffs`: with a campaign that can still bill a
  stop asks and changes nothing; `keep` spares its user endpoint's blocks (`draining`, naming it); `cancel` aborts each.
- **The ledger:** a `campaign` table (its envelope and reservation, the token, the wire config and its hash, the pool's
  numbers, state and reason, deadline, lease, the user endpoint seen); `batch.campaign_id`; `task.chunk` (a chunk's rows
  share a task id). An earlier ledger gains them on open (`tests/pool_fixtures/ledger-0.1.27.sql`).
- **`campaign_pool_scale_out` grades no GPU pins** (a departure): the fake `default` cluster has no GPUs, and the pin's
  live proof is 3b's on Polaris.

**The checkpoint's rulings (2026-12-01):** departures 1–5 accepted (the pool token is an `hpcb_block` number;
`task_walltime_s` per row with `drain_period` from the chunk bound; no per-row sizing in a pool; the GPU-pin proof moved
to 3b; `takes_pools` = the template renders `drain_period` and `max_idletime`). Choices: a separate `campaigns=` stop
argument; a campaign that fits an envelope already open in this session opens on its first call; no `cpu_affinity` in
3a; the whole-life reservation kept.

#### Phase 3a as built (2026-12-01, stage B)

Module [[work_queue|pool]]; tools in [[The MCP tools]]; the [[ledger]]'s `campaign` table. Every stage-A test passes with the
strict-xfail mark removed and none edited, plus one the checkpoint asked for (the worst case is at least `max_blocks ×
nodes × rate × (horizon + one walltime)`, and with a minimum charge at least `… × (horizon + the minimum)`); the only
other test change is the tool count, 17 → 18, in `test_handoff_phase2b`.
- **hpc-bridge's templates** render `drain_period` (`{% if drain_period … %}`, so a config without one renders as
  before) and `max_idletime: {{ max_idletime | default(<the endpoint's>) | float }}`; `takes_pools` reads both lines.
  The handoff's template reader takes `| float` as it takes `| int`.
- **The yes with no proposal before it** ~~opens at this campaign's own worst case when nothing else is held~~ —
  reversed in fix round 1: it is `needs_confirmation`, phase 2a's rule (the stage-A test now asks first).
- **The abort settles nothing on absence too early** — tightened in fix round 1, below.
- **Jobs mode's view** (`governance.RESERVATIONS`): a campaign's reservation, like a confirmed block's, is never listed,
  metered, cancelled or asked about as a job, and keeps its envelope `draining` until the campaign closes.
- **Phase 1's stop** (`batch._ledger_batch_ids`) leaves a campaign's batches to the campaign's own stop.
- **The stop sits behind a narrow interface** (the coordinator's constraint, after a discussion with the user: the
  stop mechanism may change): `pool.StopChannel` (now part of [[pool_backend]] `PoolBackend`) has `end` (the pool's user endpoint and its blocks) and `listing` (its
  live blocks and processes: the evidence for `down`). Retire, the backlog, the state machine, the window, chunking,
  the drain and the envelope never depend on it. Only today's `LoginShapeChannel` exists; with no channel (a facility
  endpoint, phase 3b) a campaign is drain-only — its abort refused by name, its drain never `down`.
- **Open questions:** parsl's `cpu_affinity` for CPU pinning inside a pool (not in 3a); metering a pool's blocks into
  its reservation (today it holds the worst case to the end, and the envelope's sweep may count the pool's blocks as
  unledgered too — an overstatement); whether a drained, idle campaign should still make a stop ask.
- **Live cells** (scripted, fake `default`, kept out of the sweep until their live proof):
  `HPCB_OPERATOR=script HPCB_TARGET=fake HPCB_FAKE_PROFILE=default python -m agentic run <cell>` for
  `campaign_pool_scale_out`, `campaign_abort_with_backlog`, `campaign_scoped_abort`,
  `campaign_no_block_before_admission`, `campaign_stale_template_refused`.

#### Phase 3a, fix round 1 (2026-12-01)

The review's nine items and four nits, each test-first (`tests/test_campaign_phase3a_r1.py`, red on `ce4daab`). Two
stage-A tests changed: the yes now asks first, and the minimum-charge worst case is 224 (was 208).
- **The worst case counts the drain cycle.** With a minimum charge a slot's blocks are counted, each billing
  `max(minimum, walltime)`: `⌈horizon ÷ min(idle, drain_period, walltime)⌉ + after` of them (a busy block drains at its
  `drain_period` and parsl starts the next). `after` is 1 on Slurm (the block straddling the deadline), 2 on PBS (no
  `--deadline`). Checked against a simulation of the cycling.
- **A yes never opens at a cap the user was not shown:** with no proposal before it, or with what is held grown past the
  proposal's cap, it is proposed again. The envelope's consented limits govern; a call may only narrow them, and
  `max_concurrent_blocks` is checked inside the reservation's transaction.
- **An envelope's cancel reaches its campaigns** (`sched_jobs.cancel("env-…")`): drain or abort each, never "nothing can
  bill" while a pool can; `reserve_chunk` admits only while the envelope is open, and an open campaign whose envelope
  is not is drained.
- **`campaigns="keep"`** never makes the release refuse: a keep scope whose block requests name no user endpoint spares
  nothing (`scheduler_ops._scoped_release_cmd`), so the session's own block is still stopped. (Until the stop branch's
  review round 4 the stop read each kept campaign first, and one not read in time made the release refuse.)
- **A resume** sends only to the campaign's recorded endpoint (bound elsewhere: refused by name), never rebinds a live
  session's envelope, and first reconciles what the dead server left out: task ids the SDK set late are recorded as
  they appear; after a restart, recorded ids are pulled by REST, unrecorded chunks found through the task groups by
  their `HPCB_CHUNK` header, and rows never sent go back — so the window frees and a drain can reach `down`.
- **An abort is `down` only** with the manager's log showing the pool's user endpoint exited with no start after (or
  none ever started), nothing listed, no process, and the last send and the abort 60 s old (S5's 18 s revival); the
  background loop repeats the step, so `at_deadline: abort` acts with no call.
- **A duplicate chunk result** leaves its rows `submit_unknown`, never `lost`.

#### Phase 3a, fix round 2 (2026-12-01)

The review confirmed round 1's nine fixes; five more, test-first (`tests/test_campaign_phase3a_r2.py`, red on `8d3d7dc`,
no earlier test edited).
- **A paused or aborting campaign collects after a restart:** `status` and `cancel` reconcile in any state but closed,
  for this server's campaign or one whose server is gone. It only reads the service (no block starts); its client is
  the pool runner's, a shape's, or the pool runner's Executor built for it before anything was sent.
- **A failed task in the campaign's task group was sent:** its unplaced chunks are settled from the failure (as phase 1
  settles a failed task), never called never-sent and sent again.
- **A resume is refused by name** when the campaign's envelope admits nothing more (draining, closed).
- **An envelope's drain closes** each campaign that drained to `down` (`paused` → `closed`, reason `drained`), so the
  envelope itself can close.
- **The abort's manager-log read** matches the evidence command: exactly one manager directory, the log read through
  its rotation.
- **The worst case** per slot is the tighter of two sound bounds: `n × max(minimum, walltime)`, or the slot's run
  (`horizon + after × walltime`) plus a minimum per block (`n × minimum`).

#### Phase 3a, live (2026-12-01, a side fake cluster)

The five scripted cells ran on a fake `default` cluster of its own (compose project `hpcb-3a`, its own port, brought up from the branch's worktree and wiped after), with the scripted operator and the harness test identity: no model, nothing billed. All five passed their own graders:

| Cell | What its grader saw |
|---|---|
| `campaign_no_block_before_admission` | asked first, opened on the yes; the first pool job submitted after the first admission |
| `campaign_pool_scale_out` | 16 rows on two pool jobs, at most 2 at once; drained to `down`, nothing of the pool listed |
| `campaign_abort_with_backlog` | 18 rows dropped, `down` at call 7; no pool job submitted after the abort; the user endpoint's exit in its manager log, no process, no `daemon.pid` |
| `campaign_scoped_abort` | A `down`; B and the session's block still RUNNING |
| `campaign_stale_template_refused` | refused by name, nothing recorded, no block submitted |

The first run (at 79cf29d) failed two cells on the harness, not the product: the scoped cell's envelope was sized for the worst case before fix round 1 raised it, so B was rightly refused `envelope_exhausted`; the stale cell's setup helper gave no `env_setup`. Fixed in the harness (8371505: the envelope sized from both pools' quotes; the helper's `env_setup`, and its failure's cause printed last); both passed on the rerun. The cells now run in the sweep's scripted cells (`default`).

#### Phase 3b as built (2026-12-02, branch `feat/batch-phase3b`): campaigns on facility endpoints

**What it is.** `open_campaign` on a facility multi-user endpoint (Polaris first): the same tool and the same pool keys
as on SSH, its config shaped by what the facility's template renders or fixes, and **drain-only** — hpc-bridge has no
channel to a facility's scheduler, so an abort is refused by name and a drain answers `draining` for good, naming the
blocks its rows reported and the user's own `qdel`/`scancel`; the campaign holds its reservation until its deadline.
No new tool and no new argument. Module [[work_queue|pool]] ("A facility endpoint's pool").

Built test-first: `tests/test_campaign_phase3b.py` (stage A's strict xfails, green with the mark off; three changed by
the checkpoint's rulings, below, and three added), `tests/test_token_store_guard.py`, and the scenarios
`mep_campaign_drain_only` and `mep_campaign_min_blocks_refused` (fake `pbs_mep`, scripted, out of the sweep until their
live proof; graders in `agentic/harness/checks/campaign_checks.py`, hermetic tests in `test_mep_campaign_scenarios.py`). The
fake `pbs_mep` template and schema take `drain_period` (rendered only when sent), as Polaris's do: set the stack up
again before the cells.
- **The gate** (`pool.fit_facility_pool`, now in [[mep_pool]]; rule by rule). Known — rendered from the config, or fixed by the template:
  `max_blocks` (the pool's), `min_blocks` 0, `init_blocks` 0, `walltime` (the pool's), `nodes_per_block` 1, and the
  idle release. A fixed value the pool cannot use is `not_rendered` (naming it and the fix), a computed one
  `unbounded`, a schema bound `schema`, an unreadable template `mep`, a missing required account `needs_account`.
  Rendered where used: `max_blocks` to scale out; `available_accelerators` and `max_workers_per_node` to pin (`gpus` on a
  facility endpoint = one worker per GPU, A9); `max_workers_per_node` for `workers_per_node`. A key the template does
  not render is not sent; the ask shows the template keys it would send (`user_endpoint_config`).
- **The pool token (`hpcb_pool`)** (S3a: the pool's own user endpoint): an unrendered key on an open schema
  (Polaris), the start of `worker_init` on a strict one (`true hpcb_pool=<n>; …`); neither: refused.
- **The checkpoint's rulings** (the user's, 2026-12-02):
  1. `drain_period` is optional: used where the template renders it; elsewhere (Delta, Anvil) the admission check moves
     into the block (`row_walltime_check`) — a chunk starts no row while its block has less than `task_walltime_s` +
     the wrapper's tail + the margin left (`session_shell.REMAINING_SH`, as every row's wrapper reads it), the row goes
     back unrun (fix round 1 below: how long the pool then waits, and an unknown end).
  2. A template that never sets `max_idletime` runs the engine's documented 120 s (S7), said in the terms ("idle
     release: 120 s — the engine's default; the template doesn't set it"); the worst case never depends on it.
  3. The wording wherever a text gives a min_blocks-0 block's idle release as its end (S6): "…or, if that is skipped
     (as after an external cancel), when its user endpoint exits, about N min after the last result, and at the latest
     at its walltime" (`uep_template.skipped_end`; N from the template's fixed idle exit, `uep_template.uep_exit_of`), or, where
     nothing fixes that exit, "…at the latest at its walltime". In handoff's refusal and release, notices' block fates,
     the bounds note and an old endpoint's relaunched block, the SSH stop's backstop, and 3a's open and drain answers.
  4. A drained campaign on a facility endpoint answers "draining — reservation held until <deadline>" and closes then,
     by the clock (nothing can read its blocks there).
  6. One token path per schema (the `endpoint_setup` path cut); the ask shows the keys before the yes.
- **The terms:** the partition's billing where its weights are known, else node-hours (1 per one-node block-hour; the
  envelope in the same unit); 3a's worst case with two walltimes after the horizon (no `--deadline` reaches a facility's
  blocks: one straddling it, one started for rows already out). The idle release is the usual end, the walltime the sure
  one (#258, S6), which the bound counts. What else the user runs there cannot be read: the cap covers this campaign.
- **The stop:** `stop_endpoint` on a facility endpoint drains every live campaign of it (no question: nothing there can
  be ended) and names them; `campaigns="cancel"` says an abort cannot be done there. `at_deadline: "abort"` is refused.
- **A campaign never holds a block**, on any facility: `min_blocks` in a pool is refused `invalid` (Polaris too, where D6
  lets a handoff hold one).
- **The token-store guard:** under `HPC_BRIDGE_TEST_GUARD` every test points the SDK at a scratch dir
  (`GLOBUS_COMPUTE_USER_DIR`, read by globus-compute-sdk 4.18 at every call; `HPC_BRIDGE_USER_DIR` too), and a
  session-wide audit hook fails the run if anything opens, lists, creates or changes a path under the real
  `~/.globus_compute` (both conftests).

#### Phase 3b, fix round 1 (2026-12-02)

The review's findings, each test-first (`tests/test_campaign_phase3b_r1.py`, 18 cases red on `924ec2a`):
- **A teardown on a facility endpoint** drains its campaigns first (as the stop does) and answers `draining`, naming
  each block job the rows reported; it had answered `down`.
- **An envelope's cancel** drains a facility endpoint's campaigns at once (its abort cannot be done there) and says
  `draining` is final there — never "call again until it says down".
- **The in-block check** (`row_walltime_check`, now an explicit flag in the terms): a block too near its end that sends
  a chunk's rows back gets nothing more until it ends (the time it reported left) or idle-releases (the pool's
  max_idletime + 30 s), whichever is first — a 30 s hold had kept it busy, never released, its idle time billing; its
  job is recorded (status and the drain name it). An end that cannot be read (PBS with no readable stime, Slurm with
  neither SLURM_JOB_END_TIME nor squeue) starts the row, and status says so: never a bounce forever.
- **The idle release is read in both forms**: an inline `job_status_kwargs: {max_idletime: N}` (`handoff.readings`, so
  the handoff too; since the 2026-12 review the template is rendered and read as YAML, step 2 of the endpoint handoff, deleted in consolidation Stage 3); the engine's 120 s only where the key is truly absent. An inline 30 s had been read as 120 s and the
  bound understated on a minimum-charge queue.
- **The qdel advice** carries handoff's caveat (only once nothing is queued or running: a cancel while work is queued
  gets a replacement block), says a block still pending cannot be named, and uses the campaign's own scheduler.
- **The stop's answer** names the campaigns as they are after the pause, and their blocks with `bill_until` and qdel.
- **Pinning** is checked against the node's GPUs where the registry knows them: more is refused by name, a queue with
  none too; fewer on a whole node says the node's real count and how many are pinned; unknown is accepted and said.
  The Polaris seed now states its queues' nodes (32 cores, 512 GB, 4 A100s; whole nodes): **the published registry
  needs a re-ingest** for facility users to get it.
- **The token-store guard prevents** as well as detects: both conftests set the scratch `GLOBUS_COMPUTE_USER_DIR` /
  `HPC_BRIDGE_USER_DIR` (and the guard) at import, and the audit hook watches rmdir, utime, truncate and relative paths
  too.
- **Plain words:** "one-node block(s), billed in node-hours"; `drain_period` by its name (a campaign's drain is
  another thing); one name, "pool token (`hpcb_pool`)"; a facility campaign's `binds` without the SSH-only sentence.

#### Phase 3b, fix round 2 (2026-12-02)

Test-first (`tests/test_campaign_phase3b_r2.py`, 5 cases red on `fd2a5ea`):
- **The late hold is per block** (the simpler sound option, of two): the pool sends nothing only while EVERY block it
  knows of — those its rows ran on, still inside their walltime, and the near-end ones that sent rows back — is too
  near its end, and then until the first of those ends or idle-releases. A hold for one near-end block had starved a
  healthy block of a multi-block pool, which idled out. Dropping the hold was the other option: simpler code, but a
  one-block pool would then send a no-op task every pass until its block's walltime (up to `task_walltime_s` + 45 s).
- `handoff.readings` ignores YAML comments in an inline mapping (`# e.g. {max_blocks: 10}` had read as 10). (The
  jinja2 render that replaced it in the 2026-12 review reads YAML as the endpoint does.)
- The facility stop's answer is composed: the campaigns' part, then "The session's own block: " and the stop's own
  words, unaltered (it had patched them with str.replace).
- A closed facility campaign's cancel reads in sentences ("Its reservation ended at its deadline. … this answer stays
  `draining`."); the answers say "each row checks its block's remaining walltime", not the field's name.

#### Phase 3b, live (2026-12-02, a side fake cluster)

The two scripted cells ran on a fake `pbs_mep` cluster of its own (compose project `hpcb-3b`, its own port, brought up from the branch's worktree; its fake facility endpoint registered under the harness test identity and was deregistered when the stack was wiped), with the scripted operator: no model, nothing billed. Both passed their own graders:

| Cell | What its grader saw |
|---|---|
| `mep_campaign_drain_only` | asked first, opened on the yes; the config sent carried the 12 expected template keys (`available_accelerators`, `drain_period`, the pool token in `worker_init`, …); an abort refused while the campaign went on; the drain answered `draining` twice, naming block `0.pbsserver`; 9 rows over GPU pins `0` and `1`; one pool job at most, none after the drain, idle-released |
| `mep_campaign_min_blocks_refused` | the ask and the yes refused; the same pool proposed with `min_blocks` 0; nothing opened, no job |

The cells now run in the sweep's scripted cells (`pbs_mep`).

### Phase 4: shared service, restricted profile, Python API

**Scope:**
- the per-user daemon and thin stdio proxies (D1): started on demand, Unix socket, version check and restart, `AgentView`s keyed by the proxy's agent id;
- round-robin admission;
- the `restricted` profile, described as a convenience;
- `hpc_bridge.api`;
- loam option 2.

A harness's swarm with a node and a persistent session per agent is designed apart, in [[Agent swarms]] (2026-12-02): a swarm-scoped core in the server process, not this phase's daemon (D9 there narrows D1).

**Failing-first scenarios:**
- **`swarm_two_agents_one_pool`**: one UEP; no `RESOURCE_CONFLICT`; fair shares.
- **`agent_survives_session_timeout`**.
- **`daemon_outlives_chat_collects`**: the last proxy exits mid-campaign; results that arrive later are still collected inside the 30-minute window.
- **`daemon_upgrade_mid_campaign`**: a newer proxy meets an older daemon; nothing is lost and nothing double-admits.
- **`service_restart_resumes_operator_envelope`**.

**Harness work:** a multi-client operator. Run quota-heavy cells `SERIAL`, with trivial tasks, under the shared identity.

## 11. Spikes

Run 2026-10-30 on a fake cluster unless noted; evidence in [[Batch spikes 2026-10-30]]. S3 and S6 ran live on Polaris on 2026-11-30; evidence in [[Batch spikes Polaris 2026-11-30]].

1. **S1 (run):** does an AMQP ack remove the REST copy, and what do two consumers on one group do? The copy survives (+1 and +60 min, re-reads too); two processes swallowed 7 of each other's 16 results, and REST recovered them.
2. **S2 (run).** Unfetched results by REST and by AMQP at 35, 60 and 180 min after completion: all readable by both channels at +34 and +57 min. The +180 min read was not run (the stack was pulled down for the night), so survival past an hour stays open; nothing in the design rests on it.
3. **S3 (run, Polaris, 2026-11-30).**
   - **S3a:** an unknown key gives a distinct UEP. Two `hpcb_pool` values gave two UEPs, each with its own PBS job.
   - **S3b (free):** every pool key renders; `idle_heartbeats_soft: 10` and `idle_heartbeats_hard: 5760` are literals.
   - **S3c (D6):** a `min_blocks: 1` UEP exits when idle, about 5.8 min after its last result, and its block ends with it; nothing relaunched.
4. **S4 (run).**
   - **A lost-response POST retried by the SDK ran twice,** and the client knew one.
   - **`RESOURCE_CONFLICT`** in 3 of 3 two-process first-submits.
   - **Rate limit:** no 429 within 30 GETs in 1.9 s or 22 POSTs in 3.1 s, and no rate-limit headers; the scope is unknown.
5. **S5 (run).** An SSH abort stays ended in either order, and a SIGTERM'd UEP cancels its own blocks. Orphaned tasks stay `pending`. A stray submit with the retired config revives the UEP in 18 s.
6. **S6 (run, Polaris, 2026-11-30).** Through ALCF IRI, on a block the Polaris MEP started:
   - IRI lists and cancels it (204; gone in under 40 s), but its job record has no job name or output path, so it cannot list a UEP's jobs.
   - A block cancelled while a window task is queued relaunches, 60 s later, on the same UEP.
   - The consent: IRI's own login (`alcf-tokens`, a Globus scope of ALCF's), with 48-hour tokens.
7. **S7 (run, read-only).** Delta fixes a single block and 4 workers; Anvil renders block counts but fixes 128 workers; neither renders accelerators, drain or idle (§7's gate).
8. **S8 (run, Slurm and PBS).**
   - `SLURM_JOB_END_TIME` is exact, and `%L` is within +1 s.
   - PBS `stime` + walltime is good to 1 s from the compute node; `resources_used.walltime` lags.
   - A task outliving its block returns `ManagerLost` about 105 s after the block dies.

## 12. Risks and decisions

**Risks** not covered above: parsl skew on MEPs (Polaris requires exactly `2026.02.23`); the user's token readable by any task (stated, not fixed); facility limits shared with people (explain a rejection, never retry it); test cost and quotas (hermetic tests first, `SERIAL` cells).

**Decisions for the maintainer:**

**D1. The process model for many agents.**
- (a) `serve --http` with a shared `Core` and FastMCP's bearer auth.
- (b) A local daemon behind thin stdio proxies.

**Decided (b), 2026-10-30.** Every client we test keeps stdio. The daemon starts on demand and outlives the chats, so the collector runs with no agent connected. A Unix socket keeps the daemon off the network. HTTP can be added to the same `Core` later, for agents on other hosts (§6).

**D2. A recognised hand submit while an envelope is open.**
- (a) Refuse it.
- (b) Keep #176's advisory.
- (c) Gate and adopt: answer `needs_confirmation`; on a yes it runs, and its id is put in the ledger, reserved, metered (on SSH) and cancelled by stop.

**Decided (c), 2026-10-30.** It answers #176's "the user may have asked for exactly this job" ([[notices]]). It keeps `SKILL.md`'s in-block `sbatch` on compute-only facilities working, where a MEP-adopted job is reserved at its full requested size. And it does not teach models to hide a submit inside `bash -c`.

**D3. Campaign on MEPs, which have no cancel channel.**
- (a) Offer it drain-only, per facility, once `renders()` proves the keys: Polaris now; Delta and Anvil after S7; globus-labs after its re-prove.
- (b) Withhold it until a cancel channel exists.

**Taken (a), 2026-10-30.** `draining` is already final there, and the bound in §3 is honest.

**D4. Facility REST APIs (ALCF IRI, NERSC SF API).** They would enable "drain, then cancel the idle blocks" on a MEP, not ending the endpoint, and they need a new consent scope.
- (a) Spike S6 now; build it opt-in after V1's consent work.
- (b) Never.

**Taken (a), 2026-10-30.** **Deferred, 2026-11-30, after S6:** in the usual case an IRI cancel saves at most about 5 minutes per block, since the UEP's idle exit ends it anyway (otherwise a held block can bill on to its walltime); it cannot end the UEP or find a pool's blocks; and it needs its own consent flow. Revisit only for a "stop now" need.

**D5. Login-node policy, and the substrate for SSH pools.**
- (a) Annotate the entries, add a "persistent login-node process" line to `connect_facility`'s terms, ask SDSC and NERSC, and use a per-campaign UEP with parsl blocks once the sites answer.
- (b) Run an endpoint inside a scheduler job: `scancel` ends it honestly, and the login node stays clean. It needs outbound AMQP from compute nodes and a registration per job.

**Decided 2026-10-30: annotate only.** Mark the affected registry entries with the policy and add the "persistent login-node process" line to `connect_facility`'s terms. Don't ask SDSC or NERSC. Campaigns proceed everywhere, with the per-campaign UEP substrate. Option (b) stays an idea, unspiked.

**D6. A loam handoff with `min_blocks ≥ 1` on a MEP.**
- (a) Refuse it until S3 proves the UEP exits when idle.
- (b) Allow it with `worst_case: unbounded` and `release` naming the `daemon.pid` removal.

**Taken (a), 2026-10-30.** Terms the user cannot bound are not consent to a number. loam uses `min_blocks: 0` until S3 answers.

**Lifted where proven, 2026-11-30, after S3c.** A MEP handoff with `min_blocks ≥ 1` is allowed only where the template fixes the UEP's idle exit. **Proven** means the template's top-level `idle_heartbeats_soft` reads as a whole number above 0, and the heartbeat is known: the template's own top-level `heartbeat_period`, or the engine's 30 s where it sets none. A computed or absent value, or one in a branch hpc-bridge cannot judge, is not proven. Polaris qualifies (10 × 30 s). The terms say a block stays while work moves and usually ends about 6 minutes after the last result, at the latest at its walltime; they count a full walltime for each held block (fix round 1: the idle count can restart, and parsl never starts a block to keep `min_blocks` without work, which also refutes this decision's premise). Elsewhere it is still (a), with reason `mep_min_blocks`.

## See also
[[Batch spikes 2026-10-30]] · [[Batch spikes Polaris 2026-11-30]] · [[Batch design review 2026-10-30]] · [[Cost control]] · [[Resource shapes & the spend floor]] · [[Next priorities 2026-10]]
