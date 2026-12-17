# Node telemetry: the prototype

> [!abstract] In one line
> **A prototype, built 2026-12-15 (overnight; branch `feat/steward-telemetry-dashboard`, a draft PR).** Step 7 of [[Stewards]]: a local, read-only page of node health over time, where the health data is **telemetry from the steward agents on the nodes** and hpc-bridge's ledger adds only what holds each node or slice and what it bills. Three parts: a **telemetry role** in the node program ([[counterpart]]: the steward samples /proc, its job's cgroup and nvidia-smi once a minute into its record's existing mailbox), a **reader** in hpc-bridge ([[telemetry]]: the samples kept, joined with the ledger, flagged by fixed rules), and **the page** ([[dashboard]]: `hpc-bridge dashboard`, one self-contained HTML file, or served on 127.0.0.1). **On by default for every user since 2026-12-16** (the user's decision, with the stewards), behind one flag, `HPC_BRIDGE_TELEMETRY` (`0` turns it off alone), which rides `HPC_BRIDGE_STEWARDS` (`0` turns both off). What a user is told — every field below, and what is never sent — is `docs/user/stewards.md`.

_The user's clarification (2026-12-15): the dashboard's node-health data is telemetry FROM THE STEWARDS; the stewards sampled no resource use before (only liveness and process state). The hosted academy-dashboard comes later, with its author; nothing here talks to it._

## 0. The calls in brief

1. **The telemetry role rides the steward's own process**, never a process of its own. A process of its own would cost another ~80 MB a node (A5) and another registration on the exchange; the steward is already one process per node for jobs (§15 of [[Stewards]]: the node's shared steward process) and one per block.
2. **Its switch travels in counterpart.json** (`telemetry_s`: the period, 60 s), which the install writes for the facility home — not on the job script's command line and not in a block's config. So no frozen, hashed `job.sh` changes, and no block config (and so no user endpoint, no wire hash) changes with the flag: flipping it can never start a second billed block (the §7 warning box of [[Stewards]]). Off, counterpart.json is byte for byte what it was. The node it samples is shared, so a facility-home setting is the right grain.
3. **One flag, read in one place:** `config.telemetry()` reads `HPC_BRIDGE_TELEMETRY` (default `config.TELEMETRY_DEFAULT`: `True` since 2026-12-16, `False` before), once at start (`server.TELEMETRY`, `AppCtx.telemetry`), as `HPC_BRIDGE_STEWARDS` is read. It rides the stewards: `telemetry.on(app)` is both flags. Flipping the constant was the whole change to make it the default.
4. **Samples go into the record's existing mailbox**, as events do (a `sample` event: the next `seq`, pushed like a heartbeat — once, bounded, never resent). Any read of that mailbox keeps them (`stewards.read`'s `keep`), in a ledger table of their own (`node_sample`). A sample never moves a steward row, its evidence, an answer, or a job, block, campaign or envelope row.
5. **Rule-based flags only**, the most valuable first: GPU idle while billed. Silence is "unknown", never an end.
6. **The page reads the ledger only** and fetches nothing: its styles and its small hover script are inline.

```mermaid
flowchart LR
  subgraph node [a compute node]
    P[/proc · the job's cgroup · nvidia-smi/] --> T[the steward's telemetry role<br/>NodeSampler, once a minute]
  end
  T -- "sample (next seq, bounded)" --> M[(the record's mailbox<br/>on the exchange)]
  S[hpc-bridge server] -- "read once a minute (telemetry on), and every steward read" --> M
  S -- "node_sample rows" --> L[(the ledger)]
  L -- "who holds it · what it bills" --> D[hpc-bridge dashboard<br/>one HTML file / 127.0.0.1]
```

## 1. The telemetry role (the node program)

**What it samples** (`counterpart.NodeSampler`, standard library only, one per process: `node_sampler()`):

| Field | From | What |
|---|---|---|
| `node_cpu_pct` | /proc/stat | **fallback only** (below): the node's CPU use since the last look, % of all its CPUs |
| `load1` | /proc/loadavg | **fallback only**: the node's 1-minute load |
| `ncpu` | /proc/stat | how many CPUs /proc/stat lists (the node's size) |
| `mem_total_mb` | /proc/meminfo | the node's memory (its size) |
| `mem_used_mb` | /proc/meminfo | **fallback only**: total less `MemAvailable` |
| `job_cpu_used` | cgroup `cpu.stat` `usage_usec` (v2), `cpuacct.usage` (v1) | cores busy since its last look |
| `job_cpus` | `cpuset.cpus.effective` (v2) / `cpuset.cpus` (v1), else `cpu.max` | the job's CPUs |
| `job_mem_mb`, `job_mem_limit_mb` | `memory.current` / `memory.max` (v2), `memory.usage_in_bytes` / `memory.limit_in_bytes` (v1) | in use; its limit (`max`, or v1's huge number: none) |
| `job_oom_kills` | `memory.events` `oom_kill` (v2), `memory.oom_control` (v1) | the cgroup's OOM kills |
| `gpus` | `nvidia-smi --query-gpu=index,uuid,utilization.gpu,memory.used,memory.total --format=csv,noheader,nounits` | the JOB's own GPUs only (`job_gpus`, below), at most 16: `{util, mem, total}`, N/A as null; each GPU's index and UUID only pick the job's, never sent |
| `unknown` | — | what could not be read: `node`, `cgroup`, `gpu`, `sample` |
| `period_s` | counterpart.json | its period |

Each sample is a v1 event (`v`, `kind: sample`, `agent`, `seq`, `t`, `record`, `scheduler`, `job`, `task`, `host`) plus those fields: under 2 KB with 16 GPUs (a test pins it). No path, no user name, no command line is ever sent: numbers only.

**Data minimisation (the readiness review, B2, 2026-12-16).** On a shared node the node's own use — `node_cpu_pct`, `load1`, `mem_used_mb` (`counterpart.NODE_WIDE`) — also describes other users' work. They are sent only as a **fallback**, where the job's own cgroup cannot be read: the sample then names `cgroup` in `unknown`, which flags them as node-wide (the page labels its charts "node-wide (its job's cgroup unread)"). Where the cgroup is read, they are left out of the sample altogether. The node's size (`ncpu`, `mem_total_mb`) describes nobody's work and always goes.

### 1a. Exactly what a sample sends (for the disclosure)

One JSON object a period, into the record's own mailbox on the exchange (`Steward.sample_event` keeps only these keys; `telemetry.clean_sample` keeps only these on the laptop). Every key a sample can carry:

| Key | Always | What |
|---|---|---|
| `v` | yes | the schema, 1 |
| `kind` | yes | `"sample"` |
| `agent` | yes | the steward's Academy agent id (a UUID) |
| `seq` | yes | its event counter |
| `t` | yes | the node's clock (Unix seconds) |
| `record` | yes | hpc-bridge's label for the record (`job-<12 hex>`, a block's or campaign's label) |
| `scheduler` | yes | `slurm` or `pbs` |
| `job` | yes | the scheduler's job id |
| `task` | yes | an array task's index, else null |
| `host` | yes | the node's hostname |
| `period_s` | yes | the sampling period (60) |
| `ncpu` | yes | the node's CPU count |
| `mem_total_mb` | yes | the node's memory |
| `job_cpu_used` | yes | the job's cores in use since its last sample (its cgroup's CPU time) |
| `job_cpus` | yes | the job's CPUs (its cpuset, else its CPU quota) |
| `job_mem_mb` | yes | the job's memory in use (its cgroup's) |
| `job_mem_limit_mb` | yes | the job's memory limit (null: none) |
| `job_oom_kills` | yes | its cgroup's OOM-kill count |
| `gpus` | yes | null, or at most 16 × `{util, mem, total}`: utilisation %, memory used and total MB of each of **the job's own GPUs**, read only where the job's cgroup is the steward process's own; never a GPU that may be another job's (below) |
| `unknown` | yes | which parts could not be read: any of `node`, `cgroup`, `gpu`, `sample` |
| `node_cpu_pct` | only where `cgroup` is unknown | the node's CPU use, % of all its CPUs |
| `load1` | only where `cgroup` is unknown | the node's 1-minute load |
| `mem_used_mb` | only where `cgroup` is unknown | the node's memory in use |

A value that could not be read is null. Nothing else: no path, no user name, no process name, no command line, no environment. On the laptop the ledger keeps each sample's numbers (`body`) with its `agent`, `seq`, record, `host` and both clocks, for at most 7 days (`telemetry.KEEP_S`), at most 1440 a steward and `ledger.SAMPLES_MAX` (300,000) in all.

**Whose GPUs (the review's round 2, 2026-12-16).** Where a site does not constrain devices, nvidia-smi lists every GPU of the node — other users' too — even where the job's cgroup is readable. `counterpart.NodeSampler.job_gpus` keeps only the job's own: those its `CUDA_VISIBLE_DEVICES` names, else its `SLURM_JOB_GPUS` (indices or UUIDs, matched to nvidia-smi's `index` and `uuid`; empty or `-1`: it holds none — no GPUs, nothing unknown). Round 3 sends less wherever ownership is not certain: on Slurm (`SLURM_JOB_ID` set) a list counts only where Slurm corroborates it for this job (`SLURM_JOB_GPUS` or `SLURM_GPUS_ON_NODE` set; a bare `CUDA_VISIBLE_DEVICES` may be the submitter's, inherited); `NoDevFiles` is no list (it had read as "holds none", and a busy GPU node's job then read CPU-idle); and nothing is inferred from the job's CPUs (on cgroup v2 with cores unconstrained its cpuset is the parent's, every CPU). Otherwise — no list, none to trust, a MIG device, a name no GPU answers to — `gpus` is null and `unknown` names `gpu`. The environment read is the steward process's, which is the job's whose cgroup it shares (the only job whose GPUs are ever read).

**What the page and `--help` say a sample holds:** `config.TELEMETRY_SAMPLE_WORDS` ("its job's CPU use, CPUs, memory use, memory limit and OOM kills; the node's CPU count and memory size; the utilisation and memory of the job's own GPUs, never another job's; the node's own CPU, load and memory use only where the job's cgroup cannot be read; numbers only").

**Turning it off, and how fast it lands** (`config.TELEMETRY_OFF_WORDS`, said on the page and in `hpc-bridge dashboard --help`; reworded in round 2 to match the code): `HPC_BRIDGE_TELEMETRY=0` (or `HPC_BRIDGE_STEWARDS=0`) in **every** hpc-bridge server's environment, then a restart. A server with it off keeps no sample (`telemetry.sample_of`) — but one still on, bound to the same endpoint, reads the same mailboxes and keeps them (`_to_read` scopes by endpoint, not by server). The next install on a facility rewrites its counterpart.json without `telemetry_s`: on an SSH route, the next steward placement's (`stewards._install`); on a facility endpoint, its next session block's lay-down (`lay_down_soon` — a placement there installs nothing). A running node process used to read counterpart.json once, at its start, so it sampled until its job ended; it now reads it again at each tick when the file changed (`counterpart.TelemetrySwitch`: one `stat` a tick), so it stops within a minute of that install, and starts again if the period comes back. Where no further install happens, running stewards sample until their jobs end; what they send is never kept by a server with telemetry off. Samples already kept expire after 7 days, pruned even with telemetry off (§2).

**Which cgroup is the job's.** Read from `/proc/<the job script's pid>/cgroup` (`Steward.parent`: its own process's parent, or the shared process's `batch`), cut at its JOB's level — Slurm's `…/job_<id>` (every step of the job under it), or PBS's (and Torque's) directory named by the job's id under `jobid/`, `pbspro/` or `torque/`. A path with no job level (`/`, `/system.slice/slurmd.service`, a `user.slice` session) is shared with other work, so it is never read as the job's: the cgroup is `unknown` (review round 1; on v1, per controller — cpuacct at `/` is left out while memory at the job's level is read). A path that climbs (`..`) or is not absolute is refused. v2 and v1 (Slurm's `/slurm/uid_N/job_M/…`) are both read.

**Whose GPUs.** nvidia-smi lists the GPUs the CALLING process's cgroup may see. So a sample carries GPUs only when the job's cgroup — at its job's level, never a shared one — is the steward process's own: a block's steward (its own process, in the block's job), and the job that carries a node's shared steward process. Another job served by that shared process gets `gpu` unknown (it would be the carrier's GPUs). Where a site does not constrain devices, nvidia-smi lists every GPU of the node: since round 2 only the job's own are kept (`job_gpus`, the "Whose GPUs" paragraph of §1a's section), and none where they cannot be told apart.

**Bounds** (every wait bounded but two, below; rate-limited):
- the period: counterpart.json's, held within `TELEMETRY_MIN_S` (30 s, the rate limit) and `TELEMETRY_MAX_S` (1 h); absent, zero or not a number: no samples;
- the node's numbers: taken once per half period for every agent of the process (one monitor per node: the shared process serves every job there);
- each file read at most `READ_MAX` (64 KiB); no nvidia-smi: no GPUs, nothing unknown;
- nvidia-smi by `Popen`, every wait ON it bounded (review round 1): its output within `SAMPLE_CMD_S` (5 s), else it is killed and given 1 s more — and, still there (a process in uninterruptible sleep, a wedged GPU, does not die of a kill), KEPT but never waited on: while it lives (`poll`) no other nvidia-smi starts and the GPUs read `unknown` (review round 2: one was started every back-off, each with an open pipe, for good); then not run again for `GPU_BACKOFF_S` (5 min). Its spawn and the PATH lookup (`which`) are NOT bounded: a sample thread lost in either is one of the `SAMPLE_THREADS` (2), after which every sample reads `unknown` at once. The GPU lock is never waited on: a probe still running makes every later read `gpu` unknown at once, so nothing queues behind it;
- **one round a tick for every job of the process** (the readiness review's L4: an array's tasks packed onto one node, each an agent of its shared process, waking on the same tick — two sample threads lost 28 of 32 of them): the agents of a process share its ticks (`until_tick`: every period, at a phase of the process's own, never under half a period after the last), so they ask together; `SampleRounds` takes every ask waiting — and every ask that comes while it works, in its next pass — on ONE daemon thread, reading the node once and each job's own cgroup, then hands each its sample. Other processes (other nodes) tick at other moments, so the exchange is not hit by every node at once;
- one whole sample at most `SAMPLE_S` (10 s), on that DAEMON thread (`sampled`), at most `SAMPLE_THREADS` (2) such threads at once — never the event loop's default executor, which the steward's calls (`serve`: `status`, `end`, a facility endpoint's only cancel) and its exchange client's name lookups (every push) need. A thread stuck in a read for `SAMPLE_S` (a wedged GPU) no longer serves the round: the next ask starts another while a slot is free. A reader stuck for good costs one thread, holds nothing else up and never keeps the process from exiting; past the bound, or with no thread free, `unknown: [sample]`;
- its push at most `CALL_S` (10 s), once, never resent (the next one supersedes it).

**Never a reason to stay up.** The loop (`JobSteward.take_samples`) waits on the agent's shutdown; nothing is sampled past the steward's terminal event (`Steward.sample_event` answers none, as `heartbeat` does); a sample that fails is logged and said unknown, never raised. The steward's lifetime, its signals and its job script are exactly what they were. With counterpart.json naming no period the loop samples nothing and looks at the file again every `TELEMETRY_LOOK_S` (60 s).

**One monitor per node, with one caveat:** a node running both a block's steward (its own process) and a job's shared steward process has two samplers, each reading /proc once a period. Cheap, and logged as a todo.

**Multi-node jobs:** a job's steward runs where job.sh runs, the job's first node; its other nodes are not sampled (a todo).

## 2. The reader (hpc-bridge)

- **Keeping samples.** `stewards._read`'s `keep` hands every message that is not a steward event to `telemetry.sample_of` (`clean_sample`: every number typed and bounded, at most 16 GPUs, `unknown` only names it knows, a host that does not look like one dropped) when telemetry is on, else drops it as before. A read's samples are kept together, in ONE ledger transaction after the read — however it ended, a cancel included (`telemetry.keep_samples`; the review's L5: a backlog was one transaction a sample on the event loop). Not moved to a thread: the ledger's one SQLite connection is shared by the loop, and transactions from two threads on it would interleave. A copy read twice is kept once (by agent and seq).
- **Never a login (the review's B1).** academy-py 1.0.0 forces a Globus login for the hosted exchange whenever its factory is built with no token, and on every 403's retry: a URL on stdout — the MCP server's JSON-RPC channel — and a prompt on stdin, on the event loop. Now: a read (and `stewards.ask`) goes ahead only with a token `_token` gives, or one still good for the read, or none needed; otherwise it records "not read: no exchange token here (consent)" and sends nothing (`stewards._no_token`). [[exchange]]'s client never builds a factory with no token where one is needed (`NoExchangeToken`), clears every factory's `_auth_method` (a 403 fails as a 403), and replaces Academy's `get_auth_headers` in the process with one that refuses any login (`guard_login`, `LoginRefused`). tests/test_exchange_auth.py pins all of it against the real client, every interactive entry made to fail the test.
- **The table** `node_sample` (`agent`, `seq`, `kind`, `ref`, `host`, `t` its clock, `at` our clock, `body` JSON): `create table if not exists`, so an existing ledger gains it on open; no existing table changes. Bounded: `ledger.SAMPLES_KEPT` (1440: a day at one a minute) per steward, `ledger.SAMPLES_MAX` (300,000 rows, ~200 MB at a 4-GPU node's ~700 bytes a row) in all, and none older than `telemetry.KEEP_S` (7 days). **Pruned on a timer whatever is live** (the review's L1: it ran only inside a read pass, so never with nothing live): `telemetry.housekeep` at most hourly (`PRUNE_EVERY_S`), ONLY from the telemetry loop's own task — which runs with telemetry on, and with it off while the ledger still keeps samples (`Ledger.has_samples`), ending once none is left — and by the page at each load (`telemetry.prune`). **In bounded transactions** (round 2: one transaction over 300,000 expired rows held the event loop and the ledger's write lock ~3 s, and it ran at the bind and at a placement under `app.lock`): `Ledger.prune_samples_chunk` deletes at most `PRUNE_CHUNK` (5,000) rows a transaction, and `telemetry.prune_async` yields the loop between chunks; nothing prunes at a placement or on the bind's path. **No VACUUM:** it rewrites the whole ledger (every session's) under an exclusive lock; the pages a prune frees are reused by the next samples, so the file stays near its high-water mark, which `SAMPLES_MAX` bounds.
- **The reads.** With telemetry on, this process reads its live records' mailboxes once a minute (`telemetry.ensure_reads`, started on the same occasions as the stewards' rotation: a placement that made a mailbox, and at bind; it lives with the process — with nothing live a pass is one ledger query): `read_once` — `_to_read` (the review's L2): `Ledger.live_steward_boxes(endpoint_id=…)` for **this process's bound endpoint only** (none bound: none; never another server's records, whose exchange may differ), **on this process's exchange only** (a box on another is left alone, with no `read_error` written for it), less the boxes whose mailbox the exchange said is gone (never read again by the loop) and those whose reads keep failing (each waits `READ_EVERY_S` × 2^(failures−1), at most `READ_BACKOFF_MAX_S`, 15 min; a success clears it), at most `READ_BOXES_MAX` (200), newest first. Each through `stewards.read_how` (so its events are kept as evidence too, the same way), at most `stewards.CALLS_AT_ONCE` at a time, each bounded by `stewards.READ_S`, `READ_BUDGET_S` (10 s) in all, **over one HTTP session** (`exchange.one_session`: one TLS handshake a pass, not one a mailbox; tests/test_exchange_pass.py). **A read the pass's limit cuts short writes no `read_error`**: one that times out with less than `stewards.READ_FAIR_S` (2 s) to run says `cut`, and one the pass cancels records nothing. It reads the exchange only: it never reaches a block. These reads DO change evidence as any read does (review round 1 corrected the claim that they did not): they take the stewards' events off the exchange and keep them, and record each read's outcome (`read_at`, `read_error`) — so answers' evidence reads fresher, or `unread` after failed reads. The evidence rules themselves are unchanged.
- **The join** (`telemetry.view(led, now, hours)`): for each steward box open, or closed within the window, one `Holding` per steward heard (its current one — the newest started — and any earlier run with samples in the window), or one saying none is heard yet for a live record. The ledger adds:

| Record | Holder | Live (bills now) | What it bills |
|---|---|---|---|
| job | `job <id> · envelope <id>`, its session | `job.state == running` | its hold as its envelope counts it (`ledger.job_hold`): "holds W: its worst case, until the meter reads the scheduler's accounting", then charged plus committed; GPU-billed when `job.gpus` > 0 or its unit names GPUs |
| block | `block <request>`, its session | up, not ended | "held N h so far: the scheduler bills its nodes while it is held"; never GPU-billed (its requested GPUs are not in the ledger: a todo) |
| campaign | `campaign <id> · envelope <id>` | not closed | its reservation's hold and its envelope's, read from the job rows (`Ledger.envelope_held`, as `ledger.ceiling_share` reads them) — never the tick-only spent/committed columns; GPU-billed when its envelope's unit names GPUs |

  **A record whose current steward is sampling** (its newest sample within 3 periods) counts as running and billing until the scheduler says it ended — a block before its `up_at`, a job still `queued` in the ledger — and says so (review round 1).

  Nothing here computes a charge: the billing words are the meter's numbers or the time held, so they never understate the bill.

  **The rate now, never understated (the readiness review's B3, 2026-12-16).** The page's "billed now" and each holder's "now X/h" are the ledger's rates, not anything heard:
  - **a job's rate is per task** (`jobs.Spec.rate`), so the record's is that times the tasks that may bill now (`telemetry._tasks_now`): one job, 1; an array, as many as may run at once — its throttle, else every task — less the tasks the meter's count (`array_counts`) says ENDED (at least 1 while it runs), and never fewer than its tasks heard sampling now (distinct scheduler tasks). Only the ended count is taken from the meter (round 2): it only grows, so a stale count can only overstate; the RUNNING count read 10 minutes before (1 running, 9 pending) had shown 2.0/h where up to 20/h may bill, and the meter counts a task it did not list as pending. A node's rate is the per-task rate over the task's nodes. (It was the whole record's, shown as the per-task figure: 10 tasks at 2.0/h read "2.0/h", the truth 20.)
  - **what the ledger says bills decides** (round 2): a record live by `Ledger.live_records` is live on the page whatever its stewards said — a block still up whose steward sent `ending`, a job still running after its steward's `exit` (a requeue, `end()`, a cancel that did not take) had dropped out of "billed now"; it now counts, said "its steward reported its end; the ledger says it still bills".
  - **a block bills its nodes** — the ledger's node count, recorded at the confirmation (`block.nodes`, from its config's `nodes_per_block`) — a node-hour an hour each while up; a block recorded before that column is "a rate not known here", never its stewards heard (which it was: one heard of four read 1/h).
  - **every record the ledger says bills now counts**, heard or not (`Ledger.live_records`: a job running — not a campaign's reservation, which its campaign stands for —, a block up, a campaign open): one with no steward heard yet, or none at all (a facility whose nodes cannot reach the exchange, a placement that answered none, one placed with stewards off) is ONE row on the page, not reporting (a gap every minute, standing for its nodes in the fleet line's count), with why — and its rate counts in "billed now". (They were left out, or named only in the footer.)
  - **a node never heard** says what it billed while unknown is unknown — never "0 … so far".
  - A campaign's rate is still "not known here" (said, never 0).

  tests/test_dashboard_billing.py pins the figures against the ledger's rates for an array, a multi-node block, a record never heard and records with no steward, and runs THE PAGE ITSELF in jsdom (`tests/dashboard_dom.js`: the fleet line, each holder's drawer) where jsdom is on the machine (`HPCB_JSDOM`; nothing downloaded).

## 3. The flags (fixed rules)

| Flag | Level | Rule |
|---|---|---|
| OOM kill | critical | its job's cgroup counted an OOM kill (newest sample), whatever the record's state |
| GPU idle while billed | serious | live and GPU-billed on positive evidence only (its requested GPUs or GPU-hour terms; never because nvidia-smi listed some), and every GPU its job sees under `GPU_IDLE_PCT` (10 %) in each of its last `IDLE_N` (5) samples, one stretch (no gap over `GAP_PERIODS` periods) |
| Memory near its limit | warning | at least `MEM_NEAR` (90 %) of its job's memory limit, newest sample |
| CPU idle while billed | warning | live, and its job used under `CPU_IDLE_PCT` (5 %) of its CPUs in each of its last 5 samples, one stretch — with its GPUs idle too, or none seen, none unknown and none billed (a few CPUs feeding busy GPUs is not idle) |
| Not read lately / no sample yet / no sample lately | unknown | live, and our last successful read is older than `SILENT_PERIODS` (3) periods; or no sample read yet; or nothing for 3 periods before a read of ours that succeeded |

Both idle rules speak of now, so they hold only while the newest sample is recent (read within 3 periods of now); stale samples say nothing of now, and silence is said instead. Silence counts only after a read of ours that succeeded (a sleeping laptop is our silence). `unknown` is not a status: the page draws it in the secondary ink with a hollow "?" and says "unknown", nothing more. No flag's words say a node is down, dead or lost (a test pins it).

## 4. The page: the timeline wall

- **Picked by the user (2026-12-16): the design survey's direction C, the timeline wall** ([[dashboard]] has the layout in full). One row per holder (job, block or campaign), ordered by waste so far, each expanding to one row per node; one cell per minute across the window, now at the right; a collapsed row shows, minute by minute, the share of its nodes idle while billed (magenta ◐), at memory risk (amber ▲), not reporting (grey hatch, ?), an OOM kill (red ✕); flags on the left, idle while billed accrued on the right; a shared crosshair; a holder's heatmap and a node's small multiples in a drawer; one time-window control and one filter row (facility, holder kind, flag).
- **Its data** is [[telemetry]] `timeline(led, now, minutes)`: `view`'s holders (their billing words, unit, rate, live state — never understated) with one per-minute series per node, from the stewards' samples, bounded to the window (180 columns at 3 h): the job's CPU and memory (the node's where its cgroup was never read, said so), the node's CPU, memory and load per CPU, each GPU's utilisation and memory, the GPU part unknown, and the minutes an OOM kill was counted. 255 is no reading: **a gap stays a gap**, never interpolated; the last column holds the last whole minute and the one now running. The page applies the flag rules minute by minute with `flags_of`'s thresholds (passed in the data); silence stays grey "unknown"; a node whose run ended is "not held" after its end, never silent.
- **Units** stand apart: a holder's bill in its own unit (an envelope's, a block's node-hours); its idle time in that unit where a node's rate is known, else in node-hours; the fleet line sums per unit only.
- **`hpc-bridge dashboard [--state-dir DIR] [--out FILE] [--hours H]`** writes one self-contained HTML file (default `<state dir>/dashboard.html`); **`--serve [--port N]`** serves it on 127.0.0.1 only (`ThreadingHTTPServer`), rebuilt from the ledger at each load, the page reloading itself every 60 s; any other path is 404, and a Host header naming anything but `localhost` or `127.0.0.1` (any case, any port) is 403 (DNS rebinding). It never creates a ledger just to look (no ledger: exit 1). The page writes the home directory as `~`. Its writes to the ledger are two, said in its docstring and `--help` (the review's minor note: it claimed to "read only" while `Ledger.open` writes): opening it (`Ledger.open` adds any table or column an earlier build's file lacks) and the samples' prune.
- **How to turn telemetry off** is on the page (its footer) and in `hpc-bridge dashboard --help` (`config.TELEMETRY_OFF_WORDS`, §1a; the review's B2 — the prototype's test had forbidden naming the flag there).
- **Node-wide charts** appear only where a node sent node-wide numbers (its job's cgroup unread), labelled "node-wide"; where the cgroup was read, the drawer shows the job's own CPU and memory only and says why (§1).

## 5. How to see it

- **Demo, no facility:** `uv run --offline python scripts/dashboard_demo.py --out /tmp/hpcb-dashboard-demo.html` (or `--serve`) builds a throwaway ledger — ~600 made-up nodes in 30 holders (job arrays, campaigns and their pool blocks, session blocks, jobs) on three made-up facilities, three hours of SIMULATED samples read through hpc-bridge's own code (`telemetry.clean_sample`, `Ledger.add_samples`) — and writes the page (~2.2 MB; built in about 4 s). The page says its samples are simulated. Its scripted problems are the design mockup's: a GPU job array whose last 20 of 64 tasks stall for 40 minutes, a 2-node GPU job idle for 18, memory creeping toward its limit on 24 nodes, two OOM kills, a 16-node block silent for 15 minutes, one silent node in a 128-block campaign, an idle 8-node CPU job, a GPU part unknown for 20 minutes, a 9-minute gap on 6 nodes, random dropped samples.
- **Real:** nothing to set (both on by default since 2026-12-16): the next install writes `telemetry_s` into the facility home's counterpart.json, and stewards started after it sample. Then `hpc-bridge dashboard --serve`.

## 6. What was run

- Unit, hermetic: `tests/test_telemetry_node.py` (the sampler against /proc and cgroup trees under tmp, v2 and v1; nvidia-smi a callable handed in — nothing put on a PATH; bounds; the event), `tests/test_telemetry.py` (the flag, both settings of counterpart.json, the reads with telemetry off and on, evidence unchanged, `clean_sample`, the ledger, the view and every rule's edges on the demo's scenarios), `tests/test_dashboard.py` (self-contained, escaped, dark mode, flags with icons, gaps, the command, `--serve` on loopback).
- Local exchange (Academy's own server on 127.0.0.1, the shipped file run as job.sh runs it): `tests/test_steward_exchange.py::test_with_telemetry_its_samples_go_into_the_same_mailbox_between_its_events` — samples between heartbeats, one seq each, none after the exit, each passing `clean_sample`; the existing first test of that file stays the proof that without the period no sample is sent.
- Linux: `tests/test_telemetry_node.py` in the fake node image (`hpcb-fake`, Python 3.12, cgroup v2), the real /proc and cgroup read (39 passed); the local-exchange test on CI's Linux jobs.
- **The readiness review's fixes (2026-12-16, before the default flips):** `tests/test_exchange_auth.py` (B1: the real client, every interactive login entry made to fail the test — Academy as shipped does log in; hpc-bridge's never: no token, a 403, the guard, the server's reads), `tests/test_dashboard_billing.py` (B3, with the page in jsdom), `tests/test_exchange_pass.py` (L2: one HTTP session a pass, against Academy's own server), and in `tests/test_telemetry.py` / `tests/test_telemetry_node.py`: the node-wide fallback, one round for 32 agents (none lost, the node read once), the ticks, counterpart.json read again, the reads' scope, backoff and cut reads, one write a read, the prune timer and the row bound. The reviewer's probes (scratchpad `work/probe_*.py`, `make_pages.py`, `run_page.js`) now read: 0 of 32 samples lost; no 9-day-old sample left with nothing live; the array's rate 20 (was 2.0), a node's 2.0 (was 0.2); no `get_auth_headers("globus")` reachable.

## 7. Cut, open, and next

- **Cut tonight:** the swarm role's telemetry (the counterpart of a swarm samples nothing yet); a per-GPU attribution by process (`nvidia-smi --query-compute-apps`) for jobs sharing a node; sampling a multi-node job's other nodes; a fake-cluster cell end to end (the local-exchange test proves the node → exchange → reader path with the real exchange).
- **Todos (plausible, not seen):** a node with a block's own steward and a job's shared process runs two samplers; a job's GPUs read `unknown` when another job carries the node's shared process; the job's cgroup is found by name (Slurm's `job_<id>`, PBS's job-id directory) — another site's layout reads `unknown`; ~~a site without device constraints shows every GPU of the node~~ (fixed in round 2: `job_gpus`); a block's requested GPUs are not in the ledger, so "GPU idle while billed" cannot fire for a block until they are.
- **Todos from review round 1 (PLAUSIBLE or site-dependent; logged, not fixed):**
  - "Memory near its limit" counts page cache: use anonymous memory, or `memory.current` less `inactive_file`.
  - On cgroup v1, `oom_kill` at the job's level misses victims counted in `step_*/task_*` below it.
  - ~~The server-side reads record `read_error` on boxes that live on another server's exchange~~ — fixed by the readiness review (L2): a pass reads only its bound endpoint's boxes on its own exchange, and writes nothing for others.
  - ~~Stale live rows keep the read loop running for good~~ — the loop now lives with the process by design (the prune's timer), and a stale box costs at most one read per `READ_BACKOFF_MAX_S` (failing) or none (gone), at most `READ_BOXES_MAX` a pass.
  - ~~Pruning runs only in a read pass~~ — fixed (L1): an hourly timer whatever is live, telemetry on or off, and the page's load.
  - The flag lives in the facility home: the last install's writer wins. ~~A long-lived node process keeps the `telemetry_s` it started with~~ — fixed (B2): it reads counterpart.json again at each tick when the file changed.
- **Todos from the readiness review (2026-12-16; logged, not fixed):**
  - **L3, the ledger's size at scale:** `SAMPLES_MAX` bounds the table (~200 MB at 4-GPU rows), but the ledger is every session's file; a 600-node fleet fills the bound in ~8 h, so the page's 3-hour window is covered and a longer `--hours` may find the oldest pruned. A separate samples file (its own SQLite, its own VACUUM) would keep the ledger small; not done: one more file to migrate and to name in the disclosure.
  - **L6, more metadata on the home filesystem:** each node process now `stat`s counterpart.json once a tick (one a minute) on the facility home — on a busy NFS or Lustre home, 1,000 nodes are ~17 metadata ops a second; still no write. Bound it if a facility objects (a longer look when unchanged).
  - ~~GPUs on unconstrained sites listed other jobs' GPUs~~ — fixed in round 2 (`job_gpus`, §1).
  - A multi-node block's nodes past its steward's are not sampled; the fleet line counts the nodes heard (its rate counts all of them).
- **Todos from review round 2 (2026-12-16; logged, not fixed):**
  - One `BadEntityIdError` (or `MailboxTerminatedError`) makes a box `read_gone` for good in this process (`telemetry._after`): a transient "unknown mailbox" answer from the exchange would end the telemetry's reads of that record until a restart. Bound it (forget after a while, or need two answers) if it is ever seen.
  - CI never sets `HPCB_JSDOM`, so the page's JavaScript billing rule (the fleet line's sums, the drawer's words) runs only where a developer has jsdom; CI checks `timeline`'s figures, not the page's arithmetic. A jsdom (or other headless DOM) in CI, offline-installable, would close it.
  - A job on a site that names no GPU list for it (a whole-node block where the scheduler sets none, a PBS site without its cgroup hook) reads `gpu` unknown: no GPU numbers there (round 3: nothing is inferred from its CPUs).
  - G4 (round 3): an index-form name (`CUDA_VISIBLE_DEVICES=2`) is matched to nvidia-smi's index, which is NVML's order; a hand-written `gres.conf` whose File= order differs from NVML's can name another GPU by the same index. UUID-form names are exact.
- **Todos from review round 2 (logged, not fixed):**
  - F5: "CPU idle while billed" is silenced wherever `gpu` is unknown — including a CPU node whose image ships nvidia-smi, and every job a node's shared steward process serves but does not carry.
  - A block is never GPU-billed (its requested GPUs are not in the ledger), so "GPU idle while billed" never fires on a REPL compute block — Delta's GPU-hour blocks included.
  - `shutil.which` and the `Popen` spawn are not bounded; each is capped at the two sample threads a process may lose.
  - A campaign's card: its envelope's figure includes its reservation's figure (wording only).
- **Next:** the hosted academy-dashboard, with its author: the same samples, forwarded or pushed (the open push-path question of the idea). The default was flipped on 2026-12-16 by the user's decision, ahead of the proof on two facilities this note had planned: so the page has data while agents use hpc-bridge. The fake-cluster steward cells still run with `HPC_BRIDGE_TELEMETRY=0` (as proven); a cell with it on is still to come.

## See also
[[Stewards]] (row 7 of §12) · [[counterpart]] · [[telemetry]] · [[dashboard]] · [[stewards]] · [[ledger]] · [[node_install]] · [[Configuration]]
