# Node telemetry: the prototype

> [!abstract] In one line
> **A prototype, built 2026-12-15 (overnight; branch `feat/steward-telemetry-dashboard`, a draft PR).** Step 7 of [[Stewards]]: a local, read-only page of node health over time, where the health data is **telemetry from the steward agents on the nodes** and hpc-bridge's ledger adds only what holds each node or slice and what it bills. Three parts: a **telemetry role** in the node program ([[counterpart]]: the steward samples /proc, its job's cgroup and nvidia-smi once a minute into its record's existing mailbox), a **reader** in hpc-bridge ([[telemetry]]: the samples kept, joined with the ledger, flagged by fixed rules), and **the page** ([[dashboard]]: `hpc-bridge dashboard`, one self-contained HTML file, or served on 127.0.0.1). Off by default behind one flag, `HPC_BRIDGE_TELEMETRY`, which rides `HPC_BRIDGE_STEWARDS`.

_The user's clarification (2026-12-15): the dashboard's node-health data is telemetry FROM THE STEWARDS; the stewards sampled no resource use before (only liveness and process state). The hosted academy-dashboard comes later, with its author; nothing here talks to it._

## 0. The calls in brief

1. **The telemetry role rides the steward's own process**, never a process of its own. A process of its own would cost another ~80 MB a node (A5) and another registration on the exchange; the steward is already one process per node for jobs (§15 of [[Stewards]]: the node's shared steward process) and one per block.
2. **Its switch travels in counterpart.json** (`telemetry_s`: the period, 60 s), which the install writes for the facility home — not on the job script's command line and not in a block's config. So no frozen, hashed `job.sh` changes, and no block config (and so no user endpoint, no wire hash) changes with the flag: flipping it can never start a second billed block (the §7 warning box of [[Stewards]]). Off, counterpart.json is byte for byte what it was. The node it samples is shared, so a facility-home setting is the right grain.
3. **One flag, read in one place:** `config.telemetry()` reads `HPC_BRIDGE_TELEMETRY` (default `config.TELEMETRY_DEFAULT = False`), once at start (`server.TELEMETRY`, `AppCtx.telemetry`), as `HPC_BRIDGE_STEWARDS` is read. It rides the stewards: `telemetry.on(app)` is both flags. Flipping the constant is the whole change to make it the default.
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
| `node_cpu_pct` | /proc/stat | the node's CPU use since the last look, % of all its CPUs (primed at start) |
| `load1`, `ncpu` | /proc/loadavg, /proc/stat | the 1-minute load; how many CPUs /proc/stat lists |
| `mem_total_mb`, `mem_used_mb` | /proc/meminfo | total; total less `MemAvailable` |
| `job_cpu_used` | cgroup `cpu.stat` `usage_usec` (v2), `cpuacct.usage` (v1) | cores busy since its last look |
| `job_cpus` | `cpuset.cpus.effective` (v2) / `cpuset.cpus` (v1), else `cpu.max` | the job's CPUs |
| `job_mem_mb`, `job_mem_limit_mb` | `memory.current` / `memory.max` (v2), `memory.usage_in_bytes` / `memory.limit_in_bytes` (v1) | in use; its limit (`max`, or v1's huge number: none) |
| `job_oom_kills` | `memory.events` `oom_kill` (v2), `memory.oom_control` (v1) | the cgroup's OOM kills |
| `gpus` | `nvidia-smi --query-gpu=utilization.gpu,memory.used,memory.total --format=csv,noheader,nounits` | at most 16: `{util, mem, total}`, N/A as null |
| `unknown` | — | what could not be read: `node`, `cgroup`, `gpu`, `sample` |
| `period_s` | counterpart.json | its period |

Each sample is a v1 event (`v`, `kind: sample`, `agent`, `seq`, `t`, `record`, `scheduler`, `job`, `task`, `host`) plus those fields: under 2 KB with 16 GPUs (a test pins it). No path, no user name, no command line is ever sent: numbers only.

**Which cgroup is the job's.** Read from `/proc/<the job script's pid>/cgroup` (`Steward.parent`: its own process's parent, or the shared process's `batch`), cut at its JOB's level — Slurm's `…/job_<id>` (every step of the job under it), or PBS's (and Torque's) directory named by the job's id under `jobid/`, `pbspro/` or `torque/`. A path with no job level (`/`, `/system.slice/slurmd.service`, a `user.slice` session) is shared with other work, so it is never read as the job's: the cgroup is `unknown` (review round 1; on v1, per controller — cpuacct at `/` is left out while memory at the job's level is read). A path that climbs (`..`) or is not absolute is refused. v2 and v1 (Slurm's `/slurm/uid_N/job_M/…`) are both read.

**Whose GPUs.** nvidia-smi lists the GPUs the CALLING process's cgroup may see. So a sample carries GPUs only when the job's cgroup — at its job's level, never a shared one — is the steward process's own: a block's steward (its own process, in the block's job), and the job that carries a node's shared steward process. Another job served by that shared process gets `gpu` unknown (it would be the carrier's GPUs). Where a site does not constrain devices, nvidia-smi lists every GPU of the node: the GPU-idle flag needs EVERY GPU idle, so a job's busy GPU keeps it off — a miss on a shared node, never a false alarm from another job's idle GPUs.

**Bounds** (every wait bounded but two, below; rate-limited):
- the period: counterpart.json's, held within `TELEMETRY_MIN_S` (30 s, the rate limit) and `TELEMETRY_MAX_S` (1 h); absent, zero or not a number: no samples;
- the node's numbers: taken once per half period for every agent of the process (one monitor per node: the shared process serves every job there);
- each file read at most `READ_MAX` (64 KiB); no nvidia-smi: no GPUs, nothing unknown;
- nvidia-smi by `Popen`, every wait ON it bounded (review round 1): its output within `SAMPLE_CMD_S` (5 s), else it is killed and given 1 s more — and, still there (a process in uninterruptible sleep, a wedged GPU, does not die of a kill), KEPT but never waited on: while it lives (`poll`) no other nvidia-smi starts and the GPUs read `unknown` (review round 2: one was started every back-off, each with an open pipe, for good); then not run again for `GPU_BACKOFF_S` (5 min). Its spawn and the PATH lookup (`which`) are NOT bounded: a sample thread lost in either is one of the `SAMPLE_THREADS` (2), after which every sample reads `unknown` at once. The GPU lock is never waited on: a probe still running makes every later read `gpu` unknown at once, so nothing queues behind it;
- one whole sample at most `SAMPLE_S` (10 s), on a DAEMON thread of its own (`sampled`), at most `SAMPLE_THREADS` (2) at once — never the event loop's default executor, which the steward's calls (`serve`: `status`, `end`, a facility endpoint's only cancel) and its exchange client's name lookups (every push) need. A reader stuck for good costs one thread, holds nothing else up and never keeps the process from exiting; past the bound, or with no thread free, `unknown: [sample]`;
- its push at most `CALL_S` (10 s), once, never resent (the next one supersedes it).

**Never a reason to stay up.** The loop (`JobSteward.take_samples`) waits on the agent's shutdown; nothing is sampled past the steward's terminal event (`Steward.sample_event` answers none, as `heartbeat` does); a sample that fails is logged and said unknown, never raised. The steward's lifetime, its signals and its job script are exactly what they were. With counterpart.json naming no period the loop only waits for the end.

**One monitor per node, with one caveat:** a node running both a block's steward (its own process) and a job's shared steward process has two samplers, each reading /proc once a period. Cheap, and logged as a todo.

**Multi-node jobs:** a job's steward runs where job.sh runs, the job's first node; its other nodes are not sampled (a todo).

## 2. The reader (hpc-bridge)

- **Keeping samples.** `stewards._read`'s `keep` hands every message that is not a steward event to `telemetry.keep`, which keeps it (`clean_sample`: every number typed and bounded, at most 16 GPUs, `unknown` only names it knows, a host that does not look like one dropped) when telemetry is on, else drops it as before. A copy read twice is kept once (by agent and seq).
- **The table** `node_sample` (`agent`, `seq`, `kind`, `ref`, `host`, `t` its clock, `at` our clock, `body` JSON): `create table if not exists`, so an existing ledger gains it on open; no existing table changes. Bounded: `ledger.SAMPLES_KEPT` (1440: a day at one a minute) per steward, and none older than `telemetry.KEEP_S` (7 days, pruned each read pass).
- **The reads.** With telemetry on, this process reads every live record's mailbox once a minute (`telemetry.ensure_reads`, started on the same occasions as the stewards' rotation: a placement that made a mailbox, and at bind; it ends when nothing is live): `read_once` — `Ledger.live_steward_boxes()` (a job not ended, a block record not ended, a campaign not closed; any endpoint), each through `stewards.read` (so its events are kept as evidence too, the same way), at most `stewards.CALLS_AT_ONCE` at a time, each bounded by `stewards.READ_S`, `READ_BUDGET_S` (10 s) in all. It reads the exchange only: it never reaches a block. These reads DO change evidence as any read does (review round 1 corrected the claim that they did not): they take the stewards' events off the exchange and keep them, and record each read's outcome (`read_at`, `read_error`) — so answers' evidence reads fresher, or `unread` after failed reads. The evidence rules themselves are unchanged.
- **The join** (`telemetry.view(led, now, hours)`): for each steward box open, or closed within the window, one `Holding` per steward heard (its current one — the newest started — and any earlier run with samples in the window), or one saying none is heard yet for a live record. The ledger adds:

| Record | Holder | Live (bills now) | What it bills |
|---|---|---|---|
| job | `job <id> · envelope <id>`, its session | `job.state == running` | its hold as its envelope counts it (`ledger.job_hold`): "holds W: its worst case, until the meter reads the scheduler's accounting", then charged plus committed; GPU-billed when `job.gpus` > 0 or its unit names GPUs |
| block | `block <request>`, its session | up, not ended | "held N h so far: the scheduler bills its nodes while it is held"; never GPU-billed (its requested GPUs are not in the ledger: a todo) |
| campaign | `campaign <id> · envelope <id>` | not closed | its reservation's hold and its envelope's, read from the job rows (`Ledger.envelope_held`, as `ledger.ceiling_share` reads them) — never the tick-only spent/committed columns; GPU-billed when its envelope's unit names GPUs |

  **A record whose current steward is sampling** (its newest sample within 3 periods) counts as running and billing until the scheduler says it ended — a block before its `up_at`, a job still `queued` in the ledger — and says so (review round 1).

  Nothing here computes a charge: the billing words are the meter's numbers or the time held, so they never understate the bill.

## 3. The flags (fixed rules)

| Flag | Level | Rule |
|---|---|---|
| OOM kill | critical | its job's cgroup counted an OOM kill (newest sample), whatever the record's state |
| GPU idle while billed | serious | live and GPU-billed on positive evidence only (its requested GPUs or GPU-hour terms; never because nvidia-smi listed some), and every GPU its job sees under `GPU_IDLE_PCT` (10 %) in each of its last `IDLE_N` (5) samples, one stretch (no gap over `GAP_PERIODS` periods) |
| Memory near its limit | warning | at least `MEM_NEAR` (90 %) of its job's memory limit, newest sample |
| CPU idle while billed | warning | live, and its job used under `CPU_IDLE_PCT` (5 %) of its CPUs in each of its last 5 samples, one stretch — with its GPUs idle too, or none seen, none unknown and none billed (a few CPUs feeding busy GPUs is not idle) |
| Not read lately / no sample yet / no sample lately | unknown | live, and our last successful read is older than `SILENT_PERIODS` (3) periods; or no sample read yet; or nothing for 3 periods before a read of ours that succeeded |

Both idle rules speak of now, so they hold only while the newest sample is recent (read within 3 periods of now); stale samples say nothing of now, and silence is said instead. Silence counts only after a read of ours that succeeded (a sleeping laptop is our silence). `unknown` is not a status: the page draws it in the secondary ink with a hollow "?" and says "unknown", nothing more. No flag's words say a node is down, dead or lost (a test pins it).

## 4. The page

- **`hpc-bridge dashboard [--state-dir DIR] [--out FILE] [--hours H]`** writes one HTML file (default `<state dir>/dashboard.html`); **`--serve [--port N]`** serves it on 127.0.0.1 only (`ThreadingHTTPServer`), rebuilt from the ledger at each load, the page reloading itself every 60 s; any other path is 404, and a Host header naming anything but `localhost` or `127.0.0.1` (any case, any port: a forwarded port, `ssh -L` or an editor's, arrives under another; review round 2) is 403 (DNS rebinding). It never creates a ledger just to look (no ledger: exit 1). The page writes the home directory as `~`.
- **What it shows:** headline tiles (live records, nodes reporting, flags, unknown), the flag key, then one card per steward (worst flag first): its holder, node, scheduler job, partition, session, state and billing, its steward's last word, its flags (icon + label + one sentence), three small charts — CPU (% of its job's CPUs, else the node's, said so), memory (% of its job's limit, else the node's), GPU (mean utilisation; "none seen") — and a table view of its samples.
- **The dataviz method, applied:** one series hue (the reference palette's slot 1, `#257de0` light / `#338ced` dark, validated in both modes by the skill's script), each chart one 0–100 % axis over the same window, 2 px lines broken at a gap (silence is a gap, never a line drawn across it), a 10 % wash, the newest value labelled at its end with an 8 px dot ringed in the surface colour, hairline grid and baseline; status colours only on flags, each with its own shape (circle, triangle, diamond; unknown a hollow circle in the secondary ink) and its label; dark mode its own steps (`prefers-color-scheme` and a `data-theme` scope); a crosshair tooltip on hover and keyboard focus (value first, then its time; text by `textContent`); every text from the ledger or a node escaped.

## 5. How to see it

- **Demo, no facility:** `uv run --offline python scripts/dashboard_demo.py --out /tmp/demo.html` (or `--serve`) builds a throwaway ledger with six made-up scenarios and SIMULATED samples read through hpc-bridge's own code, and writes the page (~230 KB, so no sample is committed). The page says its samples are simulated. Scenarios: a 4-GPU job idle for its last 50 minutes (GPU idle while billed), a job whose memory climbs to 95 % of its limit, a job OOM-killed an hour ago, the session's block idle for ten minutes (CPU idle while billed), a job whose steward went quiet twenty minutes ago (unknown), and a healthy job.
- **Real:** `HPC_BRIDGE_STEWARDS=1 HPC_BRIDGE_TELEMETRY=1` where hpc-bridge starts; the next install writes `telemetry_s` into the facility home's counterpart.json, and stewards started after it sample. Then `hpc-bridge dashboard --serve`.

## 6. What was run

- Unit, hermetic: `tests/test_telemetry_node.py` (the sampler against /proc and cgroup trees under tmp, v2 and v1; nvidia-smi a callable handed in — nothing put on a PATH; bounds; the event), `tests/test_telemetry.py` (the flag, both settings of counterpart.json, the reads with telemetry off and on, evidence unchanged, `clean_sample`, the ledger, the view and every rule's edges on the demo's scenarios), `tests/test_dashboard.py` (self-contained, escaped, dark mode, flags with icons, gaps, the command, `--serve` on loopback).
- Local exchange (Academy's own server on 127.0.0.1, the shipped file run as job.sh runs it): `tests/test_steward_exchange.py::test_with_telemetry_its_samples_go_into_the_same_mailbox_between_its_events` — samples between heartbeats, one seq each, none after the exit, each passing `clean_sample`; the existing first test of that file stays the proof that without the period no sample is sent.
- Linux: `tests/test_telemetry_node.py` in the fake node image (`hpcb-fake`, Python 3.12, cgroup v2), the real /proc and cgroup read (39 passed); the local-exchange test on CI's Linux jobs.

## 7. Cut, open, and next

- **Cut tonight:** the swarm role's telemetry (the counterpart of a swarm samples nothing yet); a per-GPU attribution by process (`nvidia-smi --query-compute-apps`) for jobs sharing a node; sampling a multi-node job's other nodes; a fake-cluster cell end to end (the local-exchange test proves the node → exchange → reader path with the real exchange).
- **Todos (plausible, not seen):** a node with a block's own steward and a job's shared process runs two samplers; a job's GPUs read `unknown` when another job carries the node's shared process; the job's cgroup is found by name (Slurm's `job_<id>`, PBS's job-id directory) — another site's layout reads `unknown`; a site without device constraints shows every GPU of the node; a block's requested GPUs are not in the ledger, so "GPU idle while billed" cannot fire for a block until they are.
- **Todos from review round 1 (PLAUSIBLE or site-dependent; logged, not fixed):**
  - "Memory near its limit" counts page cache: use anonymous memory, or `memory.current` less `inactive_file`.
  - On cgroup v1, `oom_kill` at the job's level misses victims counted in `step_*/task_*` below it.
  - The server-side reads record `read_error` on boxes that live on another server's exchange, which can make that server's evidence read `unread`: read only boxes on this server's own exchange.
  - Stale live rows (a record the ledger never closes) keep the read loop running for good.
  - Pruning (`KEEP_S`) runs only in a read pass, so only while a live box exists.
  - The flag lives in the facility home: the last install's writer wins, and a long-lived node process keeps the `telemetry_s` it started with.
- **Todos from review round 2 (logged, not fixed):**
  - F5: "CPU idle while billed" is silenced wherever `gpu` is unknown — including a CPU node whose image ships nvidia-smi, and every job a node's shared steward process serves but does not carry.
  - A block is never GPU-billed (its requested GPUs are not in the ledger), so "GPU idle while billed" never fires on a REPL compute block — Delta's GPU-hour blocks included.
  - `shutil.which` and the `Popen` spawn are not bounded; each is capped at the two sample threads a process may lose.
  - A campaign's card: its envelope's figure includes its reservation's figure (wording only).
- **Next:** the hosted academy-dashboard, with its author: the same samples, forwarded or pushed (the open push-path question of the idea); the default flipped once proven on two facilities.

## See also
[[Stewards]] (row 7 of §12) · [[counterpart]] · [[telemetry]] · [[dashboard]] · [[stewards]] · [[ledger]] · [[node_install]] · [[Configuration]]
