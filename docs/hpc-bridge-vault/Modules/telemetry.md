# telemetry.py

> [!abstract] Role
> Node telemetry, hpc-bridge's side — a prototype ([[Node telemetry]]). With telemetry on (`AppCtx.telemetry`, riding `AppCtx.stewards`), every steward also pushes a `sample` of its node and its job into its record's mailbox once a minute ([[counterpart]]'s telemetry role). This module keeps those samples, reads the live records' mailboxes once a minute, joins the samples with what the [[ledger]] says holds each node and what it bills, and judges them by fixed rules. The page is [[dashboard]]'s.

## What it does

- **`on(app)`**: telemetry is on — `app.telemetry` (config `telemetry()`, `HPC_BRIDGE_TELEMETRY`, read once as `server.TELEMETRY`) and `app.stewards`.
- **`clean_sample(ev)`**: a sample as the ledger keeps it, or None (schema v1, `kind: sample`, `agent` a UUID, `seq` >= 1; every number finite, >= 0 and capped, at most `GPUS_MAX` GPUs, `unknown` only `node`/`cgroup`/`gpu`/`sample`, a host that does not look like one dropped). Nothing from a node is taken as code.
- **`keep(app, led, kind, ref, ev, at)`**: called by [[stewards]] `_read` for every message that is not a steward event: kept (`Ledger.add_sample`, deduplicated by agent and seq) with telemetry on, else dropped as before. A sample never moves a steward row or its evidence.
- **`read_once(app)`** / **`ensure_reads(app)`**: with telemetry on, every live record's mailbox (`Ledger.live_steward_boxes`) read through `stewards.read`, at most `stewards.CALLS_AT_ONCE` at a time, each bounded, `READ_BUDGET_S` in all; samples past `KEEP_S` pruned. The loop runs every `READ_EVERY_S` (60 s), started by `stewards.ensure_rotation`'s callers (a placement that made a mailbox, the bind), and ends when nothing is live; never with telemetry off or `batch_autoloop` off. Never under app.lock; it reaches the exchange only. Its reads change evidence as any read does (events kept, `read_at`/`read_error` recorded).
- **`view(led, now, hours)`** → `[Holding]`: one per steward heard of each record whose mailbox is open (or closed in the window), joined (`_record`): holder, session, facility, partition, live, state, billing (the meter's charged/committed; a block's time held), GPU-billed; its samples as `Point`s (job CPU % of its CPUs, memory % of its limit, the node's, GPU mean and max). Reads the ledger only.
- **Billing (review round 1):** a job's hold (`ledger.job_hold`: its worst case until metered), a campaign's from its envelope's job rows (`Ledger.envelope_held`), a block's time held; a record whose current steward is sampling counts as running and billing until the scheduler says it ended. GPU-billed only on positive evidence (requested GPUs, GPU-hour terms).
- **`flags_of(h, now)`** → `[Flag]`: OOM kill (critical), GPU idle while billed (serious), memory near its limit, CPU idle while billed (warning), and silence (unknown: not read lately, no sample yet, no sample lately — only after a read that succeeded). The idle rules need the newest sample recent (within `SILENT_PERIODS` periods of now). Thresholds: `GPU_IDLE_PCT`, `CPU_IDLE_PCT`, `IDLE_N`, `MEM_NEAR`, `SILENT_PERIODS`, `GAP_PERIODS`. No flag says a node is down.
- **`summary(holdings)`**: the page's headline counts.

## See also
[[Node telemetry]] · [[dashboard]] · [[counterpart]] · [[stewards]] · [[ledger]]
