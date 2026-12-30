# ledger_listing.py

> [!abstract] Role
> `status()` with no id: one page of what the ledger holds, whichever session recorded it. `reach` names the open work an earlier session left with the same page (`blocks` False: without the compute blocks' reservations and their budgets).

## How it works

- **`status()` with no id** (`listing`): the ledger's batches, Jobs-mode jobs, envelopes, campaigns and swarms (since 2026-12-18 each swarm itself, `kind: swarm` — active while open or closing, its nodes (slices, where cut) counted by state, its jobs and envelope named in its preview — beside its jobs and envelope), active first then newest, a page of at most `LIST_MAX` (200), filtered by `facility` (a batch is recorded under `context.facility_key`, the catalog id its envelopes are keyed by, a campaign's batch too: review round 6 of the spend clock, N3) and `active_only` — [[models]] `LedgerEntry` (counts, an envelope's figures, a command preview of `PREVIEW_CHARS`). **A compute block's budget says that it is one** in its preview (`command`: "budget for a session's compute blocks only"); an envelope of jobs and campaigns has none, so the two a session can hold on one facility and account are told apart. **An envelope's `spent` and `committed` are `status(id)`'s own** ([[governance]] `envelope_spend`, read from its job rows as `envelope_info` reads them; 2026-12-20): never the envelope's `spent` / `committed` columns, which only an envelope tick writes — a swarm's envelope is never ticked (its loop meters its job's row alone), so the Aurora S3 run's listing said a closed swarm's envelope had spent 0.0 where `status("swm-…")` said 2.6078, and an open one committed 0 while its job held its worst case. The listing never says less than `status(id)`. A pure READ: no tick, admission, collection or lease, so listing never starts work. An active record that looks abandoned says why in `stale` and is never changed: a batch whose lease holder is gone (`holder_alive`, heartbeat past the lease) or whose block config was retired (`_batch_stale`); a job or envelope whose meter reading is over `STALE_READING_S` (1 h) old, or an envelope past its deadline. `status(id)` ([[work_queue]]) takes such a batch over.

> [!warning] A listing is a read
> It never ticks, admits, collects or leases, so it never starts work; a record that looks abandoned is said to be, never changed.

- **A swarm's worker** (`swarms`, the ones it is of: [[swarm]] `worker_in`, by way of `waits._own`, from [[core]] `_status`) is shown its own swarm's entry and nothing else, and told the number of nothing else. `_status` then returns without the look at the login node (`_with_footprint`): what others left running there is not a worker's to see, nor is the session's spend ([[calls]] `_may_know_the_spend`). Where the ledger cannot be read, whether a worker asks cannot be known: the answer says so (`unread`), and the login node is not looked at.

## What it doesn't do
- Answer `status(id)` ([[work_queue]], [[sched_jobs]], [[swarm]]).

## See also
[[ledger_session]] · [[ledger]] · [[governance]] · [[reach]] · [[work_queue]] · [[The MCP tools]]
