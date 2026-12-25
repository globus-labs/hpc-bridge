# live_work.py

> [!abstract] Role
> What of ours can still bill, as one list. Everything hpc-bridge starts that bills is a row of the [[ledger]], so the live rows are the list. Step 5 of the [[One spend system]] (consolidation Stage 8, 2026-12-22).

## What it does

- **`KINDS`** maps a row's `source` to the kind of work it is, by the stop's answer that ends it: `submit_job` and `adopt` → `jobs`, `campaign` → `campaigns`, `swarm` → `swarms`, `pool_block` → `blocks`, and `campaign_block` (a block of a campaign's pool with a row of its own) → `campaigns`. A source the table does not know counts as a job: asked about, never passed over. A test holds every `JobInfo.source` to it.
- **`read(app)`** → `LiveWork(jobs, campaigns, swarms, blocks, campaign_blocks)`, from the ledger, for any session and any facility. A campaign and a swarm are given by their own record, which also says what of theirs could still start; a closed campaign is still given while a block's row of it is live. No ledger means no work, and none is made to look ([[ledger_session]] `ledger_if_any`). A ledger that is there but cannot be read raises `LedgerError`, whatever SQLite called it, and its subclass `LedgerBusy` while another process holds it: a stop never takes either for "nothing", and says which it was ([[stopping]] `_ledger_unread`).
- **`seen(app)`** is the same for an answer that names work beside its own ([[elsewhere]]): a ledger that cannot be read only leaves it out.
- **`campaigns_on(eid)`, `swarms_on(eid)`** narrow it to one endpoint. A campaign tied to none ([[pool_backend]] `tied_to_endpoint`) is on no endpoint: **`untied_at(facility)`** gives those, by the facility they run at, and **`blocks_of(campaign)`** the live rows of its blocks. Such a row is in `campaign_blocks` alone, never in `jobs`: a block is named under its campaign.

## What of the batches holds the compute block

`connect`, `commands` and `bring_up` see a batch through these, so none of them imports the queue or the block under it.

- **What a stop asks of the batches** (after [[work_queue]] `pause_all`, under `app.lock`): `retire_all` (the block's config, in the ledger), `in_flight_note` (the stop's busy refusal: every ledger batch's rows in flight on this endpoint, naming `cancel(id, 'abort')`; not those that only wait for a read of their results, their block ended: [[session_block]] `Unread`), `unknown_note` (a batch's submits of unknown fate, and a row that waits for such a read whose task the record does not name: the stop is `draining` naming them, never `down` — S3).
- **`at_work(app)`** names the batches that admit rows or have some out, for an answer to show; **`shared_worker_note`** says an interactive command waits behind a batch's task on a one-worker block ([[pool_backend]] `shares_worker`).
- **One facility runs a batch** (`runs_elsewhere`, consolidation Stage 7). The lease is the process's, so two facilities of one session would both get it, and send the rows twice or on the wrong machine. A batch is taken up only on the facility its record names, and never while another facility of the session runs it. From elsewhere, `status` reads its record and says which facility to connect; `run_batch(batch_id=…)` and `cancel` are refused and change nothing (a batch another live server runs still takes the recorded cancel). A server with nothing connected may take one up to collect it; the first connect lets go of the batches of other facilities (`let_go_elsewhere`, `let_go`). `let_go` drops the queue here and hands the rows still out to the backend (`RowBackend.let_go`).

## Who reads it

- [[stopping]] `_stop_question`, the one question of a stop or a teardown: `swarm_sched.for_stop`, the endpoint's campaigns, and `sched_jobs.billing_jobs` (which has the meter read this facility's jobs first) all start from it. A compute block is no question of its own, since a stop releases it whatever the answer. The question names it (`_with_block`) and says so.
- [[elsewhere]], [[work_queue]] `live_campaigns`, the swarm loop ([[swarm_nodes]]), and a stop with nothing bound (`stopping._cold_swarms`).

**Why:** the stop had read jobs, campaigns and swarms each through its own reader. The modelling review of 2026-12 found that class of defect twice (its D4 and D6: a `down` answered while something billed), and a compute block was in none of the lists.

## See also
[[Cost control]] · [[stopping]] · [[ledger]] · [[ledger_session]] · [[work_queue]] · [[session_block]] · [[elsewhere]]
