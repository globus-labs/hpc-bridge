# live_work.py

> [!abstract] Role
> What of ours can still bill, as one list. Everything hpc-bridge starts that bills is a row of the [[ledger]], so the live rows are the list. Step 5 of the [[One spend system]] (consolidation Stage 8, 2026-12-22).

## What it does

- **`KINDS`** maps a row's `source` to the kind of work it is, by the stop's answer that ends it: `submit_job` and `adopt` → `jobs`, `campaign` → `campaigns`, `swarm` → `swarms`, `pool_block` → `blocks`. A source the table does not know counts as a job: asked about, never passed over. A test holds every `JobInfo.source` to it.
- **`read(app)`** → `LiveWork(jobs, campaigns, swarms, blocks)`, from the ledger, for any session and any facility. A campaign and a swarm are given by their own record, which also says what of theirs could still start. No ledger means no work, and none is made to look ([[batch]] `ledger_if_any`). A ledger that is there but cannot be read raises `LedgerError`, whatever SQLite called it, and its subclass `LedgerBusy` while another process holds it: a stop never takes either for "nothing", and says which it was ([[stopping]] `_ledger_unread`).
- **`seen(app)`** is the same for an answer that names work beside its own ([[elsewhere]]): a ledger that cannot be read only leaves it out.
- **`campaigns_on(eid)`, `swarms_on(eid)`** narrow it to one endpoint.

## Who reads it

- [[stopping]] `_stop_question`, the one question of a stop or a teardown: `swarm_sched.for_stop`, the endpoint's campaigns, and `sched_jobs.billing_jobs` (which has the meter read this facility's jobs first) all start from it. A compute block is no question of its own, since a stop releases it whatever the answer. The question names it (`_with_block`) and says so.
- [[elsewhere]], [[pool]] `live`, the swarm loop ([[swarm_nodes]]), and a stop with nothing bound (`stopping._cold_swarms`).

**Why:** the stop had read jobs, campaigns and swarms each through its own reader. The modelling review of 2026-12 found that class of defect twice (its D4 and D6: a `down` answered while something billed), and a compute block was in none of the lists.

## See also
[[Cost control]] · [[stopping]] · [[ledger]] · [[elsewhere]]
