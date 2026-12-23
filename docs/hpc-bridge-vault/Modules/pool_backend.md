# pool_backend.py

> [!abstract] Role
> The seam between the work queue and each kind of slice it runs rows on: the protocols and their types. The queue owns the record (rows, lease, campaign states), the pass, chunking and every settlement and pause; a backend owns the slice.

## What it is

| Protocol | A slice that | Implemented by |
|---|---|---|
| `RowBackend` | runs rows; somebody else opened it and ends it | [[session_block]] |
| `PoolBackend` (a `RowBackend`) | also plans, opens, reads and ends a pool of blocks for a campaign | [[parsl_pool]], [[mep_pool]] (on [[pool_tasks]]) |

The queue is [[batch]] for the session's block and [[pool]] for campaigns. The seam is where the rows run, so that another kind of slice can be added without a second engine. What kind of record it is (a batch, or a campaign with several) is the queue's to branch on, never the backend's class or name.

## How it works

- **The backend answers, the queue acts.** `room` returns `Room`, `Wait` or `Pause`; `read` and `recover` return `Answer`s (`Recovered`); `look` yields `Verdict`s; `next_block` returns a `NextBlock`. A `record` on an answer is what the queue writes before anything else.
- **`send` only enqueues**, under `app.lock`, so no stop comes between a row's reservation and its send. It raises only where the task was certainly not sent.
- **A task is found again by its `key`**, after a restart that lost its handle.
- **A process's live part** of one queue is a `Queue` (its backend, what is out as `Sent`, the pass's lock). It is lost with the process; the ledger is the record.
- **A pool's life**: `takes_pools`, `why_no_abort`, `plan` (`PoolSpec` to `PoolPlan`, or `PoolRefusal`), `prepare` (`OpenPool`, or `PoolBusy`), then `why_no_end`, `end` (`Ended`) and `listing` (`Listing`); `spared`, `over_by_clock`, `proves_end`, and the backend's own words (`status_words`, `cancel_answer`, `stop_answer`).
- `uec_hash`: the identity of the block request a task goes out on, which a stop or a reap retires.

> [!warning] Rules a change must keep
> - **A backend never writes a row's, a batch's or a campaign's state.** It may write what it learns of its own slice.
> - **No backend imports the queue**, and only [[backends]] chooses one.
> - **`proves_end` False means never `down`** by that pool's listing.

## What it doesn't do
- Hold any behaviour beyond `uec_hash`: no backend is chosen here.

## See also
[[backends]] · [[session_block]] · [[parsl_pool]] · [[mep_pool]] · [[pool_tasks]] · [[batch]] · [[pool]] · [[ledger]] · [[Consolidation blueprint 2026-12]]
