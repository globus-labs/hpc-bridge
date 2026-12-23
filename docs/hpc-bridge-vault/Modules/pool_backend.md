# pool_backend.py

> [!abstract] Role
> The seam between the work queue and each kind of slice it runs rows on: the protocols and their types. The queue owns the record (rows, lease, campaign states), the pass, chunking and every settlement and pause; a backend owns the slice.

## What it is

| Protocol | A slice that | Implemented by |
|---|---|---|
| `RowBackend` | runs rows; somebody else opened it and ends it | [[session_block]] |
| `PoolBackend` (a `RowBackend`) | also plans, opens, reads and ends a pool of blocks for a campaign | [[parsl_pool]], [[mep_pool]] (on [[pool_tasks]]) |

The queue is [[work_queue]], one engine for a batch's record and a campaign's. The seam is where the rows run, so that another kind of slice can be added without a second engine. What kind of record it is (a batch, or a campaign with several) is the queue's to branch on, never the backend's class or name.

## How it works

- **The backend answers, the queue acts.** `room` returns `Room`, `Wait` or `Pause`; `read` returns an `Answer`, `recover` a `Recovered`; `look` yields `Verdict`s; `next_block` returns a `NextBlock`. A `record` on an answer is what the queue writes before anything else.
- **`send` only enqueues**, under `app.lock`, so no stop comes between a row's reservation and its send. It raises only where the task was certainly not sent.
- **A task is found again by its `key`**, after a restart that lost its handle.
- **A process's live part** of one queue is a `Queue` (its backend, what is out as `Sent`, the pass's lock). It is lost with the process; the ledger is the record.
- **A pool's life**: `takes_pools`, `why_no_abort`, `plan` (`PoolSpec` to `PoolPlan`, or `PoolRefusal`), `prepare` (`OpenPool`, or `PoolBusy`), then `why_no_end`, `end` (`Ended`) and `listing` (`Listing`); `spared`, `over_by_clock`, `proves_end`, `starter` (what starts its blocks, as the answers name it), and the backend's own words (`status_words`, `cancel_answer`, `stop_answer`, `ended_words`: what `end` did, for the queue's answer to an abort). `Ended.record` is what `end` found that the campaign's record keeps.
- **Default bodies.** A method of the protocol with a body is one only some slices answer, which the others inherit: `next_block` (None), `facts` (empty), `measure` (None: rows take the slice's size), `shares_worker` (False), `frees_unknown` ("": no window is shared; else the sentence saying what frees a row of unknown fate), `passed` (nothing).
- `uec_hash`: the identity of the block request a task goes out on, which a stop or a reap retires.

> [!warning] Rules a change must keep
> - **A backend never writes a row's, a batch's or a campaign's state.** It may write what it learns of its own slice.
> - **No backend imports the queue**, and only [[backends]] chooses one.
> - **`proves_end` False means never `down`** by that pool's listing.

## What it doesn't do
- Choose a backend, or hold behaviour beyond `uec_hash` and the protocols' defaults.

## See also
[[backends]] · [[session_block]] · [[parsl_pool]] · [[mep_pool]] · [[pool_tasks]] · [[work_queue]] · [[block_terms]] · [[ledger]] · [[Consolidation blueprint 2026-12]]
