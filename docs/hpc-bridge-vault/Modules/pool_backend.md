# pool_backend.py

> [!abstract] Role
> The seam between the work queue and each kind of slice it runs rows on: the protocols and their types. The queue owns the record (rows, lease, campaign states), the pass, chunking and every settlement and pause; a backend owns the slice.

## What it is

| Protocol | A slice that | Implemented by |
|---|---|---|
| `RowBackend` | runs rows; somebody else opened it and ends it | [[session_block]] |
| `PoolBackend` (a `RowBackend`) | also plans, opens, reads and ends a pool of blocks for a campaign | [[counterpart_pool]], [[mep_pool]] |

The queue is [[work_queue]], one engine for a batch's record and a campaign's. The seam is where the rows run, so that another kind of slice can be added without a second engine. What kind of record it is (a batch, or a campaign with several) is the queue's to branch on, never the backend's class or name.

## How it works

- **The backend answers, the queue acts.** `room` returns `Room`, `Wait` or `Pause`; `read` returns an `Answer`, `recover` a `Recovered`; `look` yields `Verdict`s; `next_block` returns a `NextBlock`. A `record` on an answer is what the queue writes before anything else.
- **An `Answer` carries all it says**, a refusal's job and reason too (`refusal_job`, `refusal_why`): nothing about one task waits on the backend for `learn`, so answers that come together are never taken for each other, and one read twice says the same.
- **`send` only enqueues**, under `app.lock`, so no stop comes between a row's reservation and its send. It raises only where the task was certainly not sent.
- **A task is found again by its `key`**, after a restart that lost its handle. `recover` is asked by the ids on the record (`known`), or with none for what the record names nowhere: a slice with task groups looks in them, one without looks wherever it keeps its tasks. `Recovered.complete` says every task was accounted for.
- **`ready` may take minutes**, so the background loop alone awaits it, and only while the record admits rows; a pool's only while one waits, so opening a campaign starts nothing. The `Pause` it or `room` gives pauses the batch or the campaign.
- **A process's live part** of one queue is a `Queue` (its backend, what is out as `Sent`, the pass's lock). It is lost with the process; the ledger is the record. `Queue.next_block` is the user's yes to the block after the one in front (`NextYes`): the client that gave it, and the spend floor's call (`EnsureUp`, [[core]] `_batch_ensure_up`) as the agent that gave it.
- **A pool's life**: `takes_pools`, `why_no_abort`, `plan` (`PoolSpec` to `PoolPlan`, or `PoolRefusal`), `prepare` (`OpenPool`, or `PoolBusy`), then `why_no_end`, `end` (`Ended`) and `listing` (`Listing`); `withdraw` (a teardown that keeps the campaign: cancel the blocks that have not started; nothing by default); `over_by_clock`, `starter` (what starts its blocks, as the answers name it), `SEND_GRACE_S` (how long after a send a task may still be on its way, and start a block again), and the backend's own words (`status_words`, `never_starts`: its blocks that the scheduler holds or can never start, nothing by default, `cancel_answer`, `stop_answer`, `ended_words`: what `end` did, for the queue's answer to an abort).
- **One fact about a kind of slice**, `own_jobs`, which the queue, the stop and the teardown read. True: its blocks are scheduler jobs of hpc-bridge's own, the scheduler tells their end, and a pool's blocks are each a ledger row (`reserve_block`, [[ledger]]), so a campaign is reached wherever its facility is bound with a login channel, can outlive a teardown (`campaigns="keep"`) and closes at what the rows billed (`governance.close_by_blocks`). False: Globus Compute starts them, only the clock says a row is lost, and a pool is `draining` until its deadline, never `down`, charged its whole worst case.
- `uec_hash`: the identity of the block request a task goes out on, which a stop or a reap retires.

> [!warning] Rules a change must keep
> - **A backend never writes a row's, a batch's or a campaign's state.** It may write what it learns of its own slice.
> - **No backend imports the queue**, and only [[backends]] chooses one.
> - **A pool whose blocks are not its own jobs is never `down`.**
> - **An own-jobs pool's `end` and `listing` bring its rows up to date**: a campaign is not `down` while a row of its is live, whatever `Listing.jobs` says. `end` says `went="sent"` only when the cancel reached the scheduler; a teardown goes on by that word.

## What it doesn't do
- Choose a backend, or hold behaviour beyond `uec_hash` and the protocols' defaults.

## See also
[[backends]] · [[session_block]] · [[counterpart_block]] · [[counterpart_pool]] · [[mep_pool]] · [[work_queue]] · [[block_terms]] · [[ledger]] · [[Consolidation blueprint 2026-12]]
