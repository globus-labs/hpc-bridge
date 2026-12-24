# block_terms.py

> [!abstract] Role
> What a batch's block is, and what one derived from its rows would be: what [[work_queue]] asks before a batch has a backend, and what the session block's backend ([[session_block]]) asks after — the answer to `RowBackend.room` ([[pool_backend]]) included, as far as it does not depend on what runs the block. It sits beside [[pool_terms]], below both.

## How it works

- **The window** (`workers_of`, `capacity_for`): the config's `max_workers_per_node` less one worker kept for interactive work; 1 when unknown or 1.
- **The partition and the node count** (`partition_shape`, `nodes_of`, `several_nodes`, `multi_node`, `MULTI_NODE_NOTE`): what discovery or the registry says of the compute partition; a block of several nodes (by its config or its measure) takes no batch, since one worker pool runs on its first node.
- **The measure** (`measure_of`): the block as measured from inside: the batch's own note of it, else the shape's check (only one as new as the confirmation), else the ledger's. A measure that names no worker count takes a check's or a result's, else the config's, so a batch's slots are never more than the block's workers less the interactive one (review G3).
- **A block derived again** (`rederive`): a batch resumed with no block confirmed in this session, whose rows the user sized with a concurrency, asks for the block derived from them, as size first did (review G2: the yes had confirmed the new session's default block). None for an unsized batch, a pilot or no concurrency, and where a confirmed block serves.
- **What a yes starts** (`quote_key`): the facility, endpoint, partition, account and size a derived block would go out with. A yes starts it only when an answer of this process quoted exactly that (review round 3: keyed by size alone, a quote outlived its facility and account, and a yes after a re-bind started 65 CPUs on another account).
- **What may go out** (`env_gate`, `time_gate`, `sized_room`): functions of the batch's record and of what the block says of itself, handed in, so every backend of a session block gives the same answer in the same words. They are asked in that order; the first `Wait` or `Pause` is the answer, and what one worked out for the batch's record (`record`) goes with it.
  - `env_gate`: a build under way waits; a failed one pauses (a yes tries it once more, and a second failure is final: `unbuildable`); what was learnt of a ready env goes on the record.
  - `time_gate`: rows go only while the block has `task_walltime_s` and the margin left ([[row_engine]] `admit_ok`); an unknown end waits; a near one (`until`: of the walltime, or the deadline of a block hpc-bridge submitted) pauses, or waits where the user's yes covers the next block (`next_block_due` says when to ask for that one).
  - `sized_room`: the window and the row's slot on the measured block ([[sizing]] `fit`). `sized_now` is the size itself: a row that cannot fit, a default size on a block with GPUs and a block of several nodes ask for one; a pilot's rows get the whole block, and their use the proposal ([[sizing]] `pilot_proposal`); a memory nobody named is the block's share. That share follows the block (`_share_here`): on a block, or after a server restart, that has a little less free it is cut by up to a tenth so that as many rows fit, and it is taken anew where not one row fits. A memory the user gave is never changed: it fits or the batch pauses. The batch's tasks are read for a pilot alone, and the slot's name ([[ledger]] `slot_token`) minted only once a row fits.
- `EnsureUp`: the type of the spend floor's call ([[core]] `_batch_ensure_up`) that the queue and the session block are handed.

> [!warning] A quote is the full terms
> Anything that changes which account or size a block goes out with belongs in `quote_key`.

## What it doesn't do
- Start, change or record a block, or settle a row.
- Know what runs the block: whether it is confirmed, held, reaped or being switched is its backend's to say, before it asks for the rest here.

## See also
[[work_queue]] · [[session_block]] · [[pool_backend]] · [[pool_terms]] · [[sizing]] · [[row_engine]] · [[envs]] · [[resources]]
