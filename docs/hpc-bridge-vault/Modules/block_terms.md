# block_terms.py

> [!abstract] Role
> What a batch's block is, and what one derived from its rows would be: what [[work_queue]] asks before a batch has a backend, and what the session block's backend ([[session_block]]) asks after. It sits beside [[pool_terms]], below both.

## How it works

- **The window** (`workers_of`, `capacity_for`): the config's `max_workers_per_node` less one worker kept for interactive work; 1 when unknown or 1.
- **The partition and the node count** (`partition_shape`, `multi_node`, `MULTI_NODE_NOTE`): what discovery or the registry says of the compute partition; a block of several nodes (by its config or its measure) takes no batch, since one worker pool runs on its first node.
- **The measure** (`measure_of`): the block as measured from inside: the batch's own note of it, else the shape's check (only one as new as the confirmation), else the ledger's. A measure that names no worker count takes a check's or a result's, else the config's, so a batch's slots are never more than the block's workers less the interactive one (review G3).
- **A block derived again** (`rederive`): a batch resumed with no block confirmed in this session, whose rows the user sized with a concurrency, asks for the block derived from them, as size first did (review G2: the yes had confirmed the new session's default block). None for an unsized batch, a pilot or no concurrency, and where a confirmed block serves.
- **What a yes starts** (`quote_key`): the facility, endpoint, partition, account and size a derived block would go out with. A yes starts it only when an answer of this process quoted exactly that (review round 3: keyed by size alone, a quote outlived its facility and account, and a yes after a re-bind started 65 CPUs on another account).
- `EnsureUp`: the type of the spend floor's call ([[core]] `_batch_ensure_up`) that the queue and the session block are handed.

> [!warning] A quote is the full terms
> Anything that changes which account or size a block goes out with belongs in `quote_key`.

## What it doesn't do
- Start, change or record a block, or settle a row.

## See also
[[work_queue]] · [[session_block]] · [[pool_terms]] · [[sizing]] · [[resources]]
