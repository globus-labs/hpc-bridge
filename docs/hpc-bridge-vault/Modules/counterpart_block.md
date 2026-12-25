# counterpart_block.py

> [!abstract] Role
> A `run_batch`'s rows on a session's block that the node program runs ([[counterpart_driver]] `NodeBlock`): `CounterpartSessionBlock`, a [[pool_backend]] `RowBackend`. One instance per batch, chosen by [[backends]] `for_batch` alone. [[session_block]] does the same for a block behind Globus Compute.

## What it is

The block is the one the user confirmed for `run_shell`, and a batch adds no spend of its own. Each row is one command on the block's first node, in a session of its own, so rows run side by side and beside the user's commands. A row takes a slot of the block's cores, memory and GPUs, and `run_shell` never waits behind one (`shares_worker`). The node program has no workers, but a batch has the window here, and the announced size, that a Globus Compute block of the same size would give: both read the count from one rule ([[sizing]] `block_workers`, `NodeBlock.workers`), and it is never more than the CPUs the node measured. A `PARSL_WORKER_COUNT` on the node is not read: the job inherits it from the login shape's own worker, which submitted it, and it says nothing of this block.

## How it works

- **What may go out** (`room`). What is particular to this block is said here: released, reaped, unconfirmed, held, or now of the other kind. The rest is [[block_terms]], as for every session block: the env, the walltime left, the rows' size and slot. The size of the node is the node program's own word (`NodeBlock.measure`), and is kept in the [[ledger]] for every batch on the block. Rows with a size wait for it, so while they do the node is asked again (`ready`), however often it did not say. A fixed allowance is taken off its memory for the node program ([[sizing]] `NODE_PROGRAM_MB`), not what the program holds at the moment it is asked: a server started anew would find a few MB less, and a row that fitted would fit no more. The time a row has is the smaller of the block's walltime and its deadline (`ends_in`): a block that waited most of a day in the queue ends at its deadline. What the block may still bill is counted by its walltime alone, which is never less.
- **A row's name comes first** (`send`, `_noted`). Its `task_id` is `<the job's ledger row>:<batch>-<index>-<attempt>-<random>`. It is on the ledger before the command goes, and it is the command's `request` on the node. A lost answer is asked for again by that name, and the node gives the answer it has. So a row runs once, whatever is lost.
- **Only its answer is wanted** (`STAND_IN`). Where the row may have gone already, what is sent under its name is an `echo`. A node that has the row answers for the row. One that never got it runs the `echo`, and the row goes back to the backlog as never started.
- **What the node does not answer for is read from the files** (`_from_files`, `_read_some`): the exit code and the row's own record in the batch's directory and the job's, the same read a campaign's chunks get (`chunk_evidence.py`). `lost` needs three things, in order: the scheduler's word that the block's job is over, `END_SETTLE_S` for the last files to arrive, and a read that found no exit code. A read that failed is made again.
- **A row that a signal ended** (exit 128 and up, with no result line of its own) may have been cut by its block: a cancel reaches the node program first, which ends its commands and answers for them while the scheduler still lists the job. So the block is asked whether it is ending (`NodeBlock._ending`), and then the files and the scheduler's word say what became of the row: `lost`, not `failed`. On a block that goes on it has `failed`. A row waits for that word as long as an endpoint is bound (`_cut`), longer than a command does, because the word decides between the two.
- **A row the node would not start** goes back to the backlog. After `DECLINES` (3) in a row on a live block with time left, the batch pauses with the node's reason: it would otherwise go round for as long as the block bills. A block that is ending is not such a node: its refusals do not count, and no row goes to it any more (`NodeBlock.stopping`). The rows wait for the scheduler's word, which `ready` asks for, and then the batch asks for the next block's yes.
- **After a restart** (`recover`): each row still out is asked for by its name, on the session's block or on an earlier server's, which is only looked at (`_watch`). The asking goes on between the passes. A yes that takes the earlier block over counts its job on a new row of the ledger; the view reads that row from then on ([[counterpart_driver]] `row_of`), so a row that still runs is not taken for one whose block is over.
- **The end of the block** (`_see_end`): the scheduler's word is acted on once. The config is retired, the clock stops, and the batch asks for the user's yes when a row waits.
- **The next block** (`next_block`). The user's yes at a walltime pause covers one more block. It is asked for once nothing that this session sent runs on the block in front, which is asked under `app.lock`. In the same step the block in front goes on the list of those let go of (`FacilityContext.leaving`), is counted to the end of its walltime, and the yes is spent. Its job is ended as after a switch of terms ([[counterpart_driver]] `end_switched`): once its own node says that nothing runs there. Another server's rows or an earlier session's command keep it, and it bills until they are over. Until the job is over it is named in `blocks_left`. That holds also where the next block could not be confirmed, or where the call was cut half way: a cut call has spent the yes, so the next resume asks for a new one.
- **An abort** (`stop_rows`) ends the rows' commands, never the block. A row not sent yet never goes. The others end by the batch's cancel marker, written over the login shape, else by the block's node.

### A resume on the other kind

A batch's record names the kind of block it runs on (`batch.backend`), and a yes on a resume can give a block of the other kind (the session was re-bound between a facility endpoint and a personal route). `Handover` holds both classes: `now` sizes and sends, `before` only settles what it sent. A row goes back to the class that sent it, told by its `Sent.note` here and by its `task_id` after a restart. A row with no `task_id` can only be a task of Globus Compute's (the node program's rows are named before they go). The class before is given no block, so what it learns of an old block never touches the new one.

> [!warning] Rules a change must keep
> - **The name is on the ledger before the row goes**, and what is asked again under it is the stand-in, never the row.
> - **`lost` only after the scheduler's word and then a read.** No answer proves nothing, of the node, the mailbox or the login shape.
> - **A stop of the batch is not a stop of the block.** `stop_endpoint` ends the block.
> - **No row goes to a block whose end was asked for** (`NodeBlock.releasing`): it would end with the job. The rows wait in the backlog until the stop is over.
> - **Every row out is counted on its block** (`Block.rows`, `batch_inflight`) and handed back once (`dropped`): the idle clock and the stop read the counts.
> - Only [[backends]] chooses it, and the queue does not know it.
> - **A view of a block follows its job, not the ledger row it was made with**: a later server counts the job on a row of its own.
> - `tests/test_counterpart_driver.py` ends with random sequences of rows, calls and failures against a model of these rules (`AnyOrderOfRows`): server restarts and takeovers, next blocks, rows that may run again. Each row's script writes when it began and ended, so the model sees a row that ran twice, two attempts at once, and a block cancelled under a row. Run it over many seeds after a change (`SIM_FROM`, `SIM_TO`).

## What it doesn't do
- Settle a row, pause a batch or take the lease: it answers, [[work_queue]] acts.
- Run rows on more than the block's first node ([[block_terms]] `multi_node`).
- Read a batch's directory that the login node and the compute node do not share. A row's files are looked for over the login shape, so a row that ran would be read as never started. [[counterpart_pool]] has the same limit.

## See also
[[counterpart_driver]] · [[session_block]] · [[backends]] · [[pool_backend]] · [[work_queue]] · [[block_terms]] · [[counterpart_pool]] · [[row_engine]] · [[node_job]] · [[live_work]] · [[ledger]]
