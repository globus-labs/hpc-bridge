# counterpart_pool.py

> [!abstract] Role
> A campaign's pool on an endpoint of the user's own (`CounterpartPoolBackend`, a [[pool_backend]]): each block is a scheduler job of hpc-bridge's own, one [[node_job]], and a chunk of rows is one command on its node program.

## What it is

hpc-bridge submits each block itself (`sbatch`, `qsub`) through the login shape and talks to it over the Academy exchange. So a block has a row of its own in the [[ledger]] (`source='campaign_block'`, its job named `hpcb-<job id>`), its charge is the scheduler's own figure, and `scancel` or `qdel` of that job ends it. A campaign of this kind is tied to no endpoint (`own_jobs`): it goes on when the endpoint is torn down, and ends at its own abort or deadline. The plan is [[pool_terms]] `pool_plan`.

On PBS a block's slice asks to share its node where the queue's default place is exclusive (`resources.slice_place`), or it would hold, and could bill, the whole node. A facility entry's `select_options` go on its chunk. `takes_pools` refuses where there is no login channel; on an endpoint the user runs (`HPC_BRIDGE_ENDPOINT_ID`: its facility names no scheduler, `context.serves`); where the consent to the exchange is not given when this call asks for it (`no_consent`; [[login_gate]] `ask_compute_consent`), or the registry says the compute nodes cannot reach it (`node_exchange: none`, `unreachable`).

## How it works

### Blocks: from none to `max_blocks` and back

- **Up** (`ready`): while the rows that wait need more slots than the blocks up and queued have, one block is submitted,
  then the next at a later pass. Its row is reserved in the ledger before the submit, under the campaign's envelope.
- **Down**: the node program ends its own job after `max_idletime` with nothing to run, but not before the job is as old
  as its queue's minimum charge (`min_life_s`, [[pool_terms]]). A block still queued that
  nothing waits for is cancelled after `max_idletime` too (`_spare`, `_cancel_waiting`), whatever the minimum: one that
  never starts is charged nothing, and one that starts would be charged it. The cancel takes only what has not started.
  On PBS that is a look and then a `qdel`, so a block that starts between the two is ended and charged its minimum:
  accepted, as every block's worst case is held in the campaign's part of the envelope before it is submitted. One that had started by then stays one of the pool's: it takes
  rows, and ends by its own idle time.
- **The smallest walltime** (`_least_walltime`) has room for one chunk at the longest it may take, the margin, and
  `START_S` (180 s) for the block's program to come up, since the walltime runs from the job's start. `plan` refuses a
  shorter one.

### Hearing that a block started

- **A starting block's mailbox is read every `HEAR_EVERY_S`** (2.5 s; it was 10 s until 2026-12-27), so in practice on each
  pass of the campaign's loop, about every 3 s while rows wait. One that has been in the queue for `QUEUED_LONG_S` (10 min)
  is listened for every `HEAR_SLOWLY_S` (30 s), as before.
- **The login node is read no more often than before**: at most every `LOOK_EVERY_S` (10 s). That is the block's directory,
  where the mailbox cannot be read or the block has run `QUIET_START_S` (60 s) and said nothing, and what an ended block
  left (`_judge`). Both went at `HEAR_EVERY_S` when that was 10 s.

### The breaker: blocks that come to nothing

Each block that ended is one of three things, on its row in the [[ledger]]:

| The block | How it is known | Its row |
|---|---|---|
| worked | it took a chunk: its node gave a ticket for one, or left a chunk's files | `took_at` |
| came to nothing | the scheduler refused it with no other block up or queued; its script could not be made or written; it ended and was never heard over the exchange; its submit got no clear answer, the scheduler cannot say whether there was a job, and nothing on disk says that it ran (`governance.maybe_made`: its worst case may have been billed); or it took no chunk though one was offered to it, or rows waited since before its submit | `came_to_nothing`: why |
| neither | it had nothing to run; hpc-bridge cancelled it; it was refused beside another block; or its submit never reached the scheduler, or got no clear answer and there was no job (`never_made`) | `came_to_nothing` empty |

- **That a block said it started is not enough**, nor is a `node0.json` in its directory: a node that cannot reach the
  exchange writes one too. The reasons name that as the likely cause.
- **`BREAK_AFTER` (3) in a row that came to nothing, and no more are submitted** (`_streak`): counted in the order of
  their submits, back to the last that worked, whatever else is live. Those up or queued have their turn: the campaign
  stays open on them and `status_words` says why no more are started. With none left and rows waiting, it pauses with
  the reasons.
- **A block that does not start by itself** (`never_starts`: the scheduler holds it, or can never start it as submitted)
  is named in the status of the campaign and of its batches, with the scheduler's reason or the site's comment and what
  the user can do: the words of the session's block ([[notices]] `_never_starts_notice`).
- **A refusal beside another block** (`_was_refused`) says only that the queue takes no more at once. One more is asked for
  after `FULL_S` (10 min), or as soon as none is left; `status` says so meanwhile.
- **A resume starts the count again**: the campaign's `blocks_before` is how many it had by then.
- **One that came to nothing is not replaced at once**: the next submit waits `REST_S`.
- **No new block while an ended one is unjudged** (`_judge`). While the exchange refuses the sign-in, or the block's
  directory cannot be read, it is not known what it came to. A mailbox that cannot be read is given `ABORT_READ_S`.
- With `max_blocks` above 1, those already submitted when the third is seen still run: at most `max_blocks - 1` more.
- **A restart** counts the same, from the ledger. Only the rest before the next submit is this process's own.

### Chunks near a block's end

- **A drain is exact, but for what is on its way.** A chunk goes only to a block with more walltime left than
  `task_walltime_s` and the wrapper's tail, read from the job's own start and walltime (`_has_time`): looked at as it is
  admitted, and again before each time it is handed over, since the laptop may have slept in between. Too late by then,
  a chunk never asked of its node goes back to the backlog; one that may be there is asked for with the stand-in (see "A
  restart" below), which starts nothing. What is left: a laptop whose clock runs behind by more than `POOL_MARGIN_S`,
  and a command already sent that the node takes up only later, after an outage. Its row can be cut off by the block's
  end, and is `lost` then like any other.

### Chunks: what is out, and what became of it

- A chunk is up to 64 rows and one command (`node_job.run`, with the chunk's id as both its session and its `request`).
  Its id is on all its rows, written in one transaction, before it is first handed over (`_on_record`): **a chunk with
  no id on any row was never sent**, and its rows go back to the backlog.
- It takes one of the block's slots, and that slot's share of the CPUs and GPUs the job has: `chunk_slots.sh`, put
  before the chunk's script. With fewer GPUs than slots, neighbours share one. The share is said in the variables
  that name the job's GPUs already, and in no other: on an AMD node only in `ROCR_VISIBLE_DEVICES` where that is one of
  them, or none is set, since HIP reads `CUDA_VISIBLE_DEVICES` as numbers among the devices that one leaves.
- Its whole output is written to `<job directory>/chunks/<chunk id>.out`. What the exchange carries inline is only the
  end of it, so a cut output is read from that file, over the login shape: no `HPCB_RESULT` line is lost.
- **A missing answer proves nothing.** While the scheduler has the block, its chunks are asked for again under the same
  `request`. A node that has the chunk answers the ticket it gave.
- **Once the scheduler says the job is over, the rows' files decide** (`chunk_evidence.py`). Every attempt has a
  directory on the shared disk, made as it starts, with its exit code written as it ends. (It is read only for a row
  whose result line is not in its chunk's output.)

| Its directory | Its exit code | The row |
|---|---|---|
| there | there | it ran to its end: its result, from its files |
| none | – | it never started: back to the backlog |
| there | none | it was cut off: `lost` (an idempotent batch's runs again, a few times at most: [[work_queue]]) |

- **What the rows left is enough.** The block's own directory (`<job directory>`) only adds to it, so a purge of it
  loses nothing. "No directory: it never started" needs the disk to say so: the batch's `tasks` directory or the block's
  own can be listed. With neither, the row is not judged.
- Only a look that **began after** the scheduler's word, and `END_SETTLE_S` later, may say `lost`. A look that failed says
  nothing, and is made again every `FILES_EVERY_S`; `status_words` says why until one works. No clock settles such a
  row: it keeps its state until its files are read, or, after an abort, until `ABORT_READ_S` after its
  last block was seen to be gone.

### A restart, a stop, an abort

- **The pool never stands an endpoint up.** Its tasks are bound to the endpoint that was bound as they began
  (`_beside`, `sched_channel.bound_call`). With none bound, or another one, what they would read on the login node
  "cannot be read now", as for another facility.
- **Right before a submit** `_submit` looks again, under `app.lock` and with the reservation: this server is still bound
  to the facility, the campaign is still open, its envelope still admits. A stop, a drain or a teardown while the block
  was being made ready so leaves nothing behind it.
- **A teardown that keeps the campaign** (`withdraw`, [[work_queue]] `keep_untied`) cancels its blocks that have not
  started, while the login node can still be reached: nothing more is admitted, so they would only idle. A submit on its
  way is waited for. What could not be cancelled is named in the answer. The campaign's envelope is closed with the
  endpoint ([[governance]] `close_admission`), so what is out finishes, but the campaign cannot be resumed.
- **After a restart** (`recover`) the ledger names every chunk and its block. The script is not kept, so the block is
  asked under the chunk's own `request` with a stand-in that only echoes `HPCB_NOT_TAKEN`. A node that has the chunk
  answers its ticket; one that never had it runs the stand-in, and its rows go back to the backlog.
- **`end`** cancels every block by its job id. A block whose submit was never answered is looked for by its name; the
  next reading finds it, or proves that it never was and frees its place ([[sched_channel]] "A job's submit"). A
  cancel the scheduler refused, or could not be reached for, is never said to have gone (`went`), so a teardown does not
  go on over it. One that no answer came back for may have run ("maybe"). `ended_words` says which it was.
  What the reading after the cancel says of a block stands. Every `ABORT_READ_S` it also asks, by their names, for the
  blocks the record calls refused or ended while one could still run: by name, since an old id may be another job's.
- **`listing`** brings the rows up to date and is quiet only with nothing reserved or unanswered, and, in an abort, once
  what the rows left is read, or `ABORT_READ_S` after its last block was seen to be gone. That time is on the record
  (the later of `abort_at` and the blocks' `ended_at`), so it holds for any server that asks. Past it the last read is
  waited for to its end, and the next call goes on as long as reads still bring rows in. What it read goes with it
  (`Listing.answers`), and the queue settles those rows by it in the same call.
- **`room` waits on nothing**: it is called under `app.lock` and reads the ledger and this module's own records.
  Everything that needs the network runs beside the pass (`_beside`), one task per thing to do.

### The environment of its rows

A block's job first runs the facility's site setup from the current registry entry (`facility_ssh(app).block_setup`), without hpc-bridge's own line, which only activates the endpoint's venv. [[node_job]] says how it runs. A campaign's `env` ([[envs]]) comes after it.

### The sign-in

The exchange needs the user's sign-in. When it refuses (`signed_out`), no chunk and no block goes out, `status` says how
to sign in, and what runs on the blocks finishes there and is read from its files.

> [!warning] `nodes` above 1 is refused
> A block is one node. Ask for more blocks.

## What it doesn't do
- Settle, pause, close or chunk anything: [[work_queue]] does, and this module never imports it.
- Run on a facility's multi-user endpoint: [[mep_pool]].

## See also
[[pool_backend]] · [[node_job]] · [[counterpart]] · [[work_queue]] · [[pool_terms]] · [[backends]] · [[row_engine]] · [[governance]] · [[stewards]]
