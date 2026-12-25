# counterpart_driver.py

> [!abstract] Role
> The session's compute block as one scheduler job of hpc-bridge's own: a [[node_job]], whose first node (the lead) runs the session's commands, asked over the Academy exchange. This is every compute block of an endpoint hpc-bridge stands up on a Slurm or PBS facility ([[context]] `serves`); a facility endpoint, and an endpoint the user runs, keep Globus Compute's blocks ([[session_block]]).

## What it is

hpc-bridge submits the job itself (`sbatch`, `qsub`). So the job's id is known from the submit's own answer on, its state, its reason and its bill are the scheduler's, and a `scancel` or `qdel` of it is the whole of a stop.

Until Stage 11 (2026-12-25) these blocks were Globus Compute's too: parsl submitted a pilot for the first task, hpc-bridge learnt of the job from the workers' answers and the user endpoint's logs, released it by a marker in the job's output file, watched for relaunches, and ran campaigns on a Parsl pool. The cutover removed all of that, with the flags `HPC_BRIDGE_COUNTERPART_REPL` and `HPC_BRIDGE_COUNTERPART_POOL`. A block an older version left is named, never cancelled or taken over ([[earlier]]).

The rest of the session is the same: the tools, the terms, the spend question, cwd and variables ([[session_shell]]), envs, poll handles. It meets the block through [[block_runner]]:

| Piece | What it does |
|---|---|
| `Drivers` | per yes: makes the new block (`fresh`, from [[warmth]] `_fresh_block`), or takes an earlier server's (`adopt`) |
| `NodeBlock` | the job: submitted once, read, its commands |
| `NodeRunner` | stands where [[runner]] `GlobusRunner` does: a view of the block that holds only the check that is out |
| `release`, `standing`, `read_others` | the end, by the ledger's rows |

## How it works

### One job per yes

- The block's row is the reservation the yes made ([[governance]] `block_admission`, `source='pool_block'`); the job is named after it, `hpcb-<row>`, and its id is on the row with the submit's receipt. A `mailbox` on the row is what tells a node job from a pilot (`is_node_job`).
- `advance` is the one step that does anything. It submits the job, in a task of its own (a cancelled call does not cancel it, and the next call waits for the same one), and later reads the mailbox, the node and the scheduler. `canary`, `cold` and `gone` only read what it kept. It is not the check's first act, because the check runs under `app.lock` and scheduler commands take that lock themselves ([[block_runner]]).
- What stands in the way is said, and the yes stands: the program still installing, the login channel busy. No consent to the exchange, or a facility whose compute nodes cannot reach it (`node_exchange: none`), is said **before** the spend is asked for (`cannot_offer`). A missing consent is asked for by that same call and waited for ([[login_gate]] `ask_compute_consent`), stewards on or off.
- A submit without a receipt is looked for by its name, and never repeated. While it is unknown no second job goes out, and its worst case stays held. The driver has no rule of its own for it: a reading ([[governance]]) finds the job, or ends the row `refused` when it is settled that there is none, and the block is then said to be over with nothing billed. Where the scheduler no longer shows what ended (PBS without job history), the reading ends the row `ended` instead (`governance.maybe_made`): the block is over, and its worst case stays counted in what was spent. The same holds for a submit whose answer came and could not be written down (the ledger busy), and for one a closing server left out: it is never called not submitted.
- What was never sent is given back at once. A job's script is written, and its path is on the row, before its submit goes; so a `reserved` row with no `script_path` submitted nothing, whoever finds it. A stop that was cut off before the submit went has taken the approval back all the same: the next call gives the reservation back and asks for a new yes.
- `nodes` above 1: the lead alone takes commands (`lead_only`). A slice says `whole_node=False`, a whole node `True`.
- The job ends itself after the session's idle window, and at its walltime.
- **Its deadline counts from its own yes**: a day in the queue plus the walltime (`governance._block_deadline`), on the row, in Slurm's `--deadline` and in the node program's. An older budget the block goes in never gives it an earlier one. A block that is ended by it, in the queue or on its nodes, says so.
- On PBS the job's chunk comes from `select_options`, `place` and `cpus_per_node`.

### A command

- Each is a `Sent`: a future with a task of its own that asks the node, polls it, and reads what the answer did not carry from `<job directory>/out/<task id>`. Commands of one agent session go one at a time; two sessions' side by side.
- Asking twice is safe: a command has one name (`request`), and a node that has it answers the ticket it gave. So a lost answer is asked for again, and nothing runs twice. A ticket that cannot be written down leaves the command running, and its answer still comes.
- Its `task_id` is in the [[ledger]] (`itask`) from its send on, and the node's ticket once it has one (a record the busy ledger refused is written with the ticket, at a later poll), so `poll_task` finds it after a restart: on the node, else in what it left. One whose own call gives its result goes off the record again. One without a ticket (its server ended before the node had it, as while it waited for its session's last command) is said lost after five looks that found nothing of it, on the node or on disk, and not at the block's end.
- **Lost** is said only when the scheduler has said the job is over **and** a look that began after that word, and worked, found no exit code (`_last_look`). A look that failed is made again.
- A client's cancel ends the command on the node (TERM, then KILL after `KILL_AFTER_S`), never the block. One cancelled while nobody knows whether the node has it is not asked for again.
- With less than `LEAST_S` (30 s) of walltime left no command is started, and one whose answer was lost is not asked for again: the block's end settles it.
- One the block's own end cut (its walltime, or its deadline) says so in its `notice`: its exit code alone reads as the command's own failure. A `TERM` is 143 there and a `HUP` 129 (the kernel sends one to a command that was left stopped when what started it is gone), read from the node or from the files the command left: the wrapped command has a trap for each, without which its shell would leave the code of the last thing it had run ([[session_shell]]). A 141 (`PIPE`) may be the end having reached the reader of its output first, or a pipeline's own (`… | head -1` under `pipefail`, with nothing wrong): on a block that goes on it gets no notice, and once the block is ending or over the notice names both, since nothing the command left tells them apart. An end that did not come through (a stop whose caller went, a teardown whose cancel did not go) is taken back where the block stays in use (`ending`), so a later command's own signal is not put down to it. Where the cancel went and the scheduler still lists the job, it is not (`NodeBlock.cancel_sent`): the command that cancel cuts says so, once its node says that it is ending. A cancel that may have gone and never came ends nothing, and the node says that too. A block's end for want of work (`Gone.idle`, the node's own `idle`) cut nothing, since nothing ran, so a command that a signal had ended before it gets no such notice. Whether the block is ending is its node's word: one that gives no answer to that is asked again, until it does or the scheduler says that the job is over (`_ending`). A command waits `ENDING_S` for that word at most, and not at all once no endpoint is bound: its exit code is here, and while it waits it reads as running and holds a stop.
- A refusal that the node gives without a look for the command (its job is ending), or that comes before the node is asked (a long command could not be written to the job's directory), says nothing of an earlier ask. Where there was one, the command stays out, and is asked for again until the node answers for it or the block is over.

### Not up, and over

- `cold` says the job's id, state, the scheduler's reason and estimate from the first poll on. A job that never starts by itself is said to be that (`earlier._state`: H held, N never started as submitted), and no wait is offered for it (`Cold.stuck`, [[notices]] `_never_starts_notice`). A node that could not run the program (`node_job.Refused`) is said in its own words.
- **A node program that never reaches the exchange** (compute nodes without a way out) looks like a slow start, and at its end like an idle block: it writes "idle" itself. Both are told apart. A running job is said to be unreachable when it has run `UNHEARD_S` (180 s), its mailbox was read and is empty, and its directory was read and holds no word of a start; one that is over, when its mailbox is still empty after the scheduler's word. The words ride on the next spend question, so another block is not approved unaware. hpc-bridge does not cancel such a job by itself: `stop_endpoint` does, or its idle window.
- After a sleep of this machine the node and the scheduler are asked again before the next command (`woke`).

### Its end

- **A stop** (`release`): one cancel by the jobs' ids, by name where the submit's answer was lost, then the scheduler's listing until it has none of them. Only then `down`. Each call to the login node gets only what is left of the stop's time (`within_s`): a cancel with no answer by then is said to have perhaps gone, and the stop is `draining`. A block never submitted gives its reservation back. A submit nobody answered is not over because a cancel by its name went and no such job is listed: the submit may still be running on the login node. The answer is `draining`, with the user's own check and cancel by that name (`sched_jobs.by_hand`), until a reading settles it.
- The stop's answer names the commands that reached the block after it had looked at what runs there, for the block's end may have cut them (`reached_late`), and says of a block that had already run and ended that it had ended, not that it was cancelled.
- **A job the scheduler lists is never written off.** The meter ends the row of a Globus Compute block one walltime after its release ([[governance]] `released_by`): a pilot cannot run longer. A job of hpc-bridge's own may still be queued then, so its row ends only on a listing that was read and does not have it. Until then status names it, a stop cancels it and says `draining`, and a yes takes it.
- `stop_endpoint` ends this session's node jobs and those of servers that are gone. One of another live session is named and left, and the answer is then `draining`. `teardown_endpoint` ends the same ones, and is refused while another live session has one on the endpoint ([[stopping]]); `read_others` first asks the scheduler whether that job is still there.
- **A stop beside a command that an earlier server sent is refused, and names it** (`still_running`). The node says which tickets run, and the record says which commands they are. Tickets are counted from 1 on every node, so only the records of the block's own rows are read (`rows_of`: every row that counted the job, one for each server that took it over).
- **A block the session moves on from**, by a switch of terms or for a batch's next block, goes on the facility's list `FacilityContext.leaving`. Until a stop or a teardown ends it with the session's own block (`release`, which waits for a submit that is still out), `end_switched` decides its end: the job is cancelled once its own node says that nothing runs there (or nothing was ever sent to it, or its node program is gone). Work this session does not count may be on it: a batch's rows or a command that an earlier server sent. A node that is busy or does not answer keeps its job, which bills on, is counted on its ledger row, and is named by status, by the call's answer and by a stop (`leaving_note`). Every later `ensure_endpoint_up` looks again, and so does a task in the background (`watch_leaving`, every `LEAVING_EVERY_S`), so no call has to come. A silent node can hold a switch for about ten seconds more.
- **A re-bind** cancels nothing: it names the job it leaves, or gives back one not submitted yet (`let_go`). The next spend question there names it too, and a yes on its terms takes it back ([[earlier]]).
- **A later server** takes the block over on the same terms ([[earlier]]): the job's facts and its whole charge move to the new reservation's row, and the old row ends `refused`. One ledger transaction does both or neither (`Ledger.take_over_job`), so a job is always on one live row. Where it could not be done (a busy ledger, or another session was first), `adopt` raises `NotTakenOver`: the yes and its reservation are given up, the answer is `needs_confirmation` with the reason, the block bills on where it was counted, and nothing is started beside it. The job keeps its name, so `origin_of` a row can be an older row, and `row_of` gives the row that counts the job now: a `NodeBlock` made before the takeover reads that one.

> [!warning] Rules a change must keep
> - **One submit per yes**, whatever fails, retries, sleeps or is cancelled.
> - **`down` only when the scheduler lists none of the jobs.** A cancel that went is not a job that ended.
> - **What runs beside the calls goes through `_bound`.** With no endpoint bound, a login command would stand one up.
> - **No answer proves nothing**, of the node, the mailbox or the login shape.
> - **Only a stop cancels a job that work runs on.** Moving on to another block does not: its node is asked first, and no other list of what runs is kept.
> - `tests/test_counterpart_driver.py` ends with random sequences of calls and failures against a model of these rules, without a batch's rows (`AnyOrder`) and with them (`AnyOrderOfRows`). They move the scheduler's clock and the ledger's together, for hours at a time: a bound that ends a row, and a deadline, show only then. Run them over many seeds after a change (`SIM_FROM`, `SIM_TO`).

## What it doesn't do
- Decide which of a `run_batch`'s rows go out, or what became of one: [[counterpart_block]] does, and sends each as a command here (`send`). A campaign's rows go out through [[counterpart_pool]].
- Run on a facility's multi-user endpoint, or away from Slurm and PBS (`serves`).
- Clean up `<job directory>/out/`: a command's output stays on the facility's scratch.

## See also
[[block_runner]] · [[node_job]] · [[counterpart]] · [[warmth]] · [[bring_up]] · [[commands]] · [[stopping]] · [[earlier]] · [[governance]] · [[stewards]] · [[ledger]] · [[counterpart_block]] · [[counterpart_pool]]
