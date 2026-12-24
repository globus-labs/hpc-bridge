# parsl_pool.py

> [!abstract] Role
> A campaign's pool on an endpoint hpc-bridge stood up over SSH (`ParslPool`, a [[pool_backend]]): Globus Compute's own blocks (Parsl's engine) on a user endpoint of its own, which the login shape ends and reads. The campaign itself (envelope, rows, states) is [[work_queue]]'s.

## What it is

What makes the pool its own is a block request of its own, `hpcb_block`: the line of hpc-bridge's template that names the session's blocks in their user endpoints' logs. Its config starts nothing before a row is admitted (`init_blocks` 0, `min_blocks` 0), holds up to `max_blocks` one-node blocks, drains each before its walltime (`drain_period`) and releases it when idle (`max_idletime`). A row is sent and read as on any pool ([[pool_tasks]]).

## How it works

- **Whether pools run here** (`takes_pools`): the endpoint's template must render a pool's keys (`drain_period`, `max_idletime`). One that does not, or that could not be read, is refused `stale_template`.
- **The plan** (`plan`, `_pool_uec`; [[counterpart_pool]] starts from the same one): the pool's runtime config is the facility's compute defaults (`warmth._seed_uec`, the session's partition and account, never its block size), the size words (`resources.requested`), `compute: true`, `nodes_per_block: 1`, `max_blocks`, `init_blocks: 0`, `walltime`, `drain_period`, `max_idletime` (120 s, raised to a queue's minimum charge), the workers (`hpcb_workers`, mapped to `max_workers_per_node` by `dispatch_uec`: `workers_per_node`, else one per GPU, else the block's cores) and `available_accelerators` = GPUs. The block's size is the facility's own ([[terms]] `block_size`); its rate is the one rate rule, [[resources]] `rate_of` — so on a PBS queue with no charge weights a campaign is in node-hours, as a job there is (review 2026-12: it had been the block's cores in billing units).
- **Ready to send** (`prepare`): it draws a fresh block request (`hpcb_block`, [[pool_terms]] `draw_token`: distinct from the session's and every campaign's), which the pool's user endpoint's own log names and is how the stop finds it. On Slurm every pool block carries the deadline (`#SBATCH --deadline=`, written into the config) in the cluster's local time (`_deadline_local`: a login-shape `date`, once the login channel is free — waited for as the meter's reads are). A `date` not said just now is `PoolBusy` (`login_channel_busy`, `deadline_unread`): the yes is kept on the open envelope (review round 1: the `date` had run first, unwaited, and a busy channel answered `refused` / `invalid` naming the wrong cause). The wire config is `dispatch_uec`'s.
- **Its stewards** (step 4, stewards on, SSH): the open places one mailbox for the campaign off `app.lock` (`prepare`: `stewards.prepare_pool`, before the wire is built) and puts the key in the runtime config, so the wire it keeps whole (`campaign.uec`) starts a steward in each pool block (`--record camp-…`); its row is written once the campaign is recorded (`stewards.keep_box`, in [[work_queue]] `_record_open`), and a campaign not recorded (the envelope refused it) has its mailbox terminated.
- **abort** (`end`, `listing`): `abort_cmd`: SIGTERM the user endpoint whose own log names the token (`grep -lE '…hpcb_block=<n>$'`) — only where the process its `daemon.pid` names still has that user endpoint's directory in its arguments (`HPCB_POOL_UEP <id> <pid> term|stale|gone|refused`) — then `scheduler_ops._release_cmd(only=((), (token,)))`: the jobs of that directory only, never `uep.<endpoint>` alone. `listing` (`listing_cmd`, parsed by `parse_listing`) then reads what is left (`HPCB_POOL_PROCS`, read before anything names the directory, and `HPCB_POOL_JOBS`). The listing also reads the endpoint manager's own log (`HPCB_POOL_MGR <uep> <start line> <exit line>`), found as the evidence command finds it (`scheduler_ops._uep_evidence_cmd`): exactly ONE manager directory naming the endpoint (else `HPCB_POOL_MGR_FAILED`, and nothing is settled on it), read through its rotation (`endpoint.log.1`, then `endpoint.log`).
- **What the end found** (`Ended.record`): the user endpoint's id, kept on the campaign where none was; `ended_words` says what was signalled, and that nothing was where a `daemon.pid` named another process.
- **The login shape** is the product's own channel: `parsl_pool._login` → `sched_channel._login` → `app.login_channel.runner` (`commands.LoginWorker`) → `_run_shell(shape="login")` — never a fresh SSH.
- **A cancelled batch's rows** (`stop_rows`): the `CANCELLED` marker in the batch's directory, over the same shape.
- **A stop that keeps the campaign** (`spared`): the release leaves this pool's block request, and its user endpoint once an abort recorded one.

> [!warning] Rules a change must keep
> - **The kill and the cancel name this pool alone**: the user endpoint whose own log names the token, and that directory's jobs; never `uep.<endpoint>`, which is every user endpoint's.
> - **`quiet` needs proof that nothing can start a block** (`parse_listing`): no process of its user endpoint and the manager's log showing its exit. A log that was not read proves nothing.
> - **Only the bound endpoint's login shape ends it** (`why_no_end`): a server bound elsewhere reads the campaign and refuses the abort.
> - **It does not import [[mep_pool]]**, the queue or [[backends]]; only [[backends]] imports it. The node counterpart is meant to replace the whole module, so nothing another backend needs belongs here.

## What it doesn't do
- Settle a row or change a campaign's state: it answers, [[work_queue]] acts.
- Use its blocks' stewards to end it: their `end()` ends a block, not the user endpoint that would start the next.

## See also
[[work_queue]] · [[pool_backend]] · [[pool_tasks]] · [[pool_terms]] · [[mep_pool]] · [[backends]] · [[scheduler_ops]] · [[sched_channel]] · [[stewards]] · [[Batch spikes 2026-10-30]]
