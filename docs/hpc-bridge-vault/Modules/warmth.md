# warmth

> [!abstract] Role
> The per-shape warmth state machine: build or reuse the shape's runner (`_runner_for`), prove a worker is live (`_confirm_worker`: the canary), hold a billed block behind the spend floor (`_provision`, `_apply_partition` / `_apply_account` / `_apply_walltime` / `_apply_resources`), and drop shapes (`_drop_compute_shape`, `_drop_all_shapes`, `_forget_identity_verdicts`). Poll handles are registered, resolved and drained here too, because a live task is itself a warmth signal.

The caller has the shape's turn and holds `app.lock` ([[turns]]), and what is awaited here lets go of the lock meanwhile (`turns.aside`): the endpoint's start and status, the check that a worker answers, the reads of a login node. So a bring-up of minutes holds up neither a result read nor the other shape. Two functions need neither: a cancelled call registers its still-running command in one synchronous step, and `_endpoint_gone` is a web call.

**Calls that wait for one bring-up share its look.** `_provision` notes each look at a worker as it ends (`_note_looked`, `ShapeRuntime.looked`: what it found, and what it checked). A call that asked for the turn before a look ended answers from it (`_looked_while_waiting`), so fifty calls on a block that is starting send one check, and a failed one is theirs too. A call that comes later checks for itself, as before. What a yes covers is still each call's own.

**The endpoint is both shapes' own**, so starting it and repairing its environment have a turn of their own (`_endpoint_up`, `_repair_broken_env`). A repair restarts the endpoint, so it is put off while the other shape's bring-up is on (`_work_on_the_endpoint`).

## Two kinds of block, one path

`_fresh_block` asks `DRIVERS` (a ContextVar the bring-up sets) once per yes who runs the block it makes, and keeps the answer on `Block.driver` ([[block_runner]]):

- **A node job** (`Block.driver` set; a personal route that names Slurm or PBS, [[context]] `serves`): a scheduler job hpc-bridge submits, [[counterpart_driver]]. The scheduler says whether it is up or over, so nothing below about guessing that is done for it: no wrong-block guard, no presumed reap, no D9 clock. `advance` lets the driver work with the lock let go before a check reads it.
- **Behind Globus Compute** (`Block.driver` None; a facility endpoint, or an endpoint the user runs): a canary task through the endpoint, whose template starts the block. hpc-bridge cannot read or cancel its job, so much of this module infers: from answers, from the clock, from the guard.

A facility block's config also carries its steward's key, set by `_fresh_block` ([[stewards]]).

## The spend clock

**The spend clock starts at the block's proof** (M2 C3, 2026-12). `_provision`'s first confirmation of a block starts the clock (`cost._settle_billing`), then moves the start back to that answer's own time (`_date_block`), never later than now; a requeue is judged by the same time (`_answering_block_since`). `_confirm_worker` dates `_saw_job` the same way (`_heard_from`). **An answer that nobody was waiting for** and that is too old to say the block is up now is read first, by `_settle_unread` (2026-12-26): its block is adopted (`_adopt`), so its bill starts at that answer too, and it then goes as any confirmed block with nothing on it — reaped by the clock with no check sent, or checked again ([[Warmth, the canary & cold-start]]). It stays named for a later stop (`LeftBlock.how` = "check") until a check confirms it. An answer from before the yes that stands now (`_before_the_yes`: never one to a check sent since; else by their ages, on the wall clock too, since a service's answer is dated by it and this machine may have slept) is another block's: `_count_unread` counts it from that answer to its latest end, but for what is counted already (`_counted_to`: `AppCtx.billed_to`, which a reap records too, moved back by any sleep of this machine since the check was sent), as hours with no row of their own, and keeps it as `ShapeRuntime.presumed`, so its clock goes on from there if it answers again. A reap by the clock whose late answer is another job's counts both blocks (`_reap_replaced`). (The clock is monotonic: a laptop sleep pauses it — [[cost]]'s known limitation.) **From the job's start where the check read it** (the billed sweeps of 2026-12-12): for a job that started after the user's yes to this block (`_started_since_the_yes`: the job's age against the yes's, `ShapeRuntime.confirmed_at`, the larger of the monotonic and the wall clock's, `confirmed_wall`, with the slack), `_scheduler_start` counts back from the block's end the check read from inside it (`CanaryResult.worker_remaining_s`: SLURM_JOB_END_TIME, `squeue %L`, PBS stime + walltime) by the walltime, from when the answer arrived, less `_START_SLACK_S` (the check reads its clock in whole seconds, then its capped reads run before it answers: `CANARY_READS_S` + 2 s) — only durations, never the scheduler's wall clock against this machine's. The clock starts there, and so does the block's age (`block.since`, and `job_seen_since` for a later meeting), so its walltime ends where the scheduler's does and a bank to it never counts past the walltime; `block.scheduler_start` records it. None — no end read, no walltime in the config, or a time left the walltime cannot hold (a facility template's own limit) — leaves both at the answer, and so does a job up before the yes: a block an earlier server or session left (on a facility endpoint the yes's check lands on a block already up on the same config, `earlier._second`), a replacement already answering, or a job met again after a stop, a switch or a bind elsewhere and back — its earlier span is counted already, or is not this session's (review rounds 1 and 2: a first-sight test on the answer's stamp had read an answer arriving during a call's wait as a job met again, missed a job met again across a bind, and dated a facility block up 100 min before the yes from its start). `_answering_block_since`'s requeue test adds `_START_SLACK_S` to its grace, so a job at its hard end is still never taken for a requeued one.

**A walltime bound bills the charge allowance too** (2026-12-20; [[resources]] `CHARGE_ALLOWANCE_MIN`). A facility may bill a job past its walltime, so wherever the walltime bounds what a block bills, the bound is `_bill_end(since, wall)` = its walltime's end plus 3 min: `_release_bound`'s cap, `_presumed_past_walltime`'s `billed_until` (the presumption itself still fires at the walltime: the block can no longer run), and `_resolve_left`'s `until` for a busy block or one whose idle window is unknown — so a facility stop banks such a block to the walltime and 3 min, and its notice says "(its walltime and the 3 min a facility may bill past it: …)". `LeftBlock.ends_by`, when the block can no longer run (the prune), stays the walltime's end, and so does `_answering_block_since`'s test of whether a block that answers is the idle-presumed one: `Presumed.until` (the latest it can BILL to) is capped there at its walltime's end — a block answering in the 3 min after it is a new one, dated from its answer, never given the old block's age and a "reached its walltime" question (review round 2). An earlier session's block named from its record carries the same `until` ([[earlier]] `_left`: its walltime's end and the allowance) and the stop notice says it alike ("its walltime and the 3 min a facility may bill past it: when the earlier session last used it is unknown here"). The idle bound (last activity + idle window + `_RELEASE_BOUND_S`) is not a walltime and is unchanged, and the running clock is the time held: neither counts the allowance. Proofs: `tests/test_charge_allowance.py`, `tests/test_mep_stop_names_block.py`.

**A check that failed leaves the clock running while the block could be up.** A confirmed block keeps its identity through a failed check, billed to its release bound (`_release_bound`: last activity, plus the idle window, never past its walltime). A terminal verdict (`_terminal_failure`: a rejected submission, no account, the conflict limit) stops it: a `down` never leaves a clock running.

**The clock's presumption** (`_presumed_reaped`): a block with no work for its idle window, or past its walltime, is taken to be released, without submitting anything, since a check on a released block starts a new billed one. The call that finds it answers `needs_confirmation`, even with `confirm_spend=True`. A node job's end is read from its scheduler instead.

**Whether a block stands** (`block_stands`): whether the shape's billed block is up or on its way as far as this process knows, without a look. A node job of ours stands until the scheduler has said it ended, and at the latest until its walltime or its deadline has passed; a block behind Globus Compute until the clock's presumption, and at the latest its walltime after it started; one that nobody has seen up, for a day in the queue as well (`_QUEUED_S`). The local [[daemon]] stays for one ([[core]] `obligations`).

**D9: a new block queued behind an earlier block's work is billed from its confirmation** (`_billed_behind`; facility endpoints and endpoints the user runs). The new block shares the earlier work's user endpoint, so its check can queue behind that work and read `provisioning` while it bills. The clock runs from the yes while that work is out (`_earlier_block_work`), and only evidence ends it (`_still_out`): a lost task that never resolves holds it until a stop, a reap or a terminal verdict, an over-count and never an under-count. After the work ends it runs on to the latest the earlier block could idle to. Every place that would stop a clock without having looked at the block goes through `_bank_unless_behind`. A block let go of meanwhile is counted on as a `LeftBehind` (`_carry_behind`, `_settle_left_behind`), and while either runs, every answer that carries `session_spend` says so and names the user's own cancel (`_behind_note`).

**A re-bind keeps the session's spend** (the user's decision of 2026-12-06). `_drop_all_shapes` — a connect's re-bind, a teardown, a facility detach — banks every shape and adds its node-hours to `AppCtx.released_spend`, which nothing clears, so `session_spend` is the session's on every facility it was bound to. It used to reset that to 0, so a teardown and a detach read their figure first and set it by hand ([[spend_view]] `with_session_spend`). Each block's ledger row outlives the binding too, and says the same hours. A bind elsewhere still drops `left_blocks` and `billed_to`, so a block of the first endpoint confirmed again after a bind back is billed from its new confirmation; that run can overlap its earlier tail and count twice — the documented over-count ([[Cost control]] "Billing: to the bound, each tail once"), now in one session total where it used to be split across two bindings. `_drop_all_shapes` also adds one to `AppCtx.compute_stops`: a yes given for the binding that went starts nothing on the new one ([[bring_up]] "What a yes covers"). A bind elsewhere still drops `left_blocks` and `billed_to`, so a block confirmed again after a bind back can count twice: the documented over-count ([[Cost control]]). `_drop_all_shapes` also adds one to `AppCtx.compute_stops`: a yes given for the binding that went starts nothing on the new one.

## Evidence keeps its block

A reap, a rejected submission and a switch each start a fresh `Block`, so the record is the block's identity and evidence carries the record it was gathered on (`_same_block`: `rt.block is block`). A task's result (`_resolve_task`), the canary's shortcut for live work, a batch row ([[session_block]]) and a block's age and job (`Block.answer`, never the runtime's last check) are all read that way, so a late result of an old block never vouches for a new one. The cold-start grace (`Block.cold_since`) is the block's too.

**Jobs are dated by their scheduler id.** `AppCtx.job_seen_since` keeps when each job was first proven up, so one met again after a switch or a reconnect keeps its age. A job answering more than `_REQUEUE_GRACE_S` past its walltime was requeued under its id and starts a fresh walltime.

## Switching terms

`_apply_partition`, `_apply_account`, `_apply_walltime` and `_apply_resources` refuse while work holds the block, and hand a real change to `_repoint`: the yes covered the old terms only, so it asks again unless the call carries `confirm_spend=True`. What happens to the old block differs:

- a node job goes on `FacilityContext.leaving` and is cancelled once its node says nothing runs there ([[counterpart_driver]]);
- a block behind Globus Compute cannot be cancelled: it is banked to its latest end and kept in `left_blocks`, only to be named (`_leave_switched`, [#178](https://github.com/globus-labs/hpc-bridge/issues/178)).

The new value is the session's choice (`AppCtx.compute_choice`), seeded into every later compute runtime (`_seed_uec`); a re-bind forgets it.

**A block's size is a term too (2026-10-24, [[Resource requests]]).** `_apply_resources` is the
analogue of `_apply_partition` for resources.requested's updates (cores, memory, GPUs, nodes, whole node; None clears a
key): refused while a task or a sync-wait command holds the shape, a real change handed to `_repoint` (which now
takes several keys at once and writes None as a pop, in the runtime config and in `AppCtx.compute_choice`), and
`_seed_uec` applies the session's choice the same way. [[terms]] `block_key` (partition, account and
what the block holds, `size_key`) is what `switch.terms` / `switch.reap_terms` record and compare, so a size change re-asks and a
switch back to the confirmed size is back on its terms; `_void_rejected` keeps the size too (`ShapeRuntime.rejection.size`).

**Review round 1.** `_apply_resources` compares what the block holds before and after ([[terms]] `size_key`): the
same block in other words (`cores=8` when 8 is the proposed slice, `whole_node=True` on a whole-node partition) is the
session's choice with no switch. `_provision` reads the size again after `adopt_endpoint` (`asked_size` vs the size then)
and, when it differs, drops the confirmation before anything starts (`ShapeRuntime.unstarted`, said by the re-ask).
`_repoint` records whether a switch moved the size (`switch.size_moved`) for the re-ask's words.

**A block's walltime is a term too (2026-12-10, [[Next priorities 2026-10]] #4).** `_apply_walltime` is the analogue
of `_apply_partition` for ensure_endpoint_up's `walltime=` (HH:MM:SS, checked by [[terms]] `walltime_arg`; compute
shape only): the same length however the config spells it (a details= `1:00:00`, Slurm's `1-00:00:00`) is no
switch, and the session keeps the config's own text (review of #319); refused while a task, a sync-wait command or
batch rows hold the shape, a real change handed to
`_repoint`, which records whether a switch moved it (`switch.walltime_moved`) for the re-ask's words ("partition,
account or walltime"). `block_key` carries the walltime as its fourth term, and `_void_rejected` keeps it
(`Rejection.walltime`), so the re-ask after an over-long block the scheduler REJECTED tells a shorter one from the same
terms. The value persists in `AppCtx.compute_choice` like the partition, so `_seed_uec` seeds it after a stop and
[[connect]]'s next-block terms read it. Every bound reads the walltime from the shape's config, which the switch
rewrote: the runner rebuilt for it (`runner_stale`) gets its task ceiling (`config._task_ceiling_s`), and
`_presumed_past_walltime`, `_release_bound` and `_resolve_left` read the new block's — the old block is left
(`_leave_block`) on its own walltime before the config changes.

## A block behind Globus Compute

**The wrong-block guard** (shell side in [[session_shell]]). A command to such a block carries the job it must run in (`_guard_job`: a billed shape, one block at most, spend confirmed, job known). If it reaches another job it does not run: `_wrong_block_outcome` marks the old block reaped and asks again. A node job needs none: its commands go to its own node.

**A rejected submission, and one that may have queued.** When a check fails because the scheduler rejected the block's submission, `_void_rejected` drops the confirmation (no block was created) and keeps the cause for the re-ask. parsl also calls a submission failed when it reads no job id, although the job may exist: the submit exited 0, printed a job receipt, was killed by a signal or timed out ([[runner]] `may_have_queued`, #212). Then nothing is voided: the block request is **held** (`held_block`), nothing more is sent to it, since another check could submit a second job on the old yes, and only a stop or a teardown ends the hold. A switch is another block request.

**Left blocks** (`_leave_block`, `_resolve_left`). A facility stop, detach, reconnect or switch lets the block go while it bills. It is named (its job, else a queued check), banked once to its latest end, and remembered in `AppCtx.left_blocks`; it is never billed or dated again. `_left_block_state`, `_left_spend_stopped` and `_left_job` are the answer fields: `spend_stopped` is never true.

**A wait's watch** ([[bring_up]]). `watch_of` holds the check that is out; while `WATCH` is set, a look reads only that check's answer and sends, rebuilds and repairs nothing (`WatchMoved` if the endpoint, runtime or runner changed).

## Liveness and recovery

`_note_dispatch` reads each dispatch as a signal: a result or a still-running task refreshes the confirmation, a failure voids it (`_void_warm` keeps it as the last proof of life), except a result too big to come back, which the worker produced by running the command. After the host slept, `note_wake` renews runners and looks each open handle up by id (`_prove_handles`).

A login user endpoint whose Python cannot import is repaired once, on an endpoint hpc-bridge stood up (`_repair_broken_env`, [[facility-remote]] `repair_endpoint_env`), and not while work of ours runs on the endpoint.

**What a login node's checks taught is kept per endpoint (#379).** `_retire_runner` keeps a login runner's learnt wait and last proof of life in `AppCtx.check_learning`; the next runner for that endpoint starts from it ([[runner]] `carry`). The proof carries only to the same user-endpoint config and only if newer than the endpoint's last start.

## Before anything starts

**No bootstrap of a dropped config** (2026-10-20). A failed connect leaves its facility bound; when [[connect]] dropped that config (`_drop_failed_details`), it marks the facility object (`AppCtx.dropped_binding`), and `_provision` raises `DroppedConfigError` first — before any spend or state change — while no endpoint is up: `ensure_endpoint_up` answers `down`, `run_shell` `failed`, with the failure and the two routes ([[notices]] `_hpc_bridge_error` shows it as it is). The next bind ends it.

**No bootstrap on a dead login.** `_provision` bootstraps when no endpoint is bound — reached without connect's gate by a startup pin (`HPC_BRIDGE_MACHINE`) or a call after a teardown — and the bootstrap may copy the stored login to the login node. So it first asks [[login]] `check_stored_login(force_refresh=True)` (forced: a refresh token revoked while its access token is still valid is caught too) and raises `LoginExpiredError` on `expired`, before any SSH: `ensure_endpoint_up` answers `down`, `run_shell` `failed` (via `_error_outcome`), connect's bootstrap `failed` (via `_explain_provision_error`), each with [[notices]] `_hpc_bridge_error`'s dead-login text. `unchecked` carries on. A MISSING login (which that check reads as `unchecked`) is stopped before: `_require_login`, asked past the floors whose answers only state terms (the spend question, the account floor, an earlier server's block) and before anything reaches Globus — a bootstrap, `ensure_warm`'s status read, a check — or a yes is recorded. It raises `LoginNeededError` (its text, [[login]] `NO_LOGIN`), which the tools answer with the login's link ([[server]], the login gate of a call that reaches Globus) and hpc-bridge's own calls with its words. Never cached: a local SQLite read at each call (2026-12-09).

**Earlier servers' blocks.** `_provision` records each new block request in the ledger before its check is sent, and asks before starting a block beside one an earlier server left ([[earlier]]).

## See also
[[Warmth, the canary & cold-start]] · [[Resource shapes & the spend floor]] · [[Cost control]] · [[block_runner]] · [[counterpart_driver]] · [[bring_up]] · [[commands]] · [[stopping]] · [[runner]] · [[session_shell]] · [[earlier]]
