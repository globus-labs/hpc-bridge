# waits

> [!abstract] Role
> One wait for everything that takes time: `wait_for(ids, wait_s)`, and the `wait_s` of `status(id)`. It returns when the first of its ids has news, 90 s at most ([[bring_up]] `_wait_limit`, the same bound as `ensure_endpoint_up(wait_s)`). It only looks: it starts, stops and bills nothing, and takes nothing. Above [[work_queue]], [[sched_jobs]], [[swarm_nodes]] and [[governance]], below [[core]]. Strict mypy.

## What ends a wait

- **One id is one `_Watch`**, by its kind: `_Batch`, `_Campaign`, `_Job`, `_Envelope`, `_Swarm`, `_Task` (a `run_shell` command) and `_Command` (one on a swarm's node). Its `look` gives a key, its counts of errors and whether it is over; its `said` gives the word its own status answer uses and one line of counts.
- **News** is a key that differs from the one the call began with, a count of errors that grew, an id that is over (or waits for the user), or one that cannot be waited for. The first look comes before the first sleep, so an id that is over or not known answers at once. `changed` in the answer is since the call began, not since the last call: an agent that wants the latter compares `state` with the last answer.
- **The quiet rule:** a row or an array task that completes cleanly is counted and ends no wait. One more error does, and so do a change of state, a swarm's node becoming ready, and the end of the whole. In the demo of 2026-11-03 a 20-row batch had cost one agent turn a row. An error taken back (a row presumed lost that turns out done) ends no wait either.
- **A throttled array** reads PENDING whenever none of its tasks runs, between two of them too. Once one has begun, the wait takes the array for `running` (`_begun_phase`); `state` keeps the word `status` uses. A single job, or a whole array, that goes back to the queue was requeued, and that ends a wait.
- **A batch in a campaign** changes with its campaign too: the campaign's pause stops the batch's rows, while the batch's own record still says `admitting`.
- **An envelope** is over when none of its jobs is live and no campaign of it has anything left to do. What it holds back for a campaign's pool or a compute block ([[governance]] `RESERVATIONS`) is no job: it stays live as long as the campaign is open, and is neither waited for nor counted.
- **A command** has `poll_task`'s words. `complete` is one that ran, whatever its exit code, which the `note` says. `failed` is one that no result came back of, that was cancelled, or that its node refused to run (`warmth._refused_on_its_node`: the wrong block, or an environment that is gone); `poll_task` says what to do about it, and may answer that one with a phase of its own (`needs_confirmation`, `env_building`). One that is no longer held here is `failed` too, and its `note` says that how it ended is not known here.
- **A batch or a campaign that no hpc-bridge server runs any more** (its own is gone: a restart) ends a wait at once: nothing happens to it until its status takes it over, and its `note` says to call that. It is looked for every `SERVER_S` (5 s) while another server's is waited for (`_Queued`, [[work_queue]] `left_behind`).
- **`endpoint_changed`:** the facility's endpoint is not the one the wait began on (a `connect_facility`, a `teardown_endpoint`). It ends the wait at once, which may be before the teardown is over: `status` then keeps this reason, though its own read is held off (`call_in_flight`), and its notice says both.
- **A cancelled wait ends**, also when something changes in that moment: `_rest` uses `asyncio.timeout`, because Python 3.11's `asyncio.wait_for` loses such a cancel, and the wait then ran on to its end.

## How it waits

- What this process and its ledger hold is read at once when this process changed any of it ([[changes]]), and every `POLL_S` (3 s) for what another process wrote. It was read twice a second by every wait before, whatever happened. A look reads counts, not rows ([[ledger]] `swarm_slice_states`): `tests/test_many_clients.py` has 100 clients wait beside a swarm of 200 nodes, and holds how late the event loop may run.
- What must be asked elsewhere is asked beside the wait by a reader, one for each thing asked, so a slow or failed read on one facility never holds up the news of another:
  - one [[governance]] `tick` a facility every `SCHEDULER_S` (8 s), however many of its jobs and envelopes are waited for, and by however many waits (below), and none while a command holds that facility's login channel;
  - the passes of a batch's or a campaign's queue that this server runs ([[work_queue]] `_call_pass`, `runs_here`), left to the queue's own loop once that runs. Another server's is read from the ledger, which is the same;
  - a swarm's mailbox while nodes of it are starting ([[swarm_nodes]] `hear_starting`), every `START_HEAR_S` (2.5 s): a node that has just said it started ends the wait. Before, only the swarm's own tick heard it, up to 60 s later. It asks nothing once every node is known, nor where another process looks after the swarm; the ledger then says what that one hears. A worker's wait listens for the whole swarm, and is woken by its own node only.
  - one question to a swarm node's counterpart ([[swarm_nodes]] `look_at`), which waits there up to `NODE_S` (10 s).
- **The scheduler reads are shared by every wait of the session** (`_SchedulerReads`, kept in `FacilityContext.wait_reads`). Sub-agents that wait side by side send no more than one that waits for all their jobs: with a read each, a few of them would fill both workers of the login shape. Each wait joins with the envelopes of its ids (`_SchedulerWait`), and a read is of the envelopes of all that are joined then, one read at a time. A wait that joins takes the last read if that ended less than `SCHEDULER_S` ago and covered its envelopes; otherwise the next one comes at most `JOIN_S` (5 s) after the last. A wait that ends only leaves: a read under way finishes for the others, and the reads stop once nobody waits. A read cut off by a re-bind counts for nobody.
- The last read is shared only while the facility is on the endpoint it was made on.
- The readers are made one at a time inside the wait's own `try`, so one that cannot be made (the ledger locked) leaves none of the others running.
- A read that got nothing is said on its ids ("not read just now (…)"), and so is a first one that has not come back when the wait ends. It is no news.
- **An id on a facility that is not connected** is read from the ledger alone, and its `note` says so. A command on a swarm's node is not: it is asked for over the exchange, so a worker in a process of its own, which connects no facility, waits for it all the same. `status(id, wait_s)` does not wait at all for an id on such a facility, but for a swarm it does, as `wait_for` does: the process that owns the swarm hears its nodes over the exchange, and this one sees them on the ledger.
- With news in hand the wait gives the first reads still out `GRACE_S` (3 s), so that one answer says what they bring too. With none, a wait shorter than its first read is drawn out to `FIRST_S` (10 s) at most.
- The readers are the server's background work ([[reconciler]], `sched_channel.detached_context`): a read under way when the wait ends, or when the user stops the call, finishes and writes what it read. None goes over an SSH connection of the user's.

> [!warning] A wait holds nothing
> No `app.lock`, no `binds_call_endpoint` and no call in flight: `connect_facility` and `teardown_endpoint` wait for calls in flight, so a wait that counted as one would hold up a teardown for 90 s. Only each read counts, for as long as it takes ([[sched_channel]] `bound_call`, inside `governance.tick`). `status(wait_s)` therefore waits first (`for_status`), on its own, and then answers as it does without a wait.

> [!warning] A wait takes nothing
> A command's handle is only looked at (`future.done()`, `cancelled()`). Its output is still there for `poll_task`, also after a call the user stopped. [[warmth]] `_resolve_task` takes the handle out of `app.tasks`, so nothing here may call it.

> [!warning] `wait_for` takes over no batch and no campaign
> It is a read-only tool (`readOnlyHint`). (A swarm is no such case: any swarm call, and a facility's bind, starts the server's own loop, [[swarm_nodes]] `ensure_loop`, which keeps the leases and deadlines of every swarm whose server is gone.) Taking over a batch or a campaign whose server is gone takes its lease, pauses it and starts its loop, so only `status(id)` does that (`adopt`, in `for_status`). Where that pauses the batch, `status(id, wait_s)` answers at once: the pause is the news. At first both took a batch over and only then began to wait, so neither told of the pause (review of 2026-12-27).

## Who may ask

A swarm's worker (`_Own`) waits for its swarm, the commands on its nodes and its own commands on the login node. Any other id is answered in the same words as one that does not exist, and its answer has no `session_spend` ([[calls]] `_may_know_the_spend`). Whose worker it is comes from [[swarm]] `worker_in`. A swarm that another agent coordinates is unknown to an agent outside it. The wait of `status(id, wait_s)` keeps the same bounds (`_watch_for`): for an id that is not the caller's it does not wait, and asks no scheduler. A plain `status(id)` of a worker's has them too: `outside` is asked first of all ([[core]] `_status`), and an id it calls outside is refused (`unknown_id`) before a record is read, a batch or campaign taken over, or a wait begun. Whoever is not the coordinator counts as a worker while the swarm is open, so an agent that began a batch before the swarm has its status again once the swarm has ended.

`wait_for` takes no Globus task UUID (`poll_task` does). A `job-` id that is a block of a campaign's pool is answered with the campaign to wait for (`no_job`).

## See also
[[changes]] · [[work_queue]] · [[governance]] · [[reconciler]] · [[bring_up]] (`ensure_endpoint_up(wait_s)`: a block coming up) · [[Event-driven waits]] (what is not built: the steward's mailbox, a longer bound) · [[The MCP tools]]
