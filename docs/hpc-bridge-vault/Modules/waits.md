# waits

> [!abstract] Role
> One wait for everything that takes time: `wait_for(ids, wait_s)`, and the `wait_s` of `status(id)`. It returns when the first of its ids has news, 90 s at most ([[bring_up]] `_wait_limit`, the same bound as `ensure_endpoint_up(wait_s)`). It only looks: it starts, stops and bills nothing, and takes nothing. Above [[work_queue]], [[sched_jobs]], [[swarm_nodes]] and [[governance]], below [[core]]. Strict mypy.

## What ends a wait

- **One id is one `_Watch`**, by its kind: `_Batch`, `_Campaign`, `_Job`, `_Envelope`, `_Swarm`, `_Task` (a `run_shell` command) and `_Command` (one on a swarm's node). Its `look` gives a key and whether it is over; its `said` gives the word its own status answer uses and one line of counts.
- **News** is a key that differs from the one the call began with, an id that is over (or waits for the user), or one that cannot be waited for. The first look comes before the first sleep, so an id that is over or not known answers at once.
- **The quiet rule:** a row or an array task that completes cleanly is counted and ends no wait. One more error does, and so do a change of state, a swarm's node becoming ready, and the end of the whole. In the demo of 2026-11-03 a 20-row batch had cost one agent turn a row.
- **`endpoint_changed`:** the facility's endpoint is not the one the wait began on (a `connect_facility`, a `teardown_endpoint`). It ends the wait at once.

## How it waits

- What this process and its ledger hold is read every `POLL_S` (0.5 s), which costs nothing.
- What must be asked elsewhere is asked beside the wait by a **`_Reader`**, one for each thing asked, so a slow or failed read on one facility never holds up the news of another:
  - one [[governance]] `tick` a facility every `SCHEDULER_S` (8 s), however many of its jobs and envelopes are waited for, and none while a command holds that facility's login channel;
  - the passes of a batch's or a campaign's queue ([[work_queue]] `_call_pass`), left to the queue's own loop once that runs;
  - one question to a swarm node's counterpart ([[swarm_nodes]] `look_at`), which waits there up to `NODE_S` (10 s).
- A read that got nothing is said on its ids ("not read just now (…)"). It is no news.
- **An id on a facility that is not connected** is read from the ledger alone, and its `note` says so.
- With news in hand the wait gives the first reads still out `GRACE_S` (3 s), so that one answer says what they bring too. With none, a wait shorter than its first read is drawn out to `FIRST_S` (10 s) at most.
- The readers are the server's background work ([[reconciler]], `sched_channel.detached_context`): a read under way when the wait ends, or when the user stops the call, finishes and writes what it read. None goes over an SSH connection of the user's.

> [!warning] A wait holds nothing
> No `app.lock`, no `binds_call_endpoint` and no call in flight: `connect_facility` and `teardown_endpoint` wait for calls in flight, so a wait that counted as one would hold up a teardown for 90 s. Only each read counts, for as long as it takes ([[sched_channel]] `bound_call`, inside `governance.tick`). `status(wait_s)` therefore waits first (`for_status`), on its own, and then answers as it does without a wait.

> [!warning] A wait takes nothing
> A command's handle is only looked at (`future.done()`, `cancelled()`). Its output is still there for `poll_task`, also after a call the user stopped. [[warmth]] `_resolve_task` takes the handle out of `app.tasks`, so nothing here may call it.

## Who may ask

A swarm's worker (`_Own`) waits for its swarm, the commands on its nodes and its own commands on the login node. Any other id is answered in the same words as one that does not exist, and its answer has no `session_spend` ([[calls]] `_fills_spend`). A swarm that another agent coordinates is unknown to an agent outside it.

`wait_for` takes no Globus task UUID (`poll_task` does). A `job-` id that is a block of a campaign's pool is answered with the campaign to wait for (`no_job`).

## See also
[[work_queue]] · [[governance]] · [[reconciler]] · [[bring_up]] (`ensure_endpoint_up(wait_s)`: a block coming up) · [[Event-driven waits]] (what is not built: the steward's mailbox, a longer bound) · [[The MCP tools]]
