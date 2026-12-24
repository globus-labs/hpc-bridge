# pool_tasks.py

> [!abstract] Role
> What the two pools share as a [[pool_backend]] (`PoolTasks`, their base): a task is sent to a user endpoint of the pool's own, read, and found again the same way on both.

## How it works

- **A task is a chunk** ([[row_engine]] `chunk_script`): one or more rows of one batch, sent through the pool's own runner (`runner_for`): the campaign's OWN endpoint and recorded config, never the bound one's, so a server bound elsewhere never sends a campaign's rows there. A send that raises drops the runner; the next chunk gets one of its own.
- **What came back** (`read`, `failure`): the chunk's output says which rows ran, which never started and whether its block was too near its end. A task the service says failed is the endpoint's verdict on the whole task. A failure of the SDK's own result channel ([[globus_tasks]] `client_side`: a laptop asleep, a network down) is no answer (`failure` returns None): the chunk keeps its slot, the old runner is set aside until nothing is out (`passed`, `close`), its task group stays in `facts`, and the result is read from the service.
- **A send may leave later** (`SEND_GRACE_S`, 60 s): the SDK's own thread submits after `send` returned, so an abort is `down` only that long after the last one (both pools have it).
- **A chunk with no future here** (`recover`): asked for by its task id, then in the campaign's task groups ([[globus_tasks]] `recover`; a chunk's output names it). With no group on the record there is nowhere to look, and nothing is decided. One whose output names no chunk is reported as failed; while one has not answered, nothing is complete.
- **Their mailbox** (`look`): the campaign's own server reads it at most every `STEWARD_READ_EVERY_S` (10 s), within `STEWARD_READ_S` (3 s: a real read is a round trip and a 1 s idle listen), on the queue's pass (`_read_stewards`, never under `app.lock`): into the steward table only — it settles nothing.
- **Room** (`room`): the window ([[pool_terms]] `window_of`). The next block is parsl's to start, so `next_block` (the protocol's default) and `ready` do nothing. `starter` is "user endpoint", and `ended_words` is what `end` said; [[parsl_pool]] words its own.

> [!warning] Rules a change must keep
> - **A campaign's rows go only to its own endpoint and config.**
> - **A steward's words settle nothing**: they go to the steward table, never to a campaign, batch or row record.
> - Only [[parsl_pool]] and [[mep_pool]] import it, and it knows neither the queue nor [[backends]].

## What it doesn't do
- Plan or end a pool: each pool does.
- Retry or settle a row: the queue ([[work_queue]]) does, on what `read` and `recover` answer.

## See also
[[pool_backend]] · [[parsl_pool]] · [[mep_pool]] · [[pool_terms]] · [[globus_tasks]] · [[row_engine]] · [[stewards]] · [[work_queue]]
