# globus_tasks.py

> [!abstract] Role
> Tasks at the Globus Compute service, for a server that holds no future for them. Today [[pool_tasks]] reads through it.

## How it works

- **A client to read with** (`lookup_client`, `reading_client`): the queue's own runner's, else one of this server's shapes'; `reading_client` else builds the runner's Executor, which sends nothing, so no block starts (a restarted server reads a paused campaign's chunks before anything of its own was sent).
- **The tasks a dead server sent** (`recover`, `Pulled`): by the ids on the record, then those its task groups list and the record names nowhere. It answers what the service said of each, raw; what that means for a row is the backend's.
- **Whose word an exception is** (`client_side`): the SDK's own, or the task's result.

> [!warning] What a failed read proves
> A pull by id that failed says nothing, and a task group that could not be read answers None: what is missing from the rest then proves nothing.

## What it doesn't do
- Settle anything, or know a queue, a pool or a steward.
- Serve the session's block or `poll_task`: [[session_block]] (`_client`, `_client_side`), [[batch]] (`lookup_client`) and [[task_polls]] (`_client`) have their own.

## See also
[[pool_tasks]] · [[session_block]] · [[task_polls]] · [[row_engine]] · [[runner]]
