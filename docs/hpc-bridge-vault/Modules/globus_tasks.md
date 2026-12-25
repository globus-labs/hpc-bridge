# globus_tasks.py

> [!abstract] Role
> Tasks at the Globus Compute service, for a server that holds no future for them. Every backend that sends through a Globus endpoint, and `poll_task`, read through it.

## How it works

- **A client to read with** (`lookup_client`, `reading_client`): (`lookup_client`) the queue's own runner's, else one of this server's shapes'; `reading_client` else builds the runner's Executor, which sends nothing, so no block starts (a restarted server reads a paused campaign's chunks before anything of its own was sent).
- **The tasks this process holds no handle for** (`recover`, returning a [[pool_backend]] `Recovered`): by the ids on the record, then those its task groups list and the record names nowhere. The backend passes `read` (what a task's result says) and `names_its_rows` (whether that says which rows were its own: a chunk's key, a row's report). A failed pull by id is `lost` where the error names a dead worker. After any read that failed the answer is not `read_all`: a task it names no answer for may have one at the service.
- **Whose word an exception is** (`client_side`): the SDK's own, or the task's result. `close_all` closes a backend's earlier runners once nothing waits on them.

> [!warning] What a failed read proves
> A pull by id that failed says nothing, and a task group that could not be read, or whose tasks' results could not, leaves the answer not `complete`: what is missing from the rest then proves nothing.

## What it doesn't do
- Settle anything, or know the queue's engine, a pool or a steward. It sits below [[commands]], which reads by a service id too.

## See also
[[work_queue]] · [[pool_tasks]] · [[session_block]] · [[task_polls]] · [[row_engine]] · [[runner]]
