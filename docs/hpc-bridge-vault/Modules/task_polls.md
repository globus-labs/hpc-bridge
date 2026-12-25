# task_polls.py

> [!abstract] Role
> `poll_task` by a Globus task id: the answer a task leaves behind once this process holds no handle of it — a batch's row, or an interactive command the ledger recorded as it was sent. It sits below the work queue: a batch's row is brought in by the function the caller passes ([[commands]]).

## How it works

- **`poll_uuid`, `record_interactive`**: `poll_task` by a Globus task id — a batch row, or an interactive task recorded when it went `running`; once REST cannot answer for an interactive one (no client, unreachable, no result), its rc and tail are read from the session dir over the login shape (`_session_result`; [[session_shell]] `wrap(result_key=…)` writes them). An rc in `SIGNALLED` (143, 137, 129, 141) is `complete` with that exit code, and its `notice` says that a signal ended the command and that its output may be partial; of a 141 it says that it is a broken pipe, either a pipeline's own (nothing is wrong then) or its block's end. With no `rc` and an `until` past on the facility's clock (a billed command killed at its ceiling, or whose block ended under it), the answer is `failed`, exit code unknown, with the output's last 4 kB as it stood — never "still pending" forever.
- A command on a block that is a node job is recorded as it is sent, with the block's row, and the node's ticket once it has one (`block_row`, `ticket`): by them a later server asks for it ([[counterpart_driver]] `earlier_command`), and its stop names it. `forget_interactive` takes it off once its own call has the result.

The task is looked up with [[globus_tasks]] `lookup_client`. For a batch row, this process's own future is collected first (`Collect`), else the ledger's record answers. An interactive result is asked for in the order its places outlive one another: the Globus Compute service (about 30 minutes), then the session dir.

## What it doesn't do
- Read a session dir on a facility endpoint (no free channel).
- Import the queue ([[work_queue]]).

## See also
[[commands]] · [[session_shell]] · [[ledger]] · [[row_engine]] · [[globus_tasks]] · [[work_queue]] · [[dispatch]]
