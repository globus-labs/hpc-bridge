# transfer

> [!abstract] Role
> `transfer_file`: one small file from this computer to a facility ("put"), or back ("get"), over the facility's Globus Compute endpoint. No SSH, no billed block, and nothing of what is in the file in the answer. Above [[commands]], [[warmth]] and [[stewards]], below [[core]]. Strict mypy.

It is for a script, a config, a small input or result: at most `MAX_BYTES` (1 MiB, 1,048,576 bytes, before it is compressed). scp, rsync over the user's own SSH login, and Globus Transfer are for the rest, and the refusal of a bigger file names them.

## How a file travels

- The file is the argument, or the answer, of a function task ([[runner]] `submit_function`): gzip, then base64. The largest is about 1.9 MB as sent; Globus Compute takes 10 MB a submission and 10 MB a result.
- **The same few functions read, check and write a file here and there.** `put_there` and `get_there` go as their source, with the functions they call (`sent_with`, [[runner]] `function_source`). So each imports what it uses in its body, and names nothing of the module but those functions. `tests/test_transfer.py` runs them in a Python of their own, from that source.
- Both ends check the size and the SHA-256. `unpack` never holds more than 1 MiB and one byte of what a compressed text holds, however much that is.
- **One at a time a facility** (`FacilityContext.transferring`): the SDK sends the tasks that wait as one submission, which Globus Compute refuses past 10 MB with every task in it, a command's too. On a facility's block the second would also find the first there (`block_busy`).

## A file is put in place whole, or not at all

`write_file` writes a new file beside the target, reads it back, checks it, and puts it in place in one step. Without `overwrite` that step is a hard link, which fails where a file was made meanwhile; a filesystem with no hard links gets a look and a rename. A file it replaces keeps its mode; a new one gets the source's, less the umask, so a script can still be run. The umask there is the endpoint worker's, 077 on an endpoint hpc-bridge runs: a file that is sent is its owner's alone, and one for a project's group needs a `chmod`.

A put sent again after an answer that was lost finds its own file there: `exists`, and the notice says it has the very same content.

## What it never does

> [!warning] It never starts a billed block
> **On an endpoint of the user's own** it runs on the free login shape, brought up if it is not. The compute shape is never asked.
> **On a facility's endpoint** there is only the compute block, and a task sent to one that has gone makes the endpoint start ANOTHER. So `_block_problem` lets a transfer through only when all of this holds, and answers `no_warm_block` or `block_busy` otherwise, with nothing sent:
> - this conversation approved the block, a worker of it answered, and its job is known;
> - nothing says since that it may be gone: no check of it is still out (`warmth._check_queued`), and no command there ended with an error, or found another job there, that nobody has polled yet (`_ended_with_its_block`; `warmth._settle_refusals` takes the second in as its poll would);
> - nothing of ours is on it: behind a command the task could still be queued when the block ends;
> - it was heard from within 80% of the facility's idle window (`IDLE_PART`; 45 s where that is unknown);
> - at least a minute of its walltime is left (`BLOCK_LEFT_S`).
>
> The last look and the send are one step under `app.lock`, and a sleep of this computer since the call began counts. The function then checks that it runs in the block's own job (`other_job`) and touches no file in any other.
>
> One case is left: a block that ends just as the file is on its way, before the next answer could show it. The endpoint may then start another for the task that waits. That block is found by its job's id, named, and asked about, as for a command (`warmth._wrong_block_outcome`), also where the answer comes after the call (below). A transfer that fails leaves no block known to be up, so the next one is not sent after it.

- **No directory that holds credentials**: `~/.ssh`, `~/.globus_compute` and `~/.hpc-bridge` (`PROTECTED`), here and there; and, on either side, where `GLOBUS_COMPUTE_USER_DIR` and `HPC_BRIDGE_STATE_DIR` have moved the last two. A variable that begins with `~` protects both the directory in the home and the one it names as written, since what reads it may not expand it. The path is followed to its real place first, and each directory above it is compared by what it is, not only by name. Asked before anything else is said of the path, so an answer never tells whether a file is there.
- **Only a regular file**: a symbolic link at the end of a path, a directory, a pipe, a socket or a device is refused. The file is opened without following a link or waiting for a pipe, and looked at again once open (`open_file`): the one that is read, and the one already there that is compared with it.
- **No swarm's worker or lead** moves a file (`swarm_worker`, `swarm_lead`), and nobody does where the ledger that says who is a worker cannot be read (`ledger_unreadable`). Asked before any path is looked at. While a swarm is open, the server that opened it counts every agent but the coordinator as a worker ([[swarm]] `worker_in`), so the refusal names the swarm and how it ends.

It protects those directories and no others: any other file that the user's account can read or write is allowed, as it is for `run_shell`. A second name of a key's own file (a hard link) outside them is not recognised.

## Paths

- `local_path` is absolute, or from `~`: the server's working directory may be another than the agent's.
- `remote_path` is absolute, or from the home directory there. No variable is expanded (`$SCRATCH`) and no directory is made.
- On a login node `/tmp` is that node's own; a file for a job goes to a filesystem the compute nodes share.

## An answer that does not come

A call waits for its transfer `ANSWER_S` (60 s) at most, or the session's own sync-wait where that is shorter. Without an answer it is `failed`, `no_answer`, and the transfer is a task from then on (`_as_a_task`), like a command that outlasted its call; so is one whose call the user stopped. Everything that holds for such a command holds for it:

- `poll_task` says how it ended, by the id in the notice: the file arrived (where, its size and SHA-256, checked against what was sent), or why not. A late `get` writes nothing here: the call is over, so the agent asks again. What is in the file is never in that answer either (`_late`, through `TaskHandle.reads`).
- A stop waits for it or, once it is presumed lost, names it: one that was only queued may still make a facility's endpoint start a block.
- An answer from another job than the block's is that block found gone and the new one named, whoever reads it first.
- No other transfer goes out behind it on a facility's block (`block_busy`).

Until it has ended it can still arrive, and with `overwrite` replace what was written there since. The notice says to leave the destination as it is, and not to send the file again.

## Reasons

| `phase` | `reason` |
|---|---|
| `refused` | `swarm_worker`, `ledger_unreadable`, `no_facility`, `call_in_flight`, `invalid_path`, `protected_path`, `no_directory`, `not_a_file`, `not_found`, `too_large`, `exists`, `no_warm_block`, `block_busy` |
| `cold_start` | `login_starting`: call again |
| `failed` | `io_error`, `checksum_mismatch`, `not_connected`, `not_sent`, `no_answer`, `error` |

## See also
[[core]] · [[commands]] (`_ready_session`, `_hand_back`) · [[warmth]] (the block's guard and idle window) · [[runner]] · [[swarm]] (`worker_in`) · [[The MCP tools]]
