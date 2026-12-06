# reach

> [!abstract] Role
> The reach opt-in (`HPC_BRIDGE_REACH`). What a server started **without** the tools that start reach work says about reach work that is still open: it names that work as work that may still bill, with the tools that see and end it.

## Why
hpc-bridge connects ONE agent to compute. Batches, jobs and their envelope, the endpoint handoff, campaigns and swarms reach past that, so the tools that START them are opt-in (the user's decision of 2026-12-03, from the 2026-12 code review). [[server]] `_register_tools` registers `run_batch`, `submit_job`, `export_handoff`, `open_campaign`, `open_swarm` and `assign_node`, and `run_shell`'s `confirm_spend` and `node`, only when the server starts with `HPC_BRIDGE_REACH=1` (read once: [[config]] `reach`, `server.REACH`). Off, a call that names one fails with a reason naming the flag (`_refuse_reach_starts`); FastMCP would otherwise drop an argument its schema lacks and run the command anyway.

The tools that MANAGE reach work are always registered (the user's decision of 2026-12-04, after a review found the first build wedged): `status`, `cancel`, and the stop's and teardown's `jobs`/`handoffs`/`campaigns`/`swarms` answers. A stop asks about billing jobs and swarms on any facility; with those answers hidden, a job on another facility had kept every reach-off stop from releasing the session's own block. Any session can now see and end what bills. A restart with the flag is needed only to start new reach work.

Reach work outlives the server that started it, in the [[ledger]], so a reach-off server meets it, and its agent may not know it exists. Never hide spend.

## How it works
- `open_work(app)`: the reach work still open. That is the ledger's active batches, jobs, envelopes and campaigns (any facility, as `status()` lists them: [[batch]] `listing`), the swarms whose job can bill ([[swarm_sched]] `live`), and the handoffs of the bound endpoint ([[handoff]] `live`). Each is named `<id> (<facility>, <state>)`.
- `open_work_note(app)`: with reach off (`AppCtx.reach` False), the words for it. They name up to six pieces of work and count the rest, say it may bill, and point at `status()` (batches, jobs, envelopes, campaigns), `status(id)` and `cancel(id)` (those, or a swarm), and the stop's answers. A handoff takes no id there (2026-12 modelling review: the words had said it did): the stop asks about it, and `handoffs="cancel"` ends it on an endpoint hpc-bridge stood up. They say the flag is needed only to start new batch, job, campaign, handoff or swarm work. It is "" with reach on or nothing open. A ledger that cannot be read is said too, not taken for empty. A state dir on a network filesystem keeps no ledger at all, so it is "".
- [[connect]] puts the note in its answer: on an SSH endpoint after the earlier blocks' note; on a facility endpoint in `_connect_mep`, once the attach has bound the endpoint (a handoff is the bound endpoint's). The terms then say "Nothing new is started or billed by this connect", never "Nothing is started or billed yet".
- `with_open_work`: `stop_endpoint` and `teardown_endpoint` ([[server]]) add the note after their answer when reach is off.
- [[swarm]] `spend_refusal`: a coordinator refused a billed start is told the way on in the tools it has. With reach off that is `cancel("swm-…")` or the user's `hpc-bridge close`, not `assign_node`.

## See also
[[server]] · [[config]] · [[connect]] · [[The MCP tools]] · [[Configuration]]
