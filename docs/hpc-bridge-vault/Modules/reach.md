# reach

> [!abstract] Role
> The reach opt-in (`HPC_BRIDGE_REACH`). What a server started **without** the reach tools says about reach work it cannot manage: it names that work as work that may still bill, and says how to manage it.

## Why
hpc-bridge connects ONE agent to compute. Batches, jobs and their envelope, the endpoint handoff, campaigns and swarms reach past that, so their tools are opt-in (the user's decision of 2026-12-03, from the 2026-12 code review). Their descriptions and schemas came to about 32K characters, as much again as the twelve REPL tools, on every turn. [[server]] `_register_tools` registers them only when the server starts with `HPC_BRIDGE_REACH=1` (read once: [[config]] `reach`, `server.REACH`). It also hides the REPL tools' reach-only parameters: `run_shell`'s `confirm_spend` and `node`, and the stop's `jobs`/`handoffs`/`campaigns`/`swarms`.

Reach work outlives the server that started it, in the [[ledger]], so a server without the tools can meet it. Such a server cannot follow it, end it, or take a stop's choice about it. It must never stay silent about it either: never hide spend.

## How it works
- `open_work(app)`: the reach work still open. That is the ledger's active batches, jobs, envelopes and campaigns (any facility, as `status()` lists them: [[batch]] `listing`), the swarms whose job can bill ([[swarm_nodes]] `live`), and the handoffs of the bound endpoint ([[handoff]] `live`). Each is named `<id> (<facility>, <state>)`.
- `open_work_note(app)`: with reach off (`AppCtx.reach` False), the words for it. They name up to six pieces of work and count the rest, say it may bill and that this server can neither follow nor end it, and give the restart with `HPC_BRIDGE_REACH=1` (then `status()` lists it, and `stop_endpoint` or `cancel(id)` ends it). It is "" with reach on or nothing open. A ledger that cannot be read is said too, not taken for empty. A state dir on a network filesystem keeps no ledger at all, so it is "".
- [[connect]] puts the note in its answer after the earlier blocks' note, on an SSH endpoint and on a facility endpoint. It then says "Nothing new is started or billed by this connect", never "Nothing is started or billed yet".
- `with_open_work`: the reach-off `stop_endpoint` and `teardown_endpoint` tools ([[server]]) add the note after their own answer. The stop's logic is unchanged: a stop that asks about jobs, a handoff, a campaign or a swarm still asks and changes nothing. With reach off the agent cannot answer the question, so the note says how to: restart with the reach tools.

## Not covered
Other REPL answers that name a reach tool are left as they are. One example is the swarm refusal of a billed start, which only an agent of an open swarm's conversation meets.

## See also
[[server]] · [[config]] · [[connect]] · [[The MCP tools]] · [[Configuration]]
