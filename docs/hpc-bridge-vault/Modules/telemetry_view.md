# telemetry_view.py

> [!abstract] Role
> What an agent reads of its nodes: the answer of the `node_telemetry` tool (2026-12-26). The rows are the page's ([[telemetry]] `by_holder`: the samples joined with the [[ledger]], what is billed, what nobody sampled, which rules hold); this module decides what the call may see, how much of it is sent, and how recent it is. It starts, changes and bills nothing.

## Why
The samples were on the user's page only ([[dashboard]]). An agent whose job runs could not see that its GPUs sit idle, or that the memory limit killed a process, without running `top` on the node through the block it is billed for. The tool gives it the same facts in a few hundred bytes. There is no second copy of a rule: a flag, a bill and "not sampled" are [[telemetry]]'s for both readers.

## How it works
`answer(app, agent, id=, facility=, hours=, detail=, offset=, limit=)`, in this order:

1. **The arguments** (`_asked`): `hours` above 0 (else refused, `bad_hours`), 0.1 at least (the flags read a node's last 5 samples, one a minute) and 168 at most (the days samples are kept); `limit` 1–50; `offset` 0 or more. What was cut is said in the notice.
2. **What the call may see** (`_Look.scope`), below.
3. **A refresh** of only the mailboxes that bring what was asked for ([[telemetry]] `refresh`: 2.5 s at most, never under `app.lock`, one read of a mailbox at a time in the process, and none read less than 12 s ago). Whatever it does, the answer comes from the ledger: a read that fails or is late is a sentence in the notice, and `newest_sample_age_s` says how old the newest sample is. With the stewards or the telemetry off nothing is read, and the notice says which setting turns it on ([[config]] `TELEMETRY_IS_OFF_WORDS`).
4. **The answer** (`_view` → [[models]] `TelemetryView`), read beside the event loop (`_read`): in one thread of the module's own (`_READER`), from a connection that can only read and sees the ledger as it was at one moment ([[ledger]] `snapshot`). With 200 nodes reporting this takes tens of milliseconds, most of it Python over their samples, and the loop serves every other client meanwhile. One thread, not one a call: threads that run Python take turns with the loop, so several would keep it waiting. The ledger's own connection stays the loop's.
5. **What it may see, decided again**: while it waited, a worker's node may have gone to another worker. If so, the answer is read again.

### What a call may see

| `id` | shows |
|---|---|
| none | all that the session's connected facilities hold (`facility=`: that one, connected or not). The ledger is shared by every session of the user on the machine, so what is on another facility is not shown unasked |
| `job-…` | that job; the swarm, campaign or block it belongs to, where it does |
| `batch-…` | the nodes it runs on: its campaign's, or the facility's compute block's |
| `camp-…` · `swm-…` | the campaign's blocks · the swarm's jobs |
| `hnd-…` | that node of its swarm |
| `block` · `block at <facility>` | the compute block up at the agent's current facility (or `facility=`) · at that one, on whichever of its endpoints; none up, the last one in the window |
| `block at <facility> (<id>)` | that one block, by its scheduler's id or its request's, up or not |

A facility is looked for by the name given, then by the key of the bound facility that answers to it (`_keys`): one with two routes has two names, and a block keeps the name of the route it came up by.

An answer gives each block the first of those names that shows that block and no other when it is given back as `id` (`_names_of`, which asks `_Look.named`): `block` where it is the only one, with its facility where there are several, with its scheduler's id where one facility has two (an idle release and a new block, both in the window).

**A worker of an open swarm** (as `swarm_nodes.status` tells one: [[swarm_nodes]]) sees the nodes it holds now, whatever its id, and nothing else. Of a node cut into slices it sees its own slices' worker, state, numbers and services, never another's; what is measured (CPU, memory, GPUs) is the whole node's:
- every other id — another worker's handle, the swarm's job, another job of the session, one that does not exist — gets the same `unknown_id` answer, word for word, and no mailbox is read for it; so no answer tells it that something exists. The tool passes no id to `ToolCall._on` for the same reason ([[core]]): that would answer "that id is on another facility".
- it sees nothing of the job (its id, its scheduler id, its bill), and of its node only what was sampled since the node was given to it: OOM kills counted before, and numbers a program wrote before, are the previous holder's (`_since`). A kill counted between the last sample before the hand-over and the first after it may be either's: it is shown, and, where the node had another holder before, the notice says so (`_killed_around`).
- a node is its own from its first command on it (`Ledger.bind_handle`), and the answer says so; one that its token names, from the minting on ([[grants]]).

**A swarm's lead** ([[swarm]]) is shown its swarm, one of its jobs or one of its nodes, and nothing else; without an id, the swarm.

**Any other agent** is not shown a swarm it does not coordinate: it is left out of the answer without an id (the notice says that one is), and an id of it gets the answer of an unknown one.

### What bounds the answer
- `holders`: a line per job, block, campaign or swarm — `nodes_held` (`nodes_requested` for one that is queued, or that was cancelled or refused with no sign that it ran, neither a bill nor a reading that saw it run: `_holds_none`), `nodes_reporting`, `not_sampled` and why, how many nodes have each flag, CPU, memory and GPU over the reporting nodes, `billed` with its basis and unit, and `walltime_left_s` where the job runs and one of its nodes said when it started. 20 at most (`HOLDERS_MAX`): those of the nodes shown, then the worst; `holders_omitted` counts the rest. With no id, a job the ledger ended unconfirmed ([[governance]] `end_ran_out`) is listed only where a node of it was sampled in the window (`_over_unsampled`): its budget holds its worst case until the accounting lists it, for good where that never happens, so the page's "ended, not confirmed" group keeps it and this answer would have kept it too, weeks after a stop said `down` (Crux, 2026-12). One the ledger still says runs (past its walltime but free to run again, or never read) stays listed.
- `nodes`: a page of them, the worst flag first, then what runs before what ended; `nodes_omitted` and `next_offset` for the rest. Only a record's current run is shown. A node that runs and sent no sample yet has a row that says so and no numbers.
- `custom`, the numbers a program wrote to `$HPCB_METRICS_FILE`: all of them in an answer of 4 nodes or fewer, the first 6 by name a node in a longer one (`custom_omitted` counts the rest, and the notice says `limit=4` shows them). `custom_age_s` is how long before the sample they were written: add the row's `age_s`.
- `detail="series"`: 4 nodes at most, 20 points a node: more samples than that go into stretches of equal length, the mean of each for CPU and GPU, the highest for memory. With more nodes than that in view and no `id` it is refused (`needs_id`).
- `services`, on a holder: the ports that programs on its nodes advertise now, in short ([[services]] `of_record`), from the ledger, 16 at most (the notice says how many there are); a worker's holder has those of the nodes it holds only. All of its swarm's are in `status(detail="services")`.
- `flag_meanings`: what each flag in this answer means and what to do about it (`MEANINGS`), once each. `unread`, `no_sample` and `silent` are said to be unknown, never idle.
- Empty fields are not sent ([[models]] `_OmitsEmpty`).

> [!note] What is left as it is
> Which of the job and the node a CPU or memory figure speaks of is judged from a node's newest 5 samples (the page judges the whole window). A worker's OOM count starts at its node's last sample before it was given, so where that sample is no longer kept (1440 a node, about a day) it counts from the job's start, and the notice says that the kills may be the last holder's. The two clocks are compared as they are: a node whose clock runs ahead dates its last sample before a hand-over after it, and that one sample then passes for the new holder's.

## See also
[[telemetry]] · [[services]] · [[dashboard]] · [[models]] · [[ledger]] · [[swarm_nodes]] · [[agents]] · [[The MCP tools]] · [[Node telemetry]]
