# services.py

> [!abstract] Role
> The ports that programs on our nodes advertise to other jobs, hpc-bridge's side (2026-12-26). A program names its port in its job's services file; the node program ([[counterpart]]) checks whether something listens there and sends the node's list; this module keeps that list, says what is advertised now, and answers `status(detail="services")`. It starts, changes and bills nothing, and no byte of a service passes through hpc-bridge.

## Why
A model served in one job is of use to another job only if that one learns the node and the port. By hand, an agent runs `squeue` for the node's name, guesses which of the node's networks the port is on, and tries the port from the block it is billed for. The node knows all three, and has a way to tell us already ([[stewards]], [[swarm_nodes]], [[node_job]]).

## How it works

### What comes in
`take(led, kind, ref, ev, at)` is called for every message by each reader of a mailbox: [[stewards]] `_read`, [[swarm_nodes]] `_box_keep` ([[exchange]] `read_started` and `read_events` both), [[node_job]] `hear`. It keeps a `services` event whether [[telemetry]] is on or not, moves no steward's or job's state, and never raises: the evidence beside it matters more.

- **The event is a node's whole list**, sent when it changes and again every 300 s while the program there runs (a message can be lost on its way). So one row a node program is kept ([[ledger]] `node_service`), replaced by a higher `seq` of the same record; an empty list means none now.
- **Every field is checked again** (`clean_services`), as a sample's are, for a program on a node wrote them: a name of 48 characters at most, a port, `tcp` / `http` / `grpc`, `ready`, at most 8 numbers or booleans in `meta`, 8 services a node (a slice, where the node is cut into slices) and 64 in one list. No free text is taken, since an agent reads this. What is no use is left out and the answer says so (`unread`).
- **A service is where its node is.** The address is the node's own (`fabric_host`, else its name). An entry that names a host is refused whole, and an address or a name that would lead a client to itself or nowhere (loopback, `localhost`, `0.0.0.0`, link-local) is dropped: no program can send another job's client to a machine of its choosing.

### What is advertised now
`known(led, now, only=)` joins those rows with what the ledger says of the job, block, campaign or swarm that holds each node, and gives a `Node` for each.

- **`ended`**: the scheduler's word that the job or block is over, a mailbox closed, a node its swarm lost for good, or a program of an earlier run of the same job (a requeue). A goodbye from the node is never needed. A walltime that ran out with no word of the end is a guess, which a later word from the node beats.
- **`stale`**: not over as far as is known, but its mailbox was not read well for 90 s ([[stewards]] `SILENT_S`), or the node went quiet: it had sent nothing for a while when we last read. How long a while goes by the node's **own** last word (`_quiet`, 2026-12-27): with samples, three of their periods; without them 900 s, three of the repeats of its list. A second node of a job names the steward it stands beside (`lead`): that one's end ends it, but its heartbeat never vouches for it. A steward's own node goes by its heartbeat.
- **A cut node's services** each name their `slice`. What a call may see of a node is one rule for `status` and `node_telemetry` (`within`): a worker, by its handle, gets its own slice's services.
- **A swarm's node** counts only from the program the swarm took for that node (`swarm_node.counterpart`); a node job's from the newest one of each node.
- **A service ends with the hold it was started in**, for everyone who may see it (2026-12-31). The node says with each service whose it is: `fence`, the name its slice's holder has there ([[counterpart]]), which is the holder's handle. `_of_swarm` lists a service only while that one holds the slice (`_theirs`), and no answer says the name. A slice that is given back is reset at once, but the node's last list is kept until it sends the next, a few seconds later. Until then the coordinator, the lead and a sibling swarm were sent to a port where nothing listened any more. It never goes by a time: a node whose clock was a second behind ours would have a new service hidden for up to 300 s. A node program of an earlier version names nobody, and its services are listed as before.
- **`walltime_left_s`**: from the job's start and walltime, or the end its steward named.

### The answer
`answer(app, agent, id, …)`, for `status(detail="services")`: what the call may see, the mailboxes that bring it read now ([[telemetry]] `read_now`: 2.5 s at most, one read less than 2 s ago not again, one under way waited for, never under `app.lock`), what it may see decided again, then the rows. With no id: those up now on all that the session's facilities hold. With one: the ended ones too, marked, unless `active_only`. Late or failed reads are a sentence in the notice.

**Where nothing reads a services file, that is said** (`_unwatched`, 2026-12-27), never "no service is advertised": an agent would wait for a server that is already up. A job, or a facility endpoint's block, whose steward was not placed has no mailbox, and one that runs may have a mailbox but no steward heard in it (too small a job, or a steward that could not register); the sentence names it and says why in the page's words ([[telemetry]] `no_steward`: the optional consent not given, the exchange not reachable from the nodes, …). With no id it is said once, of the records that run now. With the stewards off [[config]] `STEWARDS_ARE_OFF_WORDS` says it of all of them.

The short lists come from the ledger with no read of their own: `attach` (a job's and a swarm's `status`), `of_record` (`node_telemetry`'s holders, [[dashboard]]'s page). Each has `SHOWN_MAX` (16) services of a record at most (`cut`), for a wide job can advertise eight on each node; where there are more, the notice gives the total and points to `detail="services"`. With telemetry off nothing reads the mailboxes each minute, so they can lag behind `detail="services"`. Where there is no service, those answers are byte for byte what they were.

### Who sees what
The rules are `node_telemetry`'s ([[telemetry_view]] `_Look`), with two differences. **A swarm's worker sees the services on every node of its own swarm**, since a model served on one node for clients on the others is what they are for. **A worker and a lead also see a sibling swarm's services, by its id** (`_sibling`): an open swarm with the same coordinator, or of the same conversation, as one they hold a node of now or lead. A name or conversation that is empty on both never matches. Nothing else of the sibling is shown: not its status, its nodes or its telemetry.

- Which swarm is its own goes by the nodes it holds now, not by its role ([[swarm]] `_role`): while a swarm is open, every agent of the server but the coordinator has a worker's role, those of other conversations too.
- Any other id, one that does not exist included, gets one `unknown_id` answer, word for word, and no mailbox is read for it. `ToolCall.status` passes no id to `_on` for the same reason ([[core]]).
- Its `node_telemetry` lists only those of the nodes it holds.

### The way in from the user's machine
`forward`: on a facility reached over SSH whose connection (ControlMaster) is open now ([[facility-remote]] `open_master`), a line of `ssh -O forward` that opens the service on the user's machine, on `127.0.0.1` only. It is text for a person, every part quoted, and hpc-bridge never runs it; the notice says that the site's rules decide whether forwarding is allowed. None for a service that ended or that only its own node can reach. It reads no SSH config (`-F /dev/null`), so that the user's own `LocalForward` lines are not sent as well.

> [!note] What is left as it is
> An event taken off the exchange while the ledger cannot be written is lost until the node says its list again, 300 s later at most. A swarm that another hpc-bridge process owns is known as that process last read it, and says `stale` once that is old. The blocks of a facility endpoint give their commands no services file, so nothing there advertises.

## See also
[[counterpart]] · [[telemetry]] · [[telemetry_view]] · [[ledger]] · [[swarm_nodes]] · [[node_job]] · [[stewards]] · [[models]] · [[The MCP tools]] · [[Node telemetry]]
