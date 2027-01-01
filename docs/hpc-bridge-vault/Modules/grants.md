# grants

> [!abstract] Role
> What a token lets the agent that connects with it do (Wave 3C-3b, decision D3). The local [[daemon]] takes a client's word for which of its agents calls. A program that starts an agent of its own for one swarm need not trust it that far: it has the daemon mint a token, and starts the agent with it. A client that connects with a token is that one agent, in that one role, in that one swarm, whatever it says of itself. Strict mypy.

## A token, from first to last

```mermaid
sequenceDiagram
    participant P as the program that starts the agent
    participant D as daemon
    participant A as the agent's hpc-bridge (shim)
    P->>D: hpc-bridge daemon mint-token --role worker --swarm swm-… --agent NAME
    D->>P: the token (stdout), kept as a digest
    P->>A: starts it with HPC_BRIDGE_DAEMON_TOKEN
    A->>D: worker.sock: hello, with the token
    D->>A: MCP, with the tools of the role
    A->>D: a tool call
    D->>D: does the grant stand now, and does it cover this call?
```

A **grant** (`Grant`) is what the daemon keeps for a token:

| Field | What it is |
|---|---|
| `role` | `worker` or `swarm_lead` |
| `agent` | who the client is (`Call.agent`) |
| `root` | its conversation (`Call.root_id`): the swarm's, where the swarm has one |
| `swarm_id` | the one swarm |
| `expires_at` | 47 h after it was minted at the latest (`TTL_MAX_S`: no swarm is open for longer) |
| `lead_gen` | a lead's: which of the swarm's leads it is ([[ledger]] `set_swarm_lead`) |
| `handles` | a worker's: the nodes it may use, by their handles. None named: any that is given to it |

The token itself is opaque: `hpcbt-` and 32 random characters. The daemon keeps its digest alone (`Grants`), in memory, and never writes it to `daemon.log`. A token ends with the daemon that minted it.

## Minting (`mint`)

`hpc-bridge daemon mint-token` asks for one over `d.sock` ([[daemon]]). It is refused:
- by a daemon that is ending, as the token would end with it;
- for a swarm that is not open, or that another process looks after: a token is good only at the daemon that looks after its swarm;
- for a name that no agent can have, and for the coordinator of any swarm;
- for another conversation than the swarm's;
- for a node that is not the swarm's, was given back, or is another agent's;
- for more nodes than one agent of the swarm may hold (`nodes_per_agent`, which the user confirmed);
- for a lead, where the coordinator has not named one. A lead's token takes the role that `open_swarm(delegate=…)` gave out, as the agent itself would with its handle ([[swarm]] `_claim`). So the coordinator still decides who leads, and `delegate=""` still takes it back.

**The nodes that a worker's token names are its own from the minting on** ([[ledger]] `bind_handles`): all of them in one transaction, or none and no token. Any other node is its worker's from the first command on it. Were a named one too, a lead that tried the node out after it had the token made would take it, and the worker would be refused its own node. The same agent can be given another token for the same nodes, so a program can start it anew. A token that ends leaves them that agent's: for another agent, give the node back (`cancel("hnd-…")`) and assign one.

## Every call (`standing`, `covered`)

[[server]] `_install_grant` is the gate. The client's server has the tools of the role alone (`TOOLS`), and every call passes the gate before a tool hears of it. It reads the arguments as the tool would get them.

`standing` reads the ledger afresh. A call is refused where the token was revoked, where its time is up, where the swarm has closed, and, for a lead, where the coordinator has taken the role back or given it anew since. It is refused too where the ledger cannot be read. So a connection that is already open is worth nothing from that moment on. A call under way then goes on to its end (a wait takes 90 s at most), but a lead's does nothing more as the lead:
- `open_swarm(add_nodes=…)`, which bills, asks once more when the job is ready to be submitted ([[swarm_sched]] `add_job`). Only the wait for the login node is left then.
- [[swarm]] `manages` asks the grant each time (`Grant.leads`: its time, its revocation, `lead_gen`). So taking a worker's node back sends the node nothing once the node has answered, and a wait says nothing more of a worker's command.

`covered` holds the call to the role:

| Tool | A worker | A lead |
|---|---|---|
| `run_shell` | on a node of its own (`node=`), or a free command on the login node of the swarm's facility | on a node of its own |
| `poll_task` | its own commands | commands on a node of its own |
| `cancel` | a node of its own | the swarm's nodes, and its jobs but for the last one |
| `status`, `node_telemetry`, `wait_for` | its nodes, its swarm, a sibling swarm's services ([[services]], D6) | the whole swarm, a sibling swarm's services |
| `assign_node` | no | in its swarm |
| `open_swarm` | no | `add_nodes` alone, in its swarm |

A refusal is a tool error: `Refused (swarm_worker). Nothing ran: …` (or `swarm_lead`). Whose a node is, and what a command may submit, the tools decide as for any worker or lead.

## What the rest takes from it

The gate is one place, and there is one more: `Agent.grant` ([[agents]]). [[swarm]] `_role`, `worker_in` and `manages`, and `Agent.holds` and `may_hold`, answer from it first. What the agent sees, waits for and may spend follows from those, so nothing else has a rule of its own for tokens, and a call that the gate let through by mistake is still refused another node. A token never widens a role, only narrows it: an agent whose name holds a node that its token does not name sees nothing of that node.

Whoever starts the agents names them, and `worker-1` is a name for many. So the shells of an agent with a token are kept by its swarm and its name (`Agent.session`), and the results of its commands by those shells: a namesake in another swarm has neither. Two tokens for one name in one swarm are one agent.

> [!warning] What a token does not do
> It bounds what an agent can do **through hpc-bridge**. An agent that runs as the user, outside a sandbox, can still open `d.sock` without its token, and use the user's shell and ssh. To hold it to its token, run it in a sandbox that has `worker.sock` and nothing else of the user's ([[daemon]] "Two sockets"). A worker may run free commands on the facility's login node, and those run as the user there.

## See also
[[daemon]] · [[agents]] · [[swarm]] · [[server]] · [[services]] · [[Configuration]]
