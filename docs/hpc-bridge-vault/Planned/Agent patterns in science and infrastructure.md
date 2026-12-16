# Agent patterns in science, and what they need from infrastructure

**Status: position note, 2026-12-16.** It is the spine of hpc-bridge's value case. It sits beside [[Value hypotheses]], which turns it into tests, and [[Utilisation feedback]], which designs one capability it calls for.

**Why this note exists.** The value pilot ([[Value hypotheses - pilot 2026-12]]) showed that a strong model with the facility's guide and one SSH connection is efficient when everything goes right. So hpc-bridge's case is not "faster". It is **the behaviour it makes possible**: in particular, behaviour that does not fit a session shaped for a human at an SSH prompt.

## The mismatch underneath

AI agents doing science differ from both human users and batch workflows. They differ in four ways that an HPC facility's interfaces were not built for:

- **Time.** An agent's session lasts minutes to hours. The jobs it starts run for hours to days. Its human sleeps. With SSH, the agent's presence is its session: when the session ends, nobody is watching the work.
- **Trust.** An agent acts *for* a user without *being* the user. It is tireless, and fallible. SSH hands it the user's whole identity and allocation. There is nothing between "ask me before every action" and "do anything".
- **Multiplicity.** One user can run many agents at once: a swarm, a campaign, several sessions. The scheduler and SSH see one person.
- **Visibility.** An agent sees only what it spends tool calls looking at. It does not see utilisation, queue state or cost unless it goes and looks, and looking costs turns.

## Six patterns

| Pattern | What the agent does | What it needs from the infrastructure | Where plain SSH falls short | What hpc-bridge provides |
|---|---|---|---|---|
| **1. Lab assistant** | Iterates on code and analysis with a person, interactively | Warm compute, a persistent shell (cwd, env), honest feedback | It doesn't, when all goes well: the pilot's finding | A warm block, about 2 s per command ([[REPL-like interaction benchmark]]); cwd that survives the block |
| **2. Closed-loop campaign** | Active learning, parameter search, a self-driving lab: run a batch, decide, run again, for hours to days | Throughput, elasticity, queue awareness, and authority to spend without asking each round, within a limit | Either the user's yes every round, or unbounded trust. Nothing enforces a budget across rounds | Envelopes (a budget the user approves once, enforced on every admission), campaign pools, queue estimates, a meter that never understates |
| **3. Swarm or team** | Many agents, each with its own node, coordinating | An allocation per agent, isolation, leases, a dead-man switch, one shared budget and one meter | Each agent opens its own sessions, with no shared view of the allocation and no isolation between agents | Swarms: a node and a session per agent, leases, a dead-man switch, one envelope ([[Agent swarms]]) |
| **4. Steward or monitor** | Watches jobs, instruments or data, and reacts to events | First-hand telemetry from the nodes, durable state, a presence while the user is away | The agent's session is the only presence, and its view of a job is whatever it last polled | Stewards beside each job reporting first-hand; the ledger; resume across sessions ([[Stewards]]); utilisation advice ([[Utilisation feedback]]) |
| **5. Broker** | Chooses where to run across facilities, by queue, allocation and fit | One interface across facilities, limits stated up front, queue estimates | Every site differs, and some allow no SSH automation, or no SSH account at all | The registry; two routes per facility (the facility's own endpoint, or a personal one); limits stated up front ([[Facility routes]]) |
| **6. Instrument-coupled** | Beamline to HPC: event-driven and time-critical | Compute already warm when data lands; sanctioned channels; data movement | Too slow to start, and often not allowed | Partly: warm blocks and facility endpoints. Data movement (Globus Transfer) is **not built** |

Patterns combine. A campaign (2) is often run by a swarm (3) and watched by stewards (4), and a broker (5) may place it.

## Six capabilities, and the patterns they serve

| Capability | Serves | Built? |
|---|---|---|
| **Work that outlives the session.** The ledger, stewards and resume let an agent start work, go away, and pick it up correctly later, in a new session, after a laptop sleep, or as another agent. | 2, 4, 6 | Built ([[Session continuity]], #371) |
| **Bounded, delegated authority.** "Spend up to X on this, without asking me again", enforced whatever the model decides. | 2, 3 | Built (envelopes; `confirm_spend`) |
| **Many agents on one allocation.** Isolation, leases, one meter. | 3 | Built (swarms, opt-in with reach) |
| **Sanctioned access without SSH.** The facility's own multi-user endpoint, used where SSH automation is not allowed or the user has no SSH account. | 5, 6 | Built (facility routes) |
| **One interface across facilities.** The same tools on Slurm and PBS, on both routes. | 5 | Built (registry) |
| **First-hand telemetry in the agent's loop.** Utilisation, waste and risk pushed to the agent in billing units, so it can pack, resize or release. | 2, 3, 4 | Telemetry is a prototype (#378). Advice is designed only ([[Utilisation feedback]]) |

## What it means for the value case

- **The pitch.** The claims are about what an agent *can do, reliably and within consent*, not speed. hpc-bridge lets agents work the way agents actually work: across sessions, in teams, under a budget the user set once, through channels the facility sanctions. It feeds back what the agent cannot see.
- **The baseline.** It is always the strongest SSH agent we can build. Where that baseline can do the work, we say so (pattern 1). Where it cannot, or can only with unbounded trust, that is the case.
- **Efficiency still counts,** as a capability rather than a speed claim: an agent that sees its own waste can cut it ([[Utilisation feedback]], H14).

## Open

- Pattern 6 needs data movement. It is a candidate for later work, not claimed now.
- **Evidence still to gather.** The patterns are drawn from the work we have seen: the user's swarms on Aurora, steward and campaign use, the external agents' reports, and the beamline and APS context. A short literature pass on agents in science would ground the table for the paper. Self-driving labs, active-learning loops and multi-agent science systems would be the starting points.
