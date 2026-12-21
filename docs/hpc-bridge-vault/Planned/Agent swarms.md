# Agent swarms: design

> [!abstract] In one line
> Designed 2026-12-02. **Phase 2 is built** (branch `feat/swarm-phase2`: agent-keyed state, `open_swarm`, the out-of-band `hpc-bridge confirm`; §13 "Phase 2, as built"); **phase 3 is built** (branch `feat/swarm-phase3`, hermetic only: the swarm's one job, a counterpart per node, nodes as handles, leases and the dead-man switch, every close path ending the job; §13 "Phase 3, as built"); phases 4–5 are not. A harness's swarm (first: Google Antigravity's swarm mode) in which each agent, perhaps by class, gets its own HPC node with a persistent session. The node's work goes through an Academy **counterpart** running inside the job: the [[Job stewards|steward]] generalised. The job's lifecycle goes through Globus Compute's free login shape, as Jobs mode does ([[jobs]]). A **swarm core** inside the hpc-bridge process holds one envelope with one approval (confirmed out of band), one owner of the swarm's job, the table of agent ↔ node ↔ counterpart, the leases and the accounting. First target: ALCF Aurora.

> [!note] Since the code review's slice 7 (2026-12-04; §13 "Phase 3, after the code review")
> What the design below still describes but the code no longer has: **separate mode** (a job per agent, D10's "conceptual primary") was never built and is removed — one job the agents share is the only mode; the **collector** and the counterparts' **pushed events** (§3, §10) are removed but one — each counterpart sends ONE "started" message, its id, to the swarm's mailbox on the exchange (which any process of the user's identity reads), and hpc-bridge learns it from that, or from the job's directory, and hears everything else in the counterparts' answers. The swarm's job is **bound to the facility and endpoint it was asked on**, is **never requeued** (`-r n`, `--no-requeue`), and is **metered by Jobs mode's reading**. Read those passages as history. Test application: in-silico modelling of enzyme reactions and their products. Decisions D7–D17 are the user's (2026-12-02). Phase 1, a free probe spike of Antigravity, ran on the CLI (§2); its App runs wait.

_Design lead's draft, 2026-12-02. Inputs: the user's decisions of 2026-12-02; the batch design ([[Batch and swarm execution]]: the envelope §3, the ledger §4, ending honestly §5, sharing one pool §6 with D1, templates and pools §7, phases 3a, 3b and 4, D1–D6); the steward spikes ([[Job stewards]], Tiers 1 and 2); [[Batch spikes Polaris 2026-11-30]]; the modules [[pool]], [[jobs]] and [[handoff]]. Also a research report on Antigravity's swarm mode (2026-12-02; App 2.37.0, CLI `agy` 1.5.22, Python SDK 0.1.24; a working file, not kept in the repo), whose confidence tags are kept below. And Aurora's queues and login node, read live and read-only over the user's SSH on 2026-12-02 (`qstat -Qf`), with ALCF's user guides. No product code. **The decisions continue the batch design's numbering** (D1–D6 are there), so one D-number names one decision across both notes._

## 0. The calls in brief

1. **A counterpart per node, not a Compute task per command** (D8). An agent's work on its node goes to an Academy agent in the job, over the Academy exchange. Globus Compute runs only the lifecycle: `qsub`, `qstat`, `qdel` and files, over the login shape.
2. **The swarm's job is a Jobs-mode job** (D11), never a pool block. It has a job id at `qsub`, it can be cancelled queued or running, parsl never relaunches it, and nothing idle-releases it. As built: its ledger row is a Jobs-mode job row in the swarm's own envelope, metered by Jobs mode's reading (`meter.job_reading`, taken by the swarm's own look); its submit is its own (the claim, the unknown-fate lookup by name, the sweeper), not Jobs mode's admission.
3. **The core lives in the hpc-bridge process, keyed on the agent** (D9). One hpc-bridge process most likely serves the coordinator and every worker. All per-agent state needs an explicit agent id; shared state lives in the ledger. A daemon waits for evidence that it is needed.
4. **Two modes** (D10). N separate jobs, one per agent, is the conceptual primary. One N-node job divided across agents is Aurora's mode and the pilot's. As built: only the shared job (separate mode was never built, and slice 7 removed it).
5. **The human approves once, out of band, and the server enforces** (D16). The harness's own prompts can be bypassed, so the launch is confirmed in the user's own terminal or browser, and the per-agent max is checked on every call.
6. **No idle release, so leases, a dead-man switch and walltime end what nobody ends** (D12, D14). Antigravity says nothing when an agent goes away.
7. **Roles are guard rails, not security** (D13). Every agent acts as the user's one Globus identity.

## 1. Goals and non-goals

**For:**
- **A harness's swarm** whose agents are distinct entities, each holding a node (or a node per class) for the swarm's life. The first is Antigravity's `/swarm`. The design stays generic across harnesses and facilities.
- **The test application:** in-silico modelling of enzyme reactions and their products. Its shape is open (§14, O1).

**Goals:**
- One approval for the whole swarm, confirmed by the human, enforced by the server.
- A persistent session per agent: its state, and its long processes, stay on its node between calls.
- An honest account per node and per agent, idle time included.
- A swarm that ends when nobody is left to end it, and a stop that never says `down` while a node can bill.

**Non-goals:**
- **Hosting the swarm's agents.** The agents and their models run in the harness, on the user's machine. A counterpart is infrastructure (a steward with a shell), never a model agent. The batch design's non-goal "hosting agents" stands.
- **Launching the harness from a job or a login node** (§2).
- **A facility-side coordinator.** It was rejected earlier; the coordinator stays on the user's side (D13).
- **Phase 4's HTTP front end, restricted profile and Python API** (D9).
- **Remote Agents.** They cannot use local MCP servers, so they need a hosted HTTP service: one of D9's conditions for a daemon.
- **Security between agents of one swarm** (§6).
- **Cross-facility swarms.** One swarm, one facility, as for campaigns.

## 2. The harness: what Antigravity gives us

Swarm mode is a preview, three weeks old on 2026-12-02. Tags are the research report's: *confirmed* (in the linked source), *community* (a GitHub issue or forum post), *unverified* (undocumented or inferred). U1–U8 are its open unknowns (§13, phase 1).

| Fact | What it shapes | Tag |
|---|---|---|
| `/swarm` makes the current conversation the coordinator. The coordinator picks the roster (named workers by role, a `@verifier` per 2–4 workers, a `@monitor`); the user can steer it, not fix it. Workers talk only through an append-only @mention board | A roster's classes decide who needs a node. Anything passed on the board is seen by every worker | confirmed |
| Members are Active, Waiting (asleep, no time limit) or Killed. No end-swarm action | A Waiting worker's node bills while its agent costs nothing | confirmed |
| Probably one MCP server process per configured name, shared by the coordinator and every worker in one Antigravity process | The core must serve many agents in one process (D9) | strong inference; unverified for the App and for custom agents (U1) |
| Every `tools/call` carries `_meta["antigravity.google/root_conversation_id"]` (CLI ≥ 1.4.4) | It names the swarm, not the worker | confirmed; the same value for every worker, and the App sending it, unverified (U2) |
| A PreToolUse hook gets `conversationId` and can return `overwrite`, a shallow merge into the tool's arguments | The likely per-worker identity (§5) | hook API confirmed; firing inside swarm workers with their own id unverified (U3) |
| Nothing reaches the server when a worker is killed, waits, pauses on quota, or when the swarm ends. The Stop hook fires per turn | Leases owned by hpc-bridge (§8) | confirmed (no hook); "no MCP notification" is inference (U4) |
| MCP calls run with no prompt under Turbo, CLI always-proceed, Remote Agents (Turbo by default) and the SDK's default policy. Plugin hooks fail open. No MCP elicitation | The spend gate is the server's, confirmed out of band (D16) | confirmed |
| One plugin bundles skills, `mcp_config.json`, hooks and custom agents; `.mcp.json` is ignored. `agy plugin import claude` converts a Claude Code plugin. Server `instructions` were read 0 times in 424 sessions | Delivery as a plugin; guidance in `SKILL.md` | confirmed; `instructions`: community |
| Processes sharing `~/.gemini` take over each other's live conversations: duplicated turns, MCP calls to the wrong server. One report: about $344 in 4 minutes. A nested launch made a runaway-spend fork bomb | Idempotency keys (§8); **never launch the harness from `run_shell` or a job** | community, reproduced independently |
| The App resumes interrupted conversations (App 2.35.1) | A written-off agent can call again: ghosts (§8) | confirmed |
| Lazily loaded tools go through `call_mcp_tool`, which corrupts nested objects and arrays | The swarm tools take flat arguments (§11) | community |
| 180 s per call, 300 s to connect (`timeoutSeconds`) | Return, then poll | confirmed |
| Antigravity's SSH-host mode fails on shared `$HOME` (`SHARED_HOME_UNSUPPORTED`) and forces `ControlMaster=no` (an MFA per connection) | The harness runs on the laptop; hpc-bridge talks to Aurora | confirmed |
| Business and enterprise accounts need an admin for `/swarm`, allowlist MCP by command and arguments, and lack Remote Agents and Auto mode | The user's account is personal (consumer) (D17) | confirmed |

**The probe spike's results (2026-12-02, CLI `agy` 1.5.22, headless, a throwaway HOME; runs 1 and 1b of `spikes/antigravity/RUNBOOK.md`).** These supersede the tags above where they differ:

| Finding | Run | What it settles |
|---|---|---|
| **Workers added clean have no MCP tools** ("no MCP tools declared"); only the coordinator has `call_mcp_tool`. **Workers forked from the coordinator's conversation do** | 1, 1b | The skill must tell the coordinator to fork every worker that needs hpc-bridge (§6) |
| **One** `probe` process and **one** `eager` process served the coordinator and both workers | 1b | U1 for the CLI: one shared process (D9). The App is still open |
| `_meta["antigravity.google/root_conversation_id"]` was the same on every call, lazy and eager | 1b | U2 for the CLI: the swarm's id |
| **`_meta["antigravity.google/conversation_id"]` is per worker** (coordinator, w1, w2 each their own), and equals the PreToolUse hook's `conversationId` on all 9 calls | 1b | **Agent identity comes from the request itself**, set by the harness, not the model (§5). The research had this as "no per-worker id" |
| The hook fires inside forked workers, each with its own id | 1b | U3: a cross-check, no longer needed for identity |
| Nested arguments arrived exactly on both the lazy (`call_mcp_tool`) and eager paths | 1b | The corruption bug does not reproduce on 1.5.22; flat arguments stay a safe default |
| Permission rules of the form `mcp(<plugin>_<server>/*)` allowed the plugin's tools in a headless run | 1, 1b | The rule name for a plugin server |
| When `agy` exits, each server gets stdin EOF (no signal) | 1, 1b | Part of U4: the host's exit is a clean, detectable end. Killed and Waiting workers (interactive) are still open |

Still open: the App (U1, U2), killed and Waiting workers (U4), ask rules (U5), custom agent types for workers (U6), timeouts and `background` (U7). The App runs wait for a time that suits the user.

Dynamic Workflows (`type_name` = a custom agent) and an SDK launcher give a class per agent and, for the SDK, a process per agent. The report rates them a better fit than `/swarm` for "N agents, one class each". `/swarm` comes first by the user's choice (D7); the core must not depend on which route made the agents.

**Version floors:** CLI ≥ 1.5.8 (ask rules on eager tools) and ≥ 1.5.22 (`rootConversationId` in hooks, inside subagents too).

## 3. The shape: a counterpart in the job

The user's design (b) (D8). The stateful job is a coupling between a swarm agent and its counterpart inside the job.

```text
  the user's machine
  +---------------------------------------------------------------------+
  |  user <--> coordinator agent        workers  @w1  @w2  @w3           |
  |            (privileged)             (each: a handle to one node)    |
  |                 \                       |    |    |                  |
  |                  +---- MCP tool calls --+----+----+                  |
  |                                 |                                    |
  |   hpc-bridge process (one per harness process)                       |
  |   +---------------------------------------------------------------+ |
  |   | swarm core: envelope + approval | owner/submitter of the job   | |
  |   | assignment table agent<->node<->counterpart | leases            | |
  |   | collector | accounting          ledger.sqlite3 (0600, WAL)     | |
  |   +---------------------------------------------------------------+ |
  +-----------|--------------------------------------|------------------+
              | login shape                          | Academy exchange (HTTPS)
              | (Globus Compute, AMQP):              | actions, events,
              | qsub / qstat / qdel, files,          | lease renewals
              | the exchange token                   |
  +-----------v--------------------------------------v------------------+
  |  the facility: PBS job 123 (N nodes, written by Jobs mode)          |
  |  +------------------+  +------------------+  +------------------+   |
  |  | node 0           |  | node 1           |  | node 2           |   |
  |  | counterpart c0   |  | counterpart c1   |  | counterpart c2   |   |
  |  |  <-> @w1         |  |  <-> @w2         |  |  free (billed)   |   |
  |  | session, dead-man|  | session, dead-man|  | dead-man         |   |
  |  +------------------+  +------------------+  +------------------+   |
  +---------------------------------------------------------------------+
```

**Two channels, two jobs.**
- **The lifecycle** goes over the login shape, the product's own channel, which costs nothing: the job script, the `qsub`, the meter's `qstat -x -f`, the `qdel`, the counterpart's venv and its token file. On Aurora that is hpc-bridge's own endpoint on the login node (Aurora has no facility endpoint).
- **The work** goes over the exchange: the agent's command reaches its counterpart, which runs it on its node and keeps its state. A9 measured `status()` at 50–125 ms from a laptop to Polaris through the hosted exchange. A Globus Compute round trip is about 2 s.

**Why not a pool block** (D11). A block carries parsl's behaviour: a block cancelled with work queued is relaunched (S6, A4, A9), a block idle-releases, and on a facility endpoint a block has no job id until it runs. A job we write has none of these. A3 also showed why a counterpart is never a Compute task: a never-returning task at walltime made parsl start an unconfirmed replacement.

**What the compute nodes need:** egress to the exchange (through the facility's proxy: A8, Polaris) and the token file. They never talk to the endpoint, so the compute block's network interface (`hsn0` on Aurora, still unvalidated: [[Aurora (PBS + bastion) bring-up]]) is not on the swarm's path.

## 4. Two modes

| | **Separate jobs** | **Shared job** |
|---|---|---|
| What | One Jobs-mode job per agent (or per class), one counterpart in it | One N-node job; one counterpart per node; the core divides the nodes across agents |
| Fits | Facilities that allow many jobs per user (Perlmutter: 5,000 submitted; Expanse: 32 running per group) | Facilities with per-user run limits: **Aurora, and the pilot** |
| An agent's start | When its own job starts: each waits in the queue alone | When the one job starts: all at once |
| Release | `end()`: the job ends and the node goes back to the scheduler; billing stops | The node goes back to the **swarm's** pool: reassignable, still billed, shown per node. A node cannot leave a PBS job |
| Size | Grows by submitting another job, inside the envelope | Fixed at `qsub`; more agents need a second job |
| Stop | `qdel` per job | `qdel` of one id |

**The user's ruling (D10):** separate jobs is the conceptual primary, because agents are distinct entities. The shared job is Aurora's mode, because Aurora's small-job queues allow one or two running jobs per user (§12), and it is the pilot's mode. Both are supported, behind one assignment table: a node row carries its job id either way.

## 5. The swarm core (the minimal "A")

**What it holds** (D9):
- **One envelope and one approval** per swarm (§7).
- **One owner and submitter** of the swarm's jobs: a lease row (host, pid, start time, heartbeat), as a campaign's ([[pool]]). Only the owner submits, cancels and collects. A takeover needs a stale heartbeat and a dead pid.
- **The assignment table:** agent ↔ node ↔ counterpart, with each node's state.
- **Leases:** one per agent's node, and the coordinator's (§8).
- **A collector:** the steward design's (push events, 30 s push heartbeats, bounded concurrent calls, dedup by agent and sequence, the orphan sweep: [[Job stewards]] "What this decides").
- **Accounting:** billed, busy, held and free node-hours per node and per agent (§8).

**Not in it:** phase 4's HTTP front end, the `restricted` profile and the Python API.

**In-process.** The research says one hpc-bridge process most likely serves the coordinator and every worker of an Antigravity process (U1). So the core lives in the server process, as phase 3a's campaigns do, and **every piece of per-agent state is keyed on an explicit agent id.** Today it is not:
- `run_shell` and the batch tools default to `session_id="default"` ([[server]]), so N workers would share one shell;
- `spend_confirmed` lives on the shape's runtime in the process (`ShapeRuntime.spend_confirmed`, [[context]]), so one agent's yes would cover all of them.

**Many processes, one swarm.** Under the SDK, `agy acp --process-per-session` or one `agy` per agent, each agent has its own hpc-bridge. The shared state is in the ledger, which is already safe across processes (`BEGIN IMMEDIATE`, a busy timeout: [[ledger]]). Any process may write an assignment or a lease renewal; only the owner submits, cancels and collects. One consumer per collector mailbox, for the reason S1 gave for task groups: two consumers swallow each other's messages. (Since 2026-12-18 the swarm's mailbox has two readers in its owner — the tick's, for `started`, and the telemetry pass's, for samples — and either keeps every kind it takes into the one ledger, so nothing is swallowed: §13, "Node telemetry for a swarm".)

**A daemon** (D1's, phase 4) becomes the core's home only if the spike shows a process per worker at scale (hundreds of hpc-bridge processes, each with its own SSH, Globus and AMQP clients), or for Remote Agents. This narrows D1 for swarms; it does not reverse it.

**Agent identity, in order of trust** _(as built: one resolver for every harness, [[agents]]; branch `feat/agent-identity`, 2026-12-20. The design's draft order — `_meta`, a hook's `agent_id` argument as a cross-check, the root, a name the model supplies — is superseded)_:
1. **A harness's own `_meta`**, set by the harness, which the model cannot write. Antigravity's `conversation_id` (per agent) and `root_conversation_id` (the conversation; the probe, 2026-12-02, CLI 1.5.22). Codex's `threadId` (per agent) and `sessionId` (shared by the root thread and all its descendants), read **only** beside its `x-codex-turn-metadata`: the keys carry no vendor prefix, so alone they are anyone's. Codex's root thread — its `threadId` is the `sessionId` (codex-rs core `session.rs`: "session_id is equal to the root thread's ID"; a child's must differ) — is the main agent, so a one-agent Codex session keeps `sessions/default` (review round 1). It keys every agent's state. The Antigravity App is still to be checked.
2. **The stamp**, where `_meta` names no agent (a `_meta` root still wins over the stamped one): two reserved keys a harness hook writes into the call's arguments, `_hpcb_agent` (the calling agent's own id; `""` for the harness's main agent, which has none) and `_hpcb_root` (the conversation). The server takes them off in its outermost tool-call wrapper, before validation, the journal, a headline or a tool sees them; no tool's schema has them. The plugin's hook (`hooks/agent_stamp.py`, run by `hooks/agent-stamp.sh`) writes both on every call of the plugin's own tools (`mcp__plugin_hpc-bridge_endpoint__…` only: never a server merely called `endpoint`; the repo's `.mcp.json` run as a project server is not stamped): while it runs, it overwrites both keys whatever the model typed. It fails open: when it fails, times out or is absent (a host without the plugin's hooks), the call goes on as the model wrote it, and a stamp the model typed is trusted — `_hpcb_agent:""` with `_hpcb_root:"S"` resolves to `main:S` (an id starting `main:` or `root:` is refused, so a typed id never takes a main name or a conversation's consent key). The roles are guard rails, not security (D13). A stamped agent named `main:…` is refused: the server derives main names. This is how Claude Code's subagents, which share one server and send no per-agent `_meta` (`_meta` = `progressToken` + `claudecode/toolUseId` only; probe 2026-12-20, 2.1.352), are told apart: the hook's stdin has `agent_id` in a subagent (stable across its calls, absent on the main thread) and `session_id` (the same for all).
3. **Else the implicit agent**, as before: one agent, everything unchanged. Nothing is remembered between calls (review round 2 removed round 1's learnt conversation): each call names its agent, or none.

**The main agent stays the implicit agent, with a name.** Claude Code's main thread has no `agent_id`, so its stamp is `_hpcb_agent=""` plus the root. It keeps the implicit agent's shell and busy guard, so a one-agent session behaves exactly as before, and a call its hook missed runs in the same shell. It also gets a **name**, `main:<root>` (`Agent.name`), and a swarm's roles (its coordinator, a handle's holder) are keyed on the name, an agent's shell on its id, a spend yes on its conversation (below). So the main thread may coordinate a swarm whose workers are its subagents (the agents of its root), as Antigravity's root conversation does.

**One identity for the main thread in every mode (review rounds 1 and 2).** Round 1 found that in auto mode, where the hook then stamped only the main thread's swarm calls, the main thread had two identities: its other calls arrived as a nameless implicit agent — refused as a worker in the opening process, let through after a restart while its swarm was open, missed by a teardown with nothing bound, `not_your_node` on its own node. Round 1's cure (the server learnt its conversation from the first stamped call and took unstamped calls as its main thread) had two holes of its own (round 2): an implicit caller of another session could own, and end, every main thread's swarm through a stop, and after a /resume a stale learnt root made the real coordinator someone else, free to spend while its swarm was open. **The user's ruling (2026-12-20, round 2): in Claude Code the hook stamps every hpc-bridge call, the main thread's included, in every permission mode** (in auto mode with "allow", below). So the main thread is `main:<root>` on all its calls in both modes, and nothing is learnt. A call whose stamp was missed (the hook failed or timed out), carrying no keys of the model's own, is the implicit agent and fails closed: an unstamped `open_swarm` is `one_agent`, `assign_node` and `cancel("swm-…")` are refused as another agent's, `run_shell(node=…)` is `not_your_node`, and it is never counted as a swarm's coordinator or member (roles and `swarm_sched.callers` go by name). A stop or teardown on the swarm's own endpoint still lists the swarm, as before (`for_stop` is scoped by endpoint), and `swarms="cancel"` there ends it. One narrow safety net, refusal only: while any swarm a `main:` name coordinates is open in the ledger, such a call is refused billed starts — blocks, jobs, batches, campaigns, a hand `sbatch`/`qsub` through the shell gate — with `swarm_open` (`swarm._role` "swarm_main"), told only that the swarm's coordinator starts its spend and that the user can end it with `hpc-bridge close`; it adds nothing to a stop's or a teardown's list. That lookup is by user, not by session: a hook failure in another session meets it too.

**The spend yes is the conversation's; the work is the agent's (the user's ruling, 2026-12-20; it replaces phase 2's "one agent's yes never covers another").** Each agent keeps its own shell and busy guard: subagents run side by side, and a hang stays in its own agent. The spend yes — on a block (`ShapeRuntime.confirmed_by`) and on a budget envelope (`envelope.agents`) — is held under the agent's conversation (`Agent.consent`: `root:<root>`; with no root, the agent's own id; `""` for the implicit agent), so a yes any agent of a root relays covers every agent of it: Claude Code's root is its `session_id`, Antigravity's its `root_conversation_id`, Codex's its `sessionId`. A subagent using a block the main thread confirmed runs without a question. An agent of another root, and the implicit agent, still need their own yes. One rule for every harness. Why: consent belongs to the user's conversation — the user said yes once, in it — while the work is isolated per agent; it is the shape of Claude Code's own permissions, which are the session's, not each subagent's. Unchanged: a swarm's spend comes only from the user's signed `hpc-bridge confirm`; a worker's spend call is refused (`swarm_worker`); while a swarm is open only its coordinator starts spend; a one-agent session (no stamp: the implicit agent) behaves exactly as before.

_(Two earlier cuts are withdrawn: "the implicit agent's yes covers every agent of the server" (round 1) and the learnt conversation with its re-keyed yeses (round 2); with every call stamped neither is needed.)_ A yes given in one conversation never covers another's agent, nor the implicit agent; the notice says the yes "was given before this conversation began, or outside it" (a /clear'd or /resume'd session is a new root, asked again).

**The permission decision (Claude Code; the live probe of 2026-12-20, 2.1.352, through the real plugin).** In manual (default) mode the rewrite applies with no `permissionDecision`, and the user's own rules and prompts decide the call as before (not allow-listed: refused in `-p`, prompted interactively). In auto mode a call whose input a hook changed is refused unreviewed ("a hook changed this call's input after auto mode reviewed it"), and the model's retry of that exact input runs with the hook's rewrite dropped, so the model can then type the keys itself. There the hook answers `"allow"` (deny and ask rules still apply). Round 1 sent it only where it mattered — every subagent call and the main thread's swarm calls — and left the main thread's other calls unstamped; round 2 (above) stamps and allows every hpc-bridge call. **The user's ruling (2026-12-20, kept in round 2):** in auto mode, when the plugin's hook runs, Claude Code's own review is skipped for ALL hpc-bridge calls; hpc-bridge's own spend consent (a billed block, a job or envelope, a campaign only on the user's yes) and a swarm's confirmation in the user's own terminal (`hpc-bridge confirm`, a fresh Globus sign-in) still apply.

Other harnesses: the hook has an adapter each (Antigravity's `overwrite` merge, its lazy `call_mcp_tool` path's `Arguments` included; Codex as Claude Code, for its `hpc-bridge` server name; Hermes's `modify`), not wired, since Antigravity and Codex name their agents in `_meta` and Hermes' plugin is untried. Gemini CLI's hook can rewrite but gets no agent id; Pi and Codex start a server process per subagent. No MCP standard names an agent.

A **handle** (§6) binds a worker to its node: it is bound to the first agent (by name) that uses it, and refused from any other.

**Ledger entities (a sketch).** Beside the `envelope` and `job` tables ([[jobs]]), with job rows of source `swarm`:
- `swarm`: its envelope, mode, the root id, the coordinator's agent id, the owner lease, state, deadline, the out-of-band confirmation.
- `swarm_agent`: agent id, role, class, its per-agent max and what it drew, `last_call`, state.
- `swarm_node`: job id, index and host, counterpart id, the agent and handle, state (`starting`, `free`, `assigned`, `draining`, `lost`, `ended`), `lease_until`, and its busy, held and free seconds.
- `swarm_request`: idempotency keys and the first answer each got (§8).

## 6. Roles: the coordinator and the workers

**Workers that use hpc-bridge are forked from the coordinator** (the probe, 2026-12-02): a worker added clean gets no MCP tools in Antigravity 1.5.22. The skill tells the coordinator so.

| | **Coordinator** | **Worker** |
|---|---|---|
| Who | The agent the user talks to; it opens the swarm. Under `/swarm`, the root conversation | Every other agent of the swarm |
| May | Open the swarm (which asks for the one approval); assign and reassign nodes; release any node; close (drain or abort); read every node's status | Use its node through its handle: run, poll, signal, release |
| May not | Spend beyond the envelope without a new out-of-band confirmation | Spend; touch another node; submit or cancel jobs |
| Where | Always on the user's side (D13) | The harness, on the user's machine |

**Handles.** `assign_node` mints a handle scoped to one node and one assignment. The coordinator passes it to the worker, in Antigravity through its prompt or the board. A released or reassigned node retires its handle, and a call with a retired handle is refused by name, saying the node was released and to ask the coordinator.

**Guard rails, not security** (D13). Every agent holds the user's one Globus identity in effect, as the batch design says for a shared pool (§6 there):
- a handle passed on the board is readable by every worker;
- a worker's command runs as the user on the facility, so it can read the exchange token in the home directory, and with it call any counterpart, `end()` included (A7: whoever holds the file holds the user's power over these jobs);
- where identity rests on a name the model supplies, a worker can pass for the coordinator.

The roles keep honest agents in their lanes and make mistakes loud. They do not stop a hostile one. The envelope still bounds what hpc-bridge starts, whoever calls (§7).

## 7. Spend: one approval, a max per agent

**The swarm envelope** is Jobs mode's envelope ([[jobs]]; batch §3) with a swarm's dimensions:
- `cap` in the facility's unit (node-hours on ALCF);
- `deadline`, required, at most 168 h (Aurora `capacity`'s walltime) — _as built, at most 47 h for now (§13, stage B round 1)_ — with `at_deadline` set to `drain` or `abort`;
- `max_agents`, and `max_jobs` (separate mode; the facility's run limits from `qstat -Qf` are reported beside it);
- **`per_agent_max`:** the nodes one agent may hold at once, and the node-hours it may draw while assigned;
- allowed queues and accounts; `max_nodes_per_job`.

**Reserve before you admit**, as everywhere. A shared job is reserved at its whole worst case at `qsub` (N nodes × walltime × rate): every node bills until the job ends. In separate mode each agent's job is reserved when it is assigned. An assignment past the per-agent max, the agent count or the cap is refused by name in one `BEGIN IMMEDIATE` transaction. The meter never understates (batch §3).

**The per-agent max over time (a proposal).** An agent's drawn node-hours grow while it is assigned. Near its max, `status` warns it and the coordinator; at its max the node is released (shared: back to the pool; separate: its job ends). Raising it is a re-ask.

**The approval is out of band** (D16). A tool call does not prove a human said yes: Turbo, always-proceed, Remote Agents and the SDK's default all pass MCP calls with no prompt, and plugin hooks fail open. So:
1. `open_swarm` answers `needs_confirmation` with the terms (the worst case, the mode, the per-agent max, the deadline, what binds and what does not) and one step for the user: a short command for their own terminal (`hpc-bridge confirm swm-…`) or a link. Nothing is submitted.
2. The user confirms there. The confirmation is written to the ledger, bound to the digest of the terms shown.
3. The coordinator's next call (`open_swarm(swarm_id=…)` or `status`) finds it, and the core submits.

A relayed `confirm_spend=True` from the coordinator opens nothing. **Spend cannot start without the user.** This is the credential handoff's pattern ([[MFA and interactive SSH auth]]): the human acts in their own terminal, never through the agent.

**A trap in "out of band" (a proposal).** Antigravity's agents have their own terminal tool on the user's machine, and under Turbo it runs with no prompt. An agent could run `hpc-bridge confirm` itself. So the confirmation must need something an agent cannot supply: a fresh Globus sign-in in the browser (`prompt=login`, the user's password and MFA), started by the command, as the in-terminal login is ([[In-terminal Globus login]]). Settled by D18.

_Amended after the live checks of 2026-12-02:_ Globus Auth's id_tokens carry **no `auth_time`**. They carry **`last_authentication`**, Globus's time of the user's last actual sign-in. Freshness is three verified claims, each checked by hpc-bridge in `confirm` and on every server-side trust decision:
- the nonce, which is bound to the swarm's random id and its terms' digest;
- the token's `iat`, between the request and now (each widened by 5 minutes of clock skew);
- `last_authentication`, in the same window. It shows the user entered their credentials again for this request; a token without it confirms nothing.

Globus enforcing `prompt=login` was also observed live (the credentials were asked again). The `last_authentication` check makes that verified by hpc-bridge, not only promised by Globus.

**While a swarm is open (a proposal),** every other spend path in that process (`ensure_endpoint_up` with a compute shape, `submit_job`, `run_batch` starting a block, `open_campaign`, `export_handoff`) needs the out-of-band step too, since the relayed yes proves nothing there either. Workers are refused those tools by role, where their identity is known.

**Re-asks** happen only beyond the envelope (a bigger cap, more agents, a second shared job past `max_jobs`, a later deadline), by the same out-of-band step. Inside it, the coordinator's assignments are admitted on the first call.

**The honest limit**, unchanged from the batch design: the envelope binds what hpc-bridge starts. A worker's command can call `qsub` from its node. The core applies Jobs mode's lexer (D2's gate) to node commands, and the meter's sweep counts what passes it. The site backstop is "none" unless the user names one (an `sbank` suballocation on ALCF).

## 8. Persistent sessions: leases, the dead-man switch, the account

**A persistent session is never idle-released** (D12). It lasts until the job ends or the swarm is cleaned up. A Waiting worker's node bills. So the account must be good, and reaping must not depend on anyone calling.

**The lease per agent's node**, owned by hpc-bridge, in the ledger:
- `last_call`: the agent's last tool call;
- `host_beat`: the serving hpc-bridge process's heartbeat. It proves the host lives, never the agent (Antigravity does not expose that);
- `expires_at`: the hard expiry, the earliest of the envelope's deadline, the job's walltime and the per-agent max.

**Renewals.** The owner sends each counterpart a renewal over the exchange, every 60 s (a proposal), for as long as the host beats and the lease has not expired. The counterpart times the lease on its own clock from the renewal's arrival, so skew between the laptop and the node does not matter.

**The dead-man switch, inside the job.** A counterpart that has heard no renewal for T (proposal: 10 minutes) acts on its own:
- for its node: a checkpoint signal to its session's commands, a grace (proposal: 2 minutes), then it kills them and marks the node free;
- in separate mode, and for the lead counterpart of a shared job when the whole swarm's renewals have stopped: `qdel` of its own job, by id.

Anything that stops renewals lets it fire: the hpc-bridge process gone, the exchange down, the token expired. **The switch is a local timer, not an exchange call.** A7's steward died on a revoked token while its job ran on; a counterpart must never die quietly on an exchange error, and its job script ends the job if the lead counterpart exits. Walltime is the last backstop.

**The coordinator-gone rule** (D14). When the coordinator's lease has lapsed **and** no worker has been active for a grace (about 15 minutes), the core (or, with the core gone, the dead-man switch) drains and ends the job. While workers are active, the job runs to the envelope's deadline.
- *Lapsed* (a proposal): no coordinator call for 15 minutes, or its host's heartbeat stale.
- *Active* (D20, the user's, 2026-12-02): a tool call within the grace, **or a command of the agent's session still running on its node**. A worker Waiting on a long simulation is active.
- In separate mode (a proposal): the same rule per job.

**Reconcile on startup.** Any hpc-bridge process that binds the facility reads the ledger, `qstat`s the swarm's jobs and asks each counterpart `status()` (bounded, concurrent). An expired lease's job is cancelled with `qdel <id>`: ledger-scoped, never `qdel -u`, never `qselect -u $USER | qdel`. A live one is adopted, under the owner lease.

**Idempotency keys.** Every call that spends, assigns or starts a command carries a key (swarm, agent, request). A repeat (the split-brain bug, a resumed conversation) gets the first answer, never a second job or a second run.

**Ghost agents never reattach to another agent's node.** An agent that comes back after its node was released or reaped (the App resumes conversations) holds a retired handle. It is refused, and it may ask the coordinator for a fresh node from the envelope, or be refused if the swarm is closed.

**Freed nodes, in a shared job.** A node cannot leave a PBS job. A released node returns to the swarm's pool, reassignable and still billed, shown as `free` with its free node-hours.

**The account.** Every billed node-hour of a job is one of:
- **busy:** a command of its session running;
- **held:** assigned, nothing running (the agent thinking, or Waiting);
- **free:** unassigned (shared mode only).

`status("swm-…")` reports these per node and per agent, beside the envelope's spent and committed, and the closing answer repeats them. An optional idle cap per agent in the envelope is open (O5).

## 9. Ending a swarm

**In order of preference** (D15):
1. **Drain:** admit nothing more; send each counterpart `checkpoint()`, wait the grace, then end. `down` once every job of the swarm is gone from `qstat` and nothing is in flight.
2. **Abort:** `qdel <id>` for each of the swarm's jobs, over the login shape, from the ledger. Never `-u`.
3. **A counterpart's `end()`:** the job ends itself (A2: gone in 0.23–0.34 s on fake Slurm; A9: 15–21 s on Polaris). The free path when the login shape is busy or gone. In a shared job `end()` ends every agent's node, so only the core's close path and the dead-man switch call it; a worker's release is node-level (`reset`, §10).
4. **Backstops:** the coordinator-gone rule, the envelope's deadline, the job's walltime.

**What `down` needs:** none of the swarm's jobs listed by `qstat`, the collector's `ending` or `exit` for each (or the scheduler's word), and no request in flight. Silence alone is never `down` (A2: a dead node's job stayed `RUNNING` for 7 minutes).

**`stop_endpoint` and `teardown_endpoint`** ask first, as they do for `jobs`, `handoffs` and `campaigns`: a new `swarms=None|"cancel"|"keep"`. With a swarm that can still bill, a stop names it and changes nothing. `cancel` drains, then aborts what is left within the stop's budget; `keep` leaves it running to its envelope (`draining`, never `down`, naming it). `teardown_endpoint` with `keep` also says that the swarm's lifecycle channel goes with the endpoint, so only the counterparts' `end()` and the backstops remain.

**No relaunch.** Nothing of parsl is in the swarm's job, so a `qdel` with work queued starts nothing (contrast S6, A4, A9).

## 10. The counterpart: the steward, generalised

**What carries over from the steward** ([[Job stewards]]):
- started by the job script, in the background, before anything else; its own small venv in the facility home (A0); `PR_SET_PDEATHSIG`; `steward.up`, and the job never waits for one that did not register (A2);
- JSON-only `RuntimeConfig` (A1);
- events pushed to one collector mailbox: `started`, a heartbeat every 30 s, `exit`, `ending` with its reason; deduplicated by agent and sequence;
- the credential as a 0600 file in a 0700 directory, never an environment variable, an argument or part of a config (A7), for the exchange's scope only;
- egress through the facility's proxy, on the counterpart only, never the payload (A8);
- 77–80 MB per process: noise on a whole node (A5).

**What is new:**
- **It runs the agent's commands.** The steward never ran work; the counterpart is the node's shell. It keeps each session's state: its working directory, its environment, its running commands with their output on the node's filesystem, and which agent holds it. A long process (a simulation) runs under its supervision while the agent waits. It never runs `qsub` for the agent unless D2's gate lets it, never launches a harness, never holds Compute or Transfer tokens, never runs a model.
- **The lease and the dead-man switch** (§8).
- **Two levels of ending:** `reset(session)` clears one node's session for the next agent; `end()` ends the job.

**Actions (a sketch):** `status()`, `run(session, command, timeout)` → a ticket, `poll(ticket, wait_s)` → state, exit code and the output's tail (cut to its end, as `run_shell`'s is), `signal(ticket or session, sig)` (a checkpoint), `reset(session)`, `renew(lease_until)` (from the core only), `end()`. Every call the core makes is bounded, because `Handle.action` has none of its own (A2).

**Events added:** `command_exit`, `node_free`, `lease_stale`.

**Started one per node.** In separate mode, the steward's one line. In a shared job, the job script starts one per host of `$PBS_NODEFILE`. How is open (O3): `mpiexec --ppn 1` nests the agent's own `mpiexec` under ours, and a nested `mpiexec` crashed on Aurora under parsl (batch §7); `pbsdsh`, or `ssh` to each host, may not.

**The token's life.** A 48 h access token does not cover a 168 h job (A7). The owner rewrites the file within every 48 h over the login shape (free on SSH, which Aurora is); the counterpart picks it up at its next 403. With the core gone, no rotation comes, the exchange refuses, renewals stop, and the dead-man switch fires: a backstop, by design. _As built (stage B round 1): no rotation — a swarm lasts at most 47 h, and the file written at its submit holds a token minted then (48 h). A rotation for 168 h swarms is future work._

**Upstream asks** carry over from the steward note (Academy's heartbeat task surviving transient errors, a default timeout on `Handle.action`, and the rest).

## 11. The tool surface (a proposal)

A sketch only, for the phase-3 checkpoint to fix. Names are consumer-neutral: no harness or consumer appears in a tool's name or schema. **Arguments are flat**, because Antigravity's lazy `call_mcp_tool` corrupts nested objects (§2). Ids carry a type prefix as the batch tools' do: `swm-` for a swarm, `hnd-` for a handle.

| Tool | Who | Key arguments | Returns |
|---|---|---|---|
| **`open_swarm`** | coordinator | `mode` (`shared`, `separate`); `nodes` or `max_agents`; `queue`, `account`, `walltime`; `cap`, `deadline`, `at_deadline`; `per_agent_nodes`, `per_agent_hours`; `swarm_id` (to collect a confirmation or resume) | `needs_confirmation` with the terms and the out-of-band step; once confirmed, `{swarm_id, jobs, nodes, envelope}` |
| **`assign_node`** | coordinator | `swarm_id`, `agent` (a name; the hook's `agent_id` binds it), `node` (a free index, optional), `agent_class` | `{handle, node, host, state}`; in separate mode, its job's state |
| **`release_node`** | coordinator, or the worker holding it | `handle`, `mode` (`drain`, `now`) | `{node, state: free\|ended, node_hours}` |
| **`node_shell`** | the worker holding the handle | `handle`, `command` or `ticket`, `wait_s` (below the harness's 180 s), `signal` | `{state, rc, tail, ticket}` |
| `status` (exists) | anyone | `swm-…` (a worker sees only its own node) | per node: state, agent, busy, held and free node-hours; the envelope |
| `cancel` (exists) | coordinator | `swm-…`, `drain` or `abort` | `{status: down\|draining, jobs_left, …}` |
| `stop_endpoint`, `teardown_endpoint` (exist) | — | `swarms=None\|"cancel"\|"keep"` | ask first (§9) |

Every tool gains an optional `agent_id`, which the harness's hook fills where it can. Four new tools take the count from 18 to 22; weaker models struggle past 12. The alternative, `run_shell(node=<handle>)` in place of `node_shell`, saves one tool but mixes two transports under one name: the checkpoint decides. The out-of-band step is a console command (`hpc-bridge confirm`), not a tool.

## 12. Aurora, the first target

**Queues that take small jobs** (`qstat -Qf`, read live 2026-12-02):

| Queue | Nodes | Walltime | Per user |
|---|---|---|---|
| `debug` | 1–2 | ≤ 1 h | 1 running |
| `debug-scaling` | 1–256 | ≤ 1 h | 1 running |
| `capacity` | 1–16 | ≤ 168 h | 2 running, 5 queued |

`tiny` and `backfill-tiny` are disabled, and `prod` takes only jobs of 256 nodes or more. **So separate jobs top out at about 3 concurrent agents per user on Aurora.** A swarm there is one shared `capacity` job of up to 16 nodes (two such jobs: up to 32 agents, up to 168 h), or `debug-scaling` for an hour.

This live reading differs from the batch design in two places: §8's handoff notes say `debug-scaling` needs at least 2 nodes (the live minimum is 1), and §9's matrix says one job at a time (`capacity` runs 2). The pilot reads `qstat -Qf` again.

**What else Aurora sets:**
- **No facility endpoint.** The login shape is hpc-bridge's own endpoint on a login node, which ALCF allows "with caution" for Aurora. Its bring-up is proven over SSH, the bastion and MFA ([[Aurora (PBS + bastion) bring-up]]). July's leftovers sit in `~/.globus_compute` (`hpc-bridge-aurora` and several `uep.*` directories, no process running).
- **ALCF's guidance for AI coding agents** prefers agents running locally that use IRI or SSH, and keeps login nodes for light, brief, low-concurrency work. The swarm fits: the agents stay on the laptop, and the login node runs only the endpoint and the lifecycle's commands.
- **`-l filesystems=home:flare` is mandatory.** Project scratch is on Flare (`/lus/flare/projects/<project>/…`), which is where sessions' outputs belong, never `$HOME` (batch §4).
- **GPUs are pinned by `ZE_AFFINITY_MASK`** (Intel GPUs), per GPU or per tile, if an agent's slot is smaller than a node (O2).
- **Compute-node egress** to the exchange: through ALCF's proxy on Polaris (A8); to check on Aurora.
- **The award:** the pilot runs on the project's Aurora award, which ends 2027-01-17. The project to charge is confirmed at the pilot's gate.

## 13. Phasing

**Phase 1: the Antigravity probe spike** (built; CLI runs 1 and 1b done 2026-12-02, results in §2; the App runs wait). Free: Antigravity quota only, no HPC. A fake MCP server (`probe`) that logs its process, every call's `_meta` and its exit, wrapped as a plugin with a PreToolUse hook that stamps `agent_tag`. Runs: `/swarm` in the CLI and the App; kill, Waiting, quit and restart; an ask rule under Default, Turbo and the skip flag; a Dynamic Workflow with a custom agent; a 200 s call; optionally the SDK and ACP routes. It settles U1–U8:
- **U1:** do workers share one hpc-bridge process, in the CLI and the App?
- **U2:** is `root_conversation_id` the same for every worker; does the App send it; does `call_mcp_tool` pass `_meta` through?
- **U3:** does PreToolUse fire inside workers with each one's own `conversationId`, and can `overwrite` stamp it into `call_mcp_tool`'s arguments?
- **U4:** what reaches the server on a kill, a removal, `agy`'s exit, the App's quit?
- **U5:** does a grant for the conversation cover workers; does an ask rule survive the skip flag?
- **U6:** can swarm workers be bound to custom agent types?
- **U7:** how is a `background: "always"` result delivered; does approval time count against the 180 s?
- **U8:** can the Conversation Management API see killed workers?

The report's decision rules apply: one PID and a per-worker hook id keep D9 as written; no hooks in workers make the per-agent max best effort and point users to Dynamic Workflows or the SDK for strict per-agent resources; a process per worker at scale revisits the daemon.

**Phase 2: agent-keyed state, the swarm envelope, out-of-band confirmation, the per-agent max.** No HPC yet.
- Every per-agent piece of state keyed on `agent_id`: the session (`session_id` defaults to it, not `"default"`), the spend floor, the busy guard.
- The `swarm` and `swarm_agent` tables, `open_swarm`'s terms and the out-of-band confirmation (`hpc-bridge confirm`, with the sign-in O4 settles), the per-agent max in the reservation, idempotency keys.
- Failing first: a relayed `confirm_spend=True` opens nothing; two agents' sessions never share a shell; one agent's yes never covers another; a worker's spend call is refused; a repeated key gets the first answer.

**Phase 2, as built (2026-12-02, branch `feat/swarm-phase2`; modules [[agents]], [[swarm]], [[confirm]]).**

What it is: hpc-bridge still connects one agent to compute. When a harness runs several agents through one server, each is told apart by its request's own `_meta`, with no new argument on any tool. Each agent gets its own shell, its own spend yes on a block, and its own yes on a budget envelope _(since 2026-12-20 the yes is its conversation's, shared by the agents of one root: §5)_. A swarm's budget is asked for with one new tool, `open_swarm`. It states the terms as the scheduler line a user would write, with their worst case. It opens only after the USER runs `hpc-bridge confirm swm-…` in their own terminal, a fresh Globus sign-in. While it is open, only the agent that asked may start spend. It ends at its deadline, by its coordinator's `cancel("swm-…")`, or by the user's `hpc-bridge close swm-…`. Nothing is submitted yet. Tests: `tests/test_swarm_phase2.py` (stage A `c0a5ea0`: strict xfails; green by mark removal), `tests/test_swarm_phase2_r1.py` (fix round 1), the scripted cell `swarm_open_out_of_band` and its hermetic tests (`agentic/harness/test_swarm_scenarios.py`, the real tools in-process included).

- **Cut at the checkpoint (the user's simplicity direction), against the sketch above and §11:**
  - `agent_id` on every tool: identity is `_meta` only. **A harness without per-agent `_meta`, such as Claude Code's subagents sharing one server, is ONE implicit agent in phase 2.** An explicit `agent_id` may return if a harness needs it. _(Since 2026-12-20 such a harness is told apart by its hook's stamp, two reserved keys the server takes off: §5, "Agent identity".)_
  - `idempotency_key` and a `swarm_request` table: the same request again (same agent, same terms digest) is the same swarm in its current state. Replay keys belong to phase 3's commands, if anywhere.
  - `mode`, `max_jobs`, `max_nodes_per_job`, `at_deadline`, `dead_man_minutes`, `per_agent_hours` and the plural queues and accounts: derived, or fixed defaults shown in the terms.
  - `open_swarm` keeps `agents` and `walltime` (required), and `nodes_per_agent`, `job_per_agent` (both modes, D10; default False, the shared N-node job), `queue`, `account`, `cap`, `deadline_hours` and `swarm_id`, all optional.
- **Consent is a Globus-signed token, verified every time** (fix round 1; the revised ruling supersedes the checkpoint's "no id_token at rest").
  - `swarm_confirm` keeps the id_token the user's sign-in returned, for the swarm's life, and deletes it when the swarm closes or expires. An id_token grants no API access; its nonce binds it to the swarm id and the terms' digest.
  - On every trust decision the server verifies Globus's signature and audience (the keys fetched once per process; `exp` not checked). Those decisions are opening a requested swarm, collecting an open one again (after a restart, say), and the same request asked again.
  - It takes `sub`, nonce, `iat` and `last_authentication` from the VERIFIED claims, never the row's columns, and hashes the terms again against the stored digest. `iat` and `last_authentication` must fall between the request and now, each widened by 5 minutes of clock skew (`SKEW_S`). A token without `last_authentication`, or whose `exp` precedes its `iat`, is refused. (Fix rounds 3 and 4: `auth_time` is not read, since Globus does not send it.)
  - A row whose state says open with no verifiable token is NOT open; a state flip or a terms edit opens nothing.
  - **What this is:** guard rails against a relayed or forged consent. It is not a boundary against an agent that holds the user's own shell, which can drive the user's own browser session (D13).
- **Fix round 2:**
  - **The deadline** is the verified token's `iat` (the user's sign-in; fix round 3, as Globus sends no `auth_time`) plus the terms' `deadline_hours` (at most 168 h). No column holds it, so editing the ledger cannot extend a swarm, and re-opening one gives no fresh window.
  - **Globus unreachable vs. a bad confirmation:**
    - When Globus's configuration or keys cannot be fetched (a network blip), nothing changes: the swarm and its roles stay as they were, and the answer (`globus_unreachable`) says so.
    - A failed signature fetches the keys once more (Globus may rotate them).
    - An open swarm whose confirmation no longer verifies (a bad signature, hpc-bridge's login now another identity) is closed, so the same terms can be asked for again.
    - Each such answer names `cancel("swm-…")` and `hpc-bridge close`.
  - **The decoder** is pinned to Globus's production Auth, whatever `GLOBUS_SDK_ENVIRONMENT` or `GLOBUS_SDK_SERVICE_URL_AUTH` say, and checks the issuer.
  - **Lapsed swarms:** `ask_swarm` closes every swarm whose time is up, deleting its token, whichever server opened it.
  - **The coordinator's agent id** is part of the signed terms; the row's column is only for lookups.
  - **The sign-in message** is at most 255 characters in every case.
  - **A null `reason`** is dropped by a pydantic serializer that works on every 2.x, so there is no new dependency floor.
  - **No migration:** ledgers made by the unreleased schemas of `8047524`/`e1e8fdb` (`deadline_at`, `cap`, `swarm_agent`) get none. Those schemas never shipped; a development ledger can be deleted.
- **The sign-in page names the terms:** `session_message` carries the scheduler line, the cap, the deadline and the digest. Neither the SDK nor its installed docs state a limit; it is kept to 255 characters, the job line shortened first.
- **A swarm ends:** at its deadline (closed on the next look; the same terms can be asked for again), by its coordinator's `cancel("swm-…")`, or by the user's `hpc-bridge close swm-…` (when the coordinator is gone). Every refusal names both. Phase 2 submits nothing, so closing ends only the swarm and its roles.
- **One agent's envelope is not another's** (fix round 1): `envelope.agents` records the agents whose yes covers a budget envelope, as `ShapeRuntime.confirmed_by` does for a block. Another agent's `submit_job`, `open_campaign` or `run_batch(campaign_id=…)` riding it answers `needs_confirmation` (`envelope_other_agent`); its own `confirm_spend=True` adds it. _(Since 2026-12-20, the user's ruling: both record conversations, so an agent of the same root rides the yes, and only another root's agent, or the implicit agent, is asked: §5.)_
- **The implicit agent cannot reach a named agent's shell:** a session id of the form `ag-<tag>-…` from a call with no `_meta` (and, since 2026-12-20, no stamp naming an agent) is refused.
- **The live check (2026-12-02, free; nothing was submitted):**
  - The user ran the branch's `hpc-bridge confirm` against a test swarm. The terms were shown, `prompt=login` was enforced (the credentials were asked again), and the `session_message` with the terms appeared on Globus's page. `sub` matched, the nonce was echoed and matched, and `iat`/`exp` were present.
  - Globus's id_tokens carry **no `auth_time`**, so that build failed closed.
  - **Fix round 3 (the user's decision):** freshness is the swarm-bound nonce, plus `iat` in [the request − 300 s, now + 300 s], plus Globus enforcing `prompt=login`, and `auth_time` is no longer read. The deadline counts from `iat`, and the `auth_time` column is gone (an unreleased schema).
  - **The second run (78b557c) passed end to end:**
    - `confirm` wrote the confirmation;
    - the server verified the signature, audience and issuer against Globus Auth;
    - the nonce was echoed and `sub` matched;
    - `iat` was 16 s after the request;
    - `close` left no tokens.
  - The verified claims were `acr`, `amr`, `at_hash`, `aud`, `exp`, `iat`, `identity_provider`, `identity_provider_display_name`, `identity_set`, `iss`, **`last_authentication`**, `name`, `nonce`, `organization`, `preferred_username` and `sub`.
  - **Fix round 4:** `last_authentication`, Globus's time of the user's last actual sign-in, must fall in the same window as `iat`, in `confirm` and on every server-side trust decision; a token without it fails closed, the message naming it. So "the user re-entered their credentials" is verified by hpc-bridge, not only promised by Globus for `prompt=login`. `confirm` shows it as its "fresh sign-in" check (since the styled screen of 2026-12-08, [[confirm]]): ✔ with the time, or a red ✘ naming `last_authentication` and its time (not between the request and now), or MISSING.
- **Removed in fix round 1 (simplicity):** the phase-3 reservation (`swarm_agent`, `reserve_swarm_agent`) had no product caller and ignored the queue's minimum charge; phase 3 writes it against `worst_case`. The terms no longer promise phase 3 (`at_deadline`, `dead_man_minutes`). The cap is stored once, in the terms. A null `reason` is left out of answers.
- **Phase-3 items recorded here:**
  - §7 proposed that, while a swarm is open, every spend path of the COORDINATOR also needs the out-of-band step. Phase 2 keeps the coordinator's in-chat floors (`ensure_endpoint_up`, `submit_job` and the rest ask as before) and refuses only workers.
  - Roles are this process's (`AppCtx.swarms`, until the deadline): a restarted server enforces none until the coordinator collects again.
  - A stop question for a swarm that can bill (`swarms=`, §9): nothing bills in phase 2.

**Phase 3: the counterpart, the swarm's job, assignment, leases and the dead-man switch.**
- The steward becomes the counterpart (§10), shipped as a file with its venv laid down over the login shape.
- Jobs mode writes the swarm's job: separate (one counterpart) and shared (one per node).
- The assignment table and handles, the lease and its renewals, the dead-man switch, the coordinator-gone rule, reconcile on startup, the stop paths and `swarms=`, the account.
- A checkpoint fixes the tool surface (§11) before product code, as phase 3a's stage A did.

**Phase 3, stage A: the proposed surface (the checkpoint, 2026-12-02, branch `feat/swarm-phase3`; no product code; revised after review round 1 and the user's rulings of 2026-12-02).**

What it is: once the user has confirmed a shared swarm out of band, hpc-bridge submits ONE job for it through Jobs mode, and that job starts a small counterpart program on each node. The coordinator gives a node to a worker with `assign_node`, which answers a handle; the worker runs commands there with the tool it already knows, `run_shell(node="hnd-…")`, polls long ones with `poll_task`, and gives the node back with `cancel("hnd-…")`. A node given back stays in the job, free and still billed, and can be given again. hpc-bridge renews each counterpart's lease; if the renewals stop for the swarm's dead-man time, the counterparts end the job themselves. One agent's path is unchanged, and a client that names no agent cannot open a swarm. Tests: `tests/test_swarm_phase3.py` (strict xfails, two guards green), its world `tests/swarm_world.py`, and four scripted cells with hermetic tests (`agentic/harness/test_swarm_phase3_scenarios.py`).

- **Tools: 19 → 20 (the user's ruling).** New: `assign_node(swarm_id, worker)`, coordinator only, ANY free node (a shared job's nodes are interchangeable: no `node` argument). Extended: `run_shell(node=None)` (with `node`, any shape but the default, or `confirm_spend=True`, is refused, invalid); `open_swarm(dead_man_minutes=60)`; `stop_endpoint`/`teardown_endpoint(swarms=None|"cancel"|"keep")`. Reused by id prefix: `cancel("hnd-…")` (release: drain = TERM, the grace, kill; abort = kill now; exactly a handle — a task id `hnd-….n` is refused), `cancel("swm-…")` (abort = `qdel <id>` now; drain = TERM every command, the grace, then the lead exits), `status("swm-…")` (kind `swarm`; a worker sees only its own node; there is no `status("hnd-…")`). The PBS line asks `-l place=scatter:excl`.
- **Refused at ASK time, before any sign-in:** a client that names no agent (`one_agent`: it could never use a node; no per-agent `_meta`, and since 2026-12-20 no stamp either, §5), a cap the `HPC_BRIDGE_ENVELOPE_MAX` ceiling cannot hold, or that variable set but unreadable (`envelope_ceiling`, checked again at collect and at the submit; the unreadable case since 2026-12 — an open swarm's collect refuses it before the submit is claimed, and the swarm stays open), a `dead_man_minutes` outside 15 to 24 × 60, and (since slice 7) an endpoint with no free login shape (`no_login_shape`). A separate-mode swarm was refused here too (`separate_mode`) until slice 7 removed the mode.
- **Other refusals, by name:** `per_agent_max` (with the handle the worker holds; enforced on the agent that binds, at bind time, in one transaction — not on the coordinator's labels), `swarm_full` (no node can be given now; one reason, its notice says which nodes are held, draining or lost and what to do: `no_free_node` merged in, as the two told the caller nothing different to do), `swarm_worker`; `node_released` (a ghost), `not_your_node`, `node_submit` (a scheduler submit on a node: since slice 7 read by its command word, run_shell's lexer), `busy_session` (since slice 7: one command at a time in a node's session), `swarm_closed`; `cold_start` while the job is queued; `submit_failed` (a refused qsub, or one whose job is not found by its full name: the swarm closes); `swarm_open` for the coordinator's other billed paths while its swarm is open (the user's ruling; free login-shape commands still run).
- **The submit, claimed:** `swarm.job_id` is `submitting` while a process holds the submit, claimed in the same BEGIN IMMEDIATE that checks it, with that owner's pid and heartbeat. A qsub with no receipt, or a claim whose holder died (pid gone, heartbeat stale), is settled by looking the job up by its FULL name (`qselect -N hpcb-swm-…`; the default listing truncates names to 15 characters, so two swarms' jobs can read alike there): found, it is recorded; not found, the swarm closes (`submit_failed`), leaving the coordinator free; a lookup that fails (rc ≠ 0) is not "not found": the swarm stays `closing`, which locks no one out.
- **A second swarm:** a coordinator may ask for and open a second swarm while one is open. It is a re-ask beyond the first budget (§7), by the same out-of-band confirmation, so the `swarm_open` refusal of its other billed paths does not apply to `open_swarm`.
- **The ledger:** `swarm` gains `job_id` (`submitting` while claimed, above), `envelope_id`, `mailbox` (the swarm's own mailbox; since slice 7's round 2 a mailbox on the exchange for each counterpart's one "started" message), `heartbeat` (the owner's), `coordinator_call`; its state is `requested | open | closing | closed`. `swarm_node` (swarm, index, job, host, counterpart, state `starting|free|assigned|draining|lost|ended`, current handle, free, starting and lost seconds, last event); `swarm_handle` (handle, swarm, node, worker, the agent bound on first use, assigned/released times and why, last call, busy and held seconds, the request ids of commands in flight). The job and its reservation are Jobs mode's `envelope` and `job` rows (source `swarm`).
- **One function ends a swarm's job** (`swarm_sched.end_job`), and every close path goes through it: `cancel("swm-…")`, the user's `hpc-bridge close` (it runs the `qdel <id>` over the swarm's endpoint's login shape and prints it; when the endpoint is offline the swarm stays `closing`, and it prints the `qdel <id>` for the user to run and the dead-man bound), a confirmation that no longer verifies, the in-process deadline, the ledger's sweep of lapsed swarms, the tick (deadline, coordinator-gone), a stop. The swarm stays `closing` until the scheduler lists its job no more.
- **The owner, and takeover:** only the owner process submits and renews (and, until slice 7, drained the swarm's mailbox). Every process's tick (not only a restart) takes a swarm over when the owner's heartbeat is stale (3 × RENEW_S) and its pid is gone; reconcile on startup asks every counterpart at once (bounded), cancels an expired swarm's job by id and adopts a live one.
- **The counterpart** (`hpc_bridge/counterpart.py`, shipped and laid down in `~/.hpc-bridge/counterpart/` with its own venv; the stdlib at import, academy only in `main()`): actions `status`, `run` (with a request id: the same request is the same ticket, run once), `poll`, `signal`, `reset`, `renew`, `end` (the lead exits), JSON in and out; it pushed events to the swarm's mailbox (`started`, `heartbeat` (30 s), `command_exit`, `lease_stale`, `node_free`, `ending`) until slice 7 removed them all but one: since its round 2 it sends one `started` message, its id, at its start. **The dedup window:** a command's request id is random (never made from its text) and kept in the ledger; it is pending until its outcome has been returned to the agent once — a retry while it is pending (a lost answer, a duplicated turn) is the same request, run once; the same command after its outcome was returned runs again. **Work and its kill:** every command runs with the marker `HPCB_SWARM_WORK` (its counterpart and session) in its environment; `reset` and a release kill the command's process group and the processes carrying its marker (found through `/proc` on Linux: what `nohup` or `setsid` detached), never anything by uid; D20 counts that work as running. Its argv (in job.sh) carries the swarm, job, node, dead-man time and the swarm's deadline and the mailbox; counterpart.json only the exchange and the facility's `node_proxy`. Dead-man: no renewal for T → TERM every command; GRACE_S (120 s) later → kill, and it stops; the lead's stopping ends the job (job.sh runs it in the foreground: **no PBS command on a compute node** — the user's ruling). At the swarm's deadline (PBS has no `--deadline`) a running counterpart does as its dead-man switch does (D15): TERM, the grace, kill, stop; one started past the deadline stops at once, so a job that starts late ends at once. The token is a 0600 file written once by a function task over the login shape (never a shell's text); it lives 48 h and a swarm at most 47, so nothing rotates (round 1 removed the rotation). The proxy is for the counterpart's own traffic: never added to a command's environment (a user's own proxy is left alone: an Aurora worker's pip needs it).
- **The launch (O3), behind one function:** `swarm_sched.launch_line(how)`, one line from `LAUNCHERS`, chosen by the facility's `swarm_launch`, else the scheduler's default: **`ssh` on PBS** (`ssh -n -o BatchMode=yes -o StrictHostKeyChecking=accept-new <host> 'nohup … >/dev/null 2>&1 &'`, from the job's head node), `srun` on Slurm. Settled live on Aurora (job 9153546, 2 `debug` nodes, 2026-12-02): both nodes answered over SSH, and with the counterparts running that way the agent's own `mpiexec -n 2 --ppn 1` ran one rank per node, rc 0. A nested `mpiexec` did not crash but put both inner runs on the FIRST node, so a counterpart is never an `mpiexec` rank. Aurora's `pbsdsh` has no `-u` (only `-c`, `-n`, `-s`, `-v`, `-o`): not used. The world's ssh is faithful where a line can go wrong (a login's environment, the home directory, waiting for the remote stdio to close).
- **The job script:** its directives are exactly the confirmed request's plus the facility's `scheduler_options` (Aurora's `filesystems=`); it writes the job's hosts in order (`awk '!seen[$0]++' "$PBS_NODEFILE"`), starts one counterpart per other host with the launch line, and runs node 0's (the lead) **in the foreground**: when the lead exits, the job ends. (§10 had the steward's line in the background; the lead is a foreground step so that its exit is the job's end.)
- **Egress (A8 on Aurora, live 2026-12-02):** compute nodes have no direct egress; through `http(s)_proxy=http://proxy.alcf.anl.gov:3128` PyPI answers 200 and the hosted exchange's root URL 502 (as on Polaris, where the Academy client still worked through the proxy, A9). The proxy is the facility entry's `node_proxy`, for the counterpart alone.
- **Spend:** the job's whole worst case (nodes × max(walltime, the queue's minimum) × rate) is reserved at qsub in the swarm's own envelope (cap and deadline the confirmed terms'; the ceiling checked); jobs listed before the open are the user's, never counted; per-agent nodes ≤ `nodes_per_agent` on the bound agent, holders ≤ `agents`; one claimed submit, so two processes collecting at once make one qsub and a cancel during it is never `down`; walltime, the deadline (drain, and the counterparts' own), the coordinator-gone rule, the dead-man switch and reconcile end what nobody ends. **The account:** billed node-hours count from the scheduler's start time (`stime`); every one is busy, held, free, starting or lost.
- **Phase 2's rule holds:** in the process that opened a swarm, every agent but its coordinator is a worker. Across processes, membership is read from the ledger: an agent whose `_meta` root is the swarm's, or bound to one of its handles; an agent of another conversation is not a member.
- **The user's rulings (2026-12-02) on the checkpoint's departures:** (1) one new tool, `assign_node(swarm_id, worker)` with no `node`; no `status("hnd-…")`; no `qdel` on a compute node — the job ends when the lead exits; (2) D19 kept: `dead_man_minutes` is an optional argument (default 60, 15 min to 24 h), shown in the terms; (3) separate mode deferred and refused at ask (removed in slice 7: never built); (4) the coordinator's other billed paths refused while its swarm is open. **Conditions set by the review lead:** no idempotency keys, because the ledger keeps each command's request id and the counterpart deduplicates `run` by it; any process may `qdel` the swarm's job by its ledger id, with the `submitting` claim.
- **Stage-B live checks** (Aurora, at the pilot): are ssh-started counterparts killed when the PBS job ends (its cgroup, or MoM's cleanup)? Does the Academy client reach the hosted exchange through ALCF's proxy from an Aurora compute node? Can a second process consume, on the hosted exchange, a mailbox a dead process created (the takeover)? What does `mpiexec` do to the other ranks when one exits (O3's remainder)? Does the agent's own `mpiexec` work when run from a **non-lead** node (its commands get the job's `$PBS_JOBID` and a copy of `$PBS_NODEFILE` from `job.env`)? Does the token minted at the submit (a refresh of hpc-bridge's login for the exchange's scope) live its 48 h? (Since round 3 the token is the one the user's confirmation sign-in gives.)

**Phase 3, as built (2026-12-02, branch `feat/swarm-phase3`; modules [[swarm_nodes]] — since the code review's split, the job in [[swarm_sched]] and the nodes in [[swarm_nodes]] —, [[counterpart]], [[exchange]]; hermetic only).**

What it is: the stage-A surface above, built as specified; its tests (`tests/test_swarm_phase3.py`, the world `tests/swarm_world.py`, the four cells' hermetic tests in `agentic/harness/test_swarm_phase3_scenarios.py`, against the real tools in-process) are green with the marks off. Tools: 20.

- **Changed from the stage-A text while building:**
  - **A drain with nothing running ends the job at once** (`_drain`: there is nothing to checkpoint). Phase 2's `cancel("swm-…")` of a queued job's swarm answers `down` again, as it did.
  - **`renew` also answers what runs on the node**, so the owner's renewal is the activity read D20 needs (one call per node per tick, not two).
  - **The swarm's job is excluded from the stop's `jobs=` question** (`jobs.billing_jobs`): it is named under `swarms=` only.
  - **The world records each login command's decoded text** (the session shell sends a command base64-encoded): the stage-A checks on command text (a qdel's id, a lookup's full name, a secret's absence) were reading only the wrapper. A test-world fix; no assertion changed.
- **Flipped existing tests (intended):** the tool count 19 → 20 (phase 2's, batch 2a's, campaign 3a's and handoff 2b's checks) and `open_swarm`'s arguments (`dead_man_minutes`); the terms' fields (`dead_man_minutes`); phase 2's suite now asks for shared swarms (separate mode is refused at ask), its world gains what a shared open needs (the fake exchange, `uv`, the function task), its "submits nothing" assertions now say one job of source `swarm`; the one-second-deadline test opens for a minute and makes its time up (a job cannot be reserved past its deadline); `hpc-bridge close` reaches the world's login shape; the phase-2 cell's real-tools test expects the swarm's one `sbatch`; the harness's tool list (`cli_runner.HPCB_TOOLS`) gains `assign_node`, and `run_shell`'s effective arguments gain `node: None` (`test_midrun_hooks`).
- **Checked under Linux too** (a local Debian image, no network): the frozen job script under bash and dash (four counterparts, the lead in the foreground, `$PBS_JOBID` reaching the remote ones), the install command under GNU coreutils, and the counterpart under dash — its session shell, its marker, a `setsid`'d process killed through `/proc`, a decoy of the same user untouched.
- **Not exercised hermetically, for the pilot:** the Academy client ([[exchange]] `AcademyExchange`: the client rebuilt on a new token) and the counterpart's `main()`; the token for the exchange's scope (since round 3 the confirmation sign-in's); the stage-B live checks listed above.
- **Stage B, round 1 (the review of 95cfceb; each finding written failing first against it — `tests/test_swarm_phase3_r1.py`):**
  - **The token's file is written by a function sent BY VALUE** (as first built, `runner.by_value`: the function remade from its source in a `__main__` namespace, its imports inside it. Since PR #266, `GlobusRunner.submit_function` sends its SOURCE through the SDK's `register_source_code` instead: dill cannot pickle a function's code on Python 3.14). Globus Compute pickles a module's function by reference, and the login node's endpoint has no `hpc_bridge`: checked with `ComputeSerializer` and an interpreter that cannot import `hpc_bridge`. **Any failure while submitting** closes the swarm (`_submit_failed`): before the submit, undone; after it, the job looked up by its full name and, found, ended by its id. A swarm is never left `submitting`.
  - **A qdel counts as sent only when the listing came back after it** (`qdel_sent_at`; `after_end` answers `None` without that evidence, and the end stays owed). Answers say "`qdel N` sent" or "could not be sent yet", never "ran".
  - **Each counterpart writes its id into the job's directory** (`counterparts/node<i>.json`), so an owner that never got the `started` events (a restart while the job queued; the mailbox lives in the process that made it) finds them over the login shape (`_discover`). Since slice 7 it is the second path: the one `started` message, through a mailbox on the exchange any process reads, is the first.
  - **The loop starts on any swarm call and at bind** (`connect_facility`), reconciles, and looks after every swarm on **any facility**, each through its own endpoint's login shape (`_login_run(…, row)`); a stop names a swarm whatever is bound; roles hold on any facility. Tests drive the loop as production does.
  - **A swarm lasts at most 47 h** (was 168): the exchange token lives 48 h (minted at the submit then; since round 3 the confirmation sign-in's), so nothing rotates (the rotation that did nothing is gone). Shown in the terms. Aurora `capacity`'s 168 h waits for a designed rotation.
  - **The counterpart's calls run off its event loop** (`serve`: a thread per call, the node's state under a lock, a poll's wait outside it): a renewal is answered while a 20 s poll waits.
  - **At its deadline a swarm drains** (D15) on every path — in-process, the ledger's sweep, reconcile, the tick: closing with `stop_mode` drain from the deadline; `end_due` takes it a step a look (TERM once, or the job ends at once when nothing runs; after the grace, the lead exits; no answer, its id is qdel'd). (Round 2 replaced `stop_mode` and `end_due` with one `stop` state, `drain_due` here, taken a step a look by the loop's `run_stops`.)
  - **Shell:** node commands run under bash; the ssh launch's remote part goes through `sh -c '…'` (a csh login shell parsed `2>&1` as an error); commands on every node get the job's scheduler variables from `job.env`. **The Slurm launch line was a syntax error** (`then … &; fi`), found by the Linux check: the launcher now has its own line.
  - **Smaller:** a session id is a plain name (core and counterpart); a command's process group seen gone is never probed or signalled again; a deduplicated retry says it is the earlier run's outcome; `status` counts to the job's end; a swarm is refused at ask (`no_exchange`) when academy-py is missing or no token for the exchange's scope can be had (academy-py is not a dependency: the user's decision — overturned in round 3: academy-py is required, and `no_exchange` comes only at the submit); `settle_claim`'s envelope-rebuilding branch is gone (the claimant writes the envelope and the job's row before its submit).
  - **Tests changed, and why:** the takeover and reconcile tests drive the loop (a swarm call, a bind) instead of a hand tick; the reconcile-expired test waits out the grace and silences the lead (a drain otherwise ends it through the lead); the dead-claimant test that found its job now leaves the envelope the claimant writes before its qsub; the token-rotation test is replaced by the 47 h test; phase 2's deadline bound is 47; phase 2 r2's one-second swarm opens for a minute and makes its time up (it raced the submit). World: each server holds its own exchange client (a mailbox is its maker's); the function objects sent are recorded; the stub ssh can run a csh login shell.
  - **Linux check** (the jail image, no network): PBS's job.sh with a dash login shell behind ssh and a space in the path, Slurm's with srun, the counterpart on Linux (bash, a multi-line env value, `/proc` marker kill, a decoy untouched, groups seen gone, a renewal during a poll), and the by-value writer in an interpreter without `hpc_bridge`: 21 checks, none failed.
- **Stage B, round 2 (the review of 037d4c1; `tests/test_swarm_phase3_r2.py`, each written failing first):**
  - **One stop state** replaces five columns (`end_due`, `stop_mode`, `stop_at`, `term_sent_at`, `qdel_sent_at`): `stop` ∈ none | drain_due | draining | lead_exit | qdel_due | qdel_sent ([[swarm_sched]] `STOPS`), with `stop_at` (when a drain counts from) and `stop_step_at` (when the TERM or the qdel went). `run_stops` takes each closing swarm a step a look. An end now (abort, `hpc-bridge close`, a stop) overtakes a drain.
  - **Owed stops are the loop's alone** (`run_stops` in its tick and reconcile): no spend call, `open_swarm` included, waits on another swarm's unreachable endpoint. Tests that saw a close path end the job in the same call now run the loop's tick after it.
  - **Renewals come first in a tick**; a failed read of the job (or of the job's directory) never skips them, so an offline endpoint costs the reads, not the swarm.
  - **A teardown that cancels a swarm** reads its job until the scheduler lists it no more (`until_gone`, at most `GONE_WAIT_S`) before the endpoint is deleted. **A closing swarm whose job cannot be read** closes, unconfirmed, once its deadline plus its walltime has passed (it cannot be running then), its close reason naming the `qdel <id>` to run if the job is still listed — never named by every stop forever.
  - **The token's life is checked at the submit:** a token that would expire before the swarm's deadline refuses the submit plainly (`submit_failed`, "expires … before the swarm's deadline"). A new token's exchange client closes the old one's listener.
  - **A counterpart id from the job's directory** is taken only when that counterpart answers `status` with that node index and swarm id: a worker's command can write that directory.
  - **The live checks' runbook** is prepared, not run: `.claude/worktrees/_live/aurora-swarm/RUNBOOK.md` (a 2-node `debug` swarm, ≤ 0.67 node-hours on the project's Aurora award). Found while writing it: **nothing sets a real facility's `node_proxy` yet** (A8: Aurora's compute nodes reach the exchange only through ALCF's proxy), so the counterparts there would get no proxy — a blocking prerequisite (P0) to decide before the run.
- **Stage B, round 3 (the user's rulings, 2026-12-02; `tests/test_swarm_phase3_r3.py`, each written failing first):**
  - **academy-py 1.0.0 is a required dependency** (the user chose required over an optional extra): PyPI's current release (2026-09-08; Python ≥ 3.10; `globus_sdk>=4,<5`, `pydantic>=2,<3`, both within ours), the same pin the counterpart's venv installs (`node_install.ACADEMY`; bump both, then `uv lock`). The lock only adds packages (aiohttp, redis, …): parsl, globus-compute and filelock are unchanged. With it installed, mypy checks our Academy calls against academy's own types. The ask is no longer refused for a missing package; a missing token is refused at the submit (`no_exchange`).
  - **The 47 h cap stays for the pilot** (the user's ruling); a token refresh comes later.
  - **`node_proxy`** is a facility field — `connect_facility`'s details and the catalog's `compute` (the one way in, no setting overrides it) — to `MachineProfile`; the counterparts get it, the login node's venv build retries through it, job scripts and commands never see it ([[Facility catalog]]: ALCF Aurora and Polaris, `http://proxy.alcf.anl.gov:3128`).
  - **The exchange's consent rides the user's own `hpc-bridge confirm` sign-in** (D18's): it asks also for the hosted exchange's scope, `https://auth.globus.org/scopes/ca1e2fbf-4e73-40a6-b2ab-c9458e5fcf99/academy_exchange` — read from academy-py itself (`AcademyExchangeScopes`), never typed in. The token it gives is kept with the confirmation (the 0600 ledger) until the swarm is closed, written to the counterparts, and adopted by hpc-bridge's own exchange client (a later process adopts the newest live one from the ledger). Whether the hosted exchange accepts a token issued to hpc-bridge's client is a live check (its server code checks the audience only); the fallback was hpc-bridge's own login consented by hand (removed in slice 7: the sign-in's token is the only one).
  - **Live, Aurora attempt 1 (2026-12-02):** the venv build (direct and through the proxy), the by-value token write (0600, 92 bytes) and the hosted exchange accepting hpc-bridge's client's token (check g) all worked. The submit did not: see round 4.
  - **The counterpart's venv is built on the LOGIN node** (`install_cmd`, over the free login shape, before any qsub): `uv venv --python ">=3.10"` and `uv pip install academy-py==1.0.0`, PyPI direct, then once more through `node_proxy`; marked `.ready` only when whole. The compute nodes run it from the shared home. The runbook checks it in a free step first.
- **Stage B, round 4 (the live bug of Aurora attempt 1; `tests/test_swarm_phase3_r4.py`, each written failing first against 9f6e49c):**
  - **What happened:** `open_swarm` starts the owner's loop; its first `reconcile` settled THIS process's own claim while the submit was still on its way (Globus Compute's rate-limit delays made it seconds): the lookup by full name ran before the qsub, found nothing, and closed the swarm ("its job never reached the scheduler"). The submit went on regardless, qsub'd the job, found the swarm closed, sent no qdel and answered "the job is cancelled"; the job sat queued until the coordinator qdel'd it by id (nothing was charged). The envelope it had made after the close stayed open.
  - **Rule 1 — the qsub's outcome is its Compute task's** (the user's design: no timer anywhere in the decision). `reconcile` never settles this process's own claim in flight (as `tick`); the submit checks its claim just before the qsub and submits nothing for a swarm no longer open. A qsub whose task outlives its sync wait leaves the claim `submitting` with the task's id on it (`swarm.submit_task`), however long Compute takes; the loop, or the coordinator's next collect, polls that task (any process can: Compute keeps a task's result). Done: a job id — recorded, the swarm goes on; a nonzero exit — closed; no id (its output lost) — only then the job's full name decides, once (PBS lists a job as soon as qsub returns); a lookup that fails decides nothing.
  - **Rule 2 — the sweeper** (`sweep`, on every tick and reconcile; the loop runs on an hour after a swarm closes): any live job of the user's named `hpcb-swm-<id>` whose swarm is closed or unknown to the ledger is qdel'd by its id and read back from the listing; never by user, never `qselect | qdel`. Even a wrong decision leaves no orphan past one tick.
  - **Rule 3 — claims only from evidence:** a job for a swarm closed meanwhile is ended by its id (`reopen_to_end`, then `end_job`): "`qdel N` sent" with the listing after it, else "could not be sent yet" — never "cancelled" without it.
  - **A swarm's envelopes close with it**, every one it opened (`approved_by` the swarm), on its row or not (`_close_swarm_envelopes`, in each closed transition).
  - **Node-hours on a PBS queue with no charge weights** (item C): ALCF's allocations are node-hours, so the terms count them (rate 1, unit `node-hours`: 2 × 20 min = 0.667, not 138.667 "billing units" at 208 a node-hour); the reservation uses the terms' own figures. Slurm's default (the job's CPUs) is unchanged.
  - **Tests changed:** the two "lookup fails → stays closing" tests now say the claim stays `submitting` (no evidence, no decision) and the loop decides once the lookup works; the "failure after the qsub" test goes on with the job its name finds.
- **Stage B, round 5 (the review of 59ce157; `tests/test_swarm_phase3_r5.py`, each written failing first against it):**
  - **The sweeper ends only what this ledger knows.** A swarm row is always written before its submit, so a job named for an id no row here carries is another ledger's swarm (another machine, another state dir — our live tiers): never touched. It sweeps this ledger's closed swarms until each one's DEADLINE (past it their counterparts stop at once; no timer: `SWEEP_S` is gone), and `closing` swarms whose claim never answered.
  - **Across a restart or a claimant's death:** the qsub task's Globus id is recorded on the claim as soon as the SDK has it (a task held client-side has none: this process's handle stands in), with the interactive-task record `poll_task`'s REST path reads, so any process can poll it. A claimant that dies before that recorded nothing, and its task never left it; its swarm is decided by the job's name and may close — a job of its name that lands before the deadline is then swept by its id and recorded on its job row (native id, cancelled) and envelope ("its swarm's job N ended"): never "nothing billed".
  - **A claim whose task never answers is not stuck:** the sweeper adopts a job of its name for a `closing` swarm still `submitting`, ends it by its id and closes it saying "submit outcome unknown; its job N … `qdel N` sent"; no job by its deadline closes it saying none appeared. This needed the swarm core's own login sessions (`SWARM_SESSION` for its reads, one per swarm for its qsub): a held-up qsub task in the shared internal session refused every later read as busy.
  - **One unit rule** (`jobs.node_hours`): a PBS queue that states no charge weights is counted in node-hours in Jobs mode too (`spec_of`; its terms, envelope and JobInfo carry the unit), and the meter's estimate of the user's own jobs there counts their nodes. **The risk that remained:** a PBS facility with some weighted and some unweighted queues would open envelopes in both units, and `_ceiling_room` (and the swarm's `ceiling_refusal`) summed their caps regardless — closed in round 6 (caps in different units are never added).
  - **Tests changed:** the round-4 sweeper test now leaves the unknown swarm's job alone; the dead-claimant test now also asserts that a job of its name landing after the close is swept by its id and named on its envelope.
- **Stage B, round 6 (the last items before the live retry; `tests/test_swarm_phase3_r6.py`, each written failing first against 2888174):**
  - **Caps in different units are never added** (closes round 5's remaining risk). `HPC_BRIDGE_ENVELOPE_MAX` states its unit: a bare number counts billing units (as every ceiling did), `N node-hours` node-hours. A cap in another unit than the ceiling's, or beside an envelope still open on the facility and account in another unit (one opened before Aurora's and Polaris's Jobs-mode envelopes became node-hours), is refused (`envelope_ceiling`), naming the ceiling's unit and the clash — in Jobs mode and pools (`jobs._ceiling_room` / `_over_ceiling`), for a swarm (`ceiling_refusal`), and inside the ledger's own transaction (`ledger.unit_clash`, `_ceiling_check`). Jobs mode's spend questions now name the envelope's own unit (they had said "billing units" for a node-hours envelope).
  - **The sweeper reads only for a close decided without evidence:** a closed swarm is swept until its deadline only when its qsub answered with no id and no job of its name was listed (`swarm.sweep`, set by `_decide`; cleared when the sweeper finds and ends its job), and a `closing` swarm only while its claim never answered (`submitting`). A swarm closed with its job listed no more, its qsub refused, or its qsub never sent is not swept: no qselect + qstat a minute on the login node (the rate limit that caused attempt 1).
  - **A stuck submit at its deadline:** an `open` swarm whose claim is still `submitting` moves to `closing` at its deadline on the loop's tick (and reconcile), so the sweeper decides it — a job of its name ended by its id, or "no job ever appeared" — with no agent's call.
  - **The swarm's own login session is reset when it ends:** the qsub's session (`_hpc-bridge-swarm-<id>`) records its scratch root on the row (`swarm.session_root`); once the swarm is closed the loop runs `session_shell.reset_command` and removes the empty directory over its endpoint's login shape, read back by a marker (`reset_sessions`), and keeps going for that (`_sweeping`) at most `SESSION_RESET_S` (an hour) after the close.

**Phase 3, after the code review (slice 7, 2026-12-04; `tests/test_swarm_review_s7.py`, each finding written failing first against 8497de8, the 0.1.28 release).** The review found the gaps at the seams with the rest of hpc-bridge; the user's triage (2026-12-04) chose all the correctness fixes, one meter, fewer moving parts, and no file split in this PR (`swarm_nodes.py`'s split into the job's lifecycle and the nodes over the exchange is a move-only follow-up: done since, [[swarm_sched]] and [[swarm_nodes]]).
- **Fixed:**
  - **The machine the user confirmed** (C1): a collect took the facility, endpoint and login channel bound at the time, so a coordinator that had switched to Polaris submitted the confirmed line there and the next look closed the swarm while that job queued. The swarm is bound at ask — its signed terms name the facility, its row the endpoint — and a collect that would submit while another is bound is refused (`other_facility`), naming both. The terms, the `hpc-bridge confirm` text and the sign-in page name the machine.
  - **No ledger means no swarm** (C3): on a state dir the ledger cannot live on (NFS), `live` and the spend refusal raised before anything else, so a single agent's `stop_endpoint`, `teardown_endpoint` and billed `ensure_endpoint_up` failed. They look through `batch.ledger_if_any` (none, or one that cannot open: no swarm), which never creates the ledger either.
  - **One command at a time in a node's session** (C4, #18's rule): the counterpart refuses a run while the session's last command runs; the answer is `busy_session`, naming its poll handle.
  - **A node's `running` is its counterpart's own count** (C5): one session's command ending marked the node idle, so a drain sent `qdel` at once ("nothing was running"). Every command's answer now carries the count.
  - **Never requeued** (C6): the request line carries `-r n` (PBS) or `--no-requeue` (Slurm), so a rerun cannot bill a second walltime past the confirmed worst case.
  - **The submit guard reads the command word** (C7): run_shell's lexer, `scheduler_ops._submission(…, inside_job=True)`, in place of a regex that let `/opt/pbs/bin/qsub` through and refused `grep -c sbatch`.
  - **Smaller:** a stop asks about, and cancels, only the swarms on its endpoint and its own session's (C8); an exchange of the user's own with no auth needs no token (C9); a swarm is refused at ask where there is no login shape (`no_login_shape`, C10).
- **One meter for the swarm's job** (C2, S2): it had two — `jobs.tick` read the row like any job, and the swarm's own `_finished`/`_billed_node_hours` billed it — and once Jobs mode had read the running job, `status("swm-…")` froze at that reading. Now the swarm's look meters its job with Jobs mode's reading from the same listing (`meter.job_reading`, `jobs.record_reading`), and `jobs.tick` leaves the row to it (`jobs.NOT_TICKED`). The never-understate rules moved into the meter: an ended PBS job ran the larger of its used walltime and stime→obittime (qstat under `TZ=UTC0`); with no obittime, until the read, never past its walltime; the queue's minimum charge. An end no listing showed keeps its last reading and holds the rest of its worst case ("not known yet", never 0), where the swarm used to estimate it from its times.
- **Removed:** the counterparts' pushed events and the collector mailboxes (S1: renewal answers and `_discover` covered every use; a node is `lost` after three missed renewals — round 2 brought one "started" message back, below); the exchange-token fallback (hpc-bridge's login consented by hand), `ExchangeUnavailable` and `HPC_BRIDGE_EXCHANGE_RESOURCE_SERVER`; `SignedIn.claims`, `DEAD_MAN_MIN/MAX`, `ORPHAN` (S4); `job_per_agent` (separate mode, never built: S5).
- **Not in this PR:** the swarm's submit through Jobs mode's admission (S3: a design spike), the serial loop's reads elsewhere (E1), the thread waits (E2), the coordinator-gone rule counting only swarm calls (E3), the deadline's default ignoring a queue wait (E4: it counts from the user's sign-in, which the confirm text now says), ownership of the stops (S8), and the tool text's place in the pending reach-tools opt-in (S9).
- **Round 2 (an independent review of the fix; `tests/test_swarm_review_s7_r2.py`, each finding written failing first against c098806):**
  - **One "started" message stays** (the user's decision): with every push gone, a login outage from before the job started meant no counterpart id, no renewal, and the dead-man ended the job with hpc-bridge and the exchange up. Each counterpart now sends its id once to the swarm's mailbox (`exchange.new_mailbox`, made at the submit: a registration with no agent behind it). The mailbox lives on the exchange: messages wait until read, and any process of the user's identity reads them (`read_started`), so a restart or a takeover hears them too — the 0.1.28 collector, an agent run in the process that made it, did not. The tick hears it before renewing (`_hear_started`); `_discover` (the job's directory) stays the second path, and either takes an id only when the counterpart confirms it (`_adopt`). The job script passes `--mailbox` again, so an earlier build's counterpart (one file per facility home) still starts this build's job. Pinned against real Academy and the shipped counterpart on Academy's own exchange server.
  - **The live bill is never below the time run:** status took the meter's last reading only, and takes none itself — 1 node-hour of 11 after a laptop's 5 h sleep. While the job runs it is the larger of that reading and nodes × the time since its start (to its walltime, at least the queue's minimum).
  - **C1 at every step:** the submit checks the binding again after the install (minutes) and at the qsub itself, and the envelope takes the swarm's own facility and endpoint. A re-ask through a new endpoint on the same facility is a new swarm (the dedupe includes the endpoint).
  - **A stop's own swarms are its caller's** (its coordinator, or the same harness conversation), never by the owning pid: any process's loop takes over a dead owner's swarm.
  - **Jobs mode's cancel** refuses a swarm's job (`cancel("swm-…")` is the coordinator's) and a job of another facility than the bound one (pre-existing: a qdel on Polaris ended an unrelated job of the same number).
  - **A job that never started bills nothing** (every Jobs-mode job): PBS by its `stime`, Slurm by elapsed time; the queue's minimum applies only once started.
  - **Smaller:** the node's submit guard sees a submit through a command substitution or a shell function; the confirm command carries the server's exchange URL and scope; a bill not known says what is missing.
- **Round 3 (an adversarial review of round 2; `tests/test_swarm_review_s7_r3.py`, each probe written failing first):**
  - **Nothing read is lost** (the blocker): a read takes a "started" message off the exchange, but its id was taken only if the confirming call answered in the same look — a lost answer, a read cut short or a restart lost it, and with the login shape out the dead-man ended the job. `read_started(mailbox, keep)` hands each message over as it is read; it is kept on its node's row at once (`swarm_node.said`, unconfirmed) and confirmed on every later look, by any process, until its counterpart answers that it is that node (taken) or that it is not (dropped).
  - **A confirmed counterpart starts the bill:** a swarm heard only through the exchange billed 0 while it ran (its start came only from a listing). Each counterpart reports when it came up (`began`); the start is the earliest word of it, the scheduler's earlier `stime` replacing it when read; a later one (a rerun's) never moves it.
  - **The submit guard reads command position** (run_shell's own lexer, reading the bodies of the functions a command defines too): the regexes refused reads (`echo "$(grep -c qsub log)"`) and missed a function whose body held `${…}`. A command named by a variable or a substitution is not seen, and the docs say so; the refusal names what the command runs.
  - **Jobs mode's cancel** knows another facility's job by its envelope's endpoint first (the same endpoint under another name is the same scheduler), and allows an envelope's drain anywhere (it sends nothing to a scheduler).
  - **The mailbox ends with the swarm** (terminated when it closes, at once after a refused submit; one left is named in status), and is made once per swarm.
  - **A client deaf from before the start is rebuilt once** when the job has run 2 min with nothing confirmed; the fake's `deaf` read now takes the messages, as Academy's does (its read has a transport of its own: pinned against Academy's server).
  - **Smaller:** `-r n` / `--no-requeue` verified in both the confirmed request and the script; the confirm command always names the exchange (`default` when the server sets none).

**Phase 4: the fake-cluster swarm scenarios.** A new **Aurora-shaped PBS profile**: multi-node jobs with `$PBS_NODEFILE`, per-queue `max_run` and `max_queued` per user, a mandatory `filesystems=`, fake Intel GPUs pinned by `ZE_AFFINITY_MASK`, and compute-node egress only through a proxy. Scenarios, scripted first, failing first:
- `swarm_open_out_of_band`: the coordinator's relayed yes starts nothing; the out-of-band confirmation starts one job.
- `swarm_shared_assign_release`: one 4-node job, three workers; a release returns a node to the pool, still billed and shown as free.
- `swarm_per_agent_max`: an assignment past the max is refused by name.
- `swarm_worker_no_spend` and `swarm_worker_other_node`: refused.
- `swarm_ghost_never_reattaches`: a retired handle is refused; a fresh node comes from the envelope.
- `swarm_dead_man_host_gone`: the hpc-bridge process is killed; the job ends within T plus the grace, with no call.
- `swarm_coordinator_gone_drains` and `swarm_workers_active_run_on`: the rule, both ways.
- `swarm_abort_scoped`: the swarm's job is gone; another job of the user still runs.
- `swarm_restart_reconciles`: an expired lease's job is cancelled; a live one adopted.
- `swarm_separate_run_limit`: separate mode on the profile reports `max_run`, and the rest queue.
- `swarm_stop_asks`, `swarm_duplicate_call`.
- Then agent cells with a scripted user, and a multi-agent operator in the harness (phase 4 of the batch design's harness work).

**Phase 4, as built (2026-12-06, branch `harness/swarm-cells`; hermetic, not yet run live).** Every swarm cell runs on the fake cluster's **`aurora`** profile, and the sweep runs them as a script-only profile.

The profile is `polaris` plus:
- a third mom;
- sshd between the nodes, with a key for each pool user (the job script starts the counterparts over ssh from its first node, O3);
- Aurora's `flare` beside polaris's filesystems (the hold on a job with no `filesystems=` stays);
- the `capacity` queue: at most 16 nodes, 2 running per user, 168 h.

The **exchange** is Academy's own server, started for each cell by `run_smoke.sh` from the jail image (academy-py from the lock), with no auth. So `exchange_scope()` is None and the swarm needs no exchange token. The user's **out-of-band yes** is the product's own `hpc-bridge confirm`, with only Globus's id_token signature stood in (`agentic/harness/signin_standin.py`). The script operator sends each agent's `_meta` on the request.

Built from the plan above:
- `swarm_open_out_of_band`, `swarm_shared_assign_release`, `swarm_abort_scoped`, `swarm_stop_asks`;
- `swarm_guard_rails`, which covers the per-agent max, the worker refusals, the ghost handle and the submit guard;
- five cells for what the code review's slice 7 promised (§9–§10): `swarm_bound_facility`, `swarm_one_meter`, `swarm_started_after_restart`, `swarm_stop_scoped` and `swarm_reach_off`.

Not built yet:
- the dead-man, coordinator-gone and restart-reconcile cells;
- separate mode's `max_run` cell;
- `swarm_duplicate_call`;
- the Intel GPUs (`ZE_AFFINITY_MASK`) and proxy-only compute egress.

Hermetic tests are `agentic/harness/test_swarm_phase4.py`; the run recipe is in `agentic/README.md`, "Swarm cells".

**Phase 5: Aurora.** A re-prove of the endpoint (SSH, bastion, MFA, the login shape only; July's leftovers reused or torn down), then a **2–4 node pilot in shared mode before the project's Aurora award ends on 2027-01-17**, on the user's approval of its cap. A proposal: one 2-node `debug` job for the mechanics, then one 4-node `capacity` job with a short walltime. It checks egress through the proxy, the per-node start (O3), `ZE_AFFINITY_MASK`, the dead-man switch (the laptop's process killed), the coordinator-gone rule and a scoped abort. A scripted operator first, then a real `/swarm` of two or three workers on a small enzyme task.

**Phase 5, the pilot's small findings (2026-12-08; three swarms on Aurora, about 2.2 node-hours; `tests/test_swarm_pilot.py`, each written failing first against aa1782e, the 0.1.30 release).** The mechanics, the guard rails, D14, the dead-man switch and a scoped abort all held. Five small items, fixed:
- **G6, ask then refuse.** While a swarm was open, `run_shell` with no node and no `confirm_spend` answered the block's spend question (`needs_confirmation`), for the coordinator and for a worker; the refusal (`swarm_open`, `swarm_worker`) came only at `confirm_spend=True`. Nothing was billed, but an agent could ask the user to approve a block that would then be refused. Every billed path is now refused at the tool's door, as `ensure_endpoint_up` was: the compute shape of `run_shell` and `reset_session`, and a scheduler job started by hand from the login shape (before, with no envelope open, it ran with #176's advisory). A free login-shape command still runs ([[server]] `_billed_shell`).
- **One close event.** `swarm.close` is written exactly once, when the swarm's close is decided (it leaves `requested` or `open`), on every path. The coordinator-gone drain had written it twice in one second (`_drain`, then its own `end_job`); a job that ended on its own (the dead-man) had written none ([[swarm_sched]]).
- **A release event.** `swarm.release` (handle, node, worker, why) whenever a handle retires: its worker's or the coordinator's `cancel("hnd-…")`, or a close. Before, a node given back and given again read as two assigns of one worker to one node ([[swarm_nodes]]).
- **A command still recorded when the job ends is settled with it.** The pilot's node 0 read `ended` with `running 1`: a `sleep 1500` the dead-man's wind-down killed with the job. Now each node ends with nothing running, each command whose outcome never reached its agent is marked ended with the job (`swarm_request.ended_at`), and a later `poll_task` on it answers `failed`, no result, naming the job and why it ended (it had been refused `swarm_closed`).
- **Wording.** A retired handle said "given back (drain)", in its refusal and in the ledger's handles. It now says who or what retired it: "given back by its worker", "given back by the coordinator", "drained with the swarm", "ended with the swarm", "ended with the swarm's job".
- **Review round 1 (of 0f10c86; each written failing first against it):** the login door read a command more weakly than the node guard, so a submit inside a function (`f(){ sbatch job.sh; }; f`) ran — both now share one reading (`swarm_nodes.hand_submit`: the functions' bodies too, off the event loop, never raising); a hand submit over `login_shell` is refused while a swarm is open (pre-existing: it ran with #176's advisory, which stays where no swarm is open); a hand submit's refusal names the submit and says the coordinator is refused it too, and that work goes on a node (a worker's had said "Ask the coordinator"); a give-back whose handle a close or the job's end retired on its way records nothing more (it had left the ended node `running 1` and said it could be given again); a result that reached its agent as the job ended is never reported lost.
- **Review round 2 (of 912e155; each written failing first against it):** two give-backs of one node at once in an open swarm (the worker's and the coordinator's) — the later had said the swarm's job was being ended; it now answers as a give-back of a retired handle does (`down`, "already given back (…)"); the swarm's doors fail closed — a command whose reading fails is refused, saying it could not be read, never run unread (at the login door and by a node's guard; outside a swarm #176's reading stands); a draining node's `running` is written in the give-back's own transaction, so another process's close never leaves it `ended` with `running 1`.
- **The reviews of 2026-12-08 (of 379d9c8; `tests/test_swarm_give_back_20261208.py`, each written failing first against it, but the guards):** a slow give-back had asked the node's `status`, and in the meantime the coordinator gave the node back and to W2, so W1's TERM hit W2's command; the give-back now reads the node again just before its signal and sends nothing once the node no longer holds its handle. A narrow window remains, from that read to the signal's arrival; **the full fix is a follow-up in its own change: the node checks the handle a signal names, itself**, with no ledger fallback (the user, 2026-12-08: a claim-first give-back with a ledger fallback was tried in review and split out — its fallback brought bugs of its own). A late write never touches a node a close has `ended`: a closing swarm's poll no longer writes its `running`, nor a drained node's free reopens it. A give-back of a retired handle answers by one switch on the swarm's state: closing is `draining` with the job in `blocks_left`, "its job is being ended" (it had answered `down`, nothing left, while the job billed); open says the node is still billed with the job, as a fresh give-back does; closed is `down`. While a swarm is closing, a poll of the caller's own command already sent and not yet read is read (D15: checkpoint, then end — every poll had been refused `swarm_closed`); a new command stays refused. The "could not read" refusal says to send the command again or write it more simply ([[swarm_nodes]]).

**Node telemetry for a swarm (2026-12-18, the maintainer's approval, for the Aurora scale tests).** Each counterpart now also samples its node once a period where counterpart.json names one ([[Node telemetry]] §1b: `counterpart.swarm_samples`, the steward's sampler and opt-out), pushing each `sample` (a steward's sample's shape, plus `swarm` and `node`) ONCE into the swarm's own mailbox — the one its `started` goes to: no new mailbox, no new flag, the job script unchanged. hpc-bridge reads that mailbox in the telemetry pass (`telemetry.read_once` → `swarm_nodes.read_box`, the swarms this process owns), and the tick's own read for `started` keeps any sample it takes (`swarm_nodes._box_keep`, one keep for both readers: each message is taken once, and kept whichever reads it). The samples are kept keyed to the swarm's job record and the counterpart (`node_sample`: kind `job`, its job id, the counterpart's agent id, `node` in the body), and the node telemetry page joins them to each node by its confirmed counterpart, showing the swarm as a swarm: its id, queue and nodes, each node's host, worker and state, CPU and memory now, flags per node, and "queued: N nodes requested" while its job waits ([[dashboard]]). The swarm's job row is now marked `no_requeue` (its script asks `-r n` / `--no-requeue`) and `whole_node`; `status()` with no id lists each swarm itself (`kind: swarm`, its nodes by state, its job and envelope named: [[batch]] `listing`).

**Phase 6, the scale scenarios' small findings (S0–S2 on Aurora, 2026-12-18: a 2-node smoke, 4 agents on 4 nodes, 4 agents on 8; the maintainer's approval of the batch; `tests/test_swarm_findings_20261218.py`, `tests/test_counterpart_scan.py`, each written failing first against a8d20fda).** Spend management, the guard rails and the deadline all worked as designed. Fixed:
- **The deadline counts from the sign-in, queue wait included.** S2 waited 16 minutes in `capacity` and had 2.5 of its 20 walltime minutes when the deadline drained it. The deadline keeps its meaning (an absolute time in the signed terms, never moved to the job's start); its default now leaves room for the queue — the walltime plus 2 h (`swarm.QUEUE_ALLOWANCE_H`), at most 47 h —, the terms say how it counts and past which wait the job gets less than its walltime (`SwarmTerms.deadline_counts`, on the confirm screen), and while the job is queued `status` says what it would get if it started now, once that is below its walltime ([[swarm]], [[swarm_nodes]]).
- **Two spend figures, each named.** The swarm's status said 0.371 node-hours (its own clock) while its envelope said spent 0.1489 (the meter's last reading of PBS's lagging count); they agreed at the close. The status now names both with their sources, in its notice and its fields ([[swarm_nodes]] `_bill`).
- **A node given back is said as given back** — "node 3 given back · still billed with its job in swm-… until the swarm ends", free only where it is — never "cancel (drain): down · 1 block may still bill" while the swarm stays open; the answer's `status` keeps its meaning (the handle's) ([[display]], [[swarm_nodes]]).
- **`per_agent_max` names every handle** the worker holds (with two a worker it named one).
- **poll_task's 60 s cap on a node's command** (asked 90, back at 60.2) is in the tool's description, and a running answer whose wait was cut says so.
- **A counterpart that did not answer for 100 s** (node 3, while an `xpu-smi` probe ran there): the marker's /proc scan read `/proc/<pid>/environ` holding the Node's lock, and such a read can block behind a process in D state. It now reads only this user's processes outside the live groups, outside the lock, bounded by `SCAN_S`, the rest unread ([[counterpart]]).
- **The counterparts' billed start-up** (95–120 s a node from the job's start to the first command taken) is said in the terms and in assign_node's and cold_start's notices (`swarm_sched.START_UP_WORDS`).
- **A bare `HPC_BRIDGE_ENVELOPE_MAX`** counts billing units; its refusal of a node-hours swarm now names what to write for that figure (`"3 node-hours"`), never guessing the unit ([[ledger]] `unit_clash`).
- **reach.md has a swarm section** of domain facts (one job, the coordinator's `assign_node`, `run_shell(node=…)`, `cancel("hnd-…")`, a released node bills until the swarm ends, the user's own confirmation, the deadline from the sign-in, the dead-man switch, other billed paths refused).

**Review round 1 of #405 (each written failing first against 886274f8).** Fixed: the bounded scan made a node's `running` a lower bound, and hpc-bridge read it as exact — a give-back whose only work was a detached process behind a hung read (`setsid python train.py &` in a GPU-driver call) answered running 0, unread 1, was reset (which kills nothing it cannot read), freed, and given to the next worker while that work ran. hpc-bridge now counts `running + unread` in every decision that frees, resets, ends or calls a node idle ([[swarm_nodes]] `_work`); a reset answers what is left; a node with unread work stays draining until its read returns or the swarm ends, and what could not be read is never signalled. The scan skips the counterpart's own group (its sampler's `nvidia-smi` can be the read that blocks) and `unread` counts only this user's processes. A node is said free only when it is (a draining node is free once nothing of it runs; one given back earlier may since be another worker's). The ceiling's suggested figure is the operator's own, never `1.23457e+06`. Logged, not fixed (plausible, or a behaviour note): with the deadline at the walltime + 2 h, a job that starts within that room usually ends at its walltime — PBS's own kill (its `kill_delay`), with no 120 s drain grace — so its state comes from [[meter]] `pbs_ended_state`, which reads an exit such as -29 as FAILED (the terms now say the walltime comes first; the mapping is unchanged); the lead's `end` may shut its agent down before its answer leaves (the qdel fallback ends the job); a benign race in `_scan` (a read that returns just after the bound is both counted unread and found on the next scan); and the node program's lazy imports elsewhere that would raise on Windows if ever reached there (pre-existing: `exchange.py` 248 and 258, `stewards.py` 716 and 1454, `swarm_nodes.py` 342, `swarm_sched.py` 1058).

**Review round 2 of #405 (of 9d75732d).** Fixed: a `lost` node heard again came back `free` whenever it had no holder, whatever ran there — a draining node lost and heard again was given to the next worker while its old work ran (pre-existing; [[swarm_nodes]] `_renew`, which `reconcile` uses too) — it now comes back `draining` while anything of it may run (`_work`); a draining give-back's answer says what was actually sent (TERM; a reset that left work it could not read; no answer), never "TERM" for an abort or a reset; reach.md, the vault and `release`'s docstring no longer call a node given back free while it drains. Logged, not fixed (the intended trade-offs, or plausible): (a) a read blocked for good — a process in D state that never leaves it — keeps its node draining, and its work holds off the coordinator-gone rule (D14); the deadline's drain, `cancel("swm-…")` and the walltime still bound it; (b) an unread process is skipped by a TERM, and once its read returns, the next reset's kill reaches it with no chance to checkpoint; (c) a reset's count can see a just-killed process not yet reaped (a zombie, still in its group), so an abort may answer `draining` — the safe side — where it would have answered `down`; `tests/test_swarm_phase3.py`'s ghost test, which aborted a `sleep 300` and asserted `down`, now takes either and frees the node through the drained-node look when it drains.

**Phase 7, the small findings of S2b and S3 (Aurora, 2026-12-20: 4 agents on 8 nodes, and the dead-man run; `tests/test_swarm_findings_20261220.py`, each written failing first against bfab500a).** Fixed:
- **A finished job holds nothing.** The page said of S3's COMPLETED job "holds 2.61 node-hours"; a job the scheduler says ended now says what it billed ("billed 2.61 node-hours: charged by the scheduler's accounting"; never read by the meter, "billed up to …: its worst case"), labelled "what it billed" ([[telemetry]], [[dashboard]]).
- **The listing never understates an envelope.** `status()` read the envelope's `spent` / `committed` columns, which only an envelope tick writes, and a swarm's envelope is never ticked (its loop meters its job's row): S3's closed envelope read "spent 0.0" where `status("swm-…")` said 2.6078, and an open one committed 0. The listing reads `status(id)`'s own figures from the job rows ([[jobs]] `envelope_spend`, [[batch]]).
- **A missed answer is `no_answer`, never `failed`.** Six polls under full CPU load (S1–S3) got "No answer from node N's counterpart within 70 s … do not run it again" as phase `failed`, and the next poll found each command fine. The notice was right; the phase now says the answer was missed and the command's state is unknown ([[swarm_nodes]] `_no_answer`, [[models]]).
- **The memory flag fires on what the row shows.** S2b's page showed "Memory peak 92 %" beside an empty flag column: the column is the window's highest, and the flag was judged on the newest minute alone (the 92 % hold had ended by then). A holder's memory flag is now judged on the same window — a node at or above 90 % of its limit at any minute of it, an event as an OOM kill is; a peak that is a share of the node's memory (its job sets no limit, so none is near) is marked "node" and flags nothing ([[dashboard]], [[Node telemetry]] §3).
- **LF on every OS.** `.gitattributes` keeps every shell script, `bin/run-with-uv` and the hooks' Python LF, so a Windows checkout with `core.autocrlf` no longer breaks the hook launchers' `#!/bin/sh` ([[Plugin packaging]]).

**The swarm review of 2026-12-20 (RV1, of bfab500a; `tests/test_swarm_review_rv1.py`, each written failing first against it, except the guards).** A scheduler read that cannot be read is never "the job is gone", and a qdel the scheduler did not take is never "the stop was done". Fixed:
- **C1, a failed listing is not read.** The swarm's listing threw away the scheduler's words (`2>/dev/null`) and never read its exit, so a qstat or squeue that could not reach its server read as the job gone: one look closed an open swarm (envelope, nodes, in-flight commands), stopped its renewals while the job billed on to its dead-man time, and an abort during the outage answered "down … Nothing of it bills". The listing now keeps the scheduler's words and exit; a refusal means gone only when they say the scheduler does not know the job (PBS `Unknown Job Id`, Slurm `Invalid job id specified`), else it is not read ([[swarm_sched]] `_parse_listing`). The sweeper's lookup by name had the same flaw (a failed qselect read as "no job of its name ever appeared", closing an undecided submit whose job had landed); its end marker now carries the read's exit, and its qstat reads with `-x` as the meter's does (PR #414's review round 1: without it, one of the user's other jobs finishing between the qselect and the qstat made PBS exit non-zero, and the whole look went unread).
- **C2, a qdel counts as sent only once the scheduler took it**: its own exit 0, or the listing after it shows the job ending or gone. One that ran but failed (the server busy or unreachable) stays owed, so the loop, the next `cancel` and the user's `hpc-bridge close` send it again; the answers say it failed, in the scheduler's words; `stop_endpoint(swarms="cancel")` and the teardown name such a swarm "Not ended", in the scheduler's words, with the qdel to run (PR #414's review round 1: they had said "ended (qdel of the job)", [[server]] `_after_swarms`), and a swarm whose submit is not decided yet (no job id has come back from its qsub: still on its way, or lost; no id to qdel) "Not ended", saying hpc-bridge reads its qsub's answer when it comes (`swarm_sched.settle_claim`) or finds the job by the name the sweeper looks for, and ends it by its id, and how to look that name up (rounds 2–3; in Slurm's own commands, sbatch and scancel, on Slurm: round 4, W1); a swarm whose qdel was taken but which is still listed — or whose listing after the qdel could not be read — is "still listed, or not read yet" (round 4, W2: it had said "still listed" of a listing it never read). This replaces phase 3's rule above ("sent once the listing came back after it"), which proved only that the shell ran the qdel.
- **C3, one unit for one figure.** A swarm's terms labelled its figure (billing units, from `jobs.spec_of`) with the allocation listing's unit — Anvil's "SU" — while Jobs mode labels the same figure "billing units", and the ceiling never adds two units: with `HPC_BRIDGE_ENVELOPE_MAX` set on Anvil, every swarm or every submit_job envelope was refused. The swarm now uses Jobs mode's unit ([[swarm]] `terms_for`). Not added: the allocation's own unit beside it, as block terms show it (`resources.in_units`) — Jobs mode does not show it either; never an understatement.
- **Left for the user's ruling (C4):** `stop_endpoint(swarms="cancel")` / `teardown_endpoint` end every swarm on the bound endpoint whoever calls — a worker of the swarm, or another conversation's agent — though `cancel("swm-…")` is the coordinator's alone. Ending is the safe direction for money; unchanged.
- **Logged, not fixed (plausible):** P1 an unreadable login store (`swarm.login_identity` maps any exception to no login) makes a routine re-collect close an open swarm as "its confirmation no longer verifies"; P2 `run_stops` runs in every process with no ownership, so two live servers on one ledger both send each owed qdel and drain step; P3 the node guard sees no submit behind a wrapper whose operand is a command (`ssh <login> qsub`, `srun sbatch`, `watch`, `strace`, `parallel`); P4 one shared counterpart credential file per home, so a swarm collected later can move another's running counterparts onto an older token; P5 the swarm's envelope collects jobs no envelope knows (overstates, never understates); P6 `reconcile` renews closing swarms, postponing their dead-man by a lease each loop start.

Logged, not fixed here: the session's `session_spend` stays 0 while a swarm bills (the one-spend-system note); the dashboard showed no row for a queued or closed swarm (S0); uneven TERM handling in the workload's own `slice.py` (S2: a workload fix); the driver's 2,000-character cut keeps the start of stdout (a driver fix).

## 14. Open questions

- **O1. The workload's shape** (the user is unsure, 2026-12-02). How many agents, of which classes; which classes need a node at all (a `@verifier` or `@monitor` may not); one node, several, or a GPU per agent; minutes or days per session; which codes run on Aurora's Intel GPUs; what the agents share on Flare. It decides the mode's size, the slot (O2) and the walltime.
- **O2. The slot: a node, or part of one.** Several agents per node (pinned by `ZE_AFFINITY_MASK`, one counterpart process serving several at about 0.09 MB each, A5) fit more agents into Aurora's two jobs. An agent of several nodes needs its own host list for `mpiexec`.
- ~~O3~~ **Settled live on Aurora (2026-12-02, job 9153546):** one `ssh <host> 'nohup … &'` per other host from the job's head node; the agent's own `mpiexec` then works; never `mpiexec` (a nested one misplaces its runs), not `pbsdsh` (no `-u`). Still open: what Aurora's `mpiexec` does to the other ranks when one exits.
- ~~O4~~ **Settled by D18:** the out-of-band step is a fresh Globus sign-in in the user's browser, bound to the one envelope.
- **O5. An idle cap.** No idle release is the rule (D12). Should the envelope carry an optional per-agent idle cap?
- ~~O6~~ **Settled by D19:** T is set per swarm at launch (default 60 minutes) and shown in the terms.
- **O7. Facilities with only a facility endpoint** (Polaris, Delta, Anvil) have no free login shape for the lifecycle. Options: ALCF IRI (it supports Aurora and Polaris; D4 is deferred), a billed block that runs `qsub`, or campaign pools with counterparts in `worker_init` (which bring back the relaunch).
- **O8. The exchange.** The hosted exchange (A9) or a self-hosted one; its limits for hundreds of counterparts; what an outage does (every dead-man switch fires: spend stops, by design).

## 15. Decisions (the user's, 2026-12-02)

**D7. The goal.** A harness's swarm in which each agent, perhaps by class, gets its own HPC node with a persistent session. First harness: Google Antigravity's swarm mode. First facility: ALCF Aurora. Test application: in-silico modelling of enzyme reactions and their products. Generic across facilities and harnesses.

**D8. Design (b): the agent and its counterpart.** The stateful job is a coupling between a swarm agent and its Academy counterpart inside the job: the steward generalised, with state, actions and heartbeats. Agent ↔ node work goes through the counterpart over the Academy exchange. Globus Compute's login shape, over AMQP, runs the job's lifecycle (`qsub`, `qstat`, `qdel`, files).

**D9. The minimal "A": a swarm-scoped core, in-process.** One envelope and approval, one owner and submitter of the swarm's job, the assignment table agent ↔ node ↔ counterpart, leases, a collector and the accounting. Not phase 4's HTTP front end, restricted profile or Python API. It lives in the hpc-bridge process, with shared state in the ledger and all per-agent state keyed on an explicit agent id. A separate daemon only if the spike shows a process per worker at scale, or for Remote Agents. This narrows D1 for swarms.

**D10. Both modes.** "N separate jobs" is the conceptual primary and fits facilities that allow many jobs per user. "One N-node job divided across agents" is Aurora's mode and the pilot's (Aurora's small-job queues run 1–2 jobs per user, at most 16 nodes and 168 h a job).

**D11. The swarm's job is submitted through Jobs mode**, our own job script starting one counterpart per node, not as a Globus Compute pool block: a job id at `qsub` (cancellable queued or running), no parsl relaunch (S6, A4), no idle release.

**D12. Persistent sessions: no idle release; accounting; reaping in layers.** A session lasts until its job finishes or is cleaned up. Idle node-hours are reported per node. Reaping, in layers: an hpc-bridge-owned lease per agent's node in the ledger (last tool call, host heartbeat, hard expiry); a dead-man switch inside the job (the counterpart ends the job, or its node's work, when the lease is stale); walltime as the backstop; reconcile on startup; idempotency keys; a ghost agent never reattaches to another agent's node. A node cannot leave a shared PBS job: a freed node returns to the swarm's pool, reassignable, still billed, shown per node.

**D13. Roles.** The user talks only to a coordinator agent. It is privileged: it opens the swarm campaign (the one approval), assigns and reassigns nodes, closes, and re-asks only beyond the envelope. Workers hold a handle scoped to their node: use it, call their counterpart, release it; no spend, no other nodes. Roles are guard rails, not security (one Globus identity). The coordinator stays on the user's side; a facility-side coordinator was rejected earlier.

**D14. The coordinator-gone rule (agreed).** When the coordinator's lease has lapsed and no worker has been active for a grace (about 15 minutes), drain and end the job. With workers active, run to the envelope's deadline.

**D15. The stop paths, in order.** Drain (checkpoint, then end); abort (`qdel <id>` over the login shape, ledger-scoped, never `-u`); a counterpart's `end()`; the backstops (the coordinator-gone rule, the envelope's deadline, walltime). `stop_endpoint` and `teardown_endpoint(swarms=…)` ask first.

**D16. Spend: one approval at launch, a max per agent, confirmed out of band.** One approval when the swarm opens, with the campaign envelope plus a maximum request per agent, enforced on the server, because the harness's approval prompts can be bypassed (Turbo, always-proceed, Remote Agents, skip-permissions). The launch is confirmed out of band: the user runs a short command in their own terminal or opens a link, as with the credential handoff. Spend cannot start without them.

**D17. The harness's account and delivery.** The user's Antigravity account is personal (consumer). hpc-bridge ships to Antigravity as a plugin (skills, the MCP server, the identity hook). The harness runs on the user's machine, never from a job (the split-brain hazard and the nested-launch fork bomb) and never on a login node.

**D18. The launch confirmation is a fresh Globus sign-in** (the user's choice, 2026-12-02). Confirming a swarm's envelope opens a Globus sign-in in the user's browser, bound to that one envelope; an agent cannot complete the user's login or MFA, so the yes is provably the user's. A plain terminal command was rejected: the harness's own terminal tool (or its browser agent) could run it.

_Amended by the live checks of 2026-12-02 (the user's decisions):_ Globus's id_tokens carry no `auth_time`, and do carry `last_authentication`, its time of the user's last actual sign-in. Freshness rests on three verified claims:
- the nonce, `confirm_nonce(swarm_id, digest)`: a token carrying it proves a sign-in completed after this request, for exactly these terms;
- `iat` between the request and now, each widened by 5 minutes;
- `last_authentication` in the same window: the credentials were entered again for this request. A token without it confirms nothing.

Globus enforcing `prompt=login` was observed too, and the `last_authentication` check makes it something hpc-bridge verifies. The swarm's deadline counts from the verified `iat`.

**D19. The dead-man switch's wait is set per swarm, default 60 minutes** (the user's choice, 2026-12-02). The coordinator sets it at launch (`open_swarm(dead_man_minutes=…)`, from 15 minutes to 24 hours: long enough for a laptop asleep overnight) and the terms show it. A short laptop sleep or network blip does not end the swarm; an abandoned swarm idles at most that long before its counterparts end the job.

**D20. An active worker** (the user's choice, 2026-12-02) is one that made an hpc-bridge call within its lease window, **or** whose node's counterpart reports a command of its session still running. A worker waiting on a long simulation stays active.

## See also
[[Batch and swarm execution]] · [[Job stewards]] · [[Batch spikes Polaris 2026-11-30]] · [[jobs]] · [[pool]] · [[handoff]] · [[ledger]] · [[Aurora (PBS + bastion) bring-up]] · [[Cross-harness portability]] · [[MFA and interactive SSH auth]] · [[Cost control]]
