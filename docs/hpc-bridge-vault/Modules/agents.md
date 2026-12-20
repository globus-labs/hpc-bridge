# agents.py

> [!abstract] Role
> Who is calling: one resolver for every harness. hpc-bridge serves one agent; when a harness runs several agents through one server process, each call says which agent makes it, in the request's own MCP `_meta` or in a **stamp** its hook writes into the arguments, and this module reads it. The server keys each agent's shell, busy guard and spend yes on its id, and a swarm's roles on its name. A client that says nothing is the one **implicit** agent, and nothing changes for it. Swarm phase 2 ([[Agent swarms]] §5); the stamp since 2026-12-20 (branch `feat/agent-identity`).

## What it does

- **`resolve(ctx)`** → `Agent(id, root, main)`, in order; it never raises:
  1. **A harness's own `_meta`** (`META_SOURCES`), which the harness sets and the model cannot write. It reads `ctx.request_context.meta`, the MCP SDK's `RequestParams.Meta` for the call; a key beyond the spec's lands in `model_extra` (mcp 1.30: `shared/session.py` keeps the request's `_meta`, `lowlevel/server.py` puts it on the `RequestContext`, `types.py` allows extra keys). Each source is a per-agent key, a root key (the conversation the agents belong to) and, for keys with no vendor prefix, a key that must sit beside them:
     - Antigravity (CLI ≥ 1.4.4 / 1.5.22): `antigravity.google/conversation_id`, `antigravity.google/root_conversation_id`.
     - Codex (≥ 0.162.0): `threadId` (per agent), `sessionId` (shared by the root thread and all its descendants), read **only** beside `x-codex-turn-metadata`, never alone. Each Codex subagent also starts its own server process.
     A `_meta` that names an agent decides. One that names only a root is remembered: it applies when nothing else names an agent (an implicit agent with a root, as before).
  2. **The stamp**: `_hpcb_agent` (the calling agent's own id; `""` for the harness's main agent, which has none) and `_hpcb_root`, two reserved keys a harness hook writes into the call's arguments ([[Plugin packaging]]: `hooks/agent_stamp.py`). **`take_stamp(arguments)`** takes them off and returns what they held; the server does it in its outermost tool-call wrapper ([[server]] `_install_agent_stamp`, installed last), before FastMCP validates the arguments, the journal records them, a headline reads them or a tool receives them, and **`stamped(stamp)`** carries them in a context variable for the call (and every task it starts). No tool's schema has the keys: without the wrapper FastMCP would drop them unsaid (its argument model ignores extra keys; `validate_input=False`), so nothing could read them. A stamp names a subagent (an id and a root) or the main agent (an empty agent and a root); anything else — a non-string, an over-long value (256 characters), a root alone — names none.
  3. **Else `IMPLICIT`** (`id ""`).
  These key names are the only place a harness is named in the package (beside the hook's adapters); no tool's name, schema or description names one.
- **`Agent.implicit`** (no id) and **`Agent.name`**: who the agent is in a swarm's roles — its id; the main agent's, `main:<root>`; else `""` (no name: never a coordinator, never a node handle's holder).
- **`Agent.session(session_id)`**: the session a call runs in. The implicit agent's is the `session_id` as given, as before — the main agent's too. A named agent's is `ag-<10 hex of its id>-<session_id>` (hashed again when that would pass 64 characters), so it is always a valid [[session_shell]] id and never another agent's.
- **`Agent.foreign(session_id)`**: a session id of a named agent's form (`NAMED_SESSION`, `ag-<10 hex>-…`) from the implicit agent. `run_shell`, `reset_session`, `run_batch` and `submit_job` refuse it, so a call that names no agent cannot reach a named agent's shell.

## The main agent: the implicit agent, with a name

Claude Code's main thread has no `agent_id` (its subagents each have one), so the plugin's hook stamps it `_hpcb_agent=""` with the session as root. It stays the implicit agent for its own state — the same shell, busy guard and spend yes as a call with no stamp — so a one-agent session behaves exactly as before, and a call its hook missed (a timeout, an error: the hook fails open) changes nothing there. Its name, `main:<root>`, lets it coordinate a swarm whose workers are the agents of its root (its subagents), as Antigravity's root conversation does. A call with no stamp has no name, so a missed stamp on a swarm call fails closed: a refusal, never another agent's node or spend.

## How the server uses it ([[server]])

- **Sessions:** `run_shell`, `reset_session`, `run_batch` and `submit_job` run in `_agent_session(agent, session_id)`. A reserved id stays as given, so it is still refused. Two agents with the same `session_id` get two shells, and one agent's running task never makes another busy.
- **The spend yes is per agent, on a block:** `ShapeRuntime.confirmed_by` ([[context]]) records the agents (by id) whose `confirm_spend` covers the block. A yes that newly confirms a block sets it to that agent; another agent's own yes to the same block adds itself. `_agent_not_covered` is checked in `_ensure_endpoint_up` (a spend question, nothing set) and under `app.lock` in `_ready_session` (nothing sent). With no agent recorded, the yes is the implicit agent's: a yes set directly, as before agents were told apart.
- **…and on a budget envelope:** `envelope.agents` ([[ledger]]; [[jobs]] `covers`, `add_agent`) records the agents whose yes covers the envelope; one with none recorded is the implicit agent's. Another agent's `submit_job`, `open_campaign` or `run_batch(campaign_id=…)` riding it answers `needs_confirmation` (`envelope_other_agent`), and its own `confirm_spend=True` adds it.
- **A swarm's roles go by `name`** ([[swarm]], [[swarm_nodes]], [[swarm_sched]]): the coordinator in the signed terms, a handle's holder, `open_swarm`'s `one_agent` refusal (a caller with no name), the stop's "as its coordinator" lines.
- **The journal** ([[server]], `HPC_BRIDGE_JOURNAL`) records `agent` {id, root, name} on a call that named one, as the server took it; a one-agent journal line is unchanged.

> [!warning] What Claude Code subagents get now
> With the plugin's hook, each Claude Code subagent is a named agent: its own shell (a fresh cwd and environment) and its own spend yes — a subagent cannot ask the user, so a billed block the main thread confirmed answers it `needs_confirmation` until it gives its own `confirm_spend`. Before, every subagent shared the main thread's shell and yes. Without the hook (the agentic harness's direct registration, a host with no hook) everything is as before.

> [!note] Guard rails, not security (D13)
> The stamp is as honest as the hook. The hook overwrites both keys on every hpc-bridge call, so a value the model typed never survives it; but where no hook runs (the server registered directly, a host without the plugin's hooks), a model could type the keys itself, as it could pass for any agent by name. Roles keep honest agents in their lanes.

## See also
[[swarm]] · [[confirm]] · [[server]] · [[session_shell]] · [[context]] · [[Plugin packaging]] · [[Agent swarms]]
