# agents.py

> [!abstract] Role
> Who is calling. hpc-bridge serves one agent; when a harness runs several agents through one server process, it names each in the request's own MCP `_meta`, and this module reads that name. The server keys each agent's shell, busy guard and spend yes on it. A client that sends no per-agent `_meta` (Claude Code) is the one **implicit** agent, and nothing changes for it. Swarm phase 2 ([[Agent swarms]] §5).

## What it does

- **`resolve(ctx)`** (`:59`) → `Agent(id, root)` (`:25`). It reads `ctx.request_context.meta`, the MCP SDK's `RequestParams.Meta` for the call. A key beyond the spec's lands in `model_extra` (mcp 1.30: `shared/session.py:367` keeps the request's `_meta`, `lowlevel/server.py:760` puts it on the `RequestContext`, `types.py:62` allows extra keys). The per-agent id comes from `AGENT_META_KEYS` (`:19`) and the swarm's id from `SWARM_META_KEYS` (`:20`). These two constants are the only place a harness's key is named; no tool's name, schema or description names one. With no `_meta`, no key, or no request at all, the answer is `IMPLICIT` (`id ""`). It never raises.
- **`Agent.session(session_id)`**: the session a call runs in. The implicit agent's is the `session_id` as given, as before. A named agent's is `ag-<10 hex of its id>-<session_id>` (hashed again when that would pass 64 characters), so it is always a valid [[session_shell]] id and never another agent's.
- **`Agent.foreign(session_id)`**: a session id of a named agent's form (`NAMED_SESSION`, `ag-<10 hex>-…`) from the implicit agent. `run_shell`, `reset_session`, `run_batch` and `submit_job` refuse it, so a call with no `_meta` cannot reach a named agent's shell.

## How the server uses it ([[server]])

- **Sessions:** `run_shell`, `reset_session`, `run_batch` and `submit_job` run in `_agent_session(agent, session_id)`. A reserved id stays as given, so it is still refused. Two agents with the same `session_id` get two shells, and one agent's running task never makes another busy.
- **The spend yes is per agent, on a block:** `ShapeRuntime.confirmed_by` ([[context]]) records the agents whose `confirm_spend` covers the block. A yes that newly confirms a block sets it to that agent; another agent's own yes to the same block adds itself. `_agent_not_covered` is checked in `_ensure_endpoint_up` (a spend question, nothing set) and under `app.lock` in `_ready_session` (nothing sent). With no agent recorded, the yes is the implicit agent's: a yes set directly, as before agents were told apart.
- **…and on a budget envelope:** `envelope.agents` ([[ledger]]; [[jobs]] `covers`, `add_agent`) records the agents whose yes covers the envelope; one with none recorded is the implicit agent's. Another agent's `submit_job`, `open_campaign` or `run_batch(campaign_id=…)` riding it answers `needs_confirmation` (`envelope_other_agent`), and its own `confirm_spend=True` adds it.

> [!warning] A harness with no per-agent `_meta` is one agent
> Claude Code's subagents sharing one server all resolve to `IMPLICIT`: they share the default session and one spend yes, as today. An explicit `agent_id` argument may come back if a harness needs it (cut at the phase-2 checkpoint: no new knob on any existing tool).

## See also
[[swarm]] · [[confirm]] · [[server]] · [[session_shell]] · [[context]] · [[Agent swarms]]
