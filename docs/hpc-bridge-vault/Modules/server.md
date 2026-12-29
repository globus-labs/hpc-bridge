# server.py

> [!abstract] Role
> hpc-bridge on MCP: the FastMCP app, its lifespan (`Core.start` … `Core.close`), the tools' names, descriptions and schemas, and what wraps an answer on its way out. Each tool resolves who calls and passes the call to [[core]]; no tool's behaviour is here (`tests/test_core.py` holds it).

## Where a tool's work is

| Tools | Module |
|---|---|
| `list_facilities`, `complete_preauth`, `run_batch`, `status`, `cancel`, `submit_job`, `open_campaign`, `wait_for`, `node_telemetry`, `report_issue` | [[core]], over [[work_queue]], [[sched_jobs]], [[waits]], [[telemetry_view]], [[issue_report]] |
| `authenticate`, `complete_login` | [[login_gate]] |
| `connect_facility` | [[connect]] |
| `ensure_endpoint_up` | [[bring_up]] |
| `run_shell`, `poll_task`, `reset_session`, `login_shell` | [[commands]] |
| `stop_endpoint`, `teardown_endpoint` | [[stopping]] |
| `transfer_file` | [[transfer]] |
| `open_swarm`, `assign_node` | [[swarm]], [[swarm_nodes]] |

What each tool takes and answers: [[The MCP tools]].

## One server, two ways to own the session

`build_server(shared=None)` makes the FastMCP server, and `mcp = build_server()` is the console script's.
- **Alone** (stdio, the default): a connection starts a session (`lifespan`: `Core.start`), and its end closes it.
- **On a shared session** (`build_server(core, reach=, envelope_max=)`): the caller starts and closes the `Core`. A connection only makes a client of it, and lets go of that client when the host goes (`_connection_to`; [[core]] `new_client`, `release_client`). The SDK enters a server's lifespan once per connection, so one server serves several clients. `reach` and `envelope_max` without a shared session are refused: a session of its own takes them from the environment. Nothing starts one this way yet: it is the seam for a local daemon (Wave 3C-3).

A tool, and what wraps its answer, reads the session from its own request (`_core`, `_call`): with a shared session that is the connection's client view.

## `facility=`

Every tool that works on a facility takes an optional `facility` (`_OnFacility`: one description, shared, so every schema says the same). Left out, the call is for the facility its agent connected last, so a session with one facility never needs it. A name that is not connected is a tool error that says what is connected. `status` and `report_issue` had a `facility` of their own before, with their own meaning, and keep it; `node_telemetry`'s is a filter too, and an id it is given never picks the facility (an answer that did would tell a swarm's worker that the id exists). See [[Several facilities at once]].

## The tool surface

**The tool surface is registered in one place**, `_register_tools(server, reach=…)` at the end of the module, from `REACH` (`config.reach()`, read once at import: the server's start). Its `tool(fn)` gives every tool its plain-English title, on the tool and in its annotations (`TOOL_TITLES`, from `tool_titles.py`, a leaf that the report's scrubber reads without importing the server; `_shown`: MCP's display order is `title`, `annotations.title`, the name), with the hints six of them carry (`_HINTS`: `list_facilities`, `poll_task`, `node_telemetry` and `wait_for` read-only, `teardown_endpoint` destructive, `report_issue` closed-world and not destructive, `_LOCAL_DRAFT`) and no other. Its description is the function's docstring through `inspect.cleandoc`: before Python 3.13 a docstring keeps its indentation, which every host read on every line (~550 tokens over the default tools; the token audit of 2026-12-16). The REPL tools are always there, and so is `report_issue` (a bug report for hpc-bridge itself, drafted and never posted: [[issue_report]], built from the session by `_report_setting`), and so are the two that only read ([[telemetry_view]] `node_telemetry`, [[waits]] `wait_for`), and so are the tools that manage reach work: `status`, `cancel`, and the stop's and the teardown's `jobs`/`campaigns`/`swarms` answers. The tools that start it (`run_batch`, `submit_job`, `open_campaign`, `open_swarm`, `assign_node`) are there only with reach on. So is their guidance as a resource: `hpcbridge://guidance/reach` (`_reach_guidance`, the skill's `reach.md` read verbatim beside whichever SKILL.md `_skill_path` found), next to the always-registered `hpcbridge://guidance/operations` (SKILL.md; [[reach]] "The guidance"). `run_shell` alone comes in two forms: `run_shell` (no `confirm_spend`, no `node`) and `run_shell_reach` (as before; its description is `run_shell`'s docstring followed by `_RUN_SHELL_REACH_DOC`). With reach off, `_refuse_reach_starts` wraps the tool manager's `call_tool`: a call of a starting tool, or a `run_shell` that passes `node` or `confirm_spend` (any value but the default), raises a `ToolError` naming `HPC_BRIDGE_REACH=1`, and nothing runs. The journal (`_install_journal`) wraps it after, so a refused call is journalled. **Every successful answer leads with a headline** ([[display]]): `_register_tools` ends with `_install_headlines`, which wraps the tool manager's `call_tool` too (after the refusals, before the journal): the tool runs unconverted, `display.headline` is built from the model it returned and the call (`_call_of`: the bound facility's key, the shape when it is one of the server's own, the call's time), a copy of the model gets it as its first field, `summary` ([[models]] `ToolAnswer`: the one place it is filled, as `_fills_spend` fills the spend), and FastMCP's own conversion makes the content and the structured payload from that copy. The line is said once: a single-object answer's content is its JSON alone, which opens with `summary` (the same answer as `structuredContent`, which is otherwise unchanged — so a host that renders either shows the line first); `list_facilities`' list, which has no `summary`, gets it as a text block before its blocks; error results are unchanged; and the journal records the structured payload, `summary` included. After the headlines, `_install_recent` keeps each call's outcome with the client that made it for a bug report (`issue_report.remember` into `AppCtx.recent_calls`: the tool, the answer's `summary` and `notice`, or that it raised). **Outermost, `_install_agent_stamp`** (installed last, after the journal; since 2026-12-20): it takes the agent stamp's reserved keys (`_hpcb_agent`, `_hpcb_root`, which a harness hook writes to say which agent calls) off the arguments before the journal, the refusals, a headline or FastMCP's validation see them, and carries them to `agents.resolve` for the call ([[agents]]); the journal records the agent a call named (`agent`: id, root, name), and a call that named none as before. Each answer model's fields are ordered so its first four are what a person needs, scalars ([[display]] "Which fields lead"). The reach-off stop and teardown name open reach work after their answer ([[reach]] `with_open_work`). Tests build their own server with `_register_tools(FastMCP(...), reach=False)`; the unit tier's `server.mcp` starts with reach on (conftest).

**Progress that says what a long call is doing.** `_heartbeat(ctx, work, label, state=)` sends an MCP progress notification every `_HEARTBEAT_S` (15 s: Pi restarts its 60 s per-request timer on one) while a call runs, and never fails it. Its message is `<label>: <words>`, the words from `state` (given the call's seconds so far; `_beat_words`), else "still working (N s)" as before. `_block_words(app, shape, t)` reads what this process holds, never the network: a Globus sign-in waiting in the browser (`LoginFlow.status`), the endpoint being set up over SSH (no endpoint id yet), the login node coming up, the compute block's nodes being allocated ("allocating nodes on 'debug' — 3 min", timed from the block's first cold poll, `Block.cold_since`) or its start once confirmed; nothing once it is up. `ensure_endpoint_up` passes it for its shape and `connect_facility` for the login shape; `run_shell` and `reset_session` pass `_command_words` (the block's words, else "command running — 45 s" while a command of the shape is out); `poll_task`, `login_shell`, `stop_endpoint` and `teardown_endpoint` say the one thing they do (`_doing`: "releasing the block — 1 min"). The other tools keep the plain words.

## What server.py no longer holds

It held everything at first (2,276 lines), then the orchestration (after the 2026-09 split), and since consolidation Stage 7 only the MCP side. It still re-exports the names tests and scripts import (`from hpc_bridge.server import AppCtx`). A test that patches one patches the owning module, never `server`.

## See also
[[core]] · [[The MCP tools]] · [[display]] · [[agents]] · [[reach]] · [[Two-channel architecture]] · [[Plugin packaging]]
