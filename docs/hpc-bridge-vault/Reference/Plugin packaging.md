# Plugin packaging

> [!abstract] Role
> How hpc-bridge installs into Claude Code: an MCP stdio server plus the agent-facing skill and command.

## The surfaces

- **`.mcp.json`** — declares the stdio server under the key **`endpoint`** (*not* `hpc-bridge`): Claude Code namespaces a plugin's tools `plugin:<plugin>:<mcpServers-key>`, so an `endpoint` key reads `plugin:hpc-bridge:endpoint` instead of the doubled `plugin:hpc-bridge:hpc-bridge`. `FastMCP("endpoint")` ([[server]]) mirrors the key. Launched as `uv run --directory ${CLAUDE_PLUGIN_ROOT} --extra integration hpc-bridge` — the trailing `hpc-bridge` is the **console script** → `main()`, unchanged by the rename — with `HPC_BRIDGE_USER_DIR=${CLAUDE_PLUGIN_DATA}/globus_compute`.
- **`.claude-plugin/plugin.json`** — plugin manifest (name, description, version).
- **`skills/driving-hpc/SKILL.md`** — the **agent recipe**: how to drive HPC well — `connect_facility` is always the first call (it decides reuse vs discovery vs pre-auth vs login); tell the user what a facility needs from its `routes` before they choose, and choosing a route by what the user wants to do (login-node commands or a stop that cancels — and, with the reach tools on, campaigns, Jobs or swarms → personal; quick compute → facility); relay a `needs_login` link (never a password) or a `needs_preauth` command (never the secret); discover via the login shape; present the partition + budget gate; provision with `confirm_spend`; wait by polling the scheduler through the endpoint; run long work as a foreground task; read `stop_endpoint`'s status honestly; and the **compute-only facilities** section for a facility MEP (no login shape, the terminal NO ACCOUNT, draining-only stop); and **when hpc-bridge itself gets it wrong** (`report_issue`: what is a bug and what is not, a duplicate search first, the whole draft shown, the log excerpt only on the user's yes, posting only on their explicit yes, the text handed over without `gh`). This is where agent *judgment* lives ([[Discovery today]]). The reach tools' guidance (`run_batch`, `submit_job` and its envelope, `open_campaign`, `export_handoff`) is the skill's supporting file **`skills/driving-hpc/reach.md`**, which SKILL.md points to for when those tools are present, so a default session does not carry it ([[reach]] "The guidance"). The wheel force-includes both files into `hpc_bridge/_guidance/` for the MCP resources.
- **`hooks/hooks.json`** — three parts, each registered on its own: the **credential guard** (`hooks/credential-guard.sh`, a PreToolUse command hook on `Bash`, `run_shell` and `login_shell`), the **agent stamp** and the **display mod** (`modules: ["./display.tsx"]`, [[display-mod]]), which draws each hpc-bridge call as its one-line summary in Claude Code's terminal and keeps a dim line above the prompt. A Claude Code without hooks modules registers both command hooks and passes over `modules`.
  - **The agent stamp** (since 2026-12-20; [[agents]]): a PreToolUse command hook on the plugin's own tools only (`mcp__plugin_hpc-bridge_endpoint__.*`: never a server merely called `endpoint`, so the repo's `.mcp.json` run as a project server is not stamped — review round 1), `"${CLAUDE_PLUGIN_ROOT}/hooks/agent-stamp.sh" claude-code`. The launcher runs `hooks/agent_stamp.py` (the standard library only, no import of hpc_bridge; about 40 ms) with the plugin's own Python, the venv uv made for the server (`.venv/bin/python`, `.venv/Scripts/python.exe` on Windows), else a Python `bin/run-with-uv` finds; anything that goes wrong writes nothing and exits 0, so the call goes on unstamped. It writes `_hpcb_agent` (the hook input's `agent_id`, `""` on the main thread) and `_hpcb_root` (its `session_id`) into the call's `updatedInput` (a whole replace: every other argument kept, a value the model typed overwritten); the server takes them off. No `permissionDecision` in any mode but auto; in auto mode `"allow"`, only on a subagent's calls and the main thread's swarm calls (the main thread's others are left alone there), because auto mode refuses a call a hook changed after its review (the probe of 2026-12-20, [[Agent swarms]] §5). One script, one small adapter per harness (Claude Code wired; Codex, Antigravity, Hermes written, not wired). Known, not fixed: no `.gitattributes` pins `hooks/*.sh` to LF, so a CRLF checkout (Windows, `core.autocrlf`) breaks the launcher's shebang; the hook then fails open (the call unstamped), as the credential guard already would.
- **`commands/hpc-connect.md`** — the `/hpc-connect` slash command: leads with `connect_facility` (never a bare `ensure_endpoint_up`, which with no facility bound only answers "No facility connected", [[facility-local]]), lists facilities with what each route needs when none is named (and proposes a route where a facility offers two), and reports a compute-only attach for what it is.

## Install / run

```bash
uv sync --extra dev
uv run pytest -q                 # the test suite
uv run hpc-bridge                # run the MCP server standalone (stdio)
claude --plugin-dir .            # install into Claude Code for local testing
scripts/fresh_user_session.sh    # the same, AS A FRESH USER: scratch token + state dirs, launched outside the repo
                                 #   (--reset = brand-new user again; REGISTRY=<uuid> overrides the built-in registry)
```

> [!note] In-repo development vs an installed plugin
> The repo's `.mcp.json` launches the server with `uv run` (not `uvx`, which served stale builds — see `[tool.uv] cache-keys` in `pyproject.toml`, which lists every non-Python file the package reads too: the catalog's `*.yaml` and the batch row wrapper `row_wrapper.sh`, [[row_engine]]), and `.claude/settings.local.json` (gitignored) may carry the maintainer's env (e.g. `HPC_BRIDGE_SEARCH_INDEX`) that an installed plugin never sees — `scripts/fresh_user_session.sh` deliberately strips such overrides so the built-in defaults are what gets exercised. "No hpc-bridge tools" in a session means a server boot crash (check stderr), not "disabled".

> [!note] The `integration` extra
> Core deps are just `mcp` / `pydantic` / `pyyaml`. `globus-compute-sdk` (and, Linux-only, `globus-compute-endpoint`) live in the optional `integration` extra — unit tests are hermetic and don't need it. `globus_sdk` comes transitively (used for the Search index query and `get_endpoints`).

## See also
[[server]] · [[Configuration]] · [[Discovery today]] · [[New-user testing (clean-session)]] · [[Happy path]]
