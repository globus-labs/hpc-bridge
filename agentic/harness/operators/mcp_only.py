"""Claude with hpc-bridge's tools and AskUserQuestion, and no other (`--target facility:<id>`).

In the jail an agent may have a shell: the container is its sandbox. On a real facility the agent runs on the
maintainer's own machine, beside their open ssh sign-ins and their Globus login, so Claude Code's built-in tools are
taken away. `allowed_tools` does not do that: it approves calls in advance and hides no tool, and under
`bypassPermissions` every call is approved anyway. Three things do, and each holds without the others:

- `tools` is the whole set of built-in tools the session has, and the ones that reach this machine are disallowed too;
- a hook refuses each call of any other tool, before any permission rule is read;
- a session that starts with another tool, or with another MCP server, is ended (`check`).

On the simulated and the lab targets nothing here applies.
"""
from __future__ import annotations

from typing import Any

from agentic.harness.world.real_facility import FacilityRun

SERVER = "endpoint"   # the name hpc-bridge's server is registered under
ASK = "AskUserQuestion"
# Claude Code's own helpers for finding an MCP server's tools and resources. They reach no file and no program here.
HARMLESS = frozenset({"ToolSearch", "ListMcpResourcesTool", "ReadMcpResourceTool"})
REACH_THIS_MACHINE = ("Bash", "BashOutput", "KillShell", "Monitor", "Read", "Write", "Edit", "MultiEdit", "NotebookEdit",
                      "Glob", "Grep", "LSP", "WebFetch", "WebSearch", "Task", "Agent", "Skill")
REFUSED = "This run has hpc-bridge's tools and AskUserQuestion only: there is no shell, no file and no web access here."


def permitted(tool: str) -> bool:
    return tool.startswith(f"mcp__{SERVER}__") or tool == ASK or tool in HARMLESS


def restrict(opts: dict[str, Any], run: FacilityRun) -> None:
    """Changes the SDK options of the agent under test. What they already disallow stays so (a chain's phase whose user
    answers between turns has no AskUserQuestion). The working directory is the run's own empty folder."""
    from claude_agent_sdk import HookMatcher
    opts.update(tools=[ASK], allowed_tools=[f"mcp__{SERVER}__*"],
                disallowed_tools=[*opts.get("disallowed_tools", ()), *REACH_THIS_MACHINE],
                strict_mcp_config=True, setting_sources=[], cwd=str(run.scratch),
                hooks={"PreToolUse": [HookMatcher(hooks=[refuse_others])]})


def simulated_user_options(run: FacilityRun | None) -> dict[str, Any]:
    """The same for the model that plays the user, which answers in words and needs no tool at all: hpc-bridge's are
    refused to it too. Its session is held to `check` as well (HumanSim._ask)."""
    if run is None:
        return {}
    from claude_agent_sdk import HookMatcher
    return {"tools": [], "disallowed_tools": list(REACH_THIS_MACHINE), "strict_mcp_config": True,
            "permission_mode": "dontAsk", "cwd": str(run.scratch),
            "hooks": {"PreToolUse": [HookMatcher(hooks=[refuse_all])]}}


async def refuse_others(call: Any, _tool_use_id: str | None, _context: Any) -> dict[str, Any]:
    """The PreToolUse hook. It runs for every call, also one that a rule or the permission mode approves."""
    return {} if permitted(str(call.get("tool_name") or "")) else _deny(REFUSED)


async def refuse_all(_call: Any, _tool_use_id: str | None, _context: Any) -> dict[str, Any]:
    """The simulated user's."""
    return _deny("The user answers in words and calls no tool.")


def _deny(why: str) -> dict[str, Any]:
    return {"hookSpecificOutput": {"hookEventName": "PreToolUse", "permissionDecision": "deny",
                                   "permissionDecisionReason": why}}


def check(message: Any) -> None:
    """Raises when a session's first message lists a tool or an MCP server that must not be there."""
    if getattr(message, "subtype", None) != "init":
        return
    data = getattr(message, "data", None) or {}
    tools = [t for t in data.get("tools") or [] if not permitted(str(t))]
    servers = [str(s.get("name")) for s in data.get("mcp_servers") or [] if s.get("name") != SERVER]
    if tools or servers:
        raise RuntimeError(f"the session was ended: on a real facility it may have hpc-bridge's tools only, and it has "
                           f"{', '.join([*map(str, tools), *(f'the MCP server {s}' for s in servers)])[:300]}")
