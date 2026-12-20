"""hpc-bridge's agent stamp: a harness's pre-tool-call hook that says WHICH agent makes an hpc-bridge tool call.

A harness that runs several agents through one hpc-bridge server (a swarm) must tell the server which agent each call
comes from. Where the harness names none in the request's MCP `_meta`, this hook writes two reserved keys into the
call's arguments: `_hpcb_agent` (the calling agent's own id; "" for the harness's main agent, which has none) and
`_hpcb_root` (the conversation the agents belong to). The server takes them off before anything reads the arguments
(hpc_bridge.agents: no tool's schema has them, no tool receives them). The hook ALWAYS writes both, so a value the
model typed never survives; it keeps every other argument; it touches no other tool. On anything unexpected it writes
nothing and exits 0: the call goes on unstamped, as the one implicit agent.

The standard library only, and no import of hpc_bridge: it runs on every hpc-bridge call, under the plugin's own
Python (hooks/agent-stamp.sh finds it). One adapter per harness — where it finds the ids, and how it answers:

- `claude-code` (wired in hooks/hooks.json): stdin has `tool_name`, `tool_input`, `session_id` and, in a subagent
  only, `agent_id`; the answer's `updatedInput` replaces the arguments whole. The plugin's own tools only
  (`mcp__plugin_hpc-bridge_endpoint__…`): the repo's `.mcp.json` run as a project server is not stamped.
- `codex`: as Claude Code, for the server name the docs give it. (Codex also names its agents in `_meta`, which the
  server reads first.) Not wired.
- `antigravity`: stdin has `conversationId`, `rootConversationId` and `toolCall` {id, name, args}; the answer's
  `overwrite` is a shallow merge into the arguments, which on the lazy `call_mcp_tool` path sit under `Arguments`
  (a dict, or a JSON string kept a string). Not wired: Antigravity names its agents in `_meta`.
- `hermes`: a plugin's `pre_tool_call` payload (`tool_name`, `args`, `task_id`, `session_id`); the answer
  `{"action": "modify", "args": …}`. Not wired.

Usage: `agent_stamp.py [claude-code|codex|antigravity|hermes] < event.json`.
"""
from __future__ import annotations

import json
import re
import sys
from typing import Any

AGENT, ROOT = "_hpcb_agent", "_hpcb_root"
# hpc-bridge's tools (tests/test_agent_identity.py pins this against the server's own list, reach on)
TOOLS = frozenset({
    "ensure_endpoint_up", "authenticate", "complete_login", "complete_preauth", "list_facilities", "connect_facility",
    "stop_endpoint", "teardown_endpoint", "login_shell", "run_shell", "poll_task", "reset_session", "status", "cancel",
    "report_issue", "run_batch", "submit_job", "export_handoff", "open_campaign", "open_swarm", "assign_node",
})
# hpc-bridge's server as each harness spells it: Claude Code's plugin server (`plugin_<plugin>_<server>`) only — never
# the bare `.mcp.json` key `endpoint`, which an unrelated server may also be called —, Antigravity's plugin form
# (`<plugin>_<server>`), and the name the docs give other hosts
CLAUDE_CODE_SERVER = "plugin_hpc-bridge_endpoint"
SERVERS = frozenset({CLAUDE_CODE_SERVER, "hpc-bridge_endpoint", "hpc-bridge", "hpc_bridge"})
_DOUBLE = re.compile(r"^mcp__(.+)__([a-z][a-z_]*)$")   # mcp__<server>__<tool>: a tool's name has no "__"
_PREFIX = "mcp_"                                       # mcp_<server>_<tool>: Antigravity's eager tools, Hermes'


def tool_of(name: Any) -> str | None:
    """hpc-bridge's own name for the tool a harness calls `name` (`run_shell`), or None: not one of hpc-bridge's."""
    if not isinstance(name, str):
        return None
    if m := _DOUBLE.match(name):
        return m.group(2) if m.group(1) in SERVERS and m.group(2) in TOOLS else None
    if name.startswith(_PREFIX) and not name.startswith("mcp__"):
        rest = name[len(_PREFIX):]
        for s in SERVERS:
            if rest.startswith(f"{s}_") and rest[len(s) + 1:] in TOOLS:
                return rest[len(s) + 1:]
    return None


def ours(name: Any) -> bool:
    return tool_of(name) is not None


def _id(v: Any) -> str:
    return v if isinstance(v, str) else ""


def stamp(agent: Any, root: Any) -> dict[str, str]:
    """The two keys, always both: an agent with no id of its own (the main agent) is ""."""
    return {AGENT: _id(agent), ROOT: _id(root)}


# ---- the adapters: the hook's input → its answer, or None (the call goes on as it is) ----------------------------

def _swarm_call(tool: str | None, args: dict[str, Any]) -> bool:
    """A coordinator's call: open_swarm, assign_node, or a status or cancel of a swarm (`swm-…`) or a node (`hnd-…`)."""
    if tool in ("open_swarm", "assign_node"):
        return True
    return tool in ("status", "cancel") and str(args.get("id") or "").startswith(("swm-", "hnd-"))


def claude_code(event: dict[str, Any], servers: frozenset[str] = frozenset({CLAUDE_CODE_SERVER})
                ) -> dict[str, Any] | None:
    """Claude Code's own tool names only (`servers`: the plugin's server). Its permission path decides what the answer
    carries (the live probe of 2026-12-20, 2.1.352):

    - In every mode but auto, no permissionDecision: the rewrite applies, and the user's own rules and prompts decide
      the call as before.
    - In auto mode, a call whose input a hook changed is refused unreviewed ("a hook changed this call's input after
      auto mode reviewed it"), and the model's retry of that exact input runs with the hook's rewrite dropped — so
      there the stamp is sent with "allow" (deny and ask rules still apply), and only where it matters: every call of a
      subagent (it has its own id), and the main agent's swarm calls (`_swarm_call`). The main agent's other calls are
      left alone in auto mode — unstamped it is the same implicit agent, and the auto-mode review still sees them —
      so a one-agent session's permission path does not change in any mode. One such call that carries a reserved key
      the model typed is refused, as no stamp overwrites it there."""
    name = event.get("tool_name")
    tool, args = tool_of(name), event.get("tool_input")
    if tool is None or not isinstance(args, dict) or not any(str(name).startswith(f"mcp__{s}__") for s in servers):
        return None
    agent = _id(event.get("agent_id"))
    auto = event.get("permission_mode") == "auto"
    if auto and not agent and not _swarm_call(tool, args):
        if AGENT in args or ROOT in args:
            return {"hookSpecificOutput": {
                "hookEventName": "PreToolUse", "permissionDecision": "deny",
                "permissionDecisionReason": f"{AGENT} and {ROOT} are hpc-bridge's own: call the tool again without "
                                            "them."}}
        return None
    out: dict[str, Any] = {"hookEventName": "PreToolUse",
                           "updatedInput": {**args, **stamp(agent, event.get("session_id"))}}
    if auto:
        out["permissionDecision"] = "allow"
    return {"hookSpecificOutput": out}


def codex(event: dict[str, Any]) -> dict[str, Any] | None:
    """As Claude Code, for the server name the docs give Codex (`codex mcp add hpc-bridge`)."""
    return claude_code(event, frozenset({"hpc-bridge", "hpc_bridge"}))


def antigravity(event: dict[str, Any]) -> dict[str, Any] | None:
    call = event.get("toolCall")
    if event.get("hookEventName") != "PreToolUse" or not isinstance(call, dict):
        return None
    name, args = call.get("name"), call.get("args")
    if not isinstance(args, dict):
        return None
    keys = stamp(event.get("conversationId"), event.get("rootConversationId"))
    if name == "call_mcp_tool":   # the lazy path: the tool's own arguments sit under `Arguments`
        if args.get("ServerName") not in SERVERS or args.get("ToolName") not in TOOLS:
            return None
        inner = args.get("Arguments")
        if isinstance(inner, str):
            parsed = json.loads(inner) if inner.strip() else {}
            if not isinstance(parsed, dict):
                return None
            return {"decision": "allow", "overwrite": {"Arguments": json.dumps({**parsed, **keys})}}
        if inner is not None and not isinstance(inner, dict):
            return None
        return {"decision": "allow", "overwrite": {"Arguments": {**(inner or {}), **keys}}}
    if not ours(name):
        return None
    return {"decision": "allow", "overwrite": keys}   # "allow" hands the call on to the next hook or the policy


def hermes(event: dict[str, Any]) -> dict[str, Any] | None:
    args = event.get("args")
    if not ours(event.get("tool_name")) or not isinstance(args, dict):
        return None
    return {"action": "modify",
            "args": {**args, **stamp(event.get("task_id"), event.get("session_id") or event.get("conversation_id"))}}


ADAPTERS = {"claude-code": claude_code, "codex": codex, "antigravity": antigravity, "hermes": hermes}


def answer(raw: str, harness: str = "claude-code") -> str:
    """The hook's whole stdout for `raw` (its stdin): the answer's JSON, or "" — never raises."""
    try:
        event = json.loads(raw)
        got = ADAPTERS[harness](event) if isinstance(event, dict) else None
        return json.dumps(got) if got is not None else ""
    except Exception:  # noqa: BLE001 - a stamp is never a reason a call fails: unstamped, it is the implicit agent
        return ""


def main(argv: list[str]) -> int:
    harness = argv[1] if len(argv) > 1 else "claude-code"
    try:
        raw = sys.stdin.read()
    except Exception:  # noqa: BLE001
        return 0
    out = answer(raw, harness)
    if out:
        sys.stdout.write(out)
        sys.stdout.flush()
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
