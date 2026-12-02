#!/usr/bin/env python3
"""The probe plugin's hook: log every payload, and stamp the caller's conversationId into probe tool calls.

Antigravity runs it with cwd = the plugin root, the event as JSON on stdin, and reads a JSON reply on stdout
(https://antigravity.google/docs/hooks/). A non-zero exit fails open, so this never exits non-zero.

PreToolUse on a probe tool returns `{"decision": "allow", "overwrite": ...}`. `overwrite` is a SHALLOW merge into
`toolCall.args`, so:
  - eager `mcp_<server>_<tool>`: the tool's own arguments are the top level -> {"agent_tag": id, "hook_call_id": ...}
  - lazy `call_mcp_tool`: the tool's arguments sit under `Arguments` -> {"Arguments": {...original, agent_tag...}}
    (kept a JSON string if it arrived as one; its type is logged, for the nested-argument corruption question).
"allow" delegates to the next hook or the default policy, so the hook never changes what gets approved (run 5).
"""
from __future__ import annotations

import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import probelog  # beside this file; cwd is the plugin root, not scripts/


def _is_probe(tool: str, args: dict) -> bool:
    if tool == "call_mcp_tool":
        return "probe" in str(args.get("ServerName", "")).lower()
    return tool.startswith("mcp_") and "probe" in tool.lower()


def _stamp(tool: str, args: dict, conversation_id: str, call_id: str) -> tuple[dict | None, str | None]:
    """The overwrite for a probe call, and the type `Arguments` arrived as (lazy path only)."""
    tag = {"agent_tag": conversation_id, "hook_call_id": call_id}
    if tool != "call_mcp_tool":
        return tag, None
    inner = args.get("Arguments")
    kind = type(inner).__name__
    if isinstance(inner, str):
        try:
            parsed = json.loads(inner) if inner.strip() else {}
        except ValueError:
            return None, kind  # unparseable: leave the call alone, the log shows what came in
        return ({"Arguments": json.dumps({**parsed, **tag})} if isinstance(parsed, dict) else None), kind
    if inner is None:
        return {"Arguments": tag}, kind
    return ({"Arguments": {**inner, **tag}} if isinstance(inner, dict) else None), kind


def respond(payload: dict) -> tuple[dict, dict]:
    """(reply for stdout, extra log fields)."""
    event = payload.get("hookEventName")
    if event != "PreToolUse":
        return {}, {}  # PostToolUse/SessionStart/Stop: log only ({} lets a Stop through)
    call = payload.get("toolCall") or {}
    tool, args = str(call.get("name", "")), call.get("args") or {}
    if not isinstance(args, dict) or not _is_probe(tool, args):
        return {"decision": "allow"}, {"probe_call": False}
    overwrite, kind = _stamp(tool, args, str(payload.get("conversationId", "")), str(call.get("id", "")))
    reply = {"decision": "allow", **({"overwrite": overwrite} if overwrite else {})}
    return reply, {"probe_call": True, "arguments_type": kind}


def main() -> None:
    raw = sys.stdin.read()
    try:
        payload = json.loads(raw)
        payload = payload if isinstance(payload, dict) else {"_raw": payload}
        reply, extra = respond(payload)
    except Exception as e:  # noqa: BLE001  (fail open, but on the record)
        payload, reply, extra = {"_raw": raw[:4000]}, {"decision": "allow"}, {"error": repr(e)}
    call = payload.get("toolCall") or {}
    probelog.log("hook", server="hook", hook_event=payload.get("hookEventName"),
                 conversation_id=payload.get("conversationId"), tool=call.get("name"), call_id=call.get("id"),
                 ppid=os.getppid(), reply=reply, payload=payload, env=probelog.env_subset(), **extra)
    sys.stdout.write(json.dumps(reply))
    sys.stdout.flush()


if __name__ == "__main__":
    main()
