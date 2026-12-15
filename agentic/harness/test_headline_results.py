"""Hermetic: every successful hpc-bridge answer is two text blocks — a one-line human headline, then the answer's JSON
(server `_install_headlines`) — and every reader of a result's TEXT still gets the JSON: the Claude SDK stream and
transcript (trace_adapter, claude_transcript), the script operator (script_runner.tool_result), the CLI operators'
journal rows (cli_runner._journal_call), hermes' state.db (hermes_trace) and the stop's notice (run._stop_notice).
A host's own tool whose text happens to end in JSON stays text."""
from __future__ import annotations

import json
import sys
import types
from pathlib import Path

import pytest

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

import claude_transcript  # noqa: E402
import cli_runner  # noqa: E402
import hermes_trace  # noqa: E402
import script_runner  # noqa: E402
import trace_adapter  # noqa: E402
from invariants import is_mcp_name, result_json  # noqa: E402

ANSWER = {"status": "draining", "block_state": "warm", "spend_stopped": False,
          "notice": "NO CANCEL WAS ISSUED: cancelled: 1.pbsserver"}
HEADLINE = "fake-pbs-mep · stop: draining — a block may still bill · job 1.pbsserver"
BLOCKS = [{"type": "text", "text": HEADLINE}, {"type": "text", "text": json.dumps(ANSWER, indent=2)}]
JOINED = HEADLINE + "\n" + json.dumps(ANSWER, indent=2)


def test_result_json_reads_past_the_headline_and_still_reads_plain_json():
    assert result_json(JOINED) == ANSWER
    assert result_json(json.dumps(ANSWER)) == ANSWER          # an answer from before the headline
    with pytest.raises(ValueError):
        result_json("just words")
    with pytest.raises(ValueError):
        result_json("a headline\nand no JSON after it")


def test_an_mcp_name_is_told_from_a_hosts_own():
    assert is_mcp_name("mcp__endpoint__stop_endpoint") and is_mcp_name("plugin:hpc-bridge:endpoint:run_shell")
    assert not is_mcp_name("Bash") and not is_mcp_name("AskUserQuestion")


def test_the_sdk_stream_pairs_a_headline_first_result_with_its_call():
    use = types.SimpleNamespace(name="mcp__endpoint__stop_endpoint", input={}, id="t1")
    res = types.SimpleNamespace(tool_use_id="t1", content=[types.SimpleNamespace(text=b["text"]) for b in BLOCKS])
    msgs = [types.SimpleNamespace(content=[use]), types.SimpleNamespace(content=[res])]
    trace = trace_adapter.build_trace(msgs)
    assert trace.calls[0].result == ANSWER


def test_a_hosts_own_tool_text_that_ends_in_json_stays_text():
    assert trace_adapter._result_to_dict(JOINED) == {"text": JOINED}             # Bash, say
    assert trace_adapter._result_to_dict(JOINED, mcp=True) == ANSWER
    assert trace_adapter._result_to_dict(BLOCKS, mcp=True) == ANSWER


def test_the_claude_transcript_reads_a_headline_first_result():
    lines = [{"type": "assistant", "message": {"content": [
                 {"type": "tool_use", "id": "t1", "name": "mcp__plugin_hpc-bridge_endpoint__stop_endpoint",
                  "input": {}}]}},
             {"type": "user", "message": {"content": [{"type": "tool_result", "tool_use_id": "t1",
                                                       "content": BLOCKS}]}}]
    trace = claude_transcript.trace_from_transcript(lines)
    assert trace.calls[0].result == ANSWER


def test_the_script_operator_reads_the_json_when_no_structured_content_came():
    res = types.SimpleNamespace(content=[types.SimpleNamespace(text=b["text"]) for b in BLOCKS], isError=False,
                                structuredContent=None)
    assert script_runner.tool_result(res) == ANSWER


def test_a_journal_row_holding_text_is_read_past_its_headline():
    call = cli_runner._journal_call({"tool": "stop_endpoint", "args": {}, "result": JOINED})
    assert call.result == ANSWER


def _sdk_blocks(answer: dict) -> list:
    return [types.SimpleNamespace(type="text", text="polaris · run_shell exit 0 in 2.1 s"),
            types.SimpleNamespace(type="text", text=json.dumps(answer, indent=2))]


def test_a_mid_run_hook_on_the_sdk_stream_fires_on_a_headline_first_phase():
    """midrun_hooks.HookWatcher.observe (the SDK operator's hook feed, runner.py): `when_phase` reads the answer."""
    import midrun_hooks

    w = midrun_hooks.HookWatcher([{"name": "cancel", "after_tool": "run_shell", "when_phase": "complete", "cmd": "x"}])
    w.observe(types.SimpleNamespace(content=[types.SimpleNamespace(name="mcp__endpoint__run_shell",
                                                                   input={"command": "echo hi"}, id="t1")]))
    res = types.SimpleNamespace(tool_use_id="t1", content=_sdk_blocks({"phase": "complete", "exit_code": 0}))
    due = w.observe(types.SimpleNamespace(content=[res]))
    assert [h["name"] for h in due] == ["cancel"] and due[0]["result"]["exit_code"] == 0


def test_a_mid_run_hook_on_the_sdk_stream_reads_the_endpoint_past_the_headline():
    import midrun_hooks

    w = midrun_hooks.HookWatcher([{"name": "rev", "after_tool": "ensure_endpoint_up", "when_endpoint": True,
                                   "cmd": "x"}])
    w.observe(types.SimpleNamespace(content=[types.SimpleNamespace(name="mcp__endpoint__ensure_endpoint_up",
                                                                   input={"confirm_spend": True}, id="t2")]))
    res = types.SimpleNamespace(tool_use_id="t2",
                                content=_sdk_blocks({"status": "provisioning", "endpoint_id": "eid-1"}))
    due = w.observe(types.SimpleNamespace(content=[res]))
    assert [h["name"] for h in due] == ["rev"] and w.endpoint_ids == ["eid-1"]


def test_a_mid_run_hook_reads_a_hosts_own_tool_as_text():
    """A host's own tool (Bash) whose output ends in JSON stays text for the hooks too."""
    import midrun_hooks

    w = midrun_hooks.HookWatcher([{"name": "h", "after_tool": "Bash", "when_phase": "complete", "cmd": "x"}])
    w.observe(types.SimpleNamespace(content=[types.SimpleNamespace(name="Bash", input={"command": "x"}, id="t3")]))
    res = types.SimpleNamespace(tool_use_id="t3", content=_sdk_blocks({"phase": "complete"}))
    assert w.observe(types.SimpleNamespace(content=[res])) == []


def test_hermes_reads_past_the_headline():
    wrapped = f'<untrusted_tool_result source="hpc-bridge">{JOINED}</untrusted_tool_result>'
    assert hermes_trace.result_to_dict(wrapped) == ANSWER


def test_the_stop_notice_is_read_from_a_headline_first_text(monkeypatch):
    stub = types.ModuleType("claude_agent_sdk")   # run imports runner, which imports the agent SDK only the jail has
    for name in ("ClaudeAgentOptions", "PermissionResultAllow", "PermissionResultDeny", "AssistantMessage", "UserMessage",
                 "ResultMessage", "SystemMessage", "ToolUseBlock", "ToolResultBlock", "TextBlock", "HookMatcher",
                 "ClaudeSDKClient"):
        setattr(stub, name, type(name, (), {}))
    stub.query = lambda *a, **k: None
    monkeypatch.setitem(sys.modules, "claude_agent_sdk", stub)
    for m in ("runner", "run"):
        monkeypatch.delitem(sys.modules, m, raising=False)
    import run

    assert run._stop_notice({"text": JOINED}) == ANSWER["notice"]
    assert run._stop_notice({"text": "plain words"}) == "plain words"
