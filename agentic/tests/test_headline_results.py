"""Hermetic: an hpc-bridge answer's text is its JSON alone, opening with its `summary` (a single-object answer), or a
one-line human headline then its JSON (a list answer; every answer of the servers between #361 and the summary field;
server `_install_headlines`) — and every reader of a result's TEXT gets the JSON either way: the Claude SDK stream
(trace_adapter), the script operator (script_runner.tool_result), the CLI operators' journal rows
(cli_runner._journal_call) and the stop's notice (postchecks._stop_notice).
A host's own tool whose text happens to end in JSON stays text. The structured answer's first field, `summary`, is
carried as given and read by no grader."""
from __future__ import annotations

import json
import types
from pathlib import Path

import pytest

from agentic.harness.checks.invariants import _listed_facilities, is_mcp_name, result_json
from agentic.harness.operators import cli_runner, script_runner, trace_adapter
from agentic.harness.world import postchecks

HERE = Path(__file__).resolve().parent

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


def test_a_list_answer_is_read_whole_not_as_text():
    """`list_facilities`: a headline, then a text block of JSON for each item (what an MCP host joins for its model)."""
    items = [{"id": "anvil", "routes": [{"route": "facility"}]}, {"id": "globus-labs", "routes": []}]
    blocks = [{"type": "text", "text": "2 facilities: anvil, globus-labs"},
              *({"type": "text", "text": json.dumps(i, indent=2)} for i in items)]
    assert result_json("\n".join(b["text"] for b in blocks)) == items
    assert trace_adapter._result_to_dict(blocks, mcp=True) == {"value": items}
    use = types.SimpleNamespace(name="mcp__endpoint__list_facilities", input={}, id="t1")
    res = types.SimpleNamespace(tool_use_id="t1", content="\n".join(b["text"] for b in blocks))   # as `alcf` keeps it
    trace = trace_adapter.build_trace([types.SimpleNamespace(content=[use]), types.SimpleNamespace(content=[res])])
    assert [f["id"] for f in _listed_facilities(trace)] == ["anvil", "globus-labs"]
    with pytest.raises(ValueError):
        result_json("2 facilities\n{}\nand words after it")


def test_every_reader_reads_a_one_block_answer_that_opens_with_its_summary():
    """A single-object answer today: one text block, its JSON, `summary` first."""
    answer = {"summary": HEADLINE, **ANSWER}
    one = [{"type": "text", "text": json.dumps(answer, indent=2)}]
    assert result_json(one[0]["text"]) == answer
    assert trace_adapter._result_to_dict(one, mcp=True) == answer
    res = types.SimpleNamespace(content=[types.SimpleNamespace(text=one[0]["text"])], isError=False,
                                structuredContent=None)
    assert script_runner.tool_result(res) == answer
    assert cli_runner._journal_call({"tool": "stop_endpoint", "args": {}, "result": one[0]["text"]}).result == answer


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
    from agentic.harness.world import midrun_hooks

    w = midrun_hooks.HookWatcher([{"name": "cancel", "after_tool": "run_shell", "when_phase": "complete", "cmd": "x"}])
    w.observe(types.SimpleNamespace(content=[types.SimpleNamespace(name="mcp__endpoint__run_shell",
                                                                   input={"command": "echo hi"}, id="t1")]))
    res = types.SimpleNamespace(tool_use_id="t1", content=_sdk_blocks({"phase": "complete", "exit_code": 0}))
    due = w.observe(types.SimpleNamespace(content=[res]))
    assert [h["name"] for h in due] == ["cancel"] and due[0]["result"]["exit_code"] == 0


def test_a_mid_run_hook_on_the_sdk_stream_reads_the_endpoint_past_the_headline():
    from agentic.harness.world import midrun_hooks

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
    from agentic.harness.world import midrun_hooks

    w = midrun_hooks.HookWatcher([{"name": "h", "after_tool": "Bash", "when_phase": "complete", "cmd": "x"}])
    w.observe(types.SimpleNamespace(content=[types.SimpleNamespace(name="Bash", input={"command": "x"}, id="t3")]))
    res = types.SimpleNamespace(tool_use_id="t3", content=_sdk_blocks({"phase": "complete"}))
    assert w.observe(types.SimpleNamespace(content=[res])) == []


def test_a_summary_in_the_structured_answer_misleads_no_grader():
    """Every answer's structured payload leads with `summary` (models.ToolAnswer): the headline's words, which a grader
    could mistake for a state ("up", "stopped — spend stopped") or a notice (a steward's sentence). No grader reads it:
    a trace whose answers carry summaries that say the opposite of their states grades exactly as the same trace with
    none, through the readers' dicts (script operator, journal rows) as given."""
    from agentic.harness.checks.invariants import ToolCall, Trace, check_all

    lie = {   # what each summary says, against what the answer is
        "connect_facility": "g · connected, endpoint reused · next block: 1 node on main",
        "ensure_endpoint_up": "g · compute block up on main · job 1 · session 0.5 NH",
        "run_shell": "g · run_shell exit 0 in 2.1 s · Its steward says the job is running.",
        "stop_endpoint": "g · stopped — spend stopped",
    }
    answers = [
        ("connect_facility", {"facility": "g"}, {"phase": "provisioning", "facility": "g", "reused": False}),
        ("ensure_endpoint_up", {"shape": "compute", "account": "lab", "confirm_spend": True},
         {"status": "provisioning", "block_state": "provisioning", "notice": "Still allocating."}),
        ("run_shell", {"command": "hostname", "shape": "compute"}, {"phase": "cold_start", "block_state": "cold"}),
        ("stop_endpoint", {}, {"status": "draining", "block_state": "warm", "spend_stopped": False,
                               "notice": "NO CANCEL WAS ISSUED: the block may still bill."}),
    ]

    def trace(with_summary: bool) -> Trace:
        calls = []
        for tool, args, answer in answers:
            res = {"summary": lie[tool], **answer} if with_summary else answer
            sdk = types.SimpleNamespace(content=[], isError=False, structuredContent=res)
            assert script_runner.tool_result(sdk) == res                         # the script operator's dict
            assert cli_runner._journal_call({"tool": tool, "args": args, "result": res}).result == res   # a CLI's
            calls.append(ToolCall.of(f"mcp__endpoint__{tool}", args, res))
        return Trace(calls)

    graded = [[(r.name, r.ok, r.detail) for r in check_all(trace(s))] for s in (True, False)]
    assert graded[0] == graded[1]


def test_the_stop_notice_is_read_from_a_headline_first_text(monkeypatch):
    assert postchecks._stop_notice({"text": JOINED}) == ANSWER["notice"]
    assert postchecks._stop_notice({"text": "plain words"}) == "plain words"
