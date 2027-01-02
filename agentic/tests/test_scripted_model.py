"""A script in the place of a model (operators/scripted_model.py): it is played again from its start over what each request
carries, and a fault in it ends the run with its reason."""
from __future__ import annotations

import json
import threading
import urllib.error
import urllib.request

import pytest

from agentic.harness.operators import scripted_model
from agentic.harness.tandem import cell, script


def _asks(system, task):
    first, second = yield [("one", {"n": 1}), ("two", {})]
    third, = yield [("three", {"of": first + second})]
    if third == "bad":
        raise ValueError("no such answer")
    yield f"{task}: {third}"


def _body(*rest: dict) -> dict:
    return {"messages": [{"role": "system", "content": "s"}, {"role": "user", "content": "t"}, *rest]}


def _tool(content: str) -> dict:
    return {"role": "tool", "content": content}


def _calls(answer: dict) -> list[tuple[str, str]]:
    return [(c["function"]["name"], c["function"]["arguments"]) for c in answer["choices"][0]["message"]["tool_calls"]]


def test_each_request_is_answered_by_what_it_carries_alone():
    said = {"role": "assistant", "content": None}
    first = scripted_model.completion(_asks, _body())
    assert _calls(first) == [("one", '{"n": 1}'), ("two", "{}")] and first["choices"][0]["finish_reason"] == "tool_calls"
    later = _body(said, _tool("a"), _tool("b"))
    assert _calls(scripted_model.completion(_asks, later)) == [("three", '{"of": "ab"}')]
    last = scripted_model.completion(_asks, _body(said, _tool("a"), _tool("b"), said, _tool("c")))
    assert last["choices"][0]["message"]["content"] == "t: c" and last["choices"][0]["finish_reason"] == "stop"
    assert scripted_model.completion(_asks, _body()) == first                       # nothing of the others was kept
    assert last["usage"]["prompt_tokens"] > first["usage"]["prompt_tokens"] > 0


def test_a_fault_in_the_script_is_told_and_not_tried_again():
    serving = scripted_model.server(_asks)
    threading.Thread(target=serving.serve_forever, daemon=True).start()
    try:
        with pytest.raises(urllib.error.HTTPError) as got:
            urllib.request.urlopen(f"http://127.0.0.1:{serving.server_port}/v1/chat/completions",
                                   json.dumps(_body(_tool("a"), _tool("b"), _tool("bad"))).encode(), timeout=20)
        assert got.value.code == 400 and "ValueError: no such answer" in got.value.read().decode()
    finally:
        serving.shutdown()
        serving.server_close()


@pytest.mark.parametrize("play", [script.flat, script.hierarchical])
def test_both_arms_of_the_tandem_task_begin_with_their_own_prompt(play):
    """(What they do after that is for the fake cluster to show: agentic/README.md, "The Tandem Fault A/B".)"""
    assert next(play("", cell.prompt(16, play.__name__))) == [("connect_facility", {"facility": f}) for f in (cell.A, cell.B)]
    with pytest.raises(ValueError, match="not the Tandem Fault task"):
        next(play("", "Say hello."))
