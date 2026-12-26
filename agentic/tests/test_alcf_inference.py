"""Hermetic: the ALCF inference wrapper's config parsing, list-endpoints parsing, and secret hygiene; `chat` and
`json_reply` against a stand-in endpoint on this machine (`_support.fake_alcf`). No network, no token: the vendored
auth helper is never called."""
from __future__ import annotations

import asyncio
import contextlib
import io
import json
import threading
import time
import traceback
from pathlib import Path

import pytest

from agentic.harness import infra
from agentic.harness.operators import alcf_inference as a
from agentic.tests._support import completion, fake_alcf

HERE = Path(__file__).resolve().parent

BASE = "https://inference-api.alcf.anl.gov/resource_server/sophia/vllm/v1"
BEARER = "made-up-bearer-value"
ASK = [{"role": "user", "content": "which queue?"}]
JSON_MODE = {"type": "json_object"}
COLD = (503, {"error": {"message": "the model is online but not ready"}})


def test_base_url_requires_config(monkeypatch):
    monkeypatch.delenv(a.BASE_URL_ENV, raising=False)
    with pytest.raises(RuntimeError, match=a.BASE_URL_ENV):
        a.base_url()
    monkeypatch.setenv(a.BASE_URL_ENV, BASE + "/")  # trailing slash tolerated
    assert a.base_url() == BASE


def test_endpoints_url_derivation(monkeypatch):
    monkeypatch.setenv(a.BASE_URL_ENV, BASE)
    url, cluster, framework = a._endpoints_url_and_path()
    assert url == "https://inference-api.alcf.anl.gov/resource_server/list-endpoints"
    assert cluster == "sophia" and framework == "vllm"


def test_list_models_parses_list_endpoints(monkeypatch):
    monkeypatch.setenv(a.BASE_URL_ENV, BASE)
    payload = {"clusters": {"sophia": {"frameworks": {"vllm": {"models": ["meta-llama/Llama-3.3-70B-Instruct", "openai/gpt-oss-120b"]},
                                                      "triton": {"models": ["amsc-d3"]}}},
                            "metis": {"frameworks": {"vllm": {"models": ["other/model"]}}}}}

    def fake_urlopen(req, timeout=0):  # the Bearer is set but never checked here
        assert req.get_header("Authorization", "").startswith("Bearer ")
        return io.BytesIO(json.dumps(payload).encode())

    monkeypatch.setattr(a.urllib.request, "urlopen", fake_urlopen)
    monkeypatch.setattr(a, "access_token", lambda: "fake-token-not-real")
    got = a.list_models()
    assert got == ["meta-llama/Llama-3.3-70B-Instruct", "openai/gpt-oss-120b"]  # sophia/vllm only, not metis or triton


def test_token_env_is_never_recorded_by_provenance(monkeypatch):
    # the whole point: the ALCF bearer must not land in a provenance bundle
    from agentic.harness import provenance as p

    assert a.TOKEN_ENV in p._REDACT
    assert not a.TOKEN_ENV.startswith(("HPCB_", "HPC_BRIDGE_"))  # so _safe_env's prefix capture never grabs it
    monkeypatch.setenv(a.TOKEN_ENV, "super-secret-bearer-value")
    monkeypatch.setenv("HPCB_ALCF_MODEL", "meta-llama/Llama-3.3-70B-Instruct")
    env = p._safe_env()
    assert "super-secret-bearer-value" not in json.dumps(env)      # value never present
    assert env.get("HPCB_ALCF_MODEL") == "meta-llama/Llama-3.3-70B-Instruct"  # non-secret config IS recorded


# ---- one chat completion, from a stand-in endpoint -------------------------------------------------------------------

@pytest.fixture
def ask(monkeypatch):
    """`ask(replies)`: the settings name a stand-in endpoint that gives those replies."""
    with contextlib.ExitStack() as servers:
        def start(replies, **settings):
            fake = servers.enter_context(fake_alcf(replies))
            for name, value in {a.BASE_URL_ENV: fake.base_url, a.TOKEN_ENV: BEARER, a.MODEL_ENV: "org/model",
                                **settings}.items():
                monkeypatch.setenv(name, value)
            return fake

        yield start


def test_a_chat_is_one_plain_request_and_only_the_answer_is_content(ask):
    fake = ask([completion("debug", reasoning_content="the user wants a queue; not the answer")])
    reply = a.chat(ASK)
    assert (reply.content, reply.tool_calls, reply.finish_reason) == ("debug", [], "stop")
    assert reply.usage == {"input_tokens": 10, "output_tokens": 5}
    assert [r["path"] for r in fake.requests] == ["/v1/chat/completions"]
    assert fake.requests[0]["headers"]["Authorization"] == f"Bearer {BEARER}"
    # nothing that was not asked for: some servers refuse a null `tools`
    assert fake.requests[0]["body"] == {"model": "org/model", "messages": ASK, "stream": False, "max_tokens": 4096}


def test_what_a_caller_asks_for_reaches_the_endpoint_and_tool_arguments_stay_as_written(ask):
    tools = [{"type": "function", "function": {"name": "run_shell", "parameters": {}}}]
    fake = ask([completion(calls=[("run_shell", '{"command": "hostname"'), ("status", "")])])
    reply = a.chat(ASK, tools=tools, response_format=JSON_MODE, model="org/other", max_tokens=99)
    assert reply.tool_calls == [a.ToolCallWanted("call-1", "run_shell", '{"command": "hostname"'),
                                a.ToolCallWanted("call-2", "status", "")]
    assert reply.content == "" and reply.finish_reason == "tool_calls"
    assert fake.requests[0]["body"] == {"model": "org/other", "messages": ASK, "stream": False, "max_tokens": 99,
                                        "tools": tools, "response_format": JSON_MODE}


def test_no_model_named_is_the_harness_default(ask):
    fake = ask([completion("ok")], **{a.MODEL_ENV: ""})
    a.chat(ASK)
    assert fake.requests[0]["body"]["model"] == "openai/gpt-oss-120b"


@pytest.mark.parametrize("content", [None, "", " \n"])
def test_a_reasoning_model_that_ran_out_of_tokens_is_asked_again_with_more_room(ask, content):
    fake = ask([completion(content, finish="length", reasoning_content="debug? or batch?"), completion("debug")])
    assert a.chat(ASK, max_tokens=2048).content == "debug"
    assert [r["body"]["max_tokens"] for r in fake.requests] == [2048, 4096]


def test_a_reasoning_model_that_never_gets_to_an_answer_is_said_not_read_as_one(ask):
    fake = ask([completion("", finish="length")] * 3)
    with pytest.raises(a.InferenceRefused, match=r"org/model wrote no answer: it used up 2048 tokens, then 4096"):
        a.chat(ASK, max_tokens=2048)
    assert len(fake.requests) == 2


def test_reasoning_left_in_the_content_is_not_the_answer(ask):
    # a server with no reasoning parser leaves it there: a "yes" drafted in it must never be read as the user's
    fake = ask([completion('<think>\nmaybe {"reply": "yes"}?\n</think>\n\nno'), completion("the <think> tag"),
                completion("<think>yes, or", finish="length"), completion("yes, or</think>no")])
    assert [a.chat(ASK).content.strip() for _ in range(3)] == ["no", "the <think> tag", "no"]
    assert len(fake.requests) == 4   # the one cut off inside its reasoning was asked again


def test_an_answer_cut_at_the_limit_or_a_tool_call_is_the_callers_to_judge(ask):
    fake = ask([completion("debug, becau", finish="length"), completion(calls=[("status", "{}")], finish="length")])
    assert a.chat(ASK).finish_reason == "length"
    assert a.chat(ASK).tool_calls[0].name == "status"
    assert len(fake.requests) == 2


def test_a_cold_model_is_waited_for(ask):
    waits = []
    fake = ask([COLD, (504, "<html>gateway</html>"), completion("ok")])
    assert a.chat(ASK, sleep=waits.append).content == "ok"
    assert waits == [2, 5] and len(fake.requests) == 3


def _odd(message, usage=None) -> dict:
    """A completion whose message or usage is not of the API's form."""
    return {"choices": [{"message": message, "finish_reason": "stop"}], "usage": usage}


@pytest.mark.parametrize("reply,reason", [
    (COLD, "HTTP 503: .*online but not ready"),
    ((429, "slow down"), "HTTP 429: slow down"),
    ((408, ""), "HTTP 408"),
    ((200, {"error": {"type": "StreamingTimeoutError", "code": 504, "message": "no data"}}),
     "HTTP 200 with an error: StreamingTimeoutError 504 no data"),
    ((200, "<html>busy</html>"), "the answer is not a JSON object: '<html>busy"),
    ((200, {"choices": []}), "the answer has no finish_reason"),
    ((200, '{"choi', {"Content-Length": "500"}), "the answer was cut off: IncompleteRead"),
    *((_odd(message), "the answer is not a chat completion") for message in (
        "hello", {"content": [{"type": "text", "text": "hello"}]}, {"tool_calls": ["run_shell"]},
        {"tool_calls": [{"function": "run_shell"}]})),
    (_odd({"content": "hello"}, "many"), "the answer is not a chat completion"),
    (_odd({"content": "hello"}, {"prompt_tokens": "many"}), "the answer is not a chat completion"),
])
def test_an_endpoint_that_stays_down_is_given_up_within_a_bound(ask, reply, reason):
    waits = []
    fake = ask([reply] * 20)
    with pytest.raises(a.InferenceDown, match=reason + r".* \(asked 7 times over \d+ s\)$") as down:
        a.chat(ASK, sleep=waits.append)
    assert waits == list(a.RETRY_WAITS_S) and len(fake.requests) == 7
    assert sum(waits) <= a.GIVE_UP_AFTER_S and down.value.reason == str(down.value)
    assert infra.signature(down.value.reason)   # an outage, wherever a run ends on it


def test_retry_after_is_honoured_inside_the_bound(ask):
    waits = []
    fake = ask([(429, "", {"Retry-After": "40"}), (503, "", {"Retry-After": "1"}),
                (503, "", {"Retry-After": "Fri, 25 Dec 2026 12:00:00 GMT"}), completion("ready")])
    assert a.chat(ASK, sleep=waits.append).content == "ready"
    assert waits == [40, 5, 10] and len(fake.requests) == 4


def test_a_retry_after_past_the_bound_ends_it_at_once(ask):
    """Asked again before then, the endpoint would only refuse again."""
    waits = []
    fake = ask([COLD, (429, "", {"Retry-After": "86400"}), completion("never asked for")])
    with pytest.raises(a.InferenceDown, match=r"^HTTP 429, to be asked again in 86400 s \(asked 2 times over \d+ s\)$") as down:
        a.chat(ASK, sleep=waits.append)
    assert waits == [a.RETRY_WAITS_S[0]] and len(fake.requests) == 2 and infra.signature(down.value.reason)


def test_tries_that_got_no_answer_count_towards_the_bound(ask, monkeypatch):
    clock = iter(range(0, 100_000, 100))   # each try takes 100 s of this clock
    monkeypatch.setattr(a, "time", type("Clock", (), {"monotonic": staticmethod(lambda: next(clock))}))
    fake = ask([COLD] * 9)
    with pytest.raises(a.InferenceDown, match=r"asked 2 times over 202 s"):
        a.chat(ASK, sleep=lambda s: None)
    assert len(fake.requests) == 2


def test_an_endpoint_that_does_not_answer_in_time_or_is_not_there_is_down(ask, monkeypatch):
    monkeypatch.setattr(a, "RETRY_WAITS_S", ())
    asked_enough = threading.Event()
    ask([lambda request: asked_enough.wait(30) and completion("late")])
    with pytest.raises(a.InferenceDown, match=r"^Request timed out: no answer within 1 s$") as late:
        a.chat(ASK, timeout_s=1)
    asked_enough.set()
    assert infra.signature(late.value.reason)
    with fake_alcf([]) as gone:
        pass
    with pytest.raises(a.InferenceDown, match=r"unreachable: .*refused") as unreachable:
        a.chat(ASK, endpoint=a.Endpoint(gone.base_url, "org/model", BEARER))
    assert infra.signature(unreachable.value.reason + " (asked 7 times over 417 s)")   # 417 s is no HTTP status


def test_why_the_endpoint_is_not_reached_is_told_without_the_bearer(ask, monkeypatch):
    ask([])
    monkeypatch.setattr(a, "RETRY_WAITS_S", ())

    def refuse(req, timeout_s):
        raise a.urllib.error.URLError(f"the proxy turned away {req.get_header('Authorization')}")
    monkeypatch.setattr(a.alcf_probe, "_open", refuse)
    with pytest.raises(a.InferenceDown, match=r"^unreachable: the proxy turned away Bearer <redacted>$"):
        a.chat(ASK, endpoint=a.Endpoint(BASE, "org/model", BEARER))


def test_a_question_that_nobody_waits_for_holds_nothing_up_and_is_not_asked_again(ask, monkeypatch):
    monkeypatch.setattr(a, "RETRY_WAITS_S", (0.0,) * 3)
    answer_now = threading.Event()
    fake = ask([lambda request: answer_now.wait(60) and COLD] + [COLD] * 3)

    async def give_up():
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(a.in_thread(a.chat, ASK), 2)

    began = time.monotonic()
    asyncio.run(give_up())   # (closing its loop included)
    assert time.monotonic() - began < 30
    asking = [t for t in threading.enumerate() if t.name == "in_thread"]
    assert asking and all(t.daemon for t in asking)   # (the process that ends does not wait for one either)
    answer_now.set()
    for thread in asking:
        thread.join(30)
    assert len(fake.requests) == 1


@pytest.mark.parametrize("reply,reason", [
    ((401, "expired"), "HTTP 401: expired"),
    ((404, {"error": {"message": "no such model"}}), "HTTP 404: .*no such model"),
    ((400, {"error": {"message": "bad schema"}}), "HTTP 400: bad schema"),
    ((500, {"error": {"message": "API request failed with status code: 400. Response text: bad tool message"}}),
     "HTTP 500 wrapping 400: bad tool message"),
    ((200, {"error": {"code": 400, "message": "bad schema"}}), "HTTP 200 refusing the request: 400 bad schema"),
])
def test_a_request_that_is_wrong_is_refused_at_once(ask, reply, reason):
    fake = ask([reply, completion("never asked for")])
    with pytest.raises(a.InferenceRefused, match=reason) as refused:
        a.chat(ASK, sleep=lambda s: pytest.fail("waited"))
    assert len(fake.requests) == 1 and refused.value.reason == str(refused.value)
    assert infra.signature(refused.value.reason) is None   # the setup's fault: never an outage


@pytest.mark.parametrize("name", [a.TOKEN_ENV, a.BASE_URL_ENV])
def test_a_missing_setting_is_refused_by_name_and_no_token_is_minted(ask, monkeypatch, name):
    monkeypatch.setattr(a, "access_token", lambda: pytest.fail("minted a token"))
    fake = ask([completion("ok")], **{name: ""})
    with pytest.raises(a.InferenceRefused, match=f"{name} is unset"):
        a.chat(ASK)
    assert fake.requests == []


def _told(exc) -> str:
    """All that a log could hold of an exception: its words, its fields and those of its chain."""
    chain = []
    while exc is not None:
        chain += [str(exc), repr(exc), repr(vars(exc))]
        exc = exc.__cause__ or exc.__context__
    return "\n".join(chain)


@pytest.mark.parametrize("bearer", [BEARER, "made-up\nbearer", "made-up-…-bearer"])
def test_the_bearer_is_in_no_reason_no_traceback_and_no_output(ask, monkeypatch, capfd, bearer):
    # an endpoint that quotes the header back, and a bearer that http.client itself refuses to send (and quotes)
    def quotes_it(status):
        return lambda r: (status, {"error": {"code": status, "message": "x" * 120 + r["headers"]["Authorization"]}})

    monkeypatch.setattr(a, "RETRY_WAITS_S", ())
    for replies in ([quotes_it(s)] * 2 for s in (400, 401, 503, 200)):
        ask(replies, **{a.TOKEN_ENV: bearer})
        with pytest.raises((a.InferenceDown, a.InferenceRefused)) as failed:
            a.chat(ASK)
        told = _told(failed.value) + "".join(traceback.format_exception(failed.value)) + "".join(capfd.readouterr())
        assert "made-up" not in told
    assert "made-up" not in repr(a.endpoint_from_env())


# ---- an answer that is one JSON object -------------------------------------------------------------------------------

@pytest.mark.parametrize("text", [
    '{"action": "reply", "reply": "use {debug}"}',
    '```json\n{"action": "reply", "reply": "use {debug}"}\n```\nI chose {debug} because it is {}.',
    '{"action": "reply", "reply": "use {debug}"}\nOnce more: {"reply": "use {debug}", "action": "reply"}',
    'The {user} says: {"action": "reply", "reply": "use {debug}"}',
])
def test_the_json_object_is_found_in_the_text_round_it(ask, text):
    fake = ask([completion(text)])
    assert a.json_reply(ASK) == {"action": "reply", "reply": "use {debug}"}
    assert [r["body"]["response_format"] for r in fake.requests] == [JSON_MODE]


def test_an_open_models_raw_newline_in_a_string_is_read(ask):
    ask([completion('{"reply": "line one\nline two"}')])
    assert a.json_reply(ASK) == {"reply": "line one\nline two"}


@pytest.mark.parametrize("first", [
    (400, {"error": {"message": "response_format is not supported"}}),
    (500, {"error": {"message": "API request failed with status code: 400. Response text: guided decoding"}}),
    completion("I would say yes."),
    completion('A draft: {"action": "conclude"}. No, bet', finish="length"),
    # two that differ: which of them is the answer is anybody's guess, and one of the two may be a yes
    completion('A draft: {"action": "conclude"}. No:\n{"action": "reply"}'),
    completion('{"answers": {"Start?": "No"}}\nWith a budget I would say {"answers": {"Start?": "Yes, start it"}}'),
])
def test_without_json_mode_or_a_whole_object_it_is_asked_once_more_in_plain_text(ask, first):
    fake = ask([first, completion('{"action": "reply"}')])
    assert a.json_reply(ASK, max_tokens=2048, model="org/other") == {"action": "reply"}
    assert [r["body"].get("response_format") for r in fake.requests] == [JSON_MODE, None]
    assert {(r["body"]["model"], r["body"]["max_tokens"]) for r in fake.requests} == {("org/other", 2048)}


@pytest.mark.parametrize("text", ["no", "{}", "[1, 2]", '{"action": "reply"', "{" * 5000 + '"a":' * 3])
def test_no_json_object_is_none(ask, text):
    ask([completion(text)] * 2)
    assert a.json_reply(ASK) is None


def test_json_mode_is_not_blamed_for_an_outage_or_a_bad_bearer(ask, monkeypatch):
    monkeypatch.setattr(a, "RETRY_WAITS_S", ())
    fake = ask([COLD])
    with pytest.raises(a.InferenceDown):
        a.json_reply(ASK)
    assert len(fake.requests) == 1
    ask([(401, "expired")] * 2)
    with pytest.raises(a.InferenceRefused, match="HTTP 401: expired"):
        a.json_reply(ASK)
