"""ALCF inference service as a model backend for the agentic tier — Globus-authed, OpenAI-compatible.

Lets an open-source operator harness (Codex, Pi, Hermes) drive hpc-bridge using ALCF-hosted models
(Llama-3.3-70B, QwQ-32B, …) instead of a Claude subscription — which Anthropic's April-2026 policy forbids in
third-party tools. Auth rides Globus (the vendored `inference_auth_token.py`): a ONE-TIME interactive
`authenticate` caches a refresh token under ~/.globus/app/ (never in this repo); the 24-hour access token is minted
on demand and passed to the harness as a Bearer at run time — never written to the repo, a bundle, or an image.

Besides the settings, the harness's own way to ask that endpoint: `chat` (one plain, unstreamed chat completion) and
`json_reply` (an answer that is one JSON object), for the operator `alcf`, the simulated user and the value study's
judge. An endpoint that is down is asked again within `GIVE_UP_AFTER_S`, then `InferenceDown`; a request it will never
answer is `InferenceRefused`. Which is which is alcf_probe.py's and infra.py's reading, used here.

SECRET HYGIENE (the whole point):
- The durable secret (Globus refresh token) lives in ~/.globus/app/… — outside the repo, like ~/.globus_compute.
- The access token is fetched fresh via `access_token()` at launch and passed as `ALCF_INFERENCE_TOKEN` — a name that
  does NOT start with HPCB_/HPC_BRIDGE_, so provenance._safe_env never captures it, and it is on _REDACT besides.
- `chat` puts the token in the request's header and nowhere else: a reason that quotes the endpoint has it redacted, and
  an `Endpoint` prints without it.
- Only NON-secret config is stored (in gitignored agentic/.env): `HPCB_ALCF_BASE_URL` and `HPCB_ALCF_MODEL` — these
  ARE recorded in the bundle (useful provenance: which endpoint/model drove the run).

CLI (stdlib only — no `openai` dependency):
    uv run python agentic/harness/operators/inference_auth_token.py authenticate   # ONE-TIME, interactive (Globus browser)
    uv run python -m agentic.harness.operators.alcf_inference probe                 # list models (connectivity check)
    uv run python -m agentic.harness.operators.alcf_inference expires               # seconds until the access token expires
"""
from __future__ import annotations

import asyncio
import http.client
import json
import os
import sys
import threading
import time
import urllib.error
import urllib.request
from collections.abc import Callable, Sequence
from concurrent.futures import Future
from dataclasses import dataclass, field
from typing import Any, TypeVar

from agentic.harness import infra
from agentic.harness.operators import alcf_probe

# The env var a driver hands the operator harness as the OpenAI-compatible Bearer / api_key. Deliberately NOT
# HPCB_/HPC_BRIDGE_-prefixed so provenance._safe_env does not record it; also add it to provenance._REDACT.
TOKEN_ENV = "ALCF_INFERENCE_TOKEN"
BASE_URL_ENV = "HPCB_ALCF_BASE_URL"   # e.g. https://data-portal-dev.cels.anl.gov/resource_server/sophia/vllm/v1
MODEL_ENV = "HPCB_ALCF_MODEL"         # e.g. meta-llama/Llama-3.3-70B-Instruct
DEFAULT_MODEL = "openai/gpt-oss-120b"   # with no HPCB_ALCF_MODEL, as in run.py and alcf_probe.py

# A cold model answers 503 until it has scaled up. The waits between tries, and what one question may cost before the
# endpoint counts as down: waits and unanswered tries together (the last try still has its own time limit).
RETRY_WAITS_S = (2.0, 5.0, 10.0, 20.0, 30.0, 30.0)
GIVE_UP_AFTER_S = 150.0

T = TypeVar("T")


def access_token() -> str:
    """A valid ALCF access token, minted/refreshed via the vendored Globus helper. Triggers the interactive
    login ONLY if no cached token exists (or the refresh token lapsed after 6 months) — in the harness we run
    the one-time `authenticate` first, so this is non-interactive at run time."""
    from agentic.harness.operators import inference_auth_token  # vendored

    token: str = inference_auth_token.get_access_token()  # type: ignore[no-untyped-call]
    return token


def base_url() -> str:
    url = os.environ.get(BASE_URL_ENV, "").strip().rstrip("/")
    if not url:
        raise RuntimeError(
            f"{BASE_URL_ENV} is unset — put the ALCF OpenAI-compatible base URL in agentic/.env "
            "(e.g. https://<gateway>/resource_server/<cluster>/vllm/v1). Non-secret config; never the token."
        )
    return url


def model() -> str:
    return os.environ.get(MODEL_ENV, "").strip()


def _endpoints_url_and_path() -> tuple[str, str, str]:
    """Derive the ALCF FIRST list-endpoints URL, cluster, and framework from base_url. base_url is
    <gateway>/resource_server/<cluster>/<framework>/v1; models are listed at <gateway>/resource_server/list-endpoints
    (the OpenAI /v1/models path 404s on this gateway)."""
    url = base_url()
    marker = "/resource_server/"
    if marker not in url:
        raise RuntimeError(f"{BASE_URL_ENV} does not look like an ALCF gateway URL (no {marker!r}): {url}")
    gateway, tail = url.split(marker, 1)
    parts = tail.split("/")  # <cluster>/<framework>/v1
    cluster = parts[0] if parts else ""
    framework = parts[1] if len(parts) > 1 else "vllm"
    return f"{gateway}{marker}list-endpoints", cluster, framework


def list_models(token: str | None = None) -> list[str]:
    """The models currently offered for this cluster+framework, via ALCF FIRST's list-endpoints API (the
    connectivity check). Returns model ids (non-secret). NB a listed model may still be COLD — the first request
    can return 503 'online but not ready' until it auto-scales up; drivers should retry with backoff."""
    tok = token or access_token()
    endpoints_url, cluster, framework = _endpoints_url_and_path()
    req = urllib.request.Request(endpoints_url, headers={"Authorization": f"Bearer {tok}"})
    with urllib.request.urlopen(req, timeout=30) as r:  # fixed https gateway from our own config
        data = json.load(r)
    fw = (((data.get("clusters") or {}).get(cluster) or {}).get("frameworks") or {}).get(framework) or {}
    return list(fw.get("models") or [])


# ---- one chat completion ---------------------------------------------------------------------------------------------

class InferenceDown(RuntimeError):
    """The endpoint did not answer: its outage, not the run's fault (INFRA). `retry_after_s` is the wait it asked for."""

    def __init__(self, reason: str, retry_after_s: float = 0.0) -> None:
        super().__init__(reason)
        self.reason = reason
        self.retry_after_s = retry_after_s


class InferenceRefused(RuntimeError):
    """The request gets no answer as it stands, and asking again will not help: the bearer, the model's name, a setting,
    or what was asked."""

    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


@dataclass(frozen=True)
class Endpoint:
    """Where to ask. For a caller that must keep it: runner.py takes these settings out of the environment while the
    agent lives, and its simulated user goes on asking."""
    base_url: str
    model: str
    token: str = field(repr=False)


@dataclass(frozen=True)
class ToolCallWanted:
    """A tool call the model asks for. `arguments` is the text it wrote, unparsed: it may not be JSON."""
    id: str
    name: str
    arguments: str


@dataclass(frozen=True)
class Reply:
    """What the model answered. `content` is its answer only, never its reasoning."""
    content: str
    tool_calls: list[ToolCallWanted]
    finish_reason: str
    usage: dict[str, int]   # input_tokens and output_tokens


def endpoint_from_env() -> Endpoint:
    """The endpoint that the environment names. Mints no token: cli/cell.py did, and passed it down."""
    token = os.environ.get(TOKEN_ENV, "").strip()
    if not token:
        raise InferenceRefused(f"{TOKEN_ENV} is unset: there is no bearer for the ALCF endpoint")
    try:
        return Endpoint(base_url(), model() or DEFAULT_MODEL, token)
    except RuntimeError as exc:
        raise InferenceRefused(str(exc)) from None


def _http_error(exc: urllib.error.HTTPError, token: str) -> InferenceDown | InferenceRefused:
    try:
        body = alcf_probe._redact(exc.read().decode(errors="replace"), token)
    except (OSError, http.client.HTTPException):
        body = ""   # the status alone says enough
    # ALCF's gateway answers 500 for a request that the model server behind it refused with 400: that is a refusal
    if refusal := infra._refusal({"status": exc.code, "error": body}):
        return InferenceRefused(refusal)
    words = " ".join(body.split())[:200]
    reason = f"HTTP {exc.code}" + (f": {words}" if words else "")
    if alcf_probe._refused(exc.code):
        return InferenceRefused(reason)
    try:
        after = float(exc.headers.get("Retry-After") or 0)
    except ValueError:   # a date: our own waits do
        after = 0.0
    return InferenceDown(reason, after)


def _completion(body: str, token: str) -> dict[str, Any]:
    """The completion an HTTP 200 carries, or the exception for one that carries an error or no answer."""
    try:
        obj = json.loads(body)
    except (ValueError, RecursionError):
        obj = None
    if not isinstance(obj, dict):
        raise InferenceDown(f"the answer is not a JSON object: {alcf_probe._redact(body, token)[:160]!r}")
    if alcf_probe._is_error(obj):
        words = alcf_probe._redact(alcf_probe._error_text(obj), token)[:200]
        if alcf_probe._error_state(obj) == alcf_probe.CONFIG:
            raise InferenceRefused(f"HTTP 200 refusing the request: {words}")
        raise InferenceDown(f"HTTP 200 with an error: {words}")
    if not alcf_probe._finish(obj):
        raise InferenceDown("the answer has no finish_reason")
    return obj


def _ask_once(endpoint: Endpoint, request: dict[str, Any], timeout_s: float) -> Reply:
    """One POST. A failure is raised outside the `except` blocks: what urllib raised can quote the request's header."""
    late = InferenceDown(f"Request timed out: no answer within {timeout_s:.0f} s")
    failure: InferenceDown | InferenceRefused
    try:
        req = urllib.request.Request(
            endpoint.base_url + "/chat/completions", method="POST", data=json.dumps(request).encode(),
            headers={"Authorization": f"Bearer {endpoint.token}", "Content-Type": "application/json",
                     "Accept": "application/json"})
        with alcf_probe._open(req, timeout_s) as resp:
            body = resp.read().decode(errors="replace")
    except urllib.error.HTTPError as exc:
        failure = _http_error(exc, endpoint.token)
    except TimeoutError:
        failure = late
    except urllib.error.URLError as exc:
        failure = late if isinstance(exc.reason, TimeoutError) else InferenceDown(
            f"unreachable: {alcf_probe._redact(str(exc.reason), endpoint.token)}")
    except (ValueError, http.client.InvalidURL) as exc:
        failure = InferenceRefused(f"the request could not be sent ({type(exc).__name__}): check {BASE_URL_ENV} and "
                                   f"{TOKEN_ENV}")
    except (OSError, http.client.HTTPException) as exc:
        failure = InferenceDown(f"the answer was cut off: {type(exc).__name__}")
    else:
        return _reply(_completion(body, endpoint.token))
    raise failure


def _ask(endpoint: Endpoint, request: dict[str, Any], timeout_s: float, sleep: Callable[[float], None]) -> Reply:
    """`_ask_once`, and again while the endpoint is down: at most one try after each of `RETRY_WAITS_S`, and no new one
    once `GIVE_UP_AFTER_S` is spent. A longer Retry-After is waited out where it fits in that limit; one that does not
    ends it at once, as an earlier try would only be refused again."""
    spent, tries = 0.0, 0
    while True:
        began = time.monotonic()
        tries += 1
        try:
            return _ask_once(endpoint, request, timeout_s)
        except InferenceDown as exc:
            down = exc
        spent += time.monotonic() - began
        left = GIVE_UP_AFTER_S - spent
        if tries > len(RETRY_WAITS_S) or left <= 0 or down.retry_after_s > left:
            again = f", to be asked again in {down.retry_after_s:.0f} s" if down.retry_after_s > max(left, 0) else ""
            raise InferenceDown(down.reason + again + (f" (asked {tries} times over {spent:.0f} s)" if tries > 1 else ""))
        wait = min(max(RETRY_WAITS_S[tries - 1], down.retry_after_s), left)
        sleep(wait)
        spent += wait


def _answer(content: str) -> str:
    """The content without the reasoning that some servers leave at its head, in <think> tags (the opening one may be
    part of the prompt). Cut off inside it, there is no answer yet."""
    reasoning, closed, answer = content.partition("</think>")
    if closed:
        return answer
    return "" if reasoning.lstrip().startswith("<think>") else content


def _reply(completion: dict[str, Any]) -> Reply:
    choice = next(c for c in completion["choices"] if isinstance(c, dict) and c.get("finish_reason"))
    try:
        message, usage = choice.get("message") or {}, completion.get("usage") or {}
        calls = []
        for n, call in enumerate(message.get("tool_calls") or [], start=1):
            function = call.get("function") or {}
            arguments = function.get("arguments") or ""
            calls.append(ToolCallWanted(str(call.get("id") or f"call_{n}"), str(function.get("name") or ""),
                                        arguments if isinstance(arguments, str) else json.dumps(arguments)))
        return Reply(_answer(message.get("content") or ""), calls, str(choice["finish_reason"]),
                     {"input_tokens": int(usage.get("prompt_tokens") or 0),
                      "output_tokens": int(usage.get("completion_tokens") or 0)})
    except (AttributeError, TypeError, ValueError) as exc:   # a list where there should be text, a word for a number, …
        raise InferenceDown(f"the answer is not a chat completion ({type(exc).__name__})") from None


def chat(messages: Sequence[dict[str, Any]], *, tools: Sequence[dict[str, Any]] | None = None,
         response_format: dict[str, Any] | None = None, model: str | None = None, max_tokens: int = 4096,
         timeout_s: float = 120.0, sleep: Callable[[float], None] = time.sleep, endpoint: Endpoint | None = None) -> Reply:
    """One chat completion, from the endpoint that the environment names unless one is given. Raises `InferenceDown`
    when the endpoint has not answered within the retries, `InferenceRefused` when it never will.

    A reasoning model can spend all of `max_tokens` before it writes a word: an empty `content` with finish_reason
    "length". That is no answer: it is asked once more with twice the room, then refused."""
    where = endpoint or endpoint_from_env()
    request: dict[str, Any] = {"model": model or where.model, "messages": list(messages), "stream": False}
    for name, value in (("tools", tools), ("response_format", response_format)):
        if value is not None:
            request[name] = value
    for room in (max_tokens, 2 * max_tokens):
        reply = _ask(where, {**request, "max_tokens": room}, timeout_s, sleep)
        if reply.content.strip() or reply.tool_calls or reply.finish_reason != "length":
            return reply
    raise InferenceRefused(f"{request['model']} wrote no answer: it used up {max_tokens} tokens, then {2 * max_tokens}, "
                           "before the first word of one")


def _whole_object(reply: Reply) -> dict[str, Any] | None:
    """The JSON object in an answer, at the outermost level, that holds anything. None when there are two that differ (a
    draft, a "with a budget I would say …"): neither is taken for the answer, as one may say yes where the other says
    no. None too for an answer cut off at its token limit: it may hold only the draft."""
    if reply.finish_reason == "length":
        return None
    decoder = json.JSONDecoder(strict=False)   # open models put raw newlines inside strings
    found, at = None, reply.content.find("{")
    while at != -1:
        try:
            value, end = decoder.raw_decode(reply.content, at)
        except (ValueError, RecursionError):
            value, end = None, at + 1
        if value and found and value != found:
            return None
        found = value or found
        at = reply.content.find("{", end)
    return found


def json_reply(messages: Sequence[dict[str, Any]], *, model: str | None = None, max_tokens: int = 4096,
               timeout_s: float = 120.0, sleep: Callable[[float], None] = time.sleep,
               endpoint: Endpoint | None = None) -> dict[str, Any] | None:
    """The JSON object that the model answered with, or None when it wrote none. JSON mode is asked for first; where the
    endpoint refuses that, or the answer holds no whole object, the question is put once more without it. Raises as
    `chat` does."""
    where = endpoint or endpoint_from_env()
    try:
        found = _whole_object(chat(messages, response_format={"type": "json_object"}, model=model, max_tokens=max_tokens,
                                   timeout_s=timeout_s, sleep=sleep, endpoint=where))
    except InferenceRefused:
        found = None   # some vLLM servers refuse JSON mode; a refusal of anything else is raised by the next request
    if found is not None:
        return found
    return _whole_object(chat(messages, model=model, max_tokens=max_tokens, timeout_s=timeout_s, sleep=sleep,
                              endpoint=where))


async def in_thread(question: Callable[..., T], *args: Any, **kwargs: Any) -> T:
    """`chat` or `json_reply`, for a caller on an event loop. When the caller stops waiting (an Esc, the run's time limit)
    the question is not asked again, and nobody waits for the request that is under way: `asyncio.to_thread` would, as a
    loop that closes joins its threads."""
    answer: Future[T] = Future()
    answer.set_running_or_notify_cancel()   # (a caller that stops waiting leaves the thread a place for its answer)
    unwanted = threading.Event()

    def pause(seconds: float) -> None:
        if unwanted.wait(seconds):
            raise InferenceDown("nobody waits for the answer any more")

    def ask() -> None:
        try:
            answer.set_result(question(*args, sleep=pause, **kwargs))
        except BaseException as exc:  # noqa: BLE001 - the caller's to deal with
            answer.set_exception(exc)

    threading.Thread(target=ask, name="in_thread", daemon=True).start()
    try:
        return await asyncio.wrap_future(answer)
    finally:
        unwanted.set()


def _main(argv: list[str]) -> int:
    action = argv[0] if argv else "probe"
    if action == "probe":
        try:
            ids = list_models()
        except urllib.error.HTTPError as e:
            where = _endpoints_url_and_path()[0]
            print(f"HTTP {e.code} from {where} — token expired (re-run "
                  f"`inference_auth_token.py authenticate`), or check your entitlement/base URL.", file=sys.stderr)
            return 1
        want = model()
        print(f"base_url: {base_url()}")
        print(f"default model ({MODEL_ENV}): {want or '<unset>'}"
              + ("" if not want else f"  [{'present' if want in ids else 'NOT in the live list'}]"))
        print(f"{len(ids)} model(s) offered on this cluster/framework:")
        for m in ids:
            print(f"  {m}")
        return 0
    if action == "expires":
        from agentic.harness.operators import inference_auth_token
        left = inference_auth_token.get_time_until_token_expiration("seconds")  # type: ignore[no-untyped-call]
        print(f"{left} s until the access token expires")
        return 0
    print(f"usage: alcf_inference.py [probe|expires]  (got {action!r})", file=sys.stderr)
    return 2


if __name__ == "__main__":
    raise SystemExit(_main(sys.argv[1:]))
