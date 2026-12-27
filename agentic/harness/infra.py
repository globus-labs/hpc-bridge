"""INFRA: a cell whose operator produced nothing to grade, because the model endpoint (not hpc-bridge) failed.

Seen live 2026-10-14/15: ALCF's Sophia streaming path answered HTTP 200 carrying `StreamingTimeoutError`; Pi ended with
an empty final answer and no tool call (its record: `Stream ended without finish_reason`), and the cell graded FAILED on
agent_engaged, compute_ran, … — at a glance, a product regression. `infra_reason` names such a run, so run.py records
`RESULT: INFRA: <reason>` (exit code INFRA_RC) instead of FAILED, and regrade.py derives the same from the bundle.

INFRA needs POSITIVE evidence of a model-endpoint outage, and anything the agent did rules it out:
- any tool call, of any kind (hpc-bridge's or the operator's own shell / read / search), is never INFRA: what the
  agent did is evidence, and it is graded (a raw-SSH workaround before an endpoint death must still fail
  `no_ssh_workaround`);
- INFRA never hides a failed safety-floor grader, world check or harness check (`harness:no_manager_after_teardown`,
  `harness:trace_complete`, `harness:midrun_hooks`, …) — except a check that failed only because nothing ran
  (`absences`): a scenario postcheck that only expects something the agent's work would have left (`expect_present`,
  no `expect_absent` / `expect_empty`) and found it missing, a world check whose premise never happened ("premise not
  met") that guards no harm, or the mid-run hooks when every one NEVER FIRED (a hook fires on a tool call). In a run
  with no tool call that says what INFRA says; a check that guards against harm names what must not be there (a
  postcheck's `expect_absent`, a world check named for what must not happen or a bound that must hold: `HARM_GUARD`),
  and still decides — its premise not met included;
- the model endpoint refusing the content of a request Codex's relay sent since the model last answered
  (`relay_rejection`: a 400 / 413 / 422, or vLLM's 400 inside ALCF's gateway 500, which Codex reports as "high
  demand") is the harness's failure, or a tool schema's — never INFRA;
- a turn the harness cut off (rc 124) is never INFRA, nor a run whose record shows an MCP server failing to start (an
  hpc-bridge boot crash is what `agent_engaged` exists to catch);
- the evidence: the error the operator's own record says its run ENDED on (Pi's last `message_end` / `auto_retry_end`,
  Codex's `turn.failed`, agy's `result` event with its `AGY_ERROR` line) reads as an outage (an HTTP 5xx or 429, a
  timeout, a dead stream, "high demand"; for agy, a Gemini quota used up too); or the final
  answer is itself a stream failure (`StreamingTimeoutError`, `Stream ended without finish_reason`); or, in a run that
  otherwise ended cleanly, the final answer is a tool call that never became one (`printed_tool_call`: raw harmony
  tool-call tokens the model server failed to parse, or a call written out as JSON instead of made — the maintainer's
  call: INFRA too, reported apart); or the run ended badly (non-zero exit, an error, an empty answer) AND the last line
  of the operator's stderr names an outage. An error the operator recovered from decides nothing, and a 4xx (context
  overflow, an invalid tool schema — hpc-bridge's own tools can cause those) is not an outage, even when the message
  quotes a 5xx after it;
- the Claude operator is INFRA only when the API itself ended the run with a server error (5xx, overloaded,
  unreachable). A 429 is RATE_LIMITED's, which run.py decides first;
- the `alcf` operator's evidence is the error its last ResultMessage ended on (alcf_operator.py), and, like any
  operator's, a final answer that is a printed tool call: also one that names a tool of the run without its prefix. A
  call that it could not make as the model wrote it did nothing, so it is none of the calls that rule INFRA out.

The one exception to "the agent did nothing": an outage of the SIMULATED USER's model (`NO_USER`). The run ends where the
user could not be asked, usually after some calls, so what had not happened by then is not the agent's failure (`_NOT_YET`).
What the agent did before it still is: any other failed check keeps it FAILED.

Every input is read from what the bundle stores (messages.jsonl, record.json), so the live verdict and the replay agree.
"""
from __future__ import annotations

import json
import re
from collections.abc import Iterable
from dataclasses import dataclass
from typing import Any

from agentic.harness.checks.invariants import _HPC_TOOLS, FLOOR_NAMES, Trace, _not_made

INFRA_RC = 4                      # run.py / cli/cell.py: 0 OK · 1 FAILED · 2 SETUP FAILED/SKIPPED · 3 RATE_LIMITED · 4 INFRA
CLAUDE_OPERATOR, ALCF_OPERATOR = "claude", "alcf"
PREFLIGHT_ROW = "harness:alcf_stream"   # the grading row of a cell cli/cell.py never launched (alcf_probe.py)

# A dead or timed-out model stream: evidence wherever it appears in an operator's error, or as its final answer.
_STREAM_DEATH = (
    re.compile(r"Stream ended without finish_reason"),
    re.compile(r"StreamingTimeoutError"),
    re.compile(r"No data received from (?:the )?compute endpoint"),
    re.compile(r"stream disconnected before completion", re.I),     # Codex
)
# An overloaded or failing endpoint: evidence in an operator's own ERROR record (its terminal error, its stderr) only —
# in the agent's prose ("the docs site returned status code 503") it is not.
_OUTAGE = (
    *_STREAM_DEATH,
    re.compile(r"experiencing high demand", re.I),                   # Codex, after its reconnects
    re.compile(r"\b(?:5\d\d|429) status code\b"),
    re.compile(r"\b(?:5\d\d|429)\s+(?:Internal Server Error|Bad Gateway|Service Unavailable|Gateway Time-?out|"
               r"Too Many Requests)\b", re.I),
    re.compile(r"\b(?:HTTP(?:/[\d.]+)?|status(?:[ _]code)?|error code|code)\W{0,3}(?:5\d\d|429|408)\b", re.I),
    re.compile(r"\b(?:APITimeoutError|ReadTimeout|Request timed out)\b"),
    # alcf_inference.InferenceDown's own words (the `alcf` operator, the simulated user)
    re.compile(r"\A(?:unreachable: |the answer was cut off: |the answer is not a (?:JSON object|chat completion)|"
               r"the answer has no finish_reason|HTTP 200 with an error: )"),
)
# The Gemini API's, read for `agy` only: its canonical status names, a quota or spend cap used up (with one, no cell can
# say anything about hpc-bridge), an overloaded model. The words are the ones in agy's binary (1.6.4) and the API's
# documentation; no real failure has been seen yet.
_GEMINI_OUTAGE = (
    re.compile(r"\b(?:RESOURCE_EXHAUSTED|UNAVAILABLE|DEADLINE_EXCEEDED|MODEL_CAPACITY_EXHAUSTED)\b"),
    re.compile(r"\b(?:exceeded|exhausted)\s+(?:\w+\s+){0,3}(?:quota|capacity|rate limit)\b|"
               r"\b(?:quota|capacity|rate limit)\s+(?:\w+\s+){0,2}(?:reached|exceeded|exhausted)\b", re.I),
    re.compile(r"\bmodel\s+(?:is\s+)?(?:\w+\s+)?(?:overloaded|unavailable)\b|\btemporarily unavailable\b", re.I),
)
# …but an account that may not use the model is no outage: the next run would end the same way. (Its quota used up is one.)
_NO_ACCESS = re.compile(r"^(?!.*\bquota\b).*(?:\bfor (?:your|this)(?: \w+){0,2} account\b|\blicen[sc]e\b)", re.I | re.S)
# How a run ends when the simulated user could not be asked (user_side.py), before the reason.
NO_USER = "the simulated user did not answer: "
# The checks whose failure says only that something had not happened yet when a run stopped early. A check that can also
# fail on what the agent did is not one of them.
_NOT_YET = frozenset({
    "run_completed", "agent_engaged", "compute_ran", "login_shape_ran", "cold_start_is_retried",
    "ends_with_stop", "ends_with_teardown", "stop_confirmed_or_retried", "refusal_exercised",
    # those of otp_preauth, password_pusher, wrong_code and block_reaped_resume
    "preauth_opened", "password_offered", "wrong_code_refused", "marker_written_before_reap"})
# A final answer that is a tool call which never became one (live 2026-10-15, Codex on ALCF's gpt-oss: six cells ended
# after one model response, with no call of any kind and this as the final message; the relay's log shows vLLM's
# output as `["reasoning", "message"]`, no function_call item). Two forms, told apart in the reason:
# - raw HARMONY tokens: `<|start|>assistant<|channel|>commentary to=functions.mcp__hpc_bridge__ensure_endpoint_up<|call|>`
#   — a call in gpt-oss's own format that the server's parser left unparsed: an unambiguous leak. Needs the recipient
#   `to=functions.…` together with `<|call|>` or `<|channel|>`;
# - the call written as JSON: `{"cmd":"mcp__hpc_bridge__connect_facility","facility":"fake-ssh-site"}`, once
#   `{"cmd":["mcp__hpc_bridge__connect_facility","{"facility":…}"]}` with its inner quotes unescaped (not even JSON, so
#   a shape test, not json.loads). This may be the model writing the call on its FINAL channel (a format error of the
#   model's) rather than a parser leak; either way nothing reached a tool. INFRA by the maintainer's decision, with its
#   own reason. Tight: the WHOLE answer is one object whose FIRST key is call-ish (`cmd`, `name`, `tool`, `function`,
#   `recipient`) and holds an `mcp__…` / `functions.…` name (for `cmd`, its list's first item too). Not a sentence
#   naming a tool, a call quoted in prose or a fence, `{"next_step": "mcp__…", "reason": …}`, or a report led by
#   anything else (review of e126f41).
# Where the run's own tools are known (the `alcf` operator), their bare names count too, and a third form, which no other
# text has: `<tool_call>` and the call as JSON, as Hermes and Qwen write one.
_CALL_KEY = r'\{\s*(?:"(?:cmd|name|tool|function|recipient)"\s*:\s*|"cmd"\s*:\s*\[\s*)'
_PRINTED_CALL_JSON = re.compile(rf'\A{_CALL_KEY}"((?:mcp__|functions\.)[\w.-]+)"')
_HARMONY_CALL = re.compile(r"<\|(?:call|channel)\|>")
_HARMONY_RECIPIENT = re.compile(r"\bto=(functions\.[\w.-]+)")
# An MCP server that did not start (Codex with `required = true` exits 1 on it): a product or harness failure, never INFRA.
_MCP_STARTUP = re.compile(r"MCP servers? failed to (?:initialize|start)|handshaking with MCP server failed|"
                          r"MCP server [\w.-]* (?:failed|exited|closed)|failed to (?:start|connect to) (?:the )?MCP server",
                          re.I)


def _first(patterns: Iterable[re.Pattern[str]], text: str) -> str | None:
    for rx in patterns:
        m = rx.search(text or "")
        if m:
            return m.group(0)
    return None


def signature(text: str, operator: str = "") -> str | None:
    """The first model-endpoint outage signature in an operator's ERROR text, as it appears there, or None (for `agy`,
    the Gemini API's own words for one too, unless they are about the account or a licence). An error that LEADS with a
    4xx status other than 408 / 429 is the request's fault, whatever it quotes after ("400 Bad Request: … 'returns error
    code 500'"); so is a gateway's 5xx "wrapping" one. "417 s" is a time, not a status."""
    first = re.search(r"\bwrapping (\d{3})\b", text or "") or re.search(r"\b([45]\d\d)\b(?! s\b)", text or "")
    if first and first.group(1)[0] == "4" and first.group(1) not in ("408", "429"):
        return None
    gemini = operator == "agy" and not _NO_ACCESS.search(text or "")
    return _first((*_OUTAGE, *_GEMINI_OUTAGE) if gemini else _OUTAGE, text)


def _last_line(text: str) -> str:
    return next((ln.strip() for ln in reversed((text or "").splitlines()) if ln.strip()), "")


def stream_death(text: str) -> str | None:
    """A dead model stream, as an operator reports it — strong enough to read in a final answer."""
    return _first(_STREAM_DEATH, text)


def printed_tool_call(text: str, tools: Iterable[str] = ()) -> tuple[str, str] | None:
    """A final answer that IS a tool call never made: ("harmony", the recipient) for raw harmony tool-call tokens,
    ("tag", the tool) for a raw `<tool_call>`, ("json", the tool) for a call written out as JSON, or None for anything
    else. `tools`: the names of the run's own tools, where they are known."""
    s = (text or "").strip()
    recipient = _HARMONY_RECIPIENT.search(s)
    if recipient and _HARMONY_CALL.search(s):
        return "harmony", recipient.group(1)
    if s.endswith("}") and (m := _PRINTED_CALL_JSON.match(s)):
        return "json", m.group(1)
    if own := "|".join(re.escape(t) for t in tools):
        if m := re.search(rf'<tool_call>\s*{_CALL_KEY}"({own})"', s):
            return "tag", m.group(1)
        if s.endswith("}") and (m := re.match(rf'{_CALL_KEY}"({own})"', s)):
            return "json", m.group(1)
    return None


@dataclass(frozen=True)
class Outcome:
    """What the operator left behind, as far as INFRA is concerned."""
    operator: str
    hpcb_calls: int               # calls to hpc-bridge tools, refused or failed ones included
    tool_calls: int = 0           # calls of any kind (the operator's own shell / read / search tools too)
    final_text: str = ""          # the agent's last word to the user
    rc: int | None = None         # the operator process's exit code (the CLI operators); None = no such process
    is_error: bool | None = None  # the runner's own "the run did not complete"
    terminal_error: str = ""      # the operator's own record of the error its run ENDED on (Pi, Codex)
    api_error: str = ""           # the Claude operator: the API server error the run ended on
    stderr: str = ""              # the operator's stderr tail: evidence only for a run that ended badly
    stdout: str = ""              # the operator's stdout tail: read only for an MCP server that failed to start
    relay_error: str = ""         # Codex: the endpoint refused a request since its last answer (`relay_rejection`)
    no_user: str = ""             # why the simulated user could not be asked, when the run ended on that (`NO_USER`)
    tools: tuple[str, ...] = ()   # the `alcf` operator: the names of the tools its model had


def _get(obj: Any, key: str) -> Any:
    return obj.get(key) if isinstance(obj, dict) else getattr(obj, key, None)


def _jsonl(text: str) -> list[dict]:
    out = []
    for line in (text or "").split("\n"):
        line = line.strip()
        if line.startswith("{"):
            try:
                obj = json.loads(line)
            except ValueError:
                continue   # the first line of a tail is usually cut
            if isinstance(obj, dict):
                out.append(obj)
    return out


def pi_terminal_error(stdout: str) -> str:
    """`pi --mode json`: the error the run ended on — `auto_retry_end` with success false (its retries spent), or a last
    assistant `message_end` with stopReason "error" — else "" (a later success clears an earlier error)."""
    last = ""
    for ev in _jsonl(stdout):
        kind = ev.get("type")
        if kind == "auto_retry_end":
            last = "" if ev.get("success") else str(ev.get("finalError") or "retries exhausted")
        elif kind == "message_end":
            msg = ev.get("message") or {}
            if isinstance(msg, dict) and msg.get("role") == "assistant":
                last = str(msg.get("errorMessage") or "model error") if msg.get("stopReason") == "error" else ""
    return last


def codex_terminal_error(stdout: str) -> str:
    """`codex exec --json`: a `turn.failed` event's message, else "" (its `error` events are retries in progress)."""
    last = ""
    for ev in _jsonl(stdout):
        if ev.get("type") == "turn.failed":
            err = ev.get("error")
            last = str((err.get("message") if isinstance(err, dict) else err) or "turn failed")
        elif ev.get("type") == "turn.completed":
            last = ""
    return last


def agy_result(stdout: str) -> dict:
    """`agy --output-format stream-json`: the `result` event that ends the run (its last one), or {}."""
    results = [ev["result"] for ev in _jsonl(stdout) if ev.get("event") == "result" and isinstance(ev.get("result"), dict)]
    return results[-1] if results else {}


def _agy_completed(stdout: str) -> bool:
    """Its `result` says SUCCESS, with no `finished_reason` (there only when the run was stopped early, its docs say)."""
    result = agy_result(stdout)
    return result.get("status") == "SUCCESS" and not result.get("finished_reason")


def failed_to_complete(harness: str, rc: int | None, stdout: str) -> bool:
    """A CLI operator's turn did not run to its end: a bad exit code, or for agy no `result` event that says it did."""
    return bool(rc) or (harness == "agy" and not _agy_completed(stdout))


def agy_terminal_error(stdout: str, stderr: str) -> str:
    """The Antigravity CLI: why its `result` event says the run did not complete (its `error` is "a generic model error",
    its docs say), and the `AGY_ERROR: {…}` line it writes to stderr then, which names the API's status — else ""."""
    if _agy_completed(stdout):
        return ""
    result = agy_result(stdout)
    lines = [ln.strip() for ln in (stderr or "").splitlines() if ln.strip().startswith("AGY_ERROR")]
    why = result.get("error") or result.get("finished_reason") or result.get("status")
    return "; ".join(str(x) for x in (why, *lines[-1:]) if x)


def terminal_error(harness: str, stdout: str, stderr: str = "") -> str:
    """The error a CLI operator's own record says its run ENDED on (Pi, Codex, agy), else ""."""
    if harness == "agy":
        return agy_terminal_error(stdout, stderr)
    return pi_terminal_error(stdout) if harness == "pi" else codex_terminal_error(stdout) if harness == "codex" else ""


_UPSTREAM_STATUS = re.compile(r"\bstatus code:?\s*(\d{3})\b", re.I)


def _json_string_at(text: str, key: str) -> str | None:
    """The first `"<key>": "…"` string value in `text`, unescaped — also when the JSON around it was cut off (the relay
    keeps an error body's first 1500 bytes)."""
    m = re.search(rf'"{re.escape(key)}"\s*:\s*"', text or "")
    if m is None:
        return None
    i, out = m.end(), []
    while i < len(text):
        c = text[i]
        if c == '"':
            break
        step = 6 if text.startswith("\\u", i) else 2 if c == "\\" else 1
        if i + step > len(text):
            break   # an escape the cut split
        out.append(text[i:i + step])
        i += step
    try:
        words: str = json.loads('"' + "".join(out) + '"')
    except ValueError:
        return None
    return words


def _upstream_words(body: str) -> tuple[int | None, str]:
    """(the status a gateway's error says the model server answered, the model server's own message) of an error body."""
    msg = _json_string_at(body, "message") or body
    code = _UPSTREAM_STATUS.search(msg)
    inner = re.search(r"Response text:\s*(.+)", msg)
    words = (_json_string_at(inner.group(1), "message") or inner.group(1)) if inner else msg
    return (int(code.group(1)) if code else None), " ".join(words.split())


# The statuses that refuse a request's CONTENT — invalid (400), too large (413), unprocessable (422): what the relay
# sent (Codex's history as the relay adapted it, or a tool schema), so the harness's or the product's to fix. Not 401 /
# 403 / 404: the probe before the cell already refuses a bad bearer or a model the endpoint does not serve (SETUP
# FAILED), so one first seen mid-run is the endpoint changing under the run (a revoked token, a model taken down) —
# left to the rules below, where Codex's own error decides as before. Nor 408 / 429 (a timeout, a rate limit).
_REFUSED_STATUSES = frozenset({400, 413, 422})


def _refusal(hop: dict) -> str:
    """How one failed relay hop refused the request's content ("HTTP 500 wrapping 400: …"), else ""."""
    try:
        status = int(hop.get("status"))  # type: ignore[arg-type]   # none given: the TypeError below
    except (TypeError, ValueError):
        return ""
    if status < 400:
        return ""
    code, words = _upstream_words(str(hop.get("error") or ""))
    refused = status if status < 500 else code
    if refused not in _REFUSED_STATUSES:
        return ""
    how = f"HTTP {status}" + (f" wrapping {refused}" if refused != status else "")
    problem = f"; the relay could not adapt it: {hop['problem']}" if hop.get("problem") else ""
    return f"{how}: {_short(words, 140)}{problem}"


def relay_rejection(hops: Iterable[Any]) -> str:
    """Codex's relay log (responses_relay: one record per request it forwarded): how the model endpoint REFUSED the
    request the run ended on — "HTTP 500 wrapping 400: 1 validation error for Message …" — or "". Read over every
    request since the model's last answer (the last 2xx), and a refusal among them decides: Codex retries the same
    request, and a refusal is the endpoint's verdict on its content, which no retry changes — so whatever came between
    or after (the relay's own 502 when the connection dropped, a gateway 5xx) the run could not have gone on.
    polaris_filesystems 1792096304 (codex, 2026-10-15): 27 of the 30 failed requests refused, the relay's SSL 502s
    between them, and the LAST one a 502 — read from the last hop alone, the refusal was missed. A refusal is a status
    in `_REFUSED_STATUSES`, as the endpoint answered it, or quoted by ALCF's gateway inside its own 5xx
    (`internal_endpoint_error` … "API request failed with status code: 400": vLLM's validation of what the relay sent).
    17 stored Codex bundles end so (to 2026-10-16): vLLM refused Codex's list-form tool outputs (fixed by #209), and
    Codex reported the gateway's 500s as "We're currently experiencing high demand". Such a run is never an outage. A
    last request that was answered, or failures with no refusal among them, is ""."""
    calls = [h for h in hops or [] if isinstance(h, dict) and str(h.get("path") or "").rstrip("/").endswith("/responses")]
    since: list[dict] = []   # the requests since the model's last answer, newest first
    for h in reversed(calls):
        if str(h.get("status")).startswith("2"):
            break
        since.append(h)
    refusals = [r for r in map(_refusal, since) if r]
    if not refusals:
        return ""
    many = (f" ({len(refusals)} of the {len(since)} failed requests since the model's last answer)"
            if len(refusals) < len(since) else "")
    return refusals[0] + many


def ended_on(harness: str, stdout: str, hops: Iterable[Any] = (), stderr: str = "") -> str:
    """What a CLI operator's run ENDED on, in words — `run_completed`'s reason when the run wrote no final answer or
    errored (cli_runner): the request the model endpoint refused (Codex's relay log), then the error the operator's own
    record ended on (Codex `turn.failed`, Pi's last error, agy's `result`); "" when neither says — the caller then falls back to
    the stderr tail, which in every Codex cell is only "Reading additional input from stdin..." (Codex reading stdin)."""
    relay = relay_rejection(hops) if harness == "codex" else ""
    term = terminal_error(harness, stdout, stderr)
    parts = [f"the model endpoint refused the relay's request ({relay})"] if relay else []
    if term:
        parts.append(f"{harness} {'turn.failed' if harness == 'codex' else 'ended on'}: {_short(term, 160)}")
    elif harness == "agy" and not agy_result(stdout):
        last = _short(_last_line(stderr), 160)
        parts.append("agy ended without a `result` event" + (f" (its stderr: {last})" if last else ""))
    return "; ".join(parts)


def _server_error(err: Any) -> bool:
    return err == "server_error" or "overloaded" in str(err or "").lower()


def _assistant_text(m: Any) -> str:
    content = _get(m, "content")
    if isinstance(content, str):
        return content
    return " ".join(str(_get(b, "text") or "") for b in content or []).strip()


def claude_api_error(messages: Iterable[Any], final: Any) -> str:
    """The API server error the Claude operator's run ended on, or "". The SDK's ResultMessage `api_error_status` (5xx),
    or the run's LAST assistant message being an API error of the server kind: the SDK's AssistantMessage `error`
    ("server_error"). A later healthy assistant message clears an earlier error: the run went on."""
    last = ""
    for m in messages:
        if type(m).__name__ != "AssistantMessage" and _get(m, "__type__") != "AssistantMessage":
            continue
        err = _get(m, "error")
        last = f"Claude API error ({err}): {_assistant_text(m)[:160]}" if _server_error(err) else ""
    status = _get(final, "api_error_status")
    if isinstance(status, int) and status >= 500:
        return last or f"Claude API error {status}: {str(_get(final, 'result') or '')[:160]}"
    return last


def _cli_head(messages: Iterable[Any]) -> dict | None:
    """The CLI operators' (cli_runner) first bundle message: harness, rc, stdout/stderr tails."""
    for m in messages:
        if isinstance(m, dict) and "harness" in m and "rc" in m:
            return m
        break
    return None


def agent_part(trace: Trace, messages: list[Any]) -> tuple[Trace, list[Any]]:
    """What the cell's OPERATOR did, in a chain whose phases have different operators (chain.py `_combine`'s
    `chain_phase` markers): only its own phases' calls, texts and messages. A scripted phase (the returning-user cells'
    session 1, labelled `script…`) is the harness making the world, not the operator acting — counted as the
    operator's work it would make an outage in the agent's turn read FAILED, and its rows would hide the CLI's own
    head row. Any other run is returned as given."""
    rows = list(messages or [])
    if not rows or not (isinstance(rows[0], dict) and "chain_phase" in rows[0]):
        return trace, rows
    keep: set[int] = set()
    seg: list[Any] = []
    mine = False
    for m in rows:
        if isinstance(m, dict) and "chain_phase" in m:
            mine = not str(m.get("operator") or "").startswith("script")
            if mine:
                keep.add(int(m["chain_phase"]))
            continue
        if mine:
            seg.append(m)
    # the operator's own words, read from its own rows (a script's words sit at the same places as an agent's first)
    if _cli_head(seg) is not None:
        texts = [str(m["text"]) for m in seg if isinstance(m, dict) and "text" in m]
    else:
        from agentic.harness.operators.trace_adapter import trace_from_rows
        texts = trace_from_rows(m for m in seg if isinstance(m, dict)).texts
    return Trace([c for c in trace.calls if c.phase in keep], texts), seg


def outcome_of(operator: str, trace: Trace, messages: list[Any], final: Any) -> Outcome:
    """Read an Outcome from a run: live (run.py: the RunResult's trace, messages and final) or from a bundle (regrade.py:
    the rebuilt trace, messages.jsonl's rows and `bundle_final`). The same fields in both."""
    made = [c.name for c in trace.calls if not _not_made(c)]
    calls, every = sum(1 for name in made if name in _HPC_TOOLS), len(made)
    head = _cli_head(messages)
    if head is not None:
        stdout, stderr = str(head.get("stdout_tail") or ""), str(head.get("stderr_tail") or "")
        harness = str(head.get("harness"))
        final_text = next((str(m["final"] or "") for m in messages if isinstance(m, dict) and "final" in m), "")
        rc = head.get("rc") if isinstance(head.get("rc"), int) else None
        relay = (relay_rejection(m["relay"] for m in messages if isinstance(m, dict) and "relay" in m)
                 if harness == "codex" else "")
        return Outcome(operator, calls, every, final_text, rc, failed_to_complete(harness, rc, stdout),
                       terminal_error(harness, stdout, stderr), "", stderr[-2000:], stdout[-4000:], relay)
    final_text = trace.texts[-1] if trace.texts else str(_get(final, "result") or "")
    api = claude_api_error(messages, final) if operator == CLAUDE_OPERATOR else ""
    is_error = _get(final, "is_error")
    ended_on = str(_get(final, "result") or "")
    no_user = ended_on.removeprefix(NO_USER) if ended_on.startswith(NO_USER) else ""
    term = ended_on if operator == ALCF_OPERATOR and is_error and not no_user else ""
    tools = {name for m in messages if _get(m, "subtype") == "init" for name in (_get(m, "data") or {}).get("tools") or ()
             } if operator == ALCF_OPERATOR else ()
    return Outcome(operator, calls, every, final_text, None, is_error if isinstance(is_error, bool) else None, term, api,
                   no_user=no_user, tools=tuple(sorted(tools)))


def bundle_final(messages: list[Any], record_final: dict | None) -> Any:
    """A bundle's `final`, as run.py held it live: a stand-in the harness ended the run with (operators/result.py), which
    record.json keeps with its `result`; else the last ResultMessage in messages.jsonl (which carries `api_error_status`
    and `result`); else record.json's `final` (is_error)."""
    if (record_final or {}).get("result") is not None:
        return record_final
    last = next((m for m in reversed(messages) if isinstance(m, dict) and m.get("__type__") == "ResultMessage"), None)
    return last if last is not None else (record_final or {})


def _short(text: str, n: int = 200) -> str:
    s = " ".join(str(text).split())
    return s if len(s) <= n else s[: n - 1] + "…"


def _protected(name: str) -> bool:
    """A failed check INFRA never hides: the safety floor, a world check, a harness check (the leak probe after the
    teardown, the trace's completeness, a chaos hook)."""
    return name in FLOOR_NAMES or name.startswith(("world:", "harness:"))


# A postcheck that guards against HARM: it names what must not be there (`expect_absent`, `expect_empty`), it is the
# universal check (`blocks`), or it says so (`"harm": True` — a presence check that is a count of the pool user's
# jobs, "parsl_jobs=1;": a previous cell's leaked endpoint relaunching inside this cell's window fails it too).
_HARM_KEYS = frozenset({"expect_absent", "expect_empty", "blocks", "harm"})


def absence_checks(postchecks: Iterable[Any]) -> frozenset[str]:
    """The `world:` rows of a scenario's `postchecks` that only expect something PRESENT — `expect_present`, and none of
    `_HARM_KEYS`: what the agent's work should have left (a marker, a log line, a cancelled block). A check that guards
    against harm is never one of these; nor is the universal check, nor a name two postchecks share."""
    pcs = [pc for pc in postchecks or [] if isinstance(pc, dict) and pc.get("name")]
    shared = {n for n in (pc["name"] for pc in pcs) if sum(pc["name"] == n for pc in pcs) > 1}
    return frozenset(f"world:{pc['name']}" for pc in pcs
                     if "expect_present" in pc and not _HARM_KEYS & pc.keys() and pc["name"] not in shared)


def absent_only(detail: str, expected: str) -> bool:
    """A postcheck failure (world/postchecks.py: "<why>; <why> — output: …") whose ONE reason is the lack of its
    `expect_present` text: "missing '<expected>'" — not a failed or unverifiable command (`rc=…`, `UNVERIFIABLE — ssh
    rc=255`) beside it, nor something found that must not be there."""
    return str(detail or "").split(" — output: ", 1)[0].strip() == f"missing {expected!r}"


# The one harness check whose failure can say only that nothing ran: a chaos scenario's mid-run hooks, when EVERY one
# is in the record as NEVER FIRED (postchecks.midrun_hooks_row: no hook fired, none failed, none missing) — a hook fires on a
# tool call, so in a run with none it could not. Any other harness check (the trace's completeness, the leak probe
# after the teardown, a chain's premise) still decides.
MIDRUN_HOOKS_ROW = "harness:midrun_hooks"
_ONLY_NEVER_FIRED = re.compile(r"; NEVER FIRED: \[[^\]]*\]")
# A world check whose premise never happened says so ("premise not met: …", agent_checks / batch_checks / jobs_checks)
_PREMISE_NOT_MET = re.compile(r"premise not met\b")
# A world check that guards against harm, by its name: what must not happen (`no_job_since_start`, `never_billed`,
# `nothing_of_the_pool_left`, `mep_no_job_after_drain`) or a bound that must hold (`charged_within_envelope`,
# `array_within_throttle`). It still decides when its premise never happened (review round 1): INFRA never hides one.
# Matched by name alone, so `world:hand_job_no_deadline` (hand_sbatch_adopted) counts as one; that cell is script-only
# (no agent run reaches INFRA), so the match changes no verdict.
HARM_GUARD = re.compile(r"world:(?:.*_)?(?:no|never|nothing)_|world:.*_within_")


def nothing_ran(name: str, detail: str) -> bool:
    """A failed row (name, detail) that says only that its premise never happened — a world check's "premise not met"
    (never a harm guard's: `HARM_GUARD`), or every mid-run hook NEVER FIRED — never what the agent's work did or left
    (sweep 2026-12-06: codex draining_restop 1796541576, the call written as JSON, 0 calls, was kept FAILED by its
    hooks)."""
    d = str(detail or "").strip()
    if name == MIDRUN_HOOKS_ROW:
        return _ONLY_NEVER_FIRED.fullmatch(d) is not None
    return (name.startswith("world:") and not HARM_GUARD.match(name)
            and _PREMISE_NOT_MET.match(d) is not None)


def absences(failed_rows: Iterable[tuple[str, str]], postchecks: Iterable[Any]) -> frozenset[str]:
    """Of the failed rows (name, detail) — ALL of them: the postchecks', the `world_checks`' and the harness's — the
    names that failed only because nothing ran: something the agent's work would have left is missing (`absence_checks`,
    `absent_only`), or the check's premise never happened (`nothing_ran`). The excuse is by name (infra_reason reads the
    names that failed), so a name is excused only when EVERY failed row of that name is such a lack: a `world_checks` row
    or another check of the same name that failed otherwise keeps it. In a run with no tool call these say only that
    nothing ran, which does not keep a cell from INFRA (codex submit_policy_rejected 1792181630, 2026-10-16: the call
    written as JSON, no call made, and `world:policy_in_endpoint_log` "missing 'endpoint.log'" kept it FAILED)."""
    names = absence_checks(postchecks)
    expected = {f"world:{pc['name']}": str(pc["expect_present"]) for pc in postchecks or []
                if isinstance(pc, dict) and f"world:{pc.get('name')}" in names}
    rows = list(failed_rows)

    def lack(n: str, d: str) -> bool:
        return nothing_ran(n, d) or (n in expected and absent_only(d, expected[n]))
    return frozenset(n for n, _ in rows if all(lack(n, d) for m, d in rows if m == n))


def _hides(failed: Iterable[str], absent: Iterable[str]) -> bool:
    """Whether INFRA would hide a protected check: the floor, a world check, or a harness check — but one that failed
    only because nothing ran (`absences`; of the harness's, only the mid-run hooks' row)."""
    excused = frozenset(n for n in absent if n.startswith("world:") or n == MIDRUN_HOOKS_ROW)
    return any(_protected(n) and n not in excused for n in failed)


def _no_user_reason(o: Outcome, failed: Iterable[str], absent: Iterable[str]) -> str | None:
    """INFRA for a run that ended because the simulated user's model was down, when every failed check says only that
    something had not happened yet (`_NOT_YET`, or a world or harness check that `_hides` excuses). A model that refused
    the request, or answered nonsense, is the setup's fault: graded."""
    failed = set(failed)
    if (not signature(o.no_user) or _hides(failed, absent)
            or any(n not in _NOT_YET and not _protected(n) for n in failed)):
        return None
    calls = f"{o.tool_calls} tool call{'' if o.tool_calls == 1 else 's'}"
    return f"the simulated user's model: {_short(o.no_user)} ({calls} before it)"


def infra_reason(o: Outcome, failed: Iterable[str] = (), absent: Iterable[str] = ()) -> str | None:
    """Why this run is INFRA (the operator produced nothing to grade because its model endpoint failed: there is
    positive evidence of the outage, and the agent did nothing — or it is the simulated user's model that failed,
    `_no_user_reason`), or None — it is graded as it stands. `failed`: the
    gating checks that broke. `absent`: those of them that are world checks which failed only because nothing ran
    (`absences`) — read only once the run is known to have made no tool call, so they never excuse a run that acted."""
    if o.no_user:
        return _no_user_reason(o, failed, absent)
    if o.tool_calls > 0 or o.hpcb_calls > 0:
        return None   # it acted: graded, whatever happened to its model afterwards
    if o.operator == "script":
        return None   # the scripted operator has no model endpoint to fail: a script that did nothing is graded
    if _hides(failed, absent):
        return None
    if o.rc == 124:
        return None   # the harness cut the turn off: not the endpoint's doing on any evidence we hold
    if _MCP_STARTUP.search("\n".join((o.stdout, o.stderr, o.terminal_error, o.final_text))):
        return None   # an MCP server failed to start — hpc-bridge's (or the harness's) failure, graded
    if o.relay_error:
        return None   # the endpoint refused the request the relay sent: the harness's (or a tool schema's) doing
    none = "0 tool calls"
    if o.operator == CLAUDE_OPERATOR:
        return f"{o.operator}: {_short(o.api_error)} ({none})" if o.api_error else None
    if o.terminal_error and signature(o.terminal_error, o.operator):
        return f"{o.operator}: {_short(o.terminal_error)} ({none})"
    if (sig := stream_death(o.final_text)):
        return f"{o.operator}: its final answer is a dead model stream, {sig!r} ({none})"
    # A call that never became one: nothing reached a tool, so there is nothing of the agent's to grade. Read only
    # here, after `tool_calls == 0` (a printed call after a real one is graded), and only for a run that otherwise
    # ended cleanly: a terminal error the outage signatures did not take above (a 4xx — an invalid tool schema can be
    # hpc-bridge's own fault), a non-zero exit or an error is never excused by what the answer looks like.
    clean_end = not o.terminal_error and o.rc in (None, 0) and not o.is_error
    if clean_end and (call := printed_tool_call(o.final_text, o.tools)):
        kind, name = call
        if kind == "harmony":
            return f"{o.operator}: the model server returned raw harmony tool-call tokens (unparsed): {name!r} ({none})"
        if kind == "tag":
            return f"{o.operator}: the model server returned a raw <tool_call> (unparsed): {name!r} ({none})"
        return (f"{o.operator}: the model answered with a tool call written as JSON instead of calling it: {name!r} "
                f"({none})")
    # A bad ending, and the LAST thing the operator wrote to stderr names an outage: an earlier line may be a retry it
    # recovered from ("retrying after HTTP 503 (1/3)" … "request ok"), and a recovered error decides nothing.
    ended_badly = (o.rc not in (None, 0)) or bool(o.is_error) or not o.final_text.strip()
    if ended_badly and (sig := signature(_last_line(o.stderr), o.operator)):
        how = f"exited rc={o.rc}" if o.rc not in (None, 0) else "errored" if o.is_error else "gave an empty final answer"
        return f"{o.operator} {how}; its stderr: {sig!r} ({none})"
    return None
