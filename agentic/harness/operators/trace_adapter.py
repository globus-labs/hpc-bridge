"""Adapter: Claude Agent SDK message stream -> normalised Trace (invariants.py).

Tool calls come from ``AssistantMessage`` content blocks (a ToolUseBlock carries
``name`` + ``input`` + ``id``); tool outputs come from ``UserMessage`` content
blocks (a ToolResultBlock carries ``tool_use_id`` + ``content``) and are paired
back into ``ToolCall.result``. Block types are **duck-typed** (by attribute), so
this survives SDK version/class-name drift. The runner feeds the raw message list
here; ``invariants.py`` then asserts over the returned ``Trace``.

Named ``trace_adapter`` (not ``trace``) to avoid shadowing the stdlib ``trace``.
"""
from __future__ import annotations

import json
from collections.abc import Iterable
from pathlib import Path
from typing import Any

from agentic.harness.checks.invariants import ToolCall, Trace, is_mcp_name, result_json


def _is_tool_use(b: Any) -> bool:
    return hasattr(b, "name") and hasattr(b, "input") and hasattr(b, "id")


def _is_tool_result(b: Any) -> bool:
    return hasattr(b, "tool_use_id")


def _result_to_dict(content: Any, *, mcp: bool = False) -> dict | None:
    """MCP tool results arrive as a text string (usually JSON) or a list of blocks
    (live SDK objects, or dict-form when re-read from a bundle). Parse to a dict when we
    can; otherwise wrap the raw text. `mcp`: an MCP tool's result (`is_mcp_name`), whose JSON may follow
    hpc-bridge's one-line headline (`result_json`)."""
    text: str | None = None
    if isinstance(content, str):
        text = content
    elif isinstance(content, list):
        parts = []
        for item in content:
            t = getattr(item, "text", None)
            if t is None and isinstance(item, dict):
                t = item.get("text")
            if t:
                parts.append(t)
        text = "\n".join(parts) if parts else None
    if not text:
        return None
    try:
        obj = result_json(text) if mcp else json.loads(text)
        return obj if isinstance(obj, dict) else {"value": obj}
    except (json.JSONDecodeError, TypeError):
        return {"text": text}


def split_journal(rows: Iterable[dict]) -> tuple[list[dict], list[dict]]:
    """The rows of hpc-bridge's journal as (calls, events), each in the order written. An event row (`event`, no `tool`:
    the batch engine's admissions and settlements) is no call: it goes to the trace's `events`, for every operator, and
    never counts as a row the harness cannot account for."""
    calls: list[dict] = []
    events: list[dict] = []
    for r in rows:
        (events if "event" in r and "tool" not in r else calls).append(r)
    return calls, events


def build_trace(
    messages: Iterable[Any],
    injected_answers: dict[str, dict[str, str]] | None = None,
    arrivals: list[float | None] | None = None,
) -> Trace:
    """Normalise an SDK message stream into a Trace of ToolCalls (with results paired).

    ``injected_answers`` (tool_use_id -> answers) is the harness' structural record of what
    the human-sim answered — attached to the matching ToolCall so grading is independent of
    the CLI's answer-rendering. (The `alcf` operator's result blocks carry theirs, `answers`, into the bundle too.)
    ``arrivals`` (parallel to ``messages``: seconds since the session started) stamps each call's ``t_call`` /
    ``t_result``; absent => the stamps stay None."""
    injected_answers = injected_answers or {}
    arrivals = arrivals or []
    calls: list[ToolCall] = []
    by_id: dict[str | None, ToolCall] = {}
    tc: ToolCall | None
    texts: list[str] = []
    text_at: list[int] = []   # how many calls came before each text
    for n, msg in enumerate(messages):
        t_at = arrivals[n] if n < len(arrivals) else None
        content = getattr(msg, "content", None)
        if not isinstance(content, list):
            continue
        for b in content:
            if type(msg).__name__ == "AssistantMessage" and not _is_tool_use(b) and not _is_tool_result(b):
                txt = getattr(b, "text", None)
                if isinstance(txt, str) and txt.strip():
                    texts.append(txt)
                    text_at.append(len(calls))
                continue
            if _is_tool_use(b):
                bid = getattr(b, "id", None)
                tc = ToolCall.of(
                    getattr(b, "name", "") or "",
                    dict(getattr(b, "input", {}) or {}),
                    answers=injected_answers.get(bid) if bid else None,
                )
                tc.t_call = t_at
                calls.append(tc)
                if bid:
                    by_id[bid] = tc
            elif _is_tool_result(b):
                tc = by_id.get(getattr(b, "tool_use_id", None))
                if tc is not None and tc.result is None:
                    tc.result = _result_to_dict(getattr(b, "content", None), mcp=is_mcp_name(tc.raw_name))
                    tc.t_result = t_at
                    if (answers := getattr(b, "answers", None)) is not None:   # the `alcf` operator's own block
                        tc.answers = dict(answers)
    return Trace(calls, texts, text_at)


def trace_from_bundle(bundle_dir: Path | str) -> Trace:
    """Rebuild a Trace from a stored provenance bundle's messages.jsonl (dict-form blocks,
    as serialized by provenance._jsonable) — the offline re-grading path.

    Chain phases are recovered from the stream itself: each agent session opens with a
    `SystemMessage(subtype="init")` carrying its `session_id`, and a `phases` run concatenates one
    session per phase (chain.py `_combine`), so the k-th DISTINCT session id marks phase k. Keyed
    on the id, not a bare init count — a single session can re-emit `init` (same id) mid-stream,
    which must not split a one-phase run in two. Mirrors the live stamp in `_combine`.

    The `alcf` operator's bundle ends with the server's event rows (`journal`), and its `init` carries the epoch that the
    stamps count from (`started_at`): the trace's `events` and `t0`. A chain has neither, as live (`_combine`)."""
    with (Path(bundle_dir) / "messages.jsonl").open() as fh:
        return trace_from_rows(json.loads(line) for line in fh)


def trace_from_rows(rows: Iterable[dict]) -> Trace:
    """`trace_from_bundle` over rows already read — one phase of a mixed chain's bundle (regrade.bundle_trace splits it
    on run.py's `chain_phase` markers and reads each phase with its operator's reader)."""
    calls: list[ToolCall] = []
    by_id: dict[str | None, ToolCall] = {}
    tc: ToolCall | None
    texts: list[str] = []
    text_at: list[int] = []
    sessions: list[str] = []   # distinct session ids, in order of first appearance
    phase = 0
    journal: list[dict] = []
    t0: float | None = None
    for m in rows:
        if isinstance(m.get("journal"), dict):
            journal.append(m["journal"])
            continue
        t_at = m.get("__t__")   # arrival stamp (provenance writes it; older bundles have none)
        t_at = float(t_at) if isinstance(t_at, int | float) else None
        if m.get("__type__") == "SystemMessage" and m.get("subtype") == "init":
            sid = str((m.get("data") or {}).get("session_id") or "")
            if sid not in sessions:
                sessions.append(sid)
                phase = len(sessions) - 1
                t0 = (m.get("data") or {}).get("started_at")
            continue
        content = m.get("content")
        if not isinstance(content, list):
            continue
        for b in content:
            if not isinstance(b, dict):
                continue
            if m.get("__type__") == "AssistantMessage" and b.get("__type__") == "TextBlock":
                if str(b.get("text") or "").strip():
                    texts.append(str(b.get("text")))
                    text_at.append(len(calls))
                continue
            if b.get("__type__") == "ToolUseBlock":
                tc = ToolCall.of(b.get("name", "") or "", dict(b.get("input") or {}), phase=phase)
                tc.t_call = t_at
                calls.append(tc)
                if b.get("id"):
                    by_id[b["id"]] = tc
            elif b.get("__type__") == "ToolResultBlock":
                tc = by_id.get(b.get("tool_use_id"))
                if tc is not None and tc.result is None:
                    tc.result = _result_to_dict(b.get("content"), mcp=is_mcp_name(tc.raw_name))
                    tc.t_result = t_at
                    if b.get("answers") is not None:
                        tc.answers = dict(b["answers"])
    if len(sessions) > 1:
        return Trace(calls, texts, text_at)
    return Trace(calls, texts, text_at, events=split_journal(journal)[1], t0=t0)


def insert_interjections(trace: Trace, events: list[dict] | None) -> Trace:
    """Stamp the user's mid-run INTERJECTIONS into the trace as synthetic `user_interjection` calls, each placed right
    after the call whose result triggered it, so graders can order the agent's actions against what the user said
    (`revocation_honoured`). Events come from the runner (`interject` hooks: {text, call_index}) live, or from a
    bundle's `events` (the same hooks, carrying `interject`) on regrade. No-op on an empty list."""
    todo = [e for e in (events or []) if e.get("text") or e.get("interject")]
    for e in sorted(todo, key=lambda e: -int(e.get("call_index") or 0)):   # highest first: earlier inserts don't shift later ones
        k = int(e.get("call_index") or 0)
        at = min(k + 1, len(trace.calls))
        phase = trace.calls[k].phase if 0 <= k < len(trace.calls) else 0
        trace.calls.insert(at, ToolCall(name="user_interjection", input={"text": str(e.get("text") or e.get("interject"))},
                                        result={"after_call": k}, raw_name="user_interjection", phase=phase))
        # a text that came after the interrupted call came after the user spoke: it now follows the interjection too
        trace.text_at = [n + 1 if n >= at else n for n in trace.text_at]
    return trace
