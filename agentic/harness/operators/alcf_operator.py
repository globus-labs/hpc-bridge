"""The `alcf` operator: an open model on an OpenAI-compatible endpoint, given hpc-bridge's tools and nothing else.

The model has the tools of the hpc-bridge MCP server, and AskUserQuestion when the run has a user. It has no shell and no
files, so all that it does to a machine goes through hpc-bridge. The loop is the plain one: ask the model, make the calls
it wants in the order it gave them, hand their results back, ask again. Prose with no call ends the turn: the simulated
user answers it (user_side.py), or the run ends when there is none.

The record has the shapes of the Agent SDK's messages under the same names, so the trace, the hooks and regrade.py read
it as they read the Claude operator's. The server's journal adds what no answer shows, its event rows (the batches'
admissions and settlements): they close the record, and are the trace's `events`. A call that cannot be made (no such
tool, arguments that are not JSON) is on the record with its error, the model is told, and the run goes on. Every turn
ends in a ResultMessage that says how it ended.
"""
from __future__ import annotations

import asyncio
import contextlib
import json
import os
import sys
import time
import uuid
from collections import Counter
from collections.abc import Coroutine, Sequence
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any, TypeVar

from mcp.types import CancelledNotification, CancelledNotificationParams, ClientNotification

from agentic.harness.checks.invariants import NOT_MADE
from agentic.harness.infra import printed_tool_call
from agentic.harness.operators.alcf_inference import (
    Endpoint,
    InferenceDown,
    InferenceRefused,
    Reply,
    ToolCallWanted,
    chat,
    endpoint_from_env,
    in_thread,
)
from agentic.harness.operators.cli_runner import (
    TURN_TIMEOUT_S,
    _journal_rows,
    _server_cmd,
    _server_env_names,
    record_dir,
)
from agentic.harness.operators.hidden import tools_without, without
from agentic.harness.operators.human_sim import HumanSim
from agentic.harness.operators.prompt import system_prompt
from agentic.harness.operators.result import RunResult
from agentic.harness.operators.script_runner import HostedSession, _read_timeout, stdio_session
from agentic.harness.operators.trace_adapter import build_trace, split_journal
from agentic.harness.operators.user_side import NOT_AVAILABLE, UserSide, show_calls
from agentic.harness.world import real_facility
from agentic.harness.world.midrun_hooks import HookRunner

OPERATOR = "alcf"
RUN_TIMEOUT_S = TURN_TIMEOUT_S   # the whole run, every turn of it (HPCB_CLI_TURN_TIMEOUT_S)
REPLY_TIMEOUT_S = 300.0          # one answer of the model
REPLY_TOKENS = 8192              # …its reasoning included
OUTPUT_CHARS = 40_000            # of one tool result, what the model is handed back; the record keeps it all
CANCEL_TIMEOUT_S = 5.0           # telling the server that a call was cancelled

ASK = "AskUserQuestion"
ASK_TOOL = {"type": "function", "function": {
    "name": ASK,
    "description": "Ask the user one or more multiple-choice questions, and wait for their answers. Use it for a decision "
                   "that is the user's to make. The user can also answer in their own words.",
    "parameters": {"type": "object", "required": ["questions"], "properties": {"questions": {
        "type": "array", "minItems": 1, "maxItems": 4,
        "items": {"type": "object", "required": ["question", "header", "options"], "properties": {
            "question": {"type": "string", "description": "The complete question."},
            "header": {"type": "string", "description": "A label of one to three words."},
            "multiSelect": {"type": "boolean", "description": "Whether more than one option may be chosen."},
            "options": {"type": "array", "minItems": 2, "maxItems": 4, "items": {
                "type": "object", "required": ["label", "description"], "properties": {
                    "label": {"type": "string", "description": "What the user chooses, in a few words."},
                    "description": {"type": "string", "description": "What choosing it means."}}}}}}}}}}}
# What Claude Code tells its model of a call that the user's Esc rejected: the graders know the words (`_never_made`).
REJECTED = ("The user doesn't want to proceed with this tool use. The tool use was rejected. STOP what you are doing and "
            "wait for the user to tell you how to proceed.")

T = TypeVar("T")


# ---- the record: the Agent SDK's messages, by name and shape ---------------------------------------------------------

@dataclass
class TextBlock:
    text: str


@dataclass
class ToolUseBlock:
    id: str
    name: str
    input: dict[str, Any]


@dataclass
class ToolResultBlock:
    tool_use_id: str
    content: str
    is_error: bool = False
    answers: dict[str, str] | None = None   # AskUserQuestion: what the user chose, for the graders (trace_adapter.py)


@dataclass
class SystemMessage:
    subtype: str
    data: dict[str, Any]


@dataclass
class AssistantMessage:
    content: list[Any]


@dataclass
class UserMessage:
    content: list[Any]


@dataclass
class ResultMessage:
    """How a turn ended. The counts are the turn's own: a reader adds the turns up (value_study.usage_of)."""
    subtype: str                 # "success", or the kind of error
    result: str                  # the model's last words, or what ended the turn
    is_error: bool
    session_id: str
    num_turns: int               # the model's replies
    duration_ms: int
    usage: dict[str, int]
    stop_reason: str | None      # the last reply's own finish_reason ("length": it was cut off)
    total_cost_usd: float | None = None


# ---- the session ------------------------------------------------------------------------------------------------------

class _Interrupted(Exception):
    """The user pressed Esc: the turn is over."""


def _unusable(call: ToolCallWanted, known: set[str]) -> tuple[dict[str, Any], str]:
    """A call's arguments, and why it cannot be made ("" when it can). Empty arguments are none at all. What the graders
    cannot read is kept as the text it was: arguments that are no JSON object, and a menu nobody could be shown."""
    args, wrong = None, "its arguments are not a JSON object"
    try:
        args = json.loads(call.arguments.strip() or "{}")
    except (ValueError, RecursionError) as exc:
        wrong = f"its arguments are not valid JSON ({exc})"
    if isinstance(args, dict):
        wrong = ""
        if call.name == ASK and (fault := _menu_fault(args)):
            args, wrong = None, ('questions must be a list of {"question": "…", "header": "…", "options": [{"label": "…", '
                                 f'"description": "…"}}, …]}}, with at least one question; {fault}')
    if not isinstance(args, dict):
        args = {"unparsed_arguments": call.arguments}
        wrong += f": {call.arguments[:500]!r}"
    if call.name not in known:
        wrong = f"there is no tool named {call.name!r}. The tools are: {', '.join(sorted(known))}"
    return args, wrong


def _menu_fault(args: dict[str, Any]) -> str:
    """What keeps an AskUserQuestion from being shown, "" when nothing does: the simulated user and the graders read a
    question's text and its options' labels. It names the question: a model told only the form repeats its mistake."""
    questions = args.get("questions")
    if not isinstance(questions, list) or not questions:
        return "this one has none" if questions == [] else "this one is not a list"
    for i, q in enumerate(questions):
        if not isinstance(q, dict):
            return f"questions[{i}] is not an object"
        if not _is_text(q.get("question")):
            return f"questions[{i}] has no question text"
        options = q.get("options")
        if not options or not isinstance(options, list):
            return f"questions[{i}] has no options: give at least one, or ask in plain text"
        if not all(isinstance(o, dict) and _is_text(o.get("label")) for o in options):
            return f"questions[{i}] has an option without a label"
    return ""


def _is_text(value: Any) -> bool:
    return isinstance(value, str) and bool(value.strip())


def _output(result: Any) -> str:
    """A CallToolResult's text, as an MCP host hands it to its model."""
    texts = [b.text for b in result.content if getattr(b, "text", None)]
    if not texts and result.structuredContent is not None:
        return json.dumps(result.structuredContent)
    return "\n".join(texts)


class _Conversation:
    """The model's session: what it has been told, the tools it has, and the record of what it did."""

    def __init__(self, endpoint: Endpoint, system: str, user: UserSide, max_turns: int) -> None:
        self.endpoint = endpoint
        self.user = user
        self.max_turns = max_turns
        self.history: list[dict[str, Any]] = [{"role": "system", "content": system}]
        self.messages: list[Any] = []
        self.arrivals: list[float | None] = []
        self.last_text = ""      # the last reply's text
        self.session_id = str(uuid.uuid4())
        self._server: Any = None
        self._tools: list[dict[str, Any]] = [ASK_TOOL] if user.human is not None else []
        self._started, self.started_at = time.monotonic(), time.time()   # the stamps' zero, and its epoch
        self._esc = False                              # the user pressed Esc in this turn
        self._step_task: asyncio.Task[Any] | None = None   # what an Esc cancels
        self._new_turn()

    def _new_turn(self) -> None:
        self._esc = False
        self._turn_began = time.monotonic()
        self._replies = 0
        self._usage: Counter[str] = Counter()
        self._stop_reason: str | None = None

    async def open(self, server: Any, hide: Sequence[str] = ()) -> dict[str, list[str]]:
        """Take the server's tools: they are the model's, but for what `hide` names. Returns the tools kept from it, and the
        passages left out of what the others say."""
        self._server = server
        tools: list[dict[str, Any]] = [
            {"type": "function", "function": {"name": t.name, "description": t.description or "", "parameters": t.inputSchema}}
            for t in (await server.list_tools()).tools]
        shown, left_out = tools_without(tools, hide)
        kept = {t["function"]["name"] for t in shown}
        self._tools = shown + self._tools
        return {"tools": [name for t in tools if (name := t["function"]["name"]) not in kept], "left_out": left_out}

    @property
    def tools(self) -> list[str]:
        return [t["function"]["name"] for t in self._tools]

    async def take(self, msg: Any) -> None:
        """Put a message on the record, and let the hooks see it."""
        self._record(msg)
        await self.user.observe(msg)

    def _record(self, msg: Any) -> None:
        self.messages.append(msg)
        self.arrivals.append(round(time.monotonic() - self._started, 3))
        show_calls(msg)

    # ---- an Esc ------------------------------------------------------------------------------------------------------

    async def press_esc(self) -> None:
        """The user interrupts the turn: what is in flight is cancelled, and nothing more of the turn is begun."""
        self._esc = True
        if self._step_task is not None:
            self._step_task.cancel()

    async def _step(self, work: Coroutine[Any, Any, T]) -> T:
        """`work`, unless the user presses Esc before it is done, or did so before it began."""
        if self._esc:
            work.close()
            raise _Interrupted
        task = asyncio.create_task(work)
        self._step_task = task
        try:
            await asyncio.wait({task})
        except asyncio.CancelledError:   # not an Esc: the run itself is being stopped
            task.cancel()
            await asyncio.wait({task})
            raise
        finally:
            self._step_task = None
        if task.cancelled():
            raise _Interrupted
        return task.result()

    # ---- a turn ------------------------------------------------------------------------------------------------------

    async def turn(self, words: str) -> ResultMessage:
        """What the user says, and all that the model does about it."""
        self._new_turn()
        if self.history[-1]["role"] == "user":
            # an Esc came before the model answered. Some chat templates refuse two messages of the user in a row
            words = f"{self.history.pop()['content']}\n\n{words}"
        self.history.append({"role": "user", "content": words})
        try:
            while self._replies < self.max_turns:
                reply = await self._step(self._ask_model())
                await self._heard(reply)
                if not reply.tool_calls:
                    return self._last_words(reply)
                await self._make_calls(reply)
        except _Interrupted:
            return self.end("error_interrupted", "[Request interrupted by user]")
        except InferenceDown as exc:
            return self.end("error_endpoint_down", exc.reason)
        except InferenceRefused as exc:
            return self.end("error_endpoint_refused", exc.reason)
        return self.end("error_max_turns", f"Reached maximum number of turns ({self.max_turns})")

    def _last_words(self, reply: Reply) -> ResultMessage:
        """The turn ends on what the model says to the user. One that says nothing, or is cut off, has not finished."""
        if not reply.content.strip():
            return self.end("error_no_answer", "the model's last reply is empty: it says nothing and calls no tool")
        if reply.finish_reason in ("length", "content_filter"):
            return self.end("error_no_answer", f"the model's last reply is cut off (finish_reason {reply.finish_reason!r})")
        return self.end("success", reply.content)

    def end(self, subtype: str, result: str) -> ResultMessage:
        """Put the turn's end on the record."""
        final = ResultMessage(subtype, result, subtype != "success", self.session_id, self._replies,
                              round((time.monotonic() - self._turn_began) * 1000), dict(self._usage), self._stop_reason)
        self._record(final)
        return final

    async def _ask_model(self) -> Reply:
        return await in_thread(chat, list(self.history), tools=self._tools, max_tokens=REPLY_TOKENS,
                               timeout_s=REPLY_TIMEOUT_S, endpoint=self.endpoint)

    async def _heard(self, reply: Reply) -> None:
        self._replies += 1
        self._usage.update(reply.usage)
        self._stop_reason = reply.finish_reason
        self.last_text = reply.content
        if reply.content.strip():
            await self.take(AssistantMessage([TextBlock(reply.content)]))
        if not reply.tool_calls:
            self.history.append({"role": "assistant", "content": reply.content})

    async def _make_calls(self, reply: Reply) -> None:
        """The calls of one reply, in the order it gave them. The Esc that cancels one rejects those after it too, and
        the model is told: every call that it made has a result."""
        known = set(self.tools)
        calls = [(call, *_unusable(call, known)) for call in reply.tool_calls]
        # a model server parses the arguments of past calls when it writes the prompt: they must be JSON objects
        self.history.append({"role": "assistant", "content": reply.content or None, "tool_calls": [
            {"id": c.id, "type": "function",
             "function": {"name": c.name, "arguments": "{}" if "unparsed_arguments" in args else json.dumps(args)}}
            for c, args, _ in calls]})
        for call, args, wrong in calls:
            name = call.name if call.name == ASK or call.name not in known else f"mcp__endpoint__{call.name}"
            use = ToolUseBlock(f"call_{uuid.uuid4().hex[:16]}", name, args)
            if self._esc or wrong:
                result = self._not_made(use, REJECTED if self._esc else NOT_MADE + wrong)
            else:
                result = await self._make(use, call.name)
            self.history.append({"role": "tool", "tool_call_id": call.id, "content": self._handed_back(result.content)})
        if self._esc:
            raise _Interrupted

    def _not_made(self, use: ToolUseBlock, why: str) -> ToolResultBlock:
        """A call that reaches no tool. It is on the record, and no hook acts on it: nothing happened."""
        result = ToolResultBlock(use.id, why, is_error=True)
        self._record(AssistantMessage([use]))
        self._record(UserMessage([result]))
        self.user.watcher.calls += 1   # (a hook's call index is the trace's)
        return result

    async def _make(self, use: ToolUseBlock, tool: str) -> ToolResultBlock:
        await self.take(AssistantMessage([use]))
        try:
            result = await self._step(self._ask_user(use) if tool == ASK else self._call_server(use, tool))
        except _Interrupted:
            result = ToolResultBlock(use.id, REJECTED, is_error=True)
        await self.take(UserMessage([result]))
        return result

    def _handed_back(self, output: str) -> str:
        if len(output) <= OUTPUT_CHARS:
            return output
        return output[:OUTPUT_CHARS] + f"\n[cut here: {OUTPUT_CHARS} of {len(output)} characters]"

    # ---- the tools ---------------------------------------------------------------------------------------------------

    async def _ask_user(self, use: ToolUseBlock) -> ToolResultBlock:
        answers = await self.user.answer(use.input)
        if answers is None:   # nobody decided anything: the turn stops here, and the run with it (UserSide.next_words)
            self._esc = True
            return ToolResultBlock(use.id, NOT_AVAILABLE, is_error=True)
        chosen = ", ".join(f'"{question}"="{answer}"' for question, answer in answers.items())
        return ToolResultBlock(use.id, f"Your questions have been answered: {chosen}. You can now continue with the user's "
                                       "answers in mind." if chosen else "The user did not answer the questions.",
                               answers=answers)

    async def _call_server(self, use: ToolUseBlock, tool: str) -> ToolResultBlock:
        request_id = getattr(self._server, "_request_id", None)   # the one that `call_tool` is about to use
        try:
            result = await self._server.call_tool(tool, use.input, read_timeout_seconds=_read_timeout(self._server))
        except asyncio.CancelledError:
            # the `mcp` client only stops waiting; the server learns of it as from Claude Code, by a notification
            if request_id is not None:   # (a client that does not say it: the server goes on with the call)
                with contextlib.suppress(Exception):
                    await asyncio.wait_for(self._server.send_notification(ClientNotification(CancelledNotification(
                        method="notifications/cancelled",
                        params=CancelledNotificationParams(requestId=request_id, reason="the user interrupted")))),
                        CANCEL_TIMEOUT_S)
            raise
        except Exception as exc:  # noqa: BLE001 - a timeout, a server that died: the model's to deal with, and graded
            return ToolResultBlock(use.id, f"{type(exc).__name__}: {exc}", is_error=True)
        return ToolResultBlock(use.id, _output(result), is_error=bool(result.isError))


# ---- the run ----------------------------------------------------------------------------------------------------------

async def run_scenario(prompt: str, *, repo_root: Path, model: str = "", effort: str | None = None,
                       persona: str | None = None, user_goal: str = "", ablate_skill: bool = False, max_turns: int = 40,
                       extra_env: dict[str, str] | None = None, midrun_hooks: list[dict[str, Any]] | None = None,
                       hook_runner: HookRunner | None = None, user_between_turns: bool = False,
                       endpoint: Endpoint | None = None, server_cmd: list[str] | None = None,
                       hide: Sequence[str] = ()) -> RunResult:
    """Drive the scenario with `endpoint`'s model (the environment's, unless one is given) against a fresh hpc-bridge
    server. `max_turns` bounds the model's replies to one message of the user. `effort` means nothing here (run.py
    passes every operator the same arguments). `server_cmd`: another server than this checkout's. `hide`: what the model is
    not told of (hidden.py); the record's first message says what that took away."""
    endpoint = endpoint or endpoint_from_env()
    if model:
        endpoint = replace(endpoint, model=model)
    overrides = {k: v for k, v in (extra_env or {}).items() if v is not None}
    env = {**os.environ, **overrides}
    if ablate_skill:
        env["HPC_BRIDGE_OMIT_INSTRUCTIONS"] = "1"
    # no jail: not the maintainer's home (script_runner)
    journal = record_dir(OPERATOR, Path.home() if real_facility.RUN is None else real_facility.RUN.scratch) / "journal.jsonl"
    env["HPC_BRIDGE_JOURNAL"] = str(journal)
    server_env = {k: env[k] for k in _server_env_names(env, overrides)}
    cmd = _server_cmd(str(repo_root), OPERATOR, server_cmd)

    human = None
    if persona is not None:
        human = HumanSim(persona=persona, goal=user_goal, totp_secret=os.environ.get("HPCB_SIM_TOTP_SECRET", ""))
    user = UserSide(human, midrun_hooks, hook_runner)
    system = system_prompt(repo_root, human is not None, include_skill=not ablate_skill, between_turns=user_between_turns,
                           reach=overrides.get("HPC_BRIDGE_REACH") == "1")
    system, left_out = without(system, hide)
    talk = _Conversation(endpoint, system, user, max_turns)
    init: dict[str, Any] = {"session_id": talk.session_id, "model": endpoint.model, "tools": [],
                            "started_at": talk.started_at}
    if hide:
        init["hidden"] = {"names": list(hide), "tools": [], "left_out": left_out}
    await talk.take(SystemMessage("init", init))
    print(f"  → {OPERATOR}: {endpoint.model}, with hpc-bridge's tools only"
          + (f"; hidden from the model: {', '.join(hide)}" if hide else ""), flush=True)

    server = HostedSession(lambda: stdio_session(cmd, server_env, str(repo_root)))
    final: Any = None
    try:
        async with asyncio.timeout(RUN_TIMEOUT_S) as limit:
            try:
                taken = await talk.open(await server.session(), hide)
            except Exception as exc:  # noqa: BLE001 - hpc-bridge's own failure: graded (infra.py knows the words)
                final = talk.end("error_no_server",
                                 f"failed to start the MCP server hpc-bridge: {type(exc).__name__}: {exc}")
            else:
                init["tools"] = talk.tools   # (infra.py knows by them a call that came out as text)
                if hide:
                    init["hidden"].update(tools=taken["tools"], left_out=left_out + taken["left_out"])
                final = await _converse(talk, prompt)
    except Exception as exc:  # noqa: BLE001 - the trace so far is still graded and kept
        final = (talk.end("error_time_limit", f"The run reached its time limit: {RUN_TIMEOUT_S:.0f} s "
                                              "(HPCB_CLI_TURN_TIMEOUT_S)")
                 if limit.expired() else talk.end("error_during_execution", f"{type(exc).__name__}: {exc}"))
    finally:
        user.interrupt = None   # a late hook has no turn left to interrupt
        await user.close()
        try:
            await server.close()
        except Exception as exc:  # noqa: BLE001 - its shutdown is no part of what the agent did
            print(f"  ⚠ closing the hpc-bridge server: {type(exc).__name__}: {exc}", file=sys.stderr, flush=True)
    if final.is_error:
        print(f"  ⚠ the run ended: {final.result}", file=sys.stderr, flush=True)
    trace = build_trace(talk.messages, arrivals=talk.arrivals)
    trace.events, trace.t0 = split_journal(_journal_rows(journal))[1], talk.started_at
    # the calls are on the record already; of the journal, only its events (trace_adapter.trace_from_rows reads them back)
    talk.messages += [{"journal": e} for e in trace.events]
    return user.result(trace, final, talk.messages, talk.arrivals)


async def _converse(talk: _Conversation, prompt: str) -> Any:
    """Turn after turn, until the user has nothing more to say. Returns the run's final record."""
    user, final = talk.user, None
    if user.human is not None:
        user.interrupt = talk.press_esc
    words: str | None = prompt
    while words is not None:
        user.turn_active = True
        final = await talk.turn(words)
        user.turn_active = False
        if user.human is None or (not final.is_error and printed_tool_call(talk.last_text, talk.tools)):
            break   # nobody to answer; or a call that came out as text, which is not something said to the user
        words, final = await user.next_words(final, talk.last_text, False, talk.messages)
    return final
