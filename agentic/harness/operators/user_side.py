"""The user's side of a session: the mid-run hooks that act on it, and what the user says when a turn ends.

The two operators that hold one session open for a whole run share it, the Claude runner (runner.py) and `alcf`
(alcf_operator.py), so an Esc, an interjection or a prose reply means the same under both. An operator feeds it every
message (`observe`), says how its turn in progress is interrupted (`interrupt`), puts the agent's menus to the user
(`answer`), and asks it what comes next when a turn has ended (`next_words`). A message here is anything with the Agent
SDK's shapes; nothing imports the SDK.
"""
from __future__ import annotations

import asyncio
import contextlib
import json
import sys
import time
from collections.abc import Awaitable, Callable
from typing import Any

from agentic.harness.checks.invariants import Trace, logical_name
from agentic.harness.infra import NO_USER
from agentic.harness.operators.human_sim import Exchange, HumanSim
from agentic.harness.operators.result import RunResult, _AbortedResult, _EndedByHook
from agentic.harness.operators.trace_adapter import build_trace, insert_interjections
from agentic.harness.world.midrun_hooks import (
    NEVER_DUE,
    HookRunner,
    HookWatcher,
    fired_record,
    hook_actions,
    hook_label,
    trigger_text,
)

NOT_AVAILABLE = "The user is not available."   # what the agent is told of a menu that could not be answered


def _say(line: str) -> None:
    print(f"  {line}", file=sys.stderr, flush=True)


def show_calls(msg: Any, who: str = "") -> None:
    """One line per tool call of a message, on stderr as the agent works: progress interleaves with the container's
    logs, and the graded trace goes to stdout. `who`: the agent that makes it, where it is not the run's own."""
    content = getattr(msg, "content", None)
    for b in content if isinstance(content, list) else []:
        if hasattr(b, "name") and hasattr(b, "input") and hasattr(b, "id"):   # a ToolUseBlock
            args = json.dumps(b.input or {}, default=str)
            _say(f"{who}→ {logical_name(b.name or '')}({args if len(args) <= 90 else args[:89] + '…'})")


class UserSide:
    """The simulated user (`human`, None in an autonomous run) and the scenario's hooks, over one run."""

    def __init__(self, human: HumanSim | None, hooks: list[dict] | None, hook_runner: HookRunner | None,
                 nudge_delay_s: float = 0.0) -> None:
        self.human = human
        self.watcher = HookWatcher(hooks)
        self.interrupt: Callable[[], Awaitable[None]] | None = None   # set while there is a session with a user in it
        self.turn_active = False
        self._hook_runner = hook_runner
        self._nudge_delay_s = nudge_delay_s
        self._started_at = time.time()
        self._fired: list[dict] = []
        self._interjections: list[dict] = []   # `interject` hooks that fired: what the user said, after which call
        self._pending: list[str] = []          # an interjection to send once the interrupted turn has ended
        self._ended_by: list[str] = []         # an `interrupt`-only hook ended the turn: Esc with nothing after it
        self._timers: list[asyncio.Task[None]] = []      # during hooks: one timer per matching call that started
        self._background: list[asyncio.Task[None]] = []  # `background` hooks still acting (a poll waits on the world)
        self._remembered: list[str] = []       # a background hook's words: the human-sim remembers having said them
        self._no_user = ""   # why the simulated user could not be asked: the run ends there, nothing is answered for them

    # ---- the hooks ---------------------------------------------------------------------------------------------------

    async def observe(self, msg: Any) -> None:
        """One message of the session: fire the hooks it triggers. A `background` hook acts off the message stream."""
        for hook in self.watcher.observe(msg):
            if hook.get("background"):
                self._background.append(asyncio.create_task(self._in_background(hook)))
                continue
            try:
                await self._act(hook)
            except Exception as exc:  # noqa: BLE001 - recorded (harness:midrun_hooks gates it), never a lost hook
                self._failed(hook, exc)
        for armed in self.watcher.take_armed():
            self._timers.append(asyncio.create_task(self._during(armed)))

    async def _act(self, hook: dict) -> None:
        _say(f"💥 hook: {hook_label(hook)} {trigger_text(hook)} (call {hook['call_index']})")
        acts = hook_actions(hook)
        outcome: dict = {}
        if "cmd" in acts:
            outcome = dict((await self._hook_runner(hook) if self._hook_runner else None)
                           or {"rc": None, "out": "(no hook runner)"})
            if hook.get("background") and "poll" in hook and outcome.get("rc") != 0:
                # the world never reached the hook's moment: the user never says what was to follow it
                self._fired.append(fired_record(hook, {**outcome, "interject": "not sent: the poll never matched"}))
                return
        if acts & {"interrupt", "interject"}:
            said = await self._press_esc(hook, acts)
            if outcome:   # a cmd ran too: keep its record, with the worse rc and what the interrupt did
                said = {**outcome, **{k: v for k, v in said.items() if k != "out"}, "interrupt": said["out"],
                        "rc": outcome.get("rc") or said["rc"]}
            outcome = said
        self._fired.append(fired_record(hook, outcome))

    async def _press_esc(self, hook: dict, acts: set[str]) -> dict:
        """The USER presses Esc (Claude Code's interrupt). The interrupt rejects the in-flight tool use and ends the
        turn with an error-subtype result (live-verified 2026-09-06); an MCP call in flight is cancelled with it (and
        the server ends its command — esc_mid_call). For an `interject` the text follows as the
        next turn of the SAME session (`next_words`). Only a run with a user (a persona) has a session to interrupt."""
        if self.interrupt is None:
            return {"rc": 1, "out": "an interrupt/interject hook needs an interactive run (a persona): an autonomous "
                                    "run has no session to interrupt (or it had ended)"}
        # queued BEFORE the interrupt: the turn can end while the interrupt is still being acknowledged
        text = str(hook.get("interject") or "")
        queue, item = (self._pending, text) if "interject" in acts else (self._ended_by, hook_label(hook))
        queue.append(item)
        if hook.get("background") and not self.turn_active:
            pass   # between turns: nothing to interrupt — the words follow as the next turn
        elif hook.get("background"):
            with contextlib.suppress(Exception):   # a turn ending as Esc lands: the words still follow it
                await self.interrupt()
        else:
            try:
                await self.interrupt()
            except Exception:
                queue.remove(item)
                raise
        if "interject" not in acts:
            return {"rc": 0, "out": "interrupted the turn (Esc); nothing follows it — the run ends with this turn"}
        if hook.get("background"):
            self._remembered.append(text)
        self._interjections.append({"name": hook_label(hook), "text": text, "call_index": hook["call_index"]})
        return {"rc": 0, "out": "interrupted the turn; the user's message follows it", "interject": text[:300]}

    async def _during(self, armed: dict) -> None:
        """A during hook's timer: `after_s` after its call started, act if that call is still in flight."""
        await asyncio.sleep(float(armed.get("after_s", 0)))
        hook = self.watcher.due_during(armed)
        if hook is not None:
            await self._recorded(hook, "the run ended while the hook was acting")

    async def _in_background(self, hook: dict) -> None:
        """A `background` hook's action, off the message stream (recorded like a during hook's)."""
        await self._recorded(hook, NEVER_DUE)

    async def _recorded(self, hook: dict, if_cancelled: str) -> None:
        try:
            await self._act(hook)
        except asyncio.CancelledError:
            self._fired.append(fired_record(hook, {"rc": 1, "out": if_cancelled}))
            raise
        except Exception as exc:  # noqa: BLE001 - recorded (harness:midrun_hooks gates it), never a crashed run
            self._failed(hook, exc)

    def _failed(self, hook: dict, exc: Exception) -> None:
        self._fired.append(fired_record(hook, {"rc": 1, "out": f"the hook failed: {type(exc).__name__}: {exc}"}))

    # ---- a menu ------------------------------------------------------------------------------------------------------

    async def answer(self, tool_input: dict[str, Any]) -> dict[str, str] | None:
        """The user's answers to an AskUserQuestion menu, {question: answer}. None when the model that plays them did not
        answer: the user has decided nothing, so the caller ends the turn there, and the run ends with it (`result`)."""
        human = self.human
        assert human is not None, "only a run with a user has somebody to ask"
        _say(f"? gate: {[q.get('question') for q in tool_input.get('questions', [])]}")
        try:
            answers = await human.answer(tool_input)
        except Exception as exc:  # noqa: BLE001 - whatever its model's failure, the user has decided nothing
            self._no_user = str(exc) or type(exc).__name__
            return None
        _say(f"! human({human.persona}): {answers}")
        return answers

    # ---- the end of a turn -------------------------------------------------------------------------------------------

    async def next_words(self, final: Any, last_text: str, had_tool: bool, messages: list[Any]) -> tuple[str | None, Any]:
        """A turn has ended. `final`: its ResultMessage (None: it ended without one); `last_text` and `had_tool`: its
        last message's text, and whether that called a tool. Returns the user's next words, or None when the run ends
        here, and the run's final record."""
        human = self.human
        assert human is not None, "only a run with a user has a next turn"
        if self._no_user:
            return None, final   # (`result` puts the run's own end on the record)
        if final is None:
            # the stream ended (EOF, CLI death) without this turn's ResultMessage: the run is
            # TRUNCATED. The previous turn's result must not stand in for it and pass the gate.
            return None, _AbortedResult(result="stream ended without a ResultMessage for this turn")
        if self._pending:
            # the turn was cut by an interject hook's interrupt (its error-subtype result is expected and
            # is not the run's verdict): the user now speaks, and the same session continues
            return self._speak("✋", "INTERJECTS"), final
        if self._ended_by:
            # an interrupt-only hook pressed Esc and nobody spoke after it: the run ends HERE, by design —
            # its error-subtype result is the harness's doing, not a failed run
            return None, _EndedByHook(result=f"the run ended at hook {self._ended_by[0]!r}: Esc, nothing said after it")
        if had_tool or getattr(final, "is_error", False) or not last_text.strip():
            if not getattr(final, "is_error", False) and await self._await_background():
                return self._speak("✋", "says"), final
            return None, final   # a tool-call ending, an error, or nothing said to the user
        # The turn ended in prose (no tool call). What a person does next is the human-sim's call
        # (HumanSim.move): reply (it asked, or waits for a go-ahead), nudge (it
        # paused mid-task with nothing to decide) or conclude (it wrapped up). A regex on the turn's
        # tail used to decide, and missed a hand-over with no question mark ("Say the word once it's
        # open and I'll …", password_pusher 2026-10-15). The sim's guards end the run at its budgets
        # (MAX_PROSE_FOLLOWUPS answers, scripted code answers not counted; MAX_NUDGES nudges) and
        # never nudge past a standing decline. One sim call per such turn end, none for a scripted one.
        n_said = len(human.dialogue)
        try:
            move = await human.move(last_text)
        except Exception as exc:  # noqa: BLE001 - as for a menu, above
            self._no_user = str(exc) or type(exc).__name__
            return None, final
        if move.action == "conclude":
            if await self._await_background():
                return self._speak("✋", "says"), final
            _say(f"human({human.persona}) concludes [{move.reason}]")
            return None, final
        if len(human.dialogue) > n_said:   # where the user spoke: (calls, agent texts) before it
            so_far = build_trace(messages)
            human.dialogue[-1].at = (len(so_far.calls), len(so_far.texts))
        if move.action == "nudge" and self._nudge_delay_s > 0:
            await asyncio.sleep(self._nudge_delay_s)   # a person waits a while before "carry on"
        _say(f"! human({human.persona}) [{move.kind}]: {move.reply}")
        return move.reply, final

    def _speak(self, mark: str, how: str) -> str:
        """A hook's words, now the user's next turn. A background hook's are the user's own: the human-sim remembers
        having said them (its turn policy reads its earlier replies), so it never asks why the agent did what it was
        told (the value pilot's T4, 2026-12-16)."""
        text = self._pending.pop(0)
        assert self.human is not None
        if text in self._remembered:
            self._remembered.remove(text)
            self.human.dialogue.append(Exchange(questions=[{"question": "(the user spoke up unprompted)", "prose": True}],
                                                answers={"reply": text}, note="(a background hook's words)",
                                                kind="interject"))
        _say(f"{mark} user({self.human.persona}) {how}: {text[:160]}")
        return text

    async def _await_background(self) -> bool:
        """A turn that would end the run: a background hook still waiting holds the session open (the user is about to
        speak). Waits for it; True when it left the user's next words in `_pending`."""
        waiting = [t for t in self._background if not t.done()]
        if not waiting:
            return False
        _say(f"⏳ waiting on {len(waiting)} background hook(s) before the session ends")
        await asyncio.gather(*waiting, return_exceptions=True)
        return bool(self._pending)

    # ---- the end of the run ------------------------------------------------------------------------------------------

    async def close(self) -> None:
        """The run is over: a hook still waiting has nothing left to act on."""
        for task in self._timers + self._background:
            task.cancel()
        await asyncio.gather(*self._timers, *self._background, return_exceptions=True)

    def result(self, trace: Trace, final: Any, messages: list[Any], arrivals: list[float | None]) -> RunResult:
        """The run's record, once it is closed: the trace with the interjections in their places, and what the user and
        the hooks did."""
        human = self.human
        if self._no_user:   # however well the agent's last turn ended
            _say(f"⚠ {NO_USER}{self._no_user}")
            final = _AbortedResult(result=NO_USER + self._no_user)
        return RunResult(
            trace=insert_interjections(trace, self._interjections), final=final, messages=messages, arrivals=arrivals,
            dialogue=(human.dialogue if human else []),
            prose_followups=(human.answers if human else 0), followups_capped=bool(human and human.followups_capped),
            nudges=(human.nudges if human else 0), nudges_capped=bool(human and human.nudges_capped),
            human_sim_model=(human.model if human else None),
            interjections=self._interjections,
            hooks_fired=self._fired + self.watcher.unfired_records(),
            started_at=self._started_at, ended_at=time.time(),
        )
