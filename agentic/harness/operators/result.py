"""What a run gives its graders: the trace, how it ended, and what the harness did to it on the way.

Every operator returns a RunResult and every grader takes one, so it stands apart from the operators: runner.py (Claude)
needs the agent SDK, and a run of any other operator must not."""
from __future__ import annotations

import time
from dataclasses import dataclass, field
from typing import Any

from agentic.harness.checks.invariants import Trace


@dataclass
class Subagent:
    """An agent that the run's agent, or one of its own, started (subagents.py). The bundle keeps it in
    `agents/<agent_id>/`: `about()` in agent.json, its messages beside it."""
    agent_id: str                   # its folder's name: `name`, with a number where that was used before
    name: str                       # what hpc-bridge knows it by
    role: str
    swarm_id: str
    parent_agent_id: str
    handles: list[str] = field(default_factory=list)
    outcome: str = "running"        # "success", or how else it ended
    result: str = ""                # its last words, or what ended it
    peak_input_tokens: int = 0      # the longest prompt that it sent
    turns: int = 0                  # the model's replies
    usage: dict[str, int] = field(default_factory=dict)
    started_at: float = field(default_factory=time.time)
    ended_at: float | None = None
    messages: list[Any] = field(default_factory=list)
    arrivals: list[float | None] = field(default_factory=list)   # parallel to them: seconds since `started_at`

    def ended(self, outcome: str, result: str) -> None:
        self.outcome, self.result, self.ended_at = outcome, result, time.time()

    def about(self) -> dict[str, Any]:
        return {k: v for k, v in vars(self).items() if k not in ("messages", "arrivals")}


@dataclass
class RunResult:
    trace: Trace
    final: Any            # the SDK ResultMessage (cost, is_error, session_id, ...)
    messages: list[Any]   # raw messages, kept for the LLM-judge / debugging
    dialogue: list[Any] | None = None  # interactive mode: the human-sim's Q&A Exchanges
    prose_followups: int = 0          # interactive: prose questions the sim answered (client.query follow-ups)
    followups_capped: bool = False    # the run ended because MAX_PROSE_FOLLOWUPS was hit — the agent kept asking
    nudges: int = 0                   # interactive: mid-task pauses the sim told the operator to carry on from
    nudges_capped: bool = False       # the nudge budget ran out — the operator kept pausing without finishing (diagnostic)
    human_sim_model: str | None = None  # interactive: which model played the user (bundle provenance)
    hooks_fired: list[dict] | None = None    # chaos: the `midrun_hooks` that fired (tool, nth, call index, rc, output)
    interjections: list[dict] | None = None  # `interject` hooks: what the USER said mid-run, and after which call (stamped into the trace)
    arrivals: list[float | None] | None = None  # parallel to `messages`: seconds since the session started (turn latency; bundle `__t__`)
    chain_failure: str | None = None  # a chain stopped on its premise or interphase (chain.py `run_chain`): SETUP FAILED
    started_at: float | None = None   # wall clock (epoch) when the agent session started — `arrivals` count from it
    ended_at: float | None = None     # wall clock when the session ended (the value study's metrics window)
    subagents: list[Subagent] = field(default_factory=list)   # the agents that it started, and theirs
    leaked_to: list[str] = field(default_factory=list)        # the agents whose record held an agent's credential
    approvals: list[dict] = field(default_factory=list)       # what the user did about each swarm that was asked for


@dataclass
class _EndedByHook:
    """Stand-in `final` when an `interrupt`-only hook ended the run (Esc with nothing said after it): the interrupted
    turn's error-subtype result is the harness's doing, so the run did complete; graders judge what happened."""
    result: str
    is_error: bool = False


@dataclass
class _AbortedResult:
    """Stand-in `final` when the SDK stream dies mid-run (max_turns / budget / transport error)
    instead of yielding a ResultMessage. `is_error=True` routes it to run.py's completion gate as a
    hard FAIL while the PARTIAL trace is still graded + recorded — an overrun must not crash the
    harness or vanish without evidence. `result` carries the reason (the rate-limit sniff reads it).
    Downstream reads every ResultMessage attr via getattr(default=None), so absent fields are fine."""
    result: str
    is_error: bool = True
