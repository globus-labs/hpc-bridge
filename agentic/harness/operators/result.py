"""What a run gives its graders: the trace, how it ended, and what the harness did to it on the way.

Every operator returns a RunResult and every grader takes one, so it stands apart from the operators: runner.py (Claude)
needs the agent SDK, and a run of any other operator must not."""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from agentic.harness.checks.invariants import Trace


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
