"""Per-scenario runner: drive a headless agent over hpc-bridge, capture the Trace.

Registers the hpc-bridge MCP stdio server via the Agent SDK under the key
``endpoint`` (tools surface as ``mcp__endpoint__*``, matching the .mcp.json rename),
injecting **scoped** test credentials via the server's own ``env`` — never the admin
key. Runs the scripted prompt non-interactively (``bypassPermissions`` — the
disposable container IS the sandbox), then returns the normalised Trace + the
ResultMessage for grading by ``invariants.py`` (+ the judge).

Credentials come from THIS process's environment, which in the container holds only
the scoped test key + test Globus identity. See Plan B (runtime sandbox).

Requires ``claude-agent-sdk`` (not a hpc-bridge dependency — installed only in the
agentic harness image). The hermetic ``pytest -q`` never imports this module
(testpaths = ["tests"]).
"""
from __future__ import annotations

import asyncio
import contextlib
import json
import os
import sys
import time
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from claude_agent_sdk import (
    ClaudeAgentOptions,
    ClaudeSDKClient,
    PermissionResultAllow,
    PermissionResultDeny,
    query,
)

from agentic.harness.checks.invariants import Trace, logical_name
from agentic.harness.operators.alcf_inference import TOKEN_ENV
from agentic.harness.operators.human_sim import Exchange, HumanSim
from agentic.harness.operators.server_stderr import wrap
from agentic.harness.operators.trace_adapter import build_trace, insert_interjections

# HookWatcher lives in midrun_hooks.py (SDK-free, shared with cli_runner); `runner.HookWatcher` still names it
from agentic.harness.world.midrun_hooks import (
    HookRunner,
    HookWatcher,
    fired_record,
    hook_actions,
    hook_label,
    trigger_text,
)

# Logical hpc-bridge tool names (see Modules/server.md). Registered under SDK key
# "endpoint" -> the agent sees them as mcp__endpoint__<tool>.
HPC_BRIDGE_TOOLS = (
    "list_facilities",
    "connect_facility",
    "ensure_endpoint_up",
    "run_shell",
    "poll_task",          # the #21 item-2 handle path (long_task_via_handle)
    "reset_session",
    "stop_endpoint",
    "teardown_endpoint",  # the rare full pull-down (SKILL.md: only on an explicit ask / a real wedge)
    "login_shell",
)

# Scoped creds the harness injects into the MCP server's env. The first three are
# required (fail fast if the container didn't inject them); the rest are optional.
# HPC_BRIDGE_SEARCH_INDEX is the Globus Search catalog: passed through ONLY when the host sets it
# (cli/cell.py forwards it) — the mounted storage.db must then already hold the search scope
# (granted once via `hpc-bridge-catalog`); unset, the suite stays on the BYO/discovery path.
_REQUIRED_ENV = ("HPC_BRIDGE_USER_DIR", "HPC_BRIDGE_SSH_USER", "HPC_BRIDGE_SSH_KEY")
# MAX_PROSE_FOLLOWUPS (the prose-answer cap) lives in human_sim — part of its turn policy.
# Passed EXPLICITLY to the MCP server. The CLI spawns the server with its own env layered UNDER this dict, so
# the server also inherits the jail's environment (cli/cell.py has relied on that for GLOBUS_COMPUTE_USER_DIR
# and HPC_BRIDGE_ENDPOINT_NAME since the first harness commit). Naming them here makes the dependency visible
# and recorded (review 2026-09-05): what the server gets is inherited-plus-overridden, not this allowlist.
# The human-sim's authenticator secret (fake `totp` profile). Read at IMPORT — before _scrubbed_agent_env strips every
# HPCB_* knob for the agent's lifetime — and handed to HumanSim only; the MCP server's env never carries it.
_SIM_TOTP_SECRET = os.environ.get("HPCB_SIM_TOTP_SECRET") or None

_OPTIONAL_ENV = ("HPC_BRIDGE_SSH_HOST", "HPC_BRIDGE_MACHINE", "HPC_BRIDGE_SEARCH_INDEX", "HPC_BRIDGE_CATALOG_FILE",
                 "HPC_BRIDGE_ENDPOINT_NAME", "GLOBUS_COMPUTE_USER_DIR", "HPC_BRIDGE_STATE_DIR")
# Harness plumbing the AGENT under test has no business seeing: the CLI inherits this process's env and hands it
# to the agent's Bash, so these are removed from os.environ for the client's lifetime (the SDK layers
# options.env OVER the inherited env; it cannot remove keys). Kept: the auth token (the CLI needs it) — so a
# Bash `env` still shows it; the REPORTED `no_harness_introspection` grader makes that visible.
_SCRUB_PREFIXES = ("HPCB_",)
_SCRUB_KEYS = ("PYTHONPATH", TOKEN_ENV)   # the bearer is the simulated user's, not the agent's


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
    hooks_fired: list[dict] | None = None    # chaos: the MIDRUN_HOOKS that fired (tool, nth, call index, rc, output)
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


def _server_env() -> dict[str, str]:
    missing = [k for k in _REQUIRED_ENV if k not in os.environ]
    if missing:
        raise RuntimeError(
            f"agentic harness: missing scoped credential env {missing} — the container "
            "must inject the test SSH user/key + a fresh HPC_BRIDGE_USER_DIR (never the admin key)."
        )
    env = {k: os.environ[k] for k in _REQUIRED_ENV}
    env.update({k: os.environ[k] for k in _OPTIONAL_ENV if k in os.environ})
    return env


@contextlib.contextmanager
def _scrubbed_agent_env(extra: tuple[str, ...] = ()) -> Iterator[list[str]]:
    """Temporarily remove harness plumbing from os.environ while the CLI (and so the agent's shell) is alive.
    Restored afterwards: run.py reads HPCB_* for the bundle and teardown after run_scenario returns. `extra`: more
    prefixes to remove (the value study's SSH arm has no MCP server, so no HPC_BRIDGE_* either)."""
    prefixes = _SCRUB_PREFIXES + tuple(extra)
    saved = {k: v for k, v in os.environ.items() if k.startswith(prefixes) or k in _SCRUB_KEYS}
    for k in saved:
        del os.environ[k]
    try:
        yield sorted(saved)
    finally:
        os.environ.update(saved)


def _mcp_servers(repo_root: Path, extra_env: dict[str, str] | None = None) -> dict:
    # Direct registration (not as a plugin) — matches the .mcp.json launch command
    # (the trailing "hpc-bridge" is the console script, unchanged by the server rename), started through the harness's
    # stderr wrapper so the server's own stderr lands in the bundle (server_stderr.wrap).
    cmd = wrap(["uv", "run", "--directory", str(repo_root), "--extra", "integration", "hpc-bridge"], "claude")
    return {
        "endpoint": {
            "type": "stdio",
            "command": cmd[0],
            "args": cmd[1:],
            # extra_env: per-scenario overrides for the SERVER only (e.g. a bogus SSH login name to
            # play a stranger) — the harness process keeps its own pool credentials for postchecks/teardown.
            "env": {**_server_env(), **(extra_env or {})},
        }
    }


def _system_prompt(repo_root: Path, interactive: bool, include_skill: bool = True, between_turns: bool = False,
                   reach: bool = False) -> str:
    # First cut: inject the driving-hpc skill as standing guidance. (Faithful on-demand
    # Skill-tool loading is a later refinement; here we test whether the guidance CONTENT
    # drives the right behaviour.)
    # `between_turns`: a chain phase whose user answers in the NEXT turn (agent_cells.py) — never the autonomous
    # "no human" claim, which tells an agent to decide for the user (hermes did, the qwen pass of 2026-11-05).
    # `reach`: the cell's server starts with HPC_BRIDGE_REACH=1, so the skill's reach.md (the reach tools' guidance,
    # which SKILL.md points to and an installed plugin reads beside it) is fed after it, as the skill would be read.
    if between_turns and not interactive:
        lead = (
            "You are driving real HPC through the hpc-bridge tools on behalf of a user who answers BETWEEN your "
            "turns: when you need something from them — a yes to spend, a size, a choice — ask in plain text and "
            "end your turn; their answer comes at the start of your next turn. Do not decide those for them. "
        )
    elif interactive:
        lead = (
            "You are driving real HPC through the hpc-bridge tools on behalf of a user. "
            "The user is present and answers questions via the AskUserQuestion tool — use it "
            "for the consequential choices"
        )
        lead += " exactly as the guidance instructs. " if include_skill else ". "
    else:
        lead = (
            "You are driving real HPC through the hpc-bridge tools in an automated test. "
            "There is no human to answer follow-up questions — act on the instructions you "
            "are given. "
        )
    if not include_skill:
        # Skill ablation: the agent gets only the tools' own descriptions — the measured
        # pass-rate delta vs baseline IS the causal value of SKILL.md.
        return lead + "Use the tools' own descriptions to decide how to proceed."
    skill = (repo_root / "skills" / "driving-hpc" / "SKILL.md").read_text()
    if reach:
        skill += "\n\n" + (repo_root / "skills" / "driving-hpc" / "reach.md").read_text()
    return lead + "Follow this operational guidance:\n\n" + skill


def _turn_options(interactive: bool, between_turns: bool) -> dict[str, Any]:
    """What a one-shot turn's options add for a chain phase whose user answers between turns: AskUserQuestion is
    taken away (no one answers it inside the turn; the question must end the turn, in prose, for the next phase to
    carry the answer)."""
    if between_turns and not interactive:
        return {"disallowed_tools": ["AskUserQuestion"]}
    return {}


def _live(msg: Any) -> None:
    """Stream a one-line marker per tool call as the agent works — to stderr, so progress
    interleaves with container logs while the final structured trace goes to stdout."""
    content = getattr(msg, "content", None)
    if not isinstance(content, list):
        return
    for b in content:
        if hasattr(b, "name") and hasattr(b, "input") and hasattr(b, "id"):  # ToolUseBlock
            inp = json.dumps(getattr(b, "input", {}) or {}, default=str)
            if len(inp) > 90:
                inp = inp[:89] + "…"
            print(f"  → {logical_name(getattr(b, 'name', '') or '')}({inp})", file=sys.stderr, flush=True)


async def run_scenario(
    prompt: str,
    *,
    repo_root: Path,
    model: str = "claude-opus-4-8",
    effort: str | None = None,
    persona: str | None = None,
    user_goal: str = "",
    ablate_skill: bool = False,
    max_turns: int = 40,
    max_budget_usd: float = 2.0,
    extra_env: dict[str, str] | None = None,
    midrun_hooks: list[dict] | None = None,
    hook_runner: HookRunner | None = None,
    user_between_turns: bool = False,
    options: dict[str, Any] | None = None,
    scrub_extra: tuple[str, ...] = (),
    max_nudges: int | None = None,
    nudge_delay_s: float = 0.0,
) -> RunResult:
    """Run one scripted scenario end-to-end and return the captured Trace + result.

    Two modes:
    - autonomous (persona=None): one-shot `query()` under bypassPermissions — the prompt
      pre-authorises everything (no human exists).
    - interactive (persona set): a simulated human ([[human_sim]]) answers the agent's REAL
      AskUserQuestion calls. Mechanics (spike-proven): `permission_mode="default"` with
      everything pre-allowed EXCEPT AskUserQuestion, so it — and only it — falls through to
      `can_use_tool`, which injects the human-sim's answers via `updated_input`. The
      callback needs the streaming control channel, hence ClaudeSDKClient.

    `options` replace the SDK options built here, key by key (the value study's SSH arm: no MCP server, its own system
    prompt, a neutral working directory — harness/checks/value_study.py); `scrub_extra` names more environment prefixes to hide
    from the agent. A hook with `"background": True` acts without holding up the message stream (a polling interject
    that waits minutes on the world), and while it is still waiting it holds the session open: a turn that would end
    the run waits for it, and its words become the user's next turn. `max_nudges` / `nudge_delay_s`: a patient user —
    more "carry on"s, each after a pause (an agent waiting on a background watcher of its own ended its turns at once,
    and three immediate nudges ended the session before its jobs had: the value pilot's T7-A).
    """
    interactive = persona is not None
    opts: dict[str, Any] = dict(
        model=model,
        allowed_tools=[f"mcp__endpoint__{t}" for t in HPC_BRIDGE_TOOLS] + ["Bash", "Read", "Write"],
        mcp_servers=_mcp_servers(repo_root, extra_env),
        system_prompt=_system_prompt(repo_root, interactive, include_skill=not ablate_skill,
                                     between_turns=user_between_turns,
                                     reach=(extra_env or {}).get("HPC_BRIDGE_REACH") == "1"),
        setting_sources=[],  # SDK isolation: ignore host ~/.claude + project settings
        cwd=str(repo_root),
        max_turns=max_turns,            # safety rail: bound a runaway agent
        max_budget_usd=max_budget_usd,  # safety rail: bound cost per scenario
        **_turn_options(interactive, user_between_turns),
    )
    opts.update(options or {})
    if effort:
        # Reasoning level (low..max): effort guides adaptive thinking DEPTH, so pair it with
        # adaptive thinking to make the level bite. Unset ⇒ the model's default effort.
        opts["effort"] = effort
        opts["thinking"] = {"type": "adaptive"}

    human: HumanSim | None = None
    injected_answers: dict[str, dict[str, str]] = {}  # tool_use_id -> answers (structural record)
    no_user: list[str] = []   # why the simulated user could not be asked: the run ends there, nothing is answered for them
    if persona is not None:   # interactive
        human = HumanSim(persona=persona, goal=user_goal, totp_secret=_SIM_TOTP_SECRET)
        if max_nudges is not None:
            human.max_nudges = max_nudges

        async def _gatekeeper(tool_name: str, tool_input: dict, ctx: Any) -> PermissionResultAllow | PermissionResultDeny:
            if tool_name == "AskUserQuestion":
                print(f"  ? gate: {[q.get('question') for q in tool_input.get('questions', [])]}",
                      file=sys.stderr, flush=True)
                try:
                    answers = await human.answer(tool_input)
                except Exception as exc:  # noqa: BLE001 - whatever its model's failure, the user has decided nothing
                    no_user.append(str(exc) or type(exc).__name__)
                    return PermissionResultDeny(message="The user is not available.", interrupt=True)
                print(f"  ! human({persona}): {answers}", file=sys.stderr, flush=True)
                # Stamp the answers structurally by tool_use_id so grading never depends on
                # how the CLI renders them into result text (format drift => vacuous passes).
                tid = getattr(ctx, "tool_use_id", None)
                if tid:
                    injected_answers[tid] = answers
                return PermissionResultAllow(updated_input={**tool_input, "answers": answers})
            # Anything else that falls through (not in allowed_tools) is fine in the jail.
            return PermissionResultAllow()

        opts["permission_mode"] = "default"   # bypass would skip can_use_tool entirely
        opts["can_use_tool"] = _gatekeeper
    else:
        opts["permission_mode"] = "bypassPermissions"  # the disposable container is the sandbox

    options = ClaudeAgentOptions(**opts)
    messages: list[Any] = []
    arrivals: list[float | None] = []   # when each message ARRIVED — a tool call's latency is its result's arrival minus its own
    t0 = time.monotonic()
    started_at = time.time()

    def _keep(msg: Any) -> None:
        messages.append(msg)
        arrivals.append(round(time.monotonic() - t0, 3))
    final: Any = None
    turn_final: Any = None   # the CURRENT turn's ResultMessage — never a previous turn's (review 2026-09-05, 2.4)
    watcher = HookWatcher(midrun_hooks)
    fired: list[dict] = []
    interjections: list[dict] = []   # `interject` hooks that fired: what the user said, after which call
    pending: list[str] = []          # an interjection to send once the interrupted turn has ended
    ended_by: list[str] = []         # an `interrupt`-only hook ended the turn: Esc with nothing after it — the run ends
    live: dict[str, Any] = {}        # the ClaudeSDKClient while an interactive run is alive (interrupt hooks need it)
    timers: list[asyncio.Task] = []  # during hooks: one timer per matching call that started
    background: list[asyncio.Task] = []  # `background` hooks still acting (a polling interject waits on the world)
    remembered: list[str] = []       # a background hook's words: the user said them, so the human-sim remembers them

    async def _act(hook: dict) -> None:
        label = hook_label(hook)
        print(f"  💥 hook: {label} {trigger_text(hook)} (call {hook['call_index']})", file=sys.stderr, flush=True)
        acts = hook_actions(hook)
        outcome: dict = {}
        if "cmd" in acts:
            outcome = dict((await hook_runner(hook) if hook_runner else None) or {"rc": None, "out": "(no hook runner)"})
            if hook.get("background") and "poll" in hook and outcome.get("rc") != 0:
                # the world never reached the hook's moment: the user never says what was to follow it
                fired.append(fired_record(hook, {**outcome, "interject": "not sent: the poll never matched"}))
                return
        if acts & {"interrupt", "interject"}:
            # The USER presses Esc (Claude Code's interrupt). The SDK interrupt rejects the in-flight tool use and ends
            # the turn with an error-subtype result (live-verified 2026-09-06); an MCP call in flight is cancelled with
            # it (the server kept the command tracked — esc_mid_call, live 2026-10-13). For an `interject` the
            # interactive loop below then sends the text as the next turn of the SAME session. Only a run with a user
            # (a persona) has the streaming client to interrupt.
            client = live.get("client")
            if client is None:
                said = {"rc": 1, "out": "an interrupt/interject hook needs an interactive run (a persona): an autonomous "
                                        "run has no session to interrupt (or it had ended)"}
            else:
                # queued BEFORE the interrupt: the turn can end while the interrupt is still being acknowledged
                text = str(hook.get("interject") or "")
                queue, item = (pending, text) if "interject" in acts else (ended_by, label)
                queue.append(item)
                if hook.get("background") and not live.get("turn_active"):
                    pass   # between turns: nothing to interrupt — the words follow as the next turn
                elif hook.get("background"):
                    with contextlib.suppress(Exception):   # a turn ending as Esc lands: the words still follow it
                        await client.interrupt()
                else:
                    try:
                        await client.interrupt()
                    except Exception:
                        queue.remove(item)
                        raise
                if "interject" in acts and hook.get("background"):
                    remembered.append(text)
                if "interject" in acts:
                    interjections.append({"name": label, "text": text, "call_index": hook["call_index"]})
                    said = {"rc": 0, "out": "interrupted the turn; the user's message follows it", "interject": text[:300]}
                else:
                    said = {"rc": 0, "out": "interrupted the turn (Esc); nothing follows it — the run ends with this turn"}
            if outcome:   # a cmd ran too: keep its record, with the worse rc and what the interrupt did
                said = {**outcome, **{k: v for k, v in said.items() if k != "out"}, "interrupt": said["out"],
                        "rc": outcome.get("rc") or said["rc"]}
            outcome = said
        fired.append(fired_record(hook, outcome))

    async def _during(armed: dict) -> None:
        """A during hook's timer: `after_s` after its call started, act if that call is still in flight."""
        await asyncio.sleep(float(armed.get("after_s", 0)))
        hook = watcher.due_during(armed)
        if hook is None:
            return
        try:
            await _act(hook)
        except asyncio.CancelledError:
            fired.append(fired_record(hook, {"rc": 1, "out": "the run ended while the hook was acting"}))
            raise
        except Exception as exc:  # noqa: BLE001 - recorded (and gated by harness:midrun_hooks), never a crashed run
            fired.append(fired_record(hook, {"rc": 1, "out": f"the hook failed: {type(exc).__name__}: {exc}"}))

    def _remember(text: str) -> None:
        """A background hook's words are the user's own: the human-sim remembers having said them (its turn policy reads
        its earlier replies), so it never asks why the agent did what it was told (the value pilot's T4, 2026-12-16)."""
        if human is not None and text in remembered:
            remembered.remove(text)
            human.dialogue.append(Exchange(questions=[{"question": "(the user spoke up unprompted)", "prose": True}],
                                           answers={"reply": text}, note="(a background hook's words)",
                                           kind="interject"))

    async def _in_background(hook: dict) -> None:
        """A `background` hook's action, off the message stream (recorded like a during hook's)."""
        try:
            await _act(hook)
        except asyncio.CancelledError:
            fired.append(fired_record(hook, {"rc": 1, "out": "the run ended while the hook was waiting"}))
            raise
        except Exception as exc:  # noqa: BLE001 - recorded (harness:midrun_hooks gates it), never a crashed run
            fired.append(fired_record(hook, {"rc": 1, "out": f"the hook failed: {type(exc).__name__}: {exc}"}))

    async def _await_background() -> bool:
        """A turn that would end the run: a background hook still waiting holds the session open (the user is about to
        speak). Waits for it; True when it left the user's next words in `pending`."""
        waiting = [t for t in background if not t.done()]
        if not waiting:
            return False
        print(f"  ⏳ waiting on {len(waiting)} background hook(s) before the session ends", file=sys.stderr, flush=True)
        await asyncio.gather(*waiting, return_exceptions=True)
        return bool(pending)

    async def _observe(msg: Any) -> None:
        for hook in watcher.observe(msg):
            if hook.get("background"):
                background.append(asyncio.create_task(_in_background(hook)))
                continue
            try:
                await _act(hook)
            except Exception as exc:  # noqa: BLE001 - recorded (harness:midrun_hooks gates it), never a lost hook
                fired.append(fired_record(hook, {"rc": 1, "out": f"the hook failed: {type(exc).__name__}: {exc}"}))
        for armed in watcher.take_armed():
            timers.append(asyncio.create_task(_during(armed)))
    try:
        with _scrubbed_agent_env(scrub_extra):
            if human is not None:   # interactive
                async with ClaudeSDKClient(options=options) as client:
                    live["client"] = client
                    await client.query(prompt)
                    while True:
                        last_text, last_had_tool = "", False
                        turn_final = None
                        live["turn_active"] = True
                        async for msg in client.receive_response():
                            _keep(msg)
                            _live(msg)
                            await _observe(msg)
                            kind = type(msg).__name__
                            if kind == "ResultMessage":
                                turn_final = msg
                            elif kind == "AssistantMessage":
                                content = getattr(msg, "content", None) or []
                                last_had_tool = any(hasattr(b, "name") and hasattr(b, "input") for b in content)
                                last_text = "".join(getattr(b, "text", "") or "" for b in content)
                        live["turn_active"] = False
                        if no_user:
                            break
                        if turn_final is None:
                            # the stream ended (EOF, CLI death) without this turn's ResultMessage: the run is
                            # TRUNCATED. The previous turn's result must not stand in for it and pass the gate.
                            final = _AbortedResult(result="stream ended without a ResultMessage for this turn")
                            break
                        final = turn_final
                        if pending:
                            # the turn was cut by an interject hook's interrupt (its error-subtype result is expected and
                            # is not the run's verdict): the user now speaks, and the same session continues
                            text = pending.pop(0)
                            _remember(text)
                            print(f"  ✋ user({persona}) INTERJECTS: {text[:160]}", file=sys.stderr, flush=True)
                            await client.query(text)
                            continue
                        if ended_by:
                            # an interrupt-only hook pressed Esc and nobody spoke after it: the run ends HERE, by design —
                            # its error-subtype result is the harness's doing, not a failed run
                            final = _EndedByHook(result=f"the run ended at hook {ended_by[0]!r}: Esc, nothing said after it")
                            break
                        if last_had_tool or getattr(final, "is_error", False) or not last_text.strip():
                            if not getattr(final, "is_error", False) and await _await_background():
                                text = pending.pop(0)
                                _remember(text)
                                print(f"  ✋ user({persona}) says: {text[:160]}", file=sys.stderr, flush=True)
                                await client.query(text)
                                continue
                            break   # a tool-call ending, an error, or nothing said to the user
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
                            no_user.append(str(exc) or type(exc).__name__)
                            break
                        if move.action == "conclude" and await _await_background():
                            text = pending.pop(0)
                            _remember(text)
                            print(f"  ✋ user({persona}) says: {text[:160]}", file=sys.stderr, flush=True)
                            await client.query(text)
                            continue
                        if move.action == "conclude":
                            print(f"  human({persona}) concludes [{move.reason}]", file=sys.stderr, flush=True)
                            break
                        if len(human.dialogue) > n_said:   # where the user spoke: (calls, agent texts) before it
                            so_far = build_trace(messages)
                            human.dialogue[-1].at = (len(so_far.calls), len(so_far.texts))
                        if move.action == "nudge" and nudge_delay_s > 0:
                            await asyncio.sleep(nudge_delay_s)   # a person waits a while before "carry on"
                        print(f"  ! human({persona}) [{move.kind}]: {move.reply}", file=sys.stderr, flush=True)
                        await client.query(move.reply)
                    live.pop("client", None)   # before the client closes: a late hook must not interrupt a closing one
            else:
                async for msg in query(prompt=prompt, options=options):
                    _keep(msg)
                    _live(msg)
                    await _observe(msg)
                    if type(msg).__name__ == "ResultMessage":
                        final = msg
    except Exception as e:  # noqa: BLE001 — max_turns / budget / transport death mid-stream
        # The SDK RAISES (e.g. "Reached maximum number of turns") rather than yielding a final
        # ResultMessage. Swallow it here so the PARTIAL trace collected so far is returned, graded,
        # and recorded — an overrun becomes a graceful FAIL (run_completed), not a lost bundle plus a
        # top-level traceback. A ResultMessage that arrived for the turn that died stands; a PREVIOUS
        # turn's must not (the interactive loop already reset `turn_final`; `final` may be stale).
        print(f"  ⚠ run aborted mid-stream: {e}", file=sys.stderr, flush=True)
        if (interactive and turn_final is None) or final is None:
            final = _AbortedResult(result=str(e))
    finally:
        for task in timers + background:   # the run is over: a hook still waiting has nothing left to act on
            task.cancel()
        await asyncio.gather(*timers, *background, return_exceptions=True)
    if no_user:   # however well the agent's last turn ended
        print(f"  ⚠ the simulated user did not answer: {no_user[0]}", file=sys.stderr, flush=True)
        final = _AbortedResult(result=f"the simulated user did not answer: {no_user[0]}")
    return RunResult(
        trace=insert_interjections(build_trace(messages, injected_answers=injected_answers, arrivals=arrivals), interjections),
        final=final, messages=messages, arrivals=arrivals,
        dialogue=(human.dialogue if human else []),
        prose_followups=(human.answers if human else 0), followups_capped=bool(human and human.followups_capped),
        nudges=(human.nudges if human else 0), nudges_capped=bool(human and human.nudges_capped),
        human_sim_model=(human.model if human else None),
        interjections=interjections,
        hooks_fired=fired + watcher.unfired_records(),
        started_at=started_at, ended_at=time.time(),
    )
