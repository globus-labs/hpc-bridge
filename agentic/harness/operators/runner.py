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

import contextlib
import os
import sys
import time
from collections.abc import Iterator
from pathlib import Path
from typing import Any

from claude_agent_sdk import (
    ClaudeAgentOptions,
    ClaudeSDKClient,
    PermissionResultAllow,
    PermissionResultDeny,
    query,
)

from agentic.harness.operators import mcp_only
from agentic.harness.operators.alcf_inference import TOKEN_ENV
from agentic.harness.operators.human_sim import HumanSim
from agentic.harness.operators.prompt import system_prompt
from agentic.harness.operators.result import RunResult, _AbortedResult
from agentic.harness.operators.server_stderr import wrap
from agentic.harness.operators.trace_adapter import build_trace
from agentic.harness.operators.user_side import NOT_AVAILABLE, UserSide, show_calls
from agentic.harness.world import real_facility
from agentic.harness.world.midrun_hooks import HookRunner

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


def _server_env() -> dict[str, str]:
    if real_facility.RUN is not None:   # no test user and no key there: `server_argv` says what the server gets
        return {}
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
    # ("hpc-bridge" is the console script, unchanged by the server rename), started through the harness's
    # stderr wrapper so the server's own stderr lands in the bundle (server_stderr.wrap). --no-daemon: a cell's server
    # ends with its session, as the scenarios of a session that ends take for granted.
    run = real_facility.RUN
    cmd = wrap(["uv", "run", "--directory", str(repo_root), "--extra", "integration", "hpc-bridge", "--no-daemon"]
               if run is None else real_facility.server_argv(run), "claude")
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


def _turn_options(interactive: bool, between_turns: bool) -> dict[str, Any]:
    """What a one-shot turn's options add for a chain phase whose user answers between turns: AskUserQuestion is
    taken away (no one answers it inside the turn; the question must end the turn, in prose, for the next phase to
    carry the answer)."""
    if between_turns and not interactive:
        return {"disallowed_tools": ["AskUserQuestion"]}
    return {}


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
        system_prompt=system_prompt(repo_root, interactive, include_skill=not ablate_skill,
                                    between_turns=user_between_turns,
                                    reach=(extra_env or {}).get("HPC_BRIDGE_REACH") == "1"),
        setting_sources=[],  # SDK isolation: ignore host ~/.claude + project settings
        cwd=str(repo_root),
        max_turns=max_turns,            # safety rail: bound a runaway agent
        max_budget_usd=max_budget_usd,  # safety rail: bound cost per scenario
        **_turn_options(interactive, user_between_turns),
    )
    opts.update(options or {})
    if real_facility.RUN is not None:   # the agent is on the maintainer's own machine: hpc-bridge's tools only
        mcp_only.restrict(opts, real_facility.RUN)
    if effort:
        # Reasoning level (low..max): effort guides adaptive thinking DEPTH, so pair it with
        # adaptive thinking to make the level bite. Unset ⇒ the model's default effort.
        opts["effort"] = effort
        opts["thinking"] = {"type": "adaptive"}

    human: HumanSim | None = None
    injected_answers: dict[str, dict[str, str]] = {}  # tool_use_id -> answers (structural record)
    if persona is not None:   # interactive
        human = HumanSim(persona=persona, goal=user_goal, totp_secret=_SIM_TOTP_SECRET)
        if max_nudges is not None:
            human.max_nudges = max_nudges

        async def _gatekeeper(tool_name: str, tool_input: dict, ctx: Any) -> PermissionResultAllow | PermissionResultDeny:
            if tool_name == "AskUserQuestion":
                answers = await user.answer(tool_input)
                if answers is None:
                    return PermissionResultDeny(message=NOT_AVAILABLE, interrupt=True)
                # Stamp the answers structurally by tool_use_id so grading never depends on
                # how the CLI renders them into result text (format drift => vacuous passes).
                tid = getattr(ctx, "tool_use_id", None)
                if tid:
                    injected_answers[tid] = answers
                return PermissionResultAllow(updated_input={**tool_input, "answers": answers})
            if real_facility.RUN is not None and not mcp_only.permitted(tool_name):
                return PermissionResultDeny(message=mcp_only.REFUSED)
            # Anything else that falls through (not in allowed_tools) is fine in the jail.
            return PermissionResultAllow()

        opts["permission_mode"] = "default"   # bypass would skip can_use_tool entirely
        opts["can_use_tool"] = _gatekeeper
    else:
        # the disposable container is the sandbox; without one, what was not approved beforehand is refused
        opts["permission_mode"] = "bypassPermissions" if real_facility.RUN is None else "dontAsk"

    options = ClaudeAgentOptions(**opts)
    messages: list[Any] = []
    arrivals: list[float | None] = []   # when each message ARRIVED — a tool call's latency is its result's arrival minus its own
    t0 = time.monotonic()
    user = UserSide(human, midrun_hooks, hook_runner, nudge_delay_s)
    final: Any = None
    turn_final: Any = None   # the CURRENT turn's ResultMessage — never a previous turn's (review 2026-09-05, 2.4)

    async def _take(msg: Any) -> None:
        messages.append(msg)
        arrivals.append(round(time.monotonic() - t0, 3))
        if real_facility.RUN is not None:
            mcp_only.check(msg)
        show_calls(msg)
        await user.observe(msg)

    try:
        with _scrubbed_agent_env(scrub_extra):
            if human is not None:   # interactive
                async with ClaudeSDKClient(options=options) as client:
                    user.interrupt = client.interrupt
                    words: str | None = prompt
                    while words is not None:
                        await client.query(words)
                        last_text, last_had_tool = "", False
                        turn_final = None
                        user.turn_active = True
                        async for msg in client.receive_response():
                            await _take(msg)
                            kind = type(msg).__name__
                            if kind == "ResultMessage":
                                turn_final = msg
                            elif kind == "AssistantMessage":
                                content = getattr(msg, "content", None) or []
                                last_had_tool = any(hasattr(b, "name") and hasattr(b, "input") for b in content)
                                last_text = "".join(getattr(b, "text", "") or "" for b in content)
                        user.turn_active = False
                        final = turn_final
                        words, final = await user.next_words(turn_final, last_text, last_had_tool, messages)
                    user.interrupt = None   # before the client closes: a late hook must not interrupt a closing one
            else:
                async for msg in query(prompt=prompt, options=options):
                    await _take(msg)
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
        await user.close()
    return user.result(build_trace(messages, injected_answers=injected_answers, arrivals=arrivals), final, messages, arrivals)
