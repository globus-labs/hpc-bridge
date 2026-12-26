"""A scenario of several phases: one operator session after another, with an interphase between them.

Each phase may name its own prompt, script, operator and server release; `run_chain` runs them in turn and `_combine`
makes the one result that is graded.
"""
from __future__ import annotations

import asyncio
import sys
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any

from agentic.harness import provenance
from agentic.harness.checks.invariants import Result, ToolCall, Trace
from agentic.harness.spec import ScenarioSpec
from agentic.harness.world import postchecks, setup

if TYPE_CHECKING:   # runner.py needs the agent SDK, which only the jail has: imported where it is used
    from agentic.harness.operators.runner import RunResult


def _combine(results: list[RunResult], labels: list[str] | None = None,
             prompts: list[str | None] | None = None) -> RunResult:
    """Merge a chain's per-phase RunResults into one for grading: concatenated calls / messages /
    dialogue, and a `final` that surfaces the FIRST errored phase — so an early-phase failure
    can't hide behind a healthy last phase's result. Each call is stamped with its 0-based
    phase index (`ToolCall.phase`) so chain graders can key on "phase 2's first connect" rather
    than infer the boundary from call order (`trace_adapter.trace_from_bundle` recovers the same
    stamp offline from the per-session `init` messages). Each of the agent's texts is stamped too
    (`Trace.text_phase`): a text said before a phase's first call has the same place among the
    calls as the last words of the phase before it, and only the stamp tells them apart.

    `labels` (a chain whose phases have different operators — `phase_spec`): each phase's messages open with a marker
    row, `{"chain_phase": k, "operator": <label>}`, since each phase's record is its own operator's layout (a script's
    or a CLI's steps-and-journal rows, the Claude SDK's stream) and no one sniff reads them all; regrade.bundle_trace
    splits the bundle on the markers and rebuilds each phase with its own reader. `prompts`: the prompt a phase was
    given when it was COMPOSED from the conversation so far (a callable phase prompt — the agent cells' follow-up
    turns, agent_cells.py), kept in its marker as `prompt` so the bundle shows what the agent was told."""
    calls: list[ToolCall] = []
    text_at: list[int] = []
    text_phase: list[int] = []
    for k, r in enumerate(results):
        at = getattr(r.trace, "text_at", None) or []
        if len(at) == len(r.trace.texts):   # positions, shifted past the earlier phases' calls
            text_at += [len(calls) + n for n in at]
        text_phase += [k] * len(getattr(r.trace, "texts", []))
        for c in r.trace.calls:
            c.phase = k
            calls.append(c)
    texts = [x for r in results for x in getattr(r.trace, "texts", [])]  # the agent's words survive a chain too
    if len(text_at) != len(texts):
        text_at = []   # a phase without positions: unknown for the whole chain
    if labels is not None and len(labels) == len(results):
        def marker(k: int) -> dict:
            said = (prompts or [])[k] if k < len(prompts or []) else None
            return {"chain_phase": k, "operator": labels[k], **({"prompt": said} if said else {})}
        messages = [m for k, r in enumerate(results) for m in [marker(k), *r.messages]]
    else:
        messages = [m for r in results for m in r.messages]
    # stamps restart per session (each phase is its own agent session); a result without stamps pads with None
    arrivals = [t for r in results for t in ((r.arrivals or []) + [None] * (len(r.messages) - len(r.arrivals or [])))]
    dialogue = [d for r in results for d in (r.dialogue or [])]
    errored = [r for r in results if r.final is None or getattr(r.final, "is_error", False)]
    final = (errored[0] if errored else results[-1]).final
    scripted = [k for k, label in enumerate(labels or []) if str(label).startswith("script")]
    from agentic.harness.operators.runner import RunResult

    return RunResult(trace=Trace(calls, texts, text_at, text_phase=text_phase, scripted_phases=scripted), final=final,
                     messages=messages, dialogue=dialogue, arrivals=arrivals)


def phase_spec(phase: str | dict[str, Any], fill: Callable[[str], str] = lambda x: x) -> dict:
    """One PHASES entry as a dict. A string is a prompt for the cell's own operator (every chain before 2026-10-30); a
    dict may also name ANOTHER operator for its phase — `{"operator": "script", "script": <async fn(ops)>, "server":
    "previous"}` runs a scripted session (script_runner), on an older hpc-bridge release when `server` says so —
    `previous`, or a version prev_release.PINNED carries (the returning-user cells' first session, written by the plugin
    the user had before), with `env` added to that server's environment — and a condition: `"when": fn(trace so far)
    -> bool` runs the phase only when it holds (the returning-user agent cells' follow-up turn, after the agent stopped
    to ask the user to act). `"premise": True`: the phases after it are graded against what it leaves, so when it does
    not finish the chain stops and the run is SETUP FAILED (the review of 2026-10-30: session 1's failure was graded
    FAILED on session 2's rows). `label` names it in the output.

    `prompt` may be a callable, `fn(trace so far) -> str`: the prompt is then COMPOSED when the phase runs — the agent
    cells' follow-up turns (agent_cells.py) replay the conversation so far and add the simulated user's answer to
    what the agent's last turn left open. The run's tokens are filled into what it returns. `"user_between_turns":
    True` says the user answers in the NEXT phase: the operator is then never told there is no human, and loses any
    tool that would answer for the user (`run_chain` passes it on)."""
    if isinstance(phase, str):
        return {"prompt": fill(phase)}
    spec = dict(phase)
    if spec.get("script") is not None and spec.get("operator", "script") != "script":
        raise ValueError(f"a phase with a script runs under the script operator, not {spec.get('operator')!r}")
    if spec.get("script") is not None:
        spec["operator"] = "script"
    if callable(spec.get("prompt")):
        compose = spec["prompt"]
        spec["prompt"] = lambda trace, _compose=compose: fill(_compose(trace))
        spec["composed"] = True
    elif spec.get("prompt"):
        spec["prompt"] = fill(spec["prompt"])
    from agentic.harness.world.prev_release import PINNED, PREVIOUS
    if spec.get("server", "current") not in ("current", PREVIOUS, *PINNED):
        raise ValueError(f"a phase's server is 'current', {PREVIOUS!r} or a pinned release {PINNED}, "
                         f"not {spec.get('server')!r}")
    return spec


@dataclass
class InterphaseContext:
    """What an INTERPHASE_SETUP callable is handed: the index of the phase about to run, the chain's trace so far (every
    phase that ran, stamped), the harness' world channel (`ssh(cmd, timeout, host)`, as the pool user) and the
    round-robin pool's login nodes."""
    next_phase: int
    trace: Trace
    ssh: Callable[..., tuple[int, str]]
    login_hosts: list[str]


def server_release(slot: str, root: Path | None = None) -> dict:
    """What a scripted phase's server is (recorded in its head row, `server_release`; graded by `harness:phase_server`):
    the slot it was asked for, the version that slot should carry (`want`: this checkout's pyproject version, the
    export's VERSION, or the pinned version itself), the version the installed package reports (`version`), and whether
    they agree — and, for an older release, whether it IS older than this checkout (the review of 2026-10-30: nothing
    said which version session 1 ran)."""
    from agentic.harness.world.prev_release import (
        ROOT,
        installed,
        installed_version,
        pyproject_version,
        slot_dir,
        version_key,
    )
    current = pyproject_version(provenance.REPO_ROOT)
    if slot == "current":
        got: str | None = installed_version(provenance.REPO_ROOT / ".venv") or current
        return {"slot": slot, "want": current, "version": got, "current": current, "ok": got == current}
    info = installed(slot, root or ROOT) or {}
    want = slot if slot != "previous" else info.get("version")
    got = installed_version(slot_dir(slot, root or ROOT) / "venv")
    older = bool(got and (version_key(got) or ()) < (version_key(current) or ()))
    return {"slot": slot, "want": want, "version": got, "commit": info.get("commit"), "date": info.get("date"),
            "current": current, "ok": bool(want) and got == want and older}


def phase_server_row(messages: list | None) -> Result | None:
    """`harness:phase_server`: every scripted phase of a chain ran on the server it declared (`server_release`). None
    when no phase recorded one (a chain of agent phases)."""
    rows = [m["server_release"] for m in messages or [] if isinstance(m, dict) and isinstance(m.get("server_release"), dict)]
    if not rows:
        return None
    said = "; ".join(f"{r.get('slot')}: ran {r.get('version') or '(none)'}, want {r.get('want') or '(none)'}"
                     + (f" ({str(r.get('commit'))[:9]})" if r.get("commit") else "") for r in rows)
    return Result("harness:phase_server", all(r.get("ok") for r in rows), said + f" — this checkout: {rows[0].get('current')}")


async def _script_phase(spec: dict, *, facility: str, ssh_host: str, extra_env: dict | None) -> RunResult:
    """A scripted phase of a chain (`phase_spec`): its script against a fresh server — this checkout's, or an older
    release's (prev_release.server_argv: `previous` or a pinned version), which keeps no journal (its steps are the
    record). Its head row says which server it was (`server_release`)."""
    from agentic.harness.operators.script_runner import ScriptAbort, ScriptOps
    from agentic.harness.operators.script_runner import run_scenario as _script_run
    from agentic.harness.world.prev_release import server_argv

    slot = spec.get("server") or "current"
    env = {**(extra_env or {}), **(spec.get("env") or {})} or None
    argv = None
    if slot != "current":
        argv = server_argv(slot)
        if argv is None:
            # no such release in the image (none older than this version, or the export failed): the phase cannot run
            # as declared — an errored phase, never the current code under the other name
            async def _refuse(ops: ScriptOps) -> str:
                raise ScriptAbort(f"this image carries no {slot!r} hpc-bridge release (agentic/.prev-release: "
                                  "prev_release.py export before the build) — the phase cannot run on it")
            r = await _script_run("", repo_root=provenance.REPO_ROOT, script=_refuse, facility=facility,
                                  ssh_host=ssh_host,
                                  world=setup.ssh_run, extra_env=env)
            if r.messages:
                r.messages[0]["server_release"] = server_release(slot)
            return r
    rel = server_release(slot)
    commit = f" at {str(rel['commit'])[:9]}" if rel.get("commit") else ""
    print(f"  (server: {slot} = {rel.get('version')}{commit}{': ' + ' '.join(argv) if argv else ''})")
    r = await _script_run("", repo_root=provenance.REPO_ROOT, script=spec["script"], facility=facility,
                          ssh_host=ssh_host,
                          world=setup.ssh_run, extra_env=env, server_cmd=argv, journal_kept=argv is None)
    if r.messages:
        r.messages[0]["server_release"] = rel
    return r


def phase_label(spec: dict, operator: str) -> str:
    if spec.get("script") is not None:
        return "script" + (f"@{spec['server']}" if spec.get("server", "current") != "current" else "")
    return operator


async def run_chain(phases: list[dict], scen: ScenarioSpec, *, model: str, effort: str | None, persona: str | None,
                    user_goal: str, no_skill: bool, run_agent: Callable[..., Awaitable[RunResult]] | None = None,
                    operator: str = "claude", facility: str = "", ssh_host: str = "") -> RunResult:
    """A cross-restart reuse CHAIN: each phase is a SEPARATE agent session (a fresh MCP server —
    the "restart"), sharing this run's facility id + pool user with NO teardown between. So a
    later phase's cold server must reattach (find_online_endpoint) to the endpoint an earlier
    phase stood up — the inter-agent reuse the intra-agent scenario can't reach. Between phases we
    settle so the just-started endpoint registers 'online' in the web service (else the next phase
    re-bootstraps over SSH instead of reattaching over the web).

    `phases`: `phase_spec` dicts. A phase runs under the cell's operator (`run_agent`, the runner run.py picked), or —
    one with a `script` — under the script operator on the server it names, whatever the cell's operator is: so a
    returning-user cell scripts the session that leaves the world behind, on the plugin the user had before, and puts
    the cell's agent in the session after it. A phase whose `when` does not hold on the trace so far is skipped (said,
    not graded). A phase whose prompt is COMPOSED (`phase_spec`: a callable) gets it from the trace so far, and the
    bundle's marker keeps what it was given. The INTERPHASE_SETUP world changes run before every phase but the first
    that runs.

    A failed interphase, or a `premise` phase that did not finish, stops the chain: the combined result's
    `chain_failure` says which and why, and run.py reports the cell SETUP FAILED (the phases after it would be graded
    against a world nobody made)."""
    delay = max(0, int(scen.interphase_delay_s))
    from agentic.harness.operators.runner import run_scenario

    drive: Callable[..., Awaitable[RunResult]] = run_agent or run_scenario
    mixed = any(spec.get("script") is not None or spec.get("when") is not None for spec in phases)
    results: list[RunResult] = []
    labels: list[str] = []
    prompts: list[str | None] = []
    agent_ran = False
    failure: str | None = None
    for i, spec in enumerate(phases):
        name = spec.get("label") or f"phase {i + 1}"
        when = spec.get("when")
        if when is not None and not when(_combine(results).trace if results else Trace([])):
            print(f"\n=== CHAIN PHASE {i + 1}/{len(phases)} ({name}): SKIPPED — its condition does not hold ===")
            continue
        if results:
            why = await _interphase_setup(scen, next_phase=len(results), trace=_combine(results).trace)
            if why is not None:
                failure = f"the world change before phase {i + 1} ({name}) failed: {why}"
                print(f"  chain ABORTED: {failure} (later phases would be graded against the wrong world)")
                break
            if delay:
                print(f"  … settling {delay}s so the endpoint registers online for the next phase")
                await asyncio.sleep(delay)
        label = phase_label(spec, operator)
        print(f"\n=== CHAIN PHASE {i + 1}/{len(phases)} ({name}; {label}; fresh MCP server) ===")
        composed = None
        if spec.get("script") is not None:
            r = await _script_phase(spec, facility=facility, ssh_host=ssh_host,
                                    extra_env=setup.scenario_server_env(scen))
        else:
            prompt = spec["prompt"]
            if callable(prompt):   # a follow-up turn: composed from the conversation so far
                composed = prompt = prompt(_combine(results).trace if results else Trace([]))
                print(f"  composed prompt ({len(prompt)} chars): …{prompt[-300:]!r}")
            # a phase whose user answers between turns (agent_cells.py): the operator must not say there is no human,
            # nor keep a tool that answers for the user (hermes' `clarify`, one-shot)
            between = {"user_between_turns": True} if spec.get("user_between_turns") else {}
            r = await drive(prompt, repo_root=provenance.REPO_ROOT, model=model, effort=effort,
                            persona=persona, user_goal=user_goal, ablate_skill=no_skill,
                            max_turns=scen.max_turns,
                            extra_env=setup.scenario_server_env(scen),
                            midrun_hooks=scen.midrun_hooks if not agent_ran else None,
                            hook_runner=postchecks.run_hook, **between)
            agent_ran = True
        results.append(r)
        labels.append(label)
        prompts.append(composed)
        print(f"  {name}: {len(r.trace.calls)} calls · is_error={getattr(r.final, 'is_error', None)}")
        if spec.get("premise") and (r.final is None or getattr(r.final, "is_error", False)):
            said = str(getattr(r.final, "result", "") or "").strip() or _phase_error(r)
            failure = f"phase {i + 1} ({name}; {label}) is the premise of the phases after it and did not finish: {said}"
            print(f"  chain ABORTED: {failure[:600]}")
            break
    total = sum((getattr(r.final, "total_cost_usd", 0) or 0) for r in results)
    print(f"chain total cost ≈ ${total:.4f} across {len(results)} phases")
    out = _combine(results, labels if mixed else None, prompts)
    out.chain_failure = failure
    return out


def _phase_error(r: RunResult) -> str:
    """Why a phase errored, from its head row (the script operator's `stderr_tail`), else a plain word."""
    head = next((m for m in (r.messages or [])[:1] if isinstance(m, dict)), {})
    tail = str(head.get("stderr_tail") or "").strip().splitlines()
    return tail[-1][:400] if tail else "(it errored and said nothing)"


async def _interphase_setup(scen: ScenarioSpec, *, next_phase: int = 1, trace: Trace | None = None) -> str | None:
    """World changes BETWEEN chain phases (scenario INTERPHASE_SETUP commands, run as the test user
    through the harness' own channel) — e.g. trust the cluster's host key the way a user does from
    their own terminal, so phase 2 can succeed where phase 1 was refused (unknown_host_key).

    An entry may instead be a callable `fn(InterphaseContext) -> str | None` (or a coroutine function): the world
    between two sessions shaped from the jail, where it needs more than one command — the returning-user cells stop or
    kill the endpoint, take a login node away, revoke the key, delete local files (returning.py). What it returns is
    printed; an exception is a failed setup (the chain stops: later phases would be graded against the wrong world).
    Returns None when every change was made, else which one failed and why (named in the cell's SETUP FAILED)."""
    ctx = InterphaseContext(next_phase=next_phase, trace=trace or Trace([]),
                            ssh=lambda cmd, timeout=240, host=None: setup.ssh_run(cmd, timeout=timeout, host=host),
                            login_hosts=setup.login_hosts())
    for c in scen.interphase_setup:
        if callable(c):
            print(f"interphase setup: {getattr(c, '__name__', 'callable')} (before phase {next_phase + 1})",
                  file=sys.stderr, flush=True)
            try:
                note = c(ctx)
                if asyncio.iscoroutine(note):
                    note = await note
            except Exception as exc:  # noqa: BLE001 - a failed world change aborts the chain, never crashes the run
                why = f"{getattr(c, '__name__', 'callable')}: {type(exc).__name__}: {exc}"
                print(f"interphase setup FAILED: {why}", file=sys.stderr, flush=True)
                return why
            if note:
                print(f"interphase setup: {str(note)[:2000]}", file=sys.stderr, flush=True)
            continue
        print(f"interphase setup: {c[:100]}", file=sys.stderr, flush=True)
        rc, out = setup.ssh_run(c, timeout=240)
        if rc != 0:
            print(f"interphase setup FAILED (rc={rc}): {out.strip()[:400]}", file=sys.stderr, flush=True)
            return f"{c[:100]!r} (rc={rc}): {out.strip()[-300:]}"
    return None
