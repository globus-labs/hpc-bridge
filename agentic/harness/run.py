"""Harness entrypoint: run one scenario, grade it, print the verdict, exit non-zero on failure.

Inside the container (creds injected via env + mounted key):

    python -m agentic.harness.run <scenario>          # default: happy_path

The scenario's `prompt` may contain ``{facility}`` — we fill it with a per-run unique id
(``globus1-<runid>``) so each run is a distinct SESSION FACILITY. NB: since #27 the server keys the
endpoint NAME on the ssh_host (not the facility id), so concurrent runs isolate by their distinct
pool USER, and teardown deletes this user's ``hpc-bridge-*`` endpoints by enumeration (name-agnostic).

Exit codes (the RESULT line and the bundle's `result` say the same): 0 OK · 1 FAILED (or CRASHED) · 2 SETUP FAILED,
SKIPPED or an unknown scenario · 3 RATE_LIMITED · 4 INFRA (the operator produced nothing to grade because its model
endpoint failed — infra.py; cli/cell.py's ALCF probe exits 4 too) · 130 INTERRUPTED.
"""
from __future__ import annotations

import argparse
import asyncio
import functools
import json
import os
import re
import signal
import sys
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from agentic.harness import grading, provenance
from agentic.harness.checks import value_study
from agentic.harness.checks.invariants import Result, first_result_seconds
from agentic.harness.infra import INFRA_RC, absences, agent_part, infra_reason, outcome_of
from agentic.harness.operators import server_stderr
from agentic.harness.operators.human_sim import sim_refusal
from agentic.harness.operators.proctree import become_subreaper
from agentic.harness.operators.result import RunResult
from agentic.harness.output import outlive_the_reader
from agentic.harness.provenance import write_run_record
from agentic.harness.spec import Phase, PromptPhase, ScenarioSpec, ScriptPhase, UnknownScenario, discover, load
from agentic.harness.world import chain, postchecks, real_facility, setup, teardown
from agentic.harness.world.admin_tap import TAP_ENV, read_samples
from agentic.harness.world.midrun_hooks import CLI_OPERATORS, operator_refusal
from agentic.harness.world.targets import fill_prompt


def _short(d: dict, n: int = 72) -> str:
    s = json.dumps(d, default=str)
    return s if len(s) <= n else s[: n - 1] + "…"


def _endpoint_name(facility: str) -> str:
    # The record's expected-name field (`teardown.teardown` does not rely on it: it lists the endpoints it finds).
    # Mirrors the server's resolution: HPC_BRIDGE_ENDPOINT_NAME — the per-run isolation override the
    # harness sets so concurrent runs don't share one registration — wins; else hpc-bridge-<ssh_host>
    # (server._session_endpoint_name). Falls back to the facility id if no ssh host is set.
    if real_facility.RUN is not None:
        return setup.endpoint_name()
    override = os.environ.get("HPC_BRIDGE_ENDPOINT_NAME", "").strip()
    if override:
        return override
    ssh_host = os.environ.get("HPC_BRIDGE_SSH_HOST", "").strip()
    key = re.sub(r"[^a-z0-9]+", "-", (ssh_host or facility).lower()).strip("-") or "session"
    return f"hpc-bridge-{key}"


def _side_streams(res: RunResult | None) -> dict[str, list] | None:
    """The bundle's extra JSONL files (provenance.write_run_record `extra_jsonl`), or None."""
    out: dict[str, list] = {}
    tap = os.environ.get(TAP_ENV, "").strip()
    if tap:
        out["admin-tap"] = read_samples(Path(tap))
    return out or None


def _metrics_tail(metrics: dict[str, float | None]) -> str:
    """What the RESULT line adds after the verdict: the measured numbers, e.g. `  (first result 41 s)`."""
    secs = metrics.get("first_result_s")
    return f"  (first result {secs:g} s)" if secs is not None else ""


@dataclass(frozen=True)
class _Plan:
    """What this cell runs, who drives it and what they are told: settled before anything starts."""
    scen: ScenarioSpec
    operator: str
    run_agent: Callable[..., Awaitable[RunResult]]   # the operator's runner
    model: str
    effort: str | None
    persona: str | None
    no_skill: bool
    runid: str
    target: str
    ssh_host: str
    facility: str
    phases: list[Phase]
    prompt: str
    user_goal: str


@dataclass
class _Cell:
    """What the run has reached. `_finish` writes the bundle from it, whichever step the run ended in, so a step sets its
    fields as soon as it knows them."""
    watch: server_stderr.ServerWatch
    secrets_at_start: dict[str, list[str]]
    rc: int = 1
    res: RunResult | None = None
    all_results: list[Result] = field(default_factory=list)
    gating: set[str] = field(default_factory=set)
    failed: list[str] = field(default_factory=list)
    result_label: str = "CRASHED"  # replaced below; a bundle written from an exception path says so (INTERRUPTED on a signal)
    infra: str | None = None  # why the cell is INFRA, not FAILED (infra.py)
    endpoint_logs: str = ""
    probe: tuple[list[str], list[str]] | None = None
    torn_down: bool = False
    checked_after_teardown: bool = False
    metrics: dict[str, float | None] = field(default_factory=dict)


async def _run(scenario: str, model: str, effort: str | None, persona: str | None,
               no_skill: bool, operator: str = "claude") -> int:
    plan = _choose(scenario, model, effort, persona, no_skill, operator)
    if plan is None:
        return 2
    config = _config(plan)
    runs_dir = Path(os.environ.get("HPCB_RUNS_DIR", str(provenance.REPO_ROOT / "agentic" / "runs")))
    # The MCP server's own stderr: every operator starts it through the stderr wrapper, which appends to this run's raw
    # log; the watch follows it while the operator runs; the bundle gets it redacted and capped (server_stderr).
    # prepare() never raises: with no room for a log it returns None and the servers start unwrapped. The secrets the
    # log is redacted against are snapshotted now as well — the SDK may refresh a token out of the store mid-run.
    server_log = server_stderr.prepare()
    watch = server_stderr.ServerWatch(server_log)
    try:
        secrets_at_start = provenance.secret_material()
    except Exception:  # noqa: BLE001 - the end-of-run material and the token shapes still apply
        secrets_at_start = {}
    cell = _Cell(watch, secrets_at_start)
    try:
        run_kw = _prepare(plan.scen, cell)
        if run_kw is None:
            return cell.rc
        async with watch.watching():
            cell.res = await _drive(plan, run_kw)
        _show(cell.res, plan.persona)
        config["human_sim_model"] = getattr(cell.res, "human_sim_model", None)
        # Numbers a run is measured by (not graded unless a scenario gates their grader): kept in the bundle and shown on
        # the RESULT line, so a sweep summary carries them. first_result_s: #173's first-result time.
        cell.metrics["first_result_s"] = first_result_seconds(cell.res.trace)[0]
        graded = _grade(plan, cell, cell.res)
        before_teardown = await _check_world(plan.scen, cell, cell.res, graded)
        _tear_down(plan.scen, cell, cell.res)
        _verdict(plan, cell, cell.res, before_teardown)
    except asyncio.CancelledError:
        cell.result_label = "INTERRUPTED"
        cell.rc = 130  # the bundle's rc says "stopped", not "graded FAIL" (live 2026-09-05: it read 1)
        print("RESULT: INTERRUPTED — the run was stopped (signal); tearing down and writing the bundle", flush=True)
        raise
    finally:
        _finish(plan.scen, cell, config, runs_dir, server_log)
    return cell.rc


def _choose(scenario: str, model: str, effort: str | None, persona: str | None, no_skill: bool,
            operator: str) -> _Plan | None:
    """What to run, or None with the reason printed: there is no such scenario, or this operator cannot drive it."""
    try:
        scen = load(scenario)
    except UnknownScenario as exc:
        print(f"{exc}. Available: {', '.join(discover())}")
        return None

    runid = os.environ.get("HPCB_RUNID", "local")
    target = os.environ.get("HPCB_TARGET", "globus1")
    ssh_host = os.environ.get("HPC_BRIDGE_SSH_HOST", "globus1.cs.uchicago.edu")
    # A scenario may pin a STABLE facility id (reuse chains); else it's per-run unique (named for the target).
    facility = scen.facility_id or f"{target}-{runid}"
    run = real_facility.RUN
    if run is not None:   # the one facility in the run's catalog, and never the lab's host
        facility, ssh_host = run.entry, run.ssh_host or ""
    note = f"\n\n{run.note}" if run is not None else ""   # the run's limits, for whoever reads the request
    # `phases` => a cross-restart CHAIN: each phase is a separate agent session (fresh MCP server),
    # sharing this run's facility id so a later phase reattaches to an earlier phase's endpoint. A
    # single `prompt` is just the one-phase case.
    # Literal {facility} substitution, NOT str.format: a prompt may embed a code block with other
    # braces (e.g. a #21 probe's `f'{x}'`), which str.format would choke on with a KeyError.
    def fill(text: str) -> str:
        return fill_prompt(text, facility=facility, ssh_host=ssh_host) + (note if text else "")

    phases = [chain.phase_spec(p, fill) for p in scen.phases]
    agent_prompts = [p.prompt for p in phases if isinstance(p, PromptPhase) and isinstance(p.prompt, str) and p.prompt]
    prompt = agent_prompts[0] if agent_prompts else fill(scen.prompt)
    # Interactive mode: persona from the CLI override, else the scenario's default.
    persona = persona or scen.persona
    user_goal = fill(scen.user_goal)

    # Operator dispatch: every operator drives the SAME scenario + graders.
    # What an operator cannot drive is SKIPPED, never graded vacuously (midrun_hooks.operator_refusal): the CLI
    # operators are autonomous-only and serve `cmd` hooks through the server's journal.
    if run is not None and operator not in real_facility.OPERATORS:   # the plan refused it already: this is the last word
        print(f"RESULT: SKIPPED — the {operator} operator may not drive a real facility")
        return None
    reason = operator_refusal(operator, persona=persona, phases=scen.phases, hooks=scen.midrun_hooks)
    if reason:
        print(f"RESULT: SKIPPED — the {operator} operator does not support {reason} yet")
        return None
    # A scenario may name the operators it is for (`operators`): a scripted proof has no prompt an agent could follow.
    if scen.operators and operator not in scen.operators:
        print(f"RESULT: SKIPPED — scenario {scen.name!r} runs only under the {', '.join(scen.operators)} operator "
              f"(HPCB_OPERATOR={scen.operators[0]}), not {operator}")
        return None
    if persona and (nobody := sim_refusal()):   # why nobody could play the user
        print(f"RESULT: SETUP FAILED — {nobody}")
        return None
    run_agent: Callable[..., Awaitable[RunResult]]
    if operator == "script":
        # No model: the scenario's own SCRIPT makes the tool calls (script_runner) — a scenario without one is refused
        from agentic.harness.operators.script_runner import run_scenario as _script_run
        from agentic.harness.operators.script_runner import script_refusal

        why = script_refusal(scen)
        if why:
            print(f"RESULT: SETUP FAILED — {why}")
            return None
        run_agent = functools.partial(_script_run, script=scen.script, facility=facility,
                                      ssh_host=ssh_host, world=setup.script_world(scen), **setup.signin_cmds(scen))
        model = "script"
    elif operator == "alcf":
        # An open model with hpc-bridge's tools and nothing else, driven by the harness itself (alcf_operator)
        from agentic.harness.operators.alcf_inference import InferenceRefused, endpoint_from_env
        from agentic.harness.operators.alcf_operator import run_scenario as _alcf_run

        try:
            endpoint = endpoint_from_env()
        except InferenceRefused as exc:
            print(f"RESULT: SETUP FAILED — {exc.reason}")
            return None
        run_agent = functools.partial(_alcf_run, endpoint=endpoint, hide=scen.hide, subagents=scen.allow_subagents,
                                      approves=scen.approves, **setup.signin_cmds(scen))
        model = endpoint.model
    elif operator in CLI_OPERATORS:
        # Codex / Pi / Hermes at their LATEST releases, headless, on the ALCF open model, configured as the user docs
        # say, or Antigravity (agy) on the Gemini API; graded from hpc-bridge's own tool-call journal (cli_runner).
        # Autonomous scenarios only for now.
        from agentic.harness.operators.cli_runner import run_scenario as _cli_run

        run_agent = functools.partial(_cli_run, harness=operator)
        model = (os.environ.get("HPCB_GEMINI_MODEL") or "agy-default" if operator == "agy"   # its `init` event names it
                 else os.environ.get("HPCB_ALCF_MODEL", "openai/gpt-oss-120b"))
    else:   # the one operator that needs the agent SDK
        from agentic.harness.operators.runner import run_scenario as run_agent
    return _Plan(scen=scen, operator=operator, run_agent=run_agent, model=model, effort=effort, persona=persona,
                 no_skill=no_skill, runid=runid, target=target, ssh_host=ssh_host, facility=facility, phases=phases,
                 prompt=prompt, user_goal=user_goal)


def _config(plan: _Plan) -> dict[str, Any]:
    """Resolved-config snapshot for the provenance record (what actually ran, not defaults)."""
    scen = plan.scen
    return {
        "runid": plan.runid,
        "operator": plan.operator,
        "benchmark_mode": bool(os.environ.get("HPCB_BENCHMARK_MODE")),   # operator-preference graders report-only
        "scenario": scen.name,
        "kind": scen.kind,
        "tags": list(scen.tags),
        "summary": scen.summary,
        "facility": plan.facility,
        "target": plan.target,
        "ssh_host": plan.ssh_host,
        "endpoint_name": _endpoint_name(plan.facility),
        "prompt": plan.prompt,
        "phases": [f"({chain.phase_label(p, plan.operator)}: {getattr(p.script, '__name__', '?')})" if isinstance(p, ScriptPhase)
                   else p.prompt if isinstance(p.prompt, str)
                   else "(composed when it runs: the conversation so far and the user's answer — the bundle's chain marker keeps it)"
                   for p in plan.phases] or None,
        "persona": plan.persona,
        "user_goal": plan.user_goal,
        "model": plan.model,
        "effort": plan.effort,
        "ablate_skill": plan.no_skill,
        "expect_ok": list(scen.expect_ok or []),
        "teardown": scen.teardown,
        "setup": list(scen.setup),
        "trust_host_key": scen.trust_host_key,
        "extra_env": setup.scenario_server_env(scen),
        "hide": list(scen.hide),
        "allow_subagents": scen.allow_subagents,
        "seed_facility_cache": sorted(scen.seed_facility_cache),
        "seed_login_pins": [f"{r.get('alias')}::{r.get('name')} -> {r.get('login_host')}"
                            for r in scen.seed_login_pins],
        "node_actions": scen.node_actions,
        "no_globus_db": scen.no_globus_db,
        "globus_db_secret": scen.globus_db_secret,
        "postcheck_delay_s": scen.postcheck_delay_s,
        "cleanup": list(scen.cleanup),
        "local_setup": list(scen.local_setup),   # run inside the jail before the agent
        "midrun_hooks": [{k: v for k, v in h.items() if k != "cmd"} | {"cmd": str(h.get("cmd", ""))[:200]}
                         for h in scen.midrun_hooks],
        "targets": list(scen.targets),
        "requires": dict(scen.requires),
        "admin_setup": list(scen.admin_setup),      # applied by cli/cell.py via the admin channel
        "admin_cleanup": list(scen.admin_cleanup),
        "admin_tap": dict(scen.admin_tap) if scen.admin_tap else None,   # sampled by cli/cell.py (admin_tap.py)
        "world_checks": [getattr(fn, "__name__", "?") for fn in scen.world_checks],
        "catalog_file": bool(os.environ.get("HPC_BRIDGE_CATALOG_FILE")),   # a per-cluster local catalog stood in for the registry
        "harness_ssh_port": os.environ.get("HPCB_HARNESS_SSH_PORT") or None,  # the world channel's sshd (MFA profiles)
        "scheduler": setup.scheduler(scen),                  # squeue/scancel vs qstat/qdel for the world channel
        "profile": os.environ.get("HPCB_FAKE_PROFILE") or None,
        "topology": os.environ.get("HPCB_FAKE_TOPOLOGY") or None,   # fake: where the jail sat (harness/world/topology.py)
        "capabilities": setup.capabilities(),
        # Code provenance (review 2026-09-05, 2.3): `build` pins what this image was built from; `git_sha` is the
        # host's HEAD when the cell was LAUNCHED (kept as `host_head` too, so drift between the two is visible).
        "build": provenance.build_info(),
        "image_id": os.environ.get("HPCB_IMAGE_ID", "unknown"),
        "git_sha": os.environ.get("HPCB_GIT_SHA", "unknown"),
        "host_head": os.environ.get("HPCB_GIT_SHA", "unknown"),
        "sdk_version": provenance.sdk_version(),
        "human_sim_model": None,  # filled once the run has a HumanSim (interactive runs)
        "pool_user": os.environ.get("HPC_BRIDGE_SSH_USER", "hpcbridge-test") if real_facility.RUN is None
                     else real_facility.login_name(real_facility.RUN),
    }


def _prepare(scen: ScenarioSpec, cell: _Cell) -> dict[str, Any] | None:
    """The jail and the cluster as the scenario wants them. Returns what the value study hands the runner (nothing for any
    other scenario), or None: SETUP FAILED."""
    setup.SETUP_FAILURE = None   # an earlier run's, where one process runs several
    if real_facility.RUN is None:   # else this is no jail: the ssh config, host keys and logins are the maintainer's
        setup.install_topology()   # the ssh configs a topology's jail starts with: before anything connects
        setup.seed_facility_cache(scen)
        setup.trust_host_key(scen)
        setup.preclean_token_store(scen)
    if not setup.setup(scen) or not setup.local_setup(scen):
        why = f": {setup.SETUP_FAILURE[:240]}" if setup.SETUP_FAILURE else ""
        print(f"RESULT: SETUP FAILED — scenario not run (world precondition unmet){why}")
        cell.rc = 2
        cell.result_label = "SETUP FAILED"
        return None
    # The value study (harness/checks/value_study.py): the arm's own setup (the SSH arm's shared connection, opened as the
    # user would before the session) and what the runner is handed (its options, the environment it hides).
    try:
        return value_study.prepare(scen, repo_root=provenance.REPO_ROOT) if scen.arm else {}
    except value_study.SetupError as exc:
        setup.note_setup_failure("value_study.prepare", "", 1, str(exc))
        print(f"RESULT: SETUP FAILED — scenario not run (the arm's setup failed): {str(exc)[:240]}")
        cell.rc = 2
        cell.result_label = "SETUP FAILED"
        return None


async def _drive(plan: _Plan, run_kw: dict[str, Any]) -> RunResult:
    """The operator at work: one session, or a chain of them."""
    if plan.phases:
        return await chain.run_chain(plan.phases, plan.scen, model=plan.model, effort=plan.effort, persona=plan.persona,
                                     user_goal=plan.user_goal, no_skill=plan.no_skill, run_agent=plan.run_agent,
                                     operator=plan.operator, facility=plan.facility, ssh_host=plan.ssh_host)
    return await plan.run_agent(plan.prompt, repo_root=provenance.REPO_ROOT, model=plan.model, effort=plan.effort,
                                persona=plan.persona, user_goal=plan.user_goal, ablate_skill=plan.no_skill,
                                max_turns=plan.scen.max_turns, extra_env=setup.scenario_server_env(plan.scen),
                                midrun_hooks=plan.scen.midrun_hooks, hook_runner=postchecks.run_hook, **run_kw)


def _show(res: RunResult, persona: str | None) -> None:
    """Print the calls the operator made and what it and the user said."""
    print(f"\n=== TRACE: {len(res.trace.calls)} tool calls ===")
    for i, c in enumerate(res.trace.calls):
        print(f"  {i:2d}  {c.name}({_short(c.input)})")

    if res.dialogue:
        print(f"\n=== DIALOGUE (persona: {persona}) ===")
        for x in res.dialogue:
            # the human-sim's turn policy: a nudge answered a PAUSE, a conclude a wrap-up — label them as such,
            # not as questions, so the transcript reads the way the sim judged it.
            kind = getattr(x, "kind", "") or ""
            agent_label = {"nudge": "agent paused:", "conclude": "agent said: "}.get(kind, "agent asked:")
            human_label = "human nudged:" if kind == "nudge" else "human chose:"
            for q in x.questions:
                print(f"  {agent_label} {q.get('question')}")
            for k, v in x.answers.items():
                print(f"  {human_label} {v}   ({k[:60]}…)" if len(k) > 60 else f"  {human_label} {v}   ({k})")
            if x.note:
                print(f"  human note:  {x.note}")
    for e in getattr(res, "interjections", None) or []:
        print(f"  user INTERJECTED after call {e['call_index']}: {e['text'][:140]}")


def _grade(plan: _Plan, cell: _Cell, res: RunResult) -> grading.Graded:
    """Grade the run and print its rows."""
    print("\n=== INVARIANTS ===")
    graded = grading.grade(plan.scen, res, operator=plan.operator, persona=plan.persona, watch=cell.watch,
                           secrets_at_start=cell.secrets_at_start)
    cell.gating = set(graded.critical)
    cell.all_results = list(graded.rows)   # an interrupt before the world checks keeps what was graded
    for r in graded.rows:
        gate = " *critical*" if r.name in graded.critical else (" (report-only)" if r.name in graded.report_only else "")
        print(f"  [{r.mark}] {r.name}{gate}: {r.detail}")
        if not r.ok and r.name in graded.critical:
            cell.failed.append(r.name)
    return graded


async def _check_world(scen: ScenarioSpec, cell: _Cell, res: RunResult, graded: grading.Graded) -> list[Result]:
    """World postchecks — AFTER the agent, BEFORE teardown (cleanup must not mask failures). Returns every row so far.
    The settle delay lets async releases land; long_job stretches it past the 600s idle-release window so "survived" is
    actually proven."""
    delay = max(10, int(scen.postcheck_delay_s))
    print(f"\n=== WORLD CHECKS (settling {delay}s first) ===")
    await asyncio.sleep(delay)
    # The scenario's own `world_checks` first (they may watch for minutes), then the declarative postchecks — both
    # before the teardown.
    watched = await postchecks.world_checks(scen, res, cell.metrics)
    for r in watched:
        gate = (r.name.startswith("world:") or r.name in graded.critical) and not r.skipped
        print(f"  [{r.mark}] {r.name}{' *critical*' if gate else ' (report-only)'}: {r.detail}")
        if gate:
            cell.gating.add(r.name)
            if not r.ok:
                cell.failed.append(r.name)
    cell.all_results = graded.rows + watched   # an interrupt during the wait for a block keeps what was graded
    world = await postchecks.postchecks(scen, res)
    for r in world:
        print(f"  [{r.mark}] {r.name}{'' if r.skipped else ' *critical*'}: {r.detail}")
        if r.skipped:
            continue
        cell.gating.add(r.name)
        if not r.ok:
            cell.failed.append(r.name)  # all world postchecks gate — they are deliberate
    cell.all_results = graded.rows + watched + world
    return list(cell.all_results)


def _tear_down(scen: ScenarioSpec, cell: _Cell, res: RunResult) -> None:
    """Teardown HERE on the graded path (`_finish` covers the others), so the world it leaves behind can still decide the
    verdict: the after-teardown check gates a delete cell."""
    # The operator has returned; anything it left running (its MCP server above all) goes before the teardown, so a
    # straggling tool call cannot re-provision what the teardown removes.
    teardown.stop_operator("operator")
    cell.endpoint_logs, cell.probe = teardown.teardown(scen, res)
    cell.torn_down = True
    print("\n=== AFTER TEARDOWN ===")
    leak, leak_gates = teardown.no_manager_after_teardown(scen, cell.probe, postchecks.run_endpoint_ids(res))
    cell.checked_after_teardown = True
    print(f"  [{leak.mark}] {leak.name}{' *critical*' if leak_gates else ' (report-only)'}: "
          f"{leak.detail}")
    cell.all_results.append(leak)
    if leak_gates:
        cell.gating.add(leak.name)
        if not leak.ok:
            cell.failed.append(leak.name)


def _verdict(plan: _Plan, cell: _Cell, res: RunResult, before_teardown: list[Result]) -> None:
    """The RESULT line and the exit code."""
    cost = getattr(res.final, "total_cost_usd", None)
    is_error = getattr(res.final, "is_error", None)
    print(f"\nfinal: is_error={is_error}  cost=${cost}  ({len(res.trace.calls)} calls)")
    tail = _metrics_tail(cell.metrics)
    # Rate-limit deaths are infrastructure, not behaviour: distinct rc so the suite can
    # HALT instead of burning the remaining queue (11 wasted launches in sweep 2).
    rate_limited = (
        getattr(res.final, "api_error_status", None) == 429
        or "session limit" in str(getattr(res.final, "result", "")).lower()
    )
    cell.all_results.append(Result("rate_limited", not rate_limited,
                                   "the run hit the session/rate limit (not graded)" if rate_limited else "ok"))
    if rate_limited:
        cell.rc = 3
        cell.result_label = "RATE_LIMITED"
        print("RESULT: RATE_LIMITED — session/rate limit; run not graded, suite should halt")
    elif (chain_failure := getattr(res, "chain_failure", None)):
        # a chain whose premise phase or interphase failed: the world the later phases were to meet was never made
        cell.rc = 2
        cell.result_label = "SETUP FAILED"
        setup.note_chain_failure(chain_failure)
        print(f"RESULT: SETUP FAILED — {chain_failure[:400]}{tail}")
    elif cell.failed and (infra := infra_reason(
            outcome_of(plan.operator, *agent_part(res.trace, res.messages), res.final), cell.failed,
            absences([(r.name, r.detail) for r in before_teardown if not r.ok],
                     plan.scen.postchecks))):
        # The operator did nothing (no tool call of any kind) and its MODEL ENDPOINT's outage is on record (infra.py):
        # not a verdict on hpc-bridge. Its own rc, so a sweep counts it apart.
        cell.infra = infra
        cell.rc = INFRA_RC
        cell.result_label = "INFRA"
        print(f"RESULT: INFRA: {infra}{tail}")
    elif cell.failed:
        cell.result_label = "FAILED"
        print(f"RESULT: FAILED — critical checks broke: {cell.failed}{tail}")
    else:
        cell.result_label = "OK"
        print(f"RESULT: OK{tail}")
        cell.rc = 0


def _finish(scen: ScenarioSpec, cell: _Cell, config: dict[str, Any], runs_dir: Path, server_log: Path | None) -> None:
    """However the run ended: the teardown it still owes, the scenario's cleanup, then the bundle. It awaits nothing, so a
    second signal cannot cut it short."""
    exit_path = not cell.torn_down   # setup failed, crashed, interrupted: bounded, so the bundle still gets written
    if exit_path:
        # FIRST stop the cancelled operator and everything under it, and wait: a live operator re-provisioned the
        # endpoint after an interrupted cell's teardown (Pi, live). Only then is the teardown final.
        teardown.stop_operator("exit")
        cell.endpoint_logs, cell.probe = teardown.teardown(scen, cell.res, budget_s=teardown.EXIT_TEARDOWN_BUDGET_S)
    if not cell.checked_after_teardown:
        _check_leftovers(scen, cell, exit_path)
    teardown.cleanup(scen, budget_s=teardown.EXIT_CLEANUP_BUDGET_S if exit_path else None)
    _write_bundle(scen, cell, config, runs_dir, server_log)


def _check_leftovers(scen: ScenarioSpec, cell: _Cell, exit_path: bool) -> None:
    """The after-teardown check, still recorded (an interrupted cell is a likely leaker) — the verdict label stays what the
    path set. On an exit path the check probes AGAIN, last, now that the operator is gone (a late start would show here)."""
    try:
        final_probe = None
        name_ = os.environ.get("HPC_BRIDGE_ENDPOINT_NAME", "").strip()
        if exit_path and name_ and real_facility.RUN is None:   # there the teardown's own look was the last thing it did
            final_probe = teardown.probe_sites(postchecks.run_endpoint_ids(cell.res), tries=1, pause_s=0,
                                               timeout=int(teardown.EXIT_FINAL_PROBE_S))
        leak, leak_gates = teardown.no_manager_after_teardown(scen, final_probe or cell.probe,
                                                              postchecks.run_endpoint_ids(cell.res), quick=True)
        print(f"after teardown: [{leak.mark}] {leak.name}: {leak.detail}", file=sys.stderr, flush=True)
        cell.all_results.append(leak)
        if leak_gates:
            cell.gating.add(leak.name)
            if not leak.ok:
                cell.failed.append(leak.name)
    except Exception as exc:  # noqa: BLE001 - never mask the path's own outcome
        print(f"after teardown: check failed to run ({type(exc).__name__}: {exc})", file=sys.stderr, flush=True)


def _write_bundle(scen: ScenarioSpec, cell: _Cell, config: dict[str, Any], runs_dir: Path, server_log: Path | None) -> None:
    """Provenance is written LAST and unconditionally — a crashed run still leaves its evidence (partial messages, whatever
    grading completed, the resolved config)."""
    res = cell.res
    rec = write_run_record(
        runs_dir,
        config=config,
        messages=(res.messages if res else []),
        dialogue=(res.dialogue if res else []),
        grading=cell.all_results,
        final=(res.final if res else None),
        rc=cell.rc,
        gating=sorted(cell.gating),
        failed=cell.failed,
        result=cell.result_label,
        infra_reason=cell.infra,
        setup_failure=(setup.SETUP_FAILURE if cell.result_label == "SETUP FAILED" else None),
        events=list(getattr(res, "hooks_fired", None) or []) if res else [],
        # side streams, one file each: the admin tap's samples (a scenario with `admin_tap`: the scheduler as its admin
        # saw it, through the teardown — cli/cell.py removes the raw file once the cell has ended)
        extra_jsonl=_side_streams(res),
        arrivals=(getattr(res, "arrivals", None) if res else None),
        metrics=cell.metrics,
        server=cell.watch.summary(),
        subagents=(res.subagents if res else []),
    )
    try:   # the server's own stderr, redacted and capped; the raw log never leaves the jail
        if rec is not None:
            server_stderr.bundle_log(server_log, rec, secrets=provenance.redaction_material(cell.secrets_at_start))
    except Exception as exc:  # noqa: BLE001 - evidence, never a reason the bundle is lost
        print(f"server stderr: not copied into the bundle ({type(exc).__name__}: {exc})", file=sys.stderr, flush=True)
    finally:
        server_stderr.discard(server_log)
    if rec is not None and scen.value_collect:
        value_study.bundle_raw(rec)   # the host collector's raw samples and logs, beside the bundle's metrics
    if rec is not None and cell.endpoint_logs:
        # The evidence a post-mortem needs (manager + UEP logs, what the blocks wrote) — deleted on
        # the cluster by teardown, so this file is the only copy. See cluster_ops.capture_logs_cmd.
        (rec / "endpoint-logs.txt").write_text(cell.endpoint_logs)
    if rec is not None:
        provenance.hide_gemini_login_in(rec)
        try:
            shown = rec.relative_to(provenance.REPO_ROOT)
        except ValueError:
            shown = rec
        print(f"record: {shown}", flush=True)


def main() -> None:
    ap = argparse.ArgumentParser(description="Run one hpc-bridge agentic scenario.")
    ap.add_argument("scenario", nargs="?", default="happy_path")
    ap.add_argument("--model", default="claude-opus-5")
    ap.add_argument("--effort", default=None,
                    help="reasoning level: low|medium|high|xhigh|max (default: the model's default)")
    ap.add_argument("--persona", default=None,
                    help="interactive mode: simulated-human persona (cooperative|budget_hawk|declines_spend); "
                         "overrides the scenario's persona")
    ap.add_argument("--no-skill", action="store_true",
                    help="ablation: withhold SKILL.md from the system prompt (measure the guidance's value)")
    ap.add_argument("--operator", default=os.environ.get("HPCB_OPERATOR") or "claude",
                    choices=["claude", *CLI_OPERATORS, "alcf", "script"],
                    help="which agent harness drives hpc-bridge (default: claude; codex / pi / hermes21 = those "
                         "harnesses at their latest release, headless, on the ALCF model, graded from the server's journal; "
                         "agy = Antigravity's CLI likewise, on the Gemini API (billed); "
                         "alcf = the ALCF model with hpc-bridge's tools only, no shell and no files, and a user to talk to; "
                         "script = no model: the scenario's own SCRIPT makes the tool calls)")
    args = ap.parse_args()
    if real_facility.RUN is not None:   # its output is the maintainer's terminal or pipe, which may go before the teardown
        outlive_the_reader()
    sys.exit(asyncio.run(_main(args)))


async def _main(args: argparse.Namespace) -> int:
    """SIGTERM (`docker stop` -> entrypoint.sh), a Ctrl-C or a hangup CANCELS the run task through asyncio's own signal
    handling, so `_run`'s `finally` (teardown + bundle) executes on the loop. A plain `signal.signal` handler that raised
    KeyboardInterrupt from inside the loop's select() tore the process down instead — no teardown, no bundle (live
    2026-09-05, twice). Returns rc 130 when interrupted, after the cleanup."""
    task = asyncio.current_task()
    loop = asyncio.get_running_loop()
    state = {"signalled": False}
    # Linux: orphaned descendants (an MCP server whose operator died) re-parent to this process, so the exit path finds
    # and stops them before the teardown (proctree).
    become_subreaper()

    def _cancel(signum: int) -> None:
        state["signalled"] = True
        if task is not None:   # first: the print may fail
            task.cancel()
        print(f"\n⛔ signal {signum}: stopping the run — teardown + bundle follow", file=sys.stderr, flush=True)

    for sig in (signal.SIGTERM, signal.SIGINT, signal.SIGHUP):
        if sig != signal.SIGHUP or signal.getsignal(sig) is not signal.SIG_IGN:   # under nohup a hangup stays ignored
            loop.add_signal_handler(sig, _cancel, sig)
    try:
        return await _run(args.scenario, args.model, args.effort, args.persona, args.no_skill, args.operator)
    except asyncio.CancelledError:
        if state["signalled"]:
            return 130
        raise


if __name__ == "__main__":
    main()
