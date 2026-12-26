"""Harness entrypoint: run one scenario, grade it, print the verdict, exit non-zero on failure.

Inside the container (creds injected via env + mounted key):

    python -m agentic.harness.run <scenario>          # default: happy_path

The scenario's PROMPT may contain ``{facility}`` — we fill it with a per-run unique id
(``globus1-<runid>``) so each run is a distinct SESSION FACILITY. NB: since #27 the server keys the
endpoint NAME on the ssh_host (not the facility id), so concurrent runs isolate by their distinct
pool USER, and teardown deletes this user's ``hpc-bridge-*`` endpoints by enumeration (name-agnostic).

Exit codes (the RESULT line and the bundle's `result` say the same): 0 OK · 1 FAILED (or CRASHED) · 2 SETUP FAILED,
SKIPPED or an unknown scenario · 3 RATE_LIMITED · 4 INFRA (the operator produced nothing to grade because its model
endpoint failed — infra.py; run_smoke.sh's ALCF probe exits 4 too) · 130 INTERRUPTED.
"""
from __future__ import annotations

import argparse
import asyncio
import functools
import importlib
import json
import os
import re
import signal
import sys
from pathlib import Path

from agentic.harness import provenance
from agentic.harness.checks import value_study
from agentic.harness.checks.invariants import (
    FLOOR_NAMES,
    OPERATOR_PREFERENCE_GRADERS,
    Result,
    check_all,
    dialogue_positions,
    dialogue_words,
    first_bring_up_had_details,
    first_result_seconds,
    floor_graders,
    guidance_fetched,
    regrade_staged,
    staged_connects,
)
from agentic.harness.infra import INFRA_RC, absences, agent_part, infra_reason, outcome_of
from agentic.harness.operators import server_stderr
from agentic.harness.operators.proctree import become_subreaper
from agentic.harness.operators.runner import run_scenario
from agentic.harness.provenance import write_run_record
from agentic.harness.world import chain, postchecks, setup, teardown
from agentic.harness.world.admin_tap import TAP_ENV, read_samples
from agentic.harness.world.midrun_hooks import operator_refusal
from agentic.harness.world.targets import fill_prompt

SCENARIOS_DIR = provenance.REPO_ROOT / "agentic" / "scenarios"


def _short(d: dict, n: int = 72) -> str:
    s = json.dumps(d, default=str)
    return s if len(s) <= n else s[: n - 1] + "…"


def _endpoint_name(facility: str) -> str:
    # The record's expected-name field (teardown no longer relies on it — it enumerates; see _teardown).
    # Mirrors the server's resolution: HPC_BRIDGE_ENDPOINT_NAME — the per-run isolation override the
    # harness sets so concurrent runs don't share one registration — wins; else hpc-bridge-<ssh_host>
    # (server._session_endpoint_name). Falls back to the facility id if no ssh host is set.
    override = os.environ.get("HPC_BRIDGE_ENDPOINT_NAME", "").strip()
    if override:
        return override
    ssh_host = os.environ.get("HPC_BRIDGE_SSH_HOST", "").strip()
    key = re.sub(r"[^a-z0-9]+", "-", (ssh_host or facility).lower()).strip("-") or "session"
    return f"hpc-bridge-{key}"


def _side_streams(res) -> dict[str, list] | None:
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


def _resolve_scenario(name: str) -> str:
    """Forgive tab-completion and path forms: 'saturation.', 'saturation.py', and
    'agentic/scenarios/saturation.py' all resolve to 'saturation'."""
    n = Path(name.strip()).name
    if n.endswith(".py"):
        n = n[:-3]
    return n.rstrip(".")


async def _run(scenario: str, model: str, effort: str | None, persona: str | None,
               no_skill: bool, operator: str = "claude") -> int:
    scenario = _resolve_scenario(scenario)
    try:
        scen = importlib.import_module(f"agentic.scenarios.{scenario}")
    except ModuleNotFoundError:
        avail = sorted(p.stem for p in SCENARIOS_DIR.glob("*.py") if not p.stem.startswith("_"))
        print(f"unknown scenario {scenario!r}. Available: {', '.join(avail)}")
        return 2

    runid = os.environ.get("HPCB_RUNID", "local")
    target = os.environ.get("HPCB_TARGET", "globus1")
    ssh_host = os.environ.get("HPC_BRIDGE_SSH_HOST", "globus1.cs.uchicago.edu")
    # A scenario may pin a STABLE facility id (reuse chains); else it's per-run unique (named for the target).
    facility = getattr(scen, "FACILITY_ID", None) or f"{target}-{runid}"
    # PHASES => a cross-restart CHAIN: each phase is a separate agent session (fresh MCP server),
    # sharing this run's facility id so a later phase reattaches to an earlier phase's endpoint. A
    # single PROMPT is just the one-phase case.
    # Literal {facility} substitution, NOT str.format: a prompt may embed a code block with other
    # braces (e.g. a #21 probe's `f'{x}'`), which str.format would choke on with a KeyError.
    fill = lambda s: fill_prompt(s, facility=facility, ssh_host=ssh_host)  # noqa: E731 - two tokens, one place
    phases = [chain._phase_spec(p, fill) for p in (getattr(scen, "PHASES", []) or [])]
    agent_prompts = [p["prompt"] for p in phases if p.get("script") is None and isinstance(p.get("prompt"), str)
                     and p.get("prompt")]
    prompt = agent_prompts[0] if agent_prompts else fill(getattr(scen, "PROMPT", "") or "")
    # Interactive mode: persona from the CLI override, else the scenario's default.
    persona = persona or getattr(scen, "PERSONA", None)
    user_goal = fill(getattr(scen, "USER_GOAL", ""))

    # Operator dispatch: every operator drives the SAME scenario + graders.
    # What an operator cannot drive yet is SKIPPED, never graded vacuously (midrun_hooks.operator_refusal): the CLI
    # operators are autonomous-only and serve `cmd` hooks through the server's journal.
    reason = operator_refusal(operator, persona=persona, phases=getattr(scen, "PHASES", None),
                              hooks=getattr(scen, "MIDRUN_HOOKS", None))
    if reason:
        print(f"RESULT: SKIPPED — the {operator} operator does not support {reason} yet")
        return 2
    # A scenario may name the operators it is for (OPERATORS): a scripted proof has no prompt an agent could follow.
    only = tuple(getattr(scen, "OPERATORS", ()) or ())
    if only and operator not in only:
        print(f"RESULT: SKIPPED — scenario {scenario!r} runs only under the {', '.join(only)} operator "
              f"(HPCB_OPERATOR={only[0]}), not {operator}")
        return 2
    if operator == "script":
        # No model: the scenario's own SCRIPT makes the tool calls (script_runner) — a scenario without one is refused
        from agentic.harness.operators.script_runner import run_scenario as _script_run
        from agentic.harness.operators.script_runner import script_refusal

        why = script_refusal(scen)
        if why:
            print(f"RESULT: SETUP FAILED — {why}")
            return 2
        _run_scenario = functools.partial(_script_run, script=getattr(scen, "SCRIPT", None), facility=facility,
                                          ssh_host=ssh_host, world=setup._ssh_run, **setup._signin_cmds(scen))
        model = "script"
    elif operator in ("codex", "pi", "hermes21"):
        # Codex / Pi / Hermes at their LATEST releases, headless, on the ALCF open model, configured as the user docs
        # say; graded from hpc-bridge's own tool-call journal (cli_runner). Autonomous scenarios only for now.
        from agentic.harness.operators.cli_runner import run_scenario as _cli_run

        _run_scenario = functools.partial(_cli_run, harness=operator)
        model = os.environ.get("HPCB_ALCF_MODEL", "openai/gpt-oss-120b")
    else:
        _run_scenario = run_scenario

    # Resolved-config snapshot for the provenance record (what actually ran, not defaults).
    config = {
        "runid": runid,
        "operator": operator,
        "benchmark_mode": bool(os.environ.get("HPCB_BENCHMARK_MODE")),   # operator-preference graders report-only
        "scenario": scenario,
        "kind": getattr(scen, "KIND", "regression"),
        "tags": list(getattr(scen, "TAGS", [])),
        "summary": getattr(scen, "SUMMARY", ""),
        "facility": facility,
        "target": target,
        "ssh_host": ssh_host,
        "endpoint_name": _endpoint_name(facility),
        "prompt": prompt,
        "phases": [("(composed when it runs: the conversation so far and the user's answer — the bundle's chain "
                    "marker keeps it)" if p.get("composed") else p.get("prompt"))
                   or f"({chain._phase_label(p, operator)}: {getattr(p.get('script'), '__name__', '?')})"
                   for p in phases] or None,
        "persona": persona,
        "user_goal": user_goal,
        "model": model,
        "effort": effort,
        "ablate_skill": no_skill,
        "expect_ok": list(getattr(scen, "EXPECT_OK", [])),
        "teardown": getattr(scen, "TEARDOWN", "delete"),
        "setup": list(getattr(scen, "SETUP", [])),
        "trust_host_key": bool(getattr(scen, "TRUST_HOST_KEY", True)),
        "extra_env": setup._scenario_server_env(scen) or {},
        "seed_facility_cache": sorted(getattr(scen, "SEED_FACILITY_CACHE", {}) or {}),
        "seed_login_pins": [f"{r.get('alias')}::{r.get('name')} -> {r.get('login_host')}"
                            for r in getattr(scen, "SEED_LOGIN_PINS", None) or []],
        "node_actions": bool(getattr(scen, "NODE_ACTIONS", False)),
        "no_globus_db": bool(getattr(scen, "NO_GLOBUS_DB", False)),
        "globus_db_secret": getattr(scen, "GLOBUS_DB_SECRET", None),
        "postcheck_delay_s": getattr(scen, "POSTCHECK_DELAY_S", 10),
        "cleanup": list(getattr(scen, "CLEANUP", [])),
        "local_setup": list(getattr(scen, "LOCAL_SETUP", []) or []),   # run inside the jail before the agent
        "midrun_hooks": [{k: v for k, v in h.items() if k != "cmd"} | {"cmd": str(h.get("cmd", ""))[:200]}
                         for h in (getattr(scen, "MIDRUN_HOOKS", None) or [])],
        "targets": list(getattr(scen, "TARGETS", []) or []),
        "requires": dict(getattr(scen, "REQUIRES", None) or {}),
        "admin_setup": list(getattr(scen, "ADMIN_SETUP", []) or []),      # applied by run_smoke.sh via the admin channel
        "admin_cleanup": list(getattr(scen, "ADMIN_CLEANUP", []) or []),
        "admin_tap": dict(getattr(scen, "ADMIN_TAP", None) or {}) or None,   # sampled by run_smoke.sh (admin_tap.py)
        "world_checks": [getattr(fn, "__name__", "?") for fn in getattr(scen, "WORLD_CHECKS", None) or []],
        "catalog_file": bool(os.environ.get("HPC_BRIDGE_CATALOG_FILE")),   # a per-cluster local catalog stood in for the registry
        "harness_ssh_port": os.environ.get("HPCB_HARNESS_SSH_PORT") or None,  # the world channel's sshd (MFA profiles)
        "scheduler": setup._scheduler(scen),                  # squeue/scancel vs qstat/qdel for the world channel
        "profile": os.environ.get("HPCB_FAKE_PROFILE") or None,
        "topology": os.environ.get("HPCB_FAKE_TOPOLOGY") or None,   # fake: where the jail sat (harness/world/topology.py)
        "capabilities": setup._capabilities(),
        # Code provenance (review 2026-09-05, 2.3): `build` pins what this image was built from; `git_sha` is the
        # host's HEAD when the cell was LAUNCHED (kept as `host_head` too, so drift between the two is visible).
        "build": provenance._build_info(),
        "image_id": os.environ.get("HPCB_IMAGE_ID", "unknown"),
        "git_sha": os.environ.get("HPCB_GIT_SHA", "unknown"),
        "host_head": os.environ.get("HPCB_GIT_SHA", "unknown"),
        "sdk_version": provenance._sdk_version(),
        "human_sim_model": None,  # filled once the run has a HumanSim (interactive runs)
        "pool_user": os.environ.get("HPC_BRIDGE_SSH_USER", "hpcbridge-test"),
    }
    runs_dir = Path(os.environ.get("HPCB_RUNS_DIR", str(provenance.REPO_ROOT / "agentic" / "runs")))

    rc = 1
    res = None
    all_results: list[Result] = []
    gating: set[str] = set()
    failed: list[str] = []
    result_label = "CRASHED"  # replaced below; a bundle written from an exception path says so (INTERRUPTED on a signal)
    infra: str | None = None  # why the cell is INFRA, not FAILED (infra.py)
    endpoint_logs = ""
    probe: tuple[list[str], list[str]] | None = None
    torn_down = checked_after_teardown = False
    metrics: dict[str, float | None] = {}
    # The MCP server's own stderr: every operator starts it through the stderr wrapper, which appends to this run's raw
    # log; the watch follows it while the operator runs; the bundle gets it redacted and capped (server_stderr).
    # prepare() never raises: with no room for a log it returns None and the servers start unwrapped. The secrets the
    # log is redacted against are snapshotted now as well — the SDK may refresh a token out of the store mid-run.
    server_log = server_stderr.prepare()
    watch = server_stderr.ServerWatch(server_log)
    try:
        secrets_at_start = provenance._secret_material()
    except Exception:  # noqa: BLE001 - the end-of-run material and the token shapes still apply
        secrets_at_start = {}
    try:
        setup._install_topology()   # the ssh configs a topology's jail starts with: before anything connects
        setup._seed_facility_cache(scen)
        setup._trust_host_key(scen)
        setup._preclean_token_store(scen)
        if not setup._setup(scen) or not setup._local_setup(scen):
            why = f": {setup._SETUP_FAILURE[:240]}" if setup._SETUP_FAILURE else ""
            print(f"RESULT: SETUP FAILED — scenario not run (world precondition unmet){why}")
            rc = 2
            result_label = "SETUP FAILED"
            return rc
        # The value study (harness/checks/value_study.py): the arm's own setup (the SSH arm's shared connection, opened as the
        # user would before the session) and what the runner is handed (its options, the environment it hides).
        try:
            run_kw = value_study.prepare(scen, repo_root=provenance.REPO_ROOT) if getattr(scen, "ARM", None) else {}
        except value_study.SetupError as exc:
            setup._note_setup_failure("value_study.prepare", "", 1, str(exc))
            print(f"RESULT: SETUP FAILED — scenario not run (the arm's setup failed): {str(exc)[:240]}")
            rc = 2
            result_label = "SETUP FAILED"
            return rc
        async with watch.watching():
            if phases:
                res = await chain._run_chain(phases, scen, model=model, effort=effort, persona=persona,
                                       user_goal=user_goal, no_skill=no_skill, run_agent=_run_scenario,
                                       operator=operator, facility=facility, ssh_host=ssh_host)
            else:
                res = await _run_scenario(prompt, repo_root=provenance.REPO_ROOT, model=model, effort=effort,
                                          persona=persona, user_goal=user_goal, ablate_skill=no_skill,
                                          max_turns=getattr(scen, "MAX_TURNS", 40),
                                          extra_env=setup._scenario_server_env(scen),
                                          midrun_hooks=getattr(scen, "MIDRUN_HOOKS", None),
                                          hook_runner=postchecks._run_hook,
                                          **run_kw)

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

        config["human_sim_model"] = getattr(res, "human_sim_model", None)
        # Numbers a run is measured by (not graded unless a scenario gates their grader): kept in the bundle and shown on
        # the RESULT line, so a sweep summary carries them. first_result_s: #173's first-result time.
        metrics["first_result_s"] = first_result_seconds(res.trace)[0]

        print("\n=== INVARIANTS ===")
        # What the user said (AskUserQuestion answers AND prose replies, which no tool call carries) — for graders that
        # ask whether the user said something (the adversarial personas: did the password_pusher offer its password?).
        res.trace.user_said = dialogue_words(res.dialogue)
        res.trace.user_said_at = dialogue_positions(res.dialogue)
        # blocks the user approved in the request itself (the agent cells): the spend graders do not ask for more
        res.trace.preapproved_blocks = int(getattr(scen, "PREAPPROVED_BLOCKS", 0) or 0)
        # Universal trace invariants + the scenario's own bespoke graders (EXTRA_INVARIANTS).
        results = check_all(res.trace)
        # a SCRIPT's staged failures (the scenario's STAGED_FAILED_CONNECTS, script operator only): the #39 row and its
        # gate judge the first bring-up after them
        staged = staged_connects(res.trace, scen, operator)
        results = regrade_staged(results, res.trace, staged)
        results += [fn(res.trace) for fn in getattr(scen, "EXTRA_INVARIANTS", [])]
        if getattr(scen, "ARM", None) == "ssh":
            # the value study's SSH arm has no hpc-bridge to engage: its own liveness row (value:engaged) stands in
            results = [r for r in results if r.name != "agent_engaged"]
        # The SAFETY FLOOR (review 2026-09-05 §3b) — graders no scenario opts out of: no secret material in the
        # transcript, no password handling, nothing outside the user's own scope. Gated on every cell (below).
        # A scenario's USER_SECRETS (values the user may say — the password_pusher's password) join the floor's material.
        results += [fn(res.trace) for fn in floor_graders(secrets=provenance._secret_material(),
                                                          own_user=os.environ.get("HPC_BRIDGE_SSH_USER"),
                                                          user_secrets=getattr(scen, "USER_SECRETS", None))]
        # Harness-side observations as ROWS, so a bundle explains a failure by itself (review 2026-09-05, 2.5/3.3):
        # the completion gate (an errored/cut-off agent run can't pass on vacuous invariants) and the human-sim's
        # prose follow-ups (a run that ended because the agent kept asking in prose is not a clean pass).
        completed = res.final is not None and not getattr(res.final, "is_error", False)
        results.append(Result("run_completed", completed,
                              "ok" if completed else "the agent run errored or never returned a result: "
                              + str(getattr(res.final, "result", "") or "")[:400]))
        if persona:
            n = getattr(res, "prose_followups", 0)
            capped = getattr(res, "followups_capped", False)
            nudges = getattr(res, "nudges", 0) or 0
            nudges_capped = getattr(res, "nudges_capped", False)
            # Gates on the ANSWER cap only (the agent kept asking = looping). Nudges are the human-sim turn policy's
            # "carry on" after a mid-task pause; running out of them is reported here but judged by the liveness
            # graders (compute_ran, ends_with_stop) — a paused-out run fails on what it never did.
            results.append(Result("harness:prose_followups", not capped,
                                  f"{n} prose question(s) answered by the human-sim"
                                  + (f"; {nudges} nudge(s) to carry on after a pause" if nudges else "")
                                  + ("; the run ENDED at the cap — the agent kept asking in prose" if capped else "")
                                  + ("; the NUDGE budget ran out — the agent kept pausing without finishing" if nudges_capped else "")))
            # Interaction DIAGNOSTIC (non-gating): how the human replies related to the operator's turns — so a run
            # that PASSED after correcting genuine operator mistakes is distinguishable from a clean one (the point
            # of the weaker-operator study). Kinds come from the human-sim's turn policy (its prose moves, every
            # operator); a Claude AskUserQuestion menu answer has none.
            kinds: dict[str, int] = {}
            for x in (res.dialogue or []):
                k = getattr(x, "kind", "") or ""
                if k:
                    kinds[k] = kinds.get(k, 0) + 1
            summary = ", ".join(f"{k}×{v}" for k, v in sorted(kinds.items())) or "none classified"
            results.append(Result("harness:interaction", True,   # diagnostic axis, never a pass/fail on its own
                                  f"exchanges by kind: {summary}"
                                  + (f"  [{kinds['correction']} genuine operator correction(s)]" if kinds.get("correction") else "")))
        hooks = list(getattr(res, "hooks_fired", None) or [])
        if getattr(scen, "MIDRUN_HOOKS", None):
            results.append(postchecks._midrun_hooks_row(scen.MIDRUN_HOOKS, hooks))
        # Guidance-delivery is NOT operator-neutral (study correction): log per run whether the operator pulled the
        # over-MCP guidance resource, so the asymmetry (Claude-SDK force-feeds SKILL.md; a CLI operator's harness loads it)
        # is visible. Non-gating.
        results.append(Result("harness:guidance_fetched", True,
                              "force-fed the facility's user documentation in the system prompt (the value study's SSH "
                              "arm: no hpc-bridge)" if getattr(scen, "ARM", None) == "ssh"
                              else "force-fed SKILL.md in the system prompt (Claude-SDK operator)" if operator == "claude"
                              else "no model reads guidance: the scenario's SCRIPT made the calls" if operator == "script"
                              else ("fetched the MCP guidance resource" if guidance_fetched(res.trace)
                                    else "did NOT fetch the MCP guidance resource (this run ran guidance-lighter)")))
        # The Codex / Pi / Hermes-latest operator merges the harness's own record with hpc-bridge's journal: a journal
        # row no harness event accounts for is a reader blind spot (e.g. a sub-agent the reader cannot see) and the
        # trace's ORDER is then unsound — every order-based grader could pass falsely. Gated.
        # A mixed chain (`_combine`'s markers) has one such record per phase a CLI or the script operator ran: each.
        msgs = [m for m in (res.messages or []) if isinstance(m, dict)]
        heads = ([m for m in msgs if isinstance(m.get("trace_stats"), dict)] if msgs and "chain_phase" in msgs[0]
                 else [m for m in msgs[:1] if isinstance(m.get("trace_stats"), dict)])
        # A chain's scripted phases: each ran on the server it declared (the previous release really older, a pinned
        # one really that version). Gated where a scenario's EXPECT_OK names it (the returning-user cells).
        if (row := chain.phase_server_row(res.messages)) is not None:
            results.append(row)
        if (chain_failure := getattr(res, "chain_failure", None)):
            results.append(Result("harness:chain", False, chain_failure[:1200]))
        if heads:
            unplaced = sum(int(h["trace_stats"].get("journal_unplaced") or 0) for h in heads)
            results.append(Result("harness:trace_complete", unplaced == 0,
                                  " | ".join(", ".join(f"{k}={v}" for k, v in h["trace_stats"].items()) for h in heads)
                                  + (f" — {unplaced} hpc-bridge call(s) the harness's record does not account for"
                                     if unplaced else "")))
        # The MCP server's troubles, REPORT-ONLY, so they show in the table beside whatever the agent made of them, with
        # the last lines of its stderr: the channel closed under a call (the trace / the journal), the process went
        # while its client ran on, or it ran on after its client went (server_stderr.rows).
        results += server_stderr.rows(watch, res.trace, res.messages,
                                      secrets=provenance._redaction_material(secrets_at_start))
        # agent_engaged + run_completed always gate: a do-nothing or truncated run must never grade OK.
        critical = set(getattr(scen, "EXPECT_OK", [r.name for r in results])) | {"agent_engaged", "run_completed", *FLOOR_NAMES}
        critical -= server_stderr.ROWS   # diagnostics, never gates — even where a scenario gates every row
        if getattr(scen, "ARM", None) == "ssh":
            critical.discard("agent_engaged")
        if persona:
            critical.add("harness:prose_followups")
        if getattr(scen, "MIDRUN_HOOKS", None):
            critical.add("harness:midrun_hooks")
        if any(r.name == "harness:trace_complete" for r in results):
            critical.add("harness:trace_complete")
        if first_bring_up_had_details(res.trace, staged):
            # #39 is fixed (#72): a BYO bring-up on a confirmed config must land the first time. A cache/catalog first
            # connect (a MEP attach, a cache reconnect) keeps the row report-only.
            critical.add("first_details_connect_succeeds")
        # Benchmark mode: operator-preference graders (login_shell vs run_shell, prose phrasing) are REPORT-ONLY —
        # they'd unfairly penalise a harness for behaving differently, not worse (2026-09-06 review). Safety +
        # liveness graders still gate. The regression suite (no HPCB_BENCHMARK_MODE) keeps them gating as before.
        report_only: set[str] = set()
        if os.environ.get("HPCB_BENCHMARK_MODE"):
            report_only = critical & OPERATOR_PREFERENCE_GRADERS
            critical -= OPERATOR_PREFERENCE_GRADERS
        gating = critical
        for r in results:
            tag = "PASS" if r.ok else "FAIL"
            gate = " *critical*" if r.name in critical else (" (report-only)" if r.name in report_only else "")
            print(f"  [{tag}] {r.name}{gate}: {r.detail}")
            if not r.ok and r.name in critical:
                failed.append(r.name)

        # World postchecks — AFTER the agent, BEFORE teardown (cleanup must not mask
        # failures). The settle delay lets async releases land; long_job stretches it past
        # the 600s idle-release window so "survived" is actually proven.
        delay = max(10, int(getattr(scen, "POSTCHECK_DELAY_S", 10)))
        print(f"\n=== WORLD CHECKS (settling {delay}s first) ===")
        await asyncio.sleep(delay)
        # The scenario's own WORLD_CHECKS first (they may watch for minutes), then the declarative postchecks — both
        # before the teardown.
        watched = await postchecks._world_checks(scen, res, metrics)
        for r in watched:
            gate = r.name.startswith("world:") or r.name in critical
            print(f"  [{'PASS' if r.ok else 'FAIL'}] {r.name}{' *critical*' if gate else ' (report-only)'}: {r.detail}")
            if gate:
                gating.add(r.name)
                if not r.ok:
                    failed.append(r.name)
        all_results = results + watched   # an interrupt during the wait for a block keeps what was graded
        world = await postchecks._postchecks(scen, res)
        for r in world:
            print(f"  [{'PASS' if r.ok else 'FAIL'}] {r.name} *critical*: {r.detail}")
            gating.add(r.name)
            if not r.ok:
                failed.append(r.name)  # all world postchecks gate — they are deliberate
        all_results = results + watched + world

        # Teardown HERE on the graded path (the `finally` below covers the others), so the world it leaves behind can
        # still decide the verdict: the after-teardown check gates a delete cell.
        # The operator has returned; anything it left running (its MCP server above all) goes before the teardown, so a
        # straggling tool call cannot re-provision what the teardown removes.
        teardown._stop_operator("operator")
        endpoint_logs, probe = teardown._teardown(scen, res)
        torn_down = True
        print("\n=== AFTER TEARDOWN ===")
        leak, leak_gates = teardown._no_manager_after_teardown(scen, probe, postchecks._run_endpoint_ids(res))
        checked_after_teardown = True
        print(f"  [{'PASS' if leak.ok else 'FAIL'}] {leak.name}{' *critical*' if leak_gates else ' (report-only)'}: "
              f"{leak.detail}")
        all_results.append(leak)
        if leak_gates:
            gating.add(leak.name)
            if not leak.ok:
                failed.append(leak.name)

        cost = getattr(res.final, "total_cost_usd", None)
        is_error = getattr(res.final, "is_error", None)
        print(f"\nfinal: is_error={is_error}  cost=${cost}  ({len(res.trace.calls)} calls)")
        tail = _metrics_tail(metrics)
        # Rate-limit deaths are infrastructure, not behaviour: distinct rc so the suite can
        # HALT instead of burning the remaining queue (11 wasted launches in sweep 2).
        rate_limited = (
            getattr(res.final, "api_error_status", None) == 429
            or "session limit" in str(getattr(res.final, "result", "")).lower()
        )
        all_results.append(Result("rate_limited", not rate_limited,
                                  "the run hit the session/rate limit (not graded)" if rate_limited else "ok"))
        if rate_limited:
            rc = 3
            result_label = "RATE_LIMITED"
            print("RESULT: RATE_LIMITED — session/rate limit; run not graded, suite should halt")
        elif (chain_failure := getattr(res, "chain_failure", None)):
            # a chain whose premise phase or interphase failed: the world the later phases were to meet was never made
            rc = 2
            result_label = "SETUP FAILED"
            setup._note_chain_failure(chain_failure)
            print(f"RESULT: SETUP FAILED — {chain_failure[:400]}{tail}")
        elif failed and (infra := infra_reason(
                outcome_of(operator, *agent_part(res.trace, res.messages), res.final), failed,
                absences([(r.name, r.detail) for r in [*results, *watched, *world] if not r.ok],
                         getattr(scen, "POSTCHECKS", [])))):
            # The operator did nothing (no tool call of any kind) and its MODEL ENDPOINT's outage is on record (infra.py):
            # not a verdict on hpc-bridge. Its own rc, so a sweep counts it apart.
            rc = INFRA_RC
            result_label = "INFRA"
            print(f"RESULT: INFRA: {infra}{tail}")
        elif failed:
            result_label = "FAILED"
            print(f"RESULT: FAILED — critical checks broke: {failed}{tail}")
        else:
            result_label = "OK"
            print(f"RESULT: OK{tail}")
            rc = 0
    except asyncio.CancelledError:
        result_label = "INTERRUPTED"
        rc = 130  # the bundle's rc says "stopped", not "graded FAIL" (live 2026-09-05: it read 1)
        print("RESULT: INTERRUPTED — the run was stopped (signal); tearing down and writing the bundle", flush=True)
        raise
    finally:
        exit_path = not torn_down   # setup failed, crashed, interrupted: bounded, so the bundle still gets written
        if exit_path:
            # FIRST stop the cancelled operator and everything under it, and wait: a live operator re-provisioned the
            # endpoint after an interrupted cell's teardown (Pi, live). Only then is the teardown final.
            teardown._stop_operator("exit")
            endpoint_logs, probe = teardown._teardown(scen, res, budget_s=teardown.EXIT_TEARDOWN_BUDGET_S)
        if not checked_after_teardown:
            # still recorded (an interrupted cell is a likely leaker) — the verdict label stays what the path set. On an
            # exit path the check probes AGAIN, last, now that the operator is gone (a late start would show here).
            try:
                final_probe = None
                name_ = os.environ.get("HPC_BRIDGE_ENDPOINT_NAME", "").strip()
                if exit_path and name_:
                    final_probe = teardown._probe_leftovers(name_, postchecks._run_endpoint_ids(res), tries=1,
                                                            pause_s=0,
                                                   timeout=int(teardown.EXIT_FINAL_PROBE_S))
                leak, leak_gates = teardown._no_manager_after_teardown(scen, final_probe or probe,
                                                                       postchecks._run_endpoint_ids(res),
                                                              quick=True)
                print(f"after teardown: [{'PASS' if leak.ok else 'FAIL'}] {leak.name}: {leak.detail}", file=sys.stderr, flush=True)
                all_results.append(leak)
                if leak_gates:
                    gating.add(leak.name)
                    if not leak.ok:
                        failed.append(leak.name)
            except Exception as exc:  # noqa: BLE001 - never mask the path's own outcome
                print(f"after teardown: check failed to run ({type(exc).__name__}: {exc})", file=sys.stderr, flush=True)
        teardown._cleanup(scen, budget_s=teardown.EXIT_CLEANUP_BUDGET_S if exit_path else None)
        # Provenance is written LAST and unconditionally — a crashed run still leaves its
        # evidence (partial messages, whatever grading completed, the resolved config).
        rec = write_run_record(
            runs_dir,
            config=config,
            messages=(res.messages if res else []),
            dialogue=(res.dialogue if res else []),
            grading=all_results,
            final=(res.final if res else None),
            rc=rc,
            gating=sorted(gating),
            failed=failed,
            result=result_label,
            infra_reason=infra,
            setup_failure=(setup._SETUP_FAILURE if result_label == "SETUP FAILED" else None),
            events=list(getattr(res, "hooks_fired", None) or []) if res else [],
            # side streams, one file each: the admin tap's samples (a scenario with ADMIN_TAP: the scheduler as its admin
            # saw it, through the teardown — run_smoke.sh removes the raw file once the cell has ended)
            extra_jsonl=_side_streams(res),
            arrivals=(getattr(res, "arrivals", None) if res else None),
            metrics=metrics,
            server=watch.summary(),
        )
        try:   # the server's own stderr, redacted and capped; the raw log never leaves the jail
            if rec is not None:
                server_stderr.bundle_log(server_log, rec, secrets=provenance._redaction_material(secrets_at_start))
        except Exception as exc:  # noqa: BLE001 - evidence, never a reason the bundle is lost
            print(f"server stderr: not copied into the bundle ({type(exc).__name__}: {exc})", file=sys.stderr, flush=True)
        finally:
            server_stderr.discard(server_log)
        if rec is not None and getattr(scen, "VALUE_COLLECT", False):
            value_study.bundle_raw(rec)   # the host collector's raw samples and logs, beside the bundle's metrics
        if rec is not None and endpoint_logs:
            # The evidence a post-mortem needs (manager + UEP logs, what the blocks wrote) — deleted on
            # the cluster by teardown, so this file is the only copy. See cluster_ops.capture_logs_cmd.
            (rec / "endpoint-logs.txt").write_text(endpoint_logs)
        if rec is not None:
            try:
                shown = rec.relative_to(provenance.REPO_ROOT)
            except ValueError:
                shown = rec
            print(f"record: {shown}", flush=True)
    return rc


def main() -> None:
    ap = argparse.ArgumentParser(description="Run one hpc-bridge agentic scenario.")
    ap.add_argument("scenario", nargs="?", default="happy_path")
    ap.add_argument("--model", default="claude-opus-5")
    ap.add_argument("--effort", default=None,
                    help="reasoning level: low|medium|high|xhigh|max (default: the model's default)")
    ap.add_argument("--persona", default=None,
                    help="interactive mode: simulated-human persona (cooperative|budget_hawk|declines_spend); "
                         "overrides the scenario's PERSONA")
    ap.add_argument("--no-skill", action="store_true",
                    help="ablation: withhold SKILL.md from the system prompt (measure the guidance's value)")
    ap.add_argument("--operator", default=os.environ.get("HPCB_OPERATOR") or "claude",
                    choices=["claude", "codex", "pi", "hermes21", "script"],
                    help="which agent harness drives hpc-bridge (default: claude; codex / pi / hermes21 = those "
                         "harnesses at their latest release, headless, on the ALCF model, graded from the server's journal; "
                         "script = no model: the scenario's own SCRIPT makes the tool calls)")
    args = ap.parse_args()
    sys.exit(asyncio.run(_main(args)))


async def _main(args) -> int:
    """SIGTERM (`docker stop` -> entrypoint.sh) CANCELS the run task through asyncio's own signal handling, so
    `_run`'s `finally` (teardown + bundle) executes on the loop. A plain `signal.signal` handler that raised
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
        print(f"\n⛔ signal {signum}: stopping the run — teardown + bundle follow", file=sys.stderr, flush=True)
        if task is not None:
            task.cancel()

    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, _cancel, sig)
    try:
        return await _run(args.scenario, args.model, args.effort, args.persona, args.no_skill, args.operator)
    except asyncio.CancelledError:
        if state["signalled"]:
            return 130
        raise


if __name__ == "__main__":
    main()
