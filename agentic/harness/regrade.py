"""Offline re-grader: replay stored provenance bundles through the CURRENT invariants.

The bundles' messages.jsonl is the grading substrate, so invariant changes can be validated
against every past run without re-running any agent:

    uv run python -m agentic regrade [runs_dir] [--strict]

For each bundle: rebuild the Trace, run the universal registry + the scenario's
`extra_invariants`, and diff per-invariant verdicts against what record.json stored (world:
postchecks are skipped — they measured the live cluster, which is gone). Reports verdict
flips and fresh critical failures, then a summary. A failing bundle whose operator produced
nothing to grade because its model endpoint failed is reported INFRA, as run.py decides it
live (infra.py), and does not count as "would now grade FAIL". Each bundle's scenario is
imported afresh under that bundle's own run environment (RUN_ENV, load_scenario): a scenario
builds graders from it at import — the canary cells' nonce comes from HPCB_RUNID.
"""
from __future__ import annotations

import argparse
import json
import os
import sys
from collections.abc import Sequence
from pathlib import Path
from types import ModuleType

from agentic.harness.checks.invariants import (
    FLOOR_NAMES,
    OPERATOR_PREFERENCE_GRADERS,
    Result,
    ToolCall,
    Trace,
    check_all,
    dialogue_positions,
    dialogue_words,
    first_bring_up_had_details,
    floor_graders,
    regrade_staged,
    staged_connects,
)
from agentic.harness.infra import PREFLIGHT_ROW, absences, agent_part, bundle_final, infra_reason, outcome_of
from agentic.harness.operators.trace_adapter import insert_interjections, trace_from_bundle
from agentic.harness.spec import FOLDER, ScenarioSpec, UnknownScenario, load

# The per-run environment a scenario module reads WHEN IT IS IMPORTED — so the replay must re-create it per bundle:
# HPCB_RUNID (canaries.nonce: the canary cells' graders, `setup` and `postchecks`), HPC_BRIDGE_SSH_HOST (older bundles'
# graders named the login host), HPC_BRIDGE_ENDPOINT_NAME and HPCB_TARGET_NODES (`postchecks`, `setup`),
# HPCB_RETURNING_CELL and HPCB_RETURNING_LEVELS (returning_user's cell and the levels it RAN under: they pick the graders,
# and a regenerated table gives the id other levels — the review of 2026-10-30) and HPCB_TARGET_CAPS (a hook's
# scheduler, envelope_ceiling_sums' unit).
# test_regrade holds every scenario to it.
RUN_ENV = ("HPCB_RUNID", "HPC_BRIDGE_SSH_HOST", "HPC_BRIDGE_ENDPOINT_NAME", "HPCB_TARGET_NODES",
           "HPCB_RETURNING_CELL", "HPCB_RETURNING_LEVELS", "HPCB_TARGET_CAPS")


def run_env(rec: dict) -> dict[str, str | None]:
    """RUN_ENV as the live run had it: the record's env snapshot (provenance._safe_env), HPCB_RUNID falling back to
    config.runid (run.py's copy of it, in every bundle). None = unset, as it was in the jail."""
    env = rec.get("env") or {}
    out = {k: None if env.get(k) is None else str(env[k]) for k in RUN_ENV}
    runid = (rec.get("config") or {}).get("runid")
    if out["HPCB_RUNID"] is None and runid is not None:
        out["HPCB_RUNID"] = str(runid)
    return out


def _setenv(k: str, v: str | None) -> None:
    if v is None:
        os.environ.pop(k, None)
    else:
        os.environ[k] = v


def _scenario_modules() -> dict[str, ModuleType]:
    """The cached modules that are scenario FILES, in any domain's folder: not the package itself, whose path finds them, and
    not a test's stand-in module, which has no file."""
    return {k: m for k, m in list(sys.modules.items())
            if (file := getattr(m, "__file__", None)) and Path(file).name != "__init__.py" and FOLDER.name in Path(file).parts
            and Path(file).resolve().is_relative_to(FOLDER)}


def _set_on_package(name: str, module: ModuleType | None) -> None:
    """A module is also an attribute of its package, which `from package import module` reads before the cache."""
    package, _, child = name.rpartition(".")
    if package in sys.modules:
        if module is None:
            vars(sys.modules[package]).pop(child, None)
        else:
            setattr(sys.modules[package], child, module)


def _drop(name: str) -> None:
    del sys.modules[name]
    _set_on_package(name, None)


def load_scenario(name: str, rec: dict) -> ScenarioSpec | None:
    """Import scenario `name` FRESH under its bundle's run environment (run_env); None when there is no such scenario
    (it went since the run). One that is there and does not import raises: without its graders the bundle would grade
    clean.

    A scenario derives state from that environment at import — the canary cells build their nonce, and with it their
    graders, from HPCB_RUNID — so a module cached from another bundle, or imported under the regrading shell's env,
    grades the wrong run (every canary bundle's `canary_reached_agent` flipped to FAIL). Every scenario module is
    dropped from the cache for the import (they import each other), and the env and the cache are put back after it:
    the spec returned keeps its own graders."""
    saved_env = {k: os.environ.get(k) for k in RUN_ENV}
    saved_mods = _scenario_modules()
    try:
        for k, v in run_env(rec).items():
            _setenv(k, v)
        for k in saved_mods:
            _drop(k)
        try:
            return load(name)
        except UnknownScenario:
            return None
    finally:
        for k, v in saved_env.items():
            _setenv(k, v)
        for k in _scenario_modules():
            _drop(k)
        for k, m in saved_mods.items():
            sys.modules[k] = m
            _set_on_package(k, m)


def _first_line(d: Path) -> dict:
    with (d / "messages.jsonl").open() as fh:
        for line in fh:
            if line.strip():
                try:
                    row: dict = json.loads(line)
                    return row
                except json.JSONDecodeError:
                    return {}
    return {}


def has_reader(d: Path) -> bool:
    """Whether `bundle_trace` can read this bundle: its first row is of a layout an operator writes today, or it has no
    row at all (a run that never started). Bundles of operators since retired (2026-12) stay on disk, unread."""
    first = _first_line(d)
    return not first or "chain_phase" in first or "__type__" in first or ("harness" in first and "rc" in first)


def bundle_trace(d: Path) -> Trace:
    """Rebuild the graded Trace from a bundle, whichever operator wrote it — sniffed from messages.jsonl's shape: a mixed
    chain (`chain_phase`), the cli_runner record (`harness`: Codex, Pi, Hermes, the script operator), or the SDK
    dict-form (`__type__`: the Claude SDK operator, and `alcf`)."""
    first = _first_line(d)
    if "chain_phase" in first:
        return chain_trace(_rows(d))
    if "harness" in first and "rc" in first:
        from agentic.harness.operators.cli_runner import trace_from_bundle_messages
        return trace_from_bundle_messages(
            [json.loads(line) for line in (d / "messages.jsonl").read_text().splitlines() if line.strip()])
    return trace_from_bundle(d)


def _started(d: Path) -> dict[str, Trace]:
    """The traces of the agents that the run's own started (provenance.py keeps each in a folder of its own)."""
    return {f.parent.name: bundle_trace(f.parent) for f in sorted(d.glob("agents/*/messages.jsonl"))}


def chain_trace(rows: list) -> Trace:
    """A mixed chain's bundle (chain.py `_combine` with labels): each phase's rows open with a `chain_phase` marker and are
    in their own operator's layout — the script's or a CLI's steps-and-journal rows (cli_runner), the Claude SDK's
    stream (trace_adapter). Each phase is read with its reader and stamped with its index, the texts' places shifted
    past the earlier phases' calls, as `_combine` does live."""
    from agentic.harness.operators.cli_runner import trace_from_bundle_messages
    from agentic.harness.operators.trace_adapter import trace_from_rows

    phases: list[tuple[int, list]] = []
    for m in rows:
        if isinstance(m, dict) and "chain_phase" in m:
            phases.append((int(m["chain_phase"]), []))
        elif phases:
            phases[-1][1].append(m)
    calls: list[ToolCall] = []
    texts: list[str] = []
    text_at: list[int] = []
    text_phase: list[int] = []
    scripted = [int(m["chain_phase"]) for m in rows if isinstance(m, dict) and "chain_phase" in m
                and str(m.get("operator") or "").startswith("script")]
    for k, seg in phases:
        head = next((m for m in seg if isinstance(m, dict)), {})
        t = trace_from_bundle_messages(seg) if "harness" in head and "rc" in head else trace_from_rows(seg)
        if len(t.text_at) == len(t.texts):
            text_at += [len(calls) + n for n in t.text_at]
        for c in t.calls:
            c.phase = k
            calls.append(c)
        texts += t.texts
        text_phase += [k] * len(t.texts)
    return Trace(calls, texts, text_at if len(text_at) == len(texts) else [], text_phase=text_phase,
                 scripted_phases=scripted)


def _rows(d: Path) -> list:
    """messages.jsonl's rows as stored (unparseable lines skipped)."""
    out = []
    for line in (d / "messages.jsonl").read_text().splitlines():
        if line.strip():
            try:
                out.append(json.loads(line))
            except json.JSONDecodeError:
                continue
    return out


def _preflight(rec: dict) -> str | None:
    """A cell cli/cell.py never launched — its ALCF probe found the model endpoint unhealthy (alcf_probe.py) — keeps the
    probe's reason: there is no run to re-derive anything from."""
    pre = next((g for g in rec.get("grading", []) if g.get("name") == PREFLIGHT_ROW and not g.get("ok")), None)
    return None if pre is None else str(pre.get("detail") or "the model endpoint was unhealthy before launch")


def bundle_infra(d: Path, rec: dict, t: Trace, crit_fail_names: list[str],
                 postchecks: Sequence[dict] = ()) -> str | None:
    """Why a bundle that fails is INFRA, as run.py decided it live (infra.py), or None. `postchecks`: the scenario's
    `postchecks`, which say which stored world failures only found missing what the agent's work would have left."""
    if not crit_fail_names or rec.get("rc") == 3 or rec.get("result") not in (None, "OK", "FAILED", "INFRA"):
        return None   # INFRA replaces a graded FAILED only: never RATE_LIMITED, INTERRUPTED, SETUP FAILED or CRASHED
    # what was not re-run here but did fail live — world checks, the harness rows (the leak probe after the teardown,
    # the mid-run hooks): INFRA never hides one, except a check that failed only because nothing ran (infra.absences)
    failed_rows = [(str(g["name"]), str(g.get("detail") or "")) for g in rec.get("grading", []) if not g.get("ok")]
    world = [(name, detail) for name, detail in failed_rows if name.startswith("world:")]
    stored = list(rec.get("failed") or []) + [name for name, _ in world]
    rows = _rows(d)
    operator = (rec.get("config") or {}).get("operator") or "claude"
    return infra_reason(outcome_of(operator, *agent_part(t, rows), bundle_final(rows, rec.get("final"))),
                        crit_fail_names + stored,
                        absences(failed_rows, postchecks))


def _graded(d: Path, rec: dict, scen: ScenarioSpec) -> tuple[Trace, list[Result], set[str]]:
    """A bundle's trace, the graders' rows on it, and the names of those that gate."""
    cfg = rec.get("config", {})
    t = insert_interjections(bundle_trace(d), [e for e in rec.get("events") or [] if e.get("interject")])
    t.user_said = dialogue_words(rec.get("dialogue"))   # what the user said, as grading.py stamps it live
    t.user_said_at = dialogue_positions(rec.get("dialogue"))
    t.preapproved_blocks = scen.preapproved_blocks   # as grading.py stamps it live
    # the floor replays too — without the jail's secret material (no_secret_material says so, vacuously), but with
    # the scenario's `user_secrets` (a fixture in the module: the replay compares exactly what the live run did), in the
    # records of the agents that the run's own started too
    results = check_all(t) + [fn(t) for fn in floor_graders(own_user=cfg.get("pool_user"),
                                                             user_secrets=scen.user_secrets, started=_started(d))]
    # a SCRIPT's staged failures, as grading.py honours them: only under the script operator
    staged = staged_connects(t, scen, cfg.get("operator"))
    results = regrade_staged(results, t, staged)
    results += [fn(t) for fn in scen.extra_invariants]
    critical = {"agent_engaged", *FLOOR_NAMES, *(scen.expect_ok or ())}
    if first_bring_up_had_details(t, staged):   # the same conditional gate as grading.py: a details= bring-up must land first time
        critical.add("first_details_connect_succeeds")
    return t, results, critical


def regrade(runs_dir: Path, *, strict: bool = False) -> int:
    """Replay every bundle. `strict`: exit 1 when any bundle would now grade FAIL (a CI guard over a golden
    corpus). The completion gate is re-derived from the persisted `rc`/`final` — a bundle with rc=1 and every
    trace row PASS used to re-grade as OK (review 2026-09-05, 2.5). An INFRA bundle, and one no reader is left for
    (`has_reader`), is reported, never counted as "would now grade FAIL". One that could not be graded is reported too,
    and the exit is 1."""
    bundles = flips = now_failing = now_infra = unread = ungraded = 0
    for d in sorted(runs_dir.iterdir()):
        if not (d / "record.json").exists() or not (d / "messages.jsonl").exists():
            continue
        bundles += 1
        rec = json.loads((d / "record.json").read_text())
        cfg = rec.get("config", {})
        scen_name = cfg.get("scenario", "?")
        old = {g["name"]: g["ok"] for g in rec.get("grading", [])
               if not g["name"].startswith("world:")}
        pre = _preflight(rec)
        if pre is not None:   # cli/cell.py never launched the cell (its ALCF probe): nothing to re-grade
            now_infra += 1
            print(f"[INFRA] {d.name}  (not launched)\n        INFRA: {pre[:200]}")
            continue

        if not has_reader(d):
            unread += 1
            print(f"[SKIP] {d.name}  (no reader for this bundle's layout: operator {cfg.get('operator') or '?'}, since retired)")
            continue

        # under THIS bundle's run env: its graders are this run's. A scenario that is gone has none, nor any gate, of its own
        scen = load_scenario(scen_name, rec) or ScenarioSpec(name=scen_name)
        try:
            t, results, critical = _graded(d, rec, scen)
        except Exception as exc:  # noqa: BLE001 - what a model wrote and a grader cannot read: the others are still graded
            ungraded += 1
            print(f"[ERROR] {d.name}  (could not be graded: {type(exc).__name__}: {exc})")
            continue
        # the completion gate, from what the bundle recorded (not from the trace)
        fin = rec.get("final") or {}
        completed = rec.get("rc") != 3 and fin.get("is_error") is False
        results.append(Result("run_completed", completed, "ok" if completed else f"rc={rec.get('rc')} is_error={fin.get('is_error')}"))
        critical.add("run_completed")
        # Benchmark mode (recorded in the config): the operator-preference graders were REPORT-ONLY live, so they
        # must not decide the replayed verdict either — else every cross-harness bundle "would now grade FAIL".
        if cfg.get("benchmark_mode"):
            critical -= OPERATOR_PREFERENCE_GRADERS
        new = {r.name: r for r in results}

        changed = [(n, old[n], new[n].ok) for n in old if n in new and old[n] != new[n].ok]
        fresh_crit_fails = [r for r in results
                            if not r.ok and r.name in critical and r.name not in old]
        crit_fail_names = [r.name for r in results if not r.ok and r.name in critical]
        label = (f"{cfg.get('persona') or 'auto'}"
                 f"{', ~skill' if cfg.get('ablate_skill') else ''}")
        infra = bundle_infra(d, rec, t, crit_fail_names, scen.postchecks)
        tag = "INFRA" if infra else "FAIL" if crit_fail_names else "OK  "
        if infra:
            now_infra += 1
        elif crit_fail_names:
            now_failing += 1
        stored = rec.get("result")
        infra_change = stored in ("FAILED", "INFRA") and (stored == "INFRA") != bool(infra)
        mark = "  <-- verdict change" if (changed or fresh_crit_fails or infra_change) else ""
        print(f"[{tag}] {d.name}  ({label}){mark}")
        if infra:
            print(f"        INFRA: {infra[:200]}")
        if infra_change:
            print(f"        stored {stored} -> now {tag.strip()}")
        for n, o, w in changed:
            flips += 1
            print(f"        flip {n}: {'PASS' if o else 'FAIL'} -> {'PASS' if w else 'FAIL'}"
                  f" — {new[n].detail[:110]}")
        for r in fresh_crit_fails:
            print(f"        new critical FAIL {r.name} — {r.detail[:110]}")
    print(f"\n{bundles - unread - ungraded} bundles re-graded · {flips} per-invariant verdict flips · "
          f"{now_failing} would now grade FAIL · {now_infra} INFRA (the model endpoint failed: not graded)"
          + (f" · {unread} skipped (a retired operator's layout: no reader)" if unread else "")
          + (f" · {ungraded} could not be graded" if ungraded else ""))
    return 1 if ungraded or (strict and now_failing) else 0


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(prog="python -m agentic regrade", allow_abbrev=False, description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("runs_dir", nargs="?", type=Path, default=FOLDER.parent / "runs",
                        help="the folder of stored bundles (default: agentic/runs)")
    parser.add_argument("--strict", action="store_true", help="exit 1 when a stored run would now grade FAIL")
    args = parser.parse_args(argv)
    return regrade(args.runs_dir, strict=args.strict)


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
