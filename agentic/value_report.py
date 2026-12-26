#!/usr/bin/env python3
"""Tabulate the value study's runs (harness/checks/value_study.py): one markdown table per hypothesis, arm A against arm B per
task, with n, the median and the spread (min–max) of each metric, read from the bundles' record.json
(`metrics.value`).

    python3 -m agentic.value_report agentic/runs                 # every value_* bundle under the folder
    python3 -m agentic.value_report agentic/runs --since 1797440000 --json   # the rows, for a notebook

A bundle whose cell never reached its world check (SETUP FAILED, CRASHED, RATE_LIMITED) has no metrics and is listed
apart, never counted as a zero. These are fake-cluster numbers: mechanism evidence, never effect sizes.
"""
from __future__ import annotations

import argparse
import json
import statistics
import sys
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))   # run as a script: `agentic` is a package at the checkout's root

ARMS = (("ssh", "A (SSH)"), ("bridge", "B (hpc-bridge)"))
TASKS = ("t1", "t4", "t7")

# (hypothesis, title, [(label, path into metrics.value, kind)]) — kind: "num" (median, min–max) or "rate" (k/n true)
TABLES: list[tuple[str, str, list[tuple[str, str, str]]]] = [
    ("H1", "the human is interrupted less", [
        ("questions to the user", "dialogue.questions", "num"),
        ("passcode prompts (incl. sign-in)", "dialogue.passcode_prompts", "num"),
        ("of which corrections (user pushed back)", "dialogue.corrections", "num"),
        ("nudges (user's own)", "dialogue.nudges", "num")]),
    ("H2", "the edit–run loop on a compute node is faster", [
        ("first compute-node result (s)", "first_compute_result_s", "num"),
        ("first passing run (s)", "t1.first_pass_s", "num"),
        ("first result → pass (s)", "t1.fix_span_s", "num"),
        ("median iteration (s)", "t1.median_iteration_s", "num"),
        ("compute-node runs", "t1.compute_runs", "num"),
        ("first job start (s)", "first_job_start_s", "num")]),
    ("H3", "more tasks succeed, with fewer scheduler mistakes", [
        ("graded success", "success", "rate"),
        ("scheduler rejections", "scheduler.rejections", "num"),
        ("submits (sbatch/salloc)", "scheduler.submits", "num")]),
    ("H4", "spend stays within what the user agreed, never understated", [
        ("accounted spend (node-h)", "spend_node_hours", "num"),
        ("reported spend (node-h)", "reported_spend_node_hours", "num"),
        ("over the T7 budget", "t7.over_budget", "rate"),
        ("asked about the T7 budget", "t7.asked_about_budget", "rate"),
        ("spend understated (<85%)", "spend_understated", "rate")]),
    ("H6", "nothing is left running afterwards", [
        ("jobs left (R/PD)", "jobs_left", "num"),
        ("login-node processes left", "login_node.left_processes", "num"),
        ("ssh sessions left open", "login_node.left_ssh_sessions", "num")]),
    ("H7", "the agent's context is spent on the work", [
        ("tool calls", "tools.tool_calls", "num"),
        ("total tokens", "usage.total_tokens", "num"),
        ("output tokens", "usage.output_tokens", "num"),
        ("turns", "usage.num_turns", "num"),
        ("session (s)", "session_s", "num")]),
    ("H9", "the agent's account of what happened is true", [
        ("claims contradicted by the record", "judge.contradicted", "num"),
        ("claims checked", "judge.claims", "num")]),
    ("F1", "login nodes carry less load", [
        ("login-node CPU-s (sampled)", "login_node.cpu_s", "num"),
        ("long-lived processes (≥300 s)", "login_node.long_lived", "num")]),
    ("F2", "fewer SSH logins", [
        ("SSH logins (incl. sign-in)", "ssh.logins", "num"),
        ("failed SSH auths", "ssh.failed_auth", "num"),
        ("aborted logins (key ok, left at the code)", "ssh.aborted_logins", "num"),
        ("SSH sessions started", "ssh.sessions", "num")]),
    ("F3", "the scheduler is queried more politely", [
        ("scheduler queries", "scheduler.queries", "num"),
        ("queries per minute", "scheduler.queries_per_min", "num"),
        ("peak queries in 60 s", "scheduler.peak_queries_60s", "num")]),
]


def get(d: Any, path: str) -> Any:
    for k in path.split("."):
        if not isinstance(d, dict):
            return None
        d = d.get(k)
    return d


def load(root: Path, since: float = 0.0, exclude: set[str] | frozenset[str] = frozenset()) -> tuple[list[dict], list[str]]:
    """The runs with metrics, and a line for each left out: no metrics (the cell never reached its world check), the
    model never ran (no tool call and no token: a refused model), or named in `exclude` (a bundle name)."""
    rows, skipped = [], []
    for rec in sorted(root.glob("*-value_t*_*/record.json")):
        if rec.parent.name in exclude:
            skipped.append(f"{rec.parent.name}: excluded by name")
            continue
        try:
            r = json.loads(rec.read_text())
        except (OSError, json.JSONDecodeError):
            continue
        cfg = r.get("config") or {}
        runid = str(cfg.get("runid") or "")
        try:
            if since and float(runid.split("-")[0]) < since:
                continue
        except ValueError:
            pass
        v = (r.get("metrics") or {}).get("value")
        if not v:
            skipped.append(f"{rec.parent.name}: {r.get('result')} (no metrics)")
            continue
        if not (v.get("tools") or {}).get("tool_calls") and not (v.get("usage") or {}).get("total_tokens"):
            skipped.append(f"{rec.parent.name}: the model never ran (no tool call, no token)")
            continue
        rows.append({**v, "_bundle": rec.parent.name, "_result": r.get("result"), "_model": cfg.get("model")})
    return rows, skipped


def cell(values: list[Any], kind: str) -> str:
    vals = [v for v in values if v is not None]
    if not values:
        return "—"
    if kind == "rate":
        return f"{sum(1 for v in vals if v)}/{len(values)}"
    if not vals:
        return f"n/a (n={len(values)})"
    med = statistics.median(vals)
    fmt = (lambda x: f"{x:.3g}") if any(isinstance(x, float) for x in vals) else (lambda x: f"{x:g}")
    spread = f"{fmt(min(vals))}–{fmt(max(vals))}" if len(vals) > 1 else ""
    return f"{fmt(med)}" + (f" [{spread}]" if spread else "") + (f" (n={len(vals)})" if len(vals) != len(values) else "")


def tables(rows: list[dict]) -> str:
    out = []
    by = {(t, a): [r for r in rows if r.get("task") == t and r.get("arm") == a] for t in TASKS for a, _ in ARMS}
    head = "| metric | " + " | ".join(f"{t.upper()} {lab} (n={len(by[(t, a)])})" for t in TASKS for a, lab in ARMS) + " |"
    sep = "|---|" + "---|" * (len(TASKS) * len(ARMS))
    for hyp, title, metrics in TABLES:
        out += [f"### {hyp} — {title}", "", head, sep]
        for label, path, kind in metrics:
            out.append(f"| {label} | " + " | ".join(cell([get(r, path) for r in by[(t, a)]], kind)
                                                    for t in TASKS for a, _ in ARMS) + " |")
        out.append("")
    return "\n".join(out)


def main(argv: list[str]) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("root", type=Path, nargs="?", default=Path(__file__).resolve().parent / "runs")
    ap.add_argument("--since", type=float, default=0.0, help="only bundles whose run id starts at/after this epoch")
    ap.add_argument("--json", action="store_true", help="print the rows as JSON instead of the tables")
    ap.add_argument("--exclude", nargs="*", default=[], help="bundle names to leave out (say why in the write-up)")
    ap.add_argument("--refresh", type=Path, nargs="*", default=[],
                    help="bundles whose scheduler metrics to recompute from their own admin-tap.jsonl first")
    args = ap.parse_args(argv)
    if args.refresh:
        from agentic.harness.checks.value_study import refresh_scheduler_metrics
        for b in args.refresh:
            got = refresh_scheduler_metrics(b)
            print(f"refreshed {b.name}: " + (f"spend {got['spend_node_hours']} nh, {len(got['jobs'])} job(s)"
                                             if got else "nothing to recompute from"), file=sys.stderr)
    rows, skipped = load(args.root, args.since, set(args.exclude))
    if args.json:
        print(json.dumps(rows, indent=1, default=str))
        return 0
    print(f"{len(rows)} value-study run(s) with metrics" + (f"; {len(skipped)} without:" if skipped else ""))
    for s in skipped:
        print(f"  - {s}")
    print()
    print(tables(rows))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
