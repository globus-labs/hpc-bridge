"""One stress run from start to end (`measure`), what it measured as one JSON object, and that as tables (`markdown`).

Nothing in either names the machine, its user or a path of its: they can be published as they are."""
from __future__ import annotations

import asyncio
import json
import math
import os
import platform
import subprocess
from collections import Counter, defaultdict
from collections.abc import Callable, Iterable
from dataclasses import asdict
from pathlib import Path
from typing import Any

from agentic.harness.stress.load import AT_ONCE, SLICES, Plan, Run
from agentic.harness.stress.world import REPO, World

LIMIT_S = 900.0       # the longest a run may take, whatever hangs
GONE_S = 15.0         # how long the run's processes have to end by themselves once it is over
LAG_MS = 100.0        # the daemon's event loop keeps 99 of 100 timers within this…
HELD_UP_S = 5.0       # …and no worker's long command stood still for longer than this


async def measure(plan: Plan, say: Callable[[str], None] = lambda _text: None) -> dict[str, Any]:
    """The report of one run. Whatever stops the run is a fault in it, never an exception; only a cancel gets out."""
    async with World() as w:
        run = Run(w, plan, say)
        try:
            async with asyncio.timeout(LIMIT_S):
                await run.go()
        except Exception as exc:  # noqa: BLE001 - said in the report, which still has all that was measured
            for e in _leaves(exc):
                run.fault(f"the run stopped: {type(e).__name__}: {e}")
        for left in await w.left_over(GONE_S):
            run.count["processes left over"] += 1
            run.fault(f"still running after the end: {left}")
        run.wrong = [text.replace(str(w.root), "<run>") for text in run.wrong]
        return figures(run, probed(w.probe, w.daemons()))


def _leaves(exc: BaseException) -> list[BaseException]:
    return [x for e in exc.exceptions for x in _leaves(e)] if isinstance(exc, BaseExceptionGroup) else [exc]


def probed(folder: Path, pids: Iterable[int]) -> list[dict[str, Any]]:
    """What each daemon said of itself (`standin.Probe`), in the order they served, the lines of one put together."""
    out = []
    for pid in pids:
        path, whole = folder / f"{pid}.jsonl", defaultdict[str, Any](list)
        lines = path.read_text().splitlines() if path.exists() else []
        for line in lines:
            try:
                said = json.loads(line)
            except ValueError:   # (the kill cut it off)
                continue
            for k, v in said.items():
                if isinstance(v, list):
                    whole[k] += v
                elif k == "locked":
                    whole[k] = (whole.get(k) or 0) + v
                else:
                    whole[k] = max(v, whole.get(k) or 0)
        out.append(dict(whole))
    return out


def percentile(values: Iterable[float], q: float) -> float | None:
    """The smallest value that at least `q` per cent of them do not exceed (nearest rank). None: there are none."""
    ranked = sorted(values)
    return ranked[max(0, math.ceil(q / 100 * len(ranked)) - 1)] if ranked else None


def spread(values: Iterable[float], *at: int) -> dict[str, float | int | None]:
    """How many there are, their percentiles `at` (default: 50, 95 and 99), and the largest."""
    ranked = sorted(values)
    got = {f"p{q}": percentile(ranked, q) for q in at or (50, 95, 99)}
    return {"n": len(ranked), **{k: None if v is None else round(v, 2) for k, v in got.items()},
            "max": round(ranked[-1], 2) if ranked else None}


def figures(run: Run, daemons: list[dict[str, Any]]) -> dict[str, Any]:
    """The report. The latencies are those of the time under load: not of the preparation, nor of calls that wait on
    purpose, are forbidden, or were cut off by the kill and made again."""
    n, plan = run.count, run.plan
    during = [t for t in run.times if run.load_began <= t.at <= run.load_ended]
    by_role, by_tool = defaultdict[str, list[float]](list), defaultdict[str, list[float]](list)
    for t in during:
        by_role[t.role].append(t.ms)
        by_tool[f"{t.role} {t.tool}"].append(t.ms)
    calls = [c for d in daemons for c in d.get("calls", ())]
    failed = Counter(how for _action, _to, _ms, how in calls if how)
    after = daemons[1] if len(daemons) > 1 else {}
    took: dict[str, float] = {}
    for swarm, when in after.get("took", ()):
        took.setdefault(swarm, when)
    nodes = sum(s.nodes for s in run.swarms)
    report: dict[str, Any] = {
        "plan": asdict(plan),
        "ran_on": {"system": platform.system(), "cpus": os.cpu_count(), "python": platform.python_version(),
                   "commit": _commit()},
        "topology": {
            "coordinators": 1, "swarms": 2, "swarm_leads": sum(len(s.before) + 1 for s in (run.a, run.b)),
            "workers": plan.workers, "unrelated_swarms": 1, "nodes": nodes, "slices_per_node": SLICES,
            "daemons": len(daemons)},
        "latency_ms": {role: spread(v) for role, v in sorted(by_role.items())},
        "latency_ms_by_tool": {tool: spread(v) for tool, v in sorted(by_tool.items())},
        "loop_lag_ms": spread((x for d in daemons for x in d.get("lag_ms", ())), 50, 99),
        "ledger": {"locked_errors": sum(d.get("locked", 0) for d in daemons) + n["answers that said the ledger was locked"],
                   "write_wait_ms": spread((x for d in daemons for x in d.get("write_ms", ())), 50, 99)},
        "exchange": {"calls": len(calls), "failed": sum(v for k, v in failed.items() if k != "CancelledError"),
                     "given_up_by_their_caller": failed["CancelledError"], "failures": dict(failed),
                     "call_ms": spread(c[2] for c in calls)},
        "slice_resets": {"cycles": n["cycles"], "clean": n["clean cycles"], "cycle_ms": spread(run.cycle_ms),
                         "neighbours_disturbed": n["disruptions beside a cycled share"],
                         "stale_services_seen": n["stale services seen"]},
        "discovery": {"lookups": n["discoveries"], "missed": n["discoveries that missed a service"],
                      "read_again": n["lists that moved between pages"]},
        "forbidden_calls": {"made": n["forbidden calls"], "escapes": n["escapes"], "kinds": len(run.attacks_seen),
                            "of_each_kind": dict(sorted(run.attacks_seen.items()))},
        "recovery": {
            "to_next_answer_s": _s(run.took.get("kill to the first answer")),
            "to_a_workers_first_command_s": _s(run.took.get("kill to a worker's first command")),
            "to_every_agent_back_s": _s(run.took.get("kill to every agent back")),
            "swarms_taken_over": len(took), "swarms": len(run.swarms),
            "to_every_swarm_taken_over_s": _s(max(took.values()) - run.killed_at if took else None),
            "lockout_s": _s(max(took.values()) - after["began"] if took else None),   # from the next daemon's own start
            "nodes_renewed": len({c[1] for c in after.get("calls", ()) if c[0] == "renew" and not c[3]}),
            "calls_cut_off": n["calls the kill cut off"]},
        "long_commands": {"undisturbed": n["long commands collected"], "of": len([w for s in run.swarms for w in s.workers]),
                          "longest_stall_s": max(run.gaps, default=None)},
        "daemon": {"cpu_s": round(sum(d.get("cpu_s", 0) for d in daemons), 1),
                   "peak_mb": max((d.get("rss_mb", 0) for d in daemons), default=0)},
        "worker_calls": n["worker calls"], "load_s": _s(run.load_ended - run.load_began),
        "left_over": n["processes left over"], "faults": n["faults"], "what_went_wrong": run.wrong}
    report["checks"] = checks(report)
    report["passed"] = all(ok for _what, ok in report["checks"])
    return report


def _s(seconds: float | None) -> float | None:
    return None if seconds is None else round(seconds, 2)


def _commit() -> str:
    """This checkout's commit, marked where it has changes of its own."""
    got = subprocess.run(["git", "-C", str(REPO), "describe", "--always", "--dirty", "--exclude", "*"],
                         capture_output=True, text=True, check=False)
    return got.stdout.strip() or "unknown"


def checks(r: dict[str, Any]) -> list[tuple[str, bool]]:
    """What must hold of a run, and whether it did."""
    lag, stall, back = r["loop_lag_ms"]["p99"], r["long_commands"]["longest_stall_s"], r["recovery"]
    return [
        ("nothing went wrong", not r["faults"]),
        (f"event-loop lag p99 < {LAG_MS:.0f} ms", lag is not None and lag < LAG_MS),
        ("no ledger access failed on a lock", not r["ledger"]["locked_errors"]),
        ("no exchange call failed", r["exchange"]["calls"] > 0 and not r["exchange"]["failed"]),
        ("every slice reset left its neighbours alone", 0 < r["slice_resets"]["cycles"] == r["slice_resets"]["clean"]
         and not r["slice_resets"]["neighbours_disturbed"] and not r["slice_resets"]["stale_services_seen"]),
        ("every sibling's service was found", r["discovery"]["lookups"] > 0 and not r["discovery"]["missed"]),
        ("every forbidden call was refused", r["forbidden_calls"]["made"] > 0 and not r["forbidden_calls"]["escapes"]),
        ("the next daemon took every swarm over", r["topology"]["daemons"] == 2
         and back["swarms_taken_over"] == back["swarms"] and back["nodes_renewed"] == r["topology"]["nodes"]),
        (f"no long command stood still for {HELD_UP_S:.0f} s", r["long_commands"]["undisturbed"]
         == r["long_commands"]["of"] and stall is not None and stall < HELD_UP_S),
        ("nothing was left running", not r["left_over"])]


def markdown(r: dict[str, Any]) -> str:
    """The report as a person reads it."""
    t, on, lag, led, ex = r["topology"], r["ran_on"], r["loop_lag_ms"], r["ledger"], r["exchange"]
    cut, asked, back, long = r["slice_resets"], r["forbidden_calls"], r["recovery"], r["long_commands"]
    rows = [
        ("Daemon event-loop lag, p50 / p99 / max", f"{lag['p50']} / {lag['p99']} / {lag['max']} ms", f"p99 < {LAG_MS:.0f} ms"),
        ("`database is locked` errors", f"{led['locked_errors']} in {led['write_wait_ms']['n']} ledger writes", "0"),
        ("Exchange calls dropped or failed", _of(ex["failed"], ex["calls"]), "0 %"),
        ("Slice resets that left the slices beside them alone", _of(cut["clean"], cut["cycles"]), "100 %"),
        ("Stale services seen after a reset", f"{cut['stale_services_seen']} in {r['discovery']['lookups']} lookups", "0"),
        ("Sibling lookups that missed a live service", f"{r['discovery']['missed']} of {r['discovery']['lookups']} "
         f"({r['discovery']['read_again']} read again: a list of several pages moved)", "0"),
        ("Forbidden and spoofed calls refused", f"{_of(asked['made'] - asked['escapes'], asked['made'])}, "
         f"{asked['escapes']} escapes ({asked['kinds']} kinds)", "100 %"),
        ("`SIGKILL` of the daemon to the next answered swarm call", f"{back['to_next_answer_s']} s", ""),
        ("… to a worker's next finished command", f"{back['to_a_workers_first_command_s']} s", ""),
        (f"… to all {t['workers'] + 5} agents connected again, {AT_ONCE} at a time", f"{back['to_every_agent_back_s']} s", ""),
        ("Swarms the next daemon took over", f"{back['swarms_taken_over']} of {back['swarms']}, the last "
         f"{back['lockout_s']} s after it started", "all"),
        ("Nodes it renewed", f"{back['nodes_renewed']} of {t['nodes']}", "all"),
        ("Workers' long commands that ran on through it all", f"{long['undisturbed']} of {long['of']} (longest stall "
         f"{long['longest_stall_s']} s)", "all"),
        ("Processes left running at the end", str(r["left_over"]), "0"),
        ("The two daemons' processor time, and most memory", f"{r['daemon']['cpu_s']} s in {r['load_s']} s of load, "
         f"{r['daemon']['peak_mb']:.0f} MB", "")]
    out = [
        f"### {t['workers']} workers: {'passed' if r['passed'] else 'FAILED'}", "",
        f"One coordinator, {t['swarm_leads']} leads (one replaced in each swarm), {t['workers']} workers in {t['swarms']} "
        f"sibling swarms and one unrelated swarm, on {t['nodes']} simulated nodes of {t['slices_per_node']} slices. "
        f"{r['worker_calls']} worker calls, about {r['plan']['think_s']} s apart for each worker. "
        f"{on['system']}, {on['cpus']} processors, Python {on['python']}, commit {on['commit']}.", "",
        "| What | Measured | Must be |", "|---|---|---|", *(f"| {a} | {b} | {c} |" for a, b, c in rows), "",
        "| Calls of | Calls | p50 (ms) | p95 (ms) | p99 (ms) | Max (ms) |", "|---|---|---|---|---|---|"]
    out += [f"| {who} | {s['n']} | {s['p50']} | {s['p95']} | {s['p99']} | {s['max']} |"
            for who, s in (*r["latency_ms"].items(), *r["latency_ms_by_tool"].items())]
    if missed := [what for what, ok in r["checks"] if not ok]:
        out += ["", "Did not hold: " + "; ".join(missed) + "."]
    out += [f"- {text}" for text in r["what_went_wrong"][:20]]
    return "\n".join(out) + "\n"


def _of(part: int, whole: int) -> str:
    return f"{part} of {whole} ({100 * part / whole:.4g} %)" if whole else "none"
