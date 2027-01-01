"""The daemon and its swarms under load, with things going wrong on purpose. No model, no cluster, no network: $0.

    python -m agentic stress                          # 20 workers, about half a minute
    python -m agentic stress --preset paper           # 100 workers, a few minutes
    python -m agentic stress --preset paper --workers 200 --out results/

It starts the real local daemon, one real client (shim) for each agent, and one real `counterpart.py` for each node, all
on this machine and in a directory of their own, and ends them all. agentic/README.md ("The stress run") says what it
does to them, and what is stood in for.

The tables go to the terminal; `--out` also writes them (`stress.md`) and every figure (`stress.json`) to a folder. The
exit code is 0 only if every check held."""
from __future__ import annotations

import argparse
import asyncio
import json
import signal
import sys
from dataclasses import replace
from pathlib import Path
from typing import Any

from agentic.cli import say
from agentic.harness.stress.load import Plan
from agentic.harness.stress.report import markdown, measure

PRESETS = {
    "ci": Plan(workers=20, calls=10, think_s=0.5, victims=1, cycles=3, sweeps=1),
    "paper": Plan(workers=100, calls=20, think_s=2.0, victims=4, cycles=8, sweeps=2)}


def main(argv: list[str]) -> int:
    text = __doc__ or ""
    ap = argparse.ArgumentParser(prog="python -m agentic stress", description=text,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--preset", choices=PRESETS, default="ci")
    ap.add_argument("--workers", type=int, help="how many workers, in place of the preset's (even, 4 or more)")
    ap.add_argument("--seed", type=int, default=1, help="what every agent's choices are drawn from")
    ap.add_argument("--out", type=Path, help="a folder for stress.json and stress.md")
    given = ap.parse_args(argv)
    plan = replace(PRESETS[given.preset], seed=given.seed)
    if given.workers is not None:
        plan = replace(plan, workers=given.workers)
    if plan.workers < 4 or plan.workers % 2:
        ap.error(f"--workers {plan.workers}: an even number, 4 or more (each of the two swarms has half of them)")
    try:
        report = asyncio.run(_until_told(plan))
    except (KeyboardInterrupt, asyncio.CancelledError):
        print("stopped; everything it had started is ended", file=sys.stderr)
        return 1
    tables = markdown(report)
    say(tables)
    if given.out is not None:
        given.out.mkdir(parents=True, exist_ok=True)
        (given.out / "stress.json").write_text(json.dumps(report, indent=1) + "\n")
        (given.out / "stress.md").write_text(tables)
    return 0 if report["passed"] else 1


async def _until_told(plan: Plan) -> dict[str, Any]:
    """The run, which a SIGTERM ends as a Ctrl-C does: its programs first."""
    me = asyncio.current_task()
    assert me is not None
    asyncio.get_running_loop().add_signal_handler(signal.SIGTERM, me.cancel)
    return await measure(plan, lambda text: print(text, file=sys.stderr, flush=True))
