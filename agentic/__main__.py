"""`python -m agentic <command>`: the live-agent regression tier, from the repo root (agentic/README.md)."""
from __future__ import annotations

import sys
from importlib import import_module

COMMANDS = {   # command: its module, whose main(argv) returns the exit code, and what it does
    "run": ("agentic.cli.cell", "one scenario in a fresh jail"),
    "suite": ("agentic.cli.suite", "a matrix of scenarios, models and personas on the pool of test users"),
    "sweep": ("agentic.cli.sweep", "every scenario on every fake-cluster profile"),
    "stress": ("agentic.cli.stress", "the local daemon and its swarms under load and faults: no model, no cluster"),
    "regrade": ("agentic.harness.regrade", "grade stored runs again with today's checks"),
    "view": ("agentic.cli.view", "stored runs and the facilities' state, as one web page"),
}


def main(argv: list[str]) -> int:
    if sys.version_info < (3, 11):  # noqa: UP036 - the one place a too old Python (macOS has 3.9) can be told so
        print(f"agentic needs Python 3.11 or newer; {sys.executable} is {sys.version.split()[0]} (the project's own: `uv sync --extra dev`)",
              file=sys.stderr)
        return 2
    if argv and argv[0] in COMMANDS:
        module, _ = COMMANDS[argv[0]]
        code: int = import_module(module).main(argv[1:])   # only this one: a cell needs nothing of the suite's
        return code
    asked = argv[:1] in (["-h"], ["--help"])
    lines = ["usage: python -m agentic <command> …   (<command> --help says more)", ""]
    lines += [f"  {name:8} {what}" for name, (_, what) in COMMANDS.items()]
    print("\n".join(lines), file=sys.stdout if asked else sys.stderr)
    return 0 if asked else 2


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
