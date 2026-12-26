"""The commands of `python -m agentic` (../__main__.py), and what they share."""
from __future__ import annotations

import os
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
RUNS = REPO / "agentic" / "runs"   # each run's bundle lands here (gitignored)

# In the environment of every child `python -m agentic…`: it runs this checkout's code, whatever folder and shell the
# command came from.
OWN_CODE = {"PYTHONSAFEPATH": "1", "PYTHONPATH": str(REPO)}

ALCF_MODEL = "openai/gpt-oss-120b"   # what a free operator's cell runs when HPCB_ALCF_MODEL names nothing else
GEMINI_MODEL = "agy-default"         # what agy's cells are labelled when HPCB_GEMINI_MODEL is unset: the CLI then picks

# A registry hiccup is the usual build failure (Docker Hub answered 502, 2026-10-23): the waits before each new try.
BUILD_RETRY_WAITS_S = (30, 90)


def say(text: str) -> None:
    """Print one line at once. When nobody reads the output any more (Ctrl-C also ends a `| tee`), the rest goes nowhere:
    a closed pipe must not stop the clean-up."""
    try:
        print(text, flush=True)
    except OSError:
        nowhere = os.open(os.devnull, os.O_WRONLY)
        os.dup2(nowhere, sys.stdout.fileno())
        os.close(nowhere)
