# CLAUDE.md — hpc-bridge

hpc-bridge is a Claude Code plugin / FastMCP server that makes an HPC batch machine feel like a REPL: it stands up (or reuses) a Globus Compute endpoint on a login node — over SSH once, or via a facility multi-user endpoint with **zero SSH** — then dispatches shell work to a warm compute block over AMQP.

## Start here (building context)

- **Design / how it works:** read the vault — start at **`docs/hpc-bridge-vault/Home.md`** (the maintainer's map; it has its own reading order). Plain markdown; `[[X]]` means the file `X.md` in the vault. `Happy path.md` is the fastest end-to-end overview; `Modules/<name>.md` documents each `src/hpc_bridge/` module.
- **Current state / how to run / what's next:** **`HANDOFF.md`** at the repo root (live snapshot, gotchas, follow-ups).

The vault holds the *why*; `HANDOFF.md` holds the *now*. Read both before making non-trivial changes; keep the vault in step when you change how something works.

## Running tests

```bash
uv sync --extra dev                                    # the test tools, pytest-xdist (`-n`) among them
python -m pytest -m "not slow" -q -n auto             # the fast loop: all but the 143 slowest tests (98% of them)
python -m pytest -q -n auto                            # unit tier (hermetic), fast and slow together — the default gate
python -m pytest agentic/harness/test_invariants.py -q # the agentic grading core (also hermetic)
uv run ruff check .                                    # lint — CI-enforced
uv run --with mypy python -m mypy                      # types — CI-enforced; strict on the leaf modules (see pyproject)
```

`-n auto` runs the tests in parallel (pytest-xdist, one worker per core; each worker gets its own state dir). It is opt-in, not in `addopts`: to debug one file, run it serially — `python -m pytest tests/test_x.py` (or `-n 0`) — which is faster for a small file and lets `-s` and `--pdb` work.

`slow` (pyproject's `markers`) marks the 143 test functions (161 items) that run real bash, subprocesses or multi-second waits — 3 s or more each in a full `-n auto` run, and still 1 s or more with 4 workers. `-m "not slow"` leaves them out while you iterate (about 200 s against 263 s for the whole tier on an 18-core Mac); `-m slow` runs only them. The full run (no `-m`) is still the gate before a commit, and CI runs both halves. A new test that takes seconds gets `@pytest.mark.slow`; CI's fast-loop step prints its slowest tests (`--durations`) to catch one that was missed. A test of a bound the product waits out (15 s, 30 s) shortens the bound for the test — `monkeypatch.setattr` on the module constant the code reads at run time — rather than waiting it out in real time.

`agentic/` is a **separate live-agent regression tier**: it drives a headless agent against the real globus1 cluster in a container and **costs money** (bills the Claude subscription). It is NOT part of `pytest -q`. Do not launch a live agentic run unprompted — see `agentic/README.md`.

## Conventions

- End commit messages with: `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`
- End PR bodies with: `🤖 Generated with [Claude Code](https://claude.com/claude-code)`
- Work on a branch and open a PR (squash-merged into `main`); don't commit to `main` directly.
- `agentic/.env` and `.claude/settings.local.json` are gitignored — never commit secrets.
- `HPC_BRIDGE_SEARCH_INDEX` (the runtime catalog) lives in `.claude/settings.local.json`, so it's set for the MCP server but **not in your shell** — pass it literally when running catalog tooling.
