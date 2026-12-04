"""The REPL loop (code review 2026-12, fix PR E: #18, #19, #20, #23, #24; ShellFunction registered once; wrap_future).

Each test is one of the review's hermetic probes (`_live/code-review-2026-12/slice-2.md`, `slice-1.md`, `slice-4.md`,
`slice-5.md`, `slice-6.md`), made a test:
- #20 (slice 6 C4): four of pool.py's diagnostics printed to stdout, which is the MCP JSON-RPC stream; the pass failure
  repeats every few seconds while Compute is unreachable.
"""
from __future__ import annotations

import asyncio
from pathlib import Path

from hpc_bridge import pool
from tests.fake_sched import FakeSched
from tests.test_batch_phase2a import _app as _batch_app

# ---- #20: nothing the server prints goes to stdout (the MCP protocol stream) -----------------------------------------


async def test_20_a_failed_campaign_pass_is_reported_on_stderr_never_stdout(tmp_path: Path, monkeypatch, capsys):
    app = _batch_app(tmp_path, FakeSched(tmp_path / "sched", user="u"))

    async def unreachable(app, cid):
        raise RuntimeError("service unreachable")

    monkeypatch.setattr(pool, "tick", unreachable)
    await asyncio.wait_for(pool._loop(app, "camp-0123456789ab"), 10)   # one failed pass; the campaign is not recorded
    out, err = capsys.readouterr()
    assert out == "", out
    assert "campaign camp-0123456789ab pass failed (RuntimeError: service unreachable)" in err, err


def test_20_every_print_in_the_server_names_its_stream():
    """The other three (a chunk not sent, a REST pull, no client) and any later one: a `print` in a module the server
    runs says `file=`. The two command-line tools print their answer to stdout on purpose."""
    import ast

    import hpc_bridge

    src = Path(hpc_bridge.__file__).parent
    clis = {src / "confirm.py", src / "catalog" / "health.py"}
    bare = [f"{p.relative_to(src)}:{n.lineno}" for p in sorted(src.rglob("*.py")) if p not in clis
            for n in ast.walk(ast.parse(p.read_text())) if isinstance(n, ast.Call)
            and getattr(n.func, "id", None) == "print" and not any(k.arg == "file" for k in n.keywords)]
    assert bare == [], bare
