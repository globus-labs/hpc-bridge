"""The server without its transport (consolidation Stage 7; vault `Modules/core.md`): the modules under `server.py` that
hold what a tool call does, and `Core`, which runs them with no MCP server at all.

The ratchets here: none of those modules imports `mcp`, no layer imports one above it, and no test patches a name where
the patch no longer reaches the code that reads it."""
from __future__ import annotations

import ast
import os
import re
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src" / "hpc_bridge"
LAYERS = ("calls", "bring_up", "commands", "stopping", "core")   # bottom to top; server.py is above them all


def _tree(name: str) -> ast.Module:
    return ast.parse((SRC / f"{name}.py").read_text())


def _imports(name: str) -> set[str]:
    """Every module `name` imports anywhere in it, a lazy import too: a sibling by its bare name."""
    out: set[str] = set()
    for n in ast.walk(_tree(name)):
        if isinstance(n, ast.Import):
            out |= {a.name for a in n.names}
        elif isinstance(n, ast.ImportFrom):
            out |= {a.name for a in n.names} if n.module is None else {n.module}
    return out


@pytest.mark.parametrize("name", LAYERS)
def test_the_tool_code_never_imports_mcp(name):
    assert not {m for m in _imports(name) if m == "mcp" or m.startswith("mcp.")}, name


@pytest.mark.parametrize("name", LAYERS)
def test_each_tool_module_imports_alone_and_loads_no_mcp(name):
    """A fresh interpreter: no import cycle hides behind another module, and nothing underneath loads the MCP SDK."""
    code = f"import sys, hpc_bridge.{name}; print([m for m in sys.modules if m.split('.')[0] in ('mcp', 'fastmcp')])"
    r = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, timeout=60, check=False,
                       env={**os.environ, "PYTHONPATH": str(ROOT / "src")})
    assert r.returncode == 0 and r.stdout.strip() == "[]", (r.stdout, r.stderr[-2000:])


def test_no_tool_module_imports_one_above_it():
    for i, name in enumerate(LAYERS):
        above = {*LAYERS[i + 1:], "server"}
        assert not _imports(name) & above, (name, _imports(name) & above)


def _names(name: str) -> tuple[set[str], set[str]]:
    """(the names module `name` defines at its top level, every global name its own code reads)."""
    tree = _tree(name)
    defined: set[str] = set()
    for st in tree.body:
        if isinstance(st, ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef):
            defined.add(st.name)
        elif isinstance(st, ast.Assign | ast.AnnAssign):
            targets = st.targets if isinstance(st, ast.Assign) else [st.target]
            defined |= {n.id for t in targets for n in ast.walk(t) if isinstance(n, ast.Name)}
    return defined, {n.id for n in ast.walk(tree) if isinstance(n, ast.Name) and isinstance(n.ctx, ast.Load)}


def test_no_patch_is_lost_on_a_name_server_only_re_exports():
    """`server` re-exports the tool code's names for imports. A patch of one there reaches nothing: it goes on the
    module that defines it, by its path (`monkeypatch.setattr("hpc_bridge.commands._run_shell", …)`)."""
    defined, read = _names("server")
    own = {name: _names(name) for name in LAYERS}
    lost = []
    for p in sorted([*(ROOT / "tests").rglob("*.py"), *(ROOT / "agentic").rglob("*.py"), *(ROOT / "live").rglob("*.py")]):
        if "runs" in p.parts:
            continue
        text = p.read_text()
        for m in re.finditer(r'setattr\(\s*(?:server|srv),\s*"(\w+)"', text):
            if m.group(1) not in defined | read:
                lost.append(f"{p.name}: server.{m.group(1)}")
        for m in re.finditer(r'setattr\(\s*"hpc_bridge\.(\w+)\.(\w+)"', text):
            if m.group(1) in own and m.group(2) not in own[m.group(1)][0] | own[m.group(1)][1]:
                lost.append(f"{p.name}: {m.group(1)}.{m.group(2)}")
    assert not lost, lost
