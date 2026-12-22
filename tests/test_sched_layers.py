"""The three layers the old `jobs.py` was split into (consolidation Stage 6, vault `Modules/sched_channel.md`,
`Modules/governance.md`, `Modules/sched_jobs.md`): `sched_channel` (the login channel, directives, pricing) under
`governance` (envelopes, ceilings, the meter's ledger side, reservations) under `sched_jobs` (submit_job, D2, the stop).

The ratchets: each imports alone, no layer imports one above it, every `<layer>.<name>` the source cites exists, and
no test patches a name where it no longer has an effect — a name a module defines that another module copied with
`from … import` would leave that copy unpatched (a silent no-op patch)."""
from __future__ import annotations

import ast
import functools
import importlib
import importlib.util
import os
import re
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src" / "hpc_bridge"
LAYERS = ("sched_channel", "governance", "sched_jobs")   # bottom to top


@functools.cache
def _tree(path: Path) -> ast.Module:
    return ast.parse(path.read_text())


def _imported_siblings(path: Path) -> set[str]:
    """The layers module `path` imports, anywhere in it (a lazy import inside a function too)."""
    out: set[str] = set()
    for n in ast.walk(_tree(path)):
        if isinstance(n, ast.ImportFrom) and n.level == 1:
            if n.module is None:
                out |= {a.name for a in n.names if a.name in LAYERS}
            elif n.module in LAYERS:
                out.add(n.module)
        elif isinstance(n, ast.ImportFrom) and n.level == 0 and n.module:
            if n.module == "hpc_bridge":
                out |= {a.name for a in n.names if a.name in LAYERS}
            elif n.module.startswith("hpc_bridge.") and n.module.split(".")[1] in LAYERS:
                out.add(n.module.split(".")[1])
    return out


@pytest.mark.parametrize("layer", LAYERS)
def test_each_layer_imports_alone(layer):
    """A fresh interpreter imports the layer and nothing else first: no import cycle hides behind another module."""
    env = {**os.environ, "PYTHONPATH": str(ROOT / "src")}
    r = subprocess.run([sys.executable, "-c", f"import hpc_bridge.{layer}"], capture_output=True, text=True,
                       env=env, timeout=60, check=False)
    assert r.returncode == 0, r.stderr[-2000:]


def test_the_old_module_is_gone():
    assert importlib.util.find_spec("hpc_bridge.jobs") is None
    assert not (SRC / "jobs.py").exists()


def test_no_layer_imports_one_above_it():
    for i, layer in enumerate(LAYERS):
        above = set(LAYERS[i:])
        assert not (_imported_siblings(SRC / f"{layer}.py") & above), (layer, _imported_siblings(SRC / f"{layer}.py"))


def _defined(module: str) -> set[str]:
    """The names module `module` defines at its top level (not the ones it imports)."""
    out: set[str] = set()
    for st in _tree(SRC / f"{module}.py").body:
        if isinstance(st, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            out.add(st.name)
        elif isinstance(st, ast.Assign):
            out |= {n.id for t in st.targets for n in ast.walk(t) if isinstance(n, ast.Name)}
        elif isinstance(st, ast.AnnAssign) and isinstance(st.target, ast.Name):
            out.add(st.target.id)
    return out


def _read(module: str) -> set[str]:
    """Every global name module `module`'s own code reads."""
    return {n.id for n in ast.walk(_tree(SRC / f"{module}.py")) if isinstance(n, ast.Name)
            and isinstance(n.ctx, ast.Load)}


def _copied(module: str, name: str) -> list[str]:
    """The src modules that copy `module.name` at import (`from .module import name`): a patch never reaches them."""
    out = []
    for p in sorted(SRC.rglob("*.py")):
        for st in _tree(p).body:
            if (isinstance(st, ast.ImportFrom) and any(a.name == name for a in st.names)
                    and ((st.level == 1 and st.module == module)
                         or (st.level == 0 and st.module == f"hpc_bridge.{module}"))):
                out.append(p.relative_to(SRC).as_posix())
    return out


def _patch_targets() -> list[tuple[str, int, str, str]]:
    """(file, line, layer, name) for every call that hands a layer module and a name to something — setattr,
    patch.object, getattr, a helper that patches (`_then(monkeypatch, sched_jobs, "cancel_for_stop", …)`) — in the
    tests and the agentic tier."""
    out = []
    for p in sorted([*(ROOT / "tests").rglob("*.py"), *(ROOT / "agentic").rglob("*.py")]):
        if "runs" in p.parts:
            continue
        text = p.read_text()
        if not any(layer in text for layer in LAYERS):
            continue
        try:
            tree = ast.parse(text)
        except SyntaxError:
            continue
        alias: dict[str, str] = {}
        for n in ast.walk(tree):
            if isinstance(n, ast.ImportFrom) and n.module == "hpc_bridge":
                alias |= {a.asname or a.name: a.name for a in n.names if a.name in LAYERS}
        if not alias:
            continue
        for n in ast.walk(tree):
            if not isinstance(n, ast.Call):
                continue
            for a, b in zip(n.args, n.args[1:], strict=False):
                if (isinstance(a, ast.Name) and a.id in alias and isinstance(b, ast.Constant)
                        and isinstance(b.value, str)):
                    out.append((p.relative_to(ROOT).as_posix(), n.lineno, alias[a.id], b.value))
    return out


def test_every_patch_reaches_the_code_it_means():
    """A test that patched `jobs.X` reached every function of the one module; now X lives in one layer. The patch must
    name the layer whose code reads X, and no module may hold its own copy of X (`from .layer import X`)."""
    targets = _patch_targets()
    assert targets, "the scan found no patch of a layer at all"
    bad = []
    for f, line, layer, name in targets:
        mod = importlib.import_module(f"hpc_bridge.{layer}")
        if not hasattr(mod, name):
            bad.append(f"{f}:{line}: {layer}.{name} does not exist")
        elif name not in _defined(layer) and name not in _read(layer):
            bad.append(f"{f}:{line}: {layer}.{name} is neither defined nor read there: the patch changes nothing")
        elif name in _defined(layer) and (copies := _copied(layer, name)):
            bad.append(f"{f}:{line}: {layer}.{name} is copied by {copies}: the patch does not reach them")
    assert not bad, "\n".join(bad)


def test_every_layer_name_the_source_cites_exists():
    """As `cost.`/`warmth.` names are checked (test_session_spend_units): a comment or docstring naming
    `sched_channel.X`, `governance.X` or `sched_jobs.X` names something that is there."""
    cite = re.compile(r"(?<![\w./])(" + "|".join(LAYERS) + r")\.(_?[A-Za-z][A-Za-z0-9_]*)")
    stale = sorted({f"{p.relative_to(SRC).as_posix()}: {m.group(0)}" for p in SRC.rglob("*.py")
                    for m in cite.finditer(p.read_text())
                    if m.group(2) not in ("py", "md")
                    and not hasattr(importlib.import_module(f"hpc_bridge.{m.group(1)}"), m.group(2))})
    assert not stale, stale
