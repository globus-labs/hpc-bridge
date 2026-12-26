"""`agentic/` is a package: what is in it is imported by its full name, from the checkout's root. A test that puts one of
its folders on `sys.path` instead makes a second copy of a module under a short name, and a patch then lands on the wrong
one."""
from __future__ import annotations

import ast
import contextlib
import os
import re
import shutil
import subprocess
from collections.abc import Iterator
from pathlib import Path
from typing import Any, NoReturn

import pytest

from agentic.tests._support import AGENTIC, REPO

_NOT_OURS = {"runs", ".prev-release", "__pycache__"}   # stored runs, exported older releases


def _is_sys_path(node: ast.AST) -> bool:
    if isinstance(node, ast.Subscript):   # sys.path[:0] = [...]
        node = node.value
    return isinstance(node, ast.Attribute) and node.attr == "path" and isinstance(node.value, ast.Name) and node.value.id == "sys"


def _added(tree: ast.AST) -> Iterator[ast.expr]:
    """What each statement that changes `sys.path` puts on it."""
    for n in ast.walk(tree):
        if isinstance(n, ast.Call) and isinstance(n.func, ast.Attribute):
            if n.func.attr in ("insert", "append", "extend") and _is_sys_path(n.func.value) and n.args:
                yield n.args[-1]
            elif n.func.attr in ("syspath_prepend", "addsitedir") and n.args:
                yield n.args[0]
        elif (isinstance(n, ast.Assign) and any(map(_is_sys_path, n.targets))) or (isinstance(n, ast.AugAssign) and _is_sys_path(n.target)):
            yield n.value


def _value(node: ast.expr, known: dict[str, Any]) -> Any:
    """What a path expression comes to: strings, `Path` and `os.path` sums, `__file__` and the file's own constants. It reads
    the source and runs none of it. Anything else is an _Unknown."""
    def of(n: ast.expr) -> Any:
        return _value(n, known)

    match node:
        case ast.Constant(value=str() | int() as value):
            return value
        case ast.Name(id=name) if name in known:
            return known[name]
        case ast.List(elts=parts) | ast.Tuple(elts=parts):
            return [of(p) for p in parts]
        case ast.JoinedStr(values=parts):
            return "".join(str(of(p.value if isinstance(p, ast.FormattedValue) else p)) for p in parts)
        case ast.BinOp(left=left, op=ast.Div(), right=right) if isinstance(folder := of(left), Path):
            return folder / str(of(right))
        case ast.BinOp(left=left, op=ast.Add(), right=right) if type(one := of(left)) is type(two := of(right)):
            return one + two if isinstance(one, str | list) else _unknown(node)
        case ast.Attribute(value=of_what, attr="parent" | "parents" as attr) if isinstance(file := of(of_what), Path):
            return getattr(file, attr)
        case ast.Subscript(value=of_what, slice=index) if isinstance(at := of(index), int):
            try:
                return of(of_what)[at]
            except (IndexError, TypeError):
                return _unknown(node)
        case ast.Call(func=ast.Name(id="Path" | "str" as kind), args=args, keywords=[]) if args:
            return Path(*map(str, map(of, args))) if kind == "Path" else str(of(args[0]))
        case ast.Call(func=ast.Attribute(value=of_what, attr="resolve" | "absolute"), args=[]) if isinstance(file := of(of_what), Path):
            return file
        case ast.Call(func=ast.Attribute(value=ast.Attribute(value=ast.Name(id="os"), attr="path"), attr=name), args=args) if name in _OS_PATH:
            return _OS_PATH[name](*map(str, map(of, args)))
    return _unknown(node)


_OS_PATH = {"join": os.path.join, "dirname": os.path.dirname, "abspath": os.path.normpath, "realpath": os.path.normpath,
            "normpath": os.path.normpath}


class _Unknown(Exception):
    """Only the running code knows it."""


def _unknown(node: ast.expr) -> NoReturn:
    raise _Unknown(ast.unparse(node))


def _folders(expr: ast.expr, tree: ast.AST, file: Path) -> list[str]:
    """The folders `expr` names, worked out with the file's own constants (REPO, HERE, ...); its source text when they
    cannot be (it comes from an argument, say)."""
    known: dict[str, Any] = {"__file__": str(file)}
    consts = [(t.id, n.value) for n in ast.walk(tree) if isinstance(n, ast.Assign) for t in n.targets if isinstance(t, ast.Name)]
    for _ in range(2):   # a constant made of another
        for name, value in consts:
            with contextlib.suppress(_Unknown):
                known[name] = _value(value, known)
    try:
        got = _value(expr, known)
    except _Unknown:
        return [ast.unparse(expr)]
    return [str(g) for g in (got if isinstance(got, list) else [got])]


def _into_agentic(source: str, file: Path) -> list[str]:
    tree = ast.parse(source)
    out = []
    for expr in _added(tree):
        for folder in _folders(expr, tree, file):
            inside = Path(os.path.normpath(folder)).is_relative_to(AGENTIC) if os.path.isabs(folder) else re.search(r"agentic|harness|scenarios", folder)
            if inside:
                out.append(f"{file.relative_to(REPO)}:{expr.lineno}: {folder}")
    return out


def test_no_file_puts_a_folder_of_agentic_on_the_import_path():
    files = [p for top in ("tests", "agentic", "live", "scripts") for p in sorted((REPO / top).rglob("*.py"))
             if not _NOT_OURS & set(p.relative_to(REPO).parts)]
    assert len(files) > 400
    found = [line for p in files for line in _into_agentic(p.read_text(), p)]
    assert not found, "import it as `agentic.…` instead:\n" + "\n".join(found)


@pytest.mark.parametrize(("where", "source"), [
    ("agentic/tests/test_x.py", "HERE = Path(__file__).resolve().parent\nsys.path.insert(0, str(HERE))"),
    ("agentic/tests/test_x.py", 'def t(monkeypatch):\n    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1] / "scenarios"))'),
    ("tests/test_x.py", 'sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "agentic" / "harness"))'),
    ("tests/test_x.py", 'def t():\n    root = REPO / "agentic"\n    sys.path[:0] = [str(root / "harness"), str(root / "scenarios")]'),
    ("tests/test_x.py", 'sys.path += [f"{tmp}/agentic"]'),
    ("tests/test_x.py", 'sys.path.append(os.path.join(os.path.dirname(__file__), "..", "agentic", "harness"))'),
])
def test_each_way_of_doing_it_is_found(where, source):
    assert _into_agentic(source, REPO / where), source


def test_the_checkout_and_its_src_may_be_put_there():
    source = 'REPO = Path(__file__).resolve().parents[1]\nsys.path.insert(0, str(REPO))\nsys.path.append(str(REPO / "src"))'
    assert _into_agentic(source, REPO / "tests" / "test_x.py") == []


def test_no_test_file_imports_from_another():
    # what several files share is in _support.py: importing a test file runs it under a second name, fixtures and all
    found = [f"{p.name}: {m}" for p in sorted((AGENTIC / "tests").glob("*.py"))
             for m in re.findall(r"^\s*(?:from|import) agentic\.tests\.test_\w+.*$|^\s*from agentic\.tests import test_\w+.*$", p.read_text(), flags=re.M)]
    assert not found, found


def test_a_file_that_is_read_is_never_run(tmp_path):
    ran = tmp_path / "ran"
    source = (f"import os, sys\nfrom pathlib import Path\nX = os.system('touch {ran}')\nY = Path({str(ran)!r}).write_text('x')\n"
              f"Z = open({str(ran)!r}, 'w')\nsys.path.insert(0, X)\nsys.path.append()\nsys.path.append(str(Path({str(ran)!r}).write_text('x')))")
    assert _into_agentic(source, REPO / "tests" / "test_x.py") == []
    assert not ran.exists()


def test_no_test_here_finds_a_real_ssh_or_browser():
    """conftest.py puts one that refuses first on PATH, for the tests and for every program they start."""
    ran = subprocess.run(["ssh", "-G", "login"], capture_output=True, text=True)
    assert ran.returncode == 255 and not ran.stdout and "the harness tests have no real ssh" in ran.stderr
    refusing = os.path.dirname(shutil.which("ssh") or "")
    assert {os.path.dirname(shutil.which(name) or "") for name in ("scp", "sftp", "osascript", "open", "xdg-open")} == {refusing}
