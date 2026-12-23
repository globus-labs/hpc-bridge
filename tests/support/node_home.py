"""The node program's directory in a facility home (`~/.hpc-bridge/counterpart`), as an install finds and leaves it: the
files staged there, a venv per machine architecture. For tests that run the install or a launch for real, in a home of
their own under tmp. Every program written here is a plain file of the test's own, never a link."""
from __future__ import annotations

import os
from pathlib import Path

from hpc_bridge import counterpart, node_install

ARCH = os.uname().machine   # this machine's, as its own `uname -m` says
OTHER = "riscv64"           # an architecture this machine is not

# the first line of every stub `uv`: the install asks a `uv` for its version before it uses it (one that does not run
# on this machine is another architecture's); that question is no call a test counts
UV_VERSION = '[ "$1" = --version ] && { echo "uv 0.0.0 (a stub)"; exit 0; }\n'


def root(home: Path) -> Path:
    return home / node_install.COUNTERPART_DIR


def venv(home: Path, arch: str = ARCH) -> Path:
    """What a launch on a machine of `arch` runs from: that architecture's `venv` link."""
    return root(home) / arch / "venv"


def staged(home: Path, name: str) -> Path:
    """Where the shipped `name` (counterpart.py, constraints.txt) is staged, under the sha256 of this package's file."""
    (full,) = [n for n in node_install.shipped_files() if n.endswith("-" + name)]
    return root(home) / "staged" / full


def at_home(home: Path, fn, *args, **kwargs):
    """`fn` called as a function task runs it on the facility: `~` is `home`."""
    old = os.environ.get("HOME")
    os.environ["HOME"] = str(home)
    try:
        return fn(*args, **kwargs)
    finally:
        if old is None:
            os.environ.pop("HOME", None)
        else:
            os.environ["HOME"] = old


def stage(home: Path) -> None:
    """The upload before an install: this package's files in `home`'s staged/, by the product's own function."""
    at_home(home, counterpart.lay_down, node_install.COUNTERPART_DIR, node_install.shipped_files())


def program(path: Path, text: str) -> Path:
    """An executable of the test's own at `path`, written whole beside it and renamed there: never through a link."""
    path.parent.mkdir(parents=True, exist_ok=True)
    new = path.with_name(path.name + ".new")
    new.write_text(text)
    new.chmod(0o755)
    os.replace(new, path)
    return path


def whole_venv(home: Path, arch: str = ARCH, *, tag: str | None = None, python: str = "#!/bin/sh\nexit 0\n") -> Path:
    """`arch`'s venv as a finished build of this version leaves it: its build directory, the link to it, a stand-in
    python (`python`: what it does) and the marker (`tag`: another build's)."""
    link = venv(home, arch)
    build = link.parent / node_install.venv_dir()
    program(build / "bin" / "python", python)
    (build / ".ready").write_text((node_install.venv_tag() if tag is None else tag) + "\n")
    if not link.is_symlink():
        link.symlink_to(build.name)
    return link


def uname_stub(stubs: Path, machine: str) -> Path:
    """A `uname` on the PATH of a machine of architecture `machine` (`-m`); anything else asked is the real one's."""
    return program(stubs / "uname",
                   f'#!/bin/sh\n[ "$*" = -m ] && {{ echo {machine}; exit 0; }}\nexec /usr/bin/uname "$@"\n')
