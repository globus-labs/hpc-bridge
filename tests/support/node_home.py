"""The node program's directory in a facility home (`~/.hpc-bridge/counterpart`), as an install finds and leaves it: the
files staged there, a Python recorded per machine architecture. For tests that run the install or a launch for real, in a home of
their own under tmp. Every program written here is a plain file of the test's own, never a link.

The Pythons are stand-ins. The machine's own never run the node program in a test: tests/conftest.py names a system
Python that is not there (`node_install.SYSTEM_PYTHONS`), and a test of the system's names its own."""
from __future__ import annotations

import os
from pathlib import Path

from hpc_bridge import counterpart, node_install

ARCH = os.uname().machine   # this machine's, as its own `uname -m` says
OTHER = "riscv64"           # an architecture this machine is not

# the first line of every stub `uv`: the install asks a `uv` for its version before it uses it (one that does not run
# on this machine is another architecture's); that question is no call a test counts
UV_VERSION = '[ "$1" = --version ] && { echo "uv 0.0.0 (a stub)"; exit 0; }\n'

# the first line of every stand-in Python: `node-python` and the install ask it whether it can run the node program
# (`-I -S -c …`), and it can. That question is no start a test counts
CAN_RUN = '[ "$1 $2 $3" = "-I -S -c" ] && exit 0\n'


def root(home: Path) -> Path:
    return home / node_install.COUNTERPART_DIR


def recorded(home: Path, arch: str = ARCH) -> Path:
    """The Python recorded for machines of `arch`: what a launch there runs, where the system has none."""
    return root(home) / arch / "python"


def staged(home: Path, name: str) -> Path:
    """Where the shipped `name` (counterpart.py) is staged, under the sha256 of this package's file."""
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


def python(path: Path, does: str = "exit 0\n") -> Path:
    """A stand-in Python at `path` that can run the node program; started with it, it does `does`."""
    return program(path, "#!/bin/sh\n" + CAN_RUN + does)


def record(home: Path, arch: str = ARCH, does: str = "exit 0\n") -> Path:
    """`arch`'s Python as an earlier install recorded it: a link to a stand-in, kept elsewhere in the home (`does`: what
    it does when it is started with the node program). The stand-in."""
    link, target = recorded(home, arch), home / "pythons" / arch / "python3"
    python(target, does)
    link.parent.mkdir(parents=True, exist_ok=True)
    link.unlink(missing_ok=True)
    link.symlink_to(target)
    return target


def uname_stub(stubs: Path, machine: str) -> Path:
    """A `uname` on the PATH of a machine of architecture `machine` (`-m`); anything else asked is the real one's."""
    return program(stubs / "uname",
                   f'#!/bin/sh\n[ "$*" = -m ] && {{ echo {machine}; exit 0; }}\nexec /usr/bin/uname "$@"\n')
