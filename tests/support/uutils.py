"""Ubuntu's coreutils from 25.10 on: `tee` and `tail` are uutils' (Rust), and GNU's stand beside them as `gnutee` and
`gnutail`, which Ubuntu's own packages always install together."""
from __future__ import annotations

import os
import shutil
from pathlib import Path


def uutils_beside_gnu(bin_: Path, monkeypatch) -> Path:
    """First on PATH: a `tee` that crashes before it reads anything, as uutils 0.10's does once its user's open pipes pass
    the kernel's limit; the machine's own as `gnutee`, `gnutail` and `tail`. The file it returns names each one that read
    a pipe, a line each."""
    bin_.mkdir()
    used = bin_ / "used"
    real = {n: shutil.which(f"gnu{n}") or shutil.which(n) for n in ("tee", "tail")}
    does = {"tee": "echo 'assertion failed: 2nd pipe should have enough spare' >&2; kill -ABRT $$",
            "gnutee": f'exec {real["tee"]} "$@"', "gnutail": f'exec {real["tail"]} "$@"', "tail": f'exec {real["tail"]} "$@"'}
    for name, then in does.items():
        (bin_ / name).write_text(f"#!/bin/bash\n[ -p /dev/stdin ] && echo {name} >> {used}\n{then}\n")
        (bin_ / name).chmod(0o755)
    monkeypatch.setenv("PATH", f"{bin_}{os.pathsep}{os.environ['PATH']}")
    return used
