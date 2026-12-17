"""The node program's install in the facility home: `~/.hpc-bridge/counterpart/` (vault `Modules/node_install.md`).

What it is: every mode that starts the node program (hpc_bridge.counterpart, one file run in a role) on a facility's
compute nodes lays it down here first, over the free login shape: the shipped file as it is, its own venv with
academy-py (built on the login node, once per build of it: `venv_tag`), counterpart.json (the exchange it reaches, and
the facility's `node_proxy`), and the exchange credential (a 0600 file, written by a function task: never in a
shell's text). The directory is one per facility home, shared by every job there, so nothing in it is a job's own: a
job's settings are in its job script's command line.

The venv is built with the constraints file this package ships (`CONSTRAINTS`: academy-py and its dependencies at the
versions uv.lock pins, what CI tests; scripts/node_constraints.py generates it), and its `.ready` marker says what it
was built for (`venv_tag`: the academy pin and the constraints' hash). A marker that says anything else — none, the
empty one every earlier install left, another academy or dependency set — reads not ready, and the next install
builds the venv again by the same rules as a first build (steward hardening, 2026-12-17: an academy bump had never
rebuilt a home's venv, while counterpart.py is replaced whenever its hash changes).

This module builds the install's command and writes the credential. Where the command runs (which login session) and
how a lost or slow install is retried are the caller's: today hpc_bridge.swarm_sched's `lay_down`.
"""
from __future__ import annotations

import asyncio
import base64
import gzip
import hashlib
import json
import shlex
from importlib import resources
from pathlib import Path
from typing import Any

from .context import AppCtx

COUNTERPART_DIR = ".hpc-bridge/counterpart"   # in the facility home
ACADEMY = "academy-py==1.0.0"
CONSTRAINTS = "node_constraints.txt"   # package data beside this module (scripts/node_constraints.py writes it)


def shipped() -> bytes:
    """The node program as the install writes it: hpc_bridge/counterpart.py, as it is."""
    from . import counterpart

    return Path(counterpart.__file__).read_bytes()


def constraints() -> bytes:
    """The node venv's constraints file (`CONSTRAINTS`, from the installed package): academy-py and every dependency of
    it at the version uv.lock pins — what CI tests. The install writes it into the facility home (constraints.txt) and
    builds the venv with it (`-c`), so academy's own dependencies no longer float on the nodes."""
    return resources.files(__package__ or "hpc_bridge").joinpath(CONSTRAINTS).read_bytes()


def venv_tag() -> str:
    """What a whole venv's `.ready` marker holds: what it was built for — ACADEMY and the first 16 hex of the
    constraints' sha256. Anything else there (no marker, an empty one as every install before this left, another
    academy or dependency set) reads not ready, and the install builds the venv again."""
    return f"{ACADEMY} {hashlib.sha256(constraints()).hexdigest()[:16]}"


def _lock_s() -> int:
    """How long an install waits for another's lock: a login task's own ceiling (the first is killed by then)."""
    from .config import _task_ceiling_s
    from .shapes import shape_config

    return int(_task_ceiling_s(shape_config("login")))


TELEMETRY_S = 60.0   # counterpart.json's `telemetry_s` with telemetry on: each steward samples its node once a minute


def node_config(app: AppCtx, exchange_url: str) -> dict[str, Any]:
    """counterpart.json: the exchange the node program reaches, and the facility's `node_proxy` (its details or
    catalog entry: the one way in), which is the node program's alone. With telemetry on (and stewards: it rides them),
    `telemetry_s`: the period of the stewards' samples of their node (counterpart.telemetry_period; vault
    `Planned/Node telemetry.md`). A setting of the facility home, as the node it samples is shared: never a job's or a
    block's, so no job script and no block's config changes with it. Off, the file is what it was."""
    cfg: dict[str, Any] = {"exchange": exchange_url}
    if (proxy := getattr(getattr(app.facility, "profile", None), "node_proxy", None)
            or getattr(app.facility, "node_proxy", None)):   # (a facility endpoint's: its catalog entry's own)
        cfg["proxy"] = str(proxy)
    if getattr(app, "stewards", False) and getattr(app, "telemetry", False):
        cfg["telemetry_s"] = TELEMETRY_S
    return cfg


# what install_cmd may return for the login shape: base64 again in session_shell (x4/3) plus its wrappers must stay
# under Linux's 128 KiB for one argument (MAX_ARG_STRLEN), with room to spare. (A compute node's command, python=True,
# goes as a function task's argument, counterpart.lay_down, written to a file: no argument limit applies to it.)
MAX_CMD_BYTES = 64 * 1024
# the facility home's counterpart.py's sha256 into `h` (GNU sha256sum, else BSD shasum; empty when there is none)
_SHA_OF_CP = ('h=$( (sha256sum "$d/counterpart.py" 2>/dev/null || shasum -a 256 "$d/counterpart.py" 2>/dev/null) '
              '| cut -c1-64)')


def install_cmd(cfg: dict[str, Any], *, python: bool = False) -> str:
    """One POSIX command for the free login shape: the counterpart's directory (0700), counterpart.py (the shipped
    file, written again only when its sha256 differs), its venv with academy-py (built ON THE LOGIN NODE, with the
    user's `uv`, a Python >= 3.10, and the constraints file — written as constraints.txt, passed as `-c` — once per
    build: its `.ready` marker, written last, holds `venv_tag()`, and a marker that holds anything else is built again
    from nothing), counterpart.json (`cfg`). The venv build reaches PyPI directly, and when that fails and the facility
    names a `node_proxy`, once more through it (ALCF's login nodes may need it) — the proxy is set for that build
    alone. It answers HPCB_CP_READY, or HPCB_CP_FAILED and why — READY only once the counterpart.py in place hashes as
    the shipped one (`HPCB_CP_FAILED counterpart.py not written` otherwise: a write cut short, a missing gzip, a full
    disk, an older file left in place).

    The shipped file (and the constraints) go gzip-compressed (`gzip -dc` on the login node): the command reaches the
    worker inside session_shell's base64 and ShellFunction's single `bash -c` argument, which Linux caps at 128 KiB
    (MAX_ARG_STRLEN); uncompressed, the node program with its steward role (~78 KB) made that argument ~141 KB, and the
    install never ran (live on Anvil, 2026-12-14). `MAX_CMD_BYTES` bounds what this returns for the login shape. Last,
    it prunes what the block stewards
    leave under jobs/ that is older than 7 days (`PRUNE_JOBS`).

    `python`: it runs on a facility endpoint's compute node (counterpart.lay_down, which sets HPCB_PY to the worker's
    own interpreter), where `uv` may be missing: with no `uv`, the venv is built by `$HPCB_PY -m venv` and its pip. The
    login shape's command (python False) is the same text as before."""
    src = shipped()
    sha = hashlib.sha256(src).hexdigest()
    b64 = base64.b64encode(gzip.compress(src, mtime=0)).decode()
    cfg64 = base64.b64encode(json.dumps(cfg, sort_keys=True).encode()).decode()
    c64 = base64.b64encode(gzip.compress(constraints(), mtime=0)).decode()   # as the shipped file: MAX_CMD_BYTES
    tag = shlex.quote(venv_tag())
    mark = f"printf '%s\\n' {tag} > \"$d/venv/.ready\""   # last: what the venv was built for, once it is whole
    build = (f'rm -rf "$d/venv" && "$u" venv "$d/venv" --python ">=3.10" && "$u" pip install --python '
             f'"$d/venv/bin/python" -c "$d/constraints.txt" "{ACADEMY}" && {mark}')
    if python:
        build = (f'if [ -x "$u" ]; then {build}; else rm -rf "$d/venv" && "$HPCB_PY" -m venv "$d/venv" && '
                 f'"$d/venv/bin/python" -m pip install -q -c "$d/constraints.txt" "{ACADEMY}" && {mark}; fi')
    if cfg.get("proxy"):
        p = shlex.quote(str(cfg["proxy"]))
        build = (f"{{ {build}; }} || ( export https_proxy={p} http_proxy={p} HTTPS_PROXY={p} HTTP_PROXY={p}; "
                 f"{build} )")
    return (f'umask 077; d="$HOME/{COUNTERPART_DIR}"; mkdir -p "$d" && chmod 700 "$d" '
            '|| { echo "HPCB_CP_FAILED cannot create $d"; exit 0; }; '
            # one install at a time per facility home (two collects, or a restart's resend, never race on the venv's
            # rm -rf): where the login node has flock (util-linux), the second waits for the first — at most an install
            # task's own ceiling, as envs' builds wait (by then the first was killed) — then finds .ready
            f'exec 9>"$d/install.lock"; command -v flock >/dev/null 2>&1 && flock -w {_lock_s()} 9; '
            f'{_SHA_OF_CP}; '
            f'if [ "$h" != "{sha}" ]; then printf %s \'{b64}\' | base64 --decode | gzip -dc > "$d/counterpart.py.new" '
            '&& mv "$d/counterpart.py.new" "$d/counterpart.py"; fi; '
            # the file in place is the shipped one, or the install failed: a write cut short, a missing gzip, a full
            # disk never answers READY over an older node program (review round 2)
            f'{_SHA_OF_CP}; if [ "$h" != "{sha}" ]; then rm -f "$d/counterpart.py.new"; '
            'echo "HPCB_CP_FAILED counterpart.py not written"; exit 0; fi; '
            # the venv, unless its marker says it was built for this academy and these constraints
            f'if [ "$(cat "$d/venv/.ready" 2>/dev/null)" != {tag} ]; then '
            'u=$(command -v uv 2>/dev/null || echo "$HOME/.local/bin/uv"); '
            f"{{ printf %s '{c64}' | base64 --decode | gzip -dc > \"$d/constraints.txt\" && {{ {build}; }}; }} "
            '>"$d/venv.log" 2>&1 || { echo "HPCB_CP_FAILED the counterpart venv (see $d/venv.log)"; exit 0; }; fi; '
            f"printf %s '{cfg64}' | base64 --decode > \"$d/counterpart.json\"; "
            f'{PRUNE_JOBS}echo HPCB_CP_READY')


def home_ready(rel: str, tag: str) -> dict[str, bool]:
    """On a facility endpoint's block (a function task, sent as its source: self-contained): whether the facility
    home's node program venv is whole AND built for this build — ~/`rel`/venv/.ready, which install_cmd writes last,
    holds `tag` (the server's `venv_tag()`; any other marker is a venv the next install builds again). CHECKED ONLY:
    nothing is written, nothing built, so a block too small to build it may ask (stewards' check-only lay-down: PR
    #383's review round 2, F2)."""
    import os

    try:
        with open(os.path.join(os.path.expanduser("~"), rel, "venv", ".ready")) as fh:
            return {"ready": bool(tag) and fh.read().strip() == tag}
    except OSError:
        return {"ready": False}


# a block's steward keeps its log and marker under jobs/<its job's id> (stewards.snippet): pruned after 7 days; and
# a job's request in its node's spool (nodes/<host>/agents/, counterpart.run_attach) that no node process ever served
# and dropped (step 6): pruned after 7 days too
PRUNE_JOBS = ('find "$d/jobs" -mindepth 1 -maxdepth 1 -mtime +7 -exec rm -rf {} + 2>/dev/null; '
              'find "$d/nodes" -path "*/agents/*.json" -mtime +7 -exec rm -f {} + 2>/dev/null; ')


async def write_credential(app: AppCtx, tok: str, expires_at: float | None = None) -> None:
    """The exchange token into the node program's 0600 file (`credential`, in a 0700 directory), by a FUNCTION task
    on the login shape: never in a shell's text (another user's `ps` on the login node would show it). The function
    (counterpart.write_secret) goes as its source (`runner.submit_function`), the secret as its argument: the endpoint
    has no hpc_bridge, and Python 3.14's dill cannot pickle code. Its expiry, when known, goes beside it
    (`credential.exp`); unknown, an older one is removed — a steward then tries the token
    (counterpart.usable_credential)."""
    from . import counterpart, warmth

    runner = warmth._runner_for(app, "login")
    fut = runner.submit_function(counterpart.write_secret, f"{COUNTERPART_DIR}/credential", tok, expires_at)
    await asyncio.to_thread(fut.result, 120)
