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
builds this build's venv (steward hardening, 2026-12-17: an academy bump had never rebuilt a home's venv, while
counterpart.py is replaced whenever its hash changes) — beside the one in use, in a directory of its own
(`venv_dir`), switching the home's `venv` link to it only once it is whole, and writing the node program only after
that (review round 1: the first rebuild had deleted the working venv before building, under running stewards).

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


def venv_dir() -> str:
    """The directory this build's venv is built in, in the facility home, beside any other: `venv-<the first 12 hex of
    the tag's sha256>`. The home's `venv` is a link to the build in use (`install_cmd`)."""
    return "venv-" + hashlib.sha256(venv_tag().encode()).hexdigest()[:12]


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


# what install_cmd may return for the login shape: base64 again in session_shell (x4/3) plus its wrappers (16 KiB is
# ample: session_shell.wrap's, stoppable with a result key, measured ~7.7 KB) must stay under Linux's 128 KiB for one
# argument (MAX_ARG_STRLEN): 83 KiB gives ~110.7 + 16 = ~126.7 KiB, ~1.3 KiB to spare (tests/test_node_roles.py checks
# both). It was 64 KiB until steward hardening's review round 1 (its venv switch and pinned imports: ~66.2 KB), then
# 72 KiB until the xpu-smi reader (Intel GPUs), RV2's counterpart fixes (the swarm role's outage tolerance) and the
# sampler role (#395), all 2026-12-20, took the login command with a proxy to ~83.4 KB (83,373 B; the smallest whole
# KiB with 1 KiB above it, the train of 2026-12-21). Little room is left: #354's file route (runner) is the way past.
# (A compute node's command, python=True, goes as a function task's argument, counterpart.lay_down, written to a file:
# no argument limit applies to it.)
MAX_CMD_BYTES = 83 * 1024
# the facility home's counterpart.py's sha256 into `h` (GNU sha256sum, else BSD shasum; empty when there is none)
_SHA_OF_CP = ('h=$( (sha256sum "$d/counterpart.py" 2>/dev/null || shasum -a 256 "$d/counterpart.py" 2>/dev/null) '
              '| cut -c1-64)')


def install_cmd(cfg: dict[str, Any], *, python: bool = False) -> str:
    """One POSIX command for the free login shape: the counterpart's directory (0700); its venv with academy-py (built
    ON THE LOGIN NODE, with the user's `uv`, a Python >= 3.10, and the constraints file — written as constraints.txt,
    passed as `-c` — once per build, BESIDE the one in use: `_SWITCH_VENV`); then counterpart.py (the shipped file,
    written again only when its sha256 differs: never new node code before its venv is whole); counterpart.json
    (`cfg`). The venv build reaches PyPI directly, and when that fails and the facility names a `node_proxy`, once more
    through it (ALCF's login nodes may need it) — the proxy is set for that build alone. It answers HPCB_CP_READY, or
    HPCB_CP_FAILED and why — READY only once the counterpart.py in place hashes as the shipped one (`HPCB_CP_FAILED
    counterpart.py not written` otherwise: a write cut short, a missing gzip, a full disk, an older file left in place).

    The venv (review round 1 of steward hardening): `venv` is a link to the build in use, `venv-<id>` (`venv_dir`), its
    `.ready` written last with `venv_tag()`. Unless the link's build is this one, this build's directory is built beside
    it — unless it is whole there already (two server versions taking turns on one home build nothing) — and only then
    is the link switched. So a build that fails or is cut short leaves the venv in use, and its node program, as they
    were: the home's `laid` marker (a facility pool's steward waits for it) never vouches for a venv being rebuilt.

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
    mark = 'printf \'%s\\n\' "$t" > "$d/$v/.ready"'   # last: what the venv was built for, once it is whole
    build = ('rm -rf "$d/$v" && "$u" venv "$d/$v" --python ">=3.10" && "$u" pip install --python '
             f'"$d/$v/bin/python" -c "$d/constraints.txt" "{ACADEMY}" && {mark}')
    if python:
        build = (f'if [ -x "$u" ]; then {build}; else rm -rf "$d/$v" && "$HPCB_PY" -m venv "$d/$v" && '
                 f'"$d/$v/bin/python" -m pip install -q -c "$d/constraints.txt" "{ACADEMY}" && {mark}; fi')
    if cfg.get("proxy"):
        p = shlex.quote(str(cfg["proxy"]))
        build = (f"{{ {build}; }} || ( export https_proxy={p} http_proxy={p} HTTPS_PROXY={p} HTTP_PROXY={p}; "
                 f"{build} )")
    return (f'umask 077; d="$HOME/{COUNTERPART_DIR}"; mkdir -p "$d" && chmod 700 "$d" '
            '|| { echo "HPCB_CP_FAILED cannot create $d"; exit 0; }; '
            # one install at a time per facility home (two collects, or a restart's resend, never race on a build or
            # the switch): where the login node has flock (util-linux), the second waits for the first — at most an
            # install task's own ceiling, as envs' builds wait — then finds it whole. It may give way (the first is
            # not always killed by then): a build is whole only with its marker and its python, and the prune never
            # touches a build in progress (`_SWITCH_VENV`)
            f'exec 9>"$d/install.lock"; command -v flock >/dev/null 2>&1 && flock -w {_lock_s()} 9; '
            # the venv: unless the link names this build, whole, this build's directory (unless whole already: built
            # again where it is not, a build that lost its files included), then — once it is whole — the switch
            f't={shlex.quote(venv_tag())}; v={venv_dir()}; {_WHOLE}'
            'if ! whole "$d/venv"; then '
            'if ! whole "$d/$v"; then '
            'u=$(command -v uv 2>/dev/null || echo "$HOME/.local/bin/uv"); '
            f"{{ printf %s '{c64}' | base64 --decode | gzip -dc > \"$d/constraints.txt\" && {{ {build}; }}; }} "
            '>"$d/venv.log" 2>&1 || { echo "HPCB_CP_FAILED the counterpart venv (see $d/venv.log)"; exit 0; }; fi; '
            'whole "$d/$v" || { echo "HPCB_CP_FAILED the counterpart venv is not whole (see $d/venv.log)"; exit 0; }; '
            f'{_SWITCH_VENV}fi; '
            # the node program only once its venv is whole and in use
            f'{_SHA_OF_CP}; '
            f'if [ "$h" != "{sha}" ]; then printf %s \'{b64}\' | base64 --decode | gzip -dc > "$d/counterpart.py.new" '
            '&& mv "$d/counterpart.py.new" "$d/counterpart.py"; fi; '
            # the file in place is the shipped one, or the install failed: a write cut short, a missing gzip, a full
            # disk never answers READY over an older node program (review round 2)
            f'{_SHA_OF_CP}; if [ "$h" != "{sha}" ]; then rm -f "$d/counterpart.py.new"; '
            'echo "HPCB_CP_FAILED counterpart.py not written"; exit 0; fi; '
            f"printf %s '{cfg64}' | base64 --decode > \"$d/counterpart.json\"; "
            f'{PRUNE_JOBS}echo HPCB_CP_READY')


KEEP_BUILD_DAYS = 7   # a venv build out of use (the link switched away from it) is kept this long: what a steward
                      # started under it (pinned to it: counterpart.pin_venv) may still run from; as PRUNE_JOBS's 7 days

# A build is whole only with its marker (this build's tag) AND an executable python: a marker alone survives a prune
# cut short after bin/ went, or a concurrent install's prune of a build in progress that uv then half recreates
# (review round 2 of steward hardening). Checked on the link (a broken build in use heals) and on this build's own
# directory, before building and again before the switch.
_WHOLE = 'whole() { [ "$(cat "$1/.ready" 2>/dev/null)" = "$t" ] && [ -x "$1/bin/python" ]; }; '
# The venv's switch to this build ($v, built whole): a directory an older install left as `venv` itself moved aside
# first (to venv-0); the link replaced by a rename (GNU `mv -T`: atomic, so `venv` is never missing), else (BSD) by
# `ln -sfn`; the build it leaves ($p) marked out of use from now (its `.ready` touched). Then a build is pruned only if
# it is neither this one nor the one before AND has been out of use for KEEP_BUILD_DAYS — a running steward keeps its
# own build's files (counterpart.pin_venv) — or, with no `.ready`, has not changed for as long (a build in progress,
# another install's, is never touched); its `.ready` goes first, so a prune cut short never leaves a build marked whole.
_SWITCH_VENV = ('p=$(readlink "$d/venv" 2>/dev/null); if [ -z "$p" ] && [ -e "$d/venv" ]; then p=venv-0; '
                'rm -rf "$d/venv-0" && mv "$d/venv" "$d/venv-0" '
                '|| { echo "HPCB_CP_FAILED the counterpart venv not switched"; exit 0; }; fi; '
                'rm -f "$d/venv.new"; ln -s "$v" "$d/venv.new" && { mv -T "$d/venv.new" "$d/venv" 2>/dev/null '
                '|| { rm -f "$d/venv.new"; ln -sfn "$v" "$d/venv"; }; } '
                '|| { echo "HPCB_CP_FAILED the counterpart venv not switched"; exit 0; }; '
                '[ -z "$p" ] || [ ! -e "$d/$p/.ready" ] || touch "$d/$p/.ready"; '
                'for o in "$d"/venv-*; do case "${o##*/}" in "$v"|"$p") ;; *) m="$o/.ready"; [ -e "$m" ] || m="$o"; '
                f'[ -z "$(find "$m" -maxdepth 0 -mtime +{KEEP_BUILD_DAYS} 2>/dev/null)" ] '
                '|| { rm -f "$o/.ready"; rm -rf "$o"; };; esac; done; ')


def home_ready(rel: str, tag: str) -> dict[str, bool]:
    """On a facility endpoint's block (a function task, sent as its source: self-contained): whether the facility
    home's node program venv is whole AND built for this build — ~/`rel`/venv/.ready, which install_cmd writes last,
    holds `tag` (the server's `venv_tag()`; any other marker is a venv the next install builds again), and its python
    is there (install_cmd's `whole`). CHECKED ONLY: nothing is written, nothing built, so a block too small to build
    it may ask (stewards' check-only lay-down: PR #383's review round 2, F2)."""
    import os

    venv = os.path.join(os.path.expanduser("~"), rel, "venv")
    try:
        with open(os.path.join(venv, ".ready")) as fh:
            marked = bool(tag) and fh.read().strip() == tag
    except OSError:
        return {"ready": False}
    return {"ready": marked and os.access(os.path.join(venv, "bin", "python"), os.X_OK)}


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
