"""The node program's install in the facility home: `~/.hpc-bridge/counterpart/` (vault `Modules/node_install.md`).

What it is: every mode that starts the node program (hpc_bridge.counterpart, one file run in a role) on a facility's
compute nodes lays it down here first. The directory is one per facility home, shared by every job there, so nothing
in it is a job's own: a job's settings are in its job script's command line. It holds:

    counterpart.py             the node program, as this package ships it
    counterpart.json           the exchange it reaches, and the facility's `node_proxy`
    credential                 the exchange credential (0600, written by a function task: never in a shell's text);
                               beside it its expiry (`.exp`), whose it is (`.for`), a writer's lock (`.lock`)
    node-python                what every launch starts the node program with: this node's own venv's Python
    <uname -m>/venv            a link to the venv in use on nodes of that architecture: `venv-<id>` beside it
    staged/<sha256>-<name>     the files an install puts in place, as they were uploaded

Two steps lay it down. The files go first, by a function task (counterpart.lay_down: its arguments are data, so their
size is bounded by no shell's argument limit), into `staged/`, each under its own sha256: two hpc-bridge versions
installing at once never cross files. Then the install's command (`install_cmd`), a few KB whatever the node program's
size, builds the venv and puts the staged files in place, or answers HPCB_CP_NEEDS_FILES where they are not there.

The venv holds academy-py, built with the constraints file this package ships (`CONSTRAINTS`: academy-py and its
dependencies at the versions uv.lock pins, what CI tests; scripts/node_constraints.py generates it). It is keyed twice:
by what it was built for (`venv_tag`, in its `.ready` marker: any other marker reads not ready) and by the
architecture of the machine that built it (`uname -m`), so machines that cannot run each other's programs share a home
without sharing a venv. A build goes beside the one in use, in a directory of its own (`venv_dir`); the
architecture's `venv` link is switched to it only once it is whole, and the node program is written only after that.

Where the command runs (which login session, or a facility endpoint's compute node) and how a lost or slow install is
retried are the callers': hpc_bridge.swarm_sched's `install` and hpc_bridge.stewards' `_lay_down`.

It also composes what the server sends a node program to run (`shell_command`): the node program is one shipped file
that imports nothing of hpc_bridge, so whatever it runs or keeps by hpc-bridge's own rules is written here. And it
reads back the full output a node program kept in a file for a command that asked (`read_result`).
"""
from __future__ import annotations

import asyncio
import base64
import gzip
import hashlib
import json
import re
import secrets
import shlex
from collections.abc import Mapping
from importlib import resources
from pathlib import Path
from typing import Any

from . import envs, session_shell
from .context import AppCtx, facility_meta

COUNTERPART_DIR = ".hpc-bridge/counterpart"   # in the facility home
ACADEMY = "academy-py==1.0.0"
CONSTRAINTS = "node_constraints.txt"   # package data beside this module (scripts/node_constraints.py writes it)
NODE_PYTHON = "node-python"   # in COUNTERPART_DIR: what every launch starts the node program with (`_NODE_PYTHON`)
NO_VENV_EXIT = 78             # its exit status where no venv of the home runs on the node it was started on
UPLOAD_S = 60.0               # the longest an upload's answer is waited for
RESULT_SEEN_S = 30.0          # the login node looks this long for a result file a node says it wrote
RESULT_READ_S = 60.0          # …and its answer is waited for this much longer


def shipped() -> bytes:
    """The node program as the install writes it: hpc_bridge/counterpart.py, as it is."""
    from . import counterpart

    return Path(counterpart.__file__).read_bytes()


def constraints() -> bytes:
    """The node venv's constraints file (`CONSTRAINTS`, from the installed package): academy-py and every dependency of
    it at the version uv.lock pins — what CI tests. The install builds the venv with it (`-c`), so academy's own
    dependencies do not float on the nodes."""
    return resources.files(__package__ or "hpc_bridge").joinpath(CONSTRAINTS).read_bytes()


def venv_tag() -> str:
    """What a whole venv's `.ready` marker holds: what it was built for — ACADEMY and the first 16 hex of the
    constraints' sha256. Anything else there (no marker, another academy or dependency set) reads not ready, and the
    install builds the venv again."""
    return f"{ACADEMY} {hashlib.sha256(constraints()).hexdigest()[:16]}"


def venv_dir() -> str:
    """The directory this build's venv is built in, in its architecture's directory, beside any other: `venv-<the first
    12 hex of the tag's sha256>`. The architecture's `venv` is a link to the build in use (`install_cmd`)."""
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
    if proxy := facility_meta(app).node_proxy:   # (the profile's, else a facility endpoint's: its catalog entry's own)
        cfg["proxy"] = str(proxy)
    if getattr(app, "stewards", False) and getattr(app, "telemetry", False):
        cfg["telemetry_s"] = TELEMETRY_S
    return cfg


def proxy_word(proxy: str | None) -> str:
    """The way to the exchange, as an assignment a script puts before the node program's command: the facility's own
    `node_proxy`, or that it has none. Every start says it, whichever role (a block's node program, a job's steward and
    samplers, a facility endpoint's block's steward: `stewards.snippet`), because machines that share a home share its
    counterpart.json too, and the last install's proxy is the one there (Crux and Sophia, live 2026-12-25). It goes
    before the file's own (counterpart.read_config), and no command a node program runs ever gets it. A variable, never
    a flag: a node program of an earlier build passes over it."""
    return f"HPCB_COUNTERPART_PROXY={shlex.quote(proxy or '')}"


def interface_word(interface: object) -> str:
    """The network interface the facility's workers use, as an assignment a script puts beside `proxy_word`'s: a node
    resolves the address other nodes reach it by from it (counterpart.fabric_host), which its commands are told as
    HPCB_FABRIC_HOST. Each launch's own word, for the same reason: machines that share a home have different networks.
    Only a plain interface name is one; an entry may say something else there (an expression), and then the node looks
    for a fast network itself. Never in the script of a facility endpoint's block (`stewards.snippet`): that is part of
    the block's configuration, and a changed one starts another billed block."""
    from . import counterpart

    return f"{counterpart.INTERFACE_VAR}={shlex.quote(counterpart.plain_interface(interface) or '')}"


def _sha(body: bytes) -> str:
    return hashlib.sha256(body).hexdigest()


def shipped_files() -> dict[str, bytes]:
    """The files an install puts in place, as counterpart.lay_down takes them: each gzip-compressed, under the name it
    is staged by in the facility home (`staged/<its own sha256>-<its name>`), where install_cmd looks for it."""
    return {f"{_sha(body)}-{name}": gzip.compress(body, mtime=0)
            for name, body in (("counterpart.py", shipped()), ("constraints.txt", constraints()))}


async def upload(app: AppCtx, wait: float) -> None:
    """`shipped_files` staged in the facility home over the free login shape, by one function task
    (counterpart.lay_down, given the files alone). Sent when an install answered HPCB_CP_NEEDS_FILES: a home that holds
    them already costs no upload. Raises what the task raised, or TimeoutError after `wait` seconds (UPLOAD_S at the
    most)."""
    from . import counterpart, warmth

    fut = warmth._runner_for(app, "login").submit_function(counterpart.lay_down, COUNTERPART_DIR, shipped_files())
    await asyncio.to_thread(fut.result, min(UPLOAD_S, wait))


# The most install_cmd may return. It carries no file, only their hashes, so the node program's size never shows in it:
# this bound is what keeps it so. The login shape sends it as ONE argument of `bash -c`, base64-encoded by
# session_shell with up to 16 KiB of wrappers, and Linux caps one argument at 128 KiB (MAX_ARG_STRLEN): 8 KiB is under
# 27 KiB there (tests/test_node_roles.py checks both).
MAX_CMD_BYTES = 8 * 1024

KEEP_BUILD_DAYS = 7   # a venv build out of use (the link switched away from it) is kept this long: what a steward
                      # started under it (pinned to it: counterpart.pin_venv) may still run from; as PRUNE's 7 days

# What every launch starts the node program with: `<home>/node-python counterpart.py --role …`, a small script, so the
# venv is chosen on the machine that runs it — a job's other nodes, reached by ssh, srun or mpiexec, included — and
# never on the one that built it or wrote the job script. It is bash's: where /bin/sh is dash, the functions a job's
# setup exported would not reach its commands. It runs the venv of its machine's architecture in its own
# place (`exec`: the same process, so the node program is still the launcher's direct child). Where that cannot run
# here it starts nothing, says why and what to do, leaves the same as `refused.<host>.<node>.json` in the job's
# directory (its `--dir` argument) and exits NO_VENV_EXIT. `node` is its `--node`: two nodes of a job on one host each
# leave their own; a launch that names none leaves `refused.<host>.json`, its `node` null. The record is renamed into
# place, so never read half written. Why is one of:
# - no_venv: the home has none for this architecture (`built`: those it has one for);
# - no_python: it has one, but the Python it was built with is not on this node.
_NODE_PYTHON = f'''#!/bin/bash
[ -x "${{0%/*}}/$(uname -m)/venv/bin/python" ] && exec "${{0%/*}}/$(uname -m)/venv/bin/python" "$@"
d=${{0%/*}}; m=$(uname -m); h=$(uname -n); b=; j=; i=
for r in "$d"/*/venv/.ready; do
  [ -e "$r" ] && r=${{r%/venv/.ready}} && b="$b${{b:+ }}${{r##*/}}"
done
if [ -e "$d/$m/venv/.ready" ]; then
  w=no_python
  t="the facility home has a node program venv for $m, but the Python it was built with is not on this node. Nothing \
was started. Use nodes that have that Python, or put one in the home (uv python install 3.12) and remove $d/$m: the \
next install builds the venv again."
else
  w=no_venv
  t="$h is $m, and the facility home has no node program venv that runs on $m (it has one for: ${{b:-none}}). \
Nothing was started. Use nodes of an architecture it has one for, or have hpc-bridge install on a $m machine: a login \
node, or a facility endpoint's compute node."
fi
echo "hpc-bridge on $h: $t" >&2
while [ $# -gt 1 ]; do
  case "$1" in --dir) j=$2;; --node) i=$2;; esac
  shift
done
f=refused.$h${{i:+.$i}}
[ -z "$j" ] || {{ printf '{{"refused": "%s", "host": "%s", "machine": "%s", "built": "%s", "node": %s}}\\n' \\
  "$w" "$h" "$m" "$b" "${{i:-null}}" > "$j/.$f.$$" && mv -f "$j/.$f.$$" "$j/$f.json"; }}
exit {NO_VENV_EXIT}
'''


def refusal(record: Any) -> str | None:
    """What a record that `node-python` left (`_NODE_PYTHON`) says, in words. None for anything else: the file is
    data, whoever wrote it, so only plain names of it are repeated."""
    if not isinstance(record, dict):
        return None
    host, machine = str(record.get("host")), str(record.get("machine"))
    built = str(record.get("built") or "").split()
    if not all(re.fullmatch(r"[\w.-]{1,64}", x) for x in (host, machine, *built)):
        return None
    if record.get("refused") == "no_python":
        return (f"the facility home has a node program venv for {machine}, but the Python it was built with is not on "
                f"{host}. Ask for nodes that have that Python, or put one in the home (`uv python install 3.12` on the "
                f"login node) and remove ~/{COUNTERPART_DIR}/{machine}: the next install builds the venv again")
    if record.get("refused") == "no_venv":
        return (f"{host} is {machine}, and the facility home has no node program venv that runs on {machine} (it has "
                f"one for: {', '.join(built) or 'none'}). Ask for nodes of an architecture it has one for, or have "
                f"hpc-bridge install it on a {machine} machine (a login node, or a facility endpoint's compute node)")
    return None


# The install command's own functions: `fail` ends it with a reason; `is` checks a file by its sha256 (GNU sha256sum,
# else BSD shasum); `put` writes its input to a file of a given mode, whole or not at all (a temporary file in staged/,
# the same filesystem, renamed into place); `whole` is a venv's marker (this build's tag) AND an executable python — a
# marker alone survives a prune cut short after bin/ went, or a prune of a build in progress that uv then half
# recreates.
_FUNCTIONS = ('fail() { echo "HPCB_CP_FAILED $*"; exit 0; }; '
              'is() { [ "$( (sha256sum "$1" 2>/dev/null || shasum -a 256 "$1" 2>/dev/null) | cut -c1-64)" = "$2" ]; }; '
              'put() { n=$(mktemp "$s/new.XXXXXX") && { cat > "$n" && chmod "$2" "$n" && mv -f "$n" "$1" '
              '|| { rm -f "$n"; false; }; }; }; '
              'whole() { [ "$(cat "$1/.ready" 2>/dev/null)" = "$t" ] && [ -x "$1/bin/python" ]; }; ')

# The switch of this architecture's `venv` link to this build ($a/$v, built whole): a rename (GNU `mv -T`: atomic, so
# `venv` is never missing), else (BSD) `ln -sfn`; the build it leaves ($p) marked out of use from now (its `.ready`
# touched). Then a build of this architecture is pruned only if it is neither this one nor the one before AND has been
# out of use for KEEP_BUILD_DAYS — a running steward keeps its own build's files (counterpart.pin_venv) — or, with no
# `.ready`, has not changed for as long (a build in progress, another install's, is never touched); its `.ready` goes
# first, so a prune cut short never leaves a build marked whole.
_SWITCH_VENV = ('p=$(readlink "$a/venv" 2>/dev/null); '
                'rm -f "$a/venv.new"; ln -s "$v" "$a/venv.new" && { mv -T "$a/venv.new" "$a/venv" 2>/dev/null '
                '|| { rm -f "$a/venv.new"; ln -sfn "$v" "$a/venv"; }; } || fail "the counterpart venv not switched"; '
                '[ -z "$p" ] || [ ! -e "$a/$p/.ready" ] || touch "$a/$p/.ready"; '
                'for o in "$a"/venv-*; do case "${o##*/}" in "$v"|"$p") ;; *) r="$o/.ready"; [ -e "$r" ] || r="$o"; '
                f'[ -z "$(find "$r" -maxdepth 0 -mtime +{KEEP_BUILD_DAYS} 2>/dev/null)" ] '
                '|| { rm -f "$o/.ready"; rm -rf "$o"; };; esac; done; ')

# What an install prunes last, after 7 days: a block steward's log and marker under jobs/<its job's id>
# (stewards.snippet); a job's request in its node's spool (nodes/<host>/agents/, counterpart.run_attach) that no node
# process ever served and dropped; and a staged file not uploaded again since (an earlier version's, or what an upload
# or an install that died left)
PRUNE = ('find "$d/jobs" -mindepth 1 -maxdepth 1 -mtime +7 -exec rm -rf {} + 2>/dev/null; '
         'find "$d/nodes" -path "*/agents/*.json" -mtime +7 -exec rm -f {} + 2>/dev/null; '
         'find "$s" -type f -mtime +7 -exec rm -f {} + 2>/dev/null; ')


def install_cmd(cfg: dict[str, Any], *, python: bool = False) -> str:
    """One POSIX command that lays the node program down in the facility home, from the files `shipped_files` stages
    there: the directories (0700); this machine's architecture's venv with academy-py (built where the command runs,
    with the user's `uv`, a Python >= 3.10 and the constraints file, once per build, BESIDE the one in use); then
    counterpart.py (written only when the one in place is not the shipped one, and never before its venv is whole and
    in use); `node-python`, which every launch starts it with; and counterpart.json (`cfg`). Last, it prunes what is
    out of use (`_SWITCH_VENV`, `PRUNE`).

    It answers one of:
    - HPCB_CP_READY, only once the counterpart.py in place hashes as the shipped one;
    - HPCB_CP_NEEDS_FILES, having changed nothing: a file it needs is not staged. The caller uploads them (`upload`)
      and sends it again. A home that is ready needs none, so the usual install is this one small command;
    - HPCB_CP_FAILED and why. A build that fails or is cut short leaves the venv in use, and its node program, as they
      were.

    The venv: unless the architecture's `venv` link names this build (`venv_dir`), whole, this build's directory is
    built beside it — unless it is whole there already (two hpc-bridge versions taking turns on one home build nothing)
    — its `.ready` written last with `venv_tag()`, and only then is the link switched. The build reaches PyPI directly,
    and when that fails and the facility names a `node_proxy`, once more through it — the proxy is set for that build
    alone. `uv` counts only if it runs here: one in the home may be another architecture's.

    One install at a time per facility home, where the machine has flock (util-linux): two collects, or a restart's
    resend, never race on a build or the switch. The second waits for the first — at most an install task's own ceiling,
    as envs' builds wait — then finds its work done. It may give way (the first is not always killed by then), which is
    why a build is whole only with its marker and its python, and why the prune never touches a build in progress.

    `python`: it runs on a facility endpoint's compute node (counterpart.lay_down, which sets HPCB_PY to the worker's
    own interpreter), where `uv` may be missing: with none, the venv is built by `$HPCB_PY -m venv` and its pip."""
    cp, launcher = _sha(shipped()), _NODE_PYTHON.encode()
    marker = 'printf \'%s\\n\' "$t" > "$a/$v/.ready"'   # last: what the venv was built for, once it is whole
    build = ('rm -rf "$a/$v" && "$u" venv "$a/$v" --python ">=3.10" && "$u" pip install --python '
             f'"$a/$v/bin/python" -c "$c" "{ACADEMY}" && {marker}')
    if python:
        build = (f'if [ -n "$u" ]; then {build}; else rm -rf "$a/$v" && "$HPCB_PY" -m venv "$a/$v" && '
                 f'"$a/$v/bin/python" -m pip install -q -c "$c" "{ACADEMY}" && {marker}; fi')
    if cfg.get("proxy"):
        p = shlex.quote(str(cfg["proxy"]))
        build = (f"{{ {build}; }} || ( export https_proxy={p} http_proxy={p} HTTPS_PROXY={p} HTTP_PROXY={p}; "
                 f"{build} )")
    return (f'umask 077; d="$HOME/{COUNTERPART_DIR}"; s="$d/staged"; m=$(uname -m); a="$d/$m"; {_FUNCTIONS}'
            'mkdir -p "$s" "$a" && chmod 700 "$d" "$s" "$a" || fail "cannot create $a"; '
            f'exec 9>"$d/install.lock"; command -v flock >/dev/null 2>&1 && flock -w {_lock_s()} 9; '
            f't={shlex.quote(venv_tag())}; v={venv_dir()}; h={cp}; f="$s/$h-counterpart.py"; '
            f'k={_sha(constraints())}; c="$s/$k-constraints.txt"; '
            # every file it will need, before it changes anything
            '{ is "$d/counterpart.py" $h || is "$f" $h; } && { whole "$a/venv" || whole "$a/$v" || is "$c" $k; } '
            '|| { echo HPCB_CP_NEEDS_FILES; exit 0; }; '
            # the venv, then the switch to it
            'if ! whole "$a/venv"; then '
            'if ! whole "$a/$v"; then '
            'u=; for x in uv "$HOME/.local/bin/uv"; do "$x" --version >/dev/null 2>&1 && u=$x && break; done; '
            + ("" if python else '[ -n "$u" ] || fail "no uv that runs on this machine ($m)"; ') +
            f'{{ {build}; }} >"$a/venv.log" 2>&1 || fail "the counterpart venv (see $a/venv.log)"; fi; '
            'whole "$a/$v" || fail "the counterpart venv is not whole (see $a/venv.log)"; '
            f'{_SWITCH_VENV}fi; '
            # the node program only once its venv is whole and in use, and checked where it is
            'is "$d/counterpart.py" $h || put "$d/counterpart.py" 600 < "$f"; '
            'is "$d/counterpart.py" $h || fail "counterpart.py not written"; '
            f'is "$d/{NODE_PYTHON}" {_sha(launcher)} || printf %s {shlex.quote(_NODE_PYTHON)} '
            f'| put "$d/{NODE_PYTHON}" 700 || fail "{NODE_PYTHON} not written"; '
            f'printf %s {shlex.quote(json.dumps(cfg, sort_keys=True))} | put "$d/counterpart.json" 600 '
            '|| fail "counterpart.json not written"; '
            f'{PRUNE}echo HPCB_CP_READY')


def home_ready(rel: str, tag: str) -> dict[str, bool]:
    """On a facility endpoint's block (a function task, sent as its source: self-contained): whether the facility
    home's node program venv for THIS node's architecture is whole AND built for this build —
    ~/`rel`/<uname -m>/venv/.ready, which install_cmd writes last, holds `tag` (the server's `venv_tag()`; any other
    marker is a venv the next install builds again), and its python is there (install_cmd's `whole`). CHECKED ONLY:
    nothing is written, nothing built, so a block too small to build it may ask (the stewards' check-only lay-down)."""
    import os

    venv = os.path.join(os.path.expanduser("~"), rel, os.uname().machine, "venv")
    try:
        with open(os.path.join(venv, ".ready")) as fh:
            marked = bool(tag) and fh.read().strip() == tag
    except OSError:
        return {"ready": False}
    return {"ready": marked and os.access(os.path.join(venv, "bin", "python"), os.X_OK)}


async def write_credential(app: AppCtx, tok: str, expires_at: float | None = None) -> float | None:
    """The exchange token into the node program's 0600 file (`credential`, in a 0700 directory), by a FUNCTION task
    on the login shape: never in a shell's text (another user's `ps` on the login node would show it). The function
    (counterpart.write_secret) goes as its source (`runner.submit_function`), the secret as its argument: the endpoint
    has no hpc_bridge, and Python 3.14's dill cannot pickle code. Its expiry, when known, and whose it is
    (exchange.token_owner) go with it: one in place that expires later is kept. Returns until when the credential now
    in the home is good (`good_until`; None: not known)."""
    from . import counterpart, exchange, warmth

    runner = warmth._runner_for(app, "login")
    fut = runner.submit_function(counterpart.write_secret, f"{COUNTERPART_DIR}/credential", tok, expires_at,
                                 await exchange.token_owner(app))
    return good_until(await asyncio.to_thread(fut.result, 120), expires_at)


def good_until(answer: Any, sent: float | None) -> float | None:
    """The expiry of the credential in the facility home after a write of one that expires at `sent`, by the writer's
    `answer` (counterpart.write_secret's or lay_down's): the one it kept in place instead (`kept`), else the one
    sent."""
    if isinstance(answer, dict) and answer.get("kept"):
        return float(answer["expires"])
    return sent


# ---- what the server sends a node to run ----------------------------------------------------------------------------

def shell_command(command: str, session: session_shell.Session,
                  env: envs.Activation | None = None) -> tuple[str, str]:
    """`command` as a node program's `run` takes it with `wrapped`: in run_shell's own wrapper (`session_shell.wrap`)
    and the session's env (`envs.activation_sh`), so its session is run_shell's — the same id under the same root
    (`<scratch>/sessions/<id>`) is one shell on either transport. With it the nonce by which `envs.refusal` knows the
    env's refusal of this command.

    Two of run_shell's extras are left out, as the node has its own: no result key (a node answers a command's status
    and output itself, by its ticket or its `request`), and no wrong-block guard (a node program's id names one node of
    one job). A session is reset by run_shell's own command (`session_shell.reset_command`): the node's `reset` action
    kills a wrapped session's commands and leaves its state."""
    nonce = secrets.token_hex(8)
    return session_shell.wrap(command, session, env_sh=envs.activation_sh(env, nonce) if env else None), nonce


# ---- a command's full output, back from the node ---------------------------------------------------------------------

class ResultUnread(Exception):
    """A command's result file not read: `why` is the errno's name the node program or the login node met (a full
    disk: ENOSPC), the node's `outside` or `exists` (counterpart.keep_output), `size`: the answer's size is none a node
    program keeps, or `differs`: what is there is not what the node wrote."""

    def __init__(self, path: str, why: str) -> None:
        super().__init__(f"the result file {path} could not be read: {why}")
        self.path, self.why = path, why


def result_file(path: str, size: int, sha256: str, wait_s: float) -> dict[str, str]:
    """On the login node (a function task, sent as its source: self-contained): the file at `path`, compressed, once it
    is the one of that `size` and `sha256`. Looked at again for `wait_s`: a shared filesystem may show a compute node's
    new file to this one a little later. Else its `error`."""
    import base64
    import errno
    import gzip
    import hashlib
    import os
    import time

    end = time.monotonic() + wait_s
    while True:
        try:
            with open(path, "rb") as fh:
                body = fh.read(size + 1)
            if len(body) == size and hashlib.sha256(body).hexdigest() == sha256:
                return {"gz": base64.b64encode(gzip.compress(body)).decode()}
            why = "differs"
        except OSError as exc:
            why = errno.errorcode.get(exc.errno or 0, type(exc).__name__)
        if time.monotonic() >= end:
            return {"error": why}
        time.sleep(1.0)
        try:
            os.listdir(os.path.dirname(path))   # makes an NFS client ask for the directory again
        except OSError:
            pass


async def read_result(app: AppCtx, kept: Mapping[str, Any]) -> str:
    """The text of a file a node program kept a command's output in, as its `poll` says it (`kept`: the answer's
    `result` or `stderr_result`; one marked `truncated` is the output's end), over the free login shape. One marked
    `open` is the output up to when the file was written: processes the command left in the background could still write
    more, which is in no file. ResultUnread where it was not kept, or is not there as the node said, or (nothing sent)
    where the size it says is not a whole number from 0 to RESULT_MAX_BYTES; or what the task raised, or a
    TimeoutError."""
    from . import counterpart, warmth

    path = str(kept["path"])
    if kept.get("error"):
        raise ResultUnread(path, str(kept["error"]))
    size = kept.get("size")   # a node's word, and `result_file` reads that much into the login node's memory
    if type(size) is not int or not 0 <= size <= counterpart.RESULT_MAX_BYTES:
        raise ResultUnread(path, "size")
    fut = warmth._runner_for(app, "login").submit_function(result_file, path, size, str(kept["sha256"]), RESULT_SEEN_S)
    got = await asyncio.to_thread(fut.result, RESULT_SEEN_S + RESULT_READ_S)
    if "gz" not in got:
        raise ResultUnread(path, str(got.get("error")))
    return gzip.decompress(base64.b64decode(got["gz"])).decode("utf-8", "replace")
