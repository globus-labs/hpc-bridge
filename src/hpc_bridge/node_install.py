"""The node program's install in the facility home: `~/.hpc-bridge/counterpart/` (vault `Modules/node_install.md`).

What it is: every mode that starts the node program (hpc_bridge.counterpart, one file run in a role) on a facility's
compute nodes lays it down here first. The directory is one per facility home, shared by every job there, so nothing
in it is a job's own: a job's settings are in its job script's command line. It holds:

    counterpart.py             the node program, as this package ships it
    counterpart.json           the exchange it reaches, and the facility's `node_proxy`
    credential                 the exchange credential (0600, written by a function task: never in a shell's text);
                               beside it its expiry (`.exp`), whose it is (`.for`), a writer's lock (`.lock`)
    node-python                what every launch starts the node program with: a small script that finds a Python
    <uname -m>/python          a link to a Python for nodes of that architecture whose system has none new enough
    staged/<sha256>-<name>     the files an install puts in place, as they were uploaded

The node program is one file of the standard library alone, so it needs a Python 3.10 or later and nothing else: no
package is installed and nothing is built. `node-python` takes the node's own system Python where that is new enough
(`SYSTEM_PYTHONS`), else the one the install recorded for the node's architecture, else it starts nothing and says why.

Two steps lay it down. The files go first, by a function task (counterpart.lay_down: its arguments are data, so their
size is bounded by no shell's argument limit), into `staged/`, each under its own sha256: two hpc-bridge versions
installing at once never cross files. Then the install's command (`install_cmd`), a few KB whatever the node program's
size, records a Python and puts the staged files in place, or answers HPCB_CP_NEEDS_FILES where they are not there.

Where the command runs (which login session, or a facility endpoint's compute node) and how a lost or slow install is
retried are the callers': hpc_bridge.swarm_sched's `install` and hpc_bridge.stewards' `_lay_down`.

It also composes what the server sends a node program to run (`shell_command`): the node program is one shipped file
that imports nothing of hpc_bridge, so whatever it runs or keeps by hpc-bridge's own rules is written here. And it
reads back the full output a node program kept in a file for a command that asked (`read_result`).
"""
from __future__ import annotations

import asyncio
import base64
import functools
import gzip
import hashlib
import json
import re
import secrets
import shlex
from collections.abc import Mapping
from pathlib import Path
from typing import Any

from . import envs, session_shell
from .context import AppCtx, facility_meta

COUNTERPART_DIR = ".hpc-bridge/counterpart"   # in the facility home
NODE_PYTHON = "node-python"   # in COUNTERPART_DIR: what every launch starts the node program with (`launcher`)
NO_PYTHON_EXIT = 78           # its exit status where it finds no Python for the node program on the node
UPLOAD_S = 60.0               # the longest an upload's answer is waited for
RESULT_SEEN_S = 30.0          # the login node looks this long for a result file a node says it wrote
RESULT_READ_S = 60.0          # …and its answer is waited for this much longer

# A node's own Pythons, in the order they are tried: as bash reads them, so the pattern is each version a system has
# beside its `python3` (RHEL 8's and 9's own are 3.6 and 3.9, often with a python3.11 or python3.12 package installed).
SYSTEM_PYTHONS = "/usr/bin/python3 /usr/bin/python3.[1-9][0-9] /usr/local/bin/python3"
FETCHED = "3.12"              # the Python an install has `uv` get where the machine has none new enough

# Whether a Python can run the node program: 3.10 or later, with `ssl` (its library loads here) and the packages of the
# standard library that a minimal system Python leaves out. Python 3.6 reads this too.
_CAN_RUN = ("import sys, _ssl, importlib.util as u; "
            'sys.exit(sys.version_info < (3, 10) or None in map(u.find_spec, ("asyncio", "http")))')


@functools.cache
def shipped() -> bytes:
    """The node program as the install writes it: hpc_bridge/counterpart.py, as it is. Read once: a node gets the
    program of the version that runs here, whatever an update has put in its place meanwhile."""
    from . import counterpart

    return Path(counterpart.__file__).read_bytes()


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
    body = shipped()
    return {f"{_sha(body)}-counterpart.py": gzip.compress(body, mtime=0)}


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


def launcher() -> str:
    """`node-python`: what every launch starts the node program with (`<home>/node-python counterpart.py --role …`), so
    its Python is chosen on the machine that runs it — a job's other nodes, reached by ssh, srun or mpiexec, included —
    and never on the one that installed it or wrote the job script. It tries, in this order, whether each runs the node
    program here (`_CAN_RUN`):
    1. the node's own system Python (`SYSTEM_PYTHONS`): on the node's own disk, so a wide job's start reads nothing
       more from the shared home;
    2. the one recorded in the facility home for this architecture (`<uname -m>/python`: `install_cmd`) — and last, for
       the jobs hpc-bridge 0.2.0 queued, the Python of the environment it built for this architecture (`_OLD_VENVS`);
    3. none: it starts nothing, says why and what to do, leaves the same as `refused.<host>.<node>.json` in the job's
       directory (its `--dir` argument; `refusal` reads it) and exits NO_PYTHON_EXIT. `node` is its `--node`: two nodes
       of a job on one host each leave their own; a launch that names none leaves `refused.<host>.json`, its `node`
       null. The record is renamed into place, so never read half written.
    It is bash's: where /bin/sh is dash, the functions a job's setup exported would not reach its commands. The Python
    takes its place (`exec`: the same process, so the node program is still the launcher's direct child), with `-I -S`:
    what a module or a user's own site directory puts on Python's path never reaches it. Its own names begin with
    `hpcb_`: a plain `d` that the user exported would reach their commands changed."""
    return f'''#!/bin/bash
hpcb_d=${{0%/*}}; hpcb_m=$(uname -m)
for hpcb_p in {SYSTEM_PYTHONS} "$hpcb_d/$hpcb_m/python" "$hpcb_d/$hpcb_m/venv/bin/python"; do
  [ -x "$hpcb_p" ] && "$hpcb_p" -I -S -c '{_CAN_RUN}' 2>/dev/null && exec "$hpcb_p" -I -S "$@"
done
h=$(uname -n); j=; i=
echo "hpc-bridge on $h: no Python 3.10 or later here to run the node program: none of the system's, and none that runs \
at $hpcb_d/$hpcb_m/python. Nothing was started. Use nodes that have one, or put one in the facility home (uv python \
install {FETCHED}, on a login node that is $hpcb_m): hpc-bridge's next install records it there." >&2
while [ $# -gt 1 ]; do
  case "$1" in --dir) j=$2;; --node) i=$2;; esac
  shift
done
f=refused.$h${{i:+.$i}}
[ -z "$j" ] || {{ printf '{{"refused": "no_python", "host": "%s", "machine": "%s", "node": %s}}\\n' \\
  "$h" "$hpcb_m" "${{i:-null}}" > "$j/.$f.$$" && mv -f "$j/.$f.$$" "$j/$f.json"; }}
exit {NO_PYTHON_EXIT}
'''


def refusal(record: Any) -> str | None:
    """What a record that `node-python` left (`launcher`) says, in words. None for anything else: the file is data,
    whoever wrote it, so only plain names of it are repeated."""
    if not isinstance(record, dict) or record.get("refused") != "no_python":
        return None
    host, machine = str(record.get("host")), str(record.get("machine"))
    if not all(re.fullmatch(r"[\w.-]{1,64}", x) for x in (host, machine)):
        return None
    return (f"{host} has no Python 3.10 or later to run the node program: none of its system's, and none that runs at "
            f"~/{COUNTERPART_DIR}/{machine}/python. Ask for nodes that have one, or put one in the facility home "
            f"(`uv python install {FETCHED}` on a login node that is {machine}): hpc-bridge's next install records it "
            "there")


# The install command's own functions: `fail` ends it with a reason; `is` checks a file by its sha256 (GNU sha256sum,
# else BSD shasum); `put` writes its input to a file of a given mode, whole or not at all (a temporary file in staged/,
# the same filesystem, renamed into place).
_FUNCTIONS = ('fail() { echo "HPCB_CP_FAILED $*"; exit 0; }; '
              'is() { [ "$( (sha256sum "$1" 2>/dev/null || shasum -a 256 "$1" 2>/dev/null) | cut -c1-64)" = "$2" ]; }; '
              'put() { n=$(mktemp "$s/new.XXXXXX") && { cat > "$n" && chmod "$2" "$n" && mv -f "$n" "$1" '
              '|| { rm -f "$n"; false; }; }; }; ')


def _python_functions() -> str:
    """…and those that find a Python for the nodes. `runs`: whether one can run the node program, asked with an empty
    environment, since a launch has none of the install's (a module's library path, say). `record`: a link to it at
    <uname -m>/python, put in place only once it runs through the link. `managed`: one that `uv` keeps in the home,
    recorded: never the machine's own, which its nodes may not have (uv takes no UV_MANAGED_PYTHON or
    UV_NO_MANAGED_PYTHON of the user's beside that). `system`: this machine has one of its own.
    `fetch`: one more for `uv` to keep, with no command of it put on the user's PATH."""
    return (f"runs() {{ [ -x \"$1\" ] && env -i \"$1\" -I -S -c '{_CAN_RUN}'; }}; "
            'record() { [ -n "$1" ] && l="$a/python.new.$$" && rm -f "$l" && ln -s "$1" "$l" && '
            '{ runs "$l" && mv -f "$l" "$a/python" || { rm -f "$l"; false; }; }; }; '
            'managed() { [ -n "$u" ] && record "$(env -u UV_MANAGED_PYTHON -u UV_NO_MANAGED_PYTHON '
            'UV_PYTHON_PREFERENCE=only-managed "$u" python find --system ">=3.10")"; }; '
            f'system() {{ for p in {SYSTEM_PYTHONS}; do runs "$p" && return 0; done; false; }}; '
            f'fetch() {{ [ -n "$u" ] && UV_PYTHON_INSTALL_BIN=0 "$u" python install {FETCHED}; }}; ')


# The environments hpc-bridge 0.2.0 and earlier built for the node program (<uname -m>/venv, a link, and the venv-<id>
# beside it): a steward started under one still runs from it, and a job script queued then looks for it. So they are
# marked used whenever an install replaces another version's `node-python`, and pruned a week after that.
_OLD_VENVS = 'find "$d" -mindepth 2 -maxdepth 2 -type d -name "venv*"'

# What an install prunes last, after 7 days: a block steward's log and marker under jobs/<its job's id>
# (stewards.snippet); a job's request in its node's spool (nodes/<host>/agents/, counterpart.run_attach) that no node
# process ever served and dropped; a staged file not uploaded again since (an earlier version's, or what an upload or an
# install that died left); and `_OLD_VENVS`, with this architecture's link to one.
PRUNE = ('find "$d/jobs" -mindepth 1 -maxdepth 1 -mtime +7 -exec rm -rf {} + 2>/dev/null; '
         'find "$d/nodes" -path "*/agents/*.json" -mtime +7 -exec rm -f {} + 2>/dev/null; '
         'find "$s" -type f -mtime +7 -exec rm -f {} + 2>/dev/null; '
         f'{_OLD_VENVS} -mtime +7 -exec rm -rf {{}} + 2>/dev/null; '
         '[ -e "$a/venv" ] || rm -f "$a/venv"; ')


def install_cmd(cfg: dict[str, Any]) -> str:
    """One POSIX command that lays the node program down in the facility home, from the files `shipped_files` stages
    there: the directories (0700); a Python recorded for this machine's architecture, where one is needed or there;
    counterpart.py (written only when the one in place is not the shipped one); `node-python`, which every launch
    starts it with (`launcher`); and counterpart.json (`cfg`). Last, it prunes what is out of use (`PRUNE`).

    It answers one of:
    - HPCB_CP_READY, only once the counterpart.py in place hashes as the shipped one;
    - HPCB_CP_NEEDS_FILES, having changed nothing: the node program is not staged. The caller uploads it (`upload`) and
      sends the command again. A home that is ready needs none, so the usual install is this one small command;
    - HPCB_CP_FAILED and why. The node program in place stays as it was.

    The Python (`<uname -m>/python`, a link) is for the nodes whose own system has none new enough: SDSC Expanse's is
    3.6. One recorded that still runs is kept. Else the first of these: one the user's `uv` keeps in the home;
    `$HPCB_PY`, the worker's own interpreter, which counterpart.lay_down names on a facility endpoint's compute node —
    but a recorded one that does not run here is left where the system's does: it may be another cluster's that shares
    this home. With neither, this machine's system Python will do, and nothing is recorded; where it has none either,
    `uv` fetches one — directly, and when that fails and the facility names a `node_proxy`, once more through it, the
    proxy set for that alone. `uv` counts only if it runs here: one in the home may be another architecture's.

    One install at a time per facility home, where the machine has flock (util-linux). The second waits for the first
    — at most an install task's own ceiling, as envs' builds wait — then finds its work done. It may give way (the
    first is not always killed by then): every file is renamed into place whole, so neither harms the other."""
    cp, script = _sha(shipped()), launcher()
    fetch = "fetch"
    if cfg.get("proxy"):
        p = shlex.quote(str(cfg["proxy"]))
        fetch = f"{{ fetch || ( export https_proxy={p} http_proxy={p} HTTPS_PROXY={p} HTTP_PROXY={p}; fetch ); }}"
    return (f'umask 077; d="$HOME/{COUNTERPART_DIR}"; s="$d/staged"; m=$(uname -m); a="$d/$m"; {_FUNCTIONS}'
            f'{_python_functions()}'
            'mkdir -p "$s" "$a" && chmod 700 "$d" "$s" "$a" || fail "cannot create $a"; '
            f'exec 9>"$d/install.lock"; command -v flock >/dev/null 2>&1 && flock -w {_lock_s()} 9; '
            f'h={cp}; f="$s/$h-counterpart.py"; '
            # the file it will need, before it changes anything
            '{ is "$d/counterpart.py" $h || is "$f" $h; } || { echo HPCB_CP_NEEDS_FILES; exit 0; }; '
            # a Python for the nodes
            'u=; for x in uv "$HOME/.local/bin/uv"; do "$x" --version >/dev/null 2>&1 && u=$x && break; done; '
            f'{{ runs "$a/python" || managed || {{ [ -L "$a/python" ] && system; }} || record "${{HPCB_PY:-}}" || '
            f'system || {{ {fetch} && managed; }}; }} '
            '>"$a/python.log" 2>&1 || fail "no Python 3.10 or later for $m nodes: this machine has none, and '
            '$([ -n "$u" ] && echo "uv got none (see $a/python.log)" || echo "no uv that runs, to get one")"; '
            # the node program, checked where it is; then what starts it
            'is "$d/counterpart.py" $h || put "$d/counterpart.py" 600 < "$f"; '
            'is "$d/counterpart.py" $h || fail "counterpart.py not written"; '
            f'is "$d/{NODE_PYTHON}" {_sha(script.encode())} || {{ {_OLD_VENVS} -exec touch {{}} + 2>/dev/null; '
            f'printf %s {shlex.quote(script)} | put "$d/{NODE_PYTHON}" 700; }} || fail "{NODE_PYTHON} not written"; '
            f'printf %s {shlex.quote(json.dumps(cfg, sort_keys=True))} | put "$d/counterpart.json" 600 '
            '|| fail "counterpart.json not written"; '
            f'{PRUNE}echo HPCB_CP_READY')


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
