"""Provision a Globus Compute endpoint on a remote Slurm login node over SSH.

The facility-agnostic runtime (dispatch / session shell / cost) is unchanged;
everything machine-specific lives in a `MachineProfile` (data), so new HPC
systems are added as profiles rather than code. Anvil (Purdue/ACCESS) is the
first profile — its key-based SSH (no per-login MFA) makes the bootstrap the
easy case; OTP facilities will later route SSH through the credential broker.
"""
from __future__ import annotations

import asyncio
import base64
import ipaddress
import json
import re
import shlex
import sys
import tempfile
import time
from collections.abc import Collection, Mapping
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal

import yaml

# PRIVATE SDK path (globus-compute-sdk 4.x): a rename here breaks at IMPORT — i.e. the 'no hpc-bridge tools'
# boot failure. Re-check on every SDK bump (dependency audit 2026-09-03).
from globus_compute_sdk.sdk.auth.token_storage import (
    _get_storage_filepath,
    _resolve_namespace,
)

from .. import footprint as _footprint
from ..credentials import build_minimal_storage_db
from ..models import AllocationUnits, LoginFootprint, PartitionShape
from ..profile import Profile
from ..state import EndpointRecord, LoginNodeStore

if TYPE_CHECKING:
    from collections.abc import Callable

    from ..catalog.entry import CatalogEntry
from . import endpoint_venv
from .base import EndpointHandle, endpoint_metadata, said_end, step_error
from .endpoint_venv import (
    DEFAULT_REMOTE_VENV,
    managed_venv,
    migrate_env_setup,
    safe_base,
    shell_path,
    spelled_as_default,
    venv_in,
    with_user,
)

# A Globus endpoint UUID — scopes the per-UEP pidfile-cleanup glob to one endpoint, and refuses to
# build a remote glob from anything that isn't a plain UUID.
_UUID_RE = re.compile(r"^[0-9a-fA-F-]{36}$")

# ---------------------------------------------------------------- SSH transport


_SAFE_NAME = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$")  # endpoint names spliced into remote shell paths


class RemoteTokenStoreExists(RuntimeError):
    """The login node already holds a Globus token store WITH tokens in it, yet `globus-compute-endpoint whoami` failed
    there. hpc-bridge will not replace (and later delete) a credential it did not create (review 2026-09-05 #5)."""


# Exit 0 when the SQLite token store at argv[1] holds NO tokens — the empty store `globus-compute-endpoint whoami`
# itself creates when nobody has logged in; 1 when it holds tokens or cannot be read (a missing table, a lock, not
# SQLite); 3 when this interpreter has no sqlite3, so the caller tries the next one. Opened read-only, the path
# URI-escaped. No `$` or double quotes: the check-and-write passes it to python inside double quotes.
_EMPTY_STORE_PY = ("import sys,importlib.util,urllib.parse; "
                   "importlib.util.find_spec('_sqlite3') is None and sys.exit(3); import sqlite3; "
                   "c=sqlite3.connect('file:'+urllib.parse.quote(sys.argv[1])+'?mode=ro',uri=True); "
                   "sys.exit(0 if c.execute('select count(*) from token_storage').fetchone()[0]==0 else 1)")
_PY_SENTINEL = "HPCB_PY="


@dataclass(frozen=True)
class SshTarget:
    host: str
    # user/key_path optional: when None, defer to the user's ~/.ssh/config (User/IdentityFile), which
    # OpenSSH reads live — so access needs no boot-env var the already-running server can't see.
    user: str | None = None
    key_path: str | None = None
    connect_timeout: int = 20
    # When set, multiplex every connection over one ControlMaster socket under this (0700) dir, so
    # the whole bootstrap+discovery authenticates ONCE instead of per-call — the MFA-once win, and
    # what makes a multi-command discovery sweep cheap. None ⇒ no multiplexing (argv unchanged).
    control_dir: str | None = None
    control_persist: int = 60
    # After a login-node PIN (rebind to the FQDN the manager landed on) the host key is verified against
    # the name the USER trusted — the alias they connected to — via OpenSSH's HostKeyAlias. A pin can then
    # never redirect the bearer credential to a machine whose key differs from the alias's (review A10).
    host_key_alias: str | None = None
    # After a pin: the ssh-config Host the user named. ssh still connects to IT, with only HostName overridden to
    # `host` — so the alias's Port, User, ProxyJump/ProxyCommand and IdentityFile all still apply (2026-11-03: a pin
    # that replaced the destination lost a port-forward's Port 2222). None when unpinned (`host` is the alias).
    ssh_alias: str | None = None
    # The HostName the client's ssh config resolves the alias to (`ssh -G`, read when the facility was bound:
    # binding._slurm_facility), kept so nothing has to run ssh again to know it — a bug report scrubs it as a host the
    # session knows (issue_report). None: not read (an env-set user, a test).
    ssh_hostname: str | None = None

    def __post_init__(self) -> None:
        # Defence in depth behind the model validators: never let a "-…" or whitespace host reach argv.
        for h in [self.host or "", *([self.ssh_alias] if self.ssh_alias is not None else [])]:
            if h.startswith("-") or any(ch.isspace() for ch in h) or not h:
                raise ValueError(f"invalid ssh host {h!r}")

    def _pinned(self) -> bool:
        return bool(self.ssh_alias) and self.ssh_alias != self.host

    def _hostname_opts(self) -> list[str]:
        """A pinned target overrides the alias's HostName, and nothing else."""
        return ["-o", f"HostName={self.host}"] if self._pinned() else []

    def _control_path(self) -> str:
        # %C hashes localhost/HostName/port/user/ProxyJump: short (fits macOS' ~104-char socket-path limit) and
        # auto-distinct after `rebind` overrides HostName, so the alias master and the pinned-node master land on
        # separate sockets with no bookkeeping.
        return f"{self.control_dir}/%C"

    def argv(self, remote_cmd: str) -> list[str]:
        # Never-prompt (BatchMode fails fast instead of hanging on a password/MFA prompt). With an
        # explicit key we pin it (IdentitiesOnly); with none we DEFER to ~/.ssh/config's IdentityFile.
        # A pre-opened master (e.g. one Duo on an MFA facility) is reused regardless of BatchMode;
        # ControlMaster=auto opens one non-interactively on a key host.
        opts = ["ssh"]
        if self.key_path:
            opts += ["-i", self.key_path, "-o", "IdentitiesOnly=yes"]
        # Host keys: hpc-bridge trusts exactly what YOUR ssh trusts. No StrictHostKeyChecking override —
        # OpenSSH's default (ask) refuses an unknown host under BatchMode, and any relaxation you made in
        # ~/.ssh/config applies. `accept-new` used to accept an attacker-chosen registry/details= host and
        # ship the seeded Globus tokens to it (security review 2026-09-04, A1/B-06/C-1).
        opts += [
            "-o", "BatchMode=yes",
            "-o", f"ConnectTimeout={self.connect_timeout}",
        ]
        if self.host_key_alias:
            opts += ["-o", f"HostKeyAlias={self.host_key_alias}"]
        if self.control_dir:
            opts += [
                "-o", "ControlMaster=auto",
                "-o", f"ControlPath={self._control_path()}",
                "-o", f"ControlPersist={self.control_persist}",
            ]
        opts += self._hostname_opts()
        opts += ["--", self._destination(), remote_cmd]  # `--`: the destination can never be read as an option
        return opts

    def _destination(self) -> str:
        dest = self.ssh_alias if self._pinned() and self.ssh_alias else self.host  # a pin keeps the alias
        return f"{self.user}@{dest}" if self.user else dest

    def control_argv(self, request: str) -> list[str]:
        """argv for an `ssh -O <request>` control command (e.g. 'exit', 'check') against this
        target's master socket. Only meaningful when control_dir is set. The same destination and HostName
        as `argv()`, so `%C` names the same socket."""
        return [
            "ssh", "-O", request,
            "-o", f"ControlPath={self._control_path()}",
            *self._hostname_opts(),
            "--", self._destination(),
        ]

    def _config_argv(self, config: str | None = None) -> list[str]:
        """`ssh -G` for this target as `argv()` would connect — the user's config as it is (a ProxyJump, the Port, the
        User all enter `%C`), or `config` (`-F`: a test's own file), plus our ControlPath and HostName override. It
        opens no connection, but it EVALUATES that config like every other ssh hpc-bridge runs — a `Match exec` there
        runs."""
        opts = ["ssh", "-G", *(["-F", config] if config else []), *(["-i", self.key_path] if self.key_path else []),
                "-o", f"ControlPath={self._control_path()}", *self._hostname_opts()]
        return [*opts, "--", self._destination()]

    def resolved_control_path(self, timeout: float = 10.0, *, config: str | None = None) -> str | None:
        """The literal socket path `argv()` would use (`ssh -G` prints `controlpath` with `%C` expanded), worked out
        BEFORE any override — `%C` hashes the ProxyJump too, so a path worked out with `ProxyCommand=false` would name
        another socket (OpenSSH 10.5, review round 1 of the loaded-login fix). `config`: an ssh config file in place of
        the user's (tests). None with multiplexing off or when ssh cannot say. Blocks up to `timeout`: call it off the
        loop."""
        import subprocess

        if not self.control_dir:
            return None
        try:
            out = subprocess.run(self._config_argv(config), stdin=subprocess.DEVNULL, capture_output=True, text=True,
                                 timeout=timeout, check=False).stdout
        except Exception:  # noqa: BLE001 - no ssh, a slow config: nothing known
            return None
        for line in out.splitlines():
            key, _, value = line.strip().partition(" ")
            value = value.strip()
            if key.lower() == "controlpath" and value and value.lower() != "none" and "%" not in value:
                return value
        return None

    def mux_argv(self, socket: str, remote_cmd: str | None = None) -> list[str]:
        """argv that reaches the login node ONLY through the master already listening at `socket` (a literal path:
        `resolved_control_path`) — `-O check` when `remote_cmd` is None: no config read (`-F /dev/null`), BatchMode,
        ControlMaster=no, and ProxyCommand=false, so a socket that is gone, or a master that refuses another session
        (MaxSessions), ends at once ("Connection closed", 255) with no connection anywhere — never a fresh login, never
        a jump host's prompt (review round 1, A). Refused without a socket: it never builds a plain ssh (G)."""
        if not socket:
            raise ValueError("a run over an open master needs that master's socket path")
        opts = ["ssh", "-F", "/dev/null", *(["-O", "check"] if remote_cmd is None else []),
                "-o", "BatchMode=yes", "-o", "ControlMaster=no", "-o", f"ControlPath={socket}",
                "-o", "ProxyCommand=false", "--", self._destination()]
        return opts if remote_cmd is None else [*opts, remote_cmd]

    def mux_alive(self, socket: str, timeout: float = 10.0) -> bool:
        """A master answers at the literal `socket` (`ssh -O check` on it alone: nothing is sent to the login node).
        Blocks up to `timeout`: call it off the loop."""
        import subprocess

        try:
            return subprocess.run(self.mux_argv(socket), stdin=subprocess.DEVNULL, capture_output=True,
                                  timeout=timeout, check=False).returncode == 0
        except Exception:  # noqa: BLE001 - no ssh, a slow master: none known
            return False

    def master_alive(self) -> bool:
        """Is a shared connection (ControlMaster) already open for this target? `ssh -O check` against its socket: never
        a new login. False with multiplexing off, or when ssh cannot say. Blocks up to 10 s: call it off the loop."""
        import subprocess

        if not self.control_dir:
            return False
        try:
            return subprocess.run(self.control_argv("check"), stdin=subprocess.DEVNULL, capture_output=True,
                                  timeout=10, check=False).returncode == 0
        except Exception:  # noqa: BLE001 - no ssh, a slow master: no master known
            return False

    def preauth_argv(self, command: str | None = None) -> list[str]:
        """argv that opens a ControlMaster INTERACTIVELY (no BatchMode, so ssh prompts) on the same `%C`
        ControlPath `argv()` uses, so `ControlMaster=auto` joins it. Requires `control_dir`. With `command`, ssh runs it
        over the master already open, if there is one, else opens one and leaves it open behind it (`uname -n`: which
        login node hpc-bridge's connection reaches)."""
        opts = ["ssh", *(["-fN", "-o", "ControlMaster=yes"] if command is None else ["-o", "ControlMaster=auto"]),
                "-o", f"ControlPath={self._control_path()}", "-o", "ControlPersist=1h"]
        if self.host_key_alias:  # a pinned login node: verify against the alias the user trusted (live 2026-09-04:
            opts += ["-o", f"HostKeyAlias={self.host_key_alias}"]  # without it the pin's name is an UNKNOWN host)
        if self.key_path:
            opts += ["-i", self.key_path]
        # run in the USER's terminal: the alias they named (its Port, ProxyJump…), a pin only as its HostName
        opts += [*self._hostname_opts(), "--", self._destination()]
        return opts + ([command] if command is not None else [])

    def preauth_command(self, command: str | None = None) -> str:
        """The command the USER runs in THEIR OWN terminal to open a ControlMaster interactively —
        entering any password + approving MFA/Duo **once**. hpc-bridge's BatchMode calls then
        multiplex over it, so the secret never reaches hpc-bridge or the agent. Same argv as
        `preauth_argv`, quoted for a shell (A4)."""
        # pasted into the user's shell: every token quoted
        return " ".join(shlex.quote(o) for o in self.preauth_argv(command))


# Teardown SSH ops (gce stop, squeue, scancel) hit a possibly-loaded login node with *fresh*
# connections; bound them tighter than the 120s default so stop_endpoint releases the allocation
# promptly instead of dragging on a slow sshd.
_TEARDOWN_SSH_S = 30.0
# Bootstrap steps run `env_setup` first, and on a FIRST connect that is the toolchain install (uv + the
# endpoint stack into the user's home — several minutes on a slow home filesystem: Expanse took >120 s and
# the default ssh timeout killed the ssh while the install kept going on the login node, live 2026-09-04).
_BOOTSTRAP_SSH_S = 900.0


_SSH_SEEN: dict[str, dict[str, str]] = {}   # the last `ssh -G` answer per host (ssh_config_seen)


def _ssh_config(host: str) -> dict[str, str]:
    """The client's effective ssh config for `host` — `ssh -G`, read locally, no connection: lower-case keys, the first
    value of each. {} when ssh is unavailable or refuses the name. The answer is also kept (`ssh_config_seen`), so a
    reader that only needs what binding already read runs nothing."""
    import subprocess

    try:
        out = subprocess.run(["ssh", "-G", "--", host], stdin=subprocess.DEVNULL, capture_output=True, text=True,
                             timeout=10, check=False).stdout
    except Exception:  # noqa: BLE001 - no ssh binary / odd host -> no config known
        _SSH_SEEN[host] = {}   # an answer too: kept, so no one runs it again
        return {}
    conf: dict[str, str] = {}
    for line in out.splitlines():
        k, _, v = line.strip().partition(" ")
        if k and v.strip():
            conf.setdefault(k.lower(), v.strip())
    _SSH_SEEN[host] = conf
    return conf


def ssh_config_seen(host: str) -> dict[str, str] | None:
    """What the last `ssh -G` for `host` answered in this process — {} when it answered nothing, None when none ran:
    never runs ssh."""
    seen = _SSH_SEEN.get(host)
    return None if seen is None else dict(seen)


@dataclass(frozen=True)
class SshRoute:
    """How the CLIENT's ssh reaches an alias (`ssh -G`): the host and port it connects to, and any proxy in between.
    Every probe and every pin decision reads this, never a default port (2026-11-03: a port-forward on 2222)."""

    hostname: str
    port: int = 22
    proxyjump: str | None = None
    proxycommand: str | None = None
    host_key_alias: str | None = None   # the alias's own HostKeyAlias, when its config sets one

    @property
    def proxied(self) -> bool:
        """Reached through a bastion or a command: no TCP probe from here says what the far side reaches."""
        return bool(self.proxyjump or self.proxycommand)

    @property
    def follows_hostname(self) -> bool:
        """Does a HostName override still steer this route? A ProxyCommand only when it reads `%h`: one that names its
        own target goes there whatever HostName says, and a pin would be a pin in name only."""
        return self.proxycommand is None or "%h" in self.proxycommand

    @property
    def known_hosts_name(self) -> str:
        """The name known_hosts keeps the alias's host key under — what a pin verifies against (HostKeyAlias): the
        alias's own HostKeyAlias, else its HostName, as `[HostName]:port` off port 22 (OpenSSH's own key)."""
        if self.host_key_alias:
            return self.host_key_alias
        return self.hostname if self.port == 22 else f"[{self.hostname}]:{self.port}"


def _ssh_route(alias: str | None) -> SshRoute:
    """The alias's route as the client's ssh resolves it (`_ssh_config`). With no ssh config known, the name itself on
    port 22 — what ssh would do."""
    conf = _ssh_config(alias) if alias else {}

    def opt(key: str) -> str | None:
        v = conf.get(key)
        return None if v is None or v.lower() == "none" else v

    try:
        port = int(conf.get("port", "22"))
    except ValueError:
        port = 22
    return SshRoute(hostname=conf.get("hostname") or alias or "", port=port, proxyjump=opt("proxyjump"),
                    proxycommand=opt("proxycommand"), host_key_alias=opt("hostkeyalias"))


def _tcp_answers(host: str, port: int, timeout_s: float = 3.0) -> bool:
    """Does (host, port) take a TCP connection FROM HERE? No default port: callers pass the alias's own (`SshRoute`)."""
    import socket

    try:
        with socket.create_connection((host, port), timeout=timeout_s):
            return True
    except OSError:
        return False


def _alias_answers(route: SshRoute) -> bool | None:
    """Does the alias's own host answer from here, on its own port? None through a proxy: no TCP probe reaches past a
    bastion or a ProxyCommand, so nothing here can tell the client's outage from the far side's."""
    if route.proxied or not route.hostname:
        return None
    return _tcp_answers(route.hostname, route.port)


def _is_pinned(target: Any) -> bool:
    """Is `target` a login-node pin: the alias with its HostName overridden (`SshTarget.ssh_alias`)?"""
    alias = getattr(target, "ssh_alias", None)
    return bool(alias) and alias != getattr(target, "host", None)


def same_login(kept: Any, target: Any) -> bool:
    """`kept` is the same sign-in to the same facility as `target`: the same ssh alias (`ssh_alias`, else the host),
    user and ControlMaster socket directory — a connection the user opened for that alias (to a pinned login node of it
    included), never another facility's or another user's. [[connect]] `_ride_pinned_master` and
    `SlurmFacility.open_master` ride only such a one."""
    def alias(t: Any) -> str:
        return str(getattr(t, "ssh_alias", None) or getattr(t, "host", None) or "")

    return (kept is not None and target is not None and bool(alias(target)) and alias(kept) == alias(target)
            and getattr(kept, "user", None) == getattr(target, "user", None)
            and getattr(kept, "control_dir", None) == getattr(target, "control_dir", None))


# base64 characters per word of the command: BSD csh (Ubuntu's /bin/csh) refuses a word over about 8 KB, "Word too long"
_B64_WORD = 1000


def remote_bash(script: str, *, login: bool = False) -> str:
    """The command that runs bash `script` on the remote host, whatever the user's login shell. sshd hands the command
    to that shell (`$SHELL -c "<command>"`), and tcsh/csh refuse a newline inside single quotes and expand `!` even
    there; so the script travels as one line of base64, which every shell (sh, bash, zsh, tcsh, csh, fish) passes on
    untouched, and bash decodes it. The base64 goes as bash's arguments, `_B64_WORD` characters each, so no word nears
    a shell's limit; `set --` then clears them, and the script sees no arguments, as before. A decode that fails (no
    `base64`, one that refuses `-d`) fails the command with its own words on stderr, never runs an empty script as a
    success. `login`: a login bash (`bash -l`: the site's profile, its modules and PATH)."""
    encoded = base64.b64encode(script.encode()).decode("ascii")
    words = " ".join(encoded[i:i + _B64_WORD] for i in range(0, len(encoded), _B64_WORD))
    return (f"bash -{'l' if login else ''}c '__hpcb_s=$(printf %s \"$@\" | base64 -d) && set -- && "
            f"eval \"$__hpcb_s\"' bash {words}").rstrip()


async def ssh_exec(
    target: SshTarget, script: str, *, login: bool = False, stdin: str | None = None, timeout: float = 120.0
) -> tuple[int, str, str]:
    """Run the bash `script` on the remote host over SSH (`remote_bash`: in a login bash with `login`); returns (rc,
    stdout, stderr). rc 255 is ssh itself failing. `stdin` reaches the script.

    With no payload ssh gets /dev/null, never the server's own stdin: that is the MCP channel. An ssh that
    inherited it (2026-10-15, a teardown_endpoint re-call during a background teardown) either read the agent's
    next request itself, so the call never arrived, or set the shared pipe non-blocking, so the server's next read
    came back empty and its stdio loop ended as if the client had gone."""
    return await _run_ssh(target.argv(remote_bash(script, login=login)), stdin=stdin, timeout=timeout)


async def mux_exec(target: SshTarget, socket: str, script: str, *, timeout: float) -> tuple[int, str, str]:
    """Run the bash `script` in a login bash on the login node ONLY through the master listening at `socket`
    (`SshTarget.mux_argv`); (rc, stdout, stderr), rc 255 when ssh itself failed — a socket gone ends there, with
    nothing sent anywhere."""
    return await _run_ssh(target.mux_argv(socket, remote_bash(script, login=True)), stdin=None, timeout=timeout)


async def _run_ssh(argv: list[str], *, stdin: str | None, timeout: float) -> tuple[int, str, str]:
    """One ssh child: `argv`, its stdin `stdin` or /dev/null (never the server's own), bounded by `timeout` (a child
    still running then is killed and reaped)."""
    proc = await asyncio.create_subprocess_exec(
        *argv,
        stdin=asyncio.subprocess.PIPE if stdin is not None else asyncio.subprocess.DEVNULL,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    payload = stdin.encode() if stdin is not None else None
    try:
        out, err = await asyncio.wait_for(proc.communicate(payload), timeout)
    except BaseException:
        # ssh child still running; kill + reap it so we don't leak the process and its 3 pipe
        # FDs (bites when a *connected* session wedges mid-command past `timeout`). Then re-raise.
        if proc.returncode is None:
            proc.kill()
            try:
                await proc.wait()
            except Exception:  # noqa: BLE001 - best-effort reap
                pass
        raise
    return proc.returncode or 0, out.decode(errors="replace"), err.decode(errors="replace")


_INTERACTIVE_AUTH_METHODS = ("password", "keyboard-interactive")


def is_interactive_auth_failure(rc: int, stderr: str) -> bool:
    """True when a BatchMode SSH was DENIED but the server offers an interactive method
    (password / keyboard-interactive) — i.e. a one-time interactive pre-auth in the user's own
    terminal would succeed. Distinguishes "needs a password/MFA" from "host down" or "bad key with
    no interactive fallback" (`Permission denied (publickey)` alone → False)."""
    s = (stderr or "").lower()
    denied = "permission denied" in s or "authentication failed" in s
    offers_interactive = any(m in s for m in _INTERACTIVE_AUTH_METHODS)
    return rc != 0 and denied and offers_interactive


def _denied_methods(stderr: str) -> set[str]:
    """The method list in sshd's `Permission denied (a,b,c)` — the methods STILL required. OpenSSH drops a method
    from this list once it has succeeded, so a key that was accepted no longer appears."""
    import re as _re

    m = _re.search(r"permission denied \(([^)]*)\)", (stderr or "").lower())
    return {x.strip() for x in m.group(1).split(",")} if m else set()


def key_accepted_second_factor_pending(stderr: str) -> bool:
    """The first factor PASSED and only an interactive second factor remains: the denial still lists
    `keyboard-interactive` but no longer lists `publickey` (Expanse: `(gssapi-with-mic,keyboard-interactive,
    hostbased)`). A stranger whose key was refused sees `publickey` still listed (Anvil: `(publickey,…,
    keyboard-interactive,…)`) — that is NO SSH ACCESS, not a handoff, even though the site offers 2FA."""
    methods = _denied_methods(stderr)
    return bool(methods) and "keyboard-interactive" in methods and "publickey" not in methods


def offers_one_time_code(stderr: str) -> bool:
    """A one-time code (TOTP / Duo passcode) would complete this login — the key was accepted and the remaining
    method is keyboard-interactive, the channel such prompts arrive on. Passwords never enter the session."""
    return key_accepted_second_factor_pending(stderr)


async def online_endpoint_named(name: str, client_factory, skip: Collection[str] = ()) -> tuple[str | None, str | None]:
    """(the id of an endpoint OWNED by this identity named `name` that the web service lists online, else None; the web
    or login error that kept the service from saying, else None). NO SSH. For `SlurmFacility.find_online_endpoint`, and
    for a caller with no facility yet (a new laptop's first connect: no config, connect._probe_through_endpoint).
    "online" is the manager's heartbeat as the service last saw it — a ghost reads online too (#37): the caller's check
    of a login worker decides, and the ids in `skip` (ghosts found already) are passed over. The error is returned,
    never swallowed: the caller says why it probes over SSH (review round 1) — but only when no registration of the name
    is online: one whose status could not be read does not hide the next (review round 2). The SDK Client is built in a
    worker thread: its constructor opens the token store and checks the service's version over HTTPS."""
    from ..login import LoginNeededError

    try:
        client = await asyncio.to_thread(client_factory)
        endpoints = await asyncio.to_thread(client.get_endpoints, "owner")
    except LoginNeededError:
        raise   # no login stored: never an SSH bootstrap or probe in its place — the caller asks for a login
    except Exception as exc:  # noqa: BLE001 - web/auth failure -> said by the caller, which probes over SSH
        return None, f"{type(exc).__name__}: {' '.join(str(exc).split())[:200]}"
    error = None
    for ep in endpoints or []:
        ep_name = ep.get("name") or ep.get("display_name")
        ep_id = ep.get("uuid") or ep.get("endpoint_uuid") or ep.get("id")
        if ep_name != name or not ep_id or ep_id in skip:
            continue
        try:
            status = await asyncio.to_thread(client.get_endpoint_status, ep_id)
        except Exception as exc:  # noqa: BLE001 - this one unreadable: the others are read; said if none is online
            error = error or f"{type(exc).__name__}: {' '.join(str(exc).split())[:200]}"
            continue
        if (status or {}).get("status") == "online":
            return str(ep_id), None
    return None, error


class NeedsPreauth(Exception):
    """An SSH op needs a one-time interactive pre-auth (password/MFA). Carries the target so a caller can
    surface the user's pre-open command (`preauth_command`), and `otp_ok`: whether a one-time CODE would
    do (keyboard-interactive offered) — the in-session `complete_preauth(code)` path (2026-09-04)."""

    def __init__(self, target: SshTarget, otp_ok: bool = False) -> None:
        self.target = target
        self.otp_ok = otp_ok
        super().__init__(f"{target.host} needs interactive pre-authentication (password/MFA)")


_INTERNAL_HOST_SUFFIXES = (".local", ".internal", ".localdomain")
# Management-/out-of-band-plane LABELS that mark a `hostname -f` as an internal name not reachable via
# the alias's external path — matched as whole dot-labels (not substrings), so a legit host like
# `cms.example.edu` or `mgmtnode` isn't caught. ALCF Aurora's `hostname -f` is
# `aurora-uan-0009.hostmgmt.cm.aurora.alcf.anl.gov` (seen live) — the routable per-UAN name drops the
# `hostmgmt.cm` infix, so pinning the raw FQDN breaks teardown/reconnect. Dropping is always SAFE (we
# fall back to the alias, which the user pins to a specific node in ~/.ssh/config), so we err toward it.
_INTERNAL_HOST_LABELS = frozenset({"hostmgmt", "cm", "mgmt", "ipmi", "bmc"})


def _resolves_from_here(host: str) -> bool:
    """Does the client's own resolver know `host`? (An internal login-node name that passes the suffix heuristics —
    a `.int.` domain, a bare site FQDN not published outside — is still useless as a pin.)"""
    import socket

    try:
        socket.getaddrinfo(host, None, proto=socket.IPPROTO_TCP)
        return True
    except OSError:
        return False


def _is_address(s: str) -> bool:
    try:
        ipaddress.ip_address(s.strip())
    except ValueError:
        return False
    return True


def _routable_pin(host: str | None, addr: str | None = None, *, route: SshRoute, resolves=None,
                  answers=None) -> str | None:
    """The reconnect pin for the login node the manager landed on, or None (keep the alias). THE one gate between what
    the FACILITY says about itself — `hostname -f`, `$SSH_CONNECTION`'s server field, a recorded pin — and an ssh
    command: a candidate is pinned only if the CLIENT reaches it on the alias's own path (`route`, from `ssh -G`), and
    is then used only as a HostName override on the alias (`SshTarget.ssh_alias`), so its Port, User, ProxyJump and
    IdentityFile still apply. `tests/test_login_pin_nat.py` holds every other path to this one (the vantage rule).

    The node's FQDN first: internal-suffix (`.local`/`.internal`/`.localdomain`), single-label and management-plane
    (`hostmgmt`/`cm`/`mgmt`/…) names are dropped outright — Midway's `beagle3-tbd1.rcc.local`, Aurora's
    `aurora-uan-0009.hostmgmt.cm.aurora.alcf.anl.gov` (both seen live). On a direct route any other name must resolve
    from here (`resolves`) AND take a TCP connection on the alias's port (`answers`, both injectable). Then the ADDRESS
    the bootstrap connection reached — the node's own view, which is NOT routable by construction: behind NAT, a
    port-forward, a bastion or a VIP it is an internal address (172.20.0.7, a Docker port-forward on 2222: live
    2026-11-03), so it too must answer on the alias's port. Through a proxy (ProxyJump, or a ProxyCommand that reads
    `%h`) no probe from here means anything: a name is pinned as a HostName override the proxy resolves, an address
    never; a ProxyCommand that ignores `%h` gets no pin at all. The host KEY is still checked against the alias the
    user trusted (HostKeyAlias), so no pin can redirect the credential."""
    check = resolves or _resolves_from_here
    reach = answers or _tcp_answers
    if route.proxied and not route.follows_hostname:
        return None
    if host and _is_address(host):   # a recorded pin may be an address: it is checked as one, never as a name
        host, addr = None, host
    if host:
        h = host.strip().rstrip(".")
        labels = {label.lower() for label in h.split(".")}
        if "." in h and not h.lower().endswith(_INTERNAL_HOST_SUFFIXES) and not (labels & _INTERNAL_HOST_LABELS) \
                and (route.proxied or (check(h) and reach(h, route.port))):
            return h
    if addr and not route.proxied:
        try:
            ip = ipaddress.ip_address(addr.strip())
        except ValueError:
            return None
        if not (ip.is_loopback or ip.is_link_local or ip.is_unspecified or ip.is_multicast or ip.is_reserved) \
                and reach(str(ip), route.port):
            return str(ip)
    return None


# ------------------------------------------------------------- machine profiles


@dataclass(frozen=True)
class MachineProfile:
    """Per-facility data: how to reach the endpoint binary and what Slurm to request."""

    name: str
    endpoint_name: str      # registration / on-disk dir name (e.g. "hpc-bridge")
    env_setup: str          # bash that puts globus-compute-endpoint on PATH (module + venv)
    interface: str          # address_by_interface ifname for the worker (e.g. ib0)
    partition: str
    account: str
    worker_init: str        # replays env_setup on the compute worker (parsl writes it into sbatch)
    # Human-readable label shown in the Globus web UI / `gce list` (distinct from the
    # endpoint_name used for registration). Defaults to endpoint_name when unset.
    display_name: str | None = None
    walltime: str = "00:30:00"
    max_workers_per_node: int = 2     # parsl workers per node (the engine's slots)
    nodes_per_block: int = 1          # nodes requested per scheduler block
    max_blocks: int = 1               # ceiling on concurrent scheduler blocks Parsl may hold
    available_accelerators: int | list[str] | None = None  # GPU count or device IDs
    amqp_port: int = 443    # facilities firewall the default AMQPS 5671; 443 is allowed
    scheduler_options: str | None = None
    # the compute nodes' proxy (swarm phase 3, A8): a swarm's counterparts and their venv build only (swarm_sched)
    node_proxy: str | None = None
    # whether the compute nodes reach the exchange (catalog `Compute.node_exchange`): direct | proxy | none; None
    # unknown (try). `none`: no steward is placed (hpc_bridge.stewards)
    node_exchange: str | None = None
    scratch_root: str | None = None  # session-shell root on the shared filesystem
    scheduler: Literal["slurm", "pbs"] = "slurm"  # "slurm" | "pbs" — selects the config_template branch
    cpus_per_node: int | None = None  # PBS: emitted as PBSProProvider.cpus_per_node; Slurm: unused
    # PBS: PBSProProvider.select_options, the chunk resources parsl appends to its own select=<nodes>:ncpus=<cpus>
    # (`ngpus=4`): the node count stays the block's. Validated where it enters (catalog.entry.select_options_problem).
    select_options: str | None = None
    exclusive: bool | None = None  # Slurm: SlurmProvider.exclusive (None = Parsl's default, True — a whole node)
    # Slurm: the GPUs a compute block asks per node when nothing asks any (catalog Defaults.gpus_per_node), on a
    # partition not known to have none (terms.with_default_gpus), sent as gpus= is: hpc-bridge's own
    # `#SBATCH --gpus-per-node` (resources.slurm_wire). None: no GPU unless asked.
    gpus_per_node: int | None = None
    account_required: bool = False  # the entry's: warmth._provision starts no block without an account (False: BYO)
    # What discovery or the registry knows of each partition (models.PartitionShape): per-core or whole-node, the
    # node's shape, per-job caps, billing weights — the block's default slice, its terms and the request's validation.
    partitions: tuple[PartitionShape, ...] = ()
    # The registry's quick-start queue by the block's partition, as (partition, quick-start partition) pairs (catalog
    # `Defaults.quick_partition`): the terms point at it for a short test (hpc_bridge.queues). A tuple: the profile is
    # frozen and hashed.
    quick_partition: tuple[tuple[str, str], ...] = ()
    # The registry's allocation unit in Slurm's billing (catalog `Defaults.allocation_units`): the terms quote a block's
    # cost in it (hpc_bridge.terms). None: billing units, as a facility brought with details= has.
    allocation_units: AllocationUnits | None = None


def profile_from_catalog_entry(
    entry: CatalogEntry,
    *,
    user: str,
    account: str,
    partition: str | None = None,
    venv: str | None = None,
) -> MachineProfile:
    """Build a `MachineProfile` from a catalog entry plus per-user runtime values.

    The catalog stores user-agnostic templates; this resolves them at provision time:
    ``{user}`` is the SSH login user and ``{venv}`` is the remote globus-compute-endpoint venv: ``venv``
    (HPC_BRIDGE_REMOTE_VENV) when given, else ``<venv_dir>/gce-venv`` for the route's ``compute.venv_dir`` (its
    ``{user}`` resolved too; #324), else ``$HOME/hpc-bridge/gce-venv`` — left for the login node to expand: a home is
    not always ``/home/{user}``; a leading ``~/`` becomes ``$HOME/``, since hpc-bridge's line quotes it. ``account``
    and the derived ``worker_init`` (= the resolved ``env_setup``, replayed on the compute worker) are supplied
    here, never stored in the catalog. ``partition`` overrides the entry's default when given.
    Substitution uses ``str.replace`` (not ``str.format``) so literal shell braces in ``env_setup``
    are left untouched.

    Upgrade-on-read: an env_setup an earlier hpc-bridge generated (EXACTLY: discovery's guarded uv/pip lines, the
    0.1.23 Expanse seed) becomes hpc-bridge's short line here, and that line is keyed to this client's endpoint
    version and Python (`endpoint_venv.migrate_env_setup`). The registry and facilities.json keep their text, so an
    older plugin reading them is unaffected. Hand-written text is used exactly as given.
    """
    def _user(template: str) -> str:
        # Accept the plugin template ({user}) AND the natural shell idiom ($USER/${USER}) —
        # a BYO facility's scratch_root is embedded in the session shim *single-quoted*, so the
        # remote shell never expands $USER; we must resolve it here or `mkdir` hits a literal $USER.
        # `$USERNAME` (any name that only starts with USER) is another variable: left as it is (review of #410, F2).
        return with_user(template, user)

    # the venv's place: HPC_BRIDGE_REMOTE_VENV for this process, else the route's own venv_dir (#324), else the default
    own = entry.compute.venv_dir
    source = ("HPC_BRIDGE_REMOTE_VENV" if venv else f"the facility's venv_dir {own!r}" if own
              else "the default")
    venv = shell_path(venv or (venv_in(_user(own)) if own else DEFAULT_REMOTE_VENV))

    def _resolve(template: str) -> str:
        return _user(template).replace("{venv}", venv)

    kw = entry.profile_kwargs()
    # Naming convention: never the bare "hpc-bridge" — endpoints are keyed by identity+name, so a
    # shared name collides (stale-reuse → stuck "provisioning"). A seed that omits endpoint_name
    # derives hpc-bridge-<id> here; session entries already set it explicitly.
    kw["endpoint_name"] = kw["endpoint_name"] or f"hpc-bridge-{entry.id}"
    template = migrate_env_setup(kw["env_setup"])
    if endpoint_venv.is_line(template) and "{venv}" in template and not safe_base(venv):
        raise ValueError(f"the remote venv path {venv!r} ({source}) must be an absolute or $HOME/ path "
                         "with no spaces, quotes, `$` or backslashes: hpc-bridge's env_setup quotes it")
    kw["env_setup"] = _resolve(template)
    kw["scratch_root"] = _resolve(kw["scratch_root"])
    if partition:
        kw["partition"] = partition
    return MachineProfile(**kw, account=account, worker_init=kw["env_setup"])


# ------------------------------------------------- globus-compute-endpoint / SSH


_UUID = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")

# `globus-compute-endpoint list` renders an 80-column table when there is no TTY (how we run it over
# SSH) and WRAPS an Endpoint Name longer than ~27 chars onto a second row — so `hpc-bridge-<fqdn>`
# names were never matched (issue #39: the "registration lag" that wasn't; measured on globus1, gce 4.13).
# A wide COLUMNS is honoured without a TTY and keeps the name on one row.
_GCE_COLUMNS = 400
# After `start --detach` returns, the daemon still has to register: the UUID (endpoint.json) landed
# ~3.6 s later on globus1. Poll the listing for it, bounded.
_START_REGISTER_WAIT_S = 30.0
_START_REGISTER_POLL_S = 1.5
_ANOTHER_INSTANCE = "another instance"
# globus-compute's start refuses with os.EX_CANTCREAT (73) while the endpoint's daemon.pid is younger than three
# heartbeats (`_pidfile_check`); a live instance touches the file every 15 s (`_touch_pid`)
_EX_CANTCREAT = 73
_PID_STALE_HEARTBEATS = 3
_DEFAULT_HEARTBEAT_S = 30.0
_PID_WAIT_CAP_S = 150.0  # the longest a bring-up waits out that window inside its own (heartbeated) call
_PID_POLL_S = 10.0       # how often the wait reads the file again: inside one 15 s touch of a live instance
_PID_MARGIN_S = 3.0      # past the window, for the two clocks (the login node's, the file server's)
_PID_TOUCH_WATCH_S = 20.0  # one touch interval of a live instance (15 s) and a margin: long enough to see it move
_STOP_EXIT_WAIT_S = 60.0   # how long a repair waits for a stopped manager to exit before it gives the restart up
# A teardown whose `stop` did not exit 0 reads `list` again for at most _STOP_SETTLE_S, every _STOP_SETTLE_POLL_S, while
# the manager still reads running: its own shutdown can outlast the stop's wait for it (gce 4.12's `stop` signals it,
# waits 10 s and gives up with psutil's TimeoutExpired; live on Anvil, 2026-12-12, the manager was gone 0.5 s later)
_STOP_SETTLE_S = 30.0
_STOP_SETTLE_POLL_S = 5.0
# ssh's own verdict that a host did not answer at all — never a refused login (which keeps a pin: the host is fine, the
# access is not). The words notices.connect._explain_provision_error reads as CANNOT REACH.
_UNREACHABLE = re.compile(r"ssh: connect to host [^\n]*(?:connection refused|no route to host|timed out|"
                          r"network is unreachable|host is down|network is down)|could not resolve hostname", re.I)
_sleep = asyncio.sleep  # indirection so tests can run the poll loop without waiting
# The login node the endpoint's manager runs on, by its hostname (`uname -n`, captured by the start that launched it).
# A step that changes a login node's state (stop, delete, the rm of its dirs and of the token store) checks it in the
# same command and, on another node, does nothing, prints the node it reached and exits 86 (NERSC Perlmutter,
# 2026-12-02: each of perlmutter.nersc.gov's addresses is load-balanced over the login nodes, so a connection to the
# address the bootstrap reached landed on another node, where `stop` failed and the live endpoint's dirs were removed).
_NODE_NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,252}")
_WRONG_NODE = "HPCB_WRONG_NODE="
_WRONG_NODE_RC = 86
_MANAGER_PID = "HPCB_MANAGER_PID"   # wipe_storage_db_if_stopped: a manager's pid file was there, so nothing was removed
_PID_LIVE_MIN = 3   # …touched within this many minutes: a live one touches it every 15 s (stale after 90 s by default)


class WrongLoginNode(RuntimeError):
    """A login-node step did nothing: its ssh connection reached login node `reached`, but the endpoint's manager runs
    on login node `node`."""

    def __init__(self, reached: str, node: str) -> None:
        self.reached, self.node = reached, node
        super().__init__(f"hpc-bridge's ssh reached login node {reached}, but this endpoint's manager runs on login "
                         f"node {node}")


def _still_wanted(wanted: Callable[[], bool] | None, what: str, undone: str) -> None:
    """A repair about to stop or start a manager: raises when the session no longer holds the endpoint (`wanted`
    False: a teardown claimed it, a connect re-bound) — nothing is then `undone` (review round 2, 2026-10-31)."""
    if wanted is not None and not wanted():
        raise RuntimeError(f"{what}; the endpoint was torn down or replaced meanwhile, so it was not {undone}")


_JOBID = re.compile(r"^\d+(_\d+)?$")  # plain or array slurm job id (guards what we scancel)
_JOBID_PBS = re.compile(r"^\d+(\.\S+)?$")  # PBS: bare or host-qualified (1234567.polaris-pbs-01)
_TRACEBACK = "Traceback (most recent call last)"
_FRAME = re.compile(r'File "(?P<path>[^"]+)", line (?P<line>\d+), in (?P<fn>\S+)')


@dataclass(frozen=True)
class PidFile:
    """An endpoint's daemon.pid as `RemoteEndpointCLI.pid_file` read it: the login node's clock (`now`), the file's
    mtime (None: no file), the endpoint's heartbeat, the endpoint log's last error line (globus-compute's own words),
    and the startup lines the login shell printed before the probe's markers."""
    now: float
    mtime: float | None
    heartbeat_s: float
    log: str
    noise: frozenset[str]

    @property
    def age(self) -> float | None:
        return None if self.mtime is None else self.now - self.mtime

    @property
    def window(self) -> float:
        return self.heartbeat_s * _PID_STALE_HEARTBEATS

    @classmethod
    def parse(cls, out: str, err: str) -> PidFile | None:
        got: dict[str, str] = {}
        noise = set()
        for ln in (out or "").splitlines():
            if ln.startswith("HPCB_") and "=" in ln:
                k, _, v = ln.partition("=")
                got[k] = v.strip()
            elif ln.strip() and ln.strip() != "HPCB_PROBE_END":
                noise.add(ln.strip())
        noise |= {ln.strip() for ln in (err or "").splitlines() if ln.strip()}
        if "HPCB_NOW" not in got or "HPCB_PROBE_END" not in (out or ""):
            return None
        try:
            now = float(got["HPCB_NOW"])
            mtime = float(got["HPCB_PID_MTIME"]) if got.get("HPCB_PID_MTIME") else None
            hb = float(got["HPCB_HB"]) if got.get("HPCB_HB") else _DEFAULT_HEARTBEAT_S
        except ValueError:
            return None
        log = got.get("HPCB_LOG", "")
        # globus-compute's message, without its timestamp, level and process/thread prefix
        m = re.search(r"\b(?:ERROR|CRITICAL)\s+\S+\s+\S+\s+\S+\s+\S+\s+(.*)$", log)
        return cls(now=now, mtime=mtime, heartbeat_s=hb if hb > 0 else _DEFAULT_HEARTBEAT_S,
                   log=" ".join((m.group(1) if m else log).split())[:400], noise=frozenset(noise))


def _cli_said(out: str, err: str) -> str:
    """What a failed `globus-compute-endpoint` call (list, configure, start) said, for its error: its END, the last few
    meaningful lines after a cut mark (`said_end`) — the login shell's startup noise prints first (the Perlmutter
    report, item 5), and ssh's own verdict, which the notices read, comes last. A Python traceback becomes its LAST
    line, the exception, and the frame that raised it: its head was only "Traceback (most recent call last): File …,
    line 12, in" (texttable 1.7.2, live 2026-10-20). That texttable break also says what it is."""
    text = (err or out or "").strip()
    if _TRACEBACK in text:
        lines = [ln.strip() for ln in text.splitlines() if ln.strip()]
        frames = list(_FRAME.finditer(text))
        where = ""
        if frames:
            f = frames[-1]
            where = f" (at {'/'.join(f['path'].split('/')[-2:])}:{f['line']}, in {f['fn']})"
        text = lines[-1][:300] + where
    else:
        text = said_end(text)
    if endpoint_venv.BROKEN_LIST.search(text):
        text = f"{text}. {endpoint_venv.BROKEN_LIST_HINT}"
    return text


class RemoteEndpointCLI:
    """Drive `globus-compute-endpoint` on a remote login node over SSH.

    Mirrors the local `EndpointCLI` (configure / start / stop) but runs every
    command inside the remote venv, writes config files over SSH, and reads the
    UUID from `list` (v4 MEP mode does not reliably write endpoint.json)."""

    def __init__(self, target: SshTarget, env_setup: str, *, remote_dir: str = "$HOME/.globus_compute") -> None:
        self.target = target
        self.last_whoami_error: str | None = None  # the remote's words when `whoami` last failed
        self.last_list_error: str | None = None  # …and when `status`'s `list` last failed (it then reads None)
        self.gce_python: str | None = None  # python3 inside the gce environment, seen by whoami (it has sqlite3)
        self.env_setup = env_setup
        self.remote_dir = remote_dir
        # hpc-bridge's own venv when env_setup is its line (None: a hand-written env_setup, used as given, never built)
        self.venv = managed_venv(env_setup)
        self.venv_ready: str | None = None  # the venv this process checked or built: it works
        self.venv_built: endpoint_venv.EnsureResult | None = None  # what the last bring-up's ensure did
        self.start_note = ""  # what the last start did beyond starting (it waited out a dead instance's pid file)
        # teardown: run the CLI in this environment instead of env_setup's (`use_working_venv`): the one the endpoint
        # was started with, or a working venv of hpc-bridge's
        self._prefix_override: str | None = None
        # The login node the endpoint's manager runs on (its `uname -n`): set by the start that launched it, or from the
        # endpoint record. None = not known (an endpoint an older plugin started): the steps then check nothing.
        self.login_node: str | None = None
        # A bring-up on a PINNED target with its node known (SlurmFacility.provision): the endpoint's name, so each of
        # its steps — `list`, the pid-file sweep, the config writes, `start` — runs only where `_node_check` lets it, in
        # the same command (a load-balanced pin lands a new connection anywhere: review round 1 of #386, S1). None: no
        # check.
        self.steps_on_node: str | None = None

    def _unpinned(self) -> SshTarget:
        """This target with no pin: the user's alias itself."""
        alias = self.target.ssh_alias or self.target.host
        return replace(self.target, host=alias, host_key_alias=None, ssh_alias=None)

    async def alias_master_on_node(self) -> tuple[SshTarget, str] | None:
        """A PINNED target's way onto the shared connection the user's sign-in opened for the ALIAS (the value-study
        pilot, 2026-12-16, product finding 2: after `complete_preauth` opened the alias's master, `login_shell` to the
        pinned node met the one-time code again — `%C` hashes the pin's HostName, another socket): (the alias's target,
        its literal socket) — only while that master is open AND reaches the endpoint's own login node
        (`node_over_master`, asked now: the control dir is shared by every hpc-bridge process, and another one's master
        for the alias may sit on another node — review round 1 of #386, S1). None: not pinned, the node not known,
        multiplexing off, none open, or open on another node. Never a new login."""
        node = self.login_node
        if not _is_pinned(self.target) or not node or not self.target.control_dir:
            return None
        alias = self._unpinned()
        if await self.node_over_master(alias) != node:
            return None
        socket = await asyncio.to_thread(alias.resolved_control_path)
        return (alias, socket) if socket else None

    async def _gce(self, *args: str, timeout: float = 120.0, on_node: str | None = None) -> tuple[int, str, str]:
        """`globus-compute-endpoint <args>` over ssh. `on_node`: the endpoint's name, for a step that changes the login
        node's state — it runs only where `_node_check` lets it (raised as WrongLoginNode elsewhere)."""
        inner = (f"{self._node_check(on_node) if on_node else ''}export COLUMNS={_GCE_COLUMNS}; {self._env_prefix()}"
                 "globus-compute-endpoint " + " ".join(shlex.quote(a) for a in args))
        rc, out, err = await ssh_exec(self.target, inner, login=True, timeout=timeout)
        if on_node:
            self._raise_if_wrong_node(rc, err)
        return rc, out, err

    def _node_check(self, name: str | None = None) -> str:
        """The check that opens a state-changing step: run on the endpoint's login node — or on any node once the
        endpoint `name`'s manager is known stopped, its `daemon.pid` gone from the shared home (globus-compute's own
        stop removes it, gce 4.18 `Endpoint.stop_endpoint`; a running manager always has one, and a stale one left by a
        crash still refuses). Never `list` or psutil from another node: there a live manager reads as not running. On
        another node it does nothing, prints the node it reached and exits 86. Empty when the node is not known."""
        node = self.login_node
        if not node or not _NODE_NAME.fullmatch(node):
            return ""
        stopped = (f' || [ ! -e "{self.remote_dir}/{name}/daemon.pid" ]' if name and _SAFE_NAME.fullmatch(name)
                   else "")
        return (f'[ "$(uname -n)" = "{node}" ]{stopped} || '
                f'{{ echo "{_WRONG_NODE}$(uname -n)" >&2; exit {_WRONG_NODE_RC}; }}; ')

    def _raise_if_wrong_node(self, rc: int, err: str) -> None:
        if rc == _WRONG_NODE_RC and self.login_node:
            m = re.search(rf"{_WRONG_NODE}(\S*)", err or "")
            if m:
                raise WrongLoginNode(m.group(1) or "an unnamed node", self.login_node)

    async def footprint(self, endpoint_id: str) -> LoginFootprint | None:
        """hpc-bridge's processes of endpoint `endpoint_id` on the endpoint's login node (hpc_bridge.footprint): ONE
        read ONLY over a shared connection already open that reaches that node (this target's own, else the alias's),
        its command checking the node again (`_node_check`) — never a new login (a one-time-code host would count it,
        and fail2ban with it), never another node's processes said of this one (review round 1 of #386, F3). None when
        it cannot be read so: nothing is then said."""
        node = self.login_node
        if not node or not self.target.control_dir:
            return None
        got: tuple[SshTarget, str] | None = None
        if await self.node_over_master(self.target) == node:
            socket = await asyncio.to_thread(self.target.resolved_control_path)
            got = (self.target, socket) if socket else None
        if got is None:
            got = await self.alias_master_on_node()
        if got is None:
            return None
        try:
            rc, out, _err = await mux_exec(got[0], got[1], self._node_check() + _footprint.script(endpoint_id),
                                           timeout=_TEARDOWN_SSH_S)
        except Exception:  # noqa: BLE001 - a footprint is said only as read
            return None
        fp = _footprint.parse(out) if rc == 0 else None
        return fp if fp is not None and fp.node == node else None

    async def node_over_master(self, target: SshTarget) -> str | None:
        """The login node an ALREADY OPEN ControlMaster for `target` reaches (`uname -n` over it), else None. Never a
        new login: with no master open (`ssh -O check`) nothing is sent."""
        try:
            if not await asyncio.to_thread(target.master_alive):
                return None
            rc, out, _err = await ssh_exec(target, "uname -n", timeout=_TEARDOWN_SSH_S)
        except Exception:  # noqa: BLE001 - no ssh, a slow master: nothing known, and nothing was changed
            return None
        lines = [ln.strip() for ln in (out or "").splitlines() if ln.strip()]
        return lines[-1] if rc == 0 and lines and _NODE_NAME.fullmatch(lines[-1]) else None

    def _env_prefix(self) -> str:
        """`<env_setup> && ` — or nothing when the entry has no env_setup (a bare `&& gce …` is a shell
        syntax error; an Expanse probe with neither uv nor gce proposed "" — live 2026-09-04). A teardown runs the CLI
        where `use_working_venv` found it instead."""
        if self._prefix_override is not None:
            return self._prefix_override
        es = (self.env_setup or "").strip()
        return f"{es} && " if es else ""

    async def _venv_run(self, step: str, script: str, timeout: float) -> tuple[int, str, str]:
        """One step of the endpoint-venv check/build (`endpoint_venv`), in a login bash over this target."""
        return await ssh_exec(self.target, script, login=True, timeout=timeout)

    async def ensure_venv(self) -> None:
        """Bring-up only (before whoami/configure/start): make hpc-bridge's keyed venv serve this client — checked
        through its entry point, and only when the check fails built beside it and renamed into place
        (`endpoint_venv.ensure`). A hand-written env_setup is not ours and is left alone. Once per process."""
        self.end_teardown()  # a bring-up runs in env_setup's environment, never in a torn-down endpoint's
        if self.venv is None or self.venv_ready:
            return
        res = await endpoint_venv.ensure(
            self._venv_run, self.venv, host=self.target.host, gce=self.venv.gce, python=self.venv.python,
            sdk=endpoint_venv.client_sdk())
        self.venv_ready, self.venv_built = res.path, res

    def end_teardown(self) -> None:
        """Back to env_setup's environment: what `use_working_venv` chose serves one teardown only."""
        self._prefix_override = None

    def _run_in(self, line: str) -> str | None:
        """The prefix override that runs the CLI after `line` (None: env_setup itself; "": no setup at all)."""
        line = line.strip()
        if line == (self.env_setup or "").strip():
            return None
        return f"{line} && " if line else ""

    async def use_working_venv(self, started: str | None = None) -> tuple[bool, str]:
        """Teardown (stop/delete/list), which never builds: run the CLI in the environment the endpoint was STARTED
        with — `started`, its own configured worker_init when known ("" = started with none), else this facility's
        env_setup. A reconnect may have changed env_setup since (emptied it, or written one by hand), and that
        environment may not have the CLI at all (live on globus1, 2026-10-13: `globus-compute-endpoint: command not
        found`, and the endpoint kept running). The choice lasts until `end_teardown` (teardown's `finally`, and every
        bring-up's `ensure_venv`).

        - Started with a hand-written line, or none: exactly that, no search.
        - Started with hpc-bridge's line (a line an earlier plugin generated is read as the short one, never run: it
          builds): its venv if this process checked exactly that one, else the first hpc-bridge venv whose entry
          point runs — the line's keyed venv, its unkeyed `{venv}`, the default `$HOME/hpc-bridge/gce-venv`, then any
          other `<base>-endpoint-*` (an endpoint an older plugin started runs from another one).
        - The start unknown: the same search from env_setup's venv when it is hpc-bridge's line, else from the
          default.
        - The search can't tell (its ssh timed out, a candidate only ran out of time, the deadline left some untried),
          or nothing says it is ours and none of hpc-bridge's runs: the line it was started with, else env_setup.

        Returns (usable, why-not); `why-not` starts with "ssh:" when ssh itself failed."""
        self.end_teardown()
        known = started is not None
        line = (started or "").strip()
        own = managed_venv(line) if line else None  # hpc-bridge's line, keyed exactly as the endpoint was started
        if line and own is None:  # a line an earlier hpc-bridge generated: read as the short one
            migrated = migrate_env_setup(line).strip()
            if (own := managed_venv(migrated)) is not None:
                line = migrated
        if known and own is None:  # started with a hand-written env_setup, or none: that environment, as given
            self._prefix_override = self._run_in(line)
            return True, ""
        mv, mv_line = (own, line) if own is not None else (self.venv, self.env_setup or "")
        if mv is not None and self.venv_ready and mv == self.venv:
            return True, ""  # this process checked (or built) exactly this venv, with this site prefix
        fallback = mv is None
        if mv is None:  # nothing says it is ours: search where hpc-bridge puts its venv by default
            mv = managed_venv(endpoint_venv.short_env_setup(endpoint_venv.HOME_VENV))
            assert mv is not None  # hpc-bridge's own line parses back
        undecided = None if fallback else self._run_in(mv_line)  # the line it was started with, else env_setup
        try:
            found = await endpoint_venv.find_working(self._venv_run, mv, (endpoint_venv.HOME_VENV,))
        except TimeoutError:  # a slow login node: can't tell — try the stop rather than give up
            self._prefix_override = undecided
            return True, ""
        if found.rc == 255:
            return False, "ssh: " + said_end(found.err or "")  # ssh's verdict comes last, after any banner
        if found.cli is None:
            if found.unknown or fallback:  # can't tell, or nothing of hpc-bridge's runs: the stop is tried anyway
                self._prefix_override = undecided
                return True, ""
            return False, (f"no working globus-compute-endpoint venv of hpc-bridge's beside {mv.base} on "
                           f"{self.target.host} (a teardown never builds one)")
        if found.cli == mv.key and not fallback:  # the line's own venv: through the line itself
            self._prefix_override = self._run_in(mv_line)
        else:  # activate it the way the line does, after the site's own prefix
            self._prefix_override = (f'{mv.prefix}unset PYTHONHOME; export VIRTUAL_ENV="{found.cli}" '
                                     f'PATH="{found.cli}/bin:$PATH" && ')
        return True, ""

    async def login_exec(self, command: str) -> tuple[int, str, str]:
        """Run a read-only command on the login node over SSH for facility discovery
        (sinfo/sacctmgr/module). Unlike `_gce` it does NOT source the endpoint venv — base
        login-node tools are already on PATH — and it provisions nothing. A pinned target with no shared connection of
        its own rides the alias's when that one reaches the endpoint's node (`alias_master_on_node`, mux only), never a
        new login that would meet a one-time code again."""
        if (_is_pinned(self.target) and self.login_node and self.target.control_dir
                and not await asyncio.to_thread(self.target.master_alive)):
            got = await self.alias_master_on_node()
            if got is not None:
                return await mux_exec(got[0], got[1], command, timeout=120.0)
        return await ssh_exec(self.target, command, login=True)

    async def configure(self, name: str, multi_user: bool = False) -> None:
        # Force --multi-user false (personal endpoint): the default auto-selects from
        # POSIX caps and can silently create an identity-mapping MEP — see endpoint.py.
        rc, out, err = await self._gce("configure", "--multi-user", "true" if multi_user else "false", name,
                                       timeout=_BOOTSTRAP_SSH_S, on_node=self.steps_on_node)
        if rc != 0:
            msg = (err or out).strip()
            if "already" in msg.lower() or "configexists" in msg.lower():  # dir exists -> fine
                return
            # its END in the message; its whole output decides what it was (`ConfigStepFailed.said` / `tail`)
            raise step_error(rc, f"remote configure failed: {_cli_said(out, err)}", output=msg)  # unless ssh's 255

    @staticmethod
    def _list_rows(out: str) -> list[list[str]]:
        """Parse `gce list`'s table into [uuid, status, name] cells per data row.

        Matching the Endpoint Name column EXACTLY (not as a substring of the line) is
        load-bearing: a `hpc-bridge-login` row contains the substring `hpc-bridge`, so a
        naive `name in line` would mis-identify a *different* endpoint as ours and skip
        configure — caught live on Anvil."""
        rows = []
        for line in out.splitlines():
            if "|" not in line:
                continue
            cells = [c.strip() for c in line.split("|") if c.strip()]
            if len(cells) >= 3:
                rows.append(cells)
        return rows

    @classmethod
    def _parsed_rows(cls, out: str) -> list[list[str]]:
        """`_list_rows`, but fail LOUD when `list` clearly emitted an endpoint table we could
        NOT parse (a gce version/format/locale change away from the pipe table) — otherwise an
        unparsed listing reads as "no endpoints" and the caller silently mis-provisions or
        can't find a live endpoint. The legitimate empty case ("No endpoints configured")
        still returns []. See issue #8 (the robust fix is the SDK's get_endpoints())."""
        rows = cls._list_rows(out)
        low = out.lower()
        if not rows and "endpoint" in low and "no endpoint" not in low:
            raise RuntimeError(
                "could not parse `globus-compute-endpoint list` output "
                f"(gce version/format change?); raw output:\n{out.strip()[:500]}"
            )
        return rows

    async def status(self, name: str) -> str | None:
        """'running' | 'configured' | None — drives idempotent (re)provisioning. A `list` that fails reads None, as
        it always has (teardown's re-checks rely on it never raising for that); its words are kept in
        `last_list_error`, which a refused `start` quotes."""
        rc, out, err = await self._gce("list", on_node=self.steps_on_node)
        self.last_list_error = (_cli_said(out, err) or f"rc={rc}") if rc != 0 else None
        if rc != 0:
            return None
        for cells in self._parsed_rows(out):
            if cells[-1] == name:  # exact Endpoint Name match, not a line substring
                return "running" if "Running" in cells[1] else "configured"
        return None

    async def write_config(self, name: str, manager_yaml: str, uep_yaml: str) -> None:
        if not _SAFE_NAME.match(name):  # the path is double-quoted for $HOME, so `$(…)` would EXECUTE remotely
            raise ValueError(f"unsafe endpoint name {name!r}: must match [A-Za-z0-9][A-Za-z0-9_.-]{{0,63}}")
        base = f"{self.remote_dir}/{name}"
        await self._write_file(f"{base}/config.yaml", manager_yaml)
        await self._write_file(f"{base}/user_config_template.yaml.j2", uep_yaml)

    async def _write_file(self, path: str, content: str) -> None:
        # Double-quote (NOT shlex.quote) so the remote shell expands $HOME; content
        # rides stdin so it needs no escaping. `path` is a controlled config path.
        check = self._node_check(self.steps_on_node) if self.steps_on_node else ""
        rc, out, err = await ssh_exec(self.target, f'{check}cat > "{path}"', stdin=content)
        if check:
            self._raise_if_wrong_node(rc, err)
        if rc != 0:
            raise RuntimeError(f"remote write {path} failed: {(err or out).strip()}")

    async def seed_storage_db(self, local_db: Path, *, replace_ours: bool = False) -> None:
        """Ship a (trimmed) storage.db to the remote ~/.globus_compute/storage.db.

        The db is binary SQLite, so it rides stdin base64-encoded and is decoded
        remotely. The directory is created 0700 and the file chmod'd 0600 — this is a
        bearer credential. Raises RuntimeError on any remote step failure.

        A store already on the node is replaced only with `replace_ours` — when OUR record says hpc-bridge placed
        it (a copy of ours whose tokens went stale) — or when it holds no tokens at all; otherwise
        RemoteTokenStoreExists (review 2026-09-05 #5)."""
        payload = base64.b64encode(Path(local_db).read_bytes()).decode("ascii")
        db_path = f"{self.remote_dir}/storage.db"
        rc, out, err = await ssh_exec(
            self.target,
            f'mkdir -p "{self.remote_dir}" && chmod 700 "{self.remote_dir}"',
        )
        if rc != 0:
            raise RuntimeError(
                f"seed storage.db (mkdir) failed: {(err or out).strip()}"
            )
        # No-clobber, decided ON the login node in the same command as the write: `whoami` failing does not mean
        # there is no store (env_setup broke, gce is not on PATH, the tokens lack a scope, auth.globus.org is
        # unreachable from the node) — overwriting would destroy the user's credential, and teardown would then
        # delete our replacement (review 2026-09-05 #5). `set -C` (noclobber) closes the check-then-write race; stdin
        # reaches `base64 -d`.
        # A store with NO tokens holds no credential to protect: it is what `whoami` itself leaves on a node where
        # nobody has logged in (live 2026-10-06 — refusing it broke every first SSH bring-up), so it is replaced. The
        # check tries the gce environment's python3 first (the plain PATH may have none with sqlite3), then python3.
        # Not atomic with the rm: a store being CREATED in that instant (a `globus-compute-endpoint login` run by hand
        # at the same moment, which writes an empty store before it asks for the code) can be replaced — accepted, as
        # it holds no tokens yet; `set -C` still closes the race between the rm and our write.
        pys = " ".join(shlex.quote(c) for c in dict.fromkeys(x for x in (self.gce_python, "python3") if x))
        inner = (f'db="{db_path}"; ' + ('' if replace_ours else
                 f'if [ -e "$db" ]; then r=9; for py in {pys}; do if command -v "$py" >/dev/null 2>&1; then '
                 f'"$py" -c "{_EMPTY_STORE_PY}" "$db" 2>/dev/null; r=$?; [ "$r" -le 1 ] && break; fi; done; '
                 'if [ "$r" -eq 0 ]; then rm -f "$db" "$db-wal" "$db-shm" "$db-journal"; '
                 'elif [ "$r" -eq 1 ]; then echo HPCB_EXISTS; exit 3; else echo HPCB_UNCHECKED; exit 4; fi; fi; '
                 'set -C; ') + 'base64 -d > "$db"')
        rc, out, err = await ssh_exec(self.target, inner, stdin=payload)
        if "HPCB_UNCHECKED" in (out or ""):
            why = (self.last_whoami_error or "no output").strip()
            raise RemoteTokenStoreExists(
                f"a Globus token store already exists on {self.target.host} (~/.globus_compute/storage.db) and "
                "hpc-bridge could not check whether it holds tokens (no python3 with sqlite3 on the login node), so "
                f"it will not replace it. `globus-compute-endpoint whoami` failed there: {why[-300:]}. If nobody has "
                "logged in there, it is the empty store whoami leaves: remove it, or run `globus-compute-endpoint "
                "login` there yourself, then call connect_facility again. Nothing was started or billed."
            )
        if "HPCB_EXISTS" in (out or ""):
            why = (self.last_whoami_error or "no output").strip()
            raise RemoteTokenStoreExists(
                f"a Globus token store already exists on {self.target.host} (~/.globus_compute/storage.db) and "
                "is not empty (or could not be read), but "
                f"`globus-compute-endpoint whoami` failed there: {why[-300:]}. hpc-bridge will not replace a "
                "credential it did not create. Fix what whoami reports (the facility's env_setup, gce on PATH, the "
                "login node's network to auth.globus.org), or run `globus-compute-endpoint login` there yourself, "
                "then call connect_facility again. Nothing was started or billed."
            )
        if rc != 0:
            raise RuntimeError(
                f"seed storage.db (write) failed: {(err or out).strip()}"
            )
        rc, out, err = await ssh_exec(self.target, f'chmod 600 "{db_path}"')
        if rc != 0:
            raise RuntimeError(
                f"seed storage.db (chmod) failed: {(err or out).strip()}"
            )

    async def start(self, name: str) -> tuple[str, str | None, str | None]:
        # Start the daemon AND capture the login node it landed on in the SAME ssh
        # connection: the alias round-robins, so a separate hostname probe could resolve
        # a different node than the one now hosting the manager daemon. The sentinel
        # isolates the FQDN from gce's own stdout.
        # …and the ADDRESS this connection reached ($SSH_CONNECTION's server field) — the NODE's view of it: behind NAT,
        # a port-forward or a bastion an internal address. Both are only candidates: `_routable_pin` pins one only if
        # the client reaches it on the alias's own path.
        self.start_note = ""
        rc, out, err = await self._start_once(name)
        if rc != 0:
            # A refused start whose manager is ALREADY running (its pidfile blocks a second start; gce 4.13
            # exits 73 and prints nothing at all — the "Another instance is running" text is not reliable)
            # is the endpoint we want: adopt it instead of failing (#39's second symptom).
            if _ANOTHER_INSTANCE in (err + out).lower() or await self.status(name) == "running":
                out = ""
            elif rc == _EX_CANTCREAT:
                out = await self._outwait_pid_file(name, rc, out, err)
            else:
                raise self._start_failed(rc, out, err)
        host = addr = node = None
        for line in out.splitlines():
            if line.startswith("HPCB_HOST="):
                host = line[len("HPCB_HOST=") :].strip() or None
            elif line.startswith("HPCB_ADDR="):
                addr = line[len("HPCB_ADDR=") :].strip() or None
            elif line.startswith("HPCB_NODE="):
                node = line[len("HPCB_NODE=") :].strip() or None
        # the node it started on, by its hostname: what every later state-changing step checks it is on. None when this
        # start adopted a manager already running (it says nothing of where that one runs).
        self.login_node = node if node and _NODE_NAME.fullmatch(node) else None
        return await self._await_endpoint_id(name), host, addr

    async def _start_once(self, name: str) -> tuple[int, str, str]:
        check = self._node_check(self.steps_on_node) if self.steps_on_node else ""
        inner = (
            f"{check}{self._env_prefix()}globus-compute-endpoint start {shlex.quote(name)} "
            "--detach && echo HPCB_HOST=$(hostname -f) "
            "&& echo \"HPCB_ADDR=$(echo \"$SSH_CONNECTION\" | awk '{print $3}')\" "
            "&& echo \"HPCB_NODE=$(uname -n)\""
        )
        rc, out, err = await ssh_exec(self.target, inner, login=True, timeout=_BOOTSTRAP_SSH_S)
        if check:
            self._raise_if_wrong_node(rc, err)
        return rc, out, err

    def _start_failed(self, rc: int, out: str, err: str, probe: PidFile | None = None) -> RuntimeError:
        """The error for a start that failed for good. Its own words, LAST — never the login shell's startup lines
        (`probe.noise`: what that shell printed before the probe's own markers), which on a site with a noisy .bashrc
        are all a start that printed nothing leaves (exit 73, the stale pid file of a manager killed hard: the notice
        quoted Lmod's module swaps as the cause — returning-user cells c03 c05 c12 c18, 2026-10-30). Then the endpoint
        log's last error, globus-compute's own words, when the start said nothing of its own."""
        # gce 4.13 refuses a second start with exit 73 and NOTHING on either stream: when `list` failed too,
        # whether it is already running is unknown, and `list`'s words are the only cause there is to quote
        listed = f"`list` failed too: {self.last_list_error}" if self.last_list_error else ""
        noise = probe.noise if probe is not None else frozenset()
        mine = "\n".join(ln for ln in (err or out).splitlines() if ln.strip() and ln.strip() not in noise)
        said = mine.strip()  # the start's own words decide, never the `list` note after them
        own = _cli_said(mine, "") if said else ""
        if not own:
            own = "no output of its own" if (err or out).strip() else "no output"
            if probe is not None and probe.log:
                own += f" (the endpoint's log: {probe.log!r})"
        # the decisive words LAST, where a notice's cut never reaches (notices.connect._ends): the start's own, else
        # `list`'s
        msg = (f"remote start failed (rc={rc}) ({listed}): {own}" if said and listed else
               f"remote start failed (rc={rc}): {own}" + (f"; {listed}" if listed else ""))
        return step_error(rc, msg, output=said)

    async def pid_file(self, name: str) -> PidFile | None:
        """The endpoint's pid file as globus-compute's start judges it: its mtime, the login node's clock, the
        endpoint's heartbeat (config.yaml's `heartbeat_period`, else the default), and the endpoint log's last error.
        None when the probe did not report: ssh failed (rc 255), or its bound ran out — `ssh_exec` raises a bare
        `TimeoutError()` then, which escaped every wait built on this (review round 1, 2026-10-31); the callers read
        None as "unknown". One login bash, as every step: what it prints before the markers is its startup noise
        (`PidFile.noise`)."""
        if not _SAFE_NAME.match(name):
            raise ValueError(f"unsafe endpoint name {name!r}")
        d = f"{self.remote_dir}/{name}"
        script = (
            f'd="{d}"; echo "HPCB_NOW=$(date +%s)"; '
            '[ -e "$d/daemon.pid" ] && echo "HPCB_PID_MTIME=$(stat -c %Y "$d/daemon.pid")"; '
            "echo \"HPCB_HB=$(sed -n 's/^heartbeat_period:[[:space:]]*\\([0-9][0-9.]*\\).*/\\1/p' "
            '"$d/config.yaml" 2>/dev/null | head -n 1)"; '
            "echo \"HPCB_LOG=$(grep -E ' (ERROR|CRITICAL) ' \"$d/endpoint.log\" 2>/dev/null | tail -n 1 | "
            "cut -c1-600)\"; echo HPCB_PROBE_END"
        )
        try:
            rc, out, err = await ssh_exec(self.target, script, login=True, timeout=_TEARDOWN_SSH_S)
        except (TimeoutError, OSError):
            return None
        return PidFile.parse(out, err) if rc != 255 else None

    async def watch_pid_file(self, name: str, first: PidFile, up_to: float) -> tuple[str, float]:
        """Watch the pid file `first` read for at most `up_to` seconds, read again every `_PID_POLL_S`, the way
        `_outwait_pid_file` judges it (globus-compute's own test): "alive" the moment its mtime ADVANCES — only a live
        instance touches it (every 15 s) —, "gone" when it is removed (an instance that exited cleanly removes it),
        "quiet" when it was read and had not moved, "unknown" when no read answered. Returns (verdict, seconds waited).
        Never one read: an age alone cannot tell a live manager from one killed seconds ago (review round 1)."""
        waited, seen = 0.0, False
        while waited < up_to:
            step = min(_PID_POLL_S, up_to - waited)
            await _sleep(step)
            waited += step
            now = await self.pid_file(name)
            if now is None:
                continue
            seen = True
            if now.mtime is None:
                return "gone", waited
            if first.mtime is not None and now.mtime > first.mtime:
                return "alive", waited
        return ("quiet" if seen else "unknown"), waited

    async def _outwait_pid_file(self, name: str, rc: int, out: str, err: str) -> str:
        """A start refused with exit 73 (os.EX_CANTCREAT) and no running manager listed here: globus-compute's own
        rule (`globus_compute_endpoint/cli.py` `_pidfile_check`) refuses while the endpoint's daemon.pid is no older
        than three heartbeats (90 s at the default 30 s) and removes it itself past that; a live instance touches it
        every 15 s. A manager killed hard (an OOM kill, a crashed login node) leaves its file behind, and an immediate
        restart met it (c18 2026-10-30: 66 s after its last touch, three tries in ~10 s, then given up).

        So: wait until the file is older than the window, watching it. If its mtime ADVANCES meanwhile, an instance is
        alive somewhere (another login node, which this node's `list` cannot see) — said, nothing retried, the same
        test globus-compute applies. Otherwise start once more. The file is never deleted here. The wait runs inside
        the bring-up's call when it fits `_PID_WAIT_CAP_S` (a bring-up already takes minutes, the call is heartbeated);
        a longer window (a raised heartbeat_period) is said as "connect again in N s". Returns the start's output."""
        probe = await self.pid_file(name)
        if probe is None or probe.age is None:
            raise self._start_failed(rc, out, err, probe)   # no pid file (or no answer): not this refusal
        first, age0, window = probe.mtime, probe.age, probe.window
        said = f" globus-compute: {probe.log!r}." if probe.log else ""
        left = window - age0
        if left + _PID_MARGIN_S > _PID_WAIT_CAP_S:
            raise RuntimeError(
                f"remote start refused (rc={rc}): this endpoint's pid file is {age0:.0f} s old, and globus-compute "
                f"starts it only once that file is older than {window:.0f} s (three heartbeats: a live instance "
                f"refreshes it every 15 s), then removes it itself. Call connect_facility again in {left:.0f} s. "
                f"Nothing was started.{said}")
        waited = 0.0
        while waited < left + _PID_MARGIN_S:
            step = min(_PID_POLL_S, left + _PID_MARGIN_S - waited)
            await _sleep(step)
            waited += step
            now = await self.pid_file(name)
            if now is None:
                continue
            if now.mtime is None:   # gone: the instance stopped and cleaned up, or globus-compute removed it
                break
            if first is not None and now.mtime > first:
                raise RuntimeError(
                    f"remote start refused (rc={rc}): another instance of this endpoint is running — its pid file "
                    f"was refreshed while hpc-bridge waited ({waited:.0f} s), as only a live instance does, perhaps "
                    "on another login node, which this node's `list` cannot see. Nothing was started and the start "
                    f"was not retried.{said}")
        rc2, out2, err2 = await self._start_once(name)
        if rc2 != 0:
            raise self._start_failed(rc2, out2, err2, await self.pid_file(name))
        self.start_note = (
            f"the endpoint's previous manager had died without cleaning up (its pid file was {age0:.0f} s old, and "
            f"globus-compute refuses a start until it is older than {window:.0f} s — three heartbeats): hpc-bridge "
            f"waited {waited:.0f} s, saw no live instance refresh it, and started the endpoint again. ")
        return out2

    async def _await_endpoint_id(self, name: str) -> str:
        """`endpoint_id`, polled for up to `_START_REGISTER_WAIT_S` after a fresh start: the detached
        daemon registers (and the UUID appears in `list`) a few seconds after `start` returns."""
        deadline = time.monotonic() + _START_REGISTER_WAIT_S
        while True:
            try:
                return await self.endpoint_id(name)
            except RuntimeError as exc:
                if "could not find endpoint" not in str(exc) or time.monotonic() >= deadline:
                    raise
            await _sleep(_START_REGISTER_POLL_S)

    async def stop(self, name: str) -> tuple[int, str]:
        """`globus-compute-endpoint stop <name>` — returns (rc, stderr). Bounded: a fresh SSH to a loaded
        login node is slow, don't let it hold teardown hostage. rc 255 is ssh itself failing (no
        connection / denied) — the caller must treat that as "nothing happened", not "stopped". A
        non-zero gce rc can still mean the daemon died (a psutil traceback on the way out): the caller
        re-checks `status`. On a login node other than the endpoint's it does nothing: WrongLoginNode."""
        rc, out, err = await self._gce("stop", name, timeout=_TEARDOWN_SSH_S, on_node=name)
        return rc, (err or out).strip()

    async def delete(self, name: str) -> bool:
        """`globus-compute-endpoint delete --yes <name>`: remove the endpoint's directory and its web
        registration. True when the CLI reported success. (Teardown used to stop only: the endpoint dir
        and registration stayed behind and the next connect silently re-adopted it — live 2026-09-04.)
        On a login node other than the endpoint's it does nothing: WrongLoginNode."""
        rc, out, err = await self._gce("delete", "--yes", name, timeout=_TEARDOWN_SSH_S, on_node=name)
        if rc == 0:
            return True
        if "currently running" not in (out + err).lower():
            return False
        # `stop` returns before the daemon has exited on a slow filesystem (Expanse, live 2026-09-04) and
        # `delete` refuses a running endpoint: wait for it to land, then force — the manager has been told to
        # stop and its blocks are cancelled by marker regardless.
        for _ in range(8):
            await _sleep(2.5)
            if await self.status(name) != "running":
                break
        rc, _out, _err = await self._gce("delete", "--yes", name, timeout=_TEARDOWN_SSH_S, on_node=name)
        if rc == 0:
            return True
        rc, _out, _err = await self._gce("delete", "--yes", "--force", name, timeout=_TEARDOWN_SSH_S, on_node=name)
        return rc == 0

    async def remove_uep_dirs(self, endpoint_id: str, name: str | None = None) -> None:
        """Remove this endpoint's per-worker `uep.<uuid>.*` dirs, which `gce delete` leaves behind.
        UUID-gated like `clean_uep_pidfiles`; best-effort — but where `_node_check` refuses (another login node, the
        manager of `name` not known stopped) it does nothing and raises WrongLoginNode."""
        if not _UUID_RE.match(endpoint_id):
            return
        try:
            rm = f'rm -rf "{self.remote_dir}"/uep.{endpoint_id}.*'
            rc, _out, err = await ssh_exec(self.target, self._node_check(name) + rm, timeout=_TEARDOWN_SSH_S)
        except Exception:  # noqa: BLE001 - cleanup must never break teardown
            return
        self._raise_if_wrong_node(rc, err)

    async def clean_uep_pidfiles(self, endpoint_id: str) -> None:
        """Remove stale per-UEP daemon.pid files left by force-killed workers, so a later rebuild's
        fresh user-endpoints don't hit "Another instance is running. Refusing to start." -> exit 73
        (#37). Scoped to this endpoint's UEP dirs by its UUID; best-effort (never raises)."""
        if not _UUID_RE.match(endpoint_id):
            return  # not a plain UUID -> don't build a remote glob from it
        # endpoint_id is a validated UUID (no shell metacharacters); the glob expands remotely, and
        # `rm -f` is silent when it matches nothing (a clean endpoint).
        check = self._node_check(self.steps_on_node) if self.steps_on_node else ""   # (another node: nothing done)
        try:
            await ssh_exec(
                self.target,
                f'{check}rm -f "$HOME"/.globus_compute/uep.{endpoint_id}.*/daemon.pid',
                timeout=_TEARDOWN_SSH_S,
            )
        except Exception:  # noqa: BLE001 - cleanup must never break teardown
            pass

    async def wipe_storage_db(self, name: str | None = None) -> bool:
        """Remove the seeded credential from the remote host. True only when the remote `rm` succeeded —
        teardown's "token copy removed" is spoken from this, never assumed. Where `_node_check` refuses (another login
        node, the manager of `name` not known stopped) it does nothing: WrongLoginNode."""
        rc, _out, err = await ssh_exec(self.target, self._node_check(name) + f'rm -f "{self.remote_dir}/storage.db"',
                                       timeout=_TEARDOWN_SSH_S)
        self._raise_if_wrong_node(rc, err)
        return rc == 0

    async def wipe_storage_db_if_stopped(self, name: str) -> tuple[Literal["removed", "manager", "failed"], str]:
        """The token store hpc-bridge seeded, removed with no endpoint id known (a teardown after a first bring-up that
        failed: #219) — only while no endpoint in that home has a `daemon.pid`, checked in the same command as the
        `rm`. The store is the home's, shared by every endpoint there, whatever its name (review round 1: another
        name's manager was left on no store); a running manager always has one (a stale one a crash left, or a user
        endpoint's, refuses too), as `_node_check` reads a manager stopped. From any login node: the home is shared.
        `name`: the endpoint whose teardown this is (checked like every name hpc-bridge puts in a command). `find -H`:
        ~/.globus_compute may be a symlink to project space (a small home quota), and `find` does not descend into a
        symlinked starting point otherwise — it saw no pid file there (review round 3). Live is
        judged as globus-compute judges it, by the file's age: a live instance touches its pid file every 15 s, and
        globus-compute counts one stale after three heartbeats (90 s by default) — one untouched for `_PID_LIVE_MIN`
        minutes (`find -mmin`, GNU and BSD alike) is a stale file a killed worker left (#37: `clean_uep_pidfiles`), and
        is ignored (review round 2: one of an endpoint long deleted refused every teardown). A `find` that fails
        checks nothing, and nothing is removed. ("removed", "") when the `rm` succeeded (or there is no
        ~/.globus_compute); ("manager", the first fresh pid file) when one was there and nothing was removed;
        ("failed", the ssh's, find's or the rm's own words) otherwise."""
        if not _SAFE_NAME.fullmatch(name):   # the path is double-quoted for $HOME, so `$(…)` would EXECUTE remotely
            raise ValueError(f"unsafe endpoint name {name!r}: must match [A-Za-z0-9][A-Za-z0-9_.-]{{0,63}}")
        script = (f'd="{self.remote_dir}"; [ -d "$d" ] || exit 0; '
                  f'ps=$(find -H "$d" -mindepth 2 -maxdepth 2 -name daemon.pid -mmin -{_PID_LIVE_MIN}) || exit 4; '
                  "p=$(printf '%s\\n' \"$ps\" | head -n 1); "
                  f'if [ -n "$p" ]; then echo "{_MANAGER_PID} ${{p#"$HOME"/}}"; exit 3; fi; rm -f "$d/storage.db"')
        rc, out, err = await ssh_exec(self.target, script, timeout=_TEARDOWN_SSH_S)
        if (m := re.search(rf"{_MANAGER_PID} (.+)", out or "")) is not None:
            return "manager", f"~/{m.group(1).strip()} was touched within the last {_PID_LIVE_MIN} minutes"
        if rc == 4:
            return "failed", "the pid files there could not be checked: " + (said_end((err or "").strip()) or "rc=4")
        return ("removed", "") if rc == 0 else ("failed", said_end((err or out or "").strip()) or f"rc={rc}")

    async def cancel_blocks(self, endpoint_id: str, scheduler: str = "slurm") -> list[str]:
        """Best-effort cancel of THIS endpoint's scheduler blocks; returns the cancelled IDs.

        An ungraceful `stop` (it can die on a psutil traceback) won't scale Parsl's block in,
        so the compute keeps its allocation until walltime. We find our blocks precisely by
        their StdOut path, which Parsl writes under the endpoint's UEP dir
        (`uep.<endpoint_id>.*`) — so we never touch another GlobusComputeEngine endpoint's
        jobs. Never raises: teardown must not crash on a flaky scheduler query."""
        marker = f"uep.{endpoint_id}"
        if scheduler == "pbs":
            return await self._cancel_blocks_pbs(marker)
        try:
            squeue = 'squeue -u "$USER" -h -O "JobID:30,StdOut:1024" 2>/dev/null'
            rc, out, _err = await ssh_exec(self.target, squeue, login=True, timeout=_TEARDOWN_SSH_S)
        except Exception:  # noqa: BLE001 - scheduler unreachable -> nothing to cancel
            return []
        if rc != 0:
            return []
        ids = [
            line.split()[0]
            for line in out.splitlines()
            if marker in line and line.split() and _JOBID.match(line.split()[0])
        ]
        if ids:
            try:
                await ssh_exec(self.target, "scancel " + " ".join(ids), login=True, timeout=_TEARDOWN_SSH_S)
            except Exception:  # noqa: BLE001 - best-effort
                pass
        return ids

    async def _cancel_blocks_pbs(self, marker: str) -> list[str]:
        """PBS variant of cancel_blocks: qstat -f -> unwrap continuations -> match marker -> qdel.

        Bare `qstat -f` (NOT `-u $USER`): on PBS Pro the -u filter suppresses full-format output
        entirely, so `qstat -f -u $USER` returns nothing and the cancel silently no-ops (caught in
        live Polaris validation). The endpoint-unique `uep.<eid>` marker scopes the match to us."""
        try:
            rc, out, _err = await ssh_exec(self.target, "qstat -f 2>/dev/null", login=True, timeout=_TEARDOWN_SSH_S)
        except Exception:  # noqa: BLE001 - scheduler unreachable -> nothing to cancel
            return []
        if rc != 0:
            return []
        out = out.replace("\n\t", "")  # qstat -f wraps a long value onto lines that start with a tab
        ids: list[str] = []
        for record in out.split("Job Id: ")[1:]:
            jid = record.split(None, 1)[0] if record.split() else ""
            if marker in record and _JOBID_PBS.match(jid):
                ids.append(jid)
        if ids:
            try:
                await ssh_exec(self.target, "qdel " + " ".join(ids), login=True, timeout=_TEARDOWN_SSH_S)
            except Exception:  # noqa: BLE001 - best-effort
                pass
        return ids

    async def endpoint_id(self, name: str) -> str:
        rc, out, err = await self._gce("list")
        if rc != 0:
            said = _cli_said(out, err)
            raise step_error(rc, f"remote list failed: {said or f'rc={rc}'}", output=said)
        for cells in self._parsed_rows(out):
            if cells[-1] == name:  # exact Endpoint Name match, not a line substring
                m = _UUID.search(cells[0])
                if m:
                    return m.group(0)
        raise RuntimeError(f"could not find endpoint {name!r} in `list` output")

    async def whoami(self) -> bool:
        """True if the remote endpoint can authenticate (storage.db usable). On failure the remote's own words are
        kept in `last_whoami_error` — seed_storage_db quotes them if it then finds a store it must not replace. Also
        notes the gce environment's python3 (`gce_python`): the interpreter seed_storage_db tries first to check
        whether a store holds tokens, since the login node's plain PATH may have none with sqlite3."""
        inner = (f"export COLUMNS={_GCE_COLUMNS}; {self._env_prefix()}{{ command -v python3 >/dev/null 2>&1 && "
                 f'echo "{_PY_SENTINEL}$(command -v python3)"; globus-compute-endpoint whoami; }}')
        rc, out, err = await ssh_exec(self.target, inner, login=True, timeout=_BOOTSTRAP_SSH_S)
        kept = []
        for line in (out or "").splitlines():
            if line.startswith(_PY_SENTINEL):
                self.gce_python = line[len(_PY_SENTINEL):].strip() or None
            else:
                kept.append(line)
        out = "\n".join(kept)
        self.last_whoami_error = None if rc == 0 else ((err or out or "").strip() or f"rc={rc}")
        return rc == 0

    def rebind(self, host: str, route: SshRoute | None = None) -> None:
        """Pin this CLI to a specific login node — `host`, as `_routable_pin` returned it — for reconnect and teardown.
        ssh still connects to the ALIAS, with only its HostName overridden (`SshTarget.ssh_alias`): the alias's Port,
        User, ProxyJump and IdentityFile still apply, and its ControlMaster is keyed apart from the pinned one's (%C).
        The host KEY is still checked against the name the user trusted (HostKeyAlias), so a pin cannot redirect to a
        different machine. known_hosts keys it by the RESOLVED HostName (`globus1` stores its key under
        `globus1.cs.uchicago.edu`: live 2026-09-04) — `[HostName]:port` off port 22 — hence `ssh -G` (`route`)."""
        alias = self.target.ssh_alias or self.target.host
        trusted = self.target.host_key_alias or (route or _ssh_route(alias)).known_hosts_name
        self.target = replace(self.target, host=host, ssh_alias=alias, host_key_alias=trusted)


# The COMPUTE user endpoint (both templates) exits once idle (`idle_heartbeats_soft`, Profile.uep_idle_heartbeats;
# its hard idle limit then applies too), and its config carries `hpcb_block`: a number hpc-bridge changes per block
# request (warmth._fresh_block). The web service keys a user endpoint on its config, so each block request gets a
# FRESH user endpoint and every pilot is its first: one cancelled, or dead before it connects, reads MISSING to parsl,
# which then fails our queued check (bad state) instead of starting another block for it — live 2026-10-16,
# `queued_check_relaunch`. An endpoint configured before that change has neither line, and is never given fresh user
# endpoints (`fresh_ueps`): one of its user endpoints would never exit.
# The number also reaches that user endpoint's OWN log: globus-compute-endpoint 4.18 writes nothing into a user
# endpoint's directory that names its config (the rendered config goes to the process on stdin and into its log only
# under `debug: true`; endpoint.json holds only its own id), but it logs its `endpoint_setup` command at its start
# ("running endpoint_setup command: …"). So the line below — a no-op, `true` with the number as its argument, rendered
# `| int` so only digits ever reach that shell — names the block request in its log, and a stop can find the user
# endpoint a check of ours went to (stopping._settle_by_evidence; `logs_block_requests`). A template without it (an
# endpoint configured before this change) leaves the stop with nothing to match: it stays `draining` there.
# A block's size (hpc_bridge.resources, 2026-10-24): the Slurm template renders parsl's `cores_per_node` and
# `mem_per_node` (--cpus-per-task with one task per node, --mem=<GB>g) beside `exclusive`; a block of more than one node
# takes SimpleLauncher on both templates — ONE worker, in the batch script on the first node, from which the user's
# `srun -N<n>` / `mpiexec` reach every node as from an salloc shell (SrunLauncher would start a worker pool on every
# node as a job step that holds their CPUs; SingleNodeLauncher starts <n> pools, all on the first node). One node keeps
# SrunLauncher / SingleNodeLauncher. That launcher line marks a template that takes a resource request
# (`takes_resources`); an endpoint configured before it renders none of it, and a request there is refused.
# `strategy_period: 5` (both templates; 30 on endpoints configured before this change): a new user endpoint scales
# out only on its first scaling pass, one period after it starts, and a first SSH result pays that wait twice
# (login shape, then compute). It is not the scheduler query rate (parsl polls Slurm/PBS at most every 60 s).
# warmth._IDLE_GRACE_S is two of these passes plus 5 s; a test ties them.
_SLURM_TEMPLATE = """\
{% if compute | default(true) %}
# hpc-bridge block request {{ hpcb_block | default(0) | int }}
idle_heartbeats_soft: @@IDLEHB@@
endpoint_setup: "true hpcb_block={{ hpcb_block | default(0) | int }}"
{% endif %}
engine:
  type: GlobusComputeEngine
  run_in_sandbox: true
  max_workers_per_node: {{ max_workers_per_node | default(@@MAXW@@) }}
{% if drain_period is defined and drain_period %}
  drain_period: {{ drain_period | int }}
{% endif %}
  address:
    type: address_by_interface
    ifname: {{ interface | default(@@IFACE@@) }}
{% if available_accelerators is defined and available_accelerators %}
{% if available_accelerators is iterable and available_accelerators is not string %}
  available_accelerators: [{{ available_accelerators | join(', ') }}]
{% else %}
  available_accelerators: {{ available_accelerators }}
{% endif %}
{% endif %}
  job_status_kwargs:
    max_idletime: {{ max_idletime | default(@@IDLE@@) | float }}
    strategy_period: 5
  provider:
    type: {{ provider_type | default('SlurmProvider') }}
{% if compute | default(true) %}
    partition: {{ partition | default(@@PARTITION@@) }}
    account: {{ account | default(@@ACCOUNT@@) }}
    walltime: {{ walltime | default(@@WALLTIME@@) }}
    nodes_per_block: {{ nodes_per_block | default(@@NODES@@) }}
{% if cores_per_node is defined and cores_per_node %}
    cores_per_node: {{ cores_per_node }}
{% endif %}
{% if mem_per_node is defined and mem_per_node %}
    mem_per_node: {{ mem_per_node }}
{% endif %}
    worker_init: {{ worker_init | default(@@WORKER_INIT@@) }}
    launcher:
      type: {{ 'SimpleLauncher' if (nodes_per_block | default(@@NODES@@) | int) > 1 else 'SrunLauncher' }}
    init_blocks: {{ init_blocks | default(@@EAGER@@) }}
    min_blocks: 0
    max_blocks: {{ max_blocks | default(@@MAXBLK@@) }}
{% if exclusive is defined and exclusive is not none %}
    exclusive: {{ 'true' if exclusive else 'false' }}
{% endif %}
{% if scheduler_options is defined and scheduler_options %}
    scheduler_options: {{ scheduler_options }}
{% endif %}
{% else %}
    init_blocks: 1
    min_blocks: 0
    max_blocks: {{ max_blocks | default(@@MAXBLK@@) }}
{% endif %}
"""

# PBS: `account:` is emitted ONLY when non-empty. parsl's PBSProProvider adds `-A <account>` whenever the value is not
# None, so an empty string produced a bare `-A` and qsub took the SCRIPT PATH as the account name, then read the script
# from stdin — an empty "STDIN" job that exited 127, which the pilot probe then reported as "never submitted" (found on
# the fake OpenPBS cluster, 2026-09-06: every facility we had met before required an account, so it never showed).
_PBS_TEMPLATE = """\
{% if compute | default(true) %}
# hpc-bridge block request {{ hpcb_block | default(0) | int }}
idle_heartbeats_soft: @@IDLEHB@@
endpoint_setup: "true hpcb_block={{ hpcb_block | default(0) | int }}"
{% endif %}
engine:
  type: GlobusComputeEngine
  run_in_sandbox: true
  max_workers_per_node: {{ max_workers_per_node | default(@@MAXW@@) }}
{% if drain_period is defined and drain_period %}
  drain_period: {{ drain_period | int }}
{% endif %}
  address:
    type: address_by_interface
    ifname: {{ interface | default(@@IFACE@@) }}
{% if available_accelerators is defined and available_accelerators %}
{% if available_accelerators is iterable and available_accelerators is not string %}
  available_accelerators: [{{ available_accelerators | join(', ') }}]
{% else %}
  available_accelerators: {{ available_accelerators }}
{% endif %}
{% endif %}
  job_status_kwargs:
    max_idletime: {{ max_idletime | default(@@IDLE@@) | float }}
    strategy_period: 5
  provider:
    type: {{ provider_type | default('PBSProProvider') }}
{% if compute | default(true) %}
{% if (account | default(@@ACCOUNT@@)) not in ("", '""', none) %}
    account: {{ account | default(@@ACCOUNT@@) }}
{% endif %}
    queue: {{ partition | default(@@PARTITION@@) }}
    walltime: {{ walltime | default(@@WALLTIME@@) }}
    nodes_per_block: {{ nodes_per_block | default(@@NODES@@) }}
{% if cpus_per_node is defined and cpus_per_node %}
    cpus_per_node: {{ cpus_per_node }}
{% endif %}
{% if select_options is defined and select_options %}
    select_options: {{ select_options }}
{% endif %}
    worker_init: {{ worker_init | default(@@WORKER_INIT@@) }}
    launcher:
      type: {{ 'SimpleLauncher' if (nodes_per_block | default(@@NODES@@) | int) > 1 else 'SingleNodeLauncher' }}
    init_blocks: {{ init_blocks | default(@@EAGER@@) }}
    min_blocks: 0
    max_blocks: {{ max_blocks | default(@@MAXBLK@@) }}
{% if scheduler_options is defined and scheduler_options %}
    scheduler_options: {{ scheduler_options }}
{% endif %}
{% else %}
    init_blocks: 1
    min_blocks: 0
    max_blocks: {{ max_blocks | default(@@MAXBLK@@) }}
{% endif %}
"""


# The compute branch's idle-exit line (this plugin's templates; an endpoint configured earlier has none).
_IDLE_HEARTBEATS_LINE = re.compile(r"^\s*idle_heartbeats_soft:\s*(\d+)\s*$", re.M)


# The compute branch's block-request line (this plugin's templates; one configured before it has none).
_BLOCK_REQUEST_LINE = re.compile(
    r'^\s*endpoint_setup: "true hpcb_block=\{\{ hpcb_block \| default\(0\) \| int \}\}"\s*$', re.M)
# What that line writes into the user endpoint's own log at its start (globus-compute-endpoint's Endpoint._run_command:
# `running endpoint_setup command: <command>`), the number appended: what a stop's evidence matches (scheduler_ops).
BLOCK_REQUEST_LOG = "running endpoint_setup command: true hpcb_block="
# The block-request numbers warmth._fresh_block draws (and a record may carry back): a positive whole number below
# 2**48, so the template renders it as digits only (`| int`) and JSON keeps it exact.
BLOCK_MAX = 2 ** 48


def block_number(value: object) -> int | None:
    """A block-request number as hpc-bridge draws it, or None — anything else (a string an earlier plugin drew, a bool,
    a value out of range) names no user endpoint a stop or a probe can find. The one rule for every reader."""
    if isinstance(value, int) and not isinstance(value, bool) and 0 < value < BLOCK_MAX:
        return value
    return None


# The compute branch's `init_blocks` default, as `config_template` writes it (`@@EAGER@@`: 1 in interactive mode, 0 in
# batch); the login branch's literal `init_blocks: 1` is not this line.
_INIT_BLOCKS_LINE = re.compile(r"^\s*init_blocks: \{\{ init_blocks \| default\((\d+)\) \}\}\s*$", re.M)


def compute_init_blocks(template: object) -> int | None:
    """The `init_blocks` an endpoint's published UEP template gives a compute user endpoint by default — how many blocks
    each new life of one submits at once, task or not — or None when that is not read exactly once."""
    found = _INIT_BLOCKS_LINE.findall(str(template or ""))
    return int(found[0]) if len(found) == 1 else None


def logs_block_requests(template: object) -> bool:
    """Whether an endpoint's published UEP template writes each block request's number into its compute user endpoint's
    own log (the `endpoint_setup` line above): only then can a stop tell which user endpoint a check of ours went to."""
    return _BLOCK_REQUEST_LINE.search(str(template or "")) is not None


_SELECT_LINE = re.compile(r"^\s*select_options: \{\{ select_options \}\}\s*$", re.M)
# The launcher line both templates carry since resource requests (2026-10-24): SimpleLauncher for a block of several
# nodes. A template with it renders cores_per_node / mem_per_node (Slurm) and the launcher a block of N nodes needs.
_RESOURCES_LINE = re.compile(
    r"^\s*type: \{\{ 'SimpleLauncher' if \(nodes_per_block \| default\(\d+\) \| int\) > 1 ", re.M)


def takes_resources(template: object) -> bool:
    """Whether an endpoint's published UEP template renders a resource request (this plugin's, 2026-10-24): one
    configured before it asks for whole nodes (or the registry's `exclusive`) and launches a worker on every node of a
    multi-node block, whatever the config carries — so a request there is refused, never silently dropped."""
    return _RESOURCES_LINE.search(str(template or "")) is not None


# Batch phase 3a: the lines a campaign pool needs rendered (both templates, 2026-12-01) — the engine's `drain_period`
# (parsl's manager stops taking tasks that many seconds after it starts, so every task it takes has the block's room
# for its whole bound: pool_terms.drain_period_s) and the job-status `max_idletime` (the pool's own idle release,
# 120 s on SSH, raised to a queue's minimum charge). An endpoint configured before renders neither: its blocks would
# drain never and idle-release at the endpoint's own window, so a campaign there is refused (`stale_template`).
_DRAIN_LINE = re.compile(r"^\s*drain_period: \{\{ drain_period \| int \}\}\s*$", re.M)
_IDLE_RENDERED_LINE = re.compile(r"^\s*max_idletime: \{\{ max_idletime \| default\(", re.M)


def takes_pools(template: object) -> bool:
    """Whether an endpoint's published UEP template renders what a campaign pool needs (this plugin's, batch phase
    3a): its `drain_period` and its own `max_idletime`."""
    text = str(template or "")
    return _DRAIN_LINE.search(text) is not None and _IDLE_RENDERED_LINE.search(text) is not None


def takes_select_options(template: object) -> bool:
    """Whether an endpoint's published UEP template renders `select_options` into its PBS provider (this plugin's,
    2026-10-20): one configured before it gets parsl's bare select=<nodes>:ncpus=… whatever the config carries."""
    return _SELECT_LINE.search(str(template or "")) is not None


def gives_fresh_ueps(template: object) -> bool:
    """Whether an endpoint's published UEP template lets an idle compute user endpoint EXIT (`idle_heartbeats_soft`
    above 0): only then may hpc-bridge start a fresh one per block request (warmth._fresh_block) — under a template
    without it (an earlier plugin's, or one set to 0) each would stay running on the login node for good."""
    m = _IDLE_HEARTBEATS_LINE.search(str(template or ""))
    return m is not None and int(m.group(1)) > 0


# Our template's worker_init line; its default literal is the endpoint's own worker_init as configured (one JSON
# encoding from plugins up to 0.1.23, two since).
_WORKER_INIT_LINE = re.compile(r"^\s*worker_init: \{\{ worker_init \| default\((.+)\) \}\}\s*$", re.M)


def configured_worker_init(template: object, *, prefer: str | None = None) -> str | None:
    """The worker_init an endpoint was configured with, read from its published UEP template (`get_endpoint_metadata`
    → `user_config_template`), or None when that is not one of ours or cannot be read. The default is encoded once
    (plugins up to 0.1.23) or twice (since): when a once-encoded value is itself a JSON string, both readings are
    possible, and the one equal to `prefer` (the profile's worker_init) wins; else the twice-encoded reading."""
    if not isinstance(template, str):
        return None
    m = _WORKER_INIT_LINE.search(template)
    if m is None:
        return None
    try:
        value = json.loads(m.group(1))
    except ValueError:
        return None
    if not isinstance(value, str):
        return None
    readings = [value]
    if len(value) >= 2 and value[0] == value[-1] == '"':
        try:
            inner = json.loads(value)
        except ValueError:
            inner = None
        if isinstance(inner, str):
            readings.insert(0, inner)
    if prefer is not None and prefer in readings:
        return prefer
    return readings[0]


# ---------------------------------------------------------------- the facility


class SlurmFacility:
    """A Globus Compute endpoint on a remote Slurm cluster, provisioned over SSH."""

    def __init__(
        self,
        profile: MachineProfile,
        cli: RemoteEndpointCLI,
        *,
        client_factory=None,
        store: LoginNodeStore | None = None,
        alias: str | None = None,
        auth_method: str = "ssh-key",
    ) -> None:
        self.profile = profile
        self.cli = cli
        self.name = profile.name
        self._client_factory = client_factory or self._default_client
        self.store = store
        self.alias = alias
        # The catalog entry's `auth_method` ("ssh-key" | "mfa-otp"): the ops that MUST SSH (bootstrap, teardown)
        # consult it to raise the one-time-code handoff BEFORE a failing attempt, instead of after one.
        self.auth_method = auth_method
        # The endpoint's own configured worker_init (adopt_endpoint read it, or provision started it with the
        # profile's), sent with every task in place of the profile's: its blocks keep the environment its manager was
        # started with, and teardown runs the CLI there. None ⇒ unknown, the profile's is sent.
        self.endpoint_worker_init: str | None = None
        self.worker_init_note = ""  # set when the endpoint's own differs from this facility's env_setup
        self._adopted: str | None = None  # the endpoint id whose worker_init is known (READ, or started here)
        self._past_dead_pin: str | None = None  # a repair's pinned node that did not answer (repair_endpoint_env)
        # the pinned target a teardown left to ride the alias's master (`ride_master_on_node`): restored after it
        self._ridden_from: SshTarget | None = None
        # endpoint ids a new laptop's reattach found online but whose login worker never answered (connect: the
        # session's AppCtx.ghost_endpoints): `find_online_endpoint` never re-adopts them
        self.ghosts: set[str] = set()
        # Whether the bound endpoint's template is one that gives each block request its own compute user endpoint and
        # lets it exit when idle (this plugin's: `idle_heartbeats_soft` on the compute branch). Read with the
        # worker_init (adopt_endpoint), set when provision writes it; False until known — a template of an earlier
        # plugin keeps one compute user endpoint, which never exits (warmth._fresh_block).
        self.fresh_ueps = False
        # Whether that template also names each block request in its compute user endpoint's own log (this plugin's:
        # the `endpoint_setup` line), so a stop can find the user endpoint a check went to. Known with `fresh_ueps`.
        self.logs_block_requests = False
        # The `init_blocks` a compute user endpoint starts with by default (0 in batch mode, 1 in interactive), read
        # with the rest; None: unknown. With 1, ANY new life of a user endpoint submits a block, task or not, so a stop
        # does not settle a check by its user endpoint's fate there (stopping._settle_by_evidence).
        self.compute_init_blocks: int | None = None
        # Said at connect when the profile carries select_options and the running endpoint's template does not render
        # them (`takes_select_options`): its blocks would get parsl's bare select, and only a fresh configure fixes it.
        self.select_note = ""
        # Whether the bound endpoint's template renders a resource request (`takes_resources`: cores, memory, the
        # launcher a multi-node block needs) — set when provision writes it, read with the rest by adopt_endpoint; None
        # until known. Only True gets the default slice of a per-core partition (hpc_bridge.resources); a request on an
        # endpoint whose template does not take it is refused (teardown and connect again to configure it).
        self.takes_resources: bool | None = None
        # Whether its compute blocks ask their partition's block memory (`PartitionShape.block_memory_mb`, D1 of PR
        # #383): only with stewards on — the binding sets it from the server's flag (stewards.bind_facility); off, the
        # blocks are byte for byte what they were.
        self.block_memory = False
        # Whether it renders what a campaign pool needs (`takes_pools`, batch phase 3a: drain_period, max_idletime);
        # None until known. A campaign on an endpoint whose template does not is refused (`stale_template`).
        self.takes_pools: bool | None = None
        # The endpoints whose manager a teardown's stop signalled and still saw running past its wait (`_teardown`):
        # on the next teardown that sees it so again, it is stuck, not shutting down (review round 1: "again in a
        # minute" on every call, forever). Cleared for an endpoint once a teardown stops its manager, and whenever
        # `provision` starts one (review round 2: a later manager of the same id was "stuck" on its first slow stop)
        self._outlived_stop: set[str] = set()

    @property
    def scratch_root(self) -> str | None:
        return self.profile.scratch_root

    @property
    def account_required(self) -> bool:
        """The account floor reads this on every facility (a facility MEP sets it too): the entry's flag."""
        return self.profile.account_required

    @property
    def partitions(self) -> tuple[PartitionShape, ...]:
        """What discovery or the registry saw of each partition (hpc_bridge.resources reads it)."""
        return self.profile.partitions

    @property
    def quick_partition(self) -> dict[str, str]:
        """The registry's quick-start queue by the block's partition (hpc_bridge.queues reads it)."""
        return dict(self.profile.quick_partition)

    @property
    def allocation_units(self) -> AllocationUnits | None:
        """The registry's allocation unit in Slurm's billing (hpc_bridge.terms quotes a block's cost in it)."""
        return self.profile.allocation_units

    @property
    def scheduler(self) -> str:
        return self.profile.scheduler

    async def adopt_endpoint(self, endpoint_id: str) -> None:
        """Learn the bound endpoint's own worker_init from its published template, once per endpoint id (best-effort:
        unreadable ⇒ the profile's is sent, as before). An edited env_setup does not reach a reused endpoint's blocks —
        its manager and UEP template still run the old one — so `worker_init_note` says so. A difference that is only
        the upgrade-on-read (a line an earlier hpc-bridge generated, which this plugin reads as its short line) is not
        an edit and gets no note."""
        if endpoint_id == self._adopted:
            return
        self.endpoint_worker_init, self.worker_init_note, self.fresh_ueps = None, "", False
        self.select_note = ""
        self.logs_block_requests, self.compute_init_blocks = False, None
        self.takes_resources = None
        self.takes_pools = None
        try:
            md = await endpoint_metadata(self._client_factory, endpoint_id)
        except Exception:  # noqa: BLE001 - metadata is a courtesy: the profile's worker_init is the fallback; retried
            return
        self._adopted = endpoint_id  # only a read that SUCCEEDED is cached (a cancel or an error is tried again)
        tmpl = md.get("user_config_template")
        # only a template READ says what it renders: metadata without one says nothing about select_options
        if (self.profile.select_options and self.profile.scheduler == "pbs" and isinstance(tmpl, str) and tmpl.strip()
                and not takes_select_options(tmpl)):
            self.select_note = (
                f"this endpoint was configured before hpc-bridge wrote select_options into its template, so its blocks "
                f"ask for select=<nodes>:ncpus=… without {self.profile.select_options[:60]!r}: teardown_endpoint, then "
                "connect_facility, to configure it again with them. ")
        self.fresh_ueps = gives_fresh_ueps(md.get("user_config_template"))
        self.logs_block_requests = logs_block_requests(md.get("user_config_template"))
        # only a template READ says what it renders (metadata without one: not known, as for select_note)
        if isinstance(tmpl, str) and tmpl.strip():
            self.takes_resources = takes_resources(tmpl)
            self.takes_pools = takes_pools(tmpl)
        self.compute_init_blocks = compute_init_blocks(md.get("user_config_template"))
        own = configured_worker_init(md.get("user_config_template"), prefer=self.profile.worker_init)
        if own is None:
            return
        self.endpoint_worker_init = own
        # the default venv spelled `/home/<user>/…` (plugins up to 0.1.25) is the upgrade too, not an edit
        user = getattr(getattr(self.cli, "target", None), "user", None) or ""
        same = spelled_as_default(migrate_env_setup(own), user=user)
        if own != self.profile.worker_init and same != self.profile.worker_init:
            self.worker_init_note = (
                "this endpoint was started with a different env_setup than this facility's current one, and its "
                "blocks keep the one it was started with. Only if its blocks fail or you changed env_setup or "
                "venv_dir: teardown_endpoint, then connect_facility, to start it with the current one. ")
            if endpoint_venv.is_line(migrate_env_setup(own)) and not endpoint_venv.is_line(self.profile.worker_init):
                # hpc-bridge's own line replaced by an empty or hand-written one, on a running endpoint (live on
                # globus1, 2026-10-13: an agent emptied env_setup to "fix" an architecture mismatch)
                self.worker_init_note += (
                    "WARNING: the current env_setup is not hpc-bridge's own line, and this endpoint is running from "
                    "hpc-bridge's venv. hpc-bridge neither builds nor checks a venv for it, so a new bring-up with it "
                    "fails unless it provides globus-compute-endpoint itself. It cannot fix a pilot that says its venv "
                    "does not run on the compute nodes' architecture (that notice says what can). Teardown still "
                    "stops this endpoint through the venv it was started with. ")

    @property
    def _blocks_worker_init(self) -> str:
        """What its blocks run first: the endpoint's own worker_init where it is known, else the profile's."""
        return self.endpoint_worker_init if self.endpoint_worker_init is not None else self.profile.worker_init

    @property
    def block_setup(self) -> str:
        """That for a job hpc-bridge submits itself, which runs no endpoint worker (`endpoint_venv.site_setup`)."""
        return endpoint_venv.site_setup(self._blocks_worker_init)

    def dispatch_uec(self, uec: dict) -> dict:
        """The config sent with a task: the endpoint's own worker_init when known (see adopt_endpoint), and — on the
        compute shape — the block's size as this scheduler's template renders it (hpc_bridge.resources: a slice's
        cores, memory and GPUs, or whole nodes; the request keeps hpc-bridge's names in the runtime config, mapped only
        here). The block's workers follow it (batch row sizing): a block derived from a batch's rows runs its slots + 1
        (`resources.WORKERS`, carried in the runtime config and mapped here); any other runs one per core it holds —
        the cores asked, or a whole node's as the partition says — and a whole node of unknown cores the ceiling
        (sizing.WORKER_CEILING), which parsl caps at the CPUs it counts there. A block's steward (stewards.KEY, carried
        in the runtime config and popped here, never sent as it is) becomes worker_init text, after the endpoint's own
        worker_init is chosen: `<its snippet>; <that worker_init>` (stewards.into_wire). A config without the key is
        sent exactly as before."""
        from .. import stewards

        steward = uec.get(stewards.KEY)
        if stewards.KEY in uec:
            uec = {k: v for k, v in uec.items() if k != stewards.KEY}
        if self.endpoint_worker_init is not None and "worker_init" in uec:
            uec = {**uec, "worker_init": self.endpoint_worker_init}
        if not uec.get("compute"):
            return uec
        from .. import resources, sizing

        size = self.block_size(uec)
        derived = uec.get(resources.WORKERS)
        workers = derived if isinstance(derived, int) and not isinstance(derived, bool) and derived > 0 else (
            size.cores or sizing.WORKER_CEILING)
        uec = {**{k: v for k, v in uec.items() if k != resources.WORKERS}, "max_workers_per_node": workers}
        if self.profile.scheduler == "pbs":
            wire = resources.pbs_wire(uec, size, resources.shape_of(self.profile.partitions, uec.get("partition")))
        else:
            wire = resources.slurm_wire(uec, size)
        if steward is None:
            return wire
        return stewards.into_wire(wire, steward, own_default=self._blocks_worker_init)

    def block_size(self, uec: dict) -> Any:
        """What the compute config `uec` asks for gets on this facility (hpc_bridge.resources.effective)."""
        from .. import resources

        shape = resources.shape_of(self.profile.partitions, uec.get("partition"))
        cpus = self.profile.cpus_per_node if self.profile.scheduler == "pbs" else None
        size = resources.effective(uec, shape, channel="ssh", takes=self.takes_resources, profile_cpus=cpus,
                                   scheduler=self.profile.scheduler)
        if self.block_memory and self.takes_resources is True:   # stewards on (D1): as sent, as said
            size = resources.with_block_memory(size, shape, self.profile.scheduler or "slurm")
        return size

    def config_template(self, hpc: Profile) -> tuple[str, dict]:
        """Return (jinja_template_str, default_user_opts) for the UEP template.

        ONE template serves every shape: provider.type and resources are Jinja
        variables rendered per task from user_endpoint_config (see shapes.py). Defaults
        come from the MachineProfile so a bare submit still resolves. min_blocks is
        always 0 (+ max_idletime) so an idle slurm block self-releases — the cost net,
        validated live on Anvil. LocalProvider ignores the slurm keys.

        Profile defaults are injected as json.dumps'd literals via sentinel
        substitution (not %-formatting) so values containing quotes/%/braces can't
        break Jinja compilation.

        Two render-time invariants imposed by the endpoint manager (`render_config_user_template`
        → `_sanitize_user_json`), both learned by live debugging:
        - It json.dumps's every *string* user_opt, so `"SlurmProvider"` arrives as
          `'"SlurmProvider"'`. Branch on the BOOLEAN `compute` (bools pass through the
          sanitizer unchanged), never a string equality — a string compare silently fails
          and drops the whole provider block.
        - Because the sanitizer already quotes strings, the template must NOT also `| tojson`
          a string value (worker_init, scheduler_options) — that double-encodes it (embedded
          quotes) and breaks the worker. The json.dumps'd defaults are pre-quoted to match."""
        p = self.profile
        eager = 1 if hpc.mode == "interactive" else 0
        template = _PBS_TEMPLATE if p.scheduler == "pbs" else _SLURM_TEMPLATE
        subs = {
            "@@MAXW@@": str(p.max_workers_per_node),
            "@@IFACE@@": json.dumps(p.interface),
            "@@IDLE@@": repr(float(hpc.max_idletime_s)),
            "@@IDLEHB@@": str(hpc.uep_idle_heartbeats),
            "@@PARTITION@@": json.dumps(p.partition),
            "@@ACCOUNT@@": json.dumps(p.account),
            "@@WALLTIME@@": json.dumps(p.walltime),
            # Encoded twice, so the default reaches the YAML as a quoted scalar, as a sanitized UEC value does (a plain
            # one breaks on the `: ` hpc-bridge's env_setup line contains). It is the fallback for a task whose config
            # carries no worker_init; `configured_worker_init` reads it back (either encoding).
            "@@WORKER_INIT@@": json.dumps(json.dumps(p.worker_init)),
            "@@EAGER@@": str(eager),
            "@@NODES@@": str(p.nodes_per_block),
            "@@MAXBLK@@": str(p.max_blocks),
        }
        for token, value in subs.items():
            template = template.replace(token, value)
        # These ride every task's user_endpoint_config. `worker_init` is the profile's here; `dispatch_uec` sends the
        # endpoint's OWN configured one instead once `adopt_endpoint` has read it.
        defaults: dict = {
            "interface": p.interface,
            "partition": p.partition,
            "account": p.account,
            "walltime": p.walltime,
            "worker_init": p.worker_init,
            "max_workers_per_node": p.max_workers_per_node,
            "nodes_per_block": p.nodes_per_block,
            "max_blocks": p.max_blocks,
        }
        if p.scheduler_options is not None:
            defaults["scheduler_options"] = p.scheduler_options
        if p.available_accelerators is not None:
            defaults["available_accelerators"] = p.available_accelerators
        if p.cpus_per_node is not None:
            defaults["cpus_per_node"] = p.cpus_per_node
        if p.select_options is not None and p.scheduler == "pbs":
            defaults["select_options"] = p.select_options
        if p.exclusive is not None and p.scheduler == "slurm":
            defaults["exclusive"] = p.exclusive
        # `gpus_per_node` (the route's default GPUs) is no default of every shape's: the compute blocks take it by their
        # partition (terms.with_default_gpus), the login shape never
        return template, defaults

    async def bootstrap(self, hpc: Profile) -> EndpointHandle:
        """Full first-run bootstrap: ensure remote creds, provision, and record the
        login-node FQDN so later sessions reconnect direct-to-node.

        The FQDN is captured in the same SSH connection that starts the daemon (the
        alias round-robins, so a separate probe could name the wrong node). A reused
        already-running endpoint keeps its prior recorded node; reconciling a stale or
        dead pin is deferred. Idempotent: seeds storage.db only if the remote can't
        already authenticate, and reuses a running endpoint.

        SSH-once: before any SSH, ask the Globus web service whether an endpoint we own is
        already online and reuse it over AMQP — zero SSH, so an MFA facility isn't re-auth'd.
        Only when none is online do we fall through to the one allowed SSH bootstrap below."""
        reused = await self.find_online_endpoint(self.profile.endpoint_name)
        if reused is not None:
            return EndpointHandle(endpoint_id=reused, name=self.profile.endpoint_name, reused=True)
        self._check_store()   # before anything on the login node: a record that cannot be written stops it here
        # hpc-bridge's own venv, checked (and built only when the check fails) before anything runs through it
        await self._ensure_venv()
        store, alias = self.store, self.alias
        # ONE read of what an earlier run recorded, before anything below rewrites it: who placed the remote token
        # store, and which node the endpoint was pinned to (review 2026-10-05).
        prior = (store.get(alias=alias, name=self.profile.endpoint_name)
                 if store is not None and alias is not None else None)
        # an earlier run of ours placed the store — for THIS login (a record is keyed by alias + endpoint name only)
        ours = bool(prior is not None and prior.seeded_credentials and prior.user == self.cli.target.user)
        seeded = False
        if not await self.cli.whoami():
            with tempfile.TemporaryDirectory() as tmp:
                trimmed = build_minimal_storage_db(
                    src_path=Path(_get_storage_filepath()),
                    dst_path=Path(tmp) / "storage.db",
                    namespace=_resolve_namespace(),
                )
                # our OWN stale copy is refreshed (a logout, a scope change); anyone else's store is refused
                await self.cli.seed_storage_db(trimmed, replace_ours=ours)
            seeded = True
            if store is not None and alias is not None:
                # Record the seed NOW: a bootstrap that dies before provision completes (a first-connect
                # install past the ssh timeout — Expanse, live 2026-09-04) must not orphan a store we placed.
                # Carry the prior endpoint id and pin: this write must not erase them before provision runs.
                store.put(EndpointRecord(
                    endpoint_id=prior.endpoint_id if prior is not None else "",
                    login_host=prior.login_host if prior is not None else None,
                    alias=alias, user=self.cli.target.user,
                    key_path=self.cli.target.key_path, name=self.profile.endpoint_name,
                    provisioned_at=datetime.now(UTC).isoformat(), seeded_credentials=True,
                    login_node=prior.login_node if prior is not None else None,
                ))
        else:
            seeded = ours
        self._seeded_credentials = seeded  # remembered for teardown in THIS process; the store keeps it across sessions
        handle = await self.provision(hpc)
        # the node its manager runs on: where this provision started it, else (an endpoint already running, adopted)
        # the node recorded for the SAME endpoint — the steps that change its state check it (Perlmutter, 2026-12-02)
        same_ep = prior is not None and prior.endpoint_id == handle.endpoint_id
        node = handle.login_node or (prior.login_node if prior is not None and same_ep else None)
        self.cli.login_node = node
        if self.store is not None and self.alias is not None:
            # written even with no routable pin (login_host None): the record also carries WHO seeded the
            # remote token store, which teardown in a later call/session needs (live 2026-09-04: the flag
            # lived on a facility object connect rebuilds every call, so teardown never wiped)
            # An ADOPTED endpoint (already running: provision's reuse branch, or start()'s "another instance") has no
            # fresh node to report (login_host None) — keep the node we pinned when we launched it, or the next
            # session's control-plane SSH goes to the round-robin alias and orphans it (review 2026-09-05 #4; the
            # guard #79 removed when it made this write unconditional).
            # ...but only for the SAME endpoint: a re-registered one must not inherit the old one's node.
            same = prior is not None and prior.endpoint_id == handle.endpoint_id
            self.store.put(
                EndpointRecord(
                    endpoint_id=handle.endpoint_id,
                    login_host=handle.login_host or (prior.login_host if prior is not None and same else None),
                    alias=self.alias,
                    user=self.cli.target.user,
                    key_path=self.cli.target.key_path,
                    name=handle.name,
                    provisioned_at=datetime.now(UTC).isoformat(),
                    seeded_credentials=seeded,
                    login_node=node,
                )
            )
        return handle

    async def _ensure_venv(self) -> None:
        ensure = getattr(self.cli, "ensure_venv", None)
        if ensure is not None:
            await ensure()

    async def repair_endpoint_env(self, hpc: Profile, endpoint_id: str, *,
                                  wanted: Callable[[], bool] | None = None) -> tuple[str, str]:
        """A check met a user endpoint that could not import (warmth._repair_broken_env): the venv this endpoint's
        manager runs from is broken or gone. Over the bring-up's own channel, the bring-up's own path: hpc-bridge's
        venv checked and, when the check fails, built again (`ensure_venv`, as `venv_broken_repair` exercises), then —
        on the login node the endpoint is pinned to — the manager stopped through the rebuilt CLI and the endpoint
        configured and started again (`provision`). Where no pin says which node runs the manager (the round-robin
        alias), it is not stopped: a stop sent there could reach the other node and act on the shared pid file; the
        rebuilt venv at the same path serves its next user endpoints. Returns (what it did, the endpoint id).

        `wanted`: asked before anything is stopped or started — False once the session no longer holds this endpoint
        (a teardown claimed it, a connect re-bound): the repair then starts nothing (review round 2, 2026-10-31: a
        repair left running by a cancelled call registered and started the endpoint again after a teardown)."""
        name = self.profile.endpoint_name
        self.cli.venv_ready = None  # checked earlier in this process, perhaps — and deleted since
        dead = await self._ensure_venv_past_a_dead_pin()
        res = getattr(self.cli, "venv_built", None)
        what = (f"rebuilt hpc-bridge's endpoint venv {res.path} ({res.reason})" if res is not None and res.built
                else "checked hpc-bridge's endpoint venv (it works now)" if self.cli.venv is not None
                else "ran the facility's env_setup again")
        target = self.cli.target
        if dead is not None:
            return await self._restart_past_a_dead_pin(hpc, endpoint_id, dead, what, wanted)
        if getattr(target, "host_key_alias", None) in (None, target.host) and target.host == self.alias:
            return f"{what}; the endpoint was not restarted (no pin says which login node runs it)", endpoint_id
        _still_wanted(wanted, what, "stopped or started again")
        self._check_store()   # the restart is recorded (`_record_start`): a record that cannot be written stops it here
        rc, said = await self.cli.stop(name)
        if rc == 255:
            raise RuntimeError(f"{what}, but could not reach {target.host} to restart the endpoint: {said[-200:]}")
        # `stop` asks; the daemon exits when it is done (a slow filesystem: Expanse, live 2026-09-04). Started while it
        # still runs, provision would take its reuse branch and start nothing, and the answer would claim a restart
        # (review round 1, 2026-10-31): wait for the exit, by the pid file, first.
        if not await self._manager_exited(name):
            raise RuntimeError(
                f"{what}; the endpoint's manager on {target.host} was asked to stop but had not exited after "
                f"{_STOP_EXIT_WAIT_S:.0f} s, so it was not restarted (hpc-bridge tries again at the next check)")
        return await self._start_again(hpc, what, target.host, wanted)

    async def _manager_exited(self, name: str) -> bool:
        """After a `stop`: has the manager exited? Its pid file gone — an instance that exits cleanly removes it — or
        `list` no longer showing it running while the file has stopped moving (`watch_pid_file`). Polled for at most
        `_STOP_EXIT_WAIT_S`; an unreadable file is waited on."""
        waited = 0.0
        while True:
            first = await self.cli.pid_file(name)
            if first is not None and first.mtime is None:
                return True
            if first is not None and await self.cli.status(name) != "running":
                verdict, w = await self.cli.watch_pid_file(name, first, min(_PID_TOUCH_WATCH_S,
                                                                             max(0.0, _STOP_EXIT_WAIT_S - waited)))
                waited += w
                if verdict in ("gone", "quiet"):
                    return True
            elif waited < _STOP_EXIT_WAIT_S:
                step = min(_PID_POLL_S, _STOP_EXIT_WAIT_S - waited)
                await _sleep(step)
                waited += step
            if waited >= _STOP_EXIT_WAIT_S:
                return False

    async def _start_again(self, hpc: Profile, what: str, where: str,
                           wanted: Callable[[], bool] | None = None) -> tuple[str, str]:
        """`provision` after a manager is known gone, claimed as a restart only when it started one — not its reuse
        branch (a manager running after all) — and only once `list` shows it running; the node it started on is
        recorded (`_record_start`). Raises otherwise: the repair is then not done, and is tried again. Nothing is
        started for an endpoint the session no longer holds (`wanted`)."""
        _still_wanted(wanted, what, "started again")
        handle = await self.provision(hpc)
        if handle.reused:
            raise RuntimeError(f"{what}, but the endpoint's manager was still running when it was to be started again "
                               "(another instance, or one that had not exited): nothing was restarted")
        if await self.cli.status(self.profile.endpoint_name) != "running":
            raise RuntimeError(f"{what}, and started the endpoint again, but `list` does not show it running yet")
        self._record_start(handle)
        return f"{what} — the endpoint restarted on {handle.login_host or where}", handle.endpoint_id

    def _record_start(self, handle: EndpointHandle) -> None:
        """The endpoint record after a repair started the manager again: pinned to the node it started on, the token
        store's owner kept (`seeded_credentials`: teardown wipes only a store we placed). A restart past a dead pin
        wrote none, so the next session's stop and teardown went to the round-robin alias (review round 1)."""
        if self.store is None or not self.alias:
            return
        alias, ours = self.alias, bool(getattr(self, "_seeded_credentials", False))

        def started(prior: EndpointRecord | None) -> EndpointRecord:
            same = prior is not None and prior.endpoint_id == handle.endpoint_id
            return EndpointRecord(
                endpoint_id=handle.endpoint_id,
                login_host=handle.login_host or (prior.login_host if prior is not None and same else None),
                alias=alias, user=self.cli.target.user, key_path=self.cli.target.key_path, name=handle.name,
                provisioned_at=datetime.now(UTC).isoformat(),
                seeded_credentials=bool(prior is not None and prior.seeded_credentials) or ours,
                login_node=handle.login_node or (prior.login_node if prior is not None and same else None))

        self.store.update(alias=alias, name=self.profile.endpoint_name, change=started)

    def _check_store(self) -> None:
        """Before a step acts on the login node (a token store placed, a manager started): the endpoint record it will
        write can be written — tried for real (`LoginNodeStore.check`: the lock taken, the file written back), so an
        unreadable file (StoreUnreadable, naming it), a lock file that cannot be opened, a read-only state dir or a full
        disk stops the step before it acts rather than after (code review 2026-12, rounds 2 and 3: a seeded store had
        been left with no record of who placed it)."""
        if self.store is not None and self.alias:
            self.store.check()

    async def _ensure_venv_past_a_dead_pin(self) -> str | None:
        """The repair's venv check, on the pinned login node — and, when that node does not answer at all (connection
        refused, no route, timed out: never a refused LOGIN, which keeps the pin), through the facility's own host
        instead: the venv lives on the shared home, so any login node rebuilds it. Found by the returning-user cell c08
        (2026-10-30): a running manager whose venv was deleted, its pinned node closed to new logins — the check went to
        the pin, met "Connection refused" and the repair gave up. The pin is dropped only once the facility's host
        answered (its venv check ran, or asked for the user's login): a host that does not answer either is the
        client's own network (connect._drop_dead_pin's rule) and keeps the pin. Returns the dead node, or None — and the
        dead node again on a later repair through the facility's host (`_past_dead_pin`: the first one handed the
        user's login to their terminal, and this one rides the connection they opened)."""
        target = self.cli.target
        pinned = not (getattr(target, "host_key_alias", None) in (None, target.host) and target.host == self.alias)
        try:
            await self._ensure_venv()
            return None if pinned else self._past_dead_pin
        except Exception as exc:
            if not pinned or not self.alias or not _UNREACHABLE.search(str(exc)):
                raise
            dead = target.host
        self.cli.target = replace(target, host=self.alias, host_key_alias=None, ssh_alias=None)  # as before a pin
        self.cli.venv_ready = None
        self._past_dead_pin = dead
        try:
            await self._ensure_venv()
        except Exception as exc:
            if _UNREACHABLE.search(str(exc)):   # the facility's host does not answer either: not a dead pin
                self.cli.target = target
                raise
            self._drop_pin()   # it answered (asking for the user's login, perhaps): the pin is what is dead
            raise
        self._drop_pin()
        return dead

    def _drop_pin(self) -> None:
        """The dead node's pin cleared from the endpoint record — the record itself kept (`LoginNodeStore.drop_pin`): it
        also says who placed the remote token store (`seeded_credentials`), which teardown needs (review round 1: the
        whole record went)."""
        if self.store is not None and self.alias:
            try:
                self.store.drop_pin(alias=self.alias, name=self.profile.endpoint_name)
            except Exception:  # noqa: BLE001 - best-effort hygiene, as connect._drop_dead_pin
                pass

    async def _restart_past_a_dead_pin(self, hpc: Profile, endpoint_id: str, dead: str, what: str,
                                       wanted: Callable[[], bool] | None = None) -> tuple[str, str]:
        """After a rebuild through the facility's host (`_ensure_venv_past_a_dead_pin`): the manager runs on `dead`,
        which nothing here can reach to stop. If it still runs — its pid file refreshed within globus-compute's stale
        window, as only a live instance does — it is left running: it starts its next user endpoints from the venv
        rebuilt at the same path, and a second manager started elsewhere would be refused (`_pidfile_check`) or be a
        second instance. If it is gone too, the endpoint is started again on the node the facility's host reaches."""
        name = self.profile.endpoint_name
        head = (f"{what} through {self.alias} (the home is shared): the login node it was pinned to, {dead}, does not "
                "answer, so its pin was dropped")
        # Running or not is decided as globus-compute decides it: by the pid file MOVING, watched across one touch
        # interval — never one read of its age (review round 1: a manager killed under 90 s ago reads as fresh)
        first = await self.cli.pid_file(name)
        verdict = "unknown" if first is None else "gone" if first.mtime is None else (
            await self.cli.watch_pid_file(name, first, _PID_TOUCH_WATCH_S))[0]
        if verdict == "alive":
            self._past_dead_pin = None   # this repair is done with it
            return (f"{head}. Its manager still runs on {dead} (its pid file was refreshed while hpc-bridge watched) "
                    "and starts its next user endpoints from the rebuilt venv: it was left running", endpoint_id)
        if verdict == "unknown":
            raise RuntimeError(f"{head}, but its pid file could not be read through {self.alias}, so whether its "
                               f"manager on {dead} still runs is not known: nothing was restarted (hpc-bridge tries "
                               "again at the next check)")
        gone = "its pid file removed" if verdict == "gone" else "its pid file no longer refreshed"
        self._check_store()   # the restart is recorded (`_record_start`): a record that cannot be written stops it here
        done = await self._start_again(hpc, f"{head}; its manager there was gone too ({gone})", self.alias or dead,
                                       wanted)
        # forgotten only once the restart happened: a start that failed is tried again past the same dead node — never
        # by the unpinned path, which would answer "not restarted" as a repair done (review round 2, 2026-10-31)
        self._past_dead_pin = None
        return done

    def _seeded_by_us(self, *, strict: bool = False) -> bool:
        """Did hpc-bridge place the remote token store? This process remembers its own bootstrap; across
        sessions the endpoint record does. Unknown ⇒ False: never delete a credential we did not create. `strict`: a
        record that cannot be read raises (StoreUnreadable) instead of reading as "not ours", so the caller can say
        that it is not known."""
        if getattr(self, "_seeded_credentials", False):
            return True
        if self.store is not None and self.alias is not None:
            rec = self.store.get(alias=self.alias, name=self.profile.endpoint_name, strict=strict)
            return bool(rec is not None and rec.seeded_credentials)
        return False

    def seeded_store(self) -> bool:
        """Does hpc-bridge's record say it placed the login node's token store, for THIS login? `bootstrap`'s own test
        of "ours" (`seeded_credentials`, by the same user: a record is keyed by alias + endpoint name only). Read here,
        no SSH. A record that cannot be read raises OSError (StoreUnreadable): whose the store is is then not known."""
        if self.store is None or not self.alias:
            return False
        rec = self.store.get(alias=self.alias, name=self.profile.endpoint_name, strict=True)
        return bool(rec is not None and rec.seeded_credentials and rec.user == self.cli.target.user)

    async def remove_seeded_store(self) -> dict[str, Any] | None:
        """teardown_endpoint with no endpoint id (#219): a first bring-up that failed after `bootstrap` seeded the token
        store (at `configure`, under a broken env_setup) left it on the login node, and no endpoint's teardown would
        remove it. Where the record says hpc-bridge placed it (`seeded_store`) it is removed as a teardown removes it,
        while no manager of this endpoint has its pid file there (`wipe_storage_db_if_stopped`), and the record then
        says it is gone (`seeded_credentials` False), so a second call finds nothing. None: no store of ours on record
        (nothing done, no SSH). Else what was measured: {"removed", "manager": a manager's pid file kept it, "host":
        the login alias, "error": why it was not removed, "record_error": the record not updated}. Raises OSError
        when the record cannot be read (nothing is removed: it may be the user's own)."""
        if not self.seeded_store() or self.store is None or not self.alias:
            return None
        alias, name = self.alias, self.profile.endpoint_name
        try:
            verdict, said = await self.cli.wipe_storage_db_if_stopped(name)
        except Exception as exc:  # noqa: BLE001 - a timeout, no ssh: not removed, and said
            verdict, said = "failed", f"{type(exc).__name__}: {exc}"
        report: dict[str, Any] = {"removed": verdict == "removed", "manager": verdict == "manager", "host": alias,
                                  "error": said}
        if verdict == "removed":
            self._seeded_credentials = False
            try:
                self.store.update(alias=alias, name=name, change=lambda rec: (
                    replace(rec, seeded_credentials=False) if rec is not None and rec.seeded_credentials else None))
            except OSError as exc:
                report["record_error"] = str(exc)
        return report

    async def provision(self, hpc: Profile) -> EndpointHandle:
        """`_provision`, its steps checking the node in their own commands when the target is pinned and its node known
        (`RemoteEndpointCLI.steps_on_node`; review round 1 of #386, S1): a pin that lands elsewhere — a load-balanced
        address — raises WrongLoginNode before anything is changed there."""
        cli = self.cli
        target = getattr(cli, "target", None)
        checks = hasattr(cli, "steps_on_node") and _is_pinned(target) and bool(getattr(cli, "login_node", None))
        if checks:
            cli.steps_on_node = self.profile.endpoint_name
        try:
            return await self._provision(hpc)
        finally:
            if checks:
                cli.steps_on_node = None

    async def _provision(self, hpc: Profile) -> EndpointHandle:
        # Idempotent: reuse a running endpoint; configure only if it doesn't exist yet
        # (re-configuring an existing one raises ConfigExists).
        name = self.profile.endpoint_name
        await self._ensure_venv()  # a no-op once bootstrap ran it
        st = await self.cli.status(name)
        if st == "running":
            # REUSE: we did NOT launch it, so its node is unknown from a fresh round-robin probe —
            # leave login_host None and keep any prior record. We do NOT probe-and-declare-"wedged"
            # here: a running-but-cold worker and a genuine hang are indistinguishable by a probe, and
            # a slow facility must be allowed to warm. The canary flow reports 'provisioning' until a
            # worker answers; a persistent hang is the agent's call to teardown+reconnect (#37).
            return EndpointHandle(endpoint_id=await self.cli.endpoint_id(name), name=name, reused=True)
        if st is None:
            await self.cli.configure(name)
        else:
            # A stopped/configured endpoint being re-started may carry stale per-UEP daemon.pid files
            # from force-killed workers of a prior run; clear them BEFORE the fresh manager forks its
            # workers, else the worker refuses to start ("Another instance is running.") -> exit 73
            # (#37). Scoped to this endpoint's UUID. This is the definite bug fix behind "won't warm".
            await self.cli.clean_uep_pidfiles(await self.cli.endpoint_id(name))
        # config.yaml is the engine-free MANAGER config (amqp_port lives here); the
        # engine goes in the UEP template (v4 manager+template model). Rewrite both so
        # a re-provision always applies the current profile.
        manager = yaml.safe_dump(
            {
                "display_name": self.profile.display_name or name,
                "amqp_port": self.profile.amqp_port,
            },
            sort_keys=False,
        )
        uep, _defaults = self.config_template(hpc)
        await self.cli.write_config(name, manager, uep)
        # the template on disk is this profile's now: forget what an earlier read learned, also if `start` fails below
        # (the daemon may register anyway, and a retry's reuse must read it again)
        self._adopted, self.endpoint_worker_init, self.worker_init_note, self.fresh_ueps = None, None, "", False
        self.logs_block_requests, self.compute_init_blocks, self.select_note = False, None, ""
        self.takes_resources = None
        self.takes_pools = None
        eid, host, addr = await self.cli.start(name)
        self._outlived_stop.discard(eid)   # a new manager: an earlier one's slow stops are not its own
        node = getattr(self.cli, "login_node", None)   # the node it started on (`uname -n`, the same connection)
        # WE just wrote this endpoint's template and started it, so its own worker_init is this profile's. Do not read
        # it back: on a restart under the same id `start` returns at once and the daemon re-registers seconds later, so
        # the web service would still serve the OLD template (review 2026-10-13), and every task would carry the old
        # line. Recorded as known (a teardown runs the CLI in it, even after a reconnect changed env_setup).
        self._adopted, self.endpoint_worker_init, self.worker_init_note = eid, self.profile.worker_init, ""
        self.fresh_ueps = hpc.uep_idle_heartbeats > 0  # the template just written is this plugin's
        self.logs_block_requests = True  # …and it names each block request in its compute user endpoint's log
        self.compute_init_blocks = compute_init_blocks(uep)  # …and starts this many blocks per new life
        self.takes_resources = takes_resources(uep)  # …and renders a block's size (hpc_bridge.resources)
        self.takes_pools = takes_pools(uep)  # …and what a campaign pool needs (hpc_bridge.work_queue)
        # the node's FQDN, else the address this connection reached — each only if the client reaches it on the
        # alias's own path (its port; never an address through a proxy) — else the alias
        target = getattr(self.cli, "target", None)
        route = await asyncio.to_thread(_ssh_route, getattr(target, "ssh_alias", None) or self.alias
                                        or getattr(target, "host", None))
        host = await asyncio.to_thread(_routable_pin, host, addr, route=route)
        if host:
            # Pin the live session to the node the manager daemon actually landed on, so
            # later control-plane ops — above all teardown — reach THIS node instead of
            # the round-robin alias. Without this, `stop` hits a different login node,
            # the daemon survives, and the endpoint is orphaned (the very failure the
            # login-node pin exists to prevent).
            self.cli.rebind(host)
        return EndpointHandle(endpoint_id=eid, name=name, login_host=host, login_node=node)

    async def teardown(self, endpoint_id: str, *, wipe_credentials: bool = False) -> dict[str, Any]:
        """Stop the endpoint, cancel its scheduler block(s), DELETE it (directory + registration + its
        `uep.*` dirs) and drop its record — the explicit destroy. Every op runs over SSH, bounded by
        `_TEARDOWN_SSH_S`. `wipe_credentials=True` also removes the remote storage.db — but ONLY if
        hpc-bridge seeded it (`_seeded_by_us`): a token store that was already on the login node (a shared
        account the facility's own endpoint uses, say) is never ours to delete.

        Returns what was MEASURED, so the tool's notice can tell the truth (review 2026-09-05: every word
        used to come from an intention): {"stopped", "deleted", "credentials_wiped", "ssh_failed": bool, "error": str,
        "ssh_kept": the command that closes the shared SSH connection now — never closed here}. If the very first SSH
        op fails at the transport/auth layer (rc 255 — no connection, or a one-time-code facility whose shared
        connection expired), NOTHING else is attempted and `ssh_failed` is set: the manager is still running, the
        record (pin + seeded-flag) is kept so a later teardown can still do the job. The record is dropped only
        when the delete actually happened."""
        name = self.profile.endpoint_name
        # stop/delete/list never build, and run the CLI where the endpoint was STARTED: its own worker_init when this
        # process read it (adopt_endpoint) or started it (provision), else unknown (None) — a reconnect may have
        # emptied or rewritten env_setup since. `use_working_venv` decides; `end_teardown` undoes it afterwards.
        started = self.endpoint_worker_init if self._adopted == endpoint_id else None
        try:
            return await self._teardown(endpoint_id, name, started, wipe_credentials=wipe_credentials)
        finally:
            end = getattr(self.cli, "end_teardown", None)
            if end is not None:
                end()  # the environment chosen for this teardown never outlives it
            if self._ridden_from is not None:   # the alias's master served this teardown only: the pin again after it
                self.cli.target, self._ridden_from = self._ridden_from, None

    async def _teardown(self, endpoint_id: str, name: str, started: str | None, *,
                        wipe_credentials: bool) -> dict[str, Any]:
        find = getattr(self.cli, "use_working_venv", None)  # a CLI without an endpoint venv of ours has nothing to find
        usable, why = await find(started) if find is not None else (True, "")
        if not usable and why.startswith("ssh:"):
            return {"stopped": False, "deleted": False, "credentials_wiped": False, "ssh_kept": "",
                    "ssh_failed": True, "error": why[4:].strip()}
        if not usable:
            # blocks are released without the CLI (squeue/scancel); the manager needs one
            await self.cli.cancel_blocks(endpoint_id, self.profile.scheduler)
            node = getattr(self.cli, "login_node", None)
            return {"stopped": False, "deleted": False, "credentials_wiped": False, "ssh_kept": "",
                    "ssh_failed": False, "delete_error": "",
                    "error": (why + ". Its blocks were cancelled. Stop the endpoint's globus-compute-endpoint process "
                              f"on {f'login node {node}' if node else 'the login node'} yourself; the next "
                              "connect_facility builds a fresh venv.")}
        try:
            rc, err = await self.cli.stop(name)
        except TimeoutError:  # a slow filesystem: the stop may be finishing there — the status re-check below decides
            rc, err = None, "the stop timed out on the login node"
        except WrongLoginNode as wrong:   # it did nothing there, and nothing after it runs but the scheduler's cancel
            # the cancel is the cluster's (squeue/scancel by the endpoint's marker), right from any login node: the
            # backstop when the release over the login channel was not confirmed
            return self._on_another_node(wrong, await self.cli.cancel_blocks(endpoint_id, self.profile.scheduler))
        if rc == 255:  # ssh itself failed: nothing ran on the login node
            return {"stopped": False, "deleted": False, "credentials_wiped": False, "ssh_kept": "",
                    "ssh_failed": True, "error": said_end(err)}
        # a non-zero gce rc can be a psutil traceback on the way out with the daemon in fact gone, or still going:
        # re-check, and wait out its shutdown, bounded (`_stop_settled`). A re-check that TIMES OUT proves nothing
        # either way — report "unconfirmed" (None), never "still running".
        stopped: bool | None
        waited, unknown = 0.0, None
        try:
            stopped, waited, unknown = (True, 0.0, None) if rc == 0 else await self._stop_settled(name)
        except TimeoutError:
            stopped, err = None, (err or "").strip() + " (the status re-check timed out)"
        # gce's own words that it signalled the manager and gave up waiting for it: it is shutting down, not missed —
        # once per endpoint: a manager that outlives the wait on a second teardown too is stuck
        shutting_down = stopped is False and unknown is None and "TimeoutExpired" in (err or "")
        stuck = shutting_down and endpoint_id in self._outlived_stop
        if shutting_down:
            self._outlived_stop.add(endpoint_id)
            shutting_down = not stuck
        elif stopped is True:   # this manager is gone: a later one of the same id starts its own count
            self._outlived_stop.discard(endpoint_id)
        # `stop` kills the manager, but an ungraceful stop leaves Parsl's block holding the
        # allocation until walltime (no manager left to scale it in). Explicitly cancel this
        # endpoint's blocks so "teardown released the compute" actually holds.
        await self.cli.cancel_blocks(endpoint_id, self.profile.scheduler)
        # A slow filesystem (Expanse: minutes) can time an SSH op out AFTER the stop succeeded: report what is known
        # instead of letting the timeout escape as "nothing was removed, still running" (review 2026-10-05).
        delete_error = ""
        deleted = wiped = seed_unknown = False
        unread: str | None = None   # why the endpoint's local record cannot be read or updated
        # Only a stop that a read says happened (rc 0, or `list` says "configured") goes on: nothing of the endpoint is
        # removed from under a manager that may still run, whichever node this ssh reached (an endpoint with no login
        # node recorded checks nothing: Perlmutter, 2026-12-02, a stop sent to another login node failed and the uep.*
        # dirs and token store went). Unconfirmed (None: a read that timed out, which may have been about to say
        # "running") is not known, and not known removes nothing (review round 2 of the teardown fixes: a re-check cut
        # at 30 s went on to delete and wipe).
        try:
            if stopped is True:
                try:
                    deleted = await self.cli.delete(name)  # directory + registration, else a next connect re-adopts it
                except TimeoutError:
                    deleted, delete_error = False, "the delete timed out on the login node (it may still finish there)"
                try:
                    await self.cli.remove_uep_dirs(endpoint_id, name=name)
                except TimeoutError:
                    pass  # leftover uep.* dirs are inert; the next teardown or a manual rm clears them
                if wipe_credentials:
                    try:
                        ours = self._seeded_by_us(strict=True)
                    except OSError as exc:   # who placed the token store there cannot be read: it is never wiped (it
                        ours, seed_unknown, unread = False, True, str(exc)   # may be the user's own), and that is said
                    if ours:
                        try:
                            wiped = await self.cli.wipe_storage_db(name=name)
                        except TimeoutError:
                            wiped = False
        except WrongLoginNode as wrong:   # a connection opened after the stop (its master gone) landed elsewhere
            delete_error = f"{wrong}: the rest of the teardown was not done there"
        # The work on the login node is done: a local record that cannot be read or updated is said as that one thing,
        # never a failed teardown (code review 2026-12, rounds 2 and 3)
        record_error = ""
        if self.store is not None and self.alias is not None and (deleted or wiped):
            try:
                self.store.get(alias=self.alias, name=name, strict=True)
                if deleted:
                    self.store.remove(alias=self.alias, name=name)  # no endpoint, no pin, no seeded-flag to carry
                else:
                    # the record outlives a failed delete, but the store we placed is gone: never let a later bootstrap
                    # believe a store found there is ours to replace (review 2026-10-05)
                    self.store.update(alias=self.alias, name=name, change=lambda rec: (
                        replace(rec, seeded_credentials=False) if rec is not None and rec.seeded_credentials else None))
            except OSError as exc:
                unread = str(exc)
        if unread is not None:
            record_error = f"hpc-bridge's local record of this endpoint was not updated: {unread}"
        if wiped:
            self._seeded_credentials = False
        # The shared SSH connection (ControlMaster) is never closed here: hpc-bridge borrows it. The user's own
        # terminal, another session or a sweep may ride the same socket (an ALCF alias's ControlPath is hpc-bridge's
        # cm dir on purpose), and closing it ended the user's MFA sign-in (Crux, 2026-12-10). Its own ControlPersist
        # ends it: 60 s idle for one hpc-bridge's ssh opened, an hour for one the sign-in command opened
        # (`preauth_argv`), the user's own config's for theirs. `ssh_kept`: the command that closes it now — the
        # user's to run, said so in the notice ("" with multiplexing off: there is no shared connection).
        target = getattr(self.cli, "target", None)
        ssh_kept = (shlex.join(target.control_argv("exit"))
                    if target is not None and getattr(target, "control_dir", None) else "")
        # what of the endpoint is still on its login node, read after the steps — only once the manager is known
        # stopped and its record removed, only over a shared connection already open on that node, its command checking
        # the node again (`RemoteEndpointCLI.footprint`; review round 1 of #386, F3): never a new login, never another
        # node's processes said of this one. Not read: nothing is said.
        left = None
        read = getattr(self.cli, "footprint", None)
        if stopped is True and deleted and not delete_error and callable(read):
            try:
                left = await read(endpoint_id)
            except Exception:  # noqa: BLE001 - a footprint is said only as read
                left = None
        error = "" if stopped else said_end(err or "")
        if stopped is False and not (shutting_down or stuck) and not getattr(self.cli, "login_node", None):
            error += (" — no login node is recorded for this endpoint (it was started before hpc-bridge recorded "
                      "one), so hpc-bridge cannot tell whether this ssh reached the node its manager runs on; on a "
                      "login pool behind a load balancer a stop sent to another node fails this way")
        return {"stopped": stopped, "deleted": deleted, "credentials_wiped": wiped, "ssh_kept": ssh_kept,
                "ssh_failed": False, "error": error, **({"footprint": left} if left is not None else {}),
                "delete_error": delete_error, **({"record_error": record_error} if record_error else {}),
                **({"credentials_unknown": True} if seed_unknown else {}),
                # how long after its stop the manager was last read running, whether gce said it signalled it, whether
                # it outlived an earlier teardown's wait too, and why its state is not known (a `list` that failed)
                **({"stop_waited": waited, "shutting_down": shutting_down, **({"stuck": True} if stuck else {}),
                    **({"state_unknown": unknown} if unknown else {})} if stopped is False else {})}

    async def _stop_settled(self, name: str) -> tuple[bool, float, str | None]:
        """After a `stop` that did not exit 0: has the manager stopped? `list` read again every `_STOP_SETTLE_POLL_S`
        while it still says running, no new read started past `_STOP_SETTLE_S` in real time; each read has `_gce`'s own
        timeout, so the wait may overrun that bound by one read (review round 3: a read cut at 30 s made a slow stop
        that had worked NOT CONFIRMED on every retry, where f0d38fd waited for its `list` and tore down; a read that
        times out removes nothing anyway) — the manager's own shutdown can outlast the stop's wait for it (live on
        Anvil, 2026-12-12: `stop` gave up after its 10 s with psutil's TimeoutExpired, the manager force-killed its
        child and finished half a second later, and the one re-check right after the stop read it still running: the
        teardown answered TEARDOWN FAILED). "configured" is stopped. A manager read running ONCE is never taken for
        stopped unless a later read says so: a read that times out or fails after it leaves it running (review round
        1: a timed-out read made it "unconfirmed", and the teardown removed its files). Returns (stopped, seconds after
        the stop's return it was last read running, why its state is not known — a `list` that failed or did not show
        the endpoint, with no "running" read before it; None otherwise). Not known is not stopped: nothing is removed
        (as before), and the caller says it was not measured (review round 1: "still shutting down 0 s after"). A
        FIRST read that times out raises TimeoutError: nothing was measured, and the caller says unconfirmed."""
        start, slept, seen = time.monotonic(), 0.0, None
        while True:
            try:
                st = await self.cli.status(name)
            except TimeoutError:
                if seen is None:
                    raise
                return False, seen, None
            elapsed = time.monotonic() - start
            if st == "configured":
                return True, elapsed, None
            if st != "running":   # None: `list` failed, or did not show the endpoint — the manager was not measured
                failed = getattr(self.cli, "last_list_error", None)
                why = (f"`globus-compute-endpoint list` failed after the stop ({failed})" if failed else
                       "`globus-compute-endpoint list` did not show the endpoint after the stop")
                return False, seen or 0.0, (why if seen is None else None)
            seen = elapsed
            # the waits alone end it too: where they return at once (a test's), the loop never spins on the real clock
            if elapsed >= _STOP_SETTLE_S or slept >= _STOP_SETTLE_S:
                return False, seen, None
            step = min(_STOP_SETTLE_POLL_S, _STOP_SETTLE_S - elapsed)
            await _sleep(step)
            slept += step

    def _alias_target(self) -> SshTarget:
        """The CLI's target with no pin: the user's alias itself, as before a pin."""
        target = self.cli.target
        alias = self.alias or target.ssh_alias or target.host
        return replace(target, host=alias, host_key_alias=None, ssh_alias=None)

    async def open_master(self, kept: Mapping[str, Any] | None = None, *,
                          deadline: float | None = None) -> tuple[SshTarget, str] | None:
        """A shared connection (ControlMaster) to this facility that is ALREADY open — (its target, its literal socket
        path) — as `ssh -O check` on that literal path says (`SshTarget.resolved_control_path`, `mux_alive`: nothing is
        sent to the login node): the CLI's own target (the endpoint's pinned login node, when pinned), else the
        alias's, else a pinned one this session kept (`kept`: AppCtx.pinned_masters) that is the same sign-in
        (`same_login`: alias, user, socket directory). It may be the user's master or one hpc-bridge's own SSH left open
        (ControlPersist): the two share the path. None with multiplexing off, none open, or `deadline` (monotonic)
        reached — every check shares it (review round 1, F)."""
        target = getattr(self.cli, "target", None)
        if target is None or not getattr(target, "control_dir", None):
            return None
        end = time.monotonic() + 30.0 if deadline is None else deadline
        tried = [target, *([self._alias_target()] if _is_pinned(target) else [])]
        held = (kept or {}).get(str(target.ssh_alias or target.host))
        if held is not None and same_login(held, target) and held not in tried:
            tried.append(held)
        for t in tried:
            if (left := end - time.monotonic()) <= 0:
                return None
            socket = await asyncio.to_thread(t.resolved_control_path, min(10.0, left))
            if not socket or (left := end - time.monotonic()) <= 0:
                continue
            if await asyncio.to_thread(t.mux_alive, socket, min(10.0, left)):
                return t, socket
        return None

    async def over_open_master(self, script: str, *, timeout: float,
                               kept: Mapping[str, Any] | None = None) -> tuple[str, int, str, str] | None:
        """Run bash `script` in a login bash on this facility's login node ONLY through an SSH connection already open
        (`open_master`, then `mux_exec`: the literal socket, `-F /dev/null`, BatchMode, ControlMaster=no,
        ProxyCommand=false — a master that closed since its check, or refuses another session, ends the run at once
        with no connection anywhere: never a fresh login, never a jump host's prompt). The checks and the run share
        `timeout`. (the alias it went to, rc, stdout, stderr), or None when none is open — nothing was sent. Only
        [[jobs]]' cancel of our job ids and the meter's read call it, when the login shape could not run them (#367,
        #368: approved by the user for exactly that). A run is a session on that master: it restarts its idle timer."""
        deadline = time.monotonic() + timeout
        got = await self.open_master(kept, deadline=deadline)
        if got is None or (left := deadline - time.monotonic()) <= 1.0:
            return None   # none open, or no time left to run it: nothing sent
        t, socket = got
        rc, out, err = await mux_exec(t, socket, script, timeout=left)
        return str(t.ssh_alias or t.host), rc, out, err

    async def ride_master_on_node(self) -> None:
        """Before a teardown's ssh: ride a ControlMaster that is ALREADY open and reaches the endpoint's login node —
        the pinned route's, else the alias's (live on Perlmutter, 2026-12-02, the user's alias master reached login36,
        the manager's node, while their master to the pinned address reached another node). Never a new login: a
        master that is not open is not asked (`node_over_master`). A pinned route whose master reached another node
        names no node, so its pin is dropped; the steps' own node check refuses that master anyway. With the node
        unknown, or no open master on it, nothing changes."""
        node = getattr(self.cli, "login_node", None)
        ask = getattr(self.cli, "node_over_master", None)
        if not node or ask is None:
            return
        target, seen_elsewhere = self.cli.target, False
        for t in (target, *([self._alias_target()] if _is_pinned(target) else [])):
            here = await ask(t)
            if here == node:
                if t is not target and not seen_elsewhere:
                    self._ridden_from = target   # the pin was not seen elsewhere: it serves the rest of the session
                self.cli.target = t
                return
            if here is not None and _is_pinned(t):
                self._drop_pin()   # this address (or name) served another login node: it is no node's
                seen_elsewhere = True

    def _on_another_node(self, wrong: WrongLoginNode, cancelled: list[str]) -> dict[str, Any]:
        """The teardown's report when a step's connection reached a login node other than the endpoint's: nothing was
        stopped or removed there; its scheduler blocks were cancelled (`cancelled`). A pinned route that did names no
        node: the pin is dropped and the alias used from here. The error names both nodes and how the user opens a
        connection that lands on the right one — on a load-balanced pool, a lottery."""
        if _is_pinned(self.cli.target):
            self._drop_pin()
            self.cli.target = self._alias_target()
        target = self.cli.target
        how = ""
        if target.control_dir:
            how = (f" To finish, open hpc-bridge's ssh connection so that it lands on {wrong.node}: in your own "
                   f"terminal, `{target.preauth_command('uname -n')}` prints the login node it reaches; while that is "
                   f"another node, close it (`{shlex.join(target.control_argv('exit'))}`) and run it again")
        blocks = (f"its scheduler blocks were cancelled ({', '.join(cancelled)})" if cancelled else
                  "no scheduler block of it was found to cancel")
        return {"stopped": False, "deleted": False, "credentials_wiped": False, "ssh_kept": "",
                "ssh_failed": False, "wrong_node": wrong.reached,
                "error": (f"{wrong}, and each step that changes a login node checks that first: nothing was stopped or "
                          f"removed; {blocks}. {self.alias or target.host} spreads new connections over its login "
                          "nodes: each new login lands on one of them, so reaching this one may take several tries."
                          f"{how}")}

    async def login_exec(self, command: str) -> tuple[int, str, str]:
        """Read-only login-node command for discovery — no block, no allocation (delegates
        to the SSH CLI). This is the channel that backs the `login_shell` tool."""
        return await self.cli.login_exec(command)

    async def manager_online(self, endpoint_id: str) -> bool:
        # Web-service query (runs in the MCP process, not over SSH) — works for any endpoint UUID regardless of where it
        # runs. The whole call off the loop: the SDK Client's constructor makes an HTTPS call of its own.
        status = await asyncio.to_thread(lambda: self._client_factory().get_endpoint_status(endpoint_id))
        return status.get("status") == "online"

    async def find_online_endpoint(self, name: str) -> str | None:
        """UUID of an *online* endpoint we own named `name`, else None — via the Globus web service,
        NO SSH. The SSH-once keystone: a fresh session reuses a still-running endpoint from a prior
        session over AMQP, instead of re-SSHing the login node (which on an MFA facility could force
        a re-auth). Bootstrap (the one allowed SSH) is the fallback.

        We gate reuse on `manager_online` alone — NOT a liveness probe. A probe cannot distinguish a
        dead ghost from a just-started endpoint whose worker is still cold-starting, so probe-gating
        false-rejects a healthy fresh endpoint and forces a re-bootstrap that then trips the manager's
        own pidfile ("Another instance is running") (#37, regression seen in endpoint_reuse_chain). A
        genuinely dead 'online' ghost is instead handled gracefully downstream: the robust canary maps
        its shut-down Executor to not-warm ('provisioning'), which the agent recovers by teardown.

        Web errors — building the SDK Client, listing the endpoints, or reading a registration's status (the local
        Globus identity isn't logged in, the service is down) — fall through to the SSH path, which surfaces an auth
        problem with a clearer error; the cause goes to stderr. A ghost this session found is never re-adopted."""
        eid, error = await online_endpoint_named(name, self._client_factory, skip=self.ghosts)
        if eid is None and error is not None:
            print(f"hpc-bridge: endpoint reuse check failed ({error}); falling back to SSH bootstrap", file=sys.stderr)
        return eid

    def _default_client(self):
        from globus_compute_sdk import Client

        from ..login import require_stored_login

        require_stored_login()   # no login stored: refused in words — the SDK's own login would read stdin
        return Client()
