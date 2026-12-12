"""The sign-in round (L4): before a sweep, every MFA facility's SSH connection is opened once, by the maintainer, in
their own terminal; then the sweep runs without them. The runner never handles a password or a one-time code.

The runner SHARES the maintainer's open sign-ins (decided 2026-12-11): its state is its own, but its SSH sockets are
the maintainer's `~/.hpc-bridge/cm` — where their ssh config keeps their MFA facilities' masters (`ControlPath
~/.hpc-bridge/cm/%C`) — set for hpc-bridge as `HPC_BRIDGE_SSH_CONTROL_DIR` (PR #322). A teardown never closes a shared
master (#321), so sharing is safe. Code from before #322 ignores the setting and keeps its sockets in the state dir:
the round always checks the dir hpc-bridge will actually use (`hpcb_control_dir`), and the runner says when that is
not the shared one.

For a master not open, the line to run is the maintainer's own plain `ssh <alias> true` when their ssh config lands its
master in that dir and keeps it long enough for a sweep (`ssh -G`: ControlMaster on, ControlPersist at least 8 h by
default, ControlPath `<dir>/%C`), else hpc-bridge's own pre-auth line (`preauth_argv("true")`, its master kept 24 h),
which lands there whatever the config says.
"""
from __future__ import annotations

import os
import re
import shlex
import stat
from collections.abc import Callable, Mapping

DEFAULT_SHARED = "~/.hpc-bridge/cm"
PERSIST = "24h"   # the design's 24 h connections: hpc-bridge's own pre-auth line keeps a master 1 h
# The maintainer's own `ssh <alias> true` is offered only when their config keeps its master at least this long, so a
# sign-in cannot expire mid-sweep (review round 3); `--sign-in-min-hours` changes it.
MIN_PERSIST_H = 8.0
_DURATION = re.compile(r"(\d+)([smhdw]?)", re.IGNORECASE)
_UNIT_S = {"": 1, "s": 1, "m": 60, "h": 3600, "d": 86400, "w": 604800}


class ControlDirError(ValueError):
    pass


def shared_dir(value: str) -> str:
    """The shared socket dir `value` names, expanded; ControlDirError when it cannot serve (the same rules as
    hpc-bridge's own check of HPC_BRIDGE_SSH_CONTROL_DIR, so a bad value is refused before anything is done, whatever
    the code under test): relative, too long for a socket path, or a symlink, a file or another user's dir there. A
    dir that does not exist yet is fine (hpc-bridge makes it, 0700)."""
    from hpc_bridge import config

    cd = os.path.expanduser(value)
    budget = config._CONTROL_PATH_BUDGET
    why = ("is not an absolute path" if not os.path.isabs(cd) else
           f"is too long for an SSH socket path (at most {budget} characters)" if len(cd) > budget else None)
    if why is None and os.path.lexists(cd):
        st = os.lstat(cd)
        why = ("is a symlink" if stat.S_ISLNK(st.st_mode) else "is not a directory" if not stat.S_ISDIR(st.st_mode)
               else "belongs to another user" if hasattr(os, "getuid") and st.st_uid != os.getuid() else None)
    if why is not None:
        raise ControlDirError(f"--ssh-control-dir {value!r} {why}: name a short directory of yours")
    return os.path.normpath(cd)


def hpcb_control_dir() -> str:
    """The SSH control dir hpc-bridge will use in this process (made 0700 if missing): the shared one where the code
    honours HPC_BRIDGE_SSH_CONTROL_DIR, else its state dir's. ValueError when hpc-bridge refuses the setting."""
    from hpc_bridge import config

    got, _persist = config._control_settings()
    if got is None:
        raise ControlDirError("SSH multiplexing is off (HPC_BRIDGE_SSH_CONTROL_PERSIST): no sign-in can be shared")
    return got


def _target(host: str, cd: str):
    from hpc_bridge.facility.remote import SshTarget

    return SshTarget(host=host, control_dir=cd)


def is_open(host: str, cd: str) -> bool:
    """`ssh -O check` on `<cd>/%C` for `host`: never a new login."""
    return _target(host, cd).master_alive()


def persist_seconds(value: str) -> float:
    """ControlPersist as `ssh -G` reports it, in seconds: `yes` keeps a master until it is closed (infinite), `no` not
    at all, a number (seconds) or a duration (`8h`, `1h30m`) that long."""
    v = (value or "").strip().lower()
    if v == "yes":
        return float("inf")
    if v in ("", "no", "false", "0"):
        return 0.0
    parts = _DURATION.findall(v)
    if not parts or "".join(n + u for n, u in parts) != v:
        return 0.0
    return float(sum(int(n) * _UNIT_S[u] for n, u in parts))


def configured_persist(host: str, cd: str) -> float | None:
    """How long (seconds) the maintainer's own ssh config keeps a master it puts in `cd` under hpc-bridge's `%C` name
    (`ssh -G`, local: ControlMaster on, ControlPath `<cd>/%C`); None when their config puts none there."""
    from hpc_bridge.facility.remote import _ssh_config

    conf = _ssh_config(host)
    path = os.path.expanduser(conf.get("controlpath", ""))
    name = os.path.basename(path)
    lands = (conf.get("controlmaster", "no").lower() in ("auto", "autoask", "yes", "ask") and bool(path)
             and os.path.normpath(os.path.dirname(path)) == os.path.normpath(cd)
             and (name == "%C" or bool(re.fullmatch(r"[0-9a-f]{40}", name))))
    return persist_seconds(conf.get("controlpersist", "no")) if lands else None


def lands_plain(host: str, cd: str, min_persist_h: float = MIN_PERSIST_H) -> bool:
    """Whether the maintainer's own `ssh <host> true` leaves a master in `cd` that hpc-bridge's `<cd>/%C` finds and
    that lasts the sweep (kept at least `min_persist_h` hours)."""
    persist = configured_persist(host, cd)
    return persist is not None and persist >= min_persist_h * 3600


def _human(seconds: float) -> str:
    if seconds == float("inf"):
        return "until it is closed"
    s = int(seconds)
    h, m = divmod(s // 60, 60)
    return (f"{h}h" if h else "") + (f"{m}m" if m else "") + (f"{s % 60}s" if s % 60 or s < 60 else "")


def _longer_line(host: str, cd: str) -> str:
    return f"{shlex.join(_target(host, cd).control_argv('exit'))}; then {open_line(host, cd, float('inf'))}"


def open_line(host: str, cd: str, min_persist_h: float = MIN_PERSIST_H) -> str:
    """The line the maintainer runs in their own terminal: their own plain ssh where it lands in `cd` and lasts the
    sweep, else hpc-bridge's pre-auth line for `host` with `true`, its master kept 24 h."""
    if lands_plain(host, cd, min_persist_h):
        return shlex.join(["ssh", host, "true"])
    argv = _target(host, cd).preauth_argv("true")
    return shlex.join(f"ControlPersist={PERSIST}" if a.startswith("ControlPersist=") else a for a in argv)


def sign_in_round(hosts: Mapping[str, list[str]], *, control_dir: str, ask: Callable[[str], str],
                  out: Callable[[str], None] = print, min_persist_h: float = MIN_PERSIST_H) -> set[str]:
    """`hosts`: each MFA host the sweep will use, with what uses it (labels). Lists those whose connection is not open,
    with the line to run, asks once, checks again. Returns the hosts still closed: what uses them is skipped. Asks
    nothing when every connection is open; an answer of `skip` goes without the closed ones."""
    closed = [h for h in hosts if not is_open(h, control_dir)]
    for h in hosts:   # open, but from a config that may close it mid-sweep (review round 4): said, never blocking
        persist = configured_persist(h, control_dir) if h not in closed else None
        if persist is not None and persist < min_persist_h * 3600:
            out(f"  {', '.join(hosts[h])}: open on {h}, but your ssh config keeps it only {_human(persist)} (under "
                f"{min_persist_h:g}h): it may close mid-sweep. For one kept 24 h: {_longer_line(h, control_dir)}")
    if not closed:
        if hosts:
            out(f"Sign-in round: all {len(hosts)} MFA connection(s) are open.")
        return set()
    out(f"Sign in once to each of these, in your own terminal ({len(hosts) - len(closed)} of {len(hosts)} already "
        "open). The runner never sees a password or a code:")
    for h in closed:
        out(f"  {', '.join(hosts[h])}: {open_line(h, control_dir, min_persist_h)}")
    answer = ask("Press Enter once you have signed in (or type `skip` to go without them): ")
    still = set(closed) if answer.strip().lower() == "skip" else {h for h in closed if not is_open(h, control_dir)}
    for h in closed:
        if h in still:
            out(f"  still not open, skipped this sweep: {', '.join(hosts[h])}")
    return still
