"""The sign-in round (L4): before a sweep, every MFA facility's SSH connection is opened once, by the maintainer, in
their own terminal; then the sweep runs without them. The runner never handles a password or a one-time code.

The connection that counts is the one hpc-bridge will ride: its ControlMaster on its own `%C` ControlPath under the
runner's state dir (`<state>/cm`). hpc-bridge passes that ControlPath on the command line, which wins over any
`ControlPath` in the maintainer's ~/.ssh/config, so a master opened with a plain `ssh <alias> true` is NOT ridden
(only a ProxyJump hop reads the config's). So the check is `ssh -O check` on hpc-bridge's ControlPath, and the line to
run is hpc-bridge's own `preauth_command` (`ssh -o ControlMaster=auto … <host> true`), its master kept 24 h. The
runner never rides or closes the maintainer's own connections.
"""
from __future__ import annotations

import shlex
from collections.abc import Callable, Mapping
from pathlib import Path

PERSIST = "24h"   # the design's 24 h connections: hpc-bridge's own pre-auth line keeps a master 1 h


class StateDirError(RuntimeError):
    pass


def check_state_dir(state: Path) -> str:
    """The SSH control dir hpc-bridge will use under `state` (`<state>/cm`), refused when its socket path would be
    too long: hpc-bridge would then fall back to ~/.hpc-bridge/cm — the maintainer's own masters, which a teardown
    closes (config._short_control_dir)."""
    from hpc_bridge import config

    cm = str(state / "cm")
    if len(cm) > config._CONTROL_PATH_BUDGET:
        raise StateDirError(f"the runner's state dir is too long for an SSH control socket: {cm} is {len(cm)} "
                            f"characters, at most {config._CONTROL_PATH_BUDGET} (ssh caps a socket's path). Use a "
                            "shorter --root or HPC_BRIDGE_LIVE_DIR.")
    return cm


def control_dir(state: Path) -> str:
    """hpc-bridge's own SSH control dir for the runner (it creates it, 0700), checked to be `<state>/cm`. Needs
    HPC_BRIDGE_STATE_DIR set to `state` (the runner sets it before anything else)."""
    from hpc_bridge import config

    cm = check_state_dir(state)
    got, _persist = config._control_settings()
    if got != cm:
        raise StateDirError(f"hpc-bridge's SSH control dir is {got!r}, not the runner's {cm} (is "
                            "HPC_BRIDGE_STATE_DIR set to the runner's state dir, and HPC_BRIDGE_SSH_CONTROL_PERSIST "
                            "unset?)")
    return cm


def _target(host: str, cd: str):
    from hpc_bridge.facility.remote import SshTarget

    return SshTarget(host=host, control_dir=cd)


def is_open(host: str, cd: str) -> bool:
    """`ssh -O check` on hpc-bridge's ControlPath for `host`: never a new login."""
    return _target(host, cd).master_alive()


def open_line(host: str, cd: str) -> str:
    """The line the maintainer runs in their own terminal: hpc-bridge's pre-auth command for `host` with `true`, its
    master kept 24 h."""
    argv = _target(host, cd).preauth_argv("true")
    return shlex.join(f"ControlPersist={PERSIST}" if a.startswith("ControlPersist=") else a for a in argv)


def sign_in_round(hosts: Mapping[str, list[str]], *, control_dir: str, ask: Callable[[str], str],
                  out: Callable[[str], None] = print) -> set[str]:
    """`hosts`: each MFA host the sweep will use, with what uses it (labels). Lists those whose connection is not open,
    with the line to run, asks once, checks again. Returns the hosts still closed: what uses them is skipped. Asks
    nothing when every connection is open; an answer of `skip` goes without the closed ones."""
    closed = [h for h in hosts if not is_open(h, control_dir)]
    if not closed:
        if hosts:
            out(f"Sign-in round: all {len(hosts)} MFA connection(s) are open.")
        return set()
    out(f"Sign in once to each of these, in your own terminal ({len(hosts) - len(closed)} of {len(hosts)} already "
        "open). The runner never sees a password or a code:")
    for h in closed:
        out(f"  {', '.join(hosts[h])}: {open_line(h, control_dir)}")
    answer = ask("Press Enter once you have signed in (or type `skip` to go without them): ")
    still = set(closed) if answer.strip().lower() == "skip" else {h for h in closed if not is_open(h, control_dir)}
    for h in closed:
        if h in still:
            out(f"  still not open, skipped this sweep: {', '.join(hosts[h])}")
    return still
