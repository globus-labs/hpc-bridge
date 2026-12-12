"""The scrub of the runner's LOCAL logs and terminal output. Nothing public depends on it: the public results are
built from an allow-list (live/public.py), never from scrubbed text (review round 1, 2026-12-11).

Removed: the maintainer's login names (local, and at each facility from `ssh -G`), every account and host in the local
file, the accounts an allocation listing showed and the ProxyJump hosts (the runner adds them as it learns them), any
other string the local file lists, and, from anyone, `user@host` local parts, home paths (`/home/<user>`,
`/Users/<user>`, `/u/<user>`, NERSC's `/global/homes/<x>/<user>`, `~<user>/`) and IP addresses (v4, v6 full or
compressed). A secret is matched case-insensitively wherever no letter touches it, so `<login>_lab` and
`/scratch/<login>2` lose it too.
"""
from __future__ import annotations

import getpass
import os
import re
from collections.abc import Iterable
from typing import Any

_HOME = re.compile(r"(?P<pre>/(?:home|Users|u|global/homes/[A-Za-z0-9]))/(?P<name>[A-Za-z0-9._-]+)")
_TILDE = re.compile(r"(?<![\w~])~(?P<name>[A-Za-z][A-Za-z0-9._-]*)(?=/)")
_USER_AT = re.compile(r"(?<![\w.+-])[A-Za-z0-9][A-Za-z0-9._+-]*@(?=[A-Za-z0-9])")
_IPV4 = re.compile(r"(?<![\w.])(?:\d{1,3}\.){3}\d{1,3}(?!\w|\.\d)")   # a full stop after it ends a sentence
_IPV6 = re.compile(r"(?<![\w:])(?:[0-9A-Fa-f]{1,4}:){4,7}[0-9A-Fa-f]{1,4}(?![\w:])")
_IPV6_SHORT = re.compile(r"(?<![\w:])(?:[0-9A-Fa-f]{1,4}:){1,7}(?::[0-9A-Fa-f]{1,4}){1,7}(?![\w:])")   # with `::`


def local_logins() -> set[str]:
    """The maintainer's login names on this machine."""
    names = {os.environ.get("USER", ""), os.environ.get("LOGNAME", "")}
    try:
        names.add(getpass.getuser())
    except Exception:  # noqa: BLE001 - no login name known: nothing to add
        pass
    return {n for n in names if n}


def _word(secret: str) -> re.Pattern[str]:
    return re.compile(r"(?<![A-Za-z])" + re.escape(secret) + r"(?![A-Za-z])", re.IGNORECASE)


class Scrubber:
    """`text(s)` / `obj(o)`: `s`, or every string in `o`, with the secrets replaced by `<user>`, `<account>`,
    `<alias>` or `<redacted>` and the generic patterns by `<user>` / `<ip>`. `add` takes more as they are learned."""

    def __init__(self, *, logins: Iterable[str] = (), accounts: Iterable[str] = (), aliases: Iterable[str] = (),
                 other: Iterable[str] = ()) -> None:
        self._pairs: dict[str, str] = {}
        self._secrets: list[tuple[re.Pattern[str], str]] = []
        self.add(logins=logins, accounts=accounts, aliases=aliases, other=other)

    def add(self, *, logins: Iterable[str] = (), accounts: Iterable[str] = (), aliases: Iterable[str] = (),
            other: Iterable[str] = ()) -> None:
        for token, items in (("<redacted>", other), ("<alias>", aliases), ("<account>", accounts),
                             ("<user>", logins)):
            for s in items:
                s = str(s).strip()
                if len(s) >= 2:
                    self._pairs[s.lower()] = token
        # longest first: an account that contains another (`abc-gpu`, `abc`) goes whole
        self._secrets = [(_word(s), tok) for s, tok in sorted(self._pairs.items(), key=lambda p: (-len(p[0]), p[0]))]

    def text(self, s: str) -> str:
        for pat, tok in self._secrets:
            s = pat.sub(tok, s)
        s = _HOME.sub(lambda m: f"{m['pre']}/<user>", s)
        s = _TILDE.sub("~<user>", s)
        s = _USER_AT.sub("<user>@", s)
        s = _IPV6.sub("<ip>", s)
        s = _IPV6_SHORT.sub("<ip>", s)
        return _IPV4.sub("<ip>", s)

    def obj(self, o: Any) -> Any:
        if isinstance(o, str):
            return self.text(o)
        if isinstance(o, dict):
            return {k: self.obj(v) for k, v in o.items()}
        if isinstance(o, list | tuple):
            return [self.obj(v) for v in o]
        return o

    def leaks(self, s: str) -> list[str]:
        """What of the secrets and patterns is still in `s` (named by kind, never quoted: this may be printed)."""
        found = [f"a secret ({tok})" for pat, tok in self._secrets if pat.search(s)]
        found += [kind for kind, pat in (("a home path", _HOME), ("a ~user path", _TILDE),
                                         ("a user@ address", _USER_AT), ("an IP address", _IPV4),
                                         ("an IPv6 address", _IPV6), ("an IPv6 address", _IPV6_SHORT))
                  if pat.search(s)]
        return found
