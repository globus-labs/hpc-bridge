"""A bug report the agent can hand the user: a GitHub issue for hpc-bridge's own repo, drafted, scrubbed, never posted.

What it is, in one paragraph: when an agent meets what looks like a bug in hpc-bridge itself, the `report_issue` tool
(server) drafts an issue from what the agent says it was doing, what it expected and what happened. hpc-bridge adds
what it knows of the session: its version, Python and OS, the facility and route, the blocks, and the one-line summaries
of the last calls. Only when the user agrees does it add the last notices it gave (the log excerpt). Everything goes
through one deterministic scrubber (`Scrubber`), which puts a typed placeholder (`<user>`, `<account>`, `<job-id>`, …)
where it finds a username, a home path, an account code, a scheduler job id, an email, a node's hostname, an IP, a UUID
or anything shaped like a credential. The body is written to a file in hpc-bridge's data directory, never inside a git
work tree, and the answer carries the `gh` commands that search for a duplicate and post it. This module runs no
command and reaches no network: the agent posts, with `gh`, on the user's yes.
"""
from __future__ import annotations

import getpass
import os
import platform
import re
import shlex
import socket
import tempfile
import time
from collections import Counter
from collections.abc import Collection, Iterable, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Any

from . import config, state
from .models import IssueDraft

if TYPE_CHECKING:
    from .context import AppCtx

REPO = "globus-labs/hpc-bridge"
NEW_ISSUE_URL = f"https://github.com/{REPO}/issues/new"
RECENT_KEPT = 20           # the calls a session keeps for a report (AppCtx.recent_calls)
SUMMARIES_SHOWN = 10       # the newest calls the body names, each by its one-line summary
NOTICE_KEPT = 2000         # characters of a call's notice kept in memory (cut at a word: never half a secret)
EXCERPT_CALLS = 8          # the newest calls whose notice the opt-in excerpt quotes
EXCERPT_NOTICE_MAX = 600   # characters of one notice in the excerpt, after the scrub
EXCERPT_MAX = 4000         # characters of the whole excerpt, after the scrub
FIELD_MAX = 2000           # characters of one of the agent's fields, after the scrub
TITLE_MAX = 100

# The kinds the scrubber replaces, each with its placeholder `<kind>`, in the words the body names them by.
KINDS = {
    "user": "usernames",
    "home": "home paths",
    "account": "account codes",
    "job-id": "scheduler job ids",
    "email": "emails",
    "host": "node hostnames",
    "ip": "IPs",
    "uuid": "UUIDs",
    "secret": "anything shaped like a credential",
}


# ---- what a session keeps for a report ------------------------------------------------------------------------------

@dataclass(frozen=True)
class RecentCall:
    """One tool call's outcome, as a report may use it. `summary`: the answer's one-line headline (display: built only
    from its structured fields), or that the call raised; `notice`: its notice, or the error's words — quoted only in
    the opt-in excerpt, and scrubbed there."""

    tool: str
    summary: str
    notice: str = ""


def remember(app: AppCtx | None, tool: str, out: Any = None, error: BaseException | None = None) -> None:
    """Keep one call's outcome on the session (`AppCtx.recent_calls`, the newest RECENT_KEPT) for a later report. The
    answer as the server hands it on: `(content, structured)` from FastMCP's conversion, or the tool's own model.
    report_issue's own calls are not kept. Never raises: a record is a courtesy."""
    if app is None or tool == "report_issue":
        return
    try:
        if error is not None:
            summary, notice = f"{tool} raised {type(error).__name__}", str(error)
        else:
            summary, notice = _said(out)
        app.recent_calls.append(RecentCall(tool=tool, summary=_cut(summary, 200), notice=_cut(notice, NOTICE_KEPT)))
    except Exception:  # noqa: BLE001 - a record is a courtesy: it never fails the call
        pass


def _said(out: Any) -> tuple[str, str]:
    """(summary, notice) of an answer: the structured payload's, a list answer's first text block's, or the model's."""
    if isinstance(out, tuple) and len(out) == 2 and isinstance(out[1], dict):
        content, payload = out
        summary = payload.get("summary")
        if not isinstance(summary, str):   # a list answer: its headline is the first text block
            first = content[0] if isinstance(content, list | tuple) and content else None
            summary = getattr(first, "text", "")
        notice = payload.get("notice")
        return str(summary or ""), notice if isinstance(notice, str) else ""
    summary, notice = getattr(out, "summary", ""), getattr(out, "notice", "")
    return (summary if isinstance(summary, str) else ""), (notice if isinstance(notice, str) else "")


def _cut(text: str, n: int) -> str:
    """`text` cut to at most about `n` characters at a word, marked: never half a word, so never half a secret that a
    whole one's pattern would have caught."""
    text = text or ""
    if len(text) <= n:
        return text
    head = text[:n]
    words = head.rsplit(None, 1)
    return (words[0] if len(words) == 2 else "").rstrip() + " …"


# ---- the scrubber ---------------------------------------------------------------------------------------------------

_HEX = "[0-9a-fA-F]"
_TLDS = ("edu|gov|org|com|net|io|us|uk|de|fr|jp|ch|ca|au|nl|it|es|se|fi|no|in|cn|kr|tw|ai|dev|cloud|"
         "local|localdomain|internal|lan|cluster")
# Public services a report may name as they are (the issue tracker, Globus, the package index).
_PUBLIC_DOMAINS = ("globus.org", "github.com", "githubusercontent.com", "pypi.org", "python.org")
# Words that are hpc-bridge's own vocabulary: never a known value to replace, whatever the session holds.
_NEVER = {"login", "compute", "default", "hpc-bridge", "personal", "facility", "local", "none", "null", "true", "false"}
# A value's shape, never ending in a dot (a sentence's full stop is not part of it): a username, an account code, a
# directory name.
_NAME = r"[A-Za-z_](?:[\w.-]{0,30}[\w-])?"
_CODE = r"[A-Za-z0-9](?:[\w.-]*[\w-])?"
_DIR = r"[\w-](?:[\w.-]*[\w-])?"


def _rx(pattern: str, flags: int = 0) -> re.Pattern[str]:
    return re.compile(pattern, flags)


# (kind, pattern) in the order they run. A pattern's group `pre`, when it has one, is kept: a label (`--account=`,
# `scancel `, `Bearer `) stays and only its value is replaced. `(?!<)` keeps a placeholder already put from being
# replaced again. Credentials first (a token may look like anything else), then the shapes that hold other kinds
# (an email holds a username, a home path holds one, a PBS job id holds a hostname).
_SECRET_RULES: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("secret", _rx(r"-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----(?:.*?-----END [A-Z0-9 ]*PRIVATE KEY-----|.*\Z)", re.S)),
    ("secret", _rx(r"(?P<pre>\b[A-Za-z][A-Za-z0-9+.-]*://)[^\s/@:]+:[^\s/@]*(?=@)")),       # a URL's user:password
    ("user", _rx(r"(?P<pre>\b[A-Za-z][A-Za-z0-9+.-]*://)(?!<)[^\s/@:]+(?=@)")),              # a URL's user
    ("secret", _rx(r"(?i)(?P<pre>\bauthorization[\"']?\s*[:=]\s*[\"']?(?:(?:bearer|basic|token)\s+)?)"
                   r"(?!<|(?:bearer|basic|token)\s)[^\s\"',;]+")),
    ("secret", _rx(r"(?i)(?P<pre>\bbearer\s+)(?!<)[^\s\"',;]+")),
    ("secret", _rx(r"\b(?:gh[pousr]_[A-Za-z0-9]{20,}|github_pat_\w{20,}|sk-[A-Za-z0-9_-]{16,}"
                   r"|xox[abprs]-[A-Za-z0-9-]{10,}|AKIA[0-9A-Z]{16})\b")),
    ("secret", _rx(r"\beyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+")),                  # a JWT
    ("secret", _rx(r"\bssh-(?:rsa|ed25519|dss|ecdsa-sha2-nistp\d+)\s+AAAA[A-Za-z0-9+/=]+")),  # an SSH public key
    ("secret", _rx(r"(?i)(?P<pre>\b[\w.-]*(?:token|secret|passw(?:or)?d|passphrase|api[_-]?key|access[_-]?key"
                   r"|private[_-]?key|credentials?|auth[_-]?code)[\"']?\s*[:=]\s*[\"']?)(?!<)[^\s\"',;}\]]{6,}")),
    ("uuid", _rx(rf"\b{_HEX}{{8}}-{_HEX}{{4}}-{_HEX}{{4}}-{_HEX}{{4}}-{_HEX}{{12}}\b")),
    # a long run of letters AND digits, not part of a path or a dotted name: a token, a key, a hash
    ("secret", _rx(r"(?<![\w/.-])(?=[A-Za-z0-9_-]*\d)(?=[A-Za-z0-9_-]*[A-Za-z])[A-Za-z0-9_-]{32,}(?![\w/.-])")),
    ("email", _rx(r"\b[A-Za-z0-9._%+-]+@[A-Za-z0-9-]+(?:\.[A-Za-z0-9-]+)*\.[A-Za-z]{2,}\b")),
)
_HOME_RULES: tuple[tuple[str, re.Pattern[str]], ...] = (
    # /home/alice, /Users/alice, /u/alice (Delta), /global/homes/a/alice (NERSC), /home1/01234/alice (TACC)
    ("home", _rx(r"(?<![\w.-])(?:/global)?/(?:Users|home\d*|homes|u)(?:/[a-z]|/\d+)?/(?!<)" + _DIR)),
    ("home", _rx(r"(?i)\b[A-Z]:\\Users\\(?!<)[^\\\s\"']+")),
    ("user", _rx(r"(?P<pre>(?<![\w/])~)(?!<)" + _NAME)),                                       # ~alice
)
_LABELED_RULES: tuple[tuple[str, re.Pattern[str]], ...] = (
    # a project's or a user's directory on a facility filesystem
    ("account", _rx(r"(?P<pre>(?<![\w>])/(?:lus/[\w-]+/)?projects?/)(?!<)" + _DIR)),
    ("user", _rx(r"(?P<pre>(?<![\w>])/(?:[\w-]+/)?scratch\d?/)(?!<)" + _DIR)),
    # usernames by their labels
    ("user", _rx(r"(?i)(?P<pre>\b(?:user(?:name)?|logname|uid|owner)\s*=\s*[\"']?"
                 r"|\"(?:user(?:name)?|owner|worker_user)\"\s*:\s*\")(?!<)" + _NAME)),
    ("user", _rx(r"(?P<pre>\b(?:squeue|qstat|sacct|showq|qselect)\b[^\n]*?\s-u\s*)(?!<)" + _NAME)),
    ("user", _rx(r"(?P<pre>--user[= ])(?!<)" + _NAME)),
    ("user", _rx(r"(?<![\w.%+<>-])[A-Za-z_][\w.-]{0,31}(?=@[A-Za-z0-9])")),                  # alice@login04
    # account codes by their labels, and by the shapes ACCESS and NERSC give them
    ("account", _rx(r"(?P<pre>--account[= ][\"']?)(?!<)[^\s\"',;]+")),
    ("account", _rx(r"(?P<pre>(?:#SBATCH|#PBS|\bsbatch|\bqsub|\bsrun|\bsalloc)\b[^\n]*?\s-A\s*[\"']?)"
                    r"(?!<)[^\s\"',;]+")),
    ("account", _rx(r"(?i)(?P<pre>\b(?:account|allocation|project)\s*=\s*[\"']?)(?!<)" + _CODE)),
    ("account", _rx(r"(?i)(?P<pre>[\"'](?:account|allocation|project)[\"']\s*:\s*[\"'])(?!<)" + _CODE)),
    ("account", _rx(r"(?i)(?P<pre>\b(?:account|allocation|project)s?\b[ \t:'\"`]*)(?!<)(?=[\w.-]*[A-Za-z])"
                    r"(?=[A-Za-z]*\d|[A-Za-z0-9]+[_-])" + _CODE)),
    ("account", _rx(r"\b(?:TG-)?[A-Z]{3}\d{6}\b|\bm\d{4}(?:_g)?\b")),
    # scheduler job ids by their labels: JobId=…, scancel …, qdel …, "native_id": "…", job 22746797, Slurm 22746797
    ("job-id", _rx(r"(?i)(?P<pre>(?:\b\w*job[ _-]?ids?|\bnative_id|\bscancel|\bqdel|\bqhold|\bqrls|\bqalter|\bqsig"
                   r"|\bsqueue\b[^\n]*?\s-j|\bsacct\b[^\n]*?\s-j|\bqstat(?:\s+-\w+)*|\bscontrol\s+\w+\s+job(?:id)?)"
                   r"[\"']?\s*[:=#]?\s*[\"']?)(?!<)\d+(?:[_.\[][\w.\[\]-]*)?")),
    ("job-id", _rx(r"(?i)(?P<pre>\b(?:(?:batch |array )?jobs?|slurm|pbs)\s*[:#]?\s*)(?!<)"
                   r"(?:\d+\.[A-Za-z][\w.-]*|\d{3,}(?:[_\[][\w\[\]-]*)?)")),
    ("job-id", _rx(r"(?<![\w.])\d{3,}(?:\[\d*\])?\.[A-Za-z][\w-]*(?:\.[\w-]+)*")),          # PBS: 4567890.pbs01.x.gov
    ("job-id", _rx(r"(?m)(?P<pre>^\s*)\d{5,}(?:_\d+|_\[[\d,-]+\])?(?=\s+\S)")),              # a squeue/qstat row's id
    # IPs
    ("ip", _rx(r"(?<![\d.])(?:(?:25[0-5]|2[0-4]\d|1\d\d|[1-9]?\d)\.){3}(?:25[0-5]|2[0-4]\d|1\d\d|[1-9]?\d)(?!\.?\d)")),
    ("ip", _rx(rf"(?<![\w:])(?=[0-9a-fA-F:]*[a-fA-F])(?:{_HEX}{{1,4}}:){{2,7}}{_HEX}{{1,4}}(?![\w:])")),
    ("ip", _rx(rf"(?<![\w:])(?=[0-9a-fA-F:]*{_HEX})(?:{_HEX}{{1,4}}(?::{_HEX}{{1,4}})*)?::"
               rf"(?:{_HEX}{{1,4}}(?::{_HEX}{{1,4}})*)?(?![\w:])")),
    # hostnames: a name under a real top-level domain, and the shapes compute and login nodes are named in
    ("host", _rx(rf"(?<![\w.-])(?!<)(?:[A-Za-z0-9](?:[A-Za-z0-9-]{{0,61}}[A-Za-z0-9])?\.)+(?:{_TLDS})(?![\w-])"
                 r"(?!\.[A-Za-z0-9])", re.I)),
    ("host", _rx(r"(?<![\w.-])(?:(?:login|nid|cn|gpu|uan|dgx|spark)\d+[a-z0-9]*|node-?\d+[a-z0-9]*|exp-\d+-\d+"
                 r"|[a-z][a-z0-9]*-login-?\d+[a-z0-9]*|x\d{4}c\d+s\d+b\d+n\d+)(?![\w.-])", re.I)),
    ("host", _rx(r"(?<![\w.-])[a-z][a-z0-9-]*\[\d[\d,-]*\]")),                     # a nodelist: nid[0010-0012]
)


@dataclass
class Known:
    """What the session knows to be private, by kind: replaced wherever it appears, before the patterns run. `keep`:
    names never replaced (the bound facility's public name and its route's id)."""

    users: set[str] = field(default_factory=set)
    homes: set[str] = field(default_factory=set)
    accounts: set[str] = field(default_factory=set)
    hosts: set[str] = field(default_factory=set)
    job_ids: set[str] = field(default_factory=set)
    keep: set[str] = field(default_factory=set)


class Scrubber:
    """One deterministic pass over text: each private thing becomes its kind's placeholder (`<user>`, `<account>`, …),
    counted by kind in `counts`. The same Scrubber is used for every part of one report, so `counts` is the report's."""

    def __init__(self, known: Known | None = None) -> None:
        known = known or Known()
        keep = {k.lower() for k in known.keep if k} | _NEVER
        self.counts: Counter[str] = Counter()
        self._homes = sorted({h.rstrip("/\\") for h in known.homes if h and len(h.rstrip("/\\")) > 1}, key=len,
                             reverse=True)
        values: dict[str, str] = {}
        for kind, items, least in (("job-id", known.job_ids, 4), ("host", known.hosts, 3),
                                   ("account", known.accounts, 3), ("user", known.users, 2)):
            for v in items:
                v = (v or "").strip()
                if len(v) >= least and v.lower() not in keep and not v.startswith("<"):
                    values.setdefault(v.lower(), kind)
        self._kind_of = values
        alternatives = "|".join(re.escape(v) for v in sorted(values, key=len, reverse=True))
        self._known = _rx(rf"(?<![A-Za-z0-9])(?:{alternatives})(?![A-Za-z0-9])", re.I) if values else None

    def __call__(self, text: str | None) -> str:
        text = text or ""
        for kind, rx in _SECRET_RULES:
            text = self._apply(kind, rx, text)
        for home in self._homes:   # the local home, literally, before the patterns (it may be anywhere)
            text = self._literal("home", home, text)
        for kind, rx in _HOME_RULES:
            text = self._apply(kind, rx, text)
        if self._known is not None:
            text = self._known.sub(self._replace_known, text)
        for kind, rx in _LABELED_RULES:
            text = self._apply(kind, rx, text)
        return text

    def _apply(self, kind: str, rx: re.Pattern[str], text: str) -> str:
        def repl(m: re.Match[str]) -> str:
            if kind == "host" and _public(m.group(0)):
                return m.group(0)
            self.counts[kind] += 1
            pre = m.group("pre") if "pre" in rx.groupindex else None
            return f"{pre or ''}<{kind}>"
        return rx.sub(repl, text)

    def _literal(self, kind: str, value: str, text: str) -> str:
        n = text.count(value)
        if n:
            self.counts[kind] += n
            text = text.replace(value, f"<{kind}>")
        return text

    def _replace_known(self, m: re.Match[str]) -> str:
        kind = self._kind_of.get(m.group(0).lower(), "user")
        self.counts[kind] += 1
        return f"<{kind}>"

    def said(self) -> str:
        """What was replaced, in words: `2 × <job-id>, 1 × <home>` (by kind, the most first); "" for nothing."""
        return ", ".join(f"{n} × `<{k}>`" for k, n in sorted(self.counts.items(), key=lambda kv: (-kv[1], kv[0])))


def _public(host: str) -> bool:
    h = host.lower().rstrip(".")
    return any(h == d or h.endswith("." + d) for d in _PUBLIC_DOMAINS)


def known_values(app: AppCtx | None, keep: Iterable[str] = ()) -> Known:
    """What this machine and the session know to be private: the local username, home and hostname; the remote
    username, the SSH host and its alias, the login node a check ran on; the account the session's blocks charge; the
    job ids of its blocks. Best effort: a value that cannot be read is left out (the patterns still run)."""
    known = Known(keep={k for k in keep if k})
    for name in ("USER", "LOGNAME", "USERNAME"):
        known.users.add(os.environ.get(name, ""))
    try:
        known.users.add(getpass.getuser())
    except Exception:  # noqa: BLE001 - no login name to read: the patterns still run
        pass
    try:
        home = Path.home()
        known.homes.add(str(home))
        known.users.add(home.name)
    except Exception:  # noqa: BLE001 - no home to read
        pass
    known.hosts.add(_local_host())
    known.users.add(config.ssh_user() or "")
    known.hosts.add(config.ssh_host() or "")
    known.accounts.add(config.account() or "")
    if app is not None:
        _session_values(app, known)
    for kind in (known.users, known.homes, known.accounts, known.hosts, known.job_ids):
        kind.discard("")
    return known


def _session_values(app: AppCtx, known: Known) -> None:
    def text(v: object) -> str:
        return str(v) if isinstance(v, str | int) and not isinstance(v, bool) else ""

    known.users.add(text(app.worker_user))
    fac = app.facility
    target = getattr(getattr(fac, "cli", None), "target", None)
    if target is not None:
        known.users.add(text(getattr(target, "user", None)))
        for attr in ("host", "ssh_alias", "host_key_alias"):
            known.hosts.add(text(getattr(target, attr, None)))
    known.hosts.add(text(getattr(fac, "alias", None)))
    known.accounts.add(text(getattr(getattr(fac, "profile", None), "account", None)))
    opts = getattr(fac, "_user_opts", None)   # a facility endpoint's template defaults (facility.mep)
    if isinstance(opts, dict):
        known.accounts.add(text(opts.get("account")))
    known.accounts.add(text(app.compute_choice.get("account")))
    for rt in app.shapes.values():
        known.accounts.add(text(rt.user_endpoint_config.get("account")))
        known.job_ids.add(text(rt.block.job))
        canary = rt.last_canary
        if canary is not None:
            known.hosts.add(text(canary.worker_host))
            known.job_ids.add(text(canary.worker_job))
            known.users.add(text(canary.worker_user))


def _local_host() -> str:
    try:
        return socket.gethostname()
    except OSError:
        return ""


# ---- the draft ------------------------------------------------------------------------------------------------------

@dataclass(frozen=True)
class Setting:
    """What the server knows of the session beside its records (server._report_setting): the bound facility's key
    (None: none bound), the route in words, its scheduler, each block's state as last known, and the two start flags."""

    facility: str | None = None
    route: str = ""
    scheduler: str | None = None
    blocks: tuple[tuple[str, str], ...] = ()
    reach: bool = False
    stewards: bool = False


_STOP = {"after", "again", "also", "although", "and", "answer", "answered", "answering", "answers", "are", "but",
         "does", "even", "for", "from", "gave", "gives", "have", "instead", "into", "it's", "its", "keeps", "never",
         "not", "nothing", "once", "only", "returns", "said", "says", "shows", "still", "than", "that", "the", "then",
         "there", "this", "was", "were", "what", "when", "which", "while", "with", "without", "would"}


def draft(app: AppCtx | None, *, doing: str, expected: str, happened: str, facility: str | None = None,
          title: str | None = None, include_log_excerpt: bool = False, setting: Setting | None = None,
          tools: Collection[str] = ()) -> IssueDraft:
    """The issue: title and body built and scrubbed, the body written to a file outside any git work tree, and the
    `gh` commands that search for a duplicate and post it. Never posts and runs nothing."""
    if not (happened or "").strip():
        return IssueDraft(phase="refused", notice=(
            "Nothing drafted: `happened` is empty. Say what came back (its summary or notice), with what you were "
            "doing and what you expected."))
    setting = setting or Setting()
    keep = {setting.facility or "", (setting.facility or "").removesuffix("-personal")}
    scrub = Scrubber(known_values(app, keep))
    recent: list[RecentCall] = list(getattr(app, "recent_calls", ()) or ())

    def field_text(text: str | None) -> str:
        return _cut(scrub(text).strip(), FIELD_MAX) or "_(not said)_"

    sections = [
        ("What happened", field_text(happened)),
        ("What was expected", field_text(expected)),
        ("What the agent was doing", field_text(doing)),
        ("Environment", scrub(_environment(setting, facility))),
        ("Recent tool calls", scrub(_recent_lines(recent))),
    ]
    if include_log_excerpt:
        sections.append(("Log excerpt", _excerpt(recent, scrub)))
    text = "\n\n".join(f"## {head}\n{body}" for head, body in sections)
    name = _cut(scrub((title or "").strip() or (happened or "").strip().splitlines()[0]), TITLE_MAX).strip()
    name = " ".join(name.split()) if name.strip(" …") else "hpc-bridge bug report"
    body = text + "\n\n---\n" + _footer(scrub)
    path = write_body(body)
    terms = search_terms(name, f"{scrub(doing)} {scrub(happened)}", tools)
    search = f'gh issue list --repo {REPO} --search "{terms}" --state all'
    create = f"gh issue create --repo {REPO} --title {shlex.quote(name)} --body-file {shlex.quote(str(path))}"
    return IssueDraft(phase="drafted", title=name, body_file=str(path), search_command=search, create_command=create,
                      log_excerpt=include_log_excerpt, scrubbed=dict(scrub.counts), body=body,
                      notice=_rule(path, include_log_excerpt, any(c.notice for c in recent)))


def _environment(s: Setting, said: str | None) -> str:
    lines = [f"- hpc-bridge {_version()}, Python {platform.python_version()}, "
             f"{platform.system()} {platform.release()} ({platform.machine()})"]
    if s.facility:
        how = ", ".join(x for x in (s.route, {"slurm": "Slurm", "pbs": "PBS"}.get(s.scheduler or "", "")) if x)
        lines.append(f"- Facility: {s.facility}" + (f" ({how})" if how else ""))
    else:
        lines.append("- Facility: none connected")
    if said and said.strip() and said.strip() != s.facility:
        lines.append(f"- Facility, as the agent named it: {' '.join(said.split())[:80]}")
    blocks = ", ".join(f"{shape} {state_}" for shape, state_ in s.blocks)
    lines.append(f"- Blocks: {blocks or 'none yet'}")
    lines.append(f"- Reach tools {'on' if s.reach else 'off'}; stewards {'on' if s.stewards else 'off'}")
    return "\n".join(lines)


def _recent_lines(recent: Sequence[RecentCall]) -> str:
    shown = list(recent)[-SUMMARIES_SHOWN:]
    if not shown:
        return "_(none recorded by this server process)_"
    lines = ["Oldest first; each is the answer's own one-line summary."]
    lines += [f"- `{c.tool}`: {c.summary or '(no summary)'}" for c in shown]
    return "\n".join(lines)


def _excerpt(recent: Sequence[RecentCall], scrub: Scrubber) -> str:
    """The last notices hpc-bridge gave (EXCERPT_CALLS calls at most), each scrubbed and then cut to
    EXCERPT_NOTICE_MAX characters, the newest kept first until EXCERPT_MAX: bounded whatever the session said."""
    kept: list[str] = []
    room = EXCERPT_MAX
    for c in reversed([c for c in recent if c.notice][-EXCERPT_CALLS:]):
        line = f"{c.tool}: {_cut(' '.join(scrub(c.notice).split()), EXCERPT_NOTICE_MAX)}".replace("```", "'''")
        if len(line) + 1 > room:
            break
        kept.append(line)
        room -= len(line) + 1
    if not kept:
        return "_(no notices recorded by this server process)_"
    return ("The last notices hpc-bridge gave, oldest first, scrubbed; included because the user agreed.\n\n"
            "```text\n" + "\n".join(reversed(kept)) + "\n```")


def _footer(scrub: Scrubber) -> str:
    found = scrub.said()
    what = (f"it replaced {found}" if found else "it found nothing to replace")
    return (f"_Drafted with hpc-bridge's `report_issue` tool. hpc-bridge scrubbed this report before anyone saw it: "
            f"{what}. It replaces {_listed(list(KINDS.values()))} with placeholders such as `<user>`._")


def _listed(words: list[str]) -> str:
    return ", ".join(words[:-1]) + f" and {words[-1]}" if len(words) > 1 else "".join(words)


def _rule(path: Path, excerpt: bool, notices: bool) -> str:
    """The answer's notice: what the agent does with the draft, the user's yes first."""
    if excerpt:
        ask = ""
    elif notices:
        ask = (" Ask the user whether to include the scrubbed log excerpt (hpc-bridge's last notices); on a yes, call "
               "report_issue again with include_log_excerpt=true and show that draft.")
    else:
        ask = " No notices are recorded, so there is no log excerpt to offer."
    return (
        "Nothing was posted. Never post without the user's explicit yes. Search for duplicates first: run "
        "search_command; if an issue already covers this, offer to add to it instead (`gh issue comment <number> "
        f"--repo {REPO} --body-file {shlex.quote(str(path))}`). Show the user the whole draft, title and body." + ask +
        " Post with create_command (or the comment) only on the user's yes to the draft they saw. If gh is missing or "
        f"not signed in (`gh auth status`), give the user the title and body to post at {NEW_ISSUE_URL}.")


def search_terms(title: str, text: str, tools: Collection[str]) -> str:
    """A few words to search the tracker with: the hpc-bridge tools the report names (two at most), then the title's
    first two distinctive words; letters, digits, `_` and `-` only, so the quoted search is safe in any shell."""
    by_name = sorted(tools, key=lambda t: ("_" not in t, t))   # `stop_endpoint` before a plain word like `status`
    named = [t for t in by_name if re.search(rf"(?<![\w-]){re.escape(t)}(?![\w-])", f"{title} {text}")][:2]
    words = [w for w in re.findall(r"[A-Za-z][A-Za-z0-9_-]{3,}", re.sub(r"<[a-z-]+>", " ", title))
             if w.lower() not in _STOP and w not in named][:2]
    return " ".join(named + words) or "hpc-bridge"


def _version() -> str:
    try:
        from importlib.metadata import version

        return version("hpc-bridge")
    except Exception:  # noqa: BLE001 - not installed as a distribution (a source checkout on PYTHONPATH)
        return "unknown"


def reports_dir() -> Path:
    """Where a draft's body is written: `reports/` in the plugin's data directory (CLAUDE_PLUGIN_DATA) or hpc-bridge's
    state directory (HPC_BRIDGE_STATE_DIR, else ~/.hpc-bridge). Never inside a git work tree — the user's project, or
    an hpc-bridge checkout a data directory was pointed into: there a fresh private temporary directory is used."""
    base = Path(config.env("CLAUDE_PLUGIN_DATA") or state._state_dir()).expanduser()
    d = (base / "reports").resolve()
    if _in_work_tree(d):
        return Path(tempfile.mkdtemp(prefix="hpc-bridge-report-"))
    d.mkdir(mode=0o700, parents=True, exist_ok=True)
    return d


def _in_work_tree(d: Path) -> bool:
    return any((p / ".git").exists() for p in (d, *d.parents))


def write_body(body: str) -> Path:
    """Write the body to a new file of its own (0600) in `reports_dir()`; the path."""
    stamp = time.strftime("%Y%m%d-%H%M%S")
    fd, name = tempfile.mkstemp(dir=reports_dir(), prefix=f"issue-{stamp}-", suffix=".md")
    with os.fdopen(fd, "w", encoding="utf-8") as fh:
        fh.write(body)
    return Path(name)
