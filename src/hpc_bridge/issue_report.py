"""A bug report the agent can hand the user: a GitHub issue for hpc-bridge's own repo, drafted, scrubbed, never posted.

What it is, in one paragraph: when an agent meets what looks like a bug in hpc-bridge itself, the `report_issue` tool
(server) drafts an issue from what the agent says it was doing, what it expected and what happened. hpc-bridge adds
what it knows of the session: its version, Python and OS, the facility and route, the blocks, and the one-line summaries
of the last calls. Only when the user agrees does it add the last notices it gave (the log excerpt). The issue is
PUBLIC, so everything goes through one deterministic scrubber, twice (`scrubbed_by`): the first pass learns the
usernames, accounts, hosts and job ids its patterns find, and the second replaces those everywhere they appear, with a
typed placeholder (`<user>`, `<account>`, `<job-id>`, …). The body is written to a file in hpc-bridge's data
directory, never inside a git work tree, and the answer carries the `gh` commands that look for a duplicate and post
it. This module runs no command and reaches no network: the agent posts, with `gh`, on the user's yes.
"""
from __future__ import annotations

import functools
import getpass
import os
import platform
import re
import shlex
import socket
import tempfile
import time
from collections import Counter
from collections.abc import Callable, Collection, Iterable, Sequence
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal, get_args, get_origin

from . import config, state
from .models import IssueDraft

if TYPE_CHECKING:
    from .context import AppCtx

REPO = "globus-labs/hpc-bridge"
NEW_ISSUE_URL = f"https://github.com/{REPO}/issues/new"
RECENT_KEPT = 20           # the calls a session keeps for a report (AppCtx.recent_calls)
SUMMARIES_SHOWN = 10       # the newest calls the body names, each by its one-line summary
NOTICE_KEPT = 20_000       # characters of a call's notice kept in memory: a memory bound far past what is ever quoted
EXCERPT_CALLS = 8          # the newest calls whose notice the opt-in excerpt quotes
EXCERPT_NOTICE_MAX = 600   # characters of one notice in the excerpt, after the scrub
EXCERPT_MAX = 4000         # characters of the whole excerpt, after the scrub
FIELD_MAX = 2000           # characters of one of the agent's fields, after the scrub
FACILITY_SAID_MAX = 80     # characters of the facility as the agent named it, after the scrub
TITLE_MAX = 100
UNKNOWN_TOOL = "<unknown tool>"

# The kinds the scrubber replaces, each with its placeholder `<kind>`, in the words the body names them by.
KINDS = {
    "user": "usernames",
    "home": "your home directory",
    "path": "directories under a storage root",
    "account": "account codes",
    "job-id": "scheduler job ids",
    "email": "emails",
    "host": "node hostnames",
    "ip": "IPs",
    "uuid": "UUIDs",
    "secret": "anything shaped like a credential",
    "facility": "a facility name you gave it yourself",
}
_LEARNED = ("user", "account", "host", "job-id")   # the kinds the first pass learns, to replace them everywhere


# ---- what a session keeps for a report ------------------------------------------------------------------------------

@dataclass(frozen=True)
class RecentCall:
    """One tool call's outcome, as a report may use it. `tool`: one of hpc-bridge's tools, else UNKNOWN_TOOL (never a
    name as a client typed it). `summary`: the answer's one-line headline (display: built only from its structured
    fields), or that the call raised; `notice`: its notice — quoted only in the opt-in excerpt, and scrubbed there. A
    call that raised keeps no words: an error can quote the call's arguments (pydantic's `input_value=…`)."""

    tool: str
    summary: str
    notice: str = ""


def remember(app: AppCtx | None, tool: str, out: Any = None, error: BaseException | None = None, *,
             ours: Collection[str]) -> None:
    """Keep one call's outcome on the session (`AppCtx.recent_calls`, the newest RECENT_KEPT) for a later report. `out`:
    the answer as the server hands it on, `(content, structured)` from FastMCP's conversion or the tool's own model.
    `ours`: hpc-bridge's tool names; any other name is kept as UNKNOWN_TOOL. A call that raised is kept as its error's
    TYPE only. report_issue's own calls are not kept. Never raises: a record is a courtesy."""
    if app is None or tool == "report_issue":
        return
    try:
        name = tool if tool in ours else UNKNOWN_TOOL
        if error is not None:
            summary, notice = f"{name} raised {type(error).__name__}", ""
        else:
            summary, notice = _said(out)
        app.recent_calls.append(RecentCall(tool=name, summary=_cut(summary, 200), notice=_cut(notice, NOTICE_KEPT)))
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
    """`text` cut to at most about `n` characters at a word, marked. Only ever applied AFTER the scrub (and as the
    memory bound NOTICE_KEPT, at a word, far past what an excerpt quotes)."""
    text = text or ""
    if len(text) <= n:
        return text
    words = text[:n].rsplit(None, 1)
    return (words[0] if len(words) == 2 else "").rstrip() + " …"


# ---- text that must not reach a public issue as it is ---------------------------------------------------------------

_ANSI = re.compile(r"\x1b\[[0-?]*[ -/]*[@-~]|\x1b\][^\x07\x1b]*(?:\x07|\x1b\\)?")
_CONTROLS = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f\x7f-\x9f\u200b-\u200f\u202a-\u202e\u2066-\u2069\ufeff]")
# An @mention as GitHub reads one: after a start, a space or punctuation, never inside a word or an address.
_MENTION = re.compile(r"(?<![\w`<>@./+-])@(?=[A-Za-z0-9][A-Za-z0-9-]{0,38}(?![A-Za-z0-9-]))")


def clean(text: str | None, *, one_line: bool = False) -> str:
    """`text` with terminal escapes and control characters out (tabs and newlines kept unless `one_line`)."""
    text = (text or "").replace("\r\n", "\n").replace("\r", "\n")
    text = _CONTROLS.sub("", _ANSI.sub("", text))
    return " ".join(text.split()) if one_line else text


def defuse(text: str) -> str:
    """Every @mention broken with an empty HTML comment (`@<!-- -->name`), so posting it notifies nobody."""
    return _MENTION.sub("@<!-- -->", text)


# ---- the scrubber ---------------------------------------------------------------------------------------------------

_HEX = "[0-9a-fA-F]"
# Top-level domains a hostname is read under with one dot (`fakelab.org`); any two-letter country code needs two dots
# (`login.site.be`), so a file (`README.md`, `MANIFEST.in`) and a Python attribute (`self.id`) never read as a host.
def _words(text: str) -> frozenset[str]:
    return frozenset(text.split())


_GTLDS = _words("com net org edu gov mil int info biz name pro io ai dev app cloud site online tech science xyz "
                "example test invalid local localdomain internal lan cluster corp")
# Public services a report names as they are: the tracker, Globus, the package index, documentation sites.
_PUBLIC_DOMAINS = ("globus.org", "github.com", "githubusercontent.com", "pypi.org", "python.org", "pydantic.dev",
                   "readthedocs.io", "readthedocs.org", "astral.sh")
# Words never replaced as a known value, whatever the session holds: hpc-bridge's own vocabulary and common words.
_NEVER = _words("login compute default hpc-bridge personal facility local none null true false root admin user "
                "users test home data work scratch debug guest nobody shared public project projects staff cpu "
                "gpu node main batch")
# What follows "runs as" that is no username.
_AS_WORDS = _words("expected intended designed before usual normal planned documented well follows such part "
                   "needed shown described a an the it is if one soon long much many far root")

# Values' shapes, never ending in a dot (a sentence's full stop is not part of a value).
_NAME = r"[A-Za-z_](?:[\w.-]{0,30}[\w-])?"                       # a username
_CODE = r"[A-Za-z0-9](?:[\w.-]*[\w-])?"                           # an account code
_LABEL = r"[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?"        # one label of a hostname
_HOSTV = rf"{_LABEL}(?:\.{_LABEL})*"                              # a hostname, short or dotted
_NODE = r"[A-Za-z][A-Za-z0-9-]*\d[A-Za-z0-9-]*(?![\w.-])"         # a short node name: it has a digit
_SEG = r"[^/\s'\"`:;,()<>\[\]{}|*?]*[^/\s'\"`:;,()<>\[\]{}|*?.]"  # a path segment, never ending in a dot
# Where facilities keep users' and projects' files: a path under one is the user's or the project's.
_ROOTS = (r"(?:home\d*|homes|Users|u|scratch\d*|work\d*|projects?|lus|lustre|gpfs|eagle|grand|flare|pscratch|global"
          r"|expanse|anvil|ccs|p|storage|mnt|nfs|fs\d*|cfs|ocean|glade|(?:private/)?var/folders)")
_SECRET_WORD = (r"(?:token|secret|pass(?:word|wd|phrase|code)?|api[_-]?key|access[_-]?key|private[_-]?key"
                r"|client[_-]?secret|credentials?|auth[_-]?code)")


@dataclass(frozen=True)
class _Rule:
    """One pattern. `kind`: its placeholder. The groups `pre` and `post`, when present, are kept (a label such as
    `--account=` or `scancel `, a path's root and file name); the group `v`, else the rest, is the value. `learn`: the
    first pass learns the value, so the second replaces it everywhere. `check`: may decline a match. `repeat`: run until
    nothing changes (a list: `a1, b2 and c3`)."""

    kind: str
    rx: re.Pattern[str]
    learn: bool = False
    check: Callable[[re.Match[str]], bool] | None = None
    repeat: bool = False
    path: bool = False


def _r(kind: str, pattern: str, flags: int = 0, **kw: Any) -> _Rule:
    return _Rule(kind, re.compile(pattern, flags), learn=kw.pop("learn", kind in _LEARNED), **kw)


def _token_like(m: re.Match[str]) -> bool:
    """A run of 24+ letters and digits is a token when it is no digest (`sha256:…`) and one stretch of it, between
    `-` and `_`, is long (`hpc-bridge-login07-site` is a name, not a token)."""
    v, before = m.group(0), m.string[max(0, m.start() - 7):m.start()].lower()
    if before.endswith(("sha256:", "sha1:", "md5:", "sha512:")):
        return False
    return (any(c.isdigit() for c in v) and any(c.isalpha() for c in v)
            and max(len(s) for s in re.split(r"[-_]", v)) >= 16)


def _base64_like(m: re.Match[str]) -> bool:
    """Base64 with `/` or `+`: never a path (none starts with `/`, and a path's parts are short words)."""
    v = m.group(0).rstrip("=")
    if v.startswith("/") or not (any(c.isupper() for c in v) and any(c.islower() for c in v)
                                 and any(c.isdigit() for c in v)):
        return False
    return "+" in v or ("/" in v and max(len(s) for s in v.split("/")) >= 12)


def _an_address(m: re.Match[str]) -> bool:
    """An IPv4 address, not a version: not after a package's name (`globus-compute-endpoint 2.31.0.1`)."""
    before = re.search(r"(\S+)\s+$", m.string[:m.start()])
    return before is None or ("-" not in before.group(1) and before.group(1).lower() not in ("version", "v"))


def _a_hostname(m: re.Match[str]) -> bool:
    tld, dots = m.group("tld").lower(), m.group(0).count(".")
    return tld in _GTLDS or (len(tld) == 2 and dots >= 2)


def _a_username(m: re.Match[str]) -> bool:
    return m.group("v").lower() not in _AS_WORDS


_OCT = r"(?:25[0-5]|2[0-4]\d|1\d\d|[1-9]?\d)"
_RULES: tuple[_Rule, ...] = (
    # -- credentials first: a token may look like anything else
    _r("secret", r"-----BEGIN [A-Z0-9 ]*PRIVATE KEY(?: BLOCK)?-----(?:.*?-----END [A-Z0-9 ]*PRIVATE KEY(?: BLOCK)?-----"
                 r"|.*\Z)", re.S),
    _r("secret", r"PuTTY-User-Key-File-\d+:.*?(?:Private-MAC:\s*\S+|\Z)", re.S),
    _r("secret", r"(?P<pre>\b[A-Za-z][A-Za-z0-9+.-]*://)[^\s/@:]+:[^\s/@]*(?=@)"),       # a URL's user:password
    _r("user", r"(?P<pre>\b[A-Za-z][A-Za-z0-9+.-]*://)(?!<)[^\s/@:]+(?=@)"),               # a URL's user
    _r("secret", r"(?i)(?P<pre>\bauthorization[\"']?\s*[:=]\s*[\"']?(?:(?:bearer|basic|token)(?:\s+|%20))?)"
                 r"(?!<|(?:bearer|basic|token)(?:\s|%20))[^\s\"',;&]+"),
    _r("secret", r"(?i)(?P<pre>\bbearer(?:\s+|%20))(?!<)[^\s\"',;&]+"),
    _r("secret", r"(?i)(?P<pre>\b(?:set-)?cookie\s*:\s*)(?!<)[^\n\"']+"),
    _r("secret", r"(?i)(?P<pre>\bx-[\w-]*(?:key|token|auth|secret)[\w-]*\s*:\s*)(?!<)[^\s\"',;]+"),
    _r("secret", r"\b(?:gh[pousr]_[A-Za-z0-9]{20,}|github_pat_\w{20,}|glpat-[A-Za-z0-9_-]{16,}|sk-[A-Za-z0-9_-]{16,}"
                 r"|xox[abprs]-[A-Za-z0-9-]{10,}|AKIA[0-9A-Z]{16})\b"),
    _r("secret", r"\beyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+"),                  # a JWT
    _r("secret", r"\bssh-(?:rsa|ed25519|dss|ecdsa-sha2-nistp\d+)\s+AAAA[A-Za-z0-9+/=]+"),  # an SSH public key
    _r("secret", r"\bMII[A-Za-z0-9+/]{8,}={0,2}"),                                          # a DER key, base64
    _r("secret", r"(?i)(?P<pre>--(?:password|passwd|pass|passphrase|passcode|token|secret|api[-_]?key|access[-_]?key"
                 r"|client[-_]?secret)(?:=|\s+)[\"']?)(?!<)[^\s\"']+"),
    _r("secret", r"(?P<pre>\b(?:sshpass|mysql|mysqldump|mysqladmin|mariadb)\b[^\n]*?\s-p\s*[\"']?)(?!<)[^\s\"']+"),
    _r("secret", r"(?P<pre>\bmachine\s+\S+\s+(?:login\s+\S+\s+)?password\s+)(?!<)\S+"),    # a .netrc line
    _r("secret", r"(?i)(?P<pre>[?&](?:code|key|sig|signature|sessionid|session|token|access_token|refresh_token"
                 r"|id_token|secret|password|passwd|auth|apikey|api_key|client_secret)=)(?!<)[^&\s#\"']+"),
    _r("secret", r"(?P<pre>\b[A-Z][A-Z0-9_]*(?:PASS|SECRET|TOKEN|KEY|CREDENTIALS?)[A-Z0-9_]*\s*=\s*[\"']?)"
                 r"(?!<)[^\s\"';]+"),                                                       # FOO_TOKEN=…
    _r("secret", rf"(?i)(?P<pre>\b[\w.-]*{_SECRET_WORD}[\"']?\s*=\s*[\"']?)(?!<)[^\s\"',;}}\]&]+"),
    _r("secret", rf"(?i)(?P<pre>\b[\w.-]*{_SECRET_WORD}[\"']?\s*:\s*[\"']?)(?!<)[^\s\"',;}}\]]{{6,}}"),
    _r("secret", r"(?i)(?P<pre>\b(?:token|secret|password|passwd|passphrase|passcode|api[ _-]?key|credential)s?\b"
                 r"[^'\"\n]{0,24}?[\"'])(?!<)[^\"'\s]{4,}(?=[\"'])"),                        # the token was 'x'
    _r("uuid", rf"\b{_HEX}{{8}}-{_HEX}{{4}}-{_HEX}{{4}}-{_HEX}{{4}}-{_HEX}{{12}}\b"),
    _r("secret", r"(?<![\w/.+=-])[A-Za-z0-9_-]{24,}(?![\w/.+=-])", check=_token_like),
    _r("secret", r"(?<![\w/+=.-])[A-Za-z0-9+/]{20,}={0,2}(?![\w/+=])", check=_base64_like),
    _r("email", r"\b[A-Za-z0-9._%+-]+@[A-Za-z0-9-]+(?:\.[A-Za-z0-9-]+)*\.[A-Za-z]{2,}\b"),
)
_PATH_RULES: tuple[_Rule, ...] = (
    _r("home", r"(?i)\b[A-Z]:\\Users\\(?!<)[^\\\s\"']+"),
    _r("user", r"(?P<pre>(?<![\w/])~)(?!<)" + _NAME),                                          # ~alice
    # /eagle/<proj>/<user>/run/out.log → /eagle/<path>/out.log: the root and a file name stay
    _r("path", rf"(?<![\w.:/~-])/{_ROOTS}(?:/{_SEG})+/?", path=True),
)
_LABELED: tuple[_Rule, ...] = (
    # -- usernames, by their labels
    _r("user", r"(?i)(?P<pre>\b(?:user(?:name|id)?|logname|uid|owner)\s*=\s*[\"']?"
               r"|\"(?:user(?:name)?|owner|worker_user)\"\s*:\s*\")(?!<)" + _NAME),
    _r("user", r"(?P<pre>\b(?:squeue|qstat|sacct|showq|qselect|ps|top|pkill|killall)\b[^\n]*?\s-[uU]\s*)(?!<)" + _NAME),
    _r("user", r"(?P<pre>--user[= ])(?!<)" + _NAME),
    _r("user", r"(?P<pre>\bssh\b[^\n]*?\s-l\s*)(?!<)" + _NAME),
    _r("user", r"(?m)(?P<pre>^[ \t]*User[ \t]+)(?!<)" + _NAME + r"(?=[ \t]*$)"),              # ~/.ssh/config
    _r("user", r"(?P<pre>\bsacctmgr\b[^\n]*?\bUser\s+)(?!<)" + _NAME),
    _r("user", r"(?i)(?P<pre>\bfor user\s+[\"']?)(?!<)" + _NAME),
    _r("user", r"(?i)(?P<pre>\b(?:runs?|ran|running|logged in|logs in|log in|login complete|signed in|connected"
               r"|authenticated|mapped|executes?|executed|executing|submitted)\s+as\s+[\"']?)(?!<)(?P<v>" + _NAME + ")",
       check=_a_username),
    _r("user", r"(?P<pre>\bwhoami\b[^\n]*\n[ \t]*)(?!<)" + _NAME),
    _r("user", r"(?P<pre>\bmachine\s+\S+\s+login\s+)(?!<)" + _NAME),                          # a .netrc line
    _r("user", r"(?P<pre>\bownership of\b[^\n]*?:\s+)(?!<)" + _NAME + r"(?=:)"),               # chown's words
    _r("user", r"(?m)(?P<pre>^[-dlcbps][-rwxsStT]{9}[.+@]?\s+\d+\s+)(?!<)" + _NAME),         # an ls -l row
    _r("user", r"(?<![\w.%+<>@-])" + _NAME + r"(?=@(?!git\+|https?:|<)[A-Za-z0-9])"),        # alice@login04
    # -- account codes, by their labels and by the shapes ACCESS, NERSC and NCSA give them
    _r("account", r"(?P<pre>--account[= ][\"']?)(?!<)[^\s\"',;]+"),
    _r("account", r"(?P<pre>(?:#SBATCH|#PBS|\bsbatch|\bqsub|\bsrun|\bsalloc)\b[^\n]*?\s-A\s*[\"']?)(?!<)[^\s\"',;]+"),
    _r("account", r"(?i)(?P<pre>(?<![A-Za-z0-9])(?:\w*_)?(?:account|allocation|project)\s*=\s*[\"']?)(?!<)" + _CODE),
    _r("account", r"(?i)(?P<pre>[\"'](?:account|allocation|project)[\"']\s*:\s*[\"'])(?!<)" + _CODE),
    _r("account", r"(?i)(?P<pre>\b(?:account|allocation)s?\b[ \t:'\"`]*)(?!<)(?=[\w.-]*[A-Za-z])"
                  r"(?=[A-Za-z]*\d|[A-Za-z0-9]+[_-])" + _CODE),
    _r("account", r"(?P<pre>\b[Pp]roject\s+[\"']?)(?!<)(?=[A-Z])" + _CODE),                  # member of project Foo
    _r("account", r"(?P<pre>\bsacctmgr\b[^\n]*?\bAccount\s+)(?!<)" + _CODE),
    _r("account", r"\b(?:TG-|x-)?(?!(?:nid|gpu|cpu|uan)\d)[A-Za-z]{3}\d{6}\b|\bm\d{4}(?:_g)?\b"
                  r"|\b[a-z]{4}-(?:delta-(?:cpu|gpu)|dtai-gh)\b"),                         # ACCESS, NERSC, NCSA
    # -- scheduler job ids, by their labels and shapes
    _r("job-id", r"(?i)(?P<pre>(?:\b\w*job[ _-]?ids?|\bnative_id|\bscancel|\bqdel|\bqhold|\bqrls|\bqalter|\bqsig"
                 r"|\b(?:squeue|sacct|sstat)\b[^\n]*?\s-j|\bqstat(?:\s+-\w+)*|\bscontrol\s+\w+\s+job(?:id)?)"
                 r"[\"']?\s*[:=#]?\s*[\"']?)(?!<)\d+(?:\[\d*\])?(?:\.[A-Za-z][\w-]*(?:\.[\w-]+)*)?"),
    _r("job-id", r"(?i)(?P<pre>\b(?:(?:batch |array )?job(?: allocation)?|slurm|pbs)\s*[:#]?\s*)(?!<)"
                 r"(?:\d+\.[A-Za-z][\w.-]*|\d{5,}(?:_\d+|_?\[[\d,%-]*\])?)"),
    _r("job-id", r"(?<![\w.])\d{3,}(?:\[\d*\])?\.[A-Za-z][\w-]*(?:\.[\w-]+)*"),            # PBS: 4567890.pbs01.x.gov
    _r("job-id", r"(?<![\w.])\d{5,}(?=\.(?:\d+|batch|extern|interactive)\b)"),              # a step: 9100001.0
    _r("job-id", r"(?<![\w.])\d{5,}(?=_(?:\d+|\[[\d,%-]+\]))"),                            # an array task: 9100001_4
    _r("job-id", r"(?P<pre>\bslurm-)\d{3,}"),                                                # slurm-9100001.out
    _r("user", r"(?m)(?P<pre>^\s*<job-id>\s+\S+\s+)(?!<)" + _NAME + r"(?=\s+\d+:\d\d:\d\d\s+[A-Z]\b)"),  # a qstat row
    # -- IPs
    _r("ip", rf"(?<![\w.])(?:{_OCT}\.){{3}}{_OCT}(?![\w-]|\.\d)", check=_an_address),
    _r("ip", rf"(?<![\w:])(?=[0-9a-fA-F:]*[a-fA-F])(?:{_HEX}{{1,4}}:){{2,7}}{_HEX}{{1,4}}(?![\w:])"),
    _r("ip", r"(?<![\w:])(?:\d{1,4}:){4,7}\d{1,4}(?![\w:])"),
    _r("ip", rf"(?<![\w:])(?=[0-9a-fA-F:]*{_HEX})(?:{_HEX}{{1,4}}(?::{_HEX}{{1,4}})*)?::"
             rf"(?:{_HEX}{{1,4}}(?::{_HEX}{{1,4}})*)?(?![\w:])"),
    # -- hostnames: nodelists, dotted names under a real domain, node names, and names by their labels
    _r("host", r"(?<![\w.-])[a-z][a-z0-9-]*\[\d[\d,-]*\]"),                                  # nid[0010-0012]
    _r("host", rf"(?<![\w.-])(?!<)(?:{_LABEL}\.)+(?P<tld>[A-Za-z]{{2,24}})(?![\w-])(?!\.[A-Za-z0-9])", re.I,
       check=_a_hostname),
    _r("host", r"(?<![\w.-])(?:nid\d{3,}|login\d+|uan\d+|x\d{4}c\d+s\d+b\d+n\d+|[a-z][a-z0-9]*-login-?\d+[a-z0-9]*"
               r"|exp-\d+-\d+)(?![\w.-])", re.I),
    _r("host", r"(?i)(?P<pre>(?:<user>|\b(?:ran|runs|running|run|landed|pinned|started|starts|executing|executed"
               r"|scheduled|is|was|job|task|block|worker|step|process))\s+on\s+(?:node\s+|host\s+)?)(?!<)" + _NODE),
    _r("host", r"(?P<pre><host>(?:\s*,\s*|\s+and\s+|\s*\+\s*))(?!<)" + _NODE, repeat=True),
    _r("host", r"(?i)(?P<pre>\b(?:connect to host|resolve hostname|on node)\s+)(?!<)" + _HOSTV),
    _r("host", r"(?i)(?P<pre>\b(?:hostname|nodename|batchhost|nodelist|exec_host|exec_vnode|alloc_node)\s*[:=]\s*"
               r"\(?)(?!<)" + _HOSTV),
)


@dataclass
class Known:
    """What the session knows to be private, by kind: replaced wherever it appears as a whole word. A value shorter
    than 4 characters, or a common word (`root`), is replaced only where a label puts it (`squeue -u ed`). `keep`:
    names never replaced (the bound registry facility's public id). `public_hosts`: hostnames the registry publishes."""

    users: set[str] = field(default_factory=set)
    homes: set[str] = field(default_factory=set)
    accounts: set[str] = field(default_factory=set)
    hosts: set[str] = field(default_factory=set)
    job_ids: set[str] = field(default_factory=set)
    facilities: set[str] = field(default_factory=set)
    keep: set[str] = field(default_factory=set)
    public_hosts: set[str] = field(default_factory=set)

    def with_learned(self, learned: dict[str, set[str]]) -> Known:
        return replace(self, users=self.users | learned.get("user", set()),
                       accounts=self.accounts | learned.get("account", set()),
                       hosts=self.hosts | learned.get("host", set()),
                       job_ids=self.job_ids | learned.get("job-id", set()))


def _global(kind: str, v: str) -> bool:
    """Whether a known value is replaced everywhere: 4+ characters and no common word; a job id with 5+ digits (or the
    PBS form), so a year is never one; a facility name the user gave it with 3+."""
    if kind == "facility":
        return len(v) >= 3
    if kind == "job-id":
        return len(v) >= 5 or not v.isdigit()
    return len(v) >= 4


class Scrubber:
    """One deterministic pass over text: each private thing becomes its kind's placeholder (`<user>`, `<account>`, …),
    counted by kind in `counts`; the values the label rules found are in `learned` (for `scrubbed_by`'s second pass).
    One Scrubber for every part of one report, so `counts` is the report's."""

    def __init__(self, known: Known | None = None) -> None:
        known = known or Known()
        keep = {k.lower() for k in known.keep if k} | _NEVER
        self.public = {h.lower() for h in known.public_hosts if h} | _seed_hosts()
        self.counts: Counter[str] = Counter()
        self.learned: dict[str, set[str]] = {k: set() for k in _LEARNED}
        self._homes = sorted({h.rstrip("/\\") for h in known.homes if h and len(h.rstrip("/\\")) > 1}, key=len,
                             reverse=True)
        values: dict[str, str] = {}
        for kind, items in (("facility", known.facilities), ("job-id", known.job_ids), ("host", known.hosts),
                            ("account", known.accounts), ("user", known.users)):
            for v in items:
                v = (v or "").strip()
                low = v.lower()
                if (v and _global(kind, v) and low not in keep and low not in self.public and not v.startswith("<")
                        and re.search(r"[A-Za-z0-9]", v)):
                    values.setdefault(low, kind)
        self._kind_of = values
        alternatives = "|".join(re.escape(v) for v in sorted(values, key=len, reverse=True))
        self._known = re.compile(rf"(?<![A-Za-z0-9])(?:{alternatives})(?![A-Za-z0-9])", re.I) if values else None

    def __call__(self, text: str | None) -> str:
        text = text or ""
        for rule in _RULES:
            text = self._apply(rule, text)
        for home in self._homes:   # the local home, literally (it may stand anywhere)
            text = self._literal("home", home, text)
        for rule in _PATH_RULES:
            text = self._apply(rule, text)
        if self._known is not None:
            text = self._known.sub(self._replace_known, text)
        text = self._tables(text)
        for rule in _LABELED:
            text = self._apply(rule, text)
        return text

    def _apply(self, rule: _Rule, text: str) -> str:
        def repl(m: re.Match[str]) -> str:
            if rule.check is not None and not rule.check(m):
                return m.group(0)
            if rule.kind == "host" and self._is_public(m.group(0)):
                return m.group(0)
            if rule.path:
                return self._path(m)
            groups = rule.rx.groupindex
            pre = (m.group("pre") or "") if "pre" in groups else ""
            value = m.group("v") if "v" in groups and m.group("v") is not None else m.group(0)[len(pre):]
            self.counts[rule.kind] += 1
            if rule.learn:
                self.learned.setdefault(rule.kind, set()).add(value)
            return f"{pre}<{rule.kind}>"
        for _ in range(10 if rule.repeat else 1):
            new = rule.rx.sub(repl, text)
            if new == text:
                break
            text = new
        return text

    def _path(self, m: re.Match[str]) -> str:
        """A path under a storage root: the root, `<path>` for what is between, and a file name (it has a dot) when one
        ends it. `/eagle/Proj/user/run/out.log` → `/eagle/<path>/out.log`; `/home/group/user` → `/home/<path>`."""
        parts = m.group(0).rstrip("/").split("/")[1:]
        root, rest = parts[0], parts[1:]
        if root == "private" or (root == "var" and rest[:1] == ["folders"]):   # (private/)var/folders: a 2-part root
            root, rest = "/".join(parts[: 3 if root == "private" else 2]), parts[3 if root == "private" else 2:]
        if not rest:
            return m.group(0)
        self.counts["path"] += 1
        keep_last = len(rest) >= 2 and re.search(r"\.[A-Za-z0-9]{1,10}$", rest[-1]) is not None
        return f"/{root}/<path>" + (f"/{rest[-1]}" if keep_last else "")

    def _tables(self, text: str) -> str:
        """The USER and JOBID columns of a squeue or qstat table, read by its header line."""
        if "JOBID" not in text and not re.search(r"Job [Ii][Dd]\s+Name\s+User", text):
            return text
        out: list[str] = []
        cols: dict[int, str] = {}
        for line in text.split("\n"):
            toks = line.split()
            if "JOBID" in toks and "USER" in toks:
                cols = {toks.index("JOBID"): "job-id", toks.index("USER"): "user"}
            elif re.match(r"\s*Job [Ii][Dd]\s+Name\s+User\b", line):
                cols = {0: "job-id", 2: "user"}
            elif not line.strip():
                cols = {}
            elif cols and not set(line.strip()) <= set("- "):
                spans = list(re.finditer(r"\S+", line))
                job = next(i for i, k in cols.items() if k == "job-id")
                if job >= len(spans) or not re.fullmatch(r"\d+(?:[_.\[][\w.\[\]-]*)?|<job-id>", spans[job].group(0)):
                    cols = {}   # not a row of the table: the table has ended
                    out.append(line)
                    continue
                for i in sorted(cols, reverse=True):
                    if i < len(spans) and not spans[i].group(0).startswith("<"):
                        kind, s = cols[i], spans[i]
                        self.counts[kind] += 1
                        self.learned[kind].add(s.group(0))
                        line = line[:s.start()] + f"<{kind}>" + line[s.end():]
            out.append(line)
        return "\n".join(out)

    def _is_public(self, host: str) -> bool:
        h = host.lower().rstrip(".")
        return h in self.public or any(h == d or h.endswith("." + d) for d in _PUBLIC_DOMAINS)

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


def scrubbed_by(known: Known, parts: Iterable[str]) -> Scrubber:
    """The Scrubber for one report, in two passes: a first over every part learns the usernames, accounts, hosts and
    job ids its label rules find (`qstat -u alice`), and the one returned also replaces those wherever they appear
    (`ran as alice`, a title). Only the returned Scrubber's `counts` are the report's: count once."""
    learner = Scrubber(known)
    for part in parts:
        learner(part)
    return Scrubber(known.with_learned(learner.learned))


@functools.lru_cache(maxsize=1)
def _seed_hosts() -> frozenset[str]:
    """The login hostnames the registry publishes (its seed files' `ssh_host`): public, so never scrubbed."""
    hosts: set[str] = set()
    for p in (Path(__file__).parent / "catalog" / "seed").glob("*.yaml"):
        try:
            hosts |= set(re.findall(r"(?m)^\s*ssh_host:\s*([A-Za-z0-9][A-Za-z0-9.-]*\.[A-Za-z]{2,})\s*(?:#.*)?$",
                                    p.read_text(encoding="utf-8")))
        except OSError:
            continue
    return frozenset(h.lower() for h in hosts)


def known_values(app: AppCtx | None, keep: Iterable[str] = (), *, facilities: Iterable[str] = (),
                 public_hosts: Iterable[str] = ()) -> Known:
    """What this machine and the session know to be private: the local username, home and hostname; the remote
    username, the SSH host and its alias, the login node a check ran on; the account the session's blocks charge; the
    job ids of its blocks; the facility names the user gave it (`facilities`, and the session's own). Best effort: a
    value that cannot be read is left out (the patterns still run)."""
    known = Known(keep={k for k in keep if k}, facilities={f for f in facilities if f},
                  public_hosts={h for h in public_hosts if h})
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
    for kind in (known.users, known.homes, known.accounts, known.hosts, known.job_ids, known.facilities):
        kind.discard("")
    known.hosts |= {h.replace(".", "-") for h in known.hosts if "." in h}   # as an endpoint's name spells it
    return known


def _session_values(app: AppCtx, known: Known) -> None:
    def text(v: object) -> str:
        return str(v) if isinstance(v, str | int) and not isinstance(v, bool) else ""

    known.users.add(text(app.worker_user))
    known.facilities |= {text(k) for k in app.session_facilities}   # names the agent gave, never the registry's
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
    (None: none bound) and whether it is a registry id (`public`: shown as it is; else `<facility>`), the hostnames the
    registry publishes for it, the route in words, its scheduler, each block's state as last known, and the two start
    flags."""

    facility: str | None = None
    public: bool = False
    public_hosts: tuple[str, ...] = ()
    route: str = ""
    scheduler: str | None = None
    blocks: tuple[tuple[str, str], ...] = ()
    reach: bool = False
    stewards: bool = False


def draft(app: AppCtx | None, *, doing: str, expected: str, happened: str, facility: str | None = None,
          title: str | None = None, include_log_excerpt: bool = False, setting: Setting | None = None,
          tools: Collection[str] = ()) -> IssueDraft:
    """The issue: every part cleaned, scrubbed (two passes, `scrubbed_by`) and only then cut; the body written to a
    file outside any git work tree (or none, said); and the `gh` commands that look for a duplicate and post it. Never
    posts and runs nothing."""
    happened_c = clean(happened)
    if not happened_c.strip():
        return IssueDraft(phase="refused", notice=(
            "Nothing drafted: `happened` is empty. Say what came back (its summary or notice), with what you were "
            "doing and what you expected."))
    setting = setting or Setting()
    doing_c, expected_c = clean(doing), clean(expected)
    title_c, said_c = clean(title, one_line=True), clean(facility, one_line=True)
    recent: list[RecentCall] = list(getattr(app, "recent_calls", ()) or ())
    summaries = [clean(f"- `{c.tool}`: {c.summary or '(no summary)'}", one_line=True)
                 for c in recent[-SUMMARIES_SHOWN:]]
    notices = [(c.tool, clean(c.notice)) for c in recent if c.notice][-EXCERPT_CALLS:] if include_log_excerpt else []
    env = _environment(setting)
    key = setting.facility or ""
    known = known_values(app, keep={key, key.removesuffix("-personal")} if setting.public else (),
                         facilities=() if setting.public else (key,), public_hosts=setting.public_hosts)
    scrub = scrubbed_by(known, [happened_c, doing_c, expected_c, title_c, said_c, *env, *summaries,
                                *(n for _, n in notices)])

    happened_s = scrub(happened_c).strip()
    title_s = scrub(title_c) if title_c else next((ln for ln in happened_s.splitlines() if ln.strip()), "")
    name = _MENTION.sub("", _cut(" ".join(title_s.split()), TITLE_MAX)).strip()
    name = name if name.strip(" …") else "hpc-bridge bug report"

    def field_text(scrubbed: str) -> str:
        return defuse(_cut(scrubbed.strip(), FIELD_MAX)) or "_(not said)_"

    env_s = [scrub(line) for line in env]
    if said_c and said_c != key:
        env_s.insert(2, f"- Facility, as the agent named it: {defuse(_cut(scrub(said_c), FACILITY_SAID_MAX))}")
    sections = [
        ("What happened", field_text(happened_s)),
        ("What was expected", field_text(scrub(expected_c))),
        ("What the agent was doing", field_text(scrub(doing_c))),
        ("Environment", "\n".join(env_s)),
        ("Recent tool calls", _recent_lines([scrub(s) for s in summaries])),
    ]
    if include_log_excerpt:
        sections.append(("Log excerpt", _excerpt(notices, scrub)))
    body = "\n\n".join(f"## {head}\n{text}" for head, text in sections) + "\n\n---\n" + _footer(scrub)
    body, name = clean(body), clean(name, one_line=True)   # nothing that could carry a control character slips by
    path, why = write_body(body)
    q = shlex.quote
    terms = search_terms(f"{doing_c}\n{happened_c}", tools)
    search = f'gh issue list --repo {REPO} --search "{terms}" --state all'
    create = f"gh issue create --repo {REPO} --title {q(name)} --body-file {q(str(path)) if path else '-'}"
    return IssueDraft(phase="drafted", title=name, body_file=str(path) if path else None, search_command=search,
                      create_command=create, log_excerpt=include_log_excerpt, scrubbed=dict(scrub.counts), body=body,
                      notice=_rule(path, why, include_log_excerpt, any(c.notice for c in recent)))


def _environment(s: Setting) -> list[str]:
    """The Environment section's lines, before the scrub (a facility the user named is replaced in it)."""
    lines = [f"- hpc-bridge {_version()}, Python {platform.python_version()}, "
             f"{platform.system()} {platform.release()} ({platform.machine()})"]
    if s.facility:
        how = ", ".join(x for x in (s.route, {"slurm": "Slurm", "pbs": "PBS"}.get(s.scheduler or "", "")) if x)
        lines.append(f"- Facility: {s.facility}" + (f" ({how})" if how else ""))
    else:
        lines.append("- Facility: none connected")
    blocks = ", ".join(f"{shape} {state_}" for shape, state_ in s.blocks)
    lines.append(f"- Blocks: {blocks or 'none yet'}")
    lines.append(f"- Reach tools {'on' if s.reach else 'off'}; stewards {'on' if s.stewards else 'off'}")
    return lines


def _recent_lines(lines: Sequence[str]) -> str:
    if not lines:
        return "_(none recorded by this server process)_"
    return "\n".join(["In the order they finished; each is the answer's own one-line summary.", *lines])


def _excerpt(notices: Sequence[tuple[str, str]], scrub: Scrubber) -> str:
    """The last notices hpc-bridge gave (EXCERPT_CALLS calls at most), each scrubbed and then cut to
    EXCERPT_NOTICE_MAX characters, the newest kept first until EXCERPT_MAX: bounded whatever the session said."""
    kept: list[str] = []
    room = EXCERPT_MAX
    for tool, notice in reversed(notices):
        line = f"{tool}: {_cut(' '.join(scrub(notice).split()), EXCERPT_NOTICE_MAX)}".replace("```", "'''")
        if len(line) + 1 > room:
            break
        kept.append(line)
        room -= len(line) + 1
    if not kept:
        return "_(no notices recorded by this server process)_"
    return ("The last notices hpc-bridge gave, in the order their calls finished, scrubbed; included because the user "
            "agreed.\n\n```text\n" + "\n".join(reversed(kept)) + "\n```")


def _footer(scrub: Scrubber) -> str:
    found = scrub.said()
    what = (f"it replaced {found}" if found else "it found nothing to replace")
    return (f"_Drafted with hpc-bridge's `report_issue` tool. hpc-bridge scrubbed this report before anyone saw it: "
            f"{what}. It replaces {_listed(list(KINDS.values()))} with placeholders such as `<user>`._")


def _listed(words: list[str]) -> str:
    return ", ".join(words[:-1]) + f" and {words[-1]}" if len(words) > 1 else "".join(words)


def _rule(path: Path | None, why: str, excerpt: bool, notices: bool) -> str:
    """The answer's notice: what the agent does with the draft. The user sees it before anything leaves the machine."""
    if excerpt:
        ask = ""
    elif notices:
        ask = (" Ask the user whether to include the scrubbed log excerpt (hpc-bridge's last notices); on a yes, call "
               "report_issue again with include_log_excerpt=true and show that draft.")
    else:
        ask = " No notices are recorded, so there is no log excerpt to offer."
    body = shlex.quote(str(path)) if path else "-"
    stdin = ("" if path else f" No body file was written: {why}. Give create_command (or the comment) the body on "
                             "its standard input, or give the user the title and body.")
    return (
        "Nothing was posted. Never post without the user's explicit yes. Show the user the whole draft first, title "
        "and body." + ask + " Then, before posting, search for duplicates: run search_command (its terms are only "
        "hpc-bridge's own words, tool names and states, nothing of the draft); if an issue already covers this, offer "
        f"to add to it instead (`gh issue comment <number> --repo {REPO} --body-file {body}`). Post with "
        "create_command (or the comment) only on the user's explicit yes to the draft they saw. If gh is missing or "
        f"not signed in (`gh auth status`), give the user the title and body to post at {NEW_ISSUE_URL}." + stdin)


@functools.lru_cache(maxsize=1)
def vocabulary() -> frozenset[str]:
    """hpc-bridge's own words: every literal its answers' fields take (`draining`, `needs_confirmation`, `cold_start`,
    `refused`, …), read from the answer models. With the tool names, the only words a duplicate search sends."""
    from pydantic import BaseModel

    from . import models

    def literals(tp: Any) -> set[str]:
        if get_origin(tp) is Literal:
            return {a for a in get_args(tp) if isinstance(a, str)}
        return set().union(*(literals(a) for a in get_args(tp)))

    words: set[str] = set()
    for obj in vars(models).values():
        if isinstance(obj, type) and issubclass(obj, BaseModel):
            for f in obj.model_fields.values():
                words |= literals(f.annotation)
    return frozenset(w for w in words if re.fullmatch(r"[a-z][a-z0-9_]{2,}", w))


def search_terms(text: str, tools: Collection[str]) -> str:
    """The duplicate search's words, ONLY hpc-bridge's own: the tools `text` names (two at most, `stop_endpoint`
    before a plain word like `status`), then the states it names from `vocabulary` (two at most, the rarer first).
    Nothing of the draft leaves the machine before the user has seen it."""
    words = set(re.findall(r"[A-Za-z_][A-Za-z0-9_]*", text))
    named = [t for t in sorted(tools, key=lambda t: ("_" not in t, t)) if t in words][:2]
    states = sorted((w for w in vocabulary() & words if w not in named), key=lambda w: ("_" not in w, -len(w), w))
    return " ".join(named + states[:2]) or "hpc-bridge"


def _version() -> str:
    try:
        from importlib.metadata import version

        return version("hpc-bridge")
    except Exception:  # noqa: BLE001 - not installed as a distribution (a source checkout on PYTHONPATH)
        return "unknown"


def _in_work_tree(d: Path) -> bool:
    return any((p / ".git").exists() for p in (d, *d.parents))


def write_body(body: str) -> tuple[Path | None, str]:
    """Write the body to a new file of its own (0600), in the first directory outside every git work tree: `reports/`
    under the plugin's data directory (CLAUDE_PLUGIN_DATA), then under hpc-bridge's state directory, then a fresh
    private temporary directory. (path, ""); or (None, why) when every one is inside a work tree — no file then."""
    dirs: list[Path] = []
    if plugin := config.env("CLAUDE_PLUGIN_DATA"):
        dirs.append(Path(plugin).expanduser() / "reports")
    dirs.append(Path(state._state_dir()).expanduser() / "reports")
    for d in (d.resolve() for d in dirs):
        if not _in_work_tree(d):
            d.mkdir(mode=0o700, parents=True, exist_ok=True)
            return _write_in(d, body), ""
    if not _in_work_tree(Path(tempfile.gettempdir()).resolve()):
        return _write_in(Path(tempfile.mkdtemp(prefix="hpc-bridge-report-")), body), ""
    return None, ("hpc-bridge's data directory, its state directory and the temporary directory are all inside a git "
                  "work tree, where a draft could be committed")


def _write_in(d: Path, body: str) -> Path:
    fd, name = tempfile.mkstemp(dir=d, prefix=f"issue-{time.strftime('%Y%m%d-%H%M%S')}-", suffix=".md")
    with os.fdopen(fd, "w", encoding="utf-8") as fh:
        fh.write(body)
    return Path(name)
