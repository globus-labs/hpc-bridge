"""A bug report the agent can hand the user: a GitHub issue for hpc-bridge's own repo, drafted, scrubbed, never posted.

What it is, in one paragraph: when an agent meets what looks like a bug in hpc-bridge itself, the `report_issue` tool
(server) drafts an issue from what the agent says it was doing, what it expected and what happened. hpc-bridge adds
what it knows of the session: its version, Python and OS, the facility and route, the blocks, and the one-line summaries
of the last calls. Only when the user agrees does it add the last notices it gave (the log excerpt). The issue is
PUBLIC. Three things keep private data out of it, in this order of trust:
1. the values the session KNOWS to be private (`known_values`: usernames, hosts, accounts, job ids, endpoint ids, the
   facility names the user registered), replaced wherever they appear;
2. a small set of high-confidence, linear-time patterns (`Scrubber`): emails, IPs, UUIDs, credentials, absolute paths,
   hostnames under a real domain;
3. the user, who sees the whole draft before anything is searched or posted (the skill and the tool's description).
Nothing is guessed from a label any more (review round 2): that over-reached, and missed as much as it caught. The
body is written to a file in hpc-bridge's data directory, never inside a git work tree, and the answer carries the
`gh` commands that look for a duplicate and post it. This module runs no command (no `gh`, no `ssh`: it reads what
connect already resolved) and reaches no network: the agent posts, on the user's yes.
"""
from __future__ import annotations

import bisect
import functools
import getpass
import html
import json
import os
import platform
import re
import shlex
import socket
import tempfile
import time
import unicodedata
from collections import Counter
from collections.abc import Callable, Collection, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal, get_args, get_origin

from . import config, state
from .models import IssueDraft

if TYPE_CHECKING:
    from .context import AppCtx

REPO = "globus-labs/hpc-bridge"
LABEL = "agent-report"   # the repo's label for these reports (created with the user's yes, 2026-12-16)
NEW_ISSUE_URL = f"https://github.com/{REPO}/issues/new"
RECENT_KEPT = 20           # the calls a session keeps for a report (AppCtx.recent_calls)
SUMMARIES_SHOWN = 10       # the newest calls the body names, each by its one-line summary
NOTICE_KEPT = 20_000       # characters of a call's notice kept in memory (a memory bound; the excerpt reads far less)
INPUT_MAX = 4000           # characters of one field or notice READ at all: trimmed at whitespace BEFORE the scrub, the
#                            rest dropped and never published (and every pattern's time stays small)
EXCERPT_CALLS = 8          # the newest calls whose notice the opt-in excerpt quotes
EXCERPT_NOTICE_MAX = 600   # characters of one notice in the excerpt, after the scrub
EXCERPT_MAX = 4000         # characters of the whole excerpt, after the scrub
FIELD_MAX = 2000           # characters of one of the agent's fields shown, after the scrub
FACILITY_SAID_MAX = 80     # characters of the facility as the agent named it, after the scrub
TITLE_MAX = 100
UNKNOWN_TOOL = "<unknown tool>"
SESSION_KEY = "session"    # a facility the user registered themselves (binding.SESSION_KEY: its entries' facility_key)

# The kinds the scrubber replaces, each with its placeholder `<kind>`, in the words the body names them by.
KINDS = {
    "user": "usernames",
    "home": "your home directory",
    "path": "directories in a path",
    "account": "account codes",
    "job-id": "scheduler job ids",
    "email": "emails",
    "host": "hostnames",
    "ip": "IPs",
    "uuid": "UUIDs",
    "secret": "anything shaped like a credential",
    "facility": "a facility name you gave it yourself",
}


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
    """`text` cut to at most about `n` characters at a word, marked. Applied only AFTER the scrub (and as the memory
    bound NOTICE_KEPT)."""
    text = text or ""
    if len(text) <= n:
        return text
    words = text[:n].rsplit(None, 1)
    return (words[0] if len(words) == 2 else "").rstrip() + " …"


def _bound(text: str, n: int = INPUT_MAX) -> str:
    """At most `n` characters of `text`, read BEFORE the scrub: trimmed at the last whitespace, the rest dropped (a
    single word longer than `n` is dropped whole), so no fragment of what is cut can survive."""
    if len(text) <= n:
        return text
    head = text[:n]
    i = max(head.rfind(" "), head.rfind("\n"), head.rfind("\t"))
    return (head[:i] if i > 0 else "") + " …"


# ---- text that must not reach a public issue as it is ---------------------------------------------------------------

_ANSI = re.compile(r"\x1b\[[0-?]{0,32}[ -/]{0,8}[@-~]|\x1b\][^\x07\x1b]{0,512}(?:\x07|\x1b\\)?")
# Invisible characters that would split a value so no rule sees it, beside every format, line- and paragraph-separator
# and control character (Unicode Cf, Zl, Zp, Cc; tabs and newlines kept).
_INVISIBLE = frozenset("\u00ad\u034f\u115f\u1160\u17b4\u17b5\u180e\u2060\u2061\u2062\u2063\u2064\u3164\uffa0")
# Nothing is shown decoded: an entity, a comment or an escape stays as it was written, but for what only splits a value.
# An empty HTML comment splits a word (`qz<!-- -->mira`); a real one is text, kept.
_EMPTY_COMMENT = re.compile(r"<!--[ \t]{0,16}-->")
# So does an empty tag inside a word — a run of opening tags then of closing ones (`qz<b></b>mira`, `qz<b><i></i></b>`
# `mira`, `fake<span class="x"></span>alloc7`), a self-closed tag or a `<wbr>` (`qz<wbr>mira`): GitHub shows the word
# whole (review RV3, F7), so it goes (`clean`), wherever it stands — no judgement of what is code can then leave it
# whole, and real code hardly ever puts tags between two letters. Between words (`<value></value>` in code: PR #418
# review r1, R7) a tag stays, and the finished body shows it as written (`_literal_markup`); so does a tag with text.
_TAG_OPENING = r"<[A-Za-z][A-Za-z0-9]{0,15}(?:[ \t][^<>\n]{0,128})?"
_TAG_CLOSING = r"</[A-Za-z][A-Za-z0-9]{0,15}[ \t]{0,4}>"
_EMPTY_TAG = re.compile(rf"(?<=[\w.@-])(?:(?:{_TAG_OPENING}>){{1,8}}(?:{_TAG_CLOSING}){{1,8}}|{_TAG_OPENING}/>"
                        r"|<wbr[ \t]{0,4}>){1,8}(?=[\w.@-])", re.I)
# A Markdown backslash escape of `-`, `_`, `.` or `@` inside a word (`fake\_alloc7`, `spark\-a7`, `qzmira\@x.org`):
# outside code GitHub shows the character alone, so the rules read it so (review RV3, F1). Never in code, where GitHub
# shows the backslash (`grep 'foo\.bar'`: review r1, R7), nor in a Windows path, where the backslash is the separator
# (`C:\Users\qz\.ssh`): a word with a drive, a `\\` or a backslash before a letter or digit keeps its backslashes. A
# known value written so is matched all the same (`_SEP`).
_MD_ESCAPE = re.compile(r"(?<=[A-Za-z0-9])\\([-_.@])(?=[A-Za-z0-9])")
_WINDOWS_PATH = re.compile(r"[A-Za-z]:\\|\\\\|\\[A-Za-z0-9]")
# An HTML entity: one that is invisible (`&shy;`, `&#8203;`) only splits a word and goes; one of a letter, a digit,
# `@`, `-`, `_` or `.` (`&#97;`, `&#64;`, `&#45;`, `&lowbar;`) is read as it, so a value or a mention split by it is
# found (a dash, `&hyphen;`, reads as `-`); every other (`&lt;`, `&amp;`) stays — and the finished body escapes the `&`
# of each entity left, so GitHub shows it as written (`_literal_markup`).
_ENTITY = re.compile(r"&(?:#[0-9]{1,7}|#[xX][0-9A-Fa-f]{1,6}|[A-Za-z][A-Za-z0-9]{1,31});")
_READ_AS_IS = frozenset("@-_.")
# A name wrapped at a hyphen (`spark-\na7`).
_HYPHEN_WRAP = re.compile(r"(?<=[A-Za-z0-9]-)\n(?=[A-Za-z0-9])")
# A URL or a query string, the one place an escape is decoded — and only one of a character with no meaning there.
_URLISH = re.compile(r"[^\s\"'`]{1,4096}")   # `<` and `>` in: a placeholder (`<uuid>`) never ends a URL
_ESCAPE = re.compile(r"%([0-9A-Fa-f]{2})")
_URL_SAFE = frozenset("ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-._~/@:\\")
# An @mention as GitHub reads one: `(?:^|\W)@name`.
# (an ASCII look-behind, as GitHub's own pattern is Ruby's ASCII `\W`: `café@name` is a mention there; review r3, P2)
_MENTION = re.compile(r"(?<![A-Za-z0-9_])@(?=[A-Za-z0-9][A-Za-z0-9-]{0,38}(?![A-Za-z0-9-]))")


def _visible(c: str) -> bool:
    if c in "\n\t":
        return True
    o = ord(c)
    return (c not in _INVISIBLE and unicodedata.category(c) not in ("Cc", "Cf", "Zl", "Zp", "Co", "Cs")
            and not 0xE0000 <= o <= 0xE01EF and not 0xFE00 <= o <= 0xFE0F)   # tags; variation selectors


def _entity(m: re.Match[str]) -> str:
    s = html.unescape(m.group(0))
    if s and not any(_visible(c) for c in s):
        return ""
    if len(s) != 1:
        return m.group(0)
    if unicodedata.category(s) == "Pd":
        return "-"
    return s if s.isascii() and (s.isalnum() or s in _READ_AS_IS) else m.group(0)


_QSTAT_ATTRIBUTE = re.compile(r"[ ]{4}[A-Za-z_][\w.]{0,63} = |\s{0,8}Job Id: ")


def _join_continued(text: str) -> str:
    """PBS's `qstat -f` wraps a long value onto lines that start with a tab: joined, but only after an attribute line
    (four spaces, `Name = value`; `Job Id: …`) — a Java trace's `\\tat …` (even after `count = 3`), a Makefile's
    recipe or a Go panic stay as written."""
    if "\n\t" not in text:
        return text
    out: list[str] = []
    for line in text.split("\n"):
        if (line.startswith("\t") and out and _QSTAT_ATTRIBUTE.match(out[-1])
                and not re.match(r"\t[A-Za-z_][\w.]{0,63} = ", line)):
            out[-1] += line[1:]
        else:
            out.append(line)
    return "\n".join(out)


def _no_empty_tags(text: str) -> str:
    """`text` without the empty tags inside its words (`_EMPTY_TAG`; one after another too: `qz<b></b><i></i>mira`)."""
    for _ in range(8):
        new = _EMPTY_TAG.sub("", text)
        if new == text:
            break
        text = new
    return text


def _md_unescape(m: re.Match[str]) -> str:
    word = m.group(0)
    return word if _WINDOWS_PATH.search(word) else _MD_ESCAPE.sub(r"\1", word)


def _md_unescaped(part: str) -> str:
    return re.sub(r"\S{1,4096}", _md_unescape, part) if "\\" in part else part


def clean(text: str | None, *, one_line: bool = False) -> str:
    """`text` as the rules read it, and as the report shows it: terminal escapes out; what only splits a word out
    (an empty HTML comment, an invisible entity or character; tabs and newlines kept unless `one_line`); a letter's
    entity read as the letter, and `\\/` as `/`; an empty tag inside a word out (`_EMPTY_TAG`); outside code
    (`_outside_code`), as GitHub shows text, a Markdown escape inside a word (`fake\\_x`) read as its character; a
    `qstat -f` continuation and a name wrapped at a hyphen joined. Nothing else is decoded — every other entity,
    comment and `%XX` is shown as written (a URL's escapes are read by the scrubber, after the secrets)."""
    text = (text or "").replace("\r\n", "\n").replace("\r", "\n")
    text = "".join(c for c in _ANSI.sub("", text) if _visible(c))
    # entities first, so an invisible one never keeps a pair from being empty (`<b>&#8203;</b>`)
    text = _EMPTY_COMMENT.sub("", _ENTITY.sub(_entity, text)).replace("\\/", "/")
    if "<" in text:
        text = _no_empty_tags(text)
    if "\\" in text:
        text = _outside_code(text, _md_unescaped)
        # an escaped `@` between letters, in code too: the email and user@host rules need it (`qzx\@fakelab.org` in a
        # span published `qzx`: review r2, N4); a `\@` in real code is rare
        text = re.sub(r"(?<=[A-Za-z0-9])\\@(?=[A-Za-z0-9])", "@", text)
    text = _HYPHEN_WRAP.sub("", _join_continued(text))
    return " ".join(text.split()) if one_line else text


def _urlish(token: str) -> bool:
    return "://" in token or re.search(r"[?&][\w.-]{1,64}=", token) is not None


def _decode_url(m: re.Match[str]) -> str:
    """A URL's (or query's) escapes of characters with no meaning there — letters, digits, `-._~/@:\\` — decoded, so a
    path or an address in it is read; `%20`, `%25`, `%3D` and the rest stay as written. Other words: never."""
    token = m.group(0)
    if "%" not in token or not _urlish(token):
        return token
    return _ESCAPE.sub(lambda e: c if (c := chr(int(e.group(1), 16))) in _URL_SAFE else e.group(0), token)


def _visible_only(text: str) -> str:
    """`text` with terminal escapes and invisible characters out, and nothing else changed (the finished body: its
    defused mentions' `<!-- -->` stay)."""
    return "".join(c for c in _ANSI.sub("", text) if _visible(c))


# ---- what GitHub reads as code: CommonMark's rules, as far as a bug report needs them --------------------------------

# A fenced code block's opening or closing line (`_fence_after`).
_FENCE_LINE = re.compile(r"[ ]{0,3}(`{3,}|~{3,})(.*)")
# Lines that end the paragraph above them, so no code span crosses them, as CommonMark has them interrupt one: a
# heading (a block by itself), a bullet item with text, an ordered item numbered 1 (any number in a list), a quote
# after text, a fence-like line (an indented one too, though it is not followed), a setext underline or a break.
_HEADING = re.compile(r"[ ]{0,3}#{1,6}(?:[ \t]|$)")
_BULLET = re.compile(r"[ ]{0,3}[-+*][ \t]+\S")
_ORDERED = re.compile(r"[ ]{0,3}(\d{1,9})[.)](?:[ \t]+\S|$)")
_QUOTE = re.compile(r"[ ]{0,3}>")
_BREAK = re.compile(r"[ ]{0,3}(?:=+|-+|(?:\*[ \t]*){3,}|(?:_[ \t]*){3,})[ \t]*")
# An HTML block's opening, which GitHub lets interrupt a paragraph (CommonMark's types 1-6; `<!--` is `&lt;!--` by
# then): escaped wherever it starts a line (at the margin, up to 3 spaces) outside a fence, a span included
# (`_literal_markup`). One inside a quote or a list item is not seen here; the backstop is (`_finished`).
_HTML_BLOCK = re.compile(r"(?m)^([ ]{0,3})(\\*)<(?=[?!]|/?[A-Za-z])")
_TICKS = re.compile(r"`+")
# Every comment but a defused mention's `@<!-- -->` — an empty one too, which an empty tag's removal can leave inside a
# value (`qz<!-<b></b>- -->mira`: PR #418 review r2, N1)
_OPEN_COMMENT = re.compile(r"(?<!@)<!--")
# What GitHub would read as markup outside code (`_literal_markup`): a `<` that opens a tag or a declaration
# (`<user>`, `<b>`, `</b>`, `<?x`, `<!DOCTYPE`; never a comment: those are `&lt;!--` by then, and a defused mention
# keeps its own), with the backslashes before it — but a URL's autolink (`<https://…>`), which shows its own text; and
# `*` or `~` inside a word, which GitHub reads as emphasis or strikethrough (`qz**mira**` shows `qzmira`, half of it
# bold; `2*3*4` loses its stars).
_TAG_OPEN = re.compile(r"(\\*)<(?=[A-Za-z/?]|![A-Za-z\[])(?![A-Za-z][A-Za-z0-9+.-]{1,31}:[^\s<>`]{0,4096}>)")
_IN_WORD_STARS = re.compile(r"(?<=[A-Za-z0-9])((?:\\?[*~]){1,64})(?=[A-Za-z0-9])")


def _in_list(listed: bool, blank: bool, line: str) -> tuple[bool, bool]:
    """(whether a list item may still hold the next line, whether `line` was blank): a list starts at an item; a line at
    the margin that is no item ends it after a blank line, or when it starts a heading, a quote or a fence (a lazy line
    keeps it)."""
    if not line.strip():
        return listed, True
    if _BULLET.match(line) or _ORDERED.match(line):
        return True, False
    if line[:1] not in (" ", "\t") and (blank or _HEADING.match(line) or _QUOTE.match(line)
                                         or _FENCE_LINE.match(line)):
        return False, False
    return listed, False


def _fence_after(fence: str | None, line: str, listed: bool = True) -> tuple[str | None, bool]:
    """CommonMark's rule for a fenced code block opened at the margin: it opens on a line of 3 or more backticks or
    tildes at column 0 (no backtick after a backtick one's run), and closes on a line of the SAME character, at least as
    many, indented 3 spaces at most, with nothing but spaces or tabs after them; any other line inside it is code. (The
    fence open after `line`, or None; whether `line` itself opened or closed one.) An opener indented 1-3 spaces is
    followed unless a list may hold it (`listed`, `_in_list`): a list item's fence GitHub closes with the item (PR
    #418 review r1, R5), but a top-level one it opens as any other (review r2, N3)."""
    m = _FENCE_LINE.fullmatch(line)
    if m is None:
        return fence, False
    run, rest = m.group(1), m.group(2)
    if fence is None:
        return (None, False) if (listed and line[:1] == " ") or (run[0] == "`" and "`" in rest) else (run, True)
    if run[0] == fence[0] and len(run) >= len(fence) and not rest.strip(" \t"):
        return None, True
    return fence, False


def _fence_closed(text: str) -> str:
    """`text` with the fence it leaves open closed (review RV3, F3): an agent's unclosed fence must not turn the rest
    of the body into code."""
    fence: str | None = None
    listed = blank = False
    for line in text.split("\n"):
        if fence is None:
            listed, blank = _in_list(listed, blank, line)
        fence, _ = _fence_after(fence, line, listed)
    return text if fence is None else f"{text}\n{fence}"


def _span_ranges(s: str) -> list[tuple[int, int]]:
    """CommonMark's code spans in one paragraph (PR #418 review r1, R4): a run of n backticks opens one, and the next
    run of exactly n closes it, on a later line too; a run with no closer is literal; outside a span, a backslash
    escapes the backtick after it (an escaped backslash does not)."""
    runs = [(m.start(), m.end()) for m in _TICKS.finditer(s)]
    spans: list[tuple[int, int]] = []
    floor, i = 0, 0
    while i < len(runs):
        a, b = runs[i]
        k = a
        while k > floor and s[k - 1] == "\\":
            k -= 1
        a += (a - k) % 2                       # an odd run of backslashes escapes the first backtick
        n = b - a
        j = next((j for j in range(i + 1, len(runs)) if runs[j][1] - runs[j][0] == n), None) if n else None
        if j is None:
            i += 1
            continue
        spans.append((a, runs[j][1]))
        floor, i = runs[j][1], j + 1
    return spans


def _code_ranges(text: str, *, spans: bool = True) -> list[tuple[int, int]]:
    """Where GitHub reads `text` as code, as (start, end) offsets in order: the lines of a fenced block opened at the
    margin (`_fence_after`) and, with `spans`, the code spans of each paragraph (`_span_ranges`; a paragraph ends where
    CommonMark lets a block interrupt one: `_HEADING` … `_BREAK`). Best effort, for a body that reads well: not
    followed are an indented code block, a list item's fence, the blocks inside a quote (its own list items, headings,
    breaks, blank `>` lines), a list item's lazy text, a link destination's backtick and a table's pipe (PR #418 review
    r2, N2, N2b). There a guess can be wrong; the backstop reads the rendered page back (`_finished`)."""
    ranges: list[tuple[int, int]] = []
    fence: str | None = None
    para: list[int] = []                       # [start, end] of the paragraph being read
    listed = quoted = False                    # it began with a list item; its last line was a quote's
    in_list = blank = False                    # a list may hold the next line (`_in_list`); the last line was blank

    def close() -> None:
        if para:
            if spans:
                ranges.extend((para[0] + a, para[0] + b) for a, b in _span_ranges(text[para[0]:para[1]]))
            para.clear()

    pos = 0
    for line in text.split("\n"):
        start, end = pos, pos + len(line)
        pos = end + 1
        was = fence
        if fence is None:
            in_list, blank = _in_list(in_list, blank, line)
        fence, own = _fence_after(fence, line, in_list)
        if was is not None or own:
            close()
            ranges.append((start, end))
            continue
        if not line.strip() or (para and _BREAK.fullmatch(line)) or _FENCE_LINE.fullmatch(line):
            close()                            # an indented fence-like line ends a paragraph, though not followed
            continue
        quote = _QUOTE.match(line) is not None
        ordered = _ORDERED.match(line)
        item = _BULLET.match(line) is not None or (ordered is not None and (ordered.group(1) == "1" or listed))
        heading = _HEADING.match(line) is not None
        if heading or item or (quote and not quoted):
            close()
        if not para:
            listed = item
        para[:] = [para[0] if para else start, end]
        quoted = quote
        if heading:
            close()
    close()
    return ranges


def _outside_code(text: str, fn: Callable[[str], str], *, spans: bool = True) -> str:
    """`text` with `fn` applied to what GitHub reads as text, and code as it is (`_code_ranges`; with `spans=False`,
    only a fenced block's lines are left as they are)."""
    out: list[str] = []
    last = 0
    for a, b in _code_ranges(text, spans=spans):
        out += [fn(text[last:a]), text[a:b]]
        last = b
    out.append(fn(text[last:]))
    return "".join(out)


def _amp(m: re.Match[str]) -> str:
    """An entity's `&` escaped, so GitHub shows it as written — only for one GitHub would read (`&lt;`, `&#64;`), never
    for what merely looks like one (`build&&make;`: PR #418 review r1, R7)."""
    e = m.group(0)
    return "&amp;" + e[1:] if html.unescape(e) != e else e


def _escape_tag(m: re.Match[str]) -> str:
    slashes = m.group(1)
    return slashes + ("\\" if len(slashes) % 2 == 0 else "") + "<"   # an odd run escapes the `<` already


def _escape_block(m: re.Match[str]) -> str:
    slashes = m.group(2)
    return m.group(1) + slashes + ("\\" if len(slashes) % 2 == 0 else "") + "<"


def _escape_stars(m: re.Match[str]) -> str:
    return "".join("\\" + c for c in m.group(1).replace("\\", ""))


def _shown_as_text(part: str) -> str:
    return _IN_WORD_STARS.sub(_escape_stars, _TAG_OPEN.sub(_escape_tag, part))


def _literal_markup(text: str) -> str:
    """The finished body as GitHub must show it: as it was written, with no markup live but a defused mention's.
    - EVERYWHERE, code included: the `&` of every entity GitHub would read (`&lt;` -> `&amp;lt;`) and every HTML
      comment's `<` (`&lt;!--`) but a defused mention's, so no entity spells a mention, a value or markup, none built of
      two (`&#6&#52;;`, `<!-&#45;`), and no comment hides text (an empty one too: review r2, N1). In code this shows
      `&amp;` where GitHub would have shown the entity as written: cosmetic, and the price of never having to agree
      with GitHub on what is code (review RV3, F3: an uneven fence, or a span closed by a longer backtick run, turned
      code back into text, and an entity built of two became a live mention).
    - Outside code (`_outside_code`): every `<` that opens a tag escaped, so a placeholder shows (`\\<user>` reads
      `<user>`, where `<user>` was an unknown tag GitHub drops: review RV3, F5) and no tag renders; and `*`/`~` inside a
      word escaped, so emphasis never joins a split value. Best effort: where the guess of what is code is wrong, the
      backstop (`_finished`) shows the section as plain text."""
    text = _outside_code(_OPEN_COMMENT.sub("&lt;!--", _ENTITY.sub(_amp, text)), _shown_as_text)
    return _outside_code(text, lambda part: _HTML_BLOCK.sub(_escape_block, part), spans=False)


def defuse(text: str) -> str:
    """Every @mention broken with an empty HTML comment (`@<!-- -->name`), so posting it notifies nobody."""
    return _MENTION.sub("@<!-- -->", text)


# ---- words that are never private -----------------------------------------------------------------------------------

def _words(text: str) -> frozenset[str]:
    return frozenset(text.split())


# Common words and hpc-bridge's own vocabulary: never replaced as a known value, and never taken as a value by a rule.
_COMMON = _words(
    "the and for are but not you all any can had her was one our out day get has him his how man new now old see two "
    "way who did its let put say she too use run job end set top log ssh env bin lib tmp dev src app api key gpu cpu "
    "is it if in on at to of or by as an a be do no up so we he me my us "
    "login compute default hpc-bridge personal facility local none null true false root admin user users test home "
    "data work scratch debug guest nobody shared public project projects staff node nodes main batch queue partition "
    "account allocation expected someone separate written configured daemon file disk with this that from then when "
    "there their which while what where were will would should could have been being into over under after before "
    "again also only just more most some such than them they these those very each every both other same own "
    "unknown error failed refused down cold warm draining running pending queued done ok yes "
    "submit submitted master head control controlmaster service cluster globus config global status remote access "
    "gateway server portal bastion endpoint python runner worker manager session block shapes notice summary parsl "
    "provider launcher executor channel interchange engine agent client request response network storage memory "
    "system kernel socket process thread module package")


@functools.lru_cache(maxsize=1)
def _tool_names() -> frozenset[str]:
    """hpc-bridge's tool names (server._TOOL_TITLES), read when first needed; none when the server is not loaded."""
    try:
        from . import server

        return frozenset(server._TOOL_TITLES)
    except Exception:  # noqa: BLE001 - the scrubber still works without them
        return frozenset()


@functools.lru_cache(maxsize=1)
def never() -> frozenset[str]:
    """Words never replaced as a known value nor taken as a value: common words, hpc-bridge's tool names and every
    literal its answers' fields take (`vocabulary`)."""
    return frozenset(w.lower() for w in _COMMON | _tool_names() | vocabulary() | frozenset(KINDS))


# ---- the scrubber ---------------------------------------------------------------------------------------------------

_HEX = "[0-9a-fA-F]"
_NAME = r"[A-Za-z_][A-Za-z0-9._-]{0,31}"                          # a username's shape
_LABEL = r"[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?"        # one label of a hostname
_SEG = r"[^/\s'\"`:;,()<>\[\]{}|*?\\]{0,254}[^/\s'\"`:;,()<>\[\]{}|*?\\.]"   # a path segment, never ending in a dot
# A hostname's last label: under these it is a host with one dot (`fakelab.org`).
_GTLD = _words("com net org edu gov mil biz example invalid internal lan cluster localdomain corp")
# Also words in code (`logger.info`, `self.name`, `np.int`, `ctx.app`, `config.local`): a host only with two dots.
_GTLD_2 = _words("info name int app local pro dev test site online tech cloud io ai")
# Two-letter country codes that are also file extensions (`setup.py`, `README.en.md`, `model.best.pt`): never a host.
_EXT_CC = _words("py md rs pl sh so in pt ps tf mo cl nc ml ac am cc rb gz sc st js ts")
# Two-letter country codes that are also words in code (`self.id`, `x.to`): a host only with two dots.
_WORD_CC = _words("id to is it me at by do no my on as up us or if go")
# Public services a report names as they are: the tracker, Globus, the package index, documentation sites.
_PUBLIC_DOMAINS = ("globus.org", "github.com", "githubusercontent.com", "pypi.org", "python.org", "pydantic.dev",
                   "readthedocs.io", "readthedocs.org", "astral.sh")
# Absolute paths kept as they are: the system's own (a traceback's `/usr/lib/python3.11/…`), never a user's.
_SYSTEM_ROOTS = _words("usr opt lib lib64 bin sbin etc System Library Applications proc sys nix snap")
_SYSTEM_PATHS = _words("/dev/null /dev/zero /dev/stdin /dev/stdout /dev/stderr /dev/random /dev/urandom /dev/tty")
_SECRET_KEY = re.compile(r"pass(?:word|wd|phrase|code)?$|^pass|secret|token|api[_-]?key|apikey|access[_-]?key"
                         r"|private[_-]?key|credential|auth[_-]?code|cookie|^otp$|^totp$|^pwd?$|^pw$")
_ENV_SECRET = re.compile(r"PASS|SECRET|TOKEN|KEY|CREDENTIAL")
_JOBV = re.compile(r"\d+(?:\[\d*\])?(?:[_.][\w.\[\]-]{1,128})?")
_FILE_NAME = re.compile(r"[A-Za-z0-9_.+-]{1,64}\.[A-Za-z][A-Za-z0-9]{0,4}")


def _key_kind(key: str) -> str | None:
    """What a `key=value` (or `key: value`) holds, by its key: secret, user, account, job-id, host or none."""
    if key.isupper() and _ENV_SECRET.search(key):
        return "secret"
    k = key.lower().strip("._-")
    if _SECRET_KEY.search(k):
        return "secret"
    if k in ("user", "username", "user_name", "logname", "login", "owner", "euser", "job_owner", "userid",
             "user_id") or k.endswith(("_user", "_logname", "_owner")):
        return "user"
    if k in ("account", "allocation", "account_name", "acct", "project") or k.endswith("_account"):
        return "account"
    if k in ("jobid", "job_id", "native_id", "block_job_id") or k.endswith(("_jobid", "_job_id")):
        return "job-id"
    if k in ("host", "hostname", "nodename", "nodelist", "batchhost", "exec_host", "exec_vnode", "alloc_node",
             "submit_host") or k.endswith(("_host", "_hostname", "_nodelist", "_nodename")):
        return "host"
    return None


def _plain_word(v: str) -> bool:
    """A value that is a word of ours or of English: never taken as private by a rule."""
    return v.lower().strip("'\".,;:") in never()


def _secretish(v: str) -> bool:
    """A value in prose ("password is X") that looks like a secret: one token with a digit, both cases, or punctuation
    inside it — never a word of ours or of English (`yourself:`: a word and its sentence's colon), nor words joined by
    punctuation (`and/or`)."""
    v = v.strip("'\".,;:()[]{}!?")
    parts = [p for p in re.split(r"[^A-Za-z0-9]+", v) if p]
    if _plain_word(v) or not parts or all(p.lower() in never() for p in parts):
        return False
    return (any(c.isdigit() for c in v) or (any(c.isupper() for c in v) and any(c.islower() for c in v))
            or any(not c.isalnum() for c in v))


@dataclass(frozen=True)
class _Rule:
    """One linear-time pattern. `kind`: its placeholder. The group `pre`, when present, is kept (a label such as
    `--account=` or `scancel `). `repl`: replaces a match itself (and may keep it as it is)."""

    kind: str
    rx: re.Pattern[str]
    repl: Callable[[re.Match[str]], str] | None = None


def _r(kind: str, pattern: str, flags: int = 0, repl: Callable[[re.Match[str]], str] | None = None) -> _Rule:
    return _Rule(kind, re.compile(pattern, flags), repl)


def _kv(m: re.Match[str]) -> str:
    kind = _key_kind(m.group("key"))
    val = m.group("val")
    if kind is None or val.startswith("<"):
        return m.group(0)
    if kind == "secret" and ":" in m.group("sep") and len(val) < 4:
        return m.group(0)
    if kind == "job-id" and not _JOBV.fullmatch(val):
        return m.group(0)
    if kind in ("user", "account", "host") and (_plain_word(val) or (kind == "host" and _public(val))):
        return m.group(0)
    return f"{m.group('key')}{m.group('sep')}<{kind}>"


def _prose_secret(m: re.Match[str]) -> str:
    return f"{m.group('pre')}<secret>" if _secretish(m.group("val")) else m.group(0)


def _userpass(m: re.Match[str]) -> str:
    return f"{m.group('pre')}<user>:<secret>"


def _userinfo(m: re.Match[str]) -> str:
    return f"{m.group('pre')}<{'secret' if ':' in m.group('info') else 'user'}>@"


def _names(kind: str) -> Callable[[re.Match[str]], str]:
    """A label's value, or a comma list of them (`squeue -u a,b`): each replaced unless it is a plain word."""
    def repl(m: re.Match[str]) -> str:
        vals = m.group("v").split(",")
        return m.group("pre") + ",".join(v if (_plain_word(v) or v.startswith("<")) else f"<{kind}>" for v in vals)
    return repl


def _one(kind: str) -> Callable[[re.Match[str]], str]:
    def repl(m: re.Match[str]) -> str:
        v = m.group("v")
        if _plain_word(v) or (kind == "host" and _public(v)):
            return m.group(0)
        return f"{m.group('pre') or ''}<{kind}>" if "pre" in m.re.groupindex else f"<{kind}>"
    return repl


def _getent(m: re.Match[str]) -> str:
    return f"<user>:x:{m.group('ids')}:{'<user>' if m.group('gecos') else ''}:"


# A job id after a word that names one (`job`, `jobs`, `slurm`, `pbs`): a PBS id, or 5+ digits (a step or array task's
# suffix with it) — never a year or a count (`job 2 of 3`).
_JOB_ID_SAID = r"(?:\d{1,12}\.[A-Za-z][\w-]{0,63}(?:\.[\w-]{1,63}){0,8}|\d{5,12}(?:_\d{1,8}|_?\[[\d,%-]{0,64}\])?)"
_JOB_ID_SAID_RX = re.compile(_JOB_ID_SAID)


def _job_ids(m: re.Match[str]) -> str:
    """Each id of a list after a job label (`jobs 9311113 and 9311114`), its words between kept."""
    return m.group("pre") + _JOB_ID_SAID_RX.sub("<job-id>", m.group("v"))


_PRIVATE_V4 = re.compile(r"(?:10|127)\.|192\.168\.|169\.254\.|172\.(?:1[6-9]|2\d|3[01])\.")


def _an_address(m: re.Match[str]) -> str:
    """An IPv4 address. Not one: a version after a package's name (`globus-compute-endpoint 2.31.0.1`), a word with a
    hyphen that is not a flag (`-c1` and `--ip` are flags: what follows them is an address). A private address always
    is one. 64 characters of look-back at most, so a long run stays linear."""
    if _PRIVATE_V4.match(m.group(0)):
        return "<ip>"
    before = re.search(r"(\S+)\s+$", m.string[max(0, m.start() - 64):m.start()])
    word = before.group(1) if before is not None else ""
    if word and not word.startswith("-") and ("-" in word or word.lower() in ("version", "v")):
        return m.group(0)
    return "<ip>"


def _a_hostname(m: re.Match[str]) -> str:
    name, tld = m.group(0), m.group("tld").lower()
    dots = name.count(".")
    host = (tld in _GTLD or ((tld in _GTLD_2 or tld in _WORD_CC) and dots >= 2)
            or (len(tld) == 2 and tld not in _EXT_CC and tld not in _WORD_CC))
    if not host or _public(name) or m.string[m.end():m.end() + 1] == "(":
        return m.group(0)
    return "<host>"


def _token_like(m: re.Match[str]) -> str:
    """A long run of letters and digits: a token, unless it is a digest (`sha256:…`) or a word of one case."""
    v, before = m.group(0), m.string[max(0, m.start() - 7):m.start()].lower()
    if before.endswith(("sha256:", "sha1:", "md5:", "sha512:")) or v.startswith("/"):
        return v   # a digest; or a path, which the path rule reads
    if not (any(c.isdigit() for c in v) and any(c.isalpha() for c in v)):
        return v
    if "/" in v.rstrip("=") or "+" in v:
        return "<secret>" if (any(c.isupper() for c in v) and any(c.islower() for c in v)) else v
    return "<secret>" if max(len(s) for s in re.split(r"[-_]", v)) >= 16 else v


def _public(host: str) -> bool:
    h = host.lower().rstrip(".")
    return h in _seed_hosts() or any(h == d or h.endswith("." + d) for d in _PUBLIC_DOMAINS)


_OCT = r"(?:25[0-5]|2[0-4]\d|1\d\d|[1-9]?\d)"
_SECRETS: tuple[_Rule, ...] = (
    _r("secret", r"-----BEGIN [A-Z0-9 ]{0,40}PRIVATE KEY(?: BLOCK)?-----.*?(?:-----END [A-Z0-9 ]{0,40}PRIVATE KEY"
                 r"(?: BLOCK)?-----|\Z)", re.S),
    _r("secret", r"PuTTY-User-Key-File-\d{1,2}:.*?(?:Private-MAC:[ \t]*\S{1,256}|\Z)", re.S),
    _r("secret", r"\beyJ[A-Za-z0-9_-]{4,4096}\.[A-Za-z0-9_-]{4,4096}\.[A-Za-z0-9_-]{0,4096}"),          # a JWT
    _r("secret", r"\b(?:gh[pousr]_[A-Za-z0-9]{20,255}|github_pat_\w{20,255}|glpat-[A-Za-z0-9_-]{16,255}"
                 r"|sk-[A-Za-z0-9_-]{16,255}|xox[abprs]-[A-Za-z0-9-]{10,255}|AKIA[0-9A-Z]{16})\b"),
    _r("secret", r"\bssh-(?:rsa|ed25519|dss|ecdsa-sha2-nistp\d{3})[ \t]+AAAA[A-Za-z0-9+/=]{1,4096}"),  # a public key
    _r("secret", r"\bMII[A-Za-z0-9+/]{8,4096}={0,2}"),                                               # a DER key
    # a URL's userinfo: user:password@ is a secret, user@ a username
    _r("secret", r"(?P<pre>\b[A-Za-z][A-Za-z0-9+.-]{0,15}://)(?P<info>[^\s/@<>]{1,256})@", repl=_userinfo),
    _r("secret", r"(?i)(?P<pre>\bauthorization[\"']?[ \t]{0,3}[:=][ \t]{0,3}[\"']?(?:(?:bearer|basic|token)"
                 r"(?:[ \t]+|%20))?)(?!<|(?:bearer|basic|token)(?:\s|%20))[^\s\"',;&]{1,4096}"),
    _r("secret", r"(?i)(?P<pre>\bbearer(?:[ \t]+|%20))(?!<)[^\s\"',;&]{1,4096}"),
    # curl -u user:password, --user user:password
    _r("secret", r"(?P<pre>(?<![\w-])(?:-u|--user)(?:=|[ \t]{1,4})[\"']?)[^\s:\"'@<]{1,128}:[^\s\"']{1,256}",
       repl=_userpass),
    _r("secret", r"(?i)(?P<pre>--(?:password|passwd|pass|passphrase|passcode|token|secret|api[-_]?key|access[-_]?key"
                 r"|client[-_]?secret)(?:=|[ \t]{1,4})[\"']?)(?!<)[^\s\"']{1,512}"),
    _r("secret", r"(?P<pre>\b(?:sshpass|mysql|mysqldump|mysqladmin|mariadb)\b[^\n]{0,200}?[ \t]-p[ \t]{0,4}[\"']?)"
                 r"(?!<)[^\s\"']{1,512}"),
    _r("secret", r"(?P<pre>\bmachine[ \t]+\S{1,256}[ \t]+(?:login[ \t]+\S{1,256}[ \t]+)?password[ \t]+)(?!<)\S{1,512}"),
    _r("secret", r"(?i)(?P<pre>[?&#](?:code|key|sig|signature|sessionid|session|token|access_token|refresh_token"
                 r"|id_token|secret|password|passwd|auth|apikey|api_key|client_secret)=)(?!<)[^&\s#\"']{1,4096}"),
    # key=value, key: value — one tokenised rule; what the value is depends on the key (`_key_kind`)
    _r("secret", r"(?<![A-Za-z0-9_.-])(?P<key>[A-Za-z_][A-Za-z0-9_.-]{0,63})(?P<sep>[\"']?[ \t]{0,3}[:=][ \t]{0,3}"
                 r"[\"']?)(?P<val>[^\s\"',;&(){}<>]{1,512})", repl=_kv),
    # "password is X", "token X expired", "passcode 482913"
    _r("secret", r"(?i)(?<![A-Za-z])(?P<pre>(?:password|passphrase|passcode|token|secret)s?(?:[ \t]+(?:is|was|of))?"
                 r"[ \t]+[\"']?)(?P<val>[^\s\"',;]{3,128})", repl=_prose_secret),
    _r("uuid", rf"(?<![0-9a-fA-F-]){_HEX}{{8}}-{_HEX}{{4}}-{_HEX}{{4}}-{_HEX}{{4}}-{_HEX}{{12}}(?![0-9a-fA-F-])"),
    # an email; written with `%40`, only after a name (never a format's `%-20s%40s.txt`)
    _r("email", r"(?<![A-Za-z0-9._%+-])(?:[A-Za-z0-9._%+-]{1,64}@|[A-Za-z0-9._+-]{1,64}%40)[A-Za-z0-9-]{1,63}"
                r"(?:\.[A-Za-z0-9-]{1,63}){0,8}\.[A-Za-z]{2,24}(?![A-Za-z0-9-])"),
)
# After the paths: a path's mixed-case segment is never taken for a token (the path rule has read it already). Before
# the known values: a PBS job id whole, before its server's known label breaks it apart.
_AFTER_PATHS: tuple[_Rule, ...] = (
    # a home directory inside a URL's path, after the path rule (`https://host/dav/home/alice/x`, a decoded
    # `%2Fhome%2Falice`): the rest
    _r("path", r"(?P<pre>(?<=[\w.>/-])/(?:home|Users)/)(?!<)[^/\s?#&\"'<>]{1,64}(?:/[^/\s?#&\"'<>]{1,255}){0,63}"),
    _r("job-id", r"(?<![\w.%])\d{3,12}(?:\[\d{0,12}\])?\.[A-Za-z][\w-]{0,63}(?:\.[\w-]{1,63}){0,8}"),  # 4567890.pbs01
    # a long run of letters and digits (hex, base64, base64url): a token or a key
    _r("secret", r"(?<![A-Za-z0-9+/_-])[A-Za-z0-9+/_-]{24,8192}={0,2}(?![A-Za-z0-9+/=_-])", repl=_token_like),
)
_PATHS: tuple[_Rule, ...] = (
    _r("home", r"(?i)\b[A-Z]:(?:\\{1,2}|/)Users(?:\\{1,2}|/)(?!<)[^\\/\s\"']{1,64}"),
    _r("path", r"(?P<pre>\b[A-Za-z]:\\{1,2})(?!<)[^\\\s\"'<>|:*?]{1,255}(?:\\{1,2}[^\\\s\"'<>|:*?]{1,255}){0,63}"),
    _r("path", r"(?P<pre>(?<![\w\\])\\\\)[^\\\s\"'<>|:*?]{1,255}(?:\\[^\\\s\"'<>|:*?]{1,255}){1,63}"),
    _r("user", r"(?P<pre>(?<![\w~])(?:~|%7[Ee]))(?=[A-Za-z_])(?P<v>" + _NAME + ")", repl=_one("user")),   # ~alice
    # host:/path (scp, rsync, PBS's Output_Path): the host
    _r("host", r"(?<![\w.:/-])(?P<v>[A-Za-z][A-Za-z0-9.-]{1,63})(?=:/(?!/))", repl=_one("host")),
)
_LABELED: tuple[_Rule, ...] = (
    # -- usernames, by labels that sit on one line
    _r("user", r"(?P<pre>\b(?:squeue|qstat|sacct|sshare|showq|qselect|sudo|pkill|ps|crontab)\b[^\n]{0,120}?"
               r"(?:[ \t]-u[ \t]{0,4}|[ \t]--user[= ]))(?P<v>" + _NAME + r"(?:," + _NAME + r"){0,16})",
       repl=_names("user")),
    _r("user", r"(?P<pre>\bssh\b[^\n]{0,120}?[ \t]-l[ \t]{0,4})(?P<v>" + _NAME + ")", repl=_names("user")),
    _r("user", r"(?P<pre>(?<![\w-])--user(?:=|[ \t]{1,4}))(?P<v>" + _NAME + ")", repl=_names("user")),
    _r("user", r"(?P<pre>\bmachine[ \t]+\S{1,256}[ \t]+login[ \t]+)(?P<v>" + _NAME + ")", repl=_names("user")),
    _r("user", r"(?P<pre>\bsu[ \t]+-[ \t]+)(?P<v>" + _NAME + ")", repl=_names("user")),
    _r("user", r"(?m)(?P<pre>^[ \t]{0,16}User[ \t]+)(?P<v>" + _NAME + r")(?=[ \t]*$)", repl=_names("user")),
    _r("user", r"(?P<pre>\buid=\d{1,10}\()(?P<v>" + _NAME + r")(?=\))", repl=_names("user")),          # id(1)
    _r("user", r"(?m)^(?P<v>" + _NAME + r"):x:(?P<ids>\d{1,10}:\d{1,10}):(?P<gecos>[^:\n]{0,256}):", repl=_getent),
    _r("user", r"(?i)(?P<pre>\b(?:for|by)[ \t]+user[ \t]+[\"']?)(?P<v>" + _NAME + ")", repl=_names("user")),
    _r("user", r"(?i)(?P<pre>\b(?:password for|passphrase for|login for|quotas for usr|quotas for user)[ \t]+)"
               r"(?P<v>" + _NAME + ")", repl=_names("user")),
    _r("user", r"(?P<pre>[ \t]-o[ \t]?User=)(?P<v>" + _NAME + ")", repl=_names("user")),
    _r("user", r"(?i)(?P<pre>\buser[ \t]+)(?P<v>" + _NAME + r")(?=[ \t]+(?:is|was|has|does|cannot|not)\b)",
       repl=_names("user")),
    _r("user", r"(?i)(?P<pre>[\"'](?:name|full_name|display_name|given_name|family_name)[\"'][ \t]{0,3}:[ \t]{0,3}"
               r"[\"'])(?P<v>[^\"'\n<]{1,128})(?=[\"'])", repl=_one("user")),
    _r("user", r"(?<![\w.%+<>-])(?P<v>" + _NAME + r")(?=@(?!git\+)(?:[A-Za-z0-9]|<host>))", repl=_one("user")),
    _r("secret", r"(?P<pre><user>:)(?P<val>[^\s:@/<>]{3,128})", repl=_prose_secret),
    # the host after a user (`ssh <user>@fakegpu044`): a dotless node name no other rule shapes (review RV3, F4); a
    # dotted one is the hostname rule's, below
    _r("host", r"(?:(?<=<user>@)|(?<=<secret>@))(?P<v>[A-Za-z][A-Za-z0-9-]{0,62})(?![A-Za-z0-9_-]|\.[A-Za-z0-9])",
       repl=_one("host")),
    # -- account codes, by flags that sit on one line, and by the shapes ACCESS, NERSC and NCSA give them
    _r("account", r"(?P<pre>--account(?:=|[ \t]{1,4})[\"']?)(?!<)[^\s\"',;]{1,64}"),
    _r("account", r"(?P<pre>(?:#SBATCH|#PBS|\bsbatch|\bqsub|\bsrun|\bsalloc)\b[^\n]{0,200}?[ \t]-[AP][ \t]{0,4}"
                  r"[\"']?)(?!<)[^\s\"',;]{1,64}"),
    _r("account", r"\b(?:TG-|x-)?(?!(?:nid|gpu|cpu|uan)\d)[A-Za-z]{3}\d{6}\b|\bm\d{4}(?:_g)?\b"
                  r"|\b[a-z]{4}-(?:delta-(?:cpu|gpu)|dtai-gh)\b"),
    # -- scheduler job ids, by the scheduler's own words and shapes
    _r("job-id", r"(?i)(?P<pre>\b(?:submitted batch job|job allocation|job id:?|scancel|qdel|qhold|qrls|qalter|qsig"
                 r"|\*\*\* job|(?:squeue|sacct|sstat)[ \t]+-j|qstat(?:[ \t]+-[A-Za-z]{1,4}){0,3}"
                 r"|scontrol[ \t]+\w{1,16}[ \t]+job(?:id)?)[ \t]{1,4})(?!<)\d{1,12}(?:\[\d{0,12}\])?"
                 r"(?:\.[A-Za-z][\w-]{0,63}(?:\.[\w-]{1,63}){0,8})?"),
    # `job N`, `jobid N`, `job IDs N`, `job #N`, `jobs: N, M and K` (review RV3, F8): 5+ digits, or a PBS id
    _r("job-id", r"(?i)(?P<pre>\b(?:(?:batch |array )?jobs?(?:[ \t_-]?ids?)?|slurm|pbs)"
                 r"(?:[ \t]{0,4}[#:][ \t]{0,4}|[ \t]{1,4}))(?!<)"
                 rf"(?P<v>{_JOB_ID_SAID}(?:(?:[ \t]{{0,2}},[ \t]{{0,4}}|[ \t]{{1,4}}(?:and|or|&)[ \t]{{1,4}})#?"
                 rf"{_JOB_ID_SAID}){{0,16}})", repl=_job_ids),
    _r("job-id", r"(?<![\w.])\d{5,12}(?=\.(?:\d{1,6}|batch|extern|interactive)\b)"),                # a step
    _r("job-id", r"(?<![\w.])\d{5,12}(?=_(?:\d{1,8}|\[))"),                                         # an array task
    _r("job-id", r"(?P<pre>\bslurm-)\d{3,12}"),                                                      # slurm-N.out
    # -- IPs
    _r("ip", rf"(?<![\w.])(?:{_OCT}\.){{3}}{_OCT}(?![\w-]|\.\d)", repl=_an_address),
    _r("ip", rf"(?i)(?<![\w:])(?=[0-9a-f:]{{0,39}}[a-f])(?:{_HEX}{{1,4}}:){{2,7}}{_HEX}{{1,4}}(?![\w:])"),
    _r("ip", r"(?<![\w:])(?:\d{1,4}:){4,7}\d{1,4}(?![\w:])"),
    _r("ip", rf"(?i)(?<![\w:])(?=[0-9a-f:]{{0,39}}[0-9a-f])(?:{_HEX}{{1,4}}(?::{_HEX}{{1,4}}){{0,6}})?::"
             rf"(?:{_HEX}{{1,4}}(?::{_HEX}{{1,4}}){{0,6}})?(?![\w:])"),
    # -- hostnames: nodelists, node shapes, ssh's own words, and dotted names under a real domain
    _r("host", r"(?<![\w.-])[a-z][a-z0-9-]{0,30}\[\d[\d,-]{0,60}\]"),                          # nid[0010-0012]
    _r("host", r"(?i)(?<![\w.-])(?:nid\d{3,8}|login\d{1,4}|uan\d{1,4}|x\d{4}c\d{1,2}s\d{1,2}b\d{1,2}n\d{1,2}"
               r"|[a-z][a-z0-9]{0,30}-login-?\d{1,4}[a-z0-9]{0,8}|exp-\d{1,3}-\d{1,3})(?![\w.-])"),
    _r("host", r"(?i)(?P<pre>\b(?:connect to host |resolve hostname |connection to |permanently added '"
               r"|authenticated to |connecting to ))(?P<v>[A-Za-z0-9][A-Za-z0-9.-]{0,253})", repl=_one("host")),
    _r("host", rf"(?<![\w.-])(?:{_LABEL}\.){{1,8}}(?P<tld>[A-Za-z]{{2,24}})(?![\w-])(?!\.[A-Za-z0-9])",
       repl=_a_hostname),
)


def _path(m: re.Match[str]) -> str:
    """An absolute path of two segments or more: its first segment, `<path>` for what follows, and its last when it
    is a file name (an extension, no job id in it, nothing of a segment before it). A system path stays as it is."""
    whole = m.group(0).rstrip("/")
    parts = whole.split("/")[1:]
    if parts[0] in _SYSTEM_ROOTS or whole in _SYSTEM_PATHS:
        return m.group(0)
    first, rest, last = parts[0], parts[1:], parts[-1]
    keep_last = (len(rest) >= 2 and _FILE_NAME.fullmatch(last) is not None and not re.search(r"\d{5,}", last)
                 and not any(len(s) >= 3 and s.lower() in last.lower() for s in parts[:-1]))
    return f"/{first}/<path>" + (f"/{last}" if keep_last else "")


_PATH = re.compile(r"(?:(?<![\w.~%/-])|(?<=file://))/" + _SEG + r"(?:/" + _SEG + r"){1,63}/?")


@dataclass
class Known:
    """What the session knows to be private, by kind: AUTHORITATIVE, replaced wherever it appears, whatever its case,
    until nothing changes (`Scrubber`). `keep`: names never replaced (the bound registry facility's public id).
    `public_hosts`: hostnames the registry publishes."""

    users: set[str] = field(default_factory=set)
    homes: set[str] = field(default_factory=set)
    accounts: set[str] = field(default_factory=set)
    hosts: set[str] = field(default_factory=set)
    job_ids: set[str] = field(default_factory=set)
    facilities: set[str] = field(default_factory=set)
    ids: set[str] = field(default_factory=set)
    keep: set[str] = field(default_factory=set)
    public_hosts: set[str] = field(default_factory=set)


# A login that is a role or a container's default, not a person: never a known value (a person's login — `iris` —
# always is).
_ROLE_USERS = _words("root admin administrator guest nobody user users test daemon node agent ubuntu ec2-user vscode "
                     "codespace runner jovyan")
# The machine itself: never a known value (every report has them).
_NOT_PRIVATE = _words("localhost localhost.localdomain ip6-localhost 127.0.0.1 ::1 0.0.0.0")
# Product words a known value is never matched inside (a facility the user called `hpc` must leave `hpc-bridge`).
_PRODUCT = _words("hpc-bridge hpc_bridge controlmaster submitted globus-compute globus_compute")


def _host_of(value: str) -> str:
    """A host as ssh may write it, `[host]:port` or `host:port`, without its brackets and port."""
    m = re.fullmatch(r"\[([^\]]{1,253})\](?::\d{1,5})?|([^:\s]{1,253}):\d{1,5}", value)
    return (m.group(1) or m.group(2)) if m else value


@functools.lru_cache(maxsize=2)
def _wordlike(user: bool = False) -> frozenset[str]:
    """Words a known value may be: common and technical words, hpc-bridge's tool names, product words, role logins,
    the kinds — and, but for a user, every literal hpc-bridge's answers take (a person's login may be `iris`, which is
    also the name of NERSC's portal in hpc-bridge's words)."""
    words = never() if not user else frozenset(w.lower() for w in _COMMON | _tool_names() | frozenset(KINDS))
    return words | _ROLE_USERS | _PRODUCT


def _a_suffix(domain: str) -> bool:
    """A country's shared second level (`ac.uk`, `co.jp`, `edu.au`): every site of the country sits under it."""
    first, _, tld = domain.partition(".")
    return len(tld) == 2 and tld.isalpha() and first in _SECOND_LEVELS


_SECOND_LEVELS = _words("ac co com edu gov govt net org or ne go gob gouv mil nic res sch")


def _expanded(known: Known) -> dict[str, set[str]]:
    """Each kind's values, with the forms the same value takes elsewhere: a dotted host's first label (`spark-a7` of
    `spark-a7.fakelab.org`) and its domain (`fakelab.org`, when not public); a PBS job id's number (5+ digits) and
    its server's first label (a host, unless it is a word: `head`, `master`); a UUID without its dashes. (A value's
    `-`, `_` and `.` are one separator when matched, so `spark_a7_fakelab_org` is the host too.) Never the machine
    itself (`localhost`)."""
    public = {h.lower() for h in known.public_hosts if h} | _seed_hosts()
    hosts = {_host_of(h.strip()) for h in known.hosts if h and h.strip()}
    hosts = {h for h in hosts if h.lower() not in _NOT_PRIVATE}
    jobs = {j.strip() for j in known.job_ids if j and j.strip()}
    for h in list(hosts):
        an_address = re.fullmatch(r"[\d.]+|[0-9A-Fa-f:]+", h) is not None
        if "." in h and not an_address and h.lower() not in public and not _public(h):
            label, domain = h.split(".", 1)
            hosts.add(label)
            d = domain.lower()
            if ("." in d and not _public(d) and not _a_suffix(d)
                    and not any(p == d or p.endswith("." + d) for p in public)):
                hosts.add(domain)   # the site's own domain (`*.fakelab.org`) — never one a public host sits under
    for j in list(jobs):
        head, dot, server = re.sub(r"\[\d{0,12}\]", "", j).partition(".")
        if dot and head.isdigit() and len(head) >= 5:
            jobs.add(head)
            label = server.split(".", 1)[0]
            if label.lower() not in _wordlike():
                hosts.add(label)
    ids = {i.strip() for i in known.ids if i and i.strip()}
    ids |= {i.replace("-", "") for i in ids if re.fullmatch(rf"{_HEX}{{8}}(?:-{_HEX}{{4}}){{3}}-{_HEX}{{12}}", i)}
    return {"facility": {f.strip() for f in known.facilities if f}, "uuid": ids, "job-id": jobs,
            "host": {h for h in hosts if h.lower() not in public and h.lower() not in _NOT_PRIVATE},
            "account": {a.strip() for a in known.accounts if a}, "user": {u.strip() for u in known.users if u}}


def _how(kind: str, v: str) -> str:
    """How a known value is matched:
    - "" never: the machine itself, a role or container login (`root`, `node`, `agent`), a placeholder's word, under
      3 characters, a job id of under 5 digits (a year);
    - "label" only where a label puts it (`ssh -l`, `-u`, `as`, `user=`, `@host`, `host=`, `--account`): a value that
      is a common word or a word of hpc-bridge's (`will`, `config`, `server`, `head`);
    - "token" also inside a longer token: 6+ characters, or 4+ with a digit, and no word of those contains it
      (`qzmira123`, `QzmiraLab`, `fakealloc2025`, `qzac1_gpu`);
    - "word" as a whole word, `_` part of a word (`iris`, `gw7`: never `assign_node`'s `node`);
    - "digits": a job id of digits, wherever no digit touches it (`job9200417`), by a set look-up."""
    low = v.lower()
    if (low in _NOT_PRIVATE or low in _KIND_WORDS or low.startswith("<") or not re.search(r"[A-Za-z0-9]", v)
            or (kind == "user" and low in _ROLE_USERS)):
        return ""
    if kind == "job-id" and v.isdigit():
        return "digits" if len(v) >= 5 else ""
    if len(v) < 3:
        return ""
    words = _wordlike(kind == "user")
    if low in words:
        return "label"
    long_enough = len(v) >= 6 or (len(v) >= 4 and any(c.isdigit() for c in v))
    if long_enough and not any(low in w for w in words):
        return "token"
    return "word"


def _relabel(kind: str) -> Callable[[re.Match[str]], str]:
    def repl(m: re.Match[str]) -> str:
        return f"{m.group('pre')}<{kind}>"
    return repl


# `-`, `_`, `.` — written, escaped in a URL (`spark%2Da7`), or behind backslashes (`fake\_alloc7`, which GitHub shows
# as `fake_alloc7`; `fake\\\_alloc7`, shown `fake\_alloc7`; in code too, where the reader still reads the value: review
# RV3, F1; 16 at most, PR #418 review r1, R6)
_SEP = r"(?:\\{0,16}[-_.]|%2[DdEe]|%5[Ff])"


def _norm(v: str) -> str:
    return re.sub(_SEP, "-", v.lower())


def _alternation(values: list[str]) -> str:
    """The values, longest first, each with `-`, `_` and `.` matching one another (and their escapes)."""
    return "|".join("".join(_SEP if c in "-_." else re.escape(c) for c in v)
                    for v in sorted(values, key=len, reverse=True))


_KIND_WORDS = frozenset(KINDS)   # a placeholder's word: never a known value (`host` would grow `<<host>>`)
# Where a whole-word value may start: no letter, digit or `_` before it — or an escape (`owner%20iris`), which is
# never decoded outside a URL but still ends the word before.
_START = r"(?:(?<![A-Za-z0-9_%])(?<!%[0-9A-Fa-f])|(?<=%[0-9A-Fa-f]{2}))"
# A known host or user followed by more labels is a hostname (`fakec101.fakelab.org`): the labels go with it — but
# never a file's extension (`<user>.log`, `<user>.sbatch`).
_DOMAIN_AFTER = re.compile(r"<(?:host|user|facility)>((?:\.[A-Za-z0-9-]{1,63}){1,8})(?![\w-])")
# Labels before a known host (its domain) are a hostname too: `login03.<host>` is one `<host>`.
_LABELS_BEFORE = re.compile(r"(?<![\w.-])(?:[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?\.){1,8}<host>")
_FILE_EXTS = _words("log out err txt json yaml yml toml cfg conf ini sh py md csv sock pid lock tmp bak gz tar zip "
                    "o e py3 ipynb sif h5 nc dat bin sbatch pbs slurm qsub job sub")
# Where a label puts a user, a host or an account: a known value that is a word is replaced only there.
_LABEL_AT = {
    "user": r"(?:(?<![\w-])-u[ \t]{0,3}|(?<![\w-])--user[= ]|(?<![\w-])-l[ \t]{0,3}|\bas[ \t]+|\bUser[ \t]+"
            r"|\b(?:user|username|login|logname|owner|euser)[ \t]{0,3}[=:][ \t]{0,3}[\"']?|_USER=|\bfor user[ \t]+"
            r"|/(?:home|Users|u)/)",
    "host": r"(?:@|\b(?:host|hostname|nodename|nodelist|batchhost|exec_host|submit_host)[ \t]{0,3}[=:][ \t]{0,3}"
            r"[\"']?|_HOST=|connect to host |connection to |authenticated to |connecting to |permanently added ')",
    "account": r"(?:--account[= ]|(?<![\w-])-A[ \t]{0,3}|\b(?:account|allocation|account_name)[ \t]{0,3}[=:][ \t]{0,3}"
               r"[\"']?|_ACCOUNT=)",
}


_DIGIT_RUN = re.compile(r"(?:(?<=%[0-9A-Fa-f]{2})|(?<![\d%])(?<!%[0-9A-Fa-f]))\d{5,12}(?!\d)")


class Scrubber:
    """One deterministic pass over text: the known values, and the patterns. Each private thing becomes its kind's
    placeholder (`<user>`, `<account>`, …), counted by kind in `counts`. Every pattern is linear in the text's length
    (bounded quantifiers, look-behinds at a token's start), so a crafted input cannot stall it. How each known value
    is matched is `_how`'s: never, only at a label, as a whole word, inside a token, or (a job id of digits) by a
    set look-up, so a ledger of thousands of ids costs nothing extra. Nothing inside a placeholder or a product word is
    ever matched."""

    def __init__(self, known: Known | None = None) -> None:
        known = known or Known()
        keep = {_norm(k) for k in known.keep if k}
        self.counts: Counter[str] = Counter()
        self._homes = [re.compile(re.escape(h) + r"(?![A-Za-z0-9_-])", re.I)
                       for h in sorted({h.rstrip("/\\") for h in known.homes if h and len(h.rstrip("/\\")) > 1},
                                       key=len, reverse=True)]
        self._digit_jobs: set[str] = set()
        self._kind_of: dict[str, str] = {}
        by_how: dict[str, list[str]] = {"token": [], "word": []}
        labels: dict[str, list[str]] = {"user": [], "host": [], "account": []}
        for kind, items in _expanded(known).items():
            for v in items:
                how = _how(kind, v)
                if not how or _norm(v) in keep:
                    continue
                if how == "digits":
                    self._digit_jobs.add(v)
                elif how == "label":
                    if kind in labels:
                        labels[kind].append(v)
                elif _norm(v) not in self._kind_of:
                    self._kind_of[_norm(v)] = kind
                    by_how[how].append(v)
        self._token = re.compile(_alternation(by_how["token"]), re.I) if by_how["token"] else None
        self._word = (re.compile(rf"{_START}(?:" + _alternation(by_how["word"]) + r")(?![A-Za-z0-9_])", re.I)
                      if by_how["word"] else None)
        # Never matched inside: the kinds' placeholders, hpc-bridge, and the registry's public hosts (its seed files'
        # and the bound facility's): `login.delta.ncsa.illinois.edu` stays whatever the pinned node's domain is.
        public = sorted({h.lower() for h in known.public_hosts if h and "." in h} | _seed_hosts(),
                        key=len, reverse=True)
        self._protected = re.compile(
            r"(<(?:" + "|".join(re.escape(k) for k in KINDS) + r")>|hpc[-_]bridge"
            + "".join(rf"|(?<![\w.-]){re.escape(h)}(?![\w-])" for h in public) + ")", re.I)
        self._labels = [(kind, re.compile(rf"(?P<pre>{_LABEL_AT[kind]})(?P<v>{_alternation(vals)})"
                                          r"(?![A-Za-z0-9_-])", re.I))
                        for kind, vals in labels.items() if vals]
        self._labels += [("user", re.compile(rf"(?<![\w.-])(?P<pre>)(?P<v>{_alternation(labels['user'])})(?=@)", re.I))
                         ] if labels["user"] else []

    def __call__(self, text: str | None) -> str:
        text = text or ""
        for home in self._homes:   # the local home, literally (it may stand anywhere), but never a longer name
            text = self._sub("home", home, text, lambda m: "<home>")
        for rule in _SECRETS:   # on the text as written: a `%20` never cuts a secret short
            text = self._apply(rule, text)
        decoded = _URLISH.sub(_decode_url, text)
        if decoded != text:   # a URL's escapes read; a secret they spelled (`u%3Apw%40host`) is read again
            text = decoded
            for rule in _SECRETS:
                text = self._apply(rule, text)
        for rule in _PATHS:
            text = self._apply(rule, text)
        text = self._sub("path", _PATH, text, _path)
        for rule in _AFTER_PATHS:   # a long token never inside a path: the path rule has read those already
            text = self._apply(rule, text)
        text = self._known_values(text)
        for rule in _LABELED:
            text = self._apply(rule, text)
        return text

    def _known_values(self, text: str) -> str:
        """Every known value, until nothing changes; then the words that are known values, at their labels; then a
        known host's (or user's) trailing domain labels."""
        if self._token is None and self._word is None and not self._digit_jobs and not self._labels:
            return text
        for _ in range(4):
            new = "".join(part if self._protected.fullmatch(part) else self._known_in(part)
                          for part in self._protected.split(text))
            if new == text:
                break
            text = new
        for kind, rx in self._labels:
            text = self._sub(kind, rx, text, _relabel(kind))
        return _LABELS_BEFORE.sub("<host>", _DOMAIN_AFTER.sub(self._domain, text))

    def finds(self, text: str) -> bool:
        """Whether `text` shows a known value — the home, a value at its label, a whole word, inside a token, a job id
        of digits — as the scrub would match it (the backstop's question about a rendered page: `_read_back`). Counts
        nothing."""
        if any(home.search(text) for home in self._homes) or any(rx.search(text) for _, rx in self._labels):
            return True
        for part in self._protected.split(text):
            if self._protected.fullmatch(part):
                continue
            if self._digit_jobs and any(m.group(0) in self._digit_jobs for m in _DIGIT_RUN.finditer(part)):
                return True
            if any(rx is not None and rx.search(part) for rx in (self._token, self._word)):
                return True
        return False

    def _known_in(self, part: str) -> str:
        if self._digit_jobs:
            part = _DIGIT_RUN.sub(self._digits, part)
        for rx in (self._token, self._word):
            if rx is not None:
                part = rx.sub(self._replace_known, part)
        return part

    def _digits(self, m: re.Match[str]) -> str:
        if m.group(0) not in self._digit_jobs:
            return m.group(0)
        self.counts["job-id"] += 1
        return "<job-id>"

    def _domain(self, m: re.Match[str]) -> str:
        labels = m.group(1)
        if labels.rsplit(".", 1)[-1].lower() in _FILE_EXTS:
            return m.group(0)
        return "<host>"

    def _apply(self, rule: _Rule, text: str) -> str:
        if rule.repl is not None:
            return self._sub(rule.kind, rule.rx, text, rule.repl)

        def plain(m: re.Match[str]) -> str:
            pre = (m.group("pre") or "") if "pre" in rule.rx.groupindex else ""
            return f"{pre}<{rule.kind}>"
        return self._sub(rule.kind, rule.rx, text, plain)

    def _sub(self, kind: str, rx: re.Pattern[str], text: str, repl: Callable[[re.Match[str]], str]) -> str:
        def counted(m: re.Match[str]) -> str:
            out = repl(m)
            if out != m.group(0):
                for k in re.findall(r"<([a-z-]+)>", out):
                    self.counts[k] += 1
            return out
        return rx.sub(counted, text)

    def _replace_known(self, m: re.Match[str]) -> str:
        kind = self._kind_of.get(_norm(m.group(0)), "user")
        self.counts[kind] += 1
        return f"<{kind}>"

    def said(self) -> str:
        """What was replaced, in words: `2 × <job-id>, 1 × <home>`; "" for nothing."""
        return said(self.counts)


def said(counts: Counter[str] | dict[str, int]) -> str:
    """Counts in words, by kind, the most first: `2 × <job-id>, 1 × <home>`."""
    return ", ".join(f"{n} × `<{k}>`" for k, n in sorted(counts.items(), key=lambda kv: (-kv[1], kv[0])) if n)


@functools.lru_cache(maxsize=1)
def _seed_ids() -> frozenset[str]:
    """The facility ids the registry's seed files name (`- id: delta`): public, never a value."""
    ids: set[str] = set()
    for p in (Path(__file__).parent / "catalog" / "seed").glob("*.yaml"):
        try:
            ids |= set(re.findall(r"(?m)^-[ \t]+id:[ \t]*([A-Za-z0-9][\w.-]*)", p.read_text(encoding="utf-8")))
        except OSError:
            continue
    return frozenset(i.lower() for i in ids)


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


# ---- what the session knows to be private ---------------------------------------------------------------------------

def known_values(app: AppCtx | None, setting: Setting | None = None) -> Known:
    """Every value the session KNOWS to be private, read on the event loop (the ledger's connection is its thread's),
    and never by running anything:
    - this machine: the login name (`$USER`, `$LOGNAME`, the home's name), the home and the hostname;
    - the remote side: the SSH user, the host, the alias and the HostName `ssh -G` resolved for it when the facility
      was bound (`SshTarget.ssh_hostname`), the user, node and job a check reported;
    - every account of the profile and the session's blocks;
    - the ledger's private columns, in every row (`_ledger_values`: accounts, job ids, hosts, the identity, the
      facilities the user brought);
    - the endpoint and task ids;
    - the facility names the user gave — registered, proposed, or named in a connect the registry knew nothing of —
      and their hosts.
    `setting`: the bound facility's provenance (a registry id is kept; a name the user gave is a value). Best effort: a
    value that cannot be read is left out (the patterns still run). The forms each value takes elsewhere (a host's
    first label, a PBS id's number, a dashless UUID) are added by the Scrubber (`_expanded`)."""
    setting = setting or Setting()
    key = setting.facility or ""
    known = Known(public_hosts={h for h in setting.public_hosts if h})
    if setting.public:
        known.keep |= {key, key.removesuffix("-personal")}
    elif key:
        known.facilities.add(key)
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
    for kind in (known.users, known.homes, known.accounts, known.hosts, known.job_ids, known.facilities, known.ids):
        kind.discard("")
    return known


def _text(v: object) -> str:
    return str(v) if isinstance(v, str | int) and not isinstance(v, bool) else ""


def _facility_values(app: AppCtx, known: Known) -> None:
    """What the session holds of the one facility `app` is on."""
    from .facility.base import meta_of, ssh_of, uep_of

    known.users.add(_text(app.worker_user))
    known.ids.add(_text(app.state.endpoint_id))
    for task in list(app.tasks.values()):
        known.ids.add(_text(getattr(task, "globus_task_id", None)))
    entry = app.bound_entry
    if entry is not None and getattr(entry, "facility_key", SESSION_KEY) == SESSION_KEY:
        known.hosts.add(_text(getattr(entry, "ssh_host", None)))
    fac = app.facility
    ssh = ssh_of(fac)
    target = ssh.target
    if target is not None:
        known.users.add(_text(getattr(target, "user", None)))
        for attr in ("host", "ssh_alias", "host_key_alias", "ssh_hostname"):
            known.hosts.add(_text(getattr(target, attr, None)))
    known.hosts.add(_text(ssh.login_node))   # the node its manager runs on
    known.hosts.add(_text(meta_of(fac).alias))
    known.accounts.add(_text(ssh.account))
    known.accounts.add(_text(uep_of(fac).user_opts.get("account")))   # a facility endpoint's template defaults
    known.accounts.add(_text(app.compute_choice.get("account")))
    for rt in list(app.shapes.values()):
        known.accounts.add(_text(rt.user_endpoint_config.get("account")))
        known.job_ids.add(_text(rt.block.job))
        canary = rt.last_canary
        if canary is not None:
            known.hosts.add(_text(canary.worker_host))
            known.job_ids.add(_text(canary.worker_job))
            known.users.add(_text(canary.worker_user))


def _session_values(app: AppCtx, known: Known) -> None:
    for on in app.views():
        _facility_values(on, known)
    # the facility names the user gave, and their hosts (held, proven, cached, failed or pending)
    for fid, held in list(app.session_facilities.items()):
        known.facilities.add(_text(fid))
        known.hosts.add(_text(getattr(held, "ssh_host", None)))
    for fid, failed in list(app.failed_details.items()):
        known.facilities.add(_text(fid))
        known.hosts.add(_text(getattr(failed, "ssh_host", None)))
    for fid, (pending_host, _details) in list(app.pending_facility_cache.items()):
        known.facilities.add(_text(fid))
        known.hosts.add(_text(pending_host))
    for fid, cached_host in list(app.from_cache.items()):
        known.facilities.add(_text(fid))
        known.hosts.add(_text(cached_host))
    # a facility the registry does not know, named in a connect, at whatever step it stopped (asked for its host,
    # proposed a config, failed to probe): its id and every host a call gave for it; and a proposal's draft and its host
    # (review RV3, F6: a proposal bound nothing, so none of the above held them)
    for fid, named_hosts in list(getattr(app, "unlisted_facilities", {}).items()):
        known.facilities.add(_text(fid))
        known.hosts |= {_text(h) for h in named_hosts}
    known.facilities.add(_text(getattr(app, "proposed_facility", None)))
    for fid, proposed in list(getattr(app, "proposed_drafts", {}).items()):
        known.facilities.add(_text(fid))
        known.hosts.add(_text(getattr(proposed, "ssh_host", None)))
    # a connect waiting for a one-time code: its facility and host (a registry facility's host is public, so its id is
    # too), and the call that resumes it (`connect_facility('lab', ssh_host='box')`)
    for (_scope, fid), pending in list(getattr(app, "pending_preauth", {}).items()):
        phost = _text(getattr(pending.target, "host", None))
        known.users.add(_text(getattr(pending.target, "user", None)))
        known.hosts |= {phost, _text(getattr(pending.target, "ssh_alias", None))}
        if not _public(phost):
            known.facilities.add(_text(fid))
        resume = re.match(r"connect_facility\('([^']{1,128})'(?:, ssh_host='([^']{1,253})')?", pending.resume)
        if resume is not None:
            known.hosts.add(resume.group(2) or "")
            if not _public(resume.group(2) or phost):
                known.facilities.add(resume.group(1))
    _ledger_values(app, known)


# The ledger columns that hold a private value, by the `Known` set each feeds. The ledger keeps what the agent is shown:
# a swarm node's host (status("swm-…")), a block's job and account after it ended, a batch's blocks and each row's
# node, a steward's node and job, the jobs an envelope counts that hpc-bridge did not start (review RV3, F2; PR #418
# review r1, R1). A JSON column is read by `_LEDGER_JSON`. tests/test_report_issue_r7.py walks the ledger's schema:
# EVERY text column is either read here (or by `_LEDGER_FACILITIES` / the blocks' entries) or listed in that test as
# not private, with its reason, so a column a later build adds is classified before it ships.
_LEDGER_PRIVATE: dict[str, tuple[tuple[str, str], ...]] = {
    "accounts": (("block", "account"), ("envelope", "account"), ("envelope", "accounts"), ("job", "account"),
                 ("campaign", "uec"), ("campaign", "terms"), ("swarm", "terms")),
    "job_ids": (("block", "job"), ("block_measure", "block_job"), ("block_workers", "block_job"), ("job", "native_id"),
                ("steward", "native"), ("task", "job_id"), ("task", "sent_job"), ("batch", "blocks_seen"),
                ("campaign", "blocks_seen"), ("envelope", "unledgered"), ("envelope", "excluded"),
                ("meter_reading", "unledgered")),
    "hosts": (("swarm_node", "host"), ("steward", "host"), ("node_sample", "host"), ("task", "host"),
              ("task", "sent_host"), ("batch", "owner_host"), ("block", "owner_host"), ("campaign", "owner_host"),
              ("envelope", "owner_host"), ("swarm", "owner_host")),
    "ids": (("swarm", "identity"), ("swarm_confirm", "identity")),   # the user's Globus identity
}
# A JSON column, by name: what to take from it — its list's items (None: `blocks_seen`, `excluded`), or one key of its
# object or of each object in its list (`unledgered`: [{native_id, name, …}]; a campaign's `uec` and `terms`, a swarm's
# `terms`: {account, …}).
_LEDGER_JSON: dict[str, str | None] = {"accounts": None, "blocks_seen": None, "excluded": None,
                                       "unledgered": "native_id", "uec": "account", "terms": "account"}
# The facility each record was made for (`context.facility_key`): a registry id, or the id of a facility the user
# brought — named again in later sessions' notices (an earlier block "on 'fakelab-dgx'"; review r1, R2). A value is a
# known facility unless the registry names it: its seed, or a block's `entry` (the bound catalog entry) that is the
# registry's. An entry of a facility the user brought (`facility_key` "session") gives its id and its host.
_LEDGER_FACILITIES = (("batch", "facility"), ("block", "facility"), ("campaign", "facility"), ("envelope", "facility"),
                      ("hand", "facility"), ("swarm", "facility"))


def _ledger_texts(column: str, value: object) -> set[str]:
    if column not in _LEDGER_JSON:
        return {_text(value)}
    key = _LEDGER_JSON[column]
    try:
        got = json.loads(value) if isinstance(value, str) else None
    except ValueError:
        return set()
    items = got if isinstance(got, list) else [got] if isinstance(got, dict) else []
    return {_text(i.get(key) if isinstance(i, dict) and key else i) for i in items}


def _distinct(con: Any, table: str, column: str) -> list[Any]:
    try:
        return [r[0] for r in con.execute(f"select distinct {column} from {table} where {column} is not null")]
    except Exception:  # noqa: BLE001 - a column that cannot be read adds nothing; the others are still read
        return []


def _ledger_values(app: AppCtx, known: Known) -> None:
    """The private values the ledger holds (`_LEDGER_PRIVATE`, `_LEDGER_FACILITIES`, the blocks' entries), in every row
    ever recorded: the job ids that are digits cost a set look-up each, not a longer pattern."""
    con = getattr(app.ledger, "_con", None)
    if con is None:
        return
    for kind, columns in _LEDGER_PRIVATE.items():
        found: set[str] = getattr(known, kind)
        for table, column in columns:
            for value in _distinct(con, table, column):
                found |= _ledger_texts(column, value)
    registry = set(_seed_ids())
    for raw in _distinct(con, "block", "entry"):
        try:
            entry = json.loads(raw) if isinstance(raw, str) else None
        except ValueError:
            continue
        if not isinstance(entry, dict):
            continue
        if entry.get("facility_key", SESSION_KEY) == SESSION_KEY:   # a facility the user brought: its id and host
            known.facilities.add(_text(entry.get("id")))
            known.hosts.add(_text(entry.get("ssh_host")))
        else:                                                        # the registry's, though newer than its seed
            registry.add(_text(entry.get("id")).removesuffix("-personal").lower())
    for table, column in _LEDGER_FACILITIES:
        known.facilities |= {f for f in map(_text, _distinct(con, table, column))
                             if f.removesuffix("-personal").lower() not in registry}


def _local_host() -> str:
    try:
        return socket.gethostname()
    except OSError:
        return ""


# ---- the draft ------------------------------------------------------------------------------------------------------

@dataclass(frozen=True)
class Setting:
    """What the server knows of the session beside its records (core._report_setting): the bound facility's key
    (None: none bound) and whether the registry published it (`public`: shown as it is; else `<facility>`), the login
    hostnames the registry publishes for it, the route in words, its scheduler, each block's state as last known, and
    the two start flags."""

    facility: str | None = None
    public: bool = False
    public_hosts: tuple[str, ...] = ()
    route: str = ""
    scheduler: str | None = None
    blocks: tuple[tuple[str, str], ...] = ()
    reach: bool = False
    stewards: bool = False


_MARKER = re.compile(r"^(?:>[ \t]?|#{1,6}[ \t]|[-*+][ \t]|\d{1,3}\.[ \t])+")


def _title_line(text: str) -> str:
    """The first meaningful line: no fence, quote, heading or list marker, nothing empty."""
    for line in text.splitlines():
        s = line.strip()
        if not s or s.startswith(("```", "~~~")):
            continue
        s = _MARKER.sub("", s).strip()
        if s and re.search(r"[A-Za-z0-9]", s):
            return s
    return ""


def _heredoc_word(body: str) -> str:
    word = "HPCB_BODY"
    while word in body:
        word += "_"
    return word


# ---- the backstop: the page GitHub would show, read back ------------------------------------------------------------
# The trackers above (`_code_ranges`, `_literal_markup`) are best effort, for a body that reads well: they guess at
# CommonMark from lines, and a crafted or unlucky structure (a quote's own blocks, a link destination's backtick, a
# table's pipe) can make a guess wrong (PR #418 review r2, N2, N2b). The GUARANTEE is this: the finished body is
# rendered with markdown-it (CommonMark, which GitHub follows, with GFM's tables and strikethrough) and read back,
# section by section, as a reader would see it (`_read_back`). Then, until nothing changes (`_finished`):
# - a section whose block runs past the next section's heading (an open fence, an HTML block) is shown as plain text,
#   alone and first, and the page read again (review r3, B3);
# - a section that shows a KNOWN value is WITHHELD, with a note saying why: as plain text a person could still read a
#   value split by formatting (`qz**mira**`), and an issue's raw Markdown is public through the API (the lead's
#   decision, 2026-12-21);
# - a section that shows a live @mention, holds raw HTML (a defused mention's `<!-- -->` aside: review r3, B2) or uses
#   what GitHub renders and CommonMark does not (a single-tilde strikethrough, a footnote, `$` math: review r3, P1) is
#   shown as plain text — a fenced block longer than any backtick run in it, under a note — and withheld if it still
#   does as plain text.
# What is read back is only what the section's own source put on the page: never hpc-bridge's headings, notes and
# intro lines (review r3, B4).

_HTML_HIDDEN = re.compile(r"<!--.*?-->|<[^>]*>", re.S)
PLAIN_NOTE = "_Shown as plain text: rendered as Markdown on GitHub, part of it would not have read as written._"
WITHHELD = "_(withheld: it held a private value split by formatting; rewrite it without the value)_"
WITHHELD_OTHER = "_(withheld: hpc-bridge could not show it safely, even as plain text)_"
NOT_SAID = "_(not said)_"
NO_CALLS = "_(none recorded by this server process)_"
CALLS_INTRO = "In the order they finished; each is the answer's own one-line summary."
NO_NOTICES = "_(no notices recorded by this server process)_"
EXCERPT_INTRO = ("The last notices hpc-bridge gave, in the order their calls finished, scrubbed; included because the "
                 "user agreed.")
# hpc-bridge's own lines in a section, never read back as the section's (a known value `recent` must not withhold
# "Recent tool calls")
_FIXED = frozenset({PLAIN_NOTE, WITHHELD, WITHHELD_OTHER, NOT_SAID, NO_CALLS, CALLS_INTRO, NO_NOTICES, EXCERPT_INTRO})
# What GitHub renders and CommonMark does not, read in a section's text outside code (code spans are `\x00` there): a
# pair of single tildes (`fake_~alloc7~` strikes `alloc7`), a footnote's reference, `$` math (`$…$`, `$$`, `` $`…`$ ``)
_GITHUB_ONLY = re.compile(r"(?<!~)~(?!~)(?=\S)[^~\n\x00]{0,512}?(?<=\S)(?<!~)~(?!~)|\[\^[^\]\s]{1,64}\]|\$\$"
                          r"|\$(?=[^\s$])[^$\n\x00]{0,512}?(?<=[^\s$])\$(?!\d)|\$\x00\$")
_FOOTNOTE_DEFINITION = re.compile(r"[ ]{0,3}\[\^[^\]\s]{1,64}\]:")


@dataclass
class _Seen:
    """What one section shows on the rendered page (`_read_back`)."""

    shown: list[str] = field(default_factory=list)    # each block's text, its inline pieces joined; code as written
    runs: list[str] = field(default_factory=list)     # the runs of plain text GitHub looks for an @mention in
    raw: list[str] = field(default_factory=list)      # raw HTML: there only where a guess at code failed
    github_only: bool = False                         # what GitHub renders and CommonMark does not (`_GITHUB_ONLY`)
    overrun: bool = False                             # a block of its runs past the next section's heading


def _html_shown(fragment: str) -> str:
    """What a browser shows of raw HTML: its text, without tags or comments, its entities read."""
    return html.unescape(_HTML_HIDDEN.sub("", fragment))


def _alt(tok: Any) -> str:
    """An image's alt text as the page has it: its label rendered as text, joined (review r3, B1)."""
    return "".join(c.content if c.type in ("text", "code_inline") else "\n" if c.type in ("softbreak", "hardbreak")
                   else _alt(c) if c.type == "image" else "" for c in tok.children or [])


def _read_back(text: str, starts: Sequence[int]) -> dict[int, _Seen]:
    """What a reader of `text`, rendered, sees in each section (`starts`: the line each section's heading is on),
    from the section's own source only (its heading and hpc-bridge's fixed lines, `_FIXED`, are skipped): each block's
    text with its inline pieces joined (emphasis, a tag, a link or a comment between two halves of a value shows them
    as one word; an image's alt text), code as written and an HTML block's text; the runs of plain text GitHub looks
    for an @mention in (never code, never across a tag, a comment, emphasis or a link); any raw HTML; whether it uses
    what only GitHub renders; whether a block of its runs into the next section. Not read: attributes (raw HTML sends
    the section to plain text instead), and layout but for that overrun."""
    from markdown_it import MarkdownIt

    seen: dict[int, _Seen] = {}
    code_lines: set[int] = set()
    heading = False
    for tok in MarkdownIt("commonmark").enable(["table", "strikethrough"]).parse(text):
        if tok.map is None:
            continue
        at = max(0, bisect.bisect_right(starts, tok.map[0]) - 1)
        sec = seen.setdefault(at, _Seen())
        if tok.type in ("fence", "code_block", "html_block"):
            code_lines |= set(range(tok.map[0], tok.map[1]))
            if at + 1 < len(starts) and tok.map[1] > starts[at + 1]:
                sec.overrun = True
        if tok.type == "heading_open":
            heading = tok.map[0] == starts[at]   # the section's own heading: hpc-bridge's words
        elif tok.type == "inline":
            if heading or tok.content in _FIXED:
                heading = False
                continue
            joined: list[str] = []
            prose: list[str] = []
            run: list[str] = []
            for child in tok.children or []:
                if child.type in ("text", "softbreak", "hardbreak"):
                    piece = child.content if child.type == "text" else "\n"
                    joined.append(piece)
                    prose.append(piece)
                    run.append(piece)
                    continue
                if run:
                    sec.runs.append("".join(run))
                    run = []
                if child.type == "code_inline":
                    joined.append(child.content)
                    prose.append("\x00")
                elif child.type == "image":
                    joined.append(_alt(child))
                elif child.type == "html_inline":
                    joined.append(_html_shown(child.content))
                    sec.raw.append(child.content)
            if run:
                sec.runs.append("".join(run))
            sec.shown.append("".join(joined))
            sec.github_only |= _GITHUB_ONLY.search("".join(prose)) is not None
        elif tok.type in ("fence", "code_block"):
            sec.shown.append(tok.content)
            sec.github_only |= tok.type == "fence" and tok.info.strip().lower() == "math"   # GitHub renders math there
        elif tok.type == "html_block":
            sec.shown.append(_html_shown(tok.content))
            sec.runs.append(_html_shown(tok.content))
            sec.raw.append(tok.content)
    # a footnote's definition: CommonMark reads it as a link reference definition, which leaves no token
    for n, line in enumerate(text.split("\n")):
        if n not in code_lines and _FOOTNOTE_DEFINITION.match(line):
            seen.setdefault(max(0, bisect.bisect_right(starts, n) - 1), _Seen()).github_only = True
    return seen


def _as_plain(source: str) -> str:
    """`source` as plain text: a fenced block longer than any backtick run in it, after a note. GitHub shows it as
    written (but for the `&amp;` and `&lt;!--` the finished body puts before every entity and comment)."""
    fence = "`" * max(3, max((len(r) for r in re.findall(r"`+", source)), default=0) + 1)
    return f"{PLAIN_NOTE}\n\n{fence}\n{source}\n{fence}"


def _finished(sections: Sequence[tuple[str, str, str]], scrub: Scrubber) -> tuple[str, list[str]]:
    """The body, each section (heading, its Markdown, its source as plain text) as Markdown, as plain text or withheld
    (the backstop's rules, above), read back after every change; and the headings of the sections withheld for a
    known value."""
    plain: set[int] = set()
    withheld: dict[int, str] = {}
    for _ in range(3 * len(sections) + 1):
        parts = [f"## {head}\n{withheld[i] if i in withheld else _as_plain(src) if i in plain else shown}"
                 for i, (head, shown, src) in enumerate(sections)]
        starts, line = [], 0
        for part in parts:
            starts.append(line)
            line += part.count("\n") + 2
        text = _literal_markup(_visible_only("\n\n".join(parts)))
        back = _read_back(text, starts)

        def worse(i: int) -> None:
            if i in plain:
                withheld[i] = WITHHELD_OTHER
            else:
                plain.add(i)

        over = sorted(i for i, b in back.items() if b.overrun and i not in withheld)
        if over:                               # one at a time, first: the sections after it get their headings back
            worse(over[0])
            continue
        changed = False
        for i, b in sorted(back.items()):
            if i in withheld:
                continue
            if any(scrub.finds(t) for t in b.shown):
                withheld[i] = WITHHELD
                changed = True
            elif (any(_MENTION.search(r) for r in b.runs) or any(h != "<!-- -->" for h in b.raw)
                  or b.github_only):
                worse(i)
                changed = True
        if not changed:
            return text, [sections[i][0] for i, why in sorted(withheld.items()) if why == WITHHELD]
    return "\n\n".join(f"## {head}\n{WITHHELD_OTHER}" for head, _, _ in sections), []


def draft(app: AppCtx | None = None, *, doing: str, expected: str, happened: str, facility: str | None = None,
          title: str | None = None, include_log_excerpt: bool = False, setting: Setting | None = None,
          tools: Collection[str] = (), known: Known | None = None,
          recent: Sequence[RecentCall] | None = None) -> IssueDraft:
    """The issue. Every part is bounded (INPUT_MAX, before the scrub), cleaned, scrubbed with the known values and the
    patterns, and only then cut. The body is written to a file outside any git work tree (or none, said), and the
    answer carries the `gh` commands that look for a duplicate and post it. Never posts. `known` and `recent`: what the
    server read on the event loop (else read from `app` here); the draft itself may run in a thread."""
    happened_c = clean(_bound(happened or ""))
    if not happened_c.strip():
        return IssueDraft(phase="refused", notice=(
            "Nothing drafted: `happened` is empty. Say what came back (its summary or notice), with what you were "
            "doing and what you expected."))
    setting = setting or Setting()
    doing_c, expected_c = clean(_bound(doing or "")), clean(_bound(expected or ""))
    title_c, said_c = clean(_bound(title or ""), one_line=True), clean(_bound(facility or ""), one_line=True)
    calls = list(recent if recent is not None else (getattr(app, "recent_calls", ()) or ()))
    summaries = [clean(f"- `{c.tool}`: {c.summary or '(no summary)'}", one_line=True)
                 for c in calls[-SUMMARIES_SHOWN:]]
    notices = ([(c.tool, clean(_bound(c.notice))) for c in calls if c.notice][-EXCERPT_CALLS:]
               if include_log_excerpt else [])
    scrub = Scrubber(known if known is not None else known_values(app, setting))

    happened_s = scrub(happened_c).strip()
    name = _MENTION.sub("", _cut(" ".join((scrub(title_c) if title_c else _title_line(happened_s)).split()),
                                 TITLE_MAX)).strip()
    name = name if name.strip(" …") else "hpc-bridge bug report"

    def field(head: str, scrubbed: str) -> tuple[str, str, str]:
        """(heading, the field as Markdown, its source as plain text)."""
        cut = defuse(_cut(scrubbed.strip(), FIELD_MAX))
        return head, (_fence_closed(cut) if cut else NOT_SAID), cut or "(not said)"

    env = [scrub(line) for line in _environment(setting)]
    if said_c and said_c != (setting.facility or ""):
        env.insert(2, f"- Facility, as the agent named it: {defuse(_cut(scrub(said_c), FACILITY_SAID_MAX))}")
    recent_s = _recent_lines([defuse(scrub(s)) for s in summaries])
    sections = [
        field("What happened", happened_s),
        field("What was expected", scrub(expected_c)),
        field("What the agent was doing", scrub(doing_c)),
        ("Environment", "\n".join(env), "\n".join(env)),
        ("Recent tool calls", recent_s, recent_s),
    ]
    if include_log_excerpt:
        excerpt = _excerpt(notices, scrub)
        sections.append(("Log excerpt", excerpt, excerpt))
    text, withheld = _finished(sections, scrub)
    name = " ".join(_visible_only(name).split())
    # the title is no section, so nothing reads it back: one taken from a withheld "What happened", or one that shows a
    # known value once its marks are gone (GitHub shows a title's code spans: `qz`mira``), is replaced
    title_out = ((not title_c and "What happened" in withheld)
                 or scrub.finds(re.sub(r"[*_~`]|<[^>\n]{0,128}>", "", name)))
    if title_out:
        name = "hpc-bridge bug report"
    # count what is VISIBLE: the placeholders the title and body show, after every cut
    shown = Counter(k for k in re.findall(r"<([a-z-]+)>", f"{name}\n{text}") if k in KINDS)
    body = text + "\n\n---\n" + _footer(shown)
    path, why = write_body(body)
    q = shlex.quote
    terms = search_terms(f"{doing_c}\n{happened_c}", tools)
    search = f'gh issue list --repo {REPO} --search "{terms}" --state all'
    word = _heredoc_word(body)
    create = (f"gh issue create --repo {REPO} --label {LABEL} --title {q(name)} --body-file {q(str(path))}" if path else
              f"gh issue create --repo {REPO} --label {LABEL} --title {q(name)} --body-file - <<'{word}'")
    return IssueDraft(phase="drafted", title=name, body_file=str(path) if path else None, search_command=search,
                      create_command=create, log_excerpt=include_log_excerpt, scrubbed=dict(shown), body=body,
                      notice=_withheld_said(withheld) + ("The title was replaced: it held a private value split by "
                                                          "formatting. " if title_out and title_c else "")
                      + _rule(path, why, word, include_log_excerpt, any(c.notice for c in calls)))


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


def _withheld_said(heads: Sequence[str]) -> str:
    """The notice's opening when the backstop withheld a section for a known value: which, and what to do."""
    if not heads:
        return ""
    names = ", ".join(f"'{h}'" for h in heads)
    return (f"WITHHELD from the draft: {names} — rendered on GitHub, it would have shown a private value the "
            "scrub could not see, split by formatting (emphasis, a tag, a link). Rewrite that field in plain words "
            "without the value and call report_issue again before showing the user. ")


def _recent_lines(lines: Sequence[str]) -> str:
    if not lines:
        return NO_CALLS
    return "\n".join([CALLS_INTRO, *lines])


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
        return NO_NOTICES
    return EXCERPT_INTRO + "\n\n```text\n" + "\n".join(reversed(kept)) + "\n```"


def _footer(shown: Counter[str]) -> str:
    found = said(shown)
    what = (f"it replaced {found}" if found else "it found nothing to replace")
    return (f"_Drafted with hpc-bridge's `report_issue` tool. hpc-bridge scrubbed this report before anyone saw it: "
            f"{what}. It replaces {_listed(list(KINDS.values()))} with placeholders such as `<user>`._")


def _listed(words: list[str]) -> str:
    return ", ".join(words[:-1]) + f" and {words[-1]}" if len(words) > 1 else "".join(words)


def _rule(path: Path | None, why: str, word: str, excerpt: bool, notices: bool) -> str:
    """The answer's notice: what the agent does with the draft. The user sees it before anything leaves the machine."""
    if excerpt:
        ask = ""
    elif notices:
        ask = (" Ask the user whether to include the scrubbed log excerpt (hpc-bridge's last notices); on a yes, call "
               "report_issue again with include_log_excerpt=true and show that draft.")
    else:
        ask = " No notices are recorded, so there is no log excerpt to offer."
    body = shlex.quote(str(path)) if path else f"- <<'{word}'"
    stdin = ("" if path else
             f" No body file was written: {why}. Pass the body on standard input through a QUOTED here-document, so "
             f"the shell expands nothing in it: create_command, then the body's lines, then a line `{word}`.")
    return (
        "Nothing was posted. Never post without the user's explicit yes. Show the user the whole draft first, title "
        "and body; the user reviews all of it before anything is searched or posted." + ask + " Then, before "
        "posting, search for duplicates: run search_command (its terms are only hpc-bridge's own words, tool names and "
        "states, nothing of the draft); if an issue already covers this, offer to add to it instead (`gh issue "
        f"comment <number> --repo {REPO} --body-file {body}`). Post with create_command (or the comment) only on the "
        "user's explicit yes to the draft they saw. If gh is missing or not signed in (`gh auth status`), give the "
        f"user the title and body to post at {NEW_ISSUE_URL}." + stdin)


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
    words = set(re.findall(r"[A-Za-z_][A-Za-z0-9_]{0,63}", text))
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
