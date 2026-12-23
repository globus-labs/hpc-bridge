"""The row engine: one row of a batch as one task, shared by batch phase 1 (`batch`) and campaign pools (`pool`).

- **The template** (`validate`, `substitute`, `row_values`). `{name}` is replaced by a REFERENCE to an environment
  variable holding the row's value (`"$HPCB_F_name"`), never by the value: where it is a bare word of an ordinary
  command, the value is one word of data, whatever it holds. The template itself is the agent's own code, as a
  run_shell command is. A short lint (`_lint`) refuses the obvious mistakes: a placeholder inside quotes or a
  here-document, in arithmetic, `[[ ]]`, `${…}`, an array subscript or assignment, backticks, as a shell's or an
  interpreter's code (`bash -c`, `python3 -Ic`, `perl -ne`…), or in a command that evaluates its arguments (`eval`,
  `source`, `declare`…). It is not a security boundary: a template can still hand a value to code where no lint can
  see (`echo {x} > s.sh; bash s.sh`, `echo {x} | sh`).
- **The wrapper** around each task (`task_script`) works in the batch's own directory, `<results_dir>/<batch id>/`:
  it checks free space, then claims `tasks/<i>/attempt-<n>/` with an atomic mkdir (only an existing attempt is a
  duplicate — a retried POST that ran twice exits early; any other failure fails the row with its cause), caps each
  stream at the source, runs the command in its own process group under its own timeout (rc 124) and a watch for the
  batch's `CANCELLED` marker (rc 143: an abort), ends what is left of that group when the command exits, and prints ONE
  small `HPCB_RESULT {json}` line — the output stays in files, never in the result (no 10 MB limit). Its bash is
  `row_wrapper.sh`, package data beside this module, read on first use (`wrapper_code`).
- **The result** (`parse_result`, `TaskReport`): that line, parsed.
- **A task of several rows** (`chunk_script`, `parse_chunk`; a campaign's): each under its own wrapper, in order, none
  started once the task is CHUNK_SPAN_S old, so a task runs at most `chunk_bound_s`.
- **Results by REST** (`collect_rest`, `group_tasks`, `shell_fields`): a task's result read by its id, and the tasks
  of a task group, for a server that holds no future for them.
"""
from __future__ import annotations

import asyncio
import base64
import functools
import gzip
import json
import math
import re
import secrets
import shlex
import sys
from dataclasses import dataclass, field
from importlib import resources
from typing import Any

from . import envs as env_mod
from . import session_shell

OUTPUT_CAP_BYTES = 1_000_000          # per stream, at the source
TAIL_BYTES = 4096                      # stdout's tail in the result
STDERR_TAIL_BYTES = 1024
MIN_FREE_MB = 256                      # a row whose results dir has less free space than this is not run (no_space)
MAX_ROWS = 10_000
MAX_COMMAND = 64 * 1024
KILL_GRACE_S = 5
READER_GRACE_S = 2                     # after the leftover group is killed: the stream readers' time to reach EOF
WATCH_POLL_S = 1                       # the wrapper's watcher: how often it looks at the clock and the marker
# …and, for a row with a memory limit (the Anvil live test, F2), every WATCH_FAST_S while it is young (its first
# WATCH_YOUNG looks: 2 s) or while it grew, since the last look, by a WATCH_GROW_SHARE-th of its limit a second or more
WATCH_FAST_S = 0.2
WATCH_YOUNG = 10
WATCH_GROW_SHARE = 10
# The full look reads the states of at most this many threads of each process of a row (review round 1: a row of
# thousands of threads), and the runnable counts reach the results directory every this many looks and at the end
WATCH_THREAD_CAP = 256
WATCH_FLUSH_LOOKS = 30
# The most seconds one row may run (run_batch's and a campaign's task_walltime_s): about 116 days, past any block's
# walltime. The wrapper's kill time is a whole number of seconds in its script: 1e300 is none (review round 1).
MAX_TASK_WALLTIME_S = 10_000_000
TASK_WALLTIME_WORDS = (f"a finite number of seconds, more than 0 and at most {MAX_TASK_WALLTIME_S} (about 116 days): "
                       "the most one row may run")
# The longest the wrapper holds its worker past task_walltime_s, by its own arithmetic: the watcher sees the deadline
# within one poll, TERMs the group and waits the kill grace before KILL; the cleanup then waits the kill grace again,
# KILLs, and gives the stream readers the reader grace twice (review round 2: 7 s had been assumed, 14 s measured).
WRAPPER_TAIL_S = WATCH_POLL_S + 2 * KILL_GRACE_S + 2 * READER_GRACE_S
MARGIN_S = 30.0                        # a row is admitted only with task_walltime_s + this left on its block
RESULT_MARK = "HPCB_RESULT"
CANCEL_MARKER = "CANCELLED"
# The wrapper's own exit codes — ONE table. `why` in the result is the primary signal; a code is chosen out of 124–128
# and 137 (timeout's, the shells' and the signals') except where it mirrors exactly what those mean:
#   75  NO_SPACE_RC   too little free space in the results directory, before the claim (EX_TEMPFAIL); nothing ran —
#                     also a TMPDIR that cannot hold the row's output pipes (`why: tmpdir`)
#   76  NO_SLOT_RC    no free slot (CPUs / GPUs) on the node within the claim wait (batch row sizing); nothing ran
#   77  LOCK_DIR_RC   the node's slot lock directory is not this user's own (`why: lock_dir`, EX_NOPERM); nothing ran
#   86  (session_shell.WRONG_BLOCK_EXIT) the wrong-block guard: another block than the confirmed one; nothing ran
#   87  MEMORY_RC     killed at the row's memory (`why: memory`, batch row sizing)
#   124 TIMEOUT_RC    killed at task_walltime_s (`why: timeout`), as coreutils' timeout says it
#   143 CANCEL_RC     killed by cancel(abort) (`why: cancelled`): 128 + SIGTERM
CANCEL_RC = 143
TIMEOUT_RC = 124
NO_SPACE_RC = 75
NO_SLOT_RC = 76
LOCK_DIR_RC = 77
MEMORY_RC = 87
CHUNK_SPAN_S = 60.0            # a task of several rows starts none once it is this old
CLAIM_WAIT_S = 60                      # how long a row waits for a free slot on its node before it gives way

# `{name}` — never `${name}`, which is the shell's own parameter expansion
_FIELD = re.compile(r"(?<!\$)\{([A-Za-z_][A-Za-z0-9_]*)\}")
FIELD_VAR = "HPCB_F_"   # a row's value `name` reaches its command as the environment variable HPCB_F_<name>
_IDENT = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,63}$")
# A results directory hpc-bridge puts in the wrapper's header: plain path characters, optionally under $HOME, ${HOME}
# or ~.
RESULTS_DIR_RE = re.compile(r"^(\$HOME/|\$\{HOME\}/|~/|/)[A-Za-z0-9_./+-]{0,400}$")


class BatchRefusal(ValueError):
    """run_batch's arguments cannot make a batch (the reason is the refusal's text)."""


# ---- the template ----------------------------------------------------------------------------------------------------

def _text(v: Any) -> str:
    if isinstance(v, bool):
        return "true" if v else "false"
    if isinstance(v, dict | list):
        return json.dumps(v)
    return str(v)


def row_fields(row: Any, index: int) -> dict[str, Any]:
    """The names a row binds: a dict row's own keys, a scalar row as `row`; and `index` (unless the row names it)."""
    fields = {str(k): v for k, v in row.items()} if isinstance(row, dict) else {"row": row}
    fields.setdefault("index", index)
    return fields


# ---- the template lint: the obvious mistakes, never a guarantee ------------------------------------------------------
# A placeholder becomes `"$HPCB_F_name"`, which is data where it is a bare word of an ordinary command. `_lint` reads
# the template's quoting and nesting the way bash does, and refuses a placeholder where that reference would not be a
# bare word (quotes, here-documents: bash would read the inserted quotes as closing its own), where bash evaluates
# what it holds (arithmetic, `[[ ]]`, `${…}`, array subscripts and assignments, backticks), and in a short deny-list of
# code slots (`_code_slot`). The command is the agent's own code: the lint is not a security boundary (module doc).

_SHELLS = frozenset({"sh", "bash", "zsh", "dash", "ksh", "mksh", "ash", "csh", "tcsh", "fish", "busybox", "su"})
_SHELL_CODE_FLAG = re.compile(r"-[A-Za-z]*c[A-Za-z]*")             # bash -c, -lc, -xc …: the next operand is code
# An interpreter (by its name's start: python3.12, perl5.36) and the flags whose next operand is its program
_INTERP_CODE_FLAGS: tuple[tuple[tuple[str, ...], re.Pattern[str]], ...] = (
    (("python", "pypy"), re.compile(r"-[A-Za-z]*c")),                  # -c, -Ic, -Sc
    (("perl", "ruby"), re.compile(r"-[A-Za-z]*[eE]")),                 # -e, -E, -ne, -le, -pe
    (("node", "deno", "bun"), re.compile(r"-e|-p|--eval|--print")),
    (("Rscript", "julia", "lua", "osascript"), re.compile(r"-e|--eval")),
    (("php",), re.compile(r"-r")),
    (("pwsh", "powershell"), re.compile(r"(?i)-c|-command")))
# An interpreter's options that take the NEXT word as their argument (`bash -o pipefail -c …`, `python3 -W ignore -c …`,
# `perl -I lib -e …`): that word is still the interpreter's own. Any other word that is no option — its script, `-m`'s
# module, `--` — ends the interpreter's options, and a code flag after it is the script's (`python train.py -c {x}`).
_OPTION_ARGS = frozenset({"-o", "+o", "-O", "+O", "-W", "-X", "-I", "-r", "--require"})
# Commands that run their arguments as shell code, or read a variable name (whose subscript bash evaluates) or
# arithmetic from them
_EVALUATES = frozenset({"eval", "source", ".", "trap", "let", "declare", "typeset", "local", "readonly", "export",
                        "unset", "read", "mapfile", "readarray"})
# ...of which these declare variables: an assignment argument's VALUE is data (`export N={x}`, as a bare `N={x}` is),
# unless an option makes it an array (-a, -A), an integer (-i) or a name reference (-n), which bash evaluates
_DECLARES = frozenset({"export", "readonly", "declare", "typeset", "local"})
_RESERVED = frozenset({"if", "then", "elif", "else", "while", "until", "do", "!", "{", "time"})
_ASSIGN = re.compile(r"[A-Za-z_][A-Za-z0-9_]*\+?=")
_NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
# an integer variable declared anywhere in the template: an assignment to it is arithmetic (`declare -i n; n={x}`)
_INT_DECL = re.compile(r"\b(?:declare|typeset|local)\s+(?:[-+]\w+\s+)*-\w*i")
_HEREDOC = re.compile(r"<<(-?)[ \t]*([^\s;&|()<>]*)")   # `<<` or `<<-` (tabs stripped) and its delimiter word
_ARITH = "inside arithmetic, which bash evaluates (a value there can run code)"
_CLOSER = {"sq": "'", "ansi": "'", "bt": "`", "dq": '"', "cmdsub": ")", "arith": "))", "arith2": "]", "param": "}",
           "cond": "]]", "sub": "]", "array": ")"}
_NESTS = {"cmdsub": "()", "arith": "()", "arith2": "[]", "param": "{}", "sub": "[]", "array": "()"}


def _bare(word: str) -> str:
    w = word.replace("'", "").replace('"', "").replace("\\", "")
    return w.rsplit("/", 1)[-1]


def _own_options(words: list[str]) -> bool:
    """`words` — after an interpreter, before a flag — are all the interpreter's own options (or an argument of one,
    `_OPTION_ARGS`). A word that is no option (its script, a module, `--`) ends them."""
    arg = False
    for w in words:
        if arg:
            arg = False
        elif w.startswith(("-", "+")) and w not in ("-", "--"):
            arg = w in _OPTION_ARGS
        else:
            return False
    return True


def _code_slot(words: list[str], word: str, ints: bool) -> str | None:
    """Why a placeholder in `word` (the word's text so far), after `words` (its simple command's words before it),
    stands in an obvious code slot — the deny-list — or None. `ints`: the template declares an integer variable."""
    at = next((j for j, w in enumerate(words) if not _ASSIGN.match(w) and _bare(w) not in _RESERVED), None)
    cmd = _bare(words[at]) if at is not None else None
    opts = "".join(w for w in words[at + 1:] if w.startswith(("-", "+"))) if at is not None else ""
    if (cmd in _DECLARES and _ASSIGN.fullmatch(word) and not ints
            and not any(c in opts for c in "aAin")):
        return None   # an assignment's value: data, as a bare `N={x}` is
    if cmd in _EVALUATES:
        return f"in a `{cmd}` command, which reads its arguments as shell code, a variable name or arithmetic"
    if ints and _ASSIGN.match(word):
        return "in an assignment, and the command declares an integer variable (bash evaluates its value as arithmetic)"
    names = [_bare(w) for w in words]
    k = len(names)
    while k and names[k - 1].startswith("-"):
        k -= 1   # names[k:]: the options right before the placeholder's word, which is the operand they lead to

    def program(before: int, prefixes: tuple[str, ...] | None) -> int | None:
        """The interpreter a flag before `before` belongs to — a shell (`prefixes` None), else one whose name starts
        with a prefix: the last word naming one, with only its own options between (`_own_options`); else None (a
        script's own option, `python train.py -c`)."""
        p = next((j for j in range(before - 1, -1, -1)
                  if (names[j] in _SHELLS if prefixes is None else names[j].startswith(prefixes))), None)
        return p if p is not None and _own_options(names[p + 1:before]) else None

    for flag in names[k:]:
        if _SHELL_CODE_FLAG.fullmatch(flag) and (p := program(k, None)) is not None:
            return f"as the code a shell runs (`{names[p]} {flag}`)"
        for prefixes, pattern in _INTERP_CODE_FLAGS:
            if pattern.fullmatch(flag) and (p := program(k, prefixes)) is not None:
                return f"as the program `{names[p]} {flag}` runs"
    if word.startswith("-"):   # a code flag attached to the placeholder: `python3 -c{x}`, `node --eval={x}`
        flag = _bare(word).removesuffix("=")
        for prefixes, pattern in _INTERP_CODE_FLAGS:
            if pattern.fullmatch(flag) and (p := program(len(names), prefixes)) is not None:
                return f"as the program `{names[p]} {flag}` runs, attached to its flag"
    return None


def _redirect_before(t: str, i: int) -> str | None:
    """What a placeholder at `i` that starts a word is the target of: "descriptor" after `>&` or `<&`; "file" after any
    other `<` or `>` (`>`, `>>`, `2>`, `&>`, `<>`); else None — a here-document's `<<` and a here-string's `<<<` open no
    file."""
    j = i
    while j and t[j - 1] in " \t":
        j -= 1
    if t.endswith((">&", "<&"), 0, j):
        return "descriptor"
    if t.endswith(("<", ">"), 0, j) and not t.endswith("<<", 0, j):
        return "file"
    return None


@dataclass
class _Frame:
    kind: str                  # top | cmdsub (plain shell) | sq | dq | ansi | bt | arith | arith2 | param | cond | sub
    #                            | array
    danger: str | None = None  # why a placeholder anywhere inside is refused (the frames it opens inherit it)
    depth: int = 0             # its own brackets' nesting, for its closer
    words: list[str] = field(default_factory=list)   # plain shell: the current simple command's words so far
    wstart: int | None = None                        # …and where the word being read began


def _lint(t: str, use: set[str]) -> tuple[dict[int, str | None], str | None, set[str]]:
    """The template's placeholders (the names in `use`), read with bash's quoting and nesting: per placeholder start,
    None (substitute) or why it is refused — one this never reaches (escaped, in a comment) stays as written; why the
    whole template is refused (its quotes, brackets or here-documents do not close), or None; and the names substituted
    at a word's start with no `--` before them in their command (a value starting with `-` may be read as an
    option)."""
    ints = _INT_DECL.search(t) is not None
    stack = [_Frame("top")]
    decisions: dict[int, str | None] = {}
    exposed: set[str] = set()
    heredocs: list[tuple[str, bool]] = []   # opened on this line: (delimiter, `<<-` strips tabs)
    unsure: str | None = None
    i, n = 0, len(t)

    def push(kind: str, width: int, why: str | None = None) -> None:
        nonlocal i
        f = stack[-1]
        if f.kind in ("top", "cmdsub") and f.wstart is None:
            f.wstart = i
        stack.append(_Frame(kind, danger=f.danger or why))
        i += width

    def end_word(f: _Frame) -> None:
        nonlocal unsure
        if f.wstart is not None:
            w = t[f.wstart:i]
            # a redirection's file, or the descriptor number before one (`2>`), is no word of the command: `bash
            # &>/dev/null -c {x}` is still bash's own `-c`
            if _redirect_before(t, f.wstart) is None and not (w.isdigit() and t[i:i + 1] in ("<", ">")):
                f.words.append(w)
                # the reserved word `case` (a command's first word, not an argument: `grep -c case f`), whose patterns'
                # `)` would read as the `$(…)`'s end
                if f.kind == "cmdsub" and w == "case" and all(x in _RESERVED for x in f.words[:-1]):
                    unsure = "a `case` inside `$(…)`, whose patterns' `)` this lint cannot tell from the end"
            f.wstart = None

    while i < n:
        f, ch = stack[-1], t[i]
        plain = f.kind in ("top", "cmdsub")
        if ch == "{" and (m := _FIELD.match(t, i)) and m.group(1) in use:
            if f.kind in ("sq", "dq", "ansi"):
                decisions[i] = "quotes"
            elif f.danger is not None:
                decisions[i] = f.danger
            else:
                word = "" if f.wstart is None else t[f.wstart:i]
                redirect = None if word else _redirect_before(t, i)
                if redirect == "descriptor":
                    decisions[i] = "as the target of `>&` or `<&`, which bash reads as a descriptor (bash 3.2 ran one)"
                elif redirect == "file":
                    decisions[i] = None   # the file a redirection opens: data, whatever its command does with input
                else:
                    decisions[i] = _code_slot(f.words, word, ints)
                    if decisions[i] is None and not word and "--" not in map(_bare, f.words):
                        exposed.add(m.group(1))
                if f.wstart is None:
                    f.wstart = i
            i = m.end()
            continue
        if ch == "\\" and f.kind != "sq":   # an escaped character (before a newline: a line continuation)
            if plain and f.wstart is None and t[i + 1:i + 2] != "\n":
                f.wstart = i
            i += 2
            continue
        closer = _CLOSER.get(f.kind, "")
        if closer and f.depth == 0 and t.startswith(closer, i) and (f.kind != "cond" or t[i - 1] in " \t\n"):
            stack.pop()
            i += len(closer)
            continue
        if f.kind in ("sq", "ansi", "bt"):
            i += 1
            continue
        if f.kind != "dq" and (ch == "'" or t.startswith("$'", i)):
            push("ansi" if ch == "$" else "sq", 2 if ch == "$" else 1)
        elif f.kind != "dq" and ch == '"':
            push("dq", 1)
        elif ch == "`":
            push("bt", 1, "inside backticks (write $(…) instead)")
        elif t.startswith("$((", i):
            push("arith", 3, _ARITH)
        elif t.startswith("$(", i):
            push("cmdsub", 2)
        elif t.startswith("${", i):
            push("param", 2, "inside a `${…}` expansion, whose subscripts and offsets bash evaluates")
        elif t.startswith("$[", i):
            push("arith2", 2, _ARITH)
        elif not plain:   # inside quotes or brackets: only its own nesting counts
            if f.kind in _NESTS:
                f.depth += (ch == _NESTS[f.kind][0]) - (ch == _NESTS[f.kind][1])
            i += 1
        # ---- plain shell: words, commands, comments, here-documents
        elif ch == "(" and f.wstart is not None and _ASSIGN.fullmatch(t[f.wstart:i]):
            push("array", 1, "inside an array assignment, whose subscripts bash evaluates")
        elif ch == "[" and f.wstart is not None and _NAME.fullmatch(t[f.wstart:i]):
            push("sub", 1, "inside an array subscript, which bash evaluates")
        elif t.startswith("((", i):
            push("arith", 2, _ARITH)
        elif t.startswith("[[", i) and f.wstart is None and t[i + 2:i + 3] in ("", " ", "\t", "\n"):
            push("cond", 2, "inside a `[[ ]]` test, whose operands bash may evaluate as arithmetic")
        elif ch == "#" and f.wstart is None:   # a comment, to the end of its line
            eol = t.find("\n", i)
            i = n if eol < 0 else eol
        elif t.startswith("<<<", i):
            end_word(f)
            i += 3
        elif hd := _HEREDOC.match(t, i):
            end_word(f)
            if hd.group(2):
                heredocs.append((re.sub(r"['\"\\]", "", hd.group(2)), hd.group(1) == "-"))
            i = hd.end()
        elif ch == "\n":   # the command ends; the here-documents opened on its line follow
            end_word(f)
            f.words = []
            i += 1
            while heredocs and i < n:
                eol = t.find("\n", i)
                eol = n if eol < 0 else eol
                delim, strip = heredocs[0]
                if (t[i:eol].lstrip("\t") if strip else t[i:eol]) == delim:
                    heredocs.pop(0)
                else:
                    for mm in _FIELD.finditer(t, i, eol):
                        if mm.group(1) in use:
                            decisions[mm.start()] = "a here-document"
                i = eol + 1
        elif ch in " \t<>" or (ch == "&" and (t[i + 1:i + 2] == ">" or t[i - 1:i] in (">", "<", "|"))):
            end_word(f)   # a blank, or a redirection (`&>`, `>&`, `2>&1`, the `&` of `|&`): no new command
            i += 1
        elif ch in ";&|()":
            end_word(f)
            f.words = []
            f.depth += (ch == "(") - (ch == ")")
            i += 1
        else:
            if f.wstart is None:
                f.wstart = i
            i += 1
    whole = unsure
    if len(stack) > 1 or heredocs:
        whole = "its quotes, brackets or here-documents do not close where this lint can tell"
    return decisions, whole, exposed


def _refusal_text(name: str, why: str) -> str:
    v = f"{FIELD_VAR}{name}"
    if why in ("quotes", "a here-document"):
        return (f"the command has {{{name}}} inside {why}: write it bare — e.g. `wc -l {{{name}}}`, not "
                f"`wc -l \"{{{name}}}\"` — each row's value reaches the command as ONE word, already quoted (it is the "
                f"environment variable {v}). For an inner program, give it the value as data: a here-document with a "
                f"QUOTED delimiter that reads it from the environment (`python3 - <<'EOF'` … `os.environ[\"{v}\"]`; "
                f"`bash <<'EOF'` … `\"${v}\"`), or as an argument (`bash -c '… \"$1\" …' _ {{{name}}}`). Never hand a "
                "value to eval, sh -c or an interpreter as code.")
    return (f"the command has {{{name}}} {why}: a row's value must stay data. Write it as a bare word of an ordinary "
            f"command; for an inner program pass it as an argument (`bash -c '… \"$1\" …' _ {{{name}}}`), write it to "
            f"a file and pass the file, or read {v} from the environment there (a here-document with a quoted "
            "delimiter). Never hand a value to eval, sh -c, an interpreter's stdin or a wrapper's options as code.")


def substitute(template: str, row: Any, index: int, names: set[str] | None = None) -> str:
    """The template with this row's fields in: `{name}` for each name the batch's rows define (`names`; default: this
    row's own) becomes `"$HPCB_F_name"`, a reference to the environment variable the wrapper sets to the value
    (`row_values`, `task_script(fields=…)`) — the value itself never enters the command's text. Refused (BatchRefusal,
    saying how to write it) where `_lint` finds an obvious mistake; the template is the agent's own code, and the lint
    no security boundary. Escaped (`\\{x}`) or commented placeholders and any other brace text stay as written
    (`${HOME}`, `awk '{print $1}'`). The result is plain shell, which reaches bash as written: GlobusRunner.submit
    sends it as the shell function's argument, never through a format string."""
    fields = row_fields(row, index)
    use = set(fields) if names is None else names
    decisions, whole, _exposed = _lint(template, use)
    if whole is not None:
        raise BatchRefusal(f"the command cannot be read: {whole}. Never hand a row's value to eval, sh -c or an "
                           "interpreter as code; pass it as a bare word, an argument, or read from the environment in "
                           "a here-document with a quoted delimiter.")

    def one(m: re.Match[str]) -> str:
        name = m.group(1)
        if name not in use:
            return m.group(0)
        d = decisions.get(m.start(), "keep")
        if d == "keep":
            return m.group(0)
        if d is not None:
            raise BatchRefusal(_refusal_text(name, d))
        if name not in fields:
            raise BatchRefusal(f"row {index} has no field {name!r}, which the command uses")
        return f'"${FIELD_VAR}{name}"'

    return _FIELD.sub(one, template)


def dash_rows(template: str, rows: list[Any], names: set[str]) -> list[int]:
    """The rows whose value for a placeholder that starts a word (with no `--` before it in its command) begins with
    `-`: a command may read it as an option. run_batch warns of them (a negative number as an option's argument is
    legitimate, so it never refuses)."""
    _d, _w, exposed = _lint(template, names)
    if not exposed:
        return []
    return [i for i, r in enumerate(rows)
            if any(_text(v).startswith("-") for k, v in row_fields(r, i).items() if k in exposed)]


def row_values(row: Any, index: int, names: set[str]) -> dict[str, str]:
    """The values this row's task gets as HPCB_F_<name> (the names its batch's command uses)."""
    fields = row_fields(row, index)
    return {k: _text(fields[k]) for k in sorted(names) if k in fields}


def _field_exports(fields: dict[str, str] | None) -> str:
    """The shell lines that set HPCB_F_<name> to each value, carried base64-encoded (a value is data: no character of
    it is ever read as shell), its trailing newlines kept."""
    lines = []
    for name, value in sorted((fields or {}).items()):
        if not _IDENT.match(name):
            raise ValueError(f"invalid field name {name!r}")
        v = f"{FIELD_VAR}{name}"
        b64 = base64.b64encode(value.encode()).decode()
        lines.append(f"{v}=\"$(printf %s '{b64}' | base64 --decode; printf x)\"; {v}=\"${{{v}%x}}\"; export {v}")
    return "\n  ".join(lines)


def validate(command: Any, rows: Any, task_walltime_s: Any) -> tuple[str, list[Any], float, set[str]]:
    """The arguments of a new batch, checked: (command, rows, task_walltime_s, the field names substituted)."""
    if not isinstance(command, str) or not command.strip():
        raise BatchRefusal("command is required: the shell command each row runs, with {name} for the row's fields")
    if len(command) > MAX_COMMAND:
        raise BatchRefusal(f"command is {len(command):,} characters; at most {MAX_COMMAND:,}")
    if not isinstance(rows, list) or not rows:
        raise BatchRefusal("rows is required: a non-empty list of objects (or of plain values, bound as {row})")
    if len(rows) > MAX_ROWS:
        raise BatchRefusal(f"{len(rows):,} rows; at most {MAX_ROWS:,} in one batch")
    names: set[str] = {"index"}
    for i, r in enumerate(rows):
        if isinstance(r, dict):
            for k, v in r.items():
                if not isinstance(k, str) or not _IDENT.match(k):
                    raise BatchRefusal(f"row {i}: field name {k!r} is not an identifier ([A-Za-z_][A-Za-z0-9_]*)")
                if not isinstance(v, str | int | float | bool) and v is not None:
                    raise BatchRefusal(f"row {i}: field {k!r} must be a string, a number or a boolean")
                if "\x00" in _text(v):
                    raise BatchRefusal(f"row {i}: field {k!r} holds a NUL character, which no shell variable can")
            names |= set(r)
        elif isinstance(r, str | int | float | bool):
            if "\x00" in _text(r):
                raise BatchRefusal(f"row {i} holds a NUL character, which no shell variable can")
            names.add("row")
        else:
            raise BatchRefusal(f"row {i} is {type(r).__name__}: a row is an object or a plain value")
    try:
        wall = float(task_walltime_s)
    except (TypeError, ValueError):
        raise BatchRefusal("task_walltime_s is required: the most seconds one row may run") from None
    if not math.isfinite(wall) or not 0 < wall <= MAX_TASK_WALLTIME_S:   # inf: no row's kill would ever come
        raise BatchRefusal(f"task_walltime_s {task_walltime_s!r} is not allowed: {TASK_WALLTIME_WORDS}")
    for i, r in enumerate(rows):
        substitute(command, r, i, names)   # a field some rows lack is refused here, before anything is recorded
    return command, rows, wall, names


def quoted_dir(path: str) -> str:
    """A results directory as a shell word: `$HOME/…` / `~/…` expand on the worker, the rest is quoted."""
    for prefix in ("$HOME/", "${HOME}/", "~/"):
        if path.startswith(prefix):
            return '"$HOME"' + shlex.quote("/" + path[len(prefix):])
    return shlex.quote(path)


def batch_dir(results_dir: str, batch_id: str) -> str:
    """The batch's own directory under its results_dir: every attempt, and its CANCELLED marker, live there — so two
    batches that share a results_dir never read each other's claims or markers."""
    return f"{results_dir.rstrip('/')}/{batch_id}"


def under_home(path: str) -> bool:
    return path.startswith(("$HOME", "${HOME}", "~/")) or bool(re.match(r"^/(home|Users|global/homes)/", path))


def admit_ok(remaining_s: float | None, task_walltime_s: float, margin_s: float = MARGIN_S) -> bool:
    """The admission gate: the block's remaining walltime is known and covers the task plus the margin."""
    return remaining_s is not None and remaining_s >= task_walltime_s + margin_s


# ---- the wrapper -----------------------------------------------------------------------------------------------------

WRAPPER_FILE = "row_wrapper.sh"   # the wrapper's bash, shipped beside this module (package data)


def read_wrapper(package: str = __package__ or "hpc_bridge", name: str = WRAPPER_FILE) -> str:
    """The wrapper's text, from the installed package (`wrapper_code` reads it once)."""
    res = resources.files(package).joinpath(name)
    try:
        return res.read_text(encoding="utf-8")
    except OSError as exc:
        raise RuntimeError(f"hpc-bridge: the batch row wrapper {res} could not be read ({exc}): the install is "
                           "incomplete — reinstall hpc-bridge") from exc


def without_comment_lines(text: str) -> str:
    """`text` less its whole-line comments: they are for the file's reader, and every row sends its script (and its
    result echoes it back), so they would cross the network twice a row. bash parses the rest as the same script
    (tests/test_row_wrapper.py compares the two with bash's own `declare -f`)."""
    return "".join(line for line in text.splitlines(keepends=True) if not line.lstrip().startswith("#"))


@functools.cache
def wrapper_code() -> str:
    """The code every row sends after its header: the wrapper's file less its comment lines. Read on first use and
    kept, so every row this process sends runs the same text, never a file changed under it (an edit takes effect
    with the server's restart). Not at import: a missing file must not take the server's other tools down with it.
    It raises read_wrapper's RuntimeError, naming the cause, before any row is reserved (`work_queue.run_batch` refuses
    with it; the admits read it first)."""
    return without_comment_lines(read_wrapper(name=WRAPPER_FILE))


@dataclass(frozen=True)
class Slot:
    """What one row holds of its block (batch row sizing): `cores` CPUs claimed from `cpu_ids` (the block's measured
    CPUs, SMT siblings adjacent), `gpus` of `gpu_ids` (made visible through `gpu_kind`'s variable), killed past
    `memory_mb`; `pin` runs it under taskset on its CPUs; `claim_wait_s` how long it waits for a free slot."""

    cores: int
    cpu_ids: tuple[int, ...]
    gpus: int = 0
    gpu_ids: tuple[str, ...] = ()
    gpu_kind: str | None = None
    memory_mb: int | None = None
    pin: bool = True
    claim_wait_s: int = CLAIM_WAIT_S
    token: str = ""   # the block's slot token (Ledger.slot_token): in the node lock directory's name, unguessable


# The variables that pick a row's GPUs, by the block's GPU kind; a kind not known gets them all (the runtime is unknown:
# each reads its own).
_GPU_VARS = {"cuda": ("CUDA_VISIBLE_DEVICES",), "rocm": ("ROCR_VISIBLE_DEVICES", "HIP_VISIBLE_DEVICES"),
             "ze": ("ZE_AFFINITY_MASK",),
             None: ("CUDA_VISIBLE_DEVICES", "ROCR_VISIBLE_DEVICES", "HIP_VISIBLE_DEVICES", "ZE_AFFINITY_MASK",
                    "GPU_DEVICE_ORDINAL")}
# The kinds whose runtime documents an EMPTY value as "no device": only there does a 0-GPU row get every GPU hidden.
# Elsewhere it is not restricted, and status says so (`gpu_note`).
GPU_HIDE_KINDS = frozenset({"cuda"})


def _gpu_env(slot: Slot) -> str:
    """The row's GPU visibility, run in its environment after the session's: its own GPUs only, by the block's GPU kind;
    on a GPU block a CPU row sees none where the kind documents an empty value as "no device", else it is left as is."""
    kind = slot.gpu_kind if slot.gpu_kind in _GPU_VARS else None
    if slot.gpu_ids and slot.gpus > 0:
        return "export " + " ".join(f'{v}="$__hb_gids"' for v in _GPU_VARS[kind])
    if slot.gpu_ids and kind in GPU_HIDE_KINDS:   # a CPU row on a GPU block: none of its GPUs
        return "export " + " ".join(f'{v}=""' for v in _GPU_VARS[kind])
    return ""


def task_script(command: str, *, results_dir: str, index: int, attempt: int, task_walltime_s: float,
                session: session_shell.Session | None = None, cap_bytes: int = OUTPUT_CAP_BYTES,
                guard: session_shell.Guard | None = None, min_free_mb: int = MIN_FREE_MB,
                fields: dict[str, str] | None = None, slot: Slot | None = None, env_sh: str | None = None,
                env_nonce: str | None = None) -> str:
    """The script one batch task runs on the worker (see the module doc). `results_dir`: the batch's OWN directory
    (`batch_dir`). `session`: the cwd/env it replays READ-ONLY (never written back). `guard`: the wrong-block guard,
    refusing (exit 86) before anything is claimed. `fields`: the row's values, set as HPCB_F_<name> after the session's
    env (`row_values`). `slot` (batch row sizing): the CPUs, GPUs and memory the row holds — claimed on the node,
    pinned, its libraries sized, killed past its memory; None: an unsized row (a worker, nothing claimed). `env_sh`
    (block environments: envs.activation_sh): the batch's env, activated after the session's env and BEFORE the slot's
    (a module's own OMP_NUM_THREADS cannot widen the row); a refusal there ends the row before its command, with its
    `.env_refused` mark (`ran: false`) — believed only when it carries `env_nonce`, the activation's own (review N12;
    read from `env_sh` when not given)."""
    replay = ""
    if session is not None:
        sd = session.quoted_state_dir()
        replay = (f'__hb_cwd=$(cat {sd}/.cwd 2>/dev/null); [ -n "$__hb_cwd" ] && cd "$__hb_cwd"; '
                  f"[ -f {sd}/.env ] && . {sd}/.env")
    if env_sh and env_nonce is None and (m := re.search(env_mod.REFUSED + r" ([0-9a-f]{16,64}) ", env_sh)):
        env_nonce = m.group(1)
    values: dict[str, object] = {
        "INDEX": int(index), "ATTEMPT": int(attempt), "WALLTIME": max(1, round(task_walltime_s)),
        "MIN_FREE_KB": int(min_free_mb) * 1024, "CAP_BYTES": int(cap_bytes), "TAIL_BYTES": TAIL_BYTES,
        "STDERR_TAIL_BYTES": STDERR_TAIL_BYTES, "MARK": RESULT_MARK, "CANCEL_MARKER": CANCEL_MARKER,
        "CANCEL_RC": CANCEL_RC, "TIMEOUT_RC": TIMEOUT_RC, "NO_SPACE_RC": NO_SPACE_RC, "NO_SLOT_RC": NO_SLOT_RC,
        "LOCK_DIR_RC": LOCK_DIR_RC, "MEMORY_RC": MEMORY_RC, "KILL_GRACE_S": KILL_GRACE_S,
        "READER_GRACE_S": READER_GRACE_S, "POLL_S": WATCH_POLL_S, "FAST_S": f"{WATCH_FAST_S:g}",
        "FAST_PER_S": max(1, round(1 / WATCH_FAST_S)), "YOUNG_LOOKS": WATCH_YOUNG, "THREAD_CAP": WATCH_THREAD_CAP,
        "FLUSH_LOOKS": WATCH_FLUSH_LOOKS, "TOKEN": secrets.token_hex(8), "REFUSED": env_mod.REFUSED,
        "ENV_NONCE": env_nonce if env_nonce and re.fullmatch(r"[0-9a-f]{16,64}", env_nonce) else "none",
        "COMMAND_B64": base64.b64encode(command.encode()).decode(),
        # an unsized row: nothing claimed, pinned or watched for memory
        "SLOT": "", "CORES": "", "GPUS": "", "CPU_IDS": "", "GPU_IDS": "", "CLAIM_WAIT_S": "", "SLOT_TOKEN": "",
        "PIN": "", "MEMORY_KB": "", "GROW_KB": 0, "GPU_SH": "",
        "SCRUB_SH": session_shell.ENDPOINT_VENV_SCRUB, "REMAINING_SH": session_shell.REMAINING_SH,
        "SESSION_SH": replay, "ENV_SH": env_sh.rstrip("\n") if env_sh else "", "FIELDS_SH": _field_exports(fields),
    }
    if slot is not None:
        memkb = int(slot.memory_mb) * 1024 if slot.memory_mb else 0
        gpu_ids = [str(g) for g in slot.gpu_ids if re.fullmatch(r"[A-Za-z0-9_.:-]{1,64}", str(g))]
        values.update({
            "SLOT": 1, "CORES": max(1, int(slot.cores)), "GPUS": max(0, int(slot.gpus)),
            "CPU_IDS": " ".join(str(int(i)) for i in slot.cpu_ids) or "0", "GPU_IDS": " ".join(gpu_ids) or ":",
            "CLAIM_WAIT_S": max(0, int(slot.claim_wait_s)),
            "SLOT_TOKEN": f"-{slot.token}" if re.fullmatch(r"[0-9a-f]{8,64}", slot.token) else "",
            "PIN": 1 if slot.pin else "", "MEMORY_KB": memkb or "",
            "GROW_KB": max(memkb // WATCH_GROW_SHARE, 16 * 1024) if memkb else 0, "GPU_SH": _gpu_env(slot),
        })
    # One assignment per value, each a shell-quoted word (the results directory is already one: `quoted_dir`, its
    # $HOME expanding on the worker); then the wrapper itself, unchanged.
    header = f"__hb_RD={quoted_dir(results_dir)}\n" + "".join(f"__hb_{name}={shlex.quote(str(value))}\n"
                                                             for name, value in values.items())
    return session_shell.guard_prefix(guard) + header + wrapper_code()


# ---- the result ------------------------------------------------------------------------------------------------------

@dataclass
class TaskReport:
    """One attempt's HPCB_RESULT line, parsed."""

    index: int
    attempt: int
    rc: int | None = None
    tail: str = ""
    stderr_tail: str = ""
    stdout_path: str | None = None
    stdout_bytes: int | None = None
    truncated: bool = False
    job: str | None = None
    host: str | None = None
    workers: int | None = None
    remaining_s: float | None = None
    started: float | None = None
    ended: float | None = None          # when the wrapper wrote this result (the worker's clock): remaining_s's "now"
    duplicate: bool = False
    cancelled: bool = False
    no_space: bool = False
    timed_out: bool = False
    error: str | None = None
    # batch row sizing: the attempt's own use and its slot
    why: str | None = None
    slot_busy: bool = False
    peak_rss_kb: int | None = None
    cpu_s: float | None = None
    wall_s: float | None = None
    nproc: int | None = None
    threads: int | None = None
    oom_kills: int | None = None
    cpus: str | None = None
    gpu_ids: str | None = None
    pinned: bool | None = None          # the row really ran under taskset on its CPUs; None: not said (unsized)
    # the looks that read its runnable threads (Linux), and how many saw more than its cores (sizing.oversubscribed)
    r_samples: int | None = None
    r_over: int | None = None
    srun: bool | None = None            # a look saw an `srun` of the row's own: a step it ran (F3)
    ran: bool | None = None             # False: the wrapper said the command never started (a refusal before it)
    env_refused: str | None = None      # block environments: the row's env refused it (its activation's own line)


def decode_b64(v: Any) -> str:
    try:
        return base64.b64decode(str(v or "")).decode(errors="replace")
    except (ValueError, TypeError):
        return ""


def _num(v: Any) -> float | None:
    if isinstance(v, bool):
        return None
    if isinstance(v, int | float):
        return float(v)
    try:
        return float(str(v))
    except (TypeError, ValueError):
        return None


def parse_result(stdout: str | None) -> TaskReport | None:
    """The attempt's report: the LAST `HPCB_RESULT {json}` line of its stdout, or None."""
    for line in reversed(str(stdout or "").splitlines()):
        if line.startswith(RESULT_MARK + " "):
            try:
                d = json.loads(line[len(RESULT_MARK) + 1:])
            except ValueError:
                return None
            if not isinstance(d, dict) or not isinstance(d.get("index"), int):
                return None
            rc = d.get("rc")
            workers = _num(d.get("workers"))
            return TaskReport(
                index=int(d["index"]), attempt=int(d.get("attempt") or 0), rc=int(rc) if isinstance(rc, int) else None,
                tail=decode_b64(d["tail_b64"]) if "tail_b64" in d else str(d.get("tail") or ""),
                stderr_tail=(decode_b64(d["stderr_tail_b64"]) if "stderr_tail_b64" in d
                             else str(d.get("stderr_tail") or "")),
                stdout_path=d.get("stdout_path"), stdout_bytes=int(d["stdout_bytes"])
                if isinstance(d.get("stdout_bytes"), int) else None, truncated=bool(d.get("truncated")),
                job=str(d["job"]) if d.get("job") else None, host=d.get("host") or None,
                workers=int(workers) if workers else None, remaining_s=_num(d.get("remaining_s")),
                started=_num(d.get("started")), ended=_num(d.get("ended")), duplicate=bool(d.get("duplicate")),
                cancelled=bool(d.get("cancelled")) or d.get("why") == "cancelled",
                no_space=bool(d.get("no_space")), timed_out=d.get("why") == "timeout",
                error=decode_b64(d["error_b64"]) if d.get("error_b64") else d.get("error"),
                why=str(d["why"]) if d.get("why") else None, slot_busy=bool(d.get("slot_busy")),
                peak_rss_kb=_whole(d.get("peak_rss_kb")), cpu_s=_num(d.get("cpu_s")), wall_s=_wall(d),
                nproc=_whole(d.get("nproc")), threads=_whole(d.get("threads")), oom_kills=_whole(d.get("oom_kills")),
                cpus=str(d["cpus"]) if d.get("cpus") else None, gpu_ids=str(d["gpu_ids"]) if d.get("gpu_ids") else None,
                pinned=d["pinned"] if isinstance(d.get("pinned"), bool) else None,
                r_samples=_whole(d.get("r_samples")), r_over=_whole(d.get("r_over")),
                srun=d["srun"] if isinstance(d.get("srun"), bool) else None,
                ran=d["ran"] if isinstance(d.get("ran"), bool) else None,
                env_refused=decode_b64(d["env_refused_b64"]).strip() or None if d.get("env_refused_b64") else None)
    return None


def _whole(v: Any) -> int | None:
    n = _num(v)
    return int(n) if n is not None else None


def _wall(d: dict[str, Any]) -> float | None:
    """The attempt's wall seconds: its own (sub-second where the worker's bash has EPOCHREALTIME), else end − start."""
    w = _num(d.get("wall_s"))
    if w is not None:
        return w
    a, b = _num(d.get("started")), _num(d.get("ended"))
    return b - a if a is not None and b is not None else None


# ---- a task of several rows ------------------------------------------------------------------------------------------

_DRIVER = r"""umask 077
echo "HPCB_CHUNK @@CHUNK@@"
__hc_d=$(mktemp -d "${TMPDIR:-/tmp}/hpcb-chunk-XXXXXX") || { echo "HPCB_CHUNK_FAILED no temporary directory"; exit 75; }
trap 'rm -rf "$__hc_d"' EXIT
if ! printf %s @@B64@@ | base64 --decode | gzip -dc > "$__hc_d/rows.sh"; then
  echo "HPCB_CHUNK_FAILED its rows could not be unpacked"; exit 75
fi
. "$__hc_d/rows.sh"
__hc_t0=$(date +%s)
__hc_k=0
for __hc_i in @@IDX@@; do
  if [ "$__hc_k" -gt 0 ]; then
    __hc_el=$(( $(date +%s) - __hc_t0 ))
    if awk -v e="$__hc_el" -v s=@@SPAN@@ 'BEGIN{exit !(e >= s)}' || [ -e @@RD@@/@@CANCEL@@ ]; then
      echo "HPCB_UNSTARTED $__hc_i"; __hc_k=$((__hc_k + 1)); continue
    fi
  fi
  if [ @@NEED@@ -gt 0 ]; then
    @@REMAINING@@
    case "$__hb_rem" in ""|*[!0-9-]*) __hb_rem="";; esac
    if [ -n "$__hb_rem" ] && [ "$__hb_rem" -lt @@NEED@@ ]; then
      echo "HPCB_UNSTARTED $__hc_i walltime $__hb_rem ${__hb_j:--}"; __hc_k=$((__hc_k + 1)); continue
    fi
  fi
  bash "$__hc_d/$__hc_k.sh"
  __hc_k=$((__hc_k + 1))
done
exit 0
"""


def chunk_script(command: str, rows: list[tuple[int, int, Any]], *, results_dir: str, batch_id: str,
                 task_walltime_s: float, span_s: float = CHUNK_SPAN_S, session: session_shell.Session | None = None,
                 names: set[str] | None = None, env_rec: dict[str, Any] | None = None, chunk: str = "-",
                 need_left_s: float = 0.0) -> str:
    """The script one campaign task runs: its rows (index, attempt, row), each under phase 1's own wrapper
    (`task_script`: its attempt claim, its own task_walltime_s, its output files, its HPCB_RESULT line), in
    order — the next one only while the task is younger than `span_s` and the batch has no CANCELLED marker;
    `HPCB_UNSTARTED <index>` for each row it never started (no attempt was claimed for it). The rows' wrappers travel
    gzipped (they are near-identical) and are unpacked into a private temporary directory. `results_dir` is the
    batch's base: its own directory is `batch_dir(results_dir, batch_id)`. Its first line names its `chunk`
    (the ledger's key for its rows): a restarted server finds a task it never recorded by it. `need_left_s` > 0 (a pool
    whose facility template renders no drain_period): no row starts while its block has less than that walltime left,
    read as every row's wrapper reads it (`session_shell.REMAINING_SH`) — `HPCB_UNSTARTED <index> walltime <s left>
    <job>`, the row back to the backlog unrun. An end that cannot be read starts the row (fix round 1: never bounce
    forever); its result says so (`remaining_s` unknown) and status names the block."""
    if not re.fullmatch(r"[-a-z0-9]{1,40}", chunk):
        raise ValueError(f"not a chunk key: {chunk!r}")
    rd = batch_dir(results_dir, batch_id)
    if names is None:
        names = {"index"}
        for _i, _a, r in rows:
            names |= set(r) if isinstance(r, dict) else {"row"}
    tag = secrets.token_hex(8)

    parts = []
    for k, (index, attempt, row) in enumerate(rows):
        env_sh = nonce = None
        if env_rec:
            nonce = env_mod.nonce_for(env_rec, batch_id, int(index), int(attempt))
            env_sh = env_mod.activation_sh(env_mod.activation_of(env_rec), nonce)
        w = task_script(substitute(command, row, int(index), names), results_dir=rd,
                                   index=int(index), attempt=int(attempt), task_walltime_s=float(task_walltime_s),
                                   session=session, fields=row_values(row, int(index), names),
                                   env_sh=env_sh, env_nonce=nonce)
        parts.append(f"cat > \"$__hc_d/{k}.sh\" <<'__HCEOF_{tag}'\n{w}\n__HCEOF_{tag}\n")
    blob = base64.b64encode(gzip.compress("".join(parts).encode(), mtime=0)).decode()
    span = f"{max(0.0, float(span_s)):g}"
    idx = " ".join(str(int(i)) for i, _a, _r in rows)
    return (_DRIVER.replace("@@B64@@", shlex.quote(blob)).replace("@@IDX@@", idx)
            .replace("@@SPAN@@", span).replace("@@RD@@", quoted_dir(rd))
            .replace("@@CANCEL@@", CANCEL_MARKER).replace("@@CHUNK@@", chunk)
            .replace("@@NEED@@", str(max(0, math.ceil(float(need_left_s)))))
            .replace("@@REMAINING@@", session_shell.REMAINING_SH))


def chunk_bound_s(task_walltime_s: float) -> float:
    """The most one task (a chunk) runs: its span, then one more row's task_walltime_s, and the wrapper's tail."""
    return float(task_walltime_s) + CHUNK_SPAN_S + WRAPPER_TAIL_S


@dataclass
class ChunkResult:
    reports: list[TaskReport] = field(default_factory=list)
    unstarted: list[int] = field(default_factory=list)
    late: list[int] = field(default_factory=list)          # unstarted: its block had too little walltime left
    late_left: int | None = None                           # ...that many seconds
    late_job: str | None = None                            # ...that block's job
    failed: str | None = None
    chunk: str | None = None


def parse_chunk(stdout: str | None) -> ChunkResult:
    """A chunk's output: every row's HPCB_RESULT, the rows it never started, and why it could not run at all."""
    out = ChunkResult()
    for line in str(stdout or "").splitlines():
        if line.startswith(RESULT_MARK + " "):
            rep = parse_result(line)
            if rep is not None:
                out.reports.append(rep)
        elif m := re.match(r"^HPCB_UNSTARTED (\d+)(?: walltime (-?\d+) (\S+))?\s*$", line):
            out.unstarted.append(int(m.group(1)))
            if m.group(2) is not None:
                out.late.append(int(m.group(1)))
                left = int(m.group(2))
                out.late_left = left if out.late_left is None else min(out.late_left, left)
                if re.fullmatch(r"[0-9]+(?:\[\d*\])?(?:\.[\w.-]+)?", m.group(3)):
                    out.late_job = m.group(3)
        elif line.startswith("HPCB_CHUNK_FAILED"):
            out.failed = line[len("HPCB_CHUNK_FAILED"):].strip() or "the chunk could not run"
        elif m2 := re.match(r"^HPCB_CHUNK ([-a-z0-9]{1,40})\s*$", line):
            out.chunk = m2.group(1)
    return out


# ---- results by REST -------------------------------------------------------------------------------------------------

@dataclass
class RestResult:
    state: str              # success | failed | pending
    result: Any = None
    error: str = ""
    completed_at: float | None = None   # the service's completion time (unix seconds), when it gives one


def collect_rest(client: Any, task_ids: list[str]) -> dict[str, RestResult]:
    """Results by REST with the raw `v2.get_task_batch` (Client.get_batch_result drops a failed task silently: S4):
    task id -> success (its deserialized result), failed (the exception text) or pending."""
    out: dict[str, RestResult] = {}
    if not task_ids:
        return out
    r = client._compute_web_client.v2.get_task_batch(list(task_ids))
    results = (r.get("results") if hasattr(r, "get") else r["results"]) or {}
    ser = getattr(client, "fx_serializer", None)
    for tid in task_ids:
        d = results.get(tid) or results.get(str(tid))
        if not isinstance(d, dict):
            out[tid] = RestResult("pending")
            continue
        status = str(d.get("status") or "").lower()
        done_at = _num(d.get("completion_t"))
        if "exception" in d or status == "failed":
            out[tid] = RestResult("failed", error=str(d.get("exception") or d.get("reason") or "failed"),
                                  completed_at=done_at)
        elif status == "success" and "result" in d:
            try:
                res = ser.deserialize(d["result"]) if ser is not None else d["result"]
            except Exception as exc:  # noqa: BLE001 - an unreadable result is a failed collection, not a crash
                out[tid] = RestResult("failed", error=f"the result could not be read: {exc}", completed_at=done_at)
                continue
            out[tid] = RestResult("success", result=res, completed_at=done_at)
        else:
            out[tid] = RestResult("pending")
    return out


def shell_fields(res: Any) -> tuple[int | None, str, str]:
    if isinstance(res, dict):
        return res.get("returncode"), str(res.get("stdout") or ""), str(res.get("stderr") or "")
    out, err = getattr(res, "stdout", "") or "", getattr(res, "stderr", "") or ""
    return getattr(res, "returncode", None), str(out), str(err)


async def group_tasks(client: Any, bid: str, groups: list[str]) -> list[str] | None:
    """Every task in the batch's task groups (each runner's), or None when one could not be read (try again later)."""
    ids: list[str] = []
    for tg in groups:
        try:
            r = await asyncio.to_thread(client._compute_web_client.v2.get_task_group, tg)
        except Exception as exc:  # noqa: BLE001 - try again next pass
            print(f"hpc-bridge: batch {bid}: task-group read failed ({exc})", file=sys.stderr)
            return None
        ids += [str(x.get("id")) for x in (r.get("tasks") or []) if x.get("id")]
    return ids
