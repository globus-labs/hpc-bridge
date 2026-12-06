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
  small `HPCB_RESULT {json}` line — the output stays in files, never in the result (no 10 MB limit).
- **The result** (`parse_result`, `TaskReport`): that line, parsed.
- **Results by REST** (`collect_rest`, `group_tasks`, `shell_fields`): a task's result read by its id, and the tasks
  of a task group, for a server that holds no future for them.
"""
from __future__ import annotations

import asyncio
import base64
import json
import re
import secrets
import shlex
import sys
from dataclasses import dataclass, field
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
# The longest the wrapper holds its worker past task_walltime_s, by its own arithmetic: the watcher sees the deadline
# within one poll, TERMs the group and waits the kill grace before KILL; the cleanup then waits the kill grace again,
# KILLs, and gives the stream readers the reader grace twice (review round 2: 7 s had been assumed, 14 s measured).
WRAPPER_TAIL_S = WATCH_POLL_S + 2 * KILL_GRACE_S + 2 * READER_GRACE_S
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
CLAIM_WAIT_S = 60                      # how long a row waits for a free slot on its node before it gives way

# `{name}` — never `${name}`, which is the shell's own parameter expansion
_FIELD = re.compile(r"(?<!\$)\{([A-Za-z_][A-Za-z0-9_]*)\}")
FIELD_VAR = "HPCB_F_"   # a row's value `name` reaches its command as the environment variable HPCB_F_<name>
_IDENT = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,63}$")
# A results directory hpc-bridge splices into the wrapper: plain path characters, optionally under $HOME / ${HOME} / ~.
RESULTS_DIR = re.compile(r"^(\$HOME/|\$\{HOME\}/|~/|/)[A-Za-z0-9_./+-]{0,400}$")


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
    if not wall > 0:
        raise BatchRefusal("task_walltime_s must be more than 0 seconds")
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


# ---- the wrapper -----------------------------------------------------------------------------------------------------

_WRAPPER = r"""umask 077
exec 3>&1 4>&2 2>/dev/null
@@SCRUB@@__hb_rd=@@RD@@
__hb_t="$__hb_rd/tasks/@@I@@"
__hb_a="$__hb_rd/tasks/@@I@@/attempt-@@N@@"
@@REMAINING@@
__hb_host=$(hostname 2>/dev/null)
__hb_out() {
  printf '@@MARK@@ {"index": @@I@@, "attempt": @@N@@, "job": "%s", "host": "%s", "workers": "%s"' \
    "$__hb_j" "$__hb_host" "${PARSL_WORKER_COUNT:-}" >&3
  printf ', "remaining_s": %s, "ended": %s%s}\n' "${__hb_rem:-null}" "${__hb_now:-$(date +%s)}" "$1" >&3
}
# `ended`: when `remaining_s` was read (REMAINING_SH's own `__hb_now`), never when the result is written — a row that
# waited for a slot in between would overstate the block's end by that wait
__hb_fail() {
  __hb_out ', "rc": 1, "error_b64": "'"$(printf %s "$1" | base64 | tr -d '\n')"'"'
  exit 0
}
# the node's TMPDIR cannot hold the row's pipes: it ran nothing — back to the backlog, the batch paused naming why
__hb_nopipe() {
  echo @@NRC@@ > "$__hb_a/rc"
  __hb_x=$(printf '%s; nothing ran' "$1" | base64 | tr -d '\n')
  __hb_out ', "rc": @@NRC@@, "why": "tmpdir", "ran": false, "error_b64": "'"$__hb_x"'"'
  exit 0
}
__hb_e=$(mkdir -p "$__hb_t" 2>&1) || __hb_fail "cannot create $__hb_t: $__hb_e"
__hb_free=$(df -Pk "$__hb_t" | awk 'NR==2{print $4}')
case "$__hb_free" in ''|*[!0-9]*) ;; *)
  if [ "$__hb_free" -lt @@MINKB@@ ]; then
    __hb_out ', "rc": @@NRC@@, "no_space": true, "free_kb": '"$__hb_free"; exit 0; fi;;
esac
if ! __hb_e=$(mkdir "$__hb_a" 2>&1); then
  [ -d "$__hb_a" ] && { __hb_out ', "duplicate": true'; exit 0; }
  __hb_fail "cannot claim $__hb_a: $__hb_e"
fi
exec 2>"$__hb_a/.wrapper.err"   # the wrapper's own stderr, from its claim on: quoted when a result says nothing
if [ -e "$__hb_rd/@@CANCEL@@" ]; then
  echo @@CRC@@ > "$__hb_a/rc"; __hb_out ', "rc": @@CRC@@, "cancelled": true, "ran": false'; exit 0
fi
__hb_cpus=""; __hb_gids=""; __hb_lk=""; __hb_fd=20
@@CLAIM@@
__hb_oomc() {
  [ -r /sys/fs/cgroup/cgroup.controllers ] || return 0
  __hb_om=0; __hb_op=$(awk -F: '$1 == "0" {print $3}' /proc/self/cgroup 2>/dev/null)
  while [ -n "$__hb_op" ] && [ "$__hb_op" != / ]; do
    __hb_ov=$(awk '$1 == "oom_kill" {print $2}' "/sys/fs/cgroup$__hb_op/memory.events" 2>/dev/null)
    case "$__hb_ov" in ''|*[!0-9]*) ;; *) [ "$__hb_ov" -gt "$__hb_om" ] && __hb_om=$__hb_ov;; esac
    __hb_op=${__hb_op%/*}
  done
  echo "$__hb_om"
}
__hb_o0=$(__hb_oomc)
__hb_tok=@@TOKEN@@
__hb_nl=""; ps -o nlwp= -p $$ >/dev/null 2>&1 && __hb_nl="-o nlwp="   # procps tells threads; BSD ps does not
__hb_ps=""; ps -o pid= -p $$ >/dev/null 2>&1 && __hb_ps=1               # a node with no ps: /proc (`__hb_members`)
# The row's processes, one "pid kB threads comm" line each: its process group, every descendant of its shell (a child
# that left the group — coreutils `timeout`, setsid — included) and, on Linux, every process of this user carrying the
# row's token in its environment (one that was reparented). One `ps` snapshot.
__hb_members() {
  __hb_tp=""
  [ -d /proc/self ] && __hb_tp=$(grep -l -s -a -F "HPCB_ROW_TOKEN=$__hb_tok" /proc/[0-9]*/environ 2>/dev/null \
    | sed 's#^/proc/\([0-9][0-9]*\)/environ$#\1#' | tr '\n' ' ')
  if [ -n "$__hb_ps" ]; then
    ps -A -o pid= -o ppid= -o pgid= -o rss= $__hb_nl -o comm= 2>/dev/null \
      | awk -v g="$__hb_c" -v tp="$__hb_tp" -v nl="${__hb_nl:+1}" '
        BEGIN { n = split(tp, a, " "); for (i = 1; i <= n; i++) tok[a[i]] = 1 }
        $1 ~ /^[0-9]+$/ { k++; pid[k] = $1; pp[k] = $2; th[k] = (nl ? $5 : 0); cm[k] = (nl ? $6 : $5); rs[k] = $4
          if ($1 == g || $3 == g || ($1 in tok)) mem[$1] = 1 }
        END {
          do { more = 0
            for (i = 1; i <= k; i++) if (!(pid[i] in mem) && (pp[i] in mem)) { mem[pid[i]] = 1; more = 1 }
          } while (more)
          for (i = 1; i <= k; i++) if (pid[i] in mem) print pid[i], rs[i], th[i], cm[i]
        }'
  else   # a node with no `ps` (a minimal image): its tree and its token's processes, read from /proc
    __hb_tree
    awk -v p="$__hb_all $__hb_tp" 'BEGIN { n = split(p, P, " ")
      for (i = 1; i <= n; i++) { if (P[i] in seen) continue; seen[P[i]] = 1
        f = "/proc/" P[i] "/status"; nm = ""; th = 0; rs = 0
        while ((getline l < f) > 0) { split(l, x, " ")
          if (x[1] == "Name:") nm = x[2]; else if (x[1] == "Threads:") th = x[2]; else if (x[1] == "VmRSS:") rs = x[2] }
        close(f)
        if (nm != "") print P[i], rs, th, nm } }'
  fi
}
# The row's tree from the command's own shell, as pids in `__hb_all` (Linux: the children each process's MAIN thread
# started, /proc/<pid>/task/<pid>/children, read with the shell's builtins — no process started, no scan of every
# process, and one read per process however many threads it has: review round 1, a row of 6000 threads. A child
# another thread started is the full look's, through `ps`, and its token's.)
__hb_tree() {
  __hb_q=$__hb_c; __hb_all=""
  while [ -n "$__hb_q" ]; do
    __hb_n=""
    for __hb_x in $__hb_q; do
      __hb_all="$__hb_all $__hb_x"
      __hb_z=""; { read -r __hb_z < "/proc/$__hb_x/task/$__hb_x/children"; } 2>/dev/null; __hb_n="$__hb_n $__hb_z"
    done
    case "$__hb_n" in *[0-9]*) __hb_q=$__hb_n;; *) __hb_q="";; esac
  done
}
# The row's memory now and its threads: Linux sums each process's Pss (/proc/<pid>/smaps_rollup: a page shared
# copy-on-write by a forked pool counts once, split among its sharers), elsewhere — or where that file is unreadable —
# its RSS, which counts a shared page once per process. The command's own shell (it waits for the command) is no
# thread of the row's. Then, on Linux, how many of its threads are RUNNABLE — state R in /proc/<pid>/task/<tid>/stat:
# running, or waiting for a CPU; an idle shell, `timeout` or a sleeping interpreter is not (the Anvil live test, F1)
# — or -1 where that cannot be read; and whether a process of it is `srun` (a step of the row's own: it runs where
# Slurm places it, not on the row's slot, and outside this watch — F3). "kB threads runnable srun", one line.
# The thread states are read for at most @@RCAP@@ threads of each process (review round 1: a row of thousands of
# threads — an idle pool — cost the watcher a quarter to half a CPU, and their paths in one awk argument passed Linux's
# 128 KiB cap, so the look printed nothing): a process's busy threads beyond them are not counted — a lower bound,
# which still sees an oversubscribed row's processes of few threads each (OpenMP, a pool of processes). The paths go
# to awk on its standard input, never in an argument.
__hb_sample() {
  __hb_ms=$(__hb_members)
  { printf '%s\n' "$__hb_ms"
    if [ -r /proc/self/stat ]; then
      while read -r __hb_x __hb_y; do
        [ -n "$__hb_x" ] || continue
        __hb_n=0
        for __hb_y in /proc/"$__hb_x"/task/[0-9]*; do
          __hb_n=$((__hb_n + 1)); [ "$__hb_n" -gt @@RCAP@@ ] && break
          printf '%s/stat\n' "$__hb_y"
        done
      done <<__HB_EOF
$__hb_ms
__HB_EOF
    fi; } | awk -v g="$__hb_c" '
    /^\// { lx = 1; if ((getline l < $0) > 0) { sub(/^.*\) /, "", l); if (substr(l, 1, 1) == "R") rn++ }
      close($0); next }
    NF >= 4 { m = $2; f = "/proc/" $1 "/smaps_rollup"
      while ((getline l < f) > 0) if (l ~ /^Pss:/) { split(l, x, " "); m = x[2] }
      close(f); mem += m
      if (!($1 == g && $4 ~ /(^|\/)-?(ba|da|k)?sh$/)) thr += $3
      if ($4 ~ /(^|\/)srun$/) sr = 1 }
    END { printf "%d %d %d %d\n", mem, thr, (lx ? rn : -1), sr }'
}
# A quick look (Linux; the fast looks between the full ones, F2): the memory of the row's tree alone (`__hb_tree`), read
# by one awk — no scan of every process, no environ read (a look every 0.2 s must cost next to nothing). A process that
# left the tree (setsid, reparented) is the full look's, once a second.
__hb_quick() {
  __hb_tree
  awk -v p="$__hb_all" 'BEGIN { n = split(p, P, " ")
    for (i = 1; i <= n; i++) { m = 0; f = "/proc/" P[i] "/smaps_rollup"
      while ((getline l < f) > 0) if (l ~ /^Pss:/) { split(l, x, " "); m = x[2] }
      close(f)
      if (!m) { f = "/proc/" P[i] "/status"
        while ((getline l < f) > 0) if (l ~ /^VmRSS:/) { split(l, x, " "); m = x[2] }
        close(f) }
      mem += m }
    printf "%d\n", mem }'
}
# A signal to the row: its process group and every process __hb_members finds (the ones killed are the ones measured).
# The members are listed BEFORE the group is signalled: listed after, the group's signal had often ended the row's
# shell already, and a child that left the group was reparented out of the tree — off Linux, where no token finds it,
# it outlived the kill (macOS, 2026-11-11; the watcher's own TERM is the other half, below).
__hb_kill() {
  __hb_kl=$(__hb_members | awk '{print $1}')
  kill -"$1" -- "-$__hb_c" 2>/dev/null
  for __hb_x in $__hb_kl; do kill -"$1" "$__hb_x" 2>/dev/null; done
}
__hb_t0=$(printf %s "${EPOCHREALTIME:-}" | tr , .)
__hb_start=$(date +%s)
[ -n "$__hb_t0" ] || __hb_t0=$__hb_start
printf '{"index": @@I@@, "attempt": @@N@@, "job": "%s", "host": "%s", "start": %s, "remaining_s": %s}\n' \
  "$__hb_j" "$__hb_host" "$__hb_start" "${__hb_rem:-null}" > "$__hb_a/meta.json"
# the stream FIFOs live in a directory of the row's own (mktemp -d: an unguessable name, mode 700), never at a name
# another user of the node's shared TMPDIR could plant first; each step is checked
__hb_td=$(mktemp -d "${TMPDIR:-/tmp}/hpcb.XXXXXX" 2>&1) \
  || __hb_nopipe "no private directory for the row's output pipes in ${TMPDIR:-/tmp}: $__hb_td"
__hb_f="$__hb_td/s"
__hb_e=$(mkfifo "$__hb_f.o" "$__hb_f.e" "$__hb_f.t" "$__hb_f.u" "$__hb_f.p" "$__hb_f.q" 2>&1) \
  || { rm -rf "$__hb_td"; __hb_nopipe "cannot make the row's output pipes in $__hb_td: $__hb_e"; }
tail -c @@TAIL@@ < "$__hb_f.t" > "$__hb_a/.stdout.tail" 3>&- 4>&- &
__hb_p1=$!
{ head -c @@CAP@@ > "$__hb_a/stdout"; wc -c | tr -d ' ' > "$__hb_a/.stdout.dropped"; } \
  < "$__hb_f.p" > /dev/null 3>&- 4>&- &
__hb_p2=$!
tail -c @@ETAIL@@ < "$__hb_f.u" > "$__hb_a/.stderr.tail" 3>&- 4>&- &
__hb_p3=$!
{ head -c @@CAP@@ > "$__hb_a/stderr"; wc -c | tr -d ' ' > "$__hb_a/.stderr.dropped"; } \
  < "$__hb_f.q" > /dev/null 3>&- 4>&- &
__hb_p4=$!
tee "$__hb_f.t" < "$__hb_f.o" > "$__hb_f.p" 3>&- 4>&- &
__hb_t1=$!
tee "$__hb_f.u" < "$__hb_f.e" > "$__hb_f.q" 3>&- 4>&- &
__hb_t2=$!
times > "$__hb_a/.times0"
set -m
(
  export HPCB_ROW_INDEX=@@I@@ HPCB_ATTEMPT=@@N@@ HPCB_TASK_DIR="$__hb_a" HPCB_ROW_TOKEN="$__hb_tok"
  @@SESSION@@
@@RESCRUB@@@@ENV@@
  @@SLOTENV@@
  @@FIELDS@@
  @@PIN@@
  (env -u OMP_NUM_THREADS -u OMP_THREAD_LIMIT nproc || getconf _NPROCESSORS_ONLN) 2>/dev/null | head -n 1 \
    > "$__hb_a/.nproc"
  : > "$__hb_f.go" 2>/dev/null   # the user's command starts now: its young window counts from here (node-local)
  eval "$(printf %s @@B64@@ | base64 --decode)"
) > "$__hb_f.o" 2> "$__hb_f.e" < /dev/null 3>&- 4>&- &
__hb_c=$!
set +m
@@CLAIMED@@
# The watcher: the deadline, the cancel marker and the row's use, every @@POLL@@ s — every @@FAST@@ s while a row with a
# memory limit is young (its first @@YOUNG@@ looks) or grew, since the last look, by @@GROWKB@@ kB a second or more
# toward its limit (the Anvil live test, F2: a row allocating 2 GB at once peaked at 2 GB on a 1 GB slot before the
# 1 s look saw it). The fast looks are quick (`__hb_quick`; one in @@FASTN@@ is full) and need a node whose /proc lists
# each task's children (Linux); elsewhere, or where `sleep` takes no fraction, the looks stay a second apart. A burst
# within one look can still pass the limit.
# - The young window counts from the user's command, not from the watcher: a slow env activation never eats it (review
#   round 1) — the row marks its start node-locally (`$__hb_f.go`).
# - Growth is judged against the last look of the same kind, per second: a quick look sees the row's tree, a full one
#   more (a reparented process, the group), so the two never read as growth between them.
# - The runnable-thread counts (F1) stay in the watcher, and go to the results directory every @@FLUSH@@ looks and when
#   the watch ends — its end, the command's, or the wrapper's TERM: never a write a look (review round 1: GPFS on
#   Anvil, ~127 metadata writes a second for a full node). Its sleeps are waited on, so a TERM is taken at once.
(
  __hb_dl=$((__hb_start + @@WALL@@))
  __hb_pk=0; __hb_th=0; __hb_ns=0; __hb_no=0; __hb_lw=0; __hb_sr=0; __hb_fq=0
  __hb_u=0; __hb_pq=""; __hb_uq=0; __hb_pf=""; __hb_uf=0
  __hb_fs=""; __hb_yn=0
  if [ -n "@@MEMKB@@" ] && [ -r "/proc/$__hb_c/task/$__hb_c/children" ]; then __hb_fs=@@FAST@@; __hb_yn=@@YOUNG@@; fi
  __hb_flush() { [ "$__hb_ns" -gt 0 ] && [ "$__hb_ns" != "$__hb_lw" ] && echo "$__hb_ns $__hb_no" > "$__hb_a/.rq"
    __hb_lw=$__hb_ns; }
  trap '__hb_flush; exit 0' TERM
  __hb_nx=${__hb_fs:-@@POLL@@}
  while :; do
    __hb_du=@@FASTN@@; [ "$__hb_nx" = "$__hb_fs" ] && __hb_du=1
    sleep "$__hb_nx" & wait $! || { __hb_fs=""; __hb_du=@@FASTN@@; sleep @@POLL@@ & wait $!; }
    __hb_u=$((__hb_u + __hb_du))
    if [ -e "$__hb_rd/@@CANCEL@@" ]; then echo cancelled > "$__hb_a/.why"; break; fi
    if [ "${EPOCHSECONDS:-$(date +%s)}" -ge "$__hb_dl" ]; then echo timeout > "$__hb_a/.why"; break; fi
    kill -0 "$__hb_c" || { __hb_flush; exit 0; }
    __hb_fq=$((__hb_fq + 1))
    if [ "$__hb_du" = 1 ] && [ $((__hb_fq % @@FASTN@@)) != 0 ]; then
      __hb_kd=q; set -- $(__hb_quick) -1 -1 -1
    else
      __hb_kd=f; set -- $(__hb_sample)
    fi
    __hb_r=${1:-0}; __hb_t=${2:-0}; __hb_rn=${3:--1}; __hb_su=${4:-0}
    case "$__hb_r" in ''|*[!0-9]*) __hb_r=0;; esac
    case "$__hb_t" in ''|*[!0-9]*) __hb_t=0;; esac
    case "$__hb_rn" in ''|*[!0-9]*) __hb_rn=-1;; esac
    if [ "$__hb_r" -gt "$__hb_pk" ]; then __hb_pk=$__hb_r; echo "$__hb_pk" > "$__hb_a/.peak"; fi
    if [ "$__hb_t" -gt "$__hb_th" ]; then __hb_th=$__hb_t; echo "$__hb_th" > "$__hb_a/.threads"; fi
    # a sized row's runnable threads against its cores (F1): how many looks saw them, and how many saw more
    if [ -n "@@KR@@" ] && [ "$__hb_rn" -ge 0 ]; then
      __hb_ns=$((__hb_ns + 1)); [ "$__hb_rn" -gt 0@@KR@@ ] && __hb_no=$((__hb_no + 1))
      [ $((__hb_ns - __hb_lw)) -ge @@FLUSH@@ ] && __hb_flush
    fi
    if [ "$__hb_su" = 1 ] && [ "$__hb_sr" = 0 ]; then __hb_sr=1; : > "$__hb_a/.srun"; fi
    if [ -n "@@MEMKB@@" ] && [ "$__hb_r" -gt "0@@MEMKB@@" ]; then echo memory > "$__hb_a/.why"; break; fi
    if [ "$__hb_kd" = q ]; then __hb_p=$__hb_pq; __hb_pu=$__hb_uq; __hb_pq=$__hb_r; __hb_uq=$__hb_u
    else __hb_p=$__hb_pf; __hb_pu=$__hb_uf; __hb_pf=$__hb_r; __hb_uf=$__hb_u; fi
    __hb_nx=@@POLL@@
    if [ -n "$__hb_fs" ]; then
      if [ "$__hb_yn" -gt 0 ]; then [ -e "$__hb_f.go" ] && __hb_yn=$((__hb_yn - 1)); __hb_nx=$__hb_fs
      elif [ -n "$__hb_p" ] && [ $(( (__hb_r - __hb_p) * @@FASTN@@ )) -ge $(( @@GROWKB@@ * (__hb_u - __hb_pu) )) ]
      then __hb_nx=$__hb_fs; fi
    fi
  done
  # A kill decided is carried out: the wrapper TERMs this watcher once the row's shell ends — which this kill causes,
  # often before its last signal is sent (a child that left the group then outlived it, off Linux). Ignored from here;
  # the watch ends by itself, its grace loop over at once with the shell gone.
  trap '' TERM
  __hb_flush
  __hb_kill TERM
  __hb_k=0
  while [ "$__hb_k" -lt @@GRACE@@ ] && kill -0 "$__hb_c"; do sleep 1; __hb_k=$((__hb_k + 1)); done
  __hb_kill KILL
) > /dev/null 2>&1 3>&- 4>&- &   # (its reads race the row's processes ending: their noise is no failure)
__hb_w=$!
wait "$__hb_c" 2>/dev/null   # (bash's report of a command killed by a signal is its rc, 128 + the signal)
__hb_rc=$?
times > "$__hb_a/.times1"
kill "$__hb_w" 2>/dev/null
__hb_kill TERM
( sleep @@GRACE@@; __hb_kill KILL; sleep @@RGRACE@@; kill "$__hb_t1" "$__hb_t2"; sleep @@RGRACE@@
  kill "$__hb_p1" "$__hb_p2" "$__hb_p3" "$__hb_p4" ) > /dev/null 2>&1 3>&- 4>&- &
__hb_g=$!
wait "$__hb_t1" "$__hb_t2" "$__hb_p1" "$__hb_p2" "$__hb_p3" "$__hb_p4"
{ kill "$__hb_g"; wait "$__hb_g"; } 2>/dev/null   # (bash reports a job it killed: no failure of the row's)
wait "$__hb_w"   # the watcher's TERM wrote its counts (`.rq`): at once, or after its kill grace's current second (a
                 # watcher killing the row ignores the TERM and ends by itself: that second, then its last kill)
[ -s "$__hb_a/.stdout.tail" ] || tail -c @@TAIL@@ "$__hb_a/stdout" > "$__hb_a/.stdout.tail"
[ -s "$__hb_a/.stderr.tail" ] || tail -c @@ETAIL@@ "$__hb_a/stderr" > "$__hb_a/.stderr.tail"
rm -rf "$__hb_td"
__hb_why=$(cat "$__hb_a/.why" 2>/dev/null)
case "$__hb_why" in timeout) __hb_rc=@@TRC@@;; cancelled) __hb_rc=@@CRC@@;; memory) __hb_rc=@@MRC@@;; esac
echo "$__hb_rc" > "$__hb_a/rc"
__hb_t1=$(printf %s "${EPOCHREALTIME:-}" | tr , .)
[ -n "$__hb_t1" ] || __hb_t1=$(date +%s)
__hb_wl=$(LC_ALL=C awk -v a="$__hb_t0" -v b="$__hb_t1" 'BEGIN {printf "%.3f", b - a}')
# the row's CPU-seconds: what the command's shell and everything it waited for used (`times`' children line, in this
# shell, before and after the wait) — an `exec` in the row or its own EXIT trap cannot lose it
__hb_cs=$(LC_ALL=C awk 'FNR == 2 {for (i = 1; i <= NF; i++) if (split($i, p, "m") == 2) s[FILENAME] += p[1] * 60 + p[2]}
  END {if ((ARGV[2] in s) && (ARGV[1] in s)) printf "%.3f", s[ARGV[2]] - s[ARGV[1]]}' \
  "$__hb_a/.times0" "$__hb_a/.times1" 2>/dev/null)
__hb_pk=$(cat "$__hb_a/.peak" 2>/dev/null); __hb_th=$(cat "$__hb_a/.threads" 2>/dev/null)
__hb_np=$(cat "$__hb_a/.nproc" 2>/dev/null)
__hb_rq=$(cat "$__hb_a/.rq" 2>/dev/null); __hb_rs=${__hb_rq% *}; __hb_ro=${__hb_rq#* }
__hb_su=false; [ -f "$__hb_a/.srun" ] && __hb_su=true
__hb_o1=$(__hb_oomc); __hb_oom=""
case "$__hb_o0$__hb_o1" in ''|*[!0-9]*) ;; *) __hb_oom=$((__hb_o1 - __hb_o0));; esac
for __hb_v in __hb_pk __hb_th __hb_np __hb_oom __hb_rs __hb_ro; do
  eval "case \"\$$__hb_v\" in ''|*[!0-9]*) $__hb_v=null;; esac"
done
case "$__hb_wl" in ''|*[!0-9.]*) __hb_wl=null;; esac
case "$__hb_cs" in ''|*[!0-9.]*) __hb_cs=null;; esac
# a killed row's processes die unreaped by this shell (reparented, reaped elsewhere): `times` lost their CPU, so its
# number is no evidence — null, never a near-zero that would read as 1 CPU (review R2-G)
case "$__hb_why" in memory|timeout|cancelled) __hb_cs=null;; esac
[ "$__hb_pk" = null ] && __hb_pk=0
[ "$__hb_th" = 0 ] && __hb_th=null
__hb_pn=false; [ -f "$__hb_a/.pinned" ] && __hb_pn=true
@@RELEASE@@
@@REMAINING@@
__hb_ob=$(wc -c < "$__hb_a/stdout" | tr -d ' ')
__hb_od=$(cat "$__hb_a/.stdout.dropped")
case "$__hb_od" in ''|*[!0-9]*) __hb_od=0;; esac
__hb_tr=false; [ "$__hb_od" -gt 0 ] && __hb_tr=true
__hb_tl=$(base64 < "$__hb_a/.stdout.tail" | tr -d '\n')
__hb_el=$(base64 < "$__hb_a/.stderr.tail" | tr -d '\n')
__hb_r=", \"rc\": $__hb_rc, \"started\": $__hb_start"
__hb_r="$__hb_r, \"stdout_path\": \"$__hb_a/stdout\", \"stdout_bytes\": ${__hb_ob:-0}"
__hb_r="$__hb_r, \"stdout_dropped\": $__hb_od, \"truncated\": $__hb_tr, \"why\": \"$__hb_why\""
__hb_r="$__hb_r, \"tail_b64\": \"$__hb_tl\", \"stderr_tail_b64\": \"$__hb_el\""
__hb_r="$__hb_r, \"cpus\": \"$__hb_cpus\", \"gpu_ids\": \"$__hb_gids\", \"pinned\": $__hb_pn"
__hb_r="$__hb_r, \"peak_rss_kb\": $__hb_pk, \"cpu_s\": $__hb_cs, \"wall_s\": $__hb_wl, \"nproc\": $__hb_np"
__hb_r="$__hb_r, \"threads\": $__hb_th, \"oom_kills\": $__hb_oom"
__hb_r="$__hb_r, \"r_samples\": $__hb_rs, \"r_over\": $__hb_ro, \"srun\": $__hb_su"
# block environments: the row's env refused it before its command (gone from its root, another architecture, the
# user's line failed) — it ran nothing; the mark is the activation's own line, believed only with THIS attempt's nonce
# (review N12: a row that writes the file itself ran, and is reported as a row that ran)
if [ -f "$__hb_a/.env_refused" ] && grep -q "^@@REFUSED@@ @@ENONCE@@ " "$__hb_a/.env_refused" 2>/dev/null; then
  __hb_r="$__hb_r, \"env_refused_b64\": \"$(head -c 400 "$__hb_a/.env_refused" | base64 | tr -d '\n')\", \"ran\": false"
fi
# a failure that says nothing (no output, no reason) quotes the end of the wrapper's own stderr (review E6)
if [ "$__hb_rc" != 0 ] && [ -z "$__hb_why" ] && [ ! -s "$__hb_a/.stdout.tail" ] && [ ! -s "$__hb_a/.stderr.tail" ] \
    && [ -s "$__hb_a/.wrapper.err" ]; then
  __hb_x=$(printf 'no output and no reason; the wrapper said: %s' "$(tail -c 600 "$__hb_a/.wrapper.err")" | base64 \
    | tr -d '\n')
  __hb_r="$__hb_r, \"error_b64\": \"$__hb_x\""
fi
__hb_out "$__hb_r"
exit 0
"""

# A row's slot (batch row sizing): its CPUs — and GPUs — claimed on the node with one lock per device under
# ${TMPDIR:-/tmp}/hpcb-slots-<uid>-<job>-<token>/: an aligned slot first (the next k CPUs of the block's measured order,
# SMT siblings adjacent), else any k free CPUs (rows of other sizes share the block). With `flock` the lock is an open
# file the row's processes inherit, so it is let go when the last of them exits (a killed wrapper included); without it,
# a directory naming the wrapper's and the command's pids, taken over once both are gone. A row that finds no free slot
# within its wait runs nothing (`slot_busy`, NO_SLOT_RC) and goes back to the backlog.
_CLAIM = r"""__hb_jn=$(printf %s "${__hb_j:-nojob}" | tr -c 'A-Za-z0-9._-' _)
__hb_L="${TMPDIR:-/tmp}/hpcb-slots-$(id -u)-${__hb_jn}@@SLOTTOK@@"
__hb_unsafe=""; __hb_unmade=""
# the lock directory is this user's alone: its name carries the block's random token (the server's, never on disk
# before the first row makes it: another user cannot make it first), made here with mode 700, or — made by an earlier
# row — a real directory (no symlink) this user owns, mode 700; anything else there, the row runs nothing. A directory
# that could not be made (nothing at the path: a full or read-only /tmp, no permission) is said as such.
if ! __hb_e=$(mkdir -m 700 "$__hb_L" 2>&1); then
  if [ ! -e "$__hb_L" ] && [ ! -L "$__hb_L" ]; then
    __hb_unmade=$(printf %s "$__hb_e" | tr '\n' ' ')
  elif [ -L "$__hb_L" ] || [ ! -d "$__hb_L" ] || [ ! -O "$__hb_L" ]; then
    __hb_unsafe="it is not a directory of this user's"
  else
    case "$(ls -ld "$__hb_L" 2>/dev/null)" in drwx------*) ;; *) __hb_unsafe="its mode is not 700";; esac
  fi
fi
__hb_refuse() {
  echo @@URC@@ > "$__hb_a/rc"
  if [ -n "$__hb_unmade" ]; then
    __hb_x="the slot lock directory $__hb_L could not be made ($__hb_unmade)"
  else
    __hb_x="the slot lock directory $__hb_L is not private to this user: $__hb_unsafe (another user may have made it)"
  fi
  __hb_x=$(printf '%s; nothing ran' "$__hb_x" | base64 | tr -d '\n')
  __hb_out ', "rc": @@URC@@, "why": "lock_dir", "ran": false, "error_b64": "'"$__hb_x"'"'
  exit 0
}
[ -n "$__hb_unsafe$__hb_unmade" ] && __hb_refuse
__hb_fl=""; command -v flock >/dev/null 2>&1 && __hb_fl=1
__hb_take() {
  if [ -n "$__hb_fl" ]; then
    __hb_lf="$__hb_L/$1-$2.lock"
    if [ -L "$__hb_lf" ]; then __hb_unsafe="$__hb_lf is a symlink"; __hb_free; __hb_refuse; fi
    eval "exec $__hb_fd<>\"\$__hb_lf\"" 2>/dev/null || return 1   # read-write: never truncates what it opens
    if flock -n "$__hb_fd" 2>/dev/null; then __hb_lk="$__hb_lk $__hb_fd"; __hb_fd=$((__hb_fd + 1)); return 0; fi
    eval "exec $__hb_fd>&-"; return 1
  fi
  # a directory claim names the row's wrapper (and, once it runs, its command): stale only when every pid it names is
  # gone — the wrapper holds its claim until its release, after the command is gone (review R2-F)
  __hb_ld="$__hb_L/$1-$2.d"
  if mkdir "$__hb_ld" 2>/dev/null; then echo $$ > "$__hb_ld/pid"; __hb_lk="$__hb_lk $__hb_ld"; return 0; fi
  __hb_lp=$(cat "$__hb_ld/pid" 2>/dev/null); __hb_live=""
  for __hb_y in $__hb_lp; do kill -0 "$__hb_y" 2>/dev/null && __hb_live=1; done
  if [ -n "$__hb_lp" ] && [ -z "$__hb_live" ] && mv "$__hb_ld" "$__hb_ld.$$" 2>/dev/null; then
    # what was moved must be the claim judged dead: another row may have taken it over in between (best effort:
    # put it back when nothing took its place; the slot is busy either way)
    if [ "$(cat "$__hb_ld.$$/pid" 2>/dev/null)" != "$__hb_lp" ]; then
      [ -e "$__hb_ld" ] || mv "$__hb_ld.$$" "$__hb_ld" 2>/dev/null
      return 1
    fi
    rm -rf "$__hb_ld.$$"
    if mkdir "$__hb_ld" 2>/dev/null; then echo $$ > "$__hb_ld/pid"; __hb_lk="$__hb_lk $__hb_ld"; return 0; fi
  fi
  return 1
}
__hb_gone() {   # an abort (the CANCELLED marker) while the row waited for its slot: it runs nothing
  if [ -e "$__hb_rd/@@CANCEL@@" ]; then
    __hb_free
    echo @@CRC@@ > "$__hb_a/rc"; __hb_out ', "rc": @@CRC@@, "cancelled": true, "ran": false'; exit 0
  fi
}
__hb_free() {   # a directory claim goes only while it is still this row's (its pid file names this wrapper first)
  for __hb_x in $__hb_lk; do
    case "$__hb_x" in
      /*) __hb_y=""; read -r __hb_y __hb_rest < "$__hb_x/pid"; [ "$__hb_y" = "$$" ] && rm -rf "$__hb_x";;
      *) eval "exec $__hb_x>&-";;
    esac
  done
  __hb_lk=""; __hb_fd=20
}
__hb_slots() {   # an aligned slot: the next k CPUs of the measured order, all free (siblings stay together)
  set -- @@CPUIDS@@
  while [ $# -ge @@K@@ ]; do
    __hb_cpus=""; __hb_ok=1; __hb_q=0
    while [ "$__hb_q" -lt @@K@@ ]; do
      if [ -n "$__hb_ok" ] && __hb_take cpu "$1"; then __hb_cpus="${__hb_cpus:+$__hb_cpus,}$1"; else __hb_ok=""; fi
      shift; __hb_q=$((__hb_q + 1))
    done
    [ -n "$__hb_ok" ] && return 0
    __hb_free
  done
  return 1
}
__hb_any() {   # else any k free CPUs (rows of other sizes on the block left no aligned slot)
  __hb_cpus=""; __hb_n=0
  for __hb_i in @@CPUIDS@@; do
    [ "$__hb_n" -ge @@K@@ ] && break
    __hb_take cpu "$__hb_i" && { __hb_cpus="${__hb_cpus:+$__hb_cpus,}$__hb_i"; __hb_n=$((__hb_n + 1)); }
  done
  [ "$__hb_n" -ge @@K@@ ] && return 0
  __hb_free; return 1
}
__hb_cw=$(( $(date +%s) + @@CWAIT@@ ))
while :; do
  __hb_gone
  __hb_gids=""; __hb_ng=0
  if __hb_slots || __hb_any; then
    for __hb_i in @@GPUIDS@@; do
      [ "$__hb_ng" -ge @@G@@ ] && break
      __hb_take gpu "$__hb_i" && { __hb_gids="${__hb_gids:+$__hb_gids,}$__hb_i"; __hb_ng=$((__hb_ng + 1)); }
    done
    [ "$__hb_ng" -ge @@G@@ ] && break
  fi
  __hb_free
  [ -n "$__hb_unsafe" ] && __hb_refuse
  if [ "$(date +%s)" -ge "$__hb_cw" ]; then
    echo @@BRC@@ > "$__hb_a/rc"; __hb_out ', "rc": @@BRC@@, "slot_busy": true, "ran": false'; exit 0
  fi
  sleep 1
done
__hb_gone"""

# Once the command runs, the claim is ITS too: a directory claim names the wrapper and the command (stale only when both
# are gone: a killed wrapper leaves its command holding the slot), and the wrapper lets go of its own copies of the lock
# files — the command's processes (and the stream readers, until its streams close) hold them, while the watcher and
# the cleanup, started after this, never do (a `sleep` of theirs would hold the slot past the row).
_CLAIMED = r"""for __hb_x in $__hb_lk; do
  case "$__hb_x" in /*) echo "$$ $__hb_c" > "$__hb_x/pid";; *) eval "exec $__hb_x>&-";; esac
done"""

# Pinned to the claimed CPUs (taskset on the command's own shell: every process it starts inherits the mask)
_PIN = r"""__hb_self=${BASHPID:-}
  [ -z "$__hb_self" ] && [ -r /proc/self/stat ] && read -r __hb_self __hb_rest < /proc/self/stat
  [ -z "$__hb_self" ] && __hb_self=$(sh -c 'echo $PPID')
  if command -v taskset >/dev/null 2>&1 && taskset -cp "$__hb_cpus" "$__hb_self" >/dev/null 2>&1; then
    : > "$__hb_a/.pinned"
  fi"""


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
_THREAD_VARS = ("OMP_NUM_THREADS", "MKL_NUM_THREADS", "OPENBLAS_NUM_THREADS", "NUMEXPR_NUM_THREADS",
                "PYTHON_CPU_COUNT", "SLURM_CPUS_PER_TASK", "SRUN_CPUS_PER_TASK")


# A row's own `srun` (the Anvil live test, F3) inherits the block job's and the worker launcher step's Slurm variables,
# two of which break it on Slurm 23.11+: SLURM_TRES_PER_TASK — the job's `cpu=<the block's CPUs>`, which srun reads as
# --tres-per-task — disagreeing with the row's SLURM_CPUS_PER_TASK ("cpus-per-task set by two different environment
# variables"), and the launcher step's SLURM_CPU_BIND* — a mask_cpu of the block's CPUs, outside any step the row starts
# ("CPU binding outside of job step allocation"). The cpu= part is made the row's cores and the rest kept (a GPU per
# task stays the step's), only where the job set it: Slurm before 23.11 sets none, and none is made up. No binding is
# inherited: Slurm binds the step as it binds any. The step then runs on CPUs Slurm picks within the block, NOT on the
# row's slot (a step over the job's CPUs pinned to the row's would need srun's own options rewritten — documented, and
# the result says when a row ran one: `srun`).
_SRUN_ENV = r"""unset SLURM_CPU_BIND SLURM_CPU_BIND_LIST SLURM_CPU_BIND_TYPE SLURM_CPU_BIND_VERBOSE
  if [ -n "${SLURM_TRES_PER_TASK+x}" ]; then
    __hb_x=",$SLURM_TRES_PER_TASK,"
    while :; do
      case "$__hb_x" in
        (*,cpu[=:]*) __hb_y=${__hb_x#*,cpu[=:]}; __hb_x="${__hb_x%%,cpu[=:]*},${__hb_y#*,}";;
        (*) break;;
      esac
    done
    __hb_x=${__hb_x#,}; __hb_x=${__hb_x%,}
    export SLURM_TRES_PER_TASK="cpu=@@K@@${__hb_x:+,$__hb_x}"
    unset __hb_x __hb_y
  fi"""


def _slot_env(slot: Slot) -> str:
    """The row's environment, set AFTER the session's (overriding it): its claimed CPUs, every thread count its
    libraries read = its cores, a nested `srun` that shares the pool's step (SLURM_OVERLAP), asks for its cores and can
    run on Slurm 23.11+ (`_SRUN_ENV`), and — on a block with GPUs — its own GPUs only (none for a CPU row)."""
    k = int(slot.cores)
    parts = ['export HPCB_SLOT_CPUS="$__hb_cpus" HPCB_SLOT_GPUS="$__hb_gids"']
    parts.append("export " + " ".join(f"{v}={k}" for v in _THREAD_VARS) + " SLURM_OVERLAP=1")
    parts.append(_SRUN_ENV.replace("@@K@@", str(k)))
    kind = slot.gpu_kind if slot.gpu_kind in _GPU_VARS else None
    if slot.gpu_ids and slot.gpus > 0:
        parts.append("export " + " ".join(f'{v}="$__hb_gids"' for v in _GPU_VARS[kind]))
    elif slot.gpu_ids and kind in GPU_HIDE_KINDS:   # a CPU row on a GPU block: none of its GPUs
        parts.append("export " + " ".join(f'{v}=""' for v in _GPU_VARS[kind]))
    return "\n  ".join(parts)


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
    env = ""
    if env_sh:
        env = "\n".join("  " + ln for ln in ['__hb_env_mark="$__hb_a/.env_refused"', *env_sh.rstrip("\n").split("\n")])
        if env_nonce is None and (m := re.search(env_mod.REFUSED + r" ([0-9a-f]{16,64}) ", env_sh)):
            env_nonce = m.group(1)
    enonce = env_nonce if env_nonce and re.fullmatch(r"[0-9a-f]{16,64}", env_nonce) else "none"
    b64 = shlex.quote(base64.b64encode(command.encode()).decode())
    if slot is not None:
        cpu_ids = " ".join(str(int(i)) for i in slot.cpu_ids) or "0"
        gpu_ids = " ".join(shlex.quote(str(g)) for g in slot.gpu_ids if re.fullmatch(r"[A-Za-z0-9_.:-]{1,64}", str(g)))
        claim = (_CLAIM.replace("@@CPUIDS@@", cpu_ids).replace("@@GPUIDS@@", gpu_ids or ":")
                 .replace("@@K@@", str(max(1, int(slot.cores)))).replace("@@G@@", str(max(0, int(slot.gpus))))
                 .replace("@@CWAIT@@", str(max(0, int(slot.claim_wait_s)))).replace("@@BRC@@", str(NO_SLOT_RC))
                 .replace("@@URC@@", str(LOCK_DIR_RC))
                 .replace("@@SLOTTOK@@", f"-{slot.token}" if re.fullmatch(r"[0-9a-f]{8,64}", slot.token) else ""))
        slot_env, pin = _slot_env(slot), (_PIN if slot.pin else ":")
        claimed, release = _CLAIMED, "__hb_free"
        memkb = str(int(slot.memory_mb) * 1024) if slot.memory_mb else ""
        kr = str(max(1, int(slot.cores)))
    else:
        claim, slot_env, pin, claimed, release, memkb, kr = ":", ":", ":", ":", ":", "", ""
    grow = max(int(memkb) // WATCH_GROW_SHARE, 16 * 1024) if memkb else 0
    body = (_WRAPPER.replace("@@CLAIM@@", claim).replace("@@CLAIMED@@", claimed).replace("@@RELEASE@@", release)
            .replace("@@SLOTENV@@", slot_env).replace("@@PIN@@", pin).replace("@@MEMKB@@", memkb)
            .replace("@@KR@@", kr).replace("@@FAST@@", f"{WATCH_FAST_S:g}").replace("@@YOUNG@@", str(WATCH_YOUNG))
            .replace("@@FASTN@@", str(max(1, round(1 / WATCH_FAST_S)))).replace("@@GROWKB@@", str(grow))
            .replace("@@RCAP@@", str(WATCH_THREAD_CAP)).replace("@@FLUSH@@", str(WATCH_FLUSH_LOOKS))
            .replace("@@SCRUB@@", session_shell.ENDPOINT_VENV_SCRUB)
            .replace("@@RESCRUB@@", session_shell.ENDPOINT_VENV_SCRUB)
            .replace("@@MRC@@", str(MEMORY_RC)).replace("@@TOKEN@@", secrets.token_hex(8))
            .replace("@@RD@@", quoted_dir(results_dir)).replace("@@I@@", str(int(index)))
            .replace("@@N@@", str(int(attempt))).replace("@@REMAINING@@", session_shell.REMAINING_SH)
            .replace("@@MARK@@", RESULT_MARK).replace("@@CANCEL@@", CANCEL_MARKER)
            .replace("@@CRC@@", str(CANCEL_RC)).replace("@@TRC@@", str(TIMEOUT_RC)).replace("@@NRC@@", str(NO_SPACE_RC))
            .replace("@@MINKB@@", str(int(min_free_mb) * 1024)).replace("@@CAP@@", str(int(cap_bytes)))
            .replace("@@SESSION@@", replay).replace("@@ENV@@", env or "  :")
            .replace("@@REFUSED@@", env_mod.REFUSED).replace("@@ENONCE@@", enonce)
            .replace("@@FIELDS@@", _field_exports(fields) or ":").replace("@@B64@@", b64)
            .replace("@@WALL@@", str(max(1, round(task_walltime_s)))).replace("@@GRACE@@", str(KILL_GRACE_S))
            .replace("@@RGRACE@@", str(READER_GRACE_S)).replace("@@POLL@@", str(WATCH_POLL_S))
            .replace("@@TAIL@@", str(TAIL_BYTES)).replace("@@ETAIL@@", str(STDERR_TAIL_BYTES)))
    return session_shell.guard_prefix(guard) + body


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


# ---- results by REST -------------------------------------------------------------------------------------------------

@dataclass
class RestResult:
    state: str              # success | failed | pending
    result: Any = None
    error: str = ""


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
        if "exception" in d or status == "failed":
            out[tid] = RestResult("failed", error=str(d.get("exception") or d.get("reason") or "failed"))
        elif status == "success" and "result" in d:
            try:
                res = ser.deserialize(d["result"]) if ser is not None else d["result"]
            except Exception as exc:  # noqa: BLE001 - an unreadable result is a failed collection, not a crash
                out[tid] = RestResult("failed", error=f"the result could not be read: {exc}")
                continue
            out[tid] = RestResult("success", result=res)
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
