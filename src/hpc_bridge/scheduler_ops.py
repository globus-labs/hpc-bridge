"""Recognising a scheduler submission (sbatch, srun, salloc, qsub) in a command the agent sends (`_submission`): a job
submitted by hand bills the user's allocation, and the spend floor never sees it. The command is read as bash reads it
— quotes, `$(…)`, heredocs, wrappers, `bash -c`, `eval` —, never run."""
from __future__ import annotations

import itertools
import re
import shlex
from typing import NamedTuple

from .facility.remote import BLOCK_REQUEST_LOG, block_number
from .models import UUID, Submission
from .runner import _RECEIPT
from .sched_adapter import adapter_for

# --- Stage 11: goes at integration (parsl_pool alone reads it): the release of an endpoint's own pilots ---------------
Scope = tuple[tuple[str, ...], tuple[int, ...]]
_GC_DIR = "${GLOBUS_COMPUTE_USER_DIR:-$HOME/.globus_compute}"


def _scope_sh(eid: str, scope: Scope) -> str:
    """Shell that sets `x` to the user endpoint directories (`uep.<eid>.<id>`, space-separated) a scoped release is
    about (a campaign's pool, kept or aborted): the ids given (UUIDs only), and the user endpoints whose own log
    names one of the block requests given (BLOCK_REQUEST_LOG + the number, read to the end of the line — the template's
    endpoint_setup line, as the stop's evidence finds a user endpoint). Built only from a UUID and whole numbers."""
    ueps = [u for u in scope[0] if UUID.fullmatch(u or "")]
    nums = [n for n in (block_number(b) for b in scope[1]) if n is not None]
    out = f"x={shlex.quote(' '.join(f'uep.{eid}.{u}' for u in ueps))}; "
    if nums and UUID.fullmatch(eid or ""):
        pats = " ".join(f"-e {shlex.quote(BLOCK_REQUEST_LOG + str(n) + '$')}" for n in nums)
        out += (f'x="$x $(grep -lE {pats} -- "{_GC_DIR}"/uep.{eid}.*/endpoint.log 2>/dev/null '
                "| sed 's#/endpoint[.]log$##; s#.*/##' | tr '\\n' ' ')\"; ")
    return out


# A keep scope with no user endpoint id and no block request to find one by (`_scoped_release_cmd`): nothing is released
SCOPE_UNTOLD = "release failed: nothing tells the blocks it keeps from the session's"


def _release_cmd(scheduler: str, eid: str, *, keep: Scope | None = None, only: Scope | None = None) -> str:
    """Login-shape shell one-liner that cancels THIS endpoint's scheduler block(s), matched
    precisely by the `uep.<eid>` StdOut marker Parsl writes under the UEP dir. Scheduler-specific:
    Slurm reads squeue/scancel; PBS reads qstat -f (unwrapping its 80-col line continuations so a
    wrapped Output_Path can't split the marker) and qdel.

    Scoped (a campaign's pool on this endpoint): `keep` spares the blocks of the user endpoints it names
    (`_scope_sh`) — a stop that leaves a campaign's pool running; none of them found, it spares nothing — `only`
    cancels just theirs (a campaign's abort) — and says it could not find them, never "released none", when it names
    none it can find."""
    if keep is not None or only is not None:
        return _scoped_release_cmd(scheduler, eid, keep=keep, only=only)
    m = shlex.quote(f"uep.{eid}")
    if scheduler == "pbs":
        # NB: `qstat -f -u $USER` yields NOTHING on PBS Pro — the -u filter suppresses full-format
        # output entirely (unlike Slurm's `squeue -u`), which silently no-ops the cancel and lets the
        # block burn to walltime (caught in live Polaris validation). Use bare `qstat -f` (all jobs)
        # and let the endpoint-unique `uep.<eid>` marker scope the match to only our jobs.
        query, cancel = "qstat -f", "qdel"
        pick = ("sed ':a;N;$!ba;s/\\n\\t//g' "
                f"| awk -v m={m} 'BEGIN{{RS=\"Job Id: \"}} index($0,m){{print $1}}'")
    else:
        query, cancel = 'squeue -u "$USER" -h -O "JobID:30,State:12,StdOut:1024"', "scancel"
        pick = f"awk -v m={m} 'index($0,m){{print $1}}'"
    # A scheduler command that FAILS (slurmctld / pbs_server unreachable, a refused cancel) says so in its own line —
    # never the "released none" an empty listing piped through `2>/dev/null` used to print, which read as a confirmed
    # release (and now also feeds the `down` after a rejected submission and a pilot watch's end). One cancel per job:
    # one call for all of them fails as a whole when one is refused — PBS refuses a job already EXITING (`E`, still in
    # `qstat -f`) while it deletes the rest — and its exit code cannot say which. So the line names both: what was
    # cancelled and what was not (`_released_jobs`, `_release_failure`).
    return (f'if q=$({query} 2>/dev/null); then ids=$(printf \'%s\\n\' "$q" | {pick}); {_waiting_sh(scheduler, m)}'
            'if [ -z "$ids" ]; then echo "released none"; else ok=""; bad=""; '
            f'for j in $ids; do if {cancel} "$j"; then ok="$ok $j"; else bad="$bad $j"; fi; done; '
            'if [ -z "$bad" ]; then echo "released$ok"; '
            f'else echo "release failed: {cancel} refused$bad; cancelled:${{ok:- none}}"; fi; fi; '
            f'else echo "release failed: {query.split()[0]} could not be read"; fi')


def _waiting_sh(scheduler: str, marker: str) -> str:
    """Shell that says which jobs of a release's listing (`$q`) had not started, before any is cancelled:
    a line `HPCB_WAITING <id>` for each (`_waiting_jobs`). `marker`: the endpoint's, quoted. One of them has billed
    nothing, and the accounting may never list it (Slurm's lists no job that was never eligible to start)."""
    pick = adapter_for(scheduler).pick_waiting(marker)
    return f'printf \'%s\\n\' "$q" | {pick} | sed \'s/^/HPCB_WAITING /\'; '


def _scoped_release_cmd(scheduler: str, eid: str, *, keep: Scope | None, only: Scope | None) -> str:
    """`_release_cmd` scoped to (`only`) or around (`keep`) the user endpoints `_scope_sh` finds: a record matches one
    when it names `uep.<eid>.<id>/` (its directory, so one id is never another's prefix)."""
    m = shlex.quote(f"uep.{eid}")
    scope = only if only is not None else keep
    assert scope is not None
    cond = "k" if only is not None else "!k"
    body = ("index($0,m){k=0; for(i=1;i<=n;i++) if(index($0, X[i] \"/\")) k=1; if(" + cond + ") print $1}")
    if scheduler == "pbs":
        query, cancel = "qstat -f", "qdel"
        prog = 'BEGIN{RS="Job Id: "; n=split(x,X," ")} ' + body
        pick = f"sed ':a;N;$!ba;s/\\n\\t//g' | awk -v m={m} -v x=\"$x\" {shlex.quote(prog)}"
    else:
        query, cancel = 'squeue -u "$USER" -h -O "JobID:30,State:12,StdOut:1024"', "scancel"
        prog = 'BEGIN{n=split(x,X," ")} ' + body
        pick = f"awk -v m={m} -v x=\"$x\" {shlex.quote(prog)}"
    say = _waiting_sh(scheduler, m) if only is None else ""   # (a campaign's abort reads its own answer: pool)
    run = (f'if q=$({query} 2>/dev/null); then ids=$(printf \'%s\\n\' "$q" | {pick}); {say}'
           'if [ -z "$ids" ]; then echo "released none"; else ok=""; bad=""; '
           f'for j in $ids; do if {cancel} "$j"; then ok="$ok $j"; else bad="$bad $j"; fi; done; '
           'if [ -z "$bad" ]; then echo "released$ok"; '
           f'else echo "release failed: {cancel} refused$bad; cancelled:${{ok:- none}}"; fi; fi; '
           f'else echo "release failed: {query.split()[0]} could not be read"; fi')
    # neither scope may act blind: an `only` that finds none would read "released none" (nothing of it listed). A `keep`
    # that finds none spares nothing: no user endpoint here names those block requests, so none of them has a block — as
    # a pool's own listing reads it (parsl_pool.listing_cmd; the branch's review round 4: it refused the whole release,
    # and the session's own block billed on). One that names nothing to look for cannot tell theirs from the session's.
    if only is not None:
        return (_scope_sh(eid, scope) + 'if [ -z "$(printf %s "$x" | tr -d " ")" ]; then '
                'echo "release failed: the campaign\'s user endpoint could not be found"; else ' + run + "; fi")
    looks = any(UUID.fullmatch(u or "") for u in scope[0]) or (
        UUID.fullmatch(eid or "") is not None and any(block_number(b) is not None for b in scope[1]))
    return _scope_sh(eid, scope) + run if looks else f'echo "{SCOPE_UNTOLD}"'


# --- a scheduler SUBMISSION in the agent's own command ------------------------------------------------------------
# A job submitted by hand — from the login shape (free, so the spend floor never sees what runs there) or from inside a
# compute block (a NEW job beside the block) — bills the user's allocation like a block, and hpc-bridge neither tracks
# nor cancels it. `srun` inside a block is a step of the block's own job, not a new one.
_SUBMIT_COMMANDS = frozenset({"sbatch", "srun", "salloc", "qsub"})
# Options that only print (or, --test-only, validate without submitting), read only BEFORE the first positional word:
# after it (`srun -N1 python --version`, `sbatch job.sh --help`) they belong to the program or the script. `-h`/`-V` are
# Slurm's alone: on PBS, `qsub -h` HOLDS the job it submits and `qsub -V` exports the environment into it.
_SLURM_INFO = frozenset({"--help", "-h", "--usage", "--version", "-V", "--test-only"})
_INFO_FLAGS = {"sbatch": _SLURM_INFO, "srun": _SLURM_INFO, "salloc": _SLURM_INFO,
               "qsub": frozenset({"--help", "--version"})}
# Options whose value is the NEXT word, so that word is not the first positional (`-p debug`, `--account lab`). A long
# option not listed is read as a flag; `--opt=value` carries its own value.
_SLURM_VALUE_SHORT = frozenset("AaBbCcDdeFGiJLMmNnopqSTtwx")
_SLURM_VALUE_LONG = frozenset({
    "--account", "--array", "--begin", "--chdir", "--clusters", "--comment", "--constraint", "--cpus-per-task",
    "--dependency", "--error", "--exclude", "--export", "--gpus", "--gpus-per-node", "--gres", "--input", "--job-name",
    "--jobid", "--licenses", "--mail-type", "--mail-user", "--mem", "--mem-per-cpu", "--nodelist", "--nodes",
    "--ntasks", "--ntasks-per-node", "--output", "--partition", "--qos", "--reservation", "--signal", "--time",
    "--time-min", "--wrap"})
_PBS_VALUE_SHORT = frozenset("AacCdDeJjklMmNoPpqrRSuvW")
_NO_LONG: frozenset[str] = frozenset()
# Words after which the next word is still in command position (`if sbatch …`, `do qsub …`).
_LEADING_KEYWORDS = frozenset({"if", "then", "else", "elif", "do", "while", "until", "!", "{"})
# After `coproc`, the compound commands that may follow a NAME (`coproc NAME { qsub a.sh; }`).
_COMPOUND = frozenset({"{", "if", "while", "until"})
# Wrappers that run their arguments as the command: their options that take a separate value, and how many plain
# arguments come before the command (timeout's DURATION, flock's FILE, taskset's MASK, chrt's PRIORITY).
_WRAPPERS: dict[str, tuple[frozenset[str], int]] = {
    "nohup": (frozenset(), 0), "exec": (frozenset({"-a"}), 0), "command": (frozenset(), 0),
    "builtin": (frozenset(), 0), "setsid": (frozenset(), 0), "env": (frozenset({"-u", "-C", "--unset", "--chdir"}), 0),
    "nice": (frozenset({"-n"}), 0), "stdbuf": (frozenset({"-i", "-o", "-e"}), 0), "time": (frozenset({"-f", "-o"}), 0),
    "timeout": (frozenset({"-s", "-k"}), 1),
    "xargs": (frozenset({"-a", "-d", "-E", "-I", "-L", "-n", "-P", "-s"}), 0),
    "sudo": (frozenset({"-u", "-g", "-C", "-D", "-h", "-p", "-r", "-t", "-U", "-T"}), 0),
    "flock": (frozenset({"-w", "--timeout", "-E", "--conflict-exit-code"}), 1), "taskset": (frozenset(), 1),
    "ionice": (frozenset({"-c", "-n", "--class", "--classdata"}), 0),
    "chrt": (frozenset({"-T", "-P", "-D", "--sched-runtime", "--sched-period", "--sched-deadline"}), 1),
    "runuser": (frozenset({"-u", "-g", "-G", "-s", "-w", "--user", "--group", "--supp-group", "--shell"}), 0),
}
# Commands whose `-c CMD` / `--command CMD` runs CMD as a command line (flock's comes after its FILE).
_COMMAND_OPTION = frozenset({"su", "runuser", "script"})
# Shell builtins that run a command line; a wrapper that starts a program (`nohup eval …`, `flock F source …`) cannot
# run them — only `builtin`, `command` and `time` can.
_LINE_BUILTINS = frozenset({"eval", "source", ".", "trap", "builtin"})
_RUN_BUILTINS = frozenset({"builtin", "command", "time"})
_SHELLS = frozenset({"sh", "bash", "dash", "ksh", "zsh"})
_SHELL_VALUE = frozenset({"-o", "+o", "-O", "+O", "--rcfile", "--init-file"})   # a shell's options that take a value
_STDIN_FILES = frozenset({"/dev/stdin", "/dev/fd/0", "/proc/self/fd/0"})        # `source /dev/stdin`
# What a shell or `source` reads on stdin, and what `$(cat)` prints, in a command line before it is known
# (`_with_stdin` puts in a here-document's or here-string's text). NULs: no command a shell runs can hold one.
_STDIN = "\0stdin\0"
_FIND_EXEC = frozenset({"-exec", "-execdir", "-ok", "-okdir"})
_ASSIGNMENT = re.compile(r"[A-Za-z_][A-Za-z0-9_]*=")
# A redirection word (`2>/dev/null`, `>log`, `2>&1`, `<in`); group 1 is its target when attached.
_REDIRECT = re.compile(r"\d*(?:&>>?|>>?&?|<&?|<>|>\|)(.*)", re.S)
_DASH_C = re.compile(r"-[A-Za-z]*c[A-Za-z]*")
# A here-document operator and its delimiter word (`<<EOF`, `<<-'EOF'`, `<<"EOF"`, `<<\EOF`, `<<E"OF"`). Any quote or
# backslash in the word means its body is taken as written; with none, bash expands $(…) and backticks in the body.
_HEREDOC_OP = re.compile(
    r"<<(-?)[ \t]*(?=\\?['\"]?[A-Za-z_])((?:[^\s;|&<>()'\"\\]|'[^']*'|\"(?:[^\"\\]|\\.)*\"|\\.)+)", re.S)
# Where quotes are plain characters — an unquoted here-document's body, an arithmetic expression — an escaped
# character (`\$(…)` is literal), `$$` (the shell's pid: `$$(…)` substitutes nothing), or a command substitution.
_EXPANDS = re.compile(r"\\.|\$\$|\$\(|`", re.S)
# The characters a backslash escapes inside double quotes (a backslash-newline is removed); before any other, it stays.
_DQ_ESCAPED = frozenset("$`\"\\\n")
_DQ_TEXT = re.compile(r'[^"\\]*(?:\\.[^"\\]*)*', re.S)   # a double-quoted string's text, to its closing quote
_COUNTED = re.compile(r"[()\\'\"#]")   # what bash's count of parentheses looks at (`_count_close`)
# A `$'…'` string (bash's ANSI-C quoting), to its closing quote; and its escapes, decoded as bash decodes them.
_ANSI_C_TEXT = re.compile(r"[^'\\]*(?:\\.[^'\\]*)*", re.S)
_ANSI_C_ESCAPE = re.compile(
    r"\\(?:([0-7]{1,3})|x([0-9A-Fa-f]{1,2})|u([0-9A-Fa-f]{1,4})|U([0-9A-Fa-f]{1,8})|c(.)|(.))", re.S)
_ANSI_C_CHARS = {"a": "\a", "b": "\b", "e": "\x1b", "E": "\x1b", "f": "\f", "n": "\n", "r": "\r", "t": "\t",
                 "v": "\v", "\\": "\\", "'": "'", '"': '"', "?": "?"}
_PLAIN = re.compile(r"[^\\'\"`$<>;|()&\s#]+")   # a run of ordinary word characters: the lexer's fast path
_DQ_PLAIN = re.compile(r"[^\"\\$`]+")
# Nested substitutions / `bash -c` / `eval` / `find -exec` levels read. A part nested deeper is not read, and the
# reading says so (`Unanalysable`) rather than answer "no submit" — unless that part has no letter or digit in it
# (`_NAMES_NOTHING`), so that no command name, and no submit the reading could see, can come of it.
_MAX_DEPTH = 6
_NAMES_NOTHING = re.compile(r"[^A-Za-z0-9]*")
# (is an operator, text): a word with its quotes removed; or ; & | ( ) or a newline; or `<<` and the text a
# here-document or here-string gives its command on stdin.
_Token = tuple[bool, str]
_Pairs = dict[tuple[int, bool], int | None]   # one text's counted parentheses: (its `(`, comments) → its `)`


class Unanalysable(Exception):
    """The reading could not finish, and the rest of the command starts no job: a part of it is nested past
    `_MAX_DEPTH`, or a shell, `source` or `eval` reads commands from a pipe. It is not known whether the command submits
    one. A swarm's doors refuse such a command (`swarm_nodes.hand_submit`), telling the agent `advice`; elsewhere it
    reads as no submit, as it always has (`commands._detect_submission`)."""

    def __init__(self, why: str) -> None:
        super().__init__(why)
        self.advice = _ADVICE[why]


_TOO_DEEP = (f"it nests $(…), backticks, `bash -c`, `eval` or `find -exec` more than {_MAX_DEPTH} levels deep, past "
             "what hpc-bridge reads safely")
_FROM_PIPE = "a shell, `source` or `eval` in it reads its commands from a pipe, which hpc-bridge cannot read"
_ADVICE = {_TOO_DEEP: "Write it more simply, with fewer levels of $(…), `bash -c` or `eval` inside one another.",
           _FROM_PIPE: "Write it more simply: run those commands themselves, not piped into a shell."}


def _count_close(text: str, i: int, comments: bool, pairs: _Pairs) -> int:
    """Where the `(` at `i` closes, or len, by bash's parse-time count of parentheses: quoted or escaped ones do not
    count (`$(echo ")")`), nor, where `comments`, ones in a comment — bash's count knows comments inside double quotes
    and here-document bodies, not unquoted. Every pair it closes is kept in `pairs` (by its `(`, an unclosed one as
    None) and stepped over when met again, so all the counts on one text take linear time together: sibling `$((`s
    that each count far (review round 2) count it once."""
    n = len(text)
    opened: list[int] = []
    k = i
    while (m := _COUNTED.search(text, k)) is not None:
        k, c = m.start(), m.group()
        if c == "(":
            if (k, comments) not in pairs:
                opened.append(k)
                k += 1
                continue
            close = pairs[k, comments]
            if close is None:   # unclosed to the end: so is every `(` still open
                break
            if k == i:
                return close
            k = close + 1
        elif c == ")":
            if opened:
                start = opened.pop()
                pairs[start, comments] = k
                if start == i:
                    return k
            k += 1
        elif c == "'":
            q = text.find("'", k + 1)
            k = n if q < 0 else q + 1
        elif c == '"':
            dq = _DQ_TEXT.match(text, k + 1)
            k = (dq.end() if dq else n) + 1
        elif c == "#" and comments and text[k - 1 : k] in ("", " ", "\t", "\n", ";", "&", "|", "(", ")"):
            q = text.find("\n", k)
            k = n if q < 0 else q
        else:   # an escape (`\\(` is no parenthesis), or a `#` inside a word
            k += 2 if c == "\\" else 1
    for start in opened:
        pairs[start, comments] = None
    return n


def _ansi_c(text: str) -> str:
    """The value of `$'text'`, as bash decodes it: `\\n`, `\\x71`, `\\161`, `\\u0071`, `\\cX`, … decoded, any other
    escape kept as written, and a NUL ends it (`$'qsub\\0x'` is `qsub`)."""
    def one(m: re.Match[str]) -> str:
        octal, hex2, hex4, hex8, ctl, other = m.groups()
        if octal:
            return chr(int(octal, 8) & 0xFF)
        if code := hex2 or hex4 or hex8:
            return chr(int(code, 16)) if int(code, 16) <= 0x10FFFF else m.group(0)
        if ctl is not None:
            return chr(ord(ctl) & 0x1F)
        return _ANSI_C_CHARS.get(other, m.group(0))

    return _ANSI_C_ESCAPE.sub(one, text).split("\0", 1)[0]


def _dq_escape(text: str, i: int) -> str:
    """What the backslash at `i` inside double quotes stands for: the next character when it is one of `$`, a backtick,
    `"` or `\\`; nothing before a newline (the lines join); else the backslash and the character, both kept."""
    nxt = text[i + 1 : i + 2]
    if nxt and nxt in _DQ_ESCAPED:
        return "" if nxt == "\n" else nxt
    return "\\" + nxt


def _unquote_delimiter(word: str) -> tuple[str, bool]:
    """A here-document's delimiter word with its quotes removed as bash removes them — a single-quoted part as written,
    a backslash inside double quotes only before `$`, a backtick, `"`, `\\` or a newline, an unquoted `\\x` as x —
    and whether it was quoted at all (then the body is taken as written). A backslash-newline outside single quotes
    joins the lines before the word is read: no quoting (`<<E\\` newline `OF` is `<<EOF`)."""
    out: list[str] = []
    quoted = False
    i, n = 0, len(word)
    while i < n:
        c = word[i]
        if c == "'":
            k = word.find("'", i + 1)
            k = n if k < 0 else k
            out.append(word[i + 1 : k])
            quoted, i = True, k + 1
        elif c == '"':
            quoted, i = True, i + 1
            while i < n and word[i] != '"':
                if word[i] == "\\":
                    out.append(_dq_escape(word, i))
                    i += 2
                else:
                    out.append(word[i])
                    i += 1
            i += 1
        elif c == "\\":
            if word[i + 1 : i + 2] != "\n":
                out.append(word[i + 1 : i + 2])
                quoted = True
            i += 2
        else:
            out.append(c)
            i += 1
    return "".join(out), quoted


def _continues(line: str) -> bool:
    """An unquoted here-document's line that ends in an odd number of backslashes: bash joins the next line to it."""
    return (len(line) - len(line.rstrip("\\"))) % 2 == 1


def _heredoc_body(text: str, i: int, delim: str, tabs: bool, quoted: bool, in_subst: bool) -> tuple[str, int, bool]:
    """A here-document's body, from `i` through its delimiter line (or to the end): (the body, where reading goes on,
    whether that is mid-line). An UNQUOTED body's backslash-newlines are removed first, as bash removes them, so a
    joined line may be the delimiter (`E\\` then `OF`); `<<-` strips each line's leading tabs. Inside a `$(…)`
    (`in_subst`), bash 5.2 also ends the body at a line that starts with the delimiter and has a `)` after it, and reads
    the rest of that line as commands (`EOF)` closes the `$(`; `EOFX)` runs X first) — unless the rest starts with
    `;`, `&` or `|`, a syntax error that runs nothing (`EOF;)`): then the line is body, as bash reads it. Lines joined
    by a backslash-newline count as the one line (`E\\` then `OF)`)."""
    n = len(text)
    lines: list[str] = []
    while i < n:
        starts: list[int] = []   # where each of the joined lines starts in `text`
        parts: list[str] = []
        while True:
            k = text.find("\n", i)
            k = n if k < 0 else k
            starts.append(i)
            line, i = text[i:k], k + 1
            if quoted or i > n or not _continues(line):
                parts.append(line)
                break
            parts.append(line[:-1])
        line = "".join(parts)
        lead = len(line) - len(line.lstrip("\t")) if tabs else 0
        if line[lead:] == delim:
            break
        rest = line[lead + len(delim) :]
        if (in_subst and line.startswith(delim, lead) and ")" in rest
                and not rest.lstrip(" \t").startswith((";", "&", "|"))):
            at = lead + len(delim)   # where the rest begins, in the joined line: found back in `text`
            for start, part in zip(starts, parts, strict=True):
                if at < len(part):
                    return "\n".join(lines), start + at, True
                at -= len(part)
        lines.append(line)
    return "\n".join(lines), i, False


class _Lexed(NamedTuple):
    """A command line lexed (`_lex`): its tokens; each command substitution in it, lexed alike one level deeper; and
    whether a part of it was nested too deep to read (past `_MAX_DEPTH`, with a letter or digit in it)."""
    toks: list[_Token]
    subs: list[_Lexed]
    cut: bool


def _lexed(toks: list[_Token], subs: list[_Lexed]) -> _Lexed:
    return _Lexed(toks, subs, any(s.cut for s in subs))


def _too_deep(text: str) -> _Lexed:
    """A substitution past `_MAX_DEPTH`: not read, and a cut unless no letter or digit in it can name a command."""
    return _Lexed([], [], not _NAMES_NOTHING.fullmatch(text))


class _Closer:
    """Which `)` closes a `$(…)`: not one closing a subshell or group opened inside it, nor a `case` pattern's
    (`$(case x in x) qsub a.sh;; esac)`). Told each of its tokens in turn, as `_group` reads them. A `)` in quotes, a
    comment or a here-document body is no token, so never counts."""

    def __init__(self) -> None:
        self.parens = 0          # `(` open inside it
        self.cases = 0           # `case … esac` open inside it
        self.header = False      # between `case` and its `in`
        self.pattern = False     # in a pattern: its `)` ends it
        self.start = True        # at a command's first word
        self.semi = False        # the token before was `;` (`;;`, `;&`, `;;&` end a case item)

    def closes(self, tok: _Token) -> bool:
        is_op, t = tok
        semi, self.semi = self.semi, tok == (True, ";")
        if not is_op:
            if self.header and t == "in":
                self.header, self.pattern = False, True
            elif self.cases and t == "esac" and (self.start or self.pattern):
                self.cases, self.pattern = self.cases - 1, False
            elif t == "case" and self.start and not self.pattern:
                self.cases, self.header = self.cases + 1, True
            self.start = t in _LEADING_KEYWORDS
            return False
        self.start = True
        if self.pattern:
            self.pattern = t != ")"
        elif self.cases and semi and t in (";", "&"):
            self.pattern = True
        elif t == "(":
            self.parens += 1
        elif t == ")":
            if not self.parens:
                return True
            self.parens -= 1
        return False


def _substitution(text: str, j: int, depth: int, comments: bool, pairs: _Pairs) -> tuple[int, _Lexed, str]:
    """The command substitution or arithmetic expansion opening at `j` — `$(`, `$((` or a backtick — in text read at
    `depth`: (the index of its closing character, or len; what it runs, lexed one level deeper; what it puts in its
    word as far as the reading knows, `_cat_output`'s). A `$((` is bash's arithmetic when bash's count of parentheses
    (`_count_close`; `comments` inside double quotes and here-document bodies) closes its inner `(` right before a `)`:
    then only the substitutions in it run, read as in double-quoted text (`$(( '$(qsub a.sh)' ))` runs qsub; `<<` there
    is a shift, never a here-document). Else it is a `$(` holding a subshell. Past `_MAX_DEPTH` nothing is lexed."""
    if text[j] == "`":
        k = j + 1
        while k < len(text) and text[k] != "`":
            k += 2 if text[k] == "\\" else 1
        k = min(k, len(text))
        inner = text[j + 1 : k]
        return k, (_lex(inner, depth + 1) if depth < _MAX_DEPTH else _too_deep(inner)), "_"
    if depth >= _MAX_DEPTH:
        k = _count_close(text, j + 1, comments, pairs)
        return k, _too_deep(text[j + 2 : k]), "_"
    if text.startswith("$((", j):
        close = _count_close(text, j + 2, comments, pairs)
        if text[close + 1 : close + 2] == ")":
            return close + 1, _lexed([], _expansions(text[j + 3 : close], depth + 1)), "_"
    sub, k = _lex_from(text, j + 2, depth + 1, True, pairs)
    return k, sub, _cat_output(sub)


def _expansions(text: str, depth: int) -> list[_Lexed]:
    """The command substitutions bash runs in text where quotes are plain characters — an unquoted here-document's
    body (`cat <<EOF` … `$(qsub a.sh)` submits as the body is read), an arithmetic expression — lexed one level
    deeper than `depth`."""
    subs: list[_Lexed] = []
    pairs: _Pairs = {}
    i = 0
    while m := _EXPANDS.search(text, i):
        if m.group(0).startswith("\\") or m.group(0) == "$$":
            i = m.end()
            continue
        k, sub, _put = _substitution(text, m.start(), depth, True, pairs)
        subs.append(sub)
        i = k + 1
    return subs


def _cat_output(sub: _Lexed) -> str:
    """What a `$(…)` puts in its word, as far as the reading knows: a lone `cat` given a here-document or here-string
    prints its text (`bash -c "$(cat <<'EOF' … EOF)"` runs that text); a lone `cat` with neither prints its own stdin
    (`_STDIN`); anything else an inert `_`."""
    cmds = _group(sub.toks)
    if len(cmds) == 1 and cmds[0].words in (["cat"], ["cat", "-"], ["cat", "/dev/stdin"]) and not cmds[0].piped:
        return _STDIN if cmds[0].stdin is None else cmds[0].stdin
    return "_"


def _lex(text: str, depth: int = 0) -> _Lexed:
    """A command line's tokens, at nesting `depth`, in one linear pass — each command substitution in it lexed as it is
    met, so each character is lexed once. Comments are dropped, and here-document bodies (a job script being WRITTEN)
    but for their text as the command's stdin (`(True, "<<" + text)`, a here-string's too) and what bash runs in an
    unquoted one; a `<<EOF` inside quotes or a comment is not one. A substitution leaves `_` in its word
    (`_cat_output`). A `$'…'` string is decoded (`$'\\x71sub'` is `qsub`); `$"…"` reads as `"…"`."""
    return _lex_from(text, 0, depth, False, {})[0]


def _lex_from(text: str, i: int, depth: int, nested: bool, pairs: _Pairs) -> tuple[_Lexed, int]:
    """`text` lexed from `i` (`_lex`); `nested`: the inside of a `$(`, which ends at the `)` that closes it (`_Closer`).
    (the lexing, the index of that `)` or len). `pairs`: the text's counted parentheses (`_count_close`)."""
    toks: list[_Token] = []
    subs: list[_Lexed] = []
    word: list[str] | None = None
    heredocs: list[tuple[str, bool, bool, int]] = []   # (delimiter, strip tabs, quoted, its token) — bodies next line
    herestring = False   # the next word is a here-string: its command's stdin
    closer = _Closer() if nested else None
    n = len(text)

    def add(part: str) -> None:
        nonlocal word
        if word is None:
            word = []
        word.append(part)

    def end_word() -> None:
        nonlocal word, herestring
        if word is not None:
            w, word = "".join(word), None
            if herestring:
                toks.append((True, "<<" + w))
                herestring = False
            else:
                toks.append((False, w))
                if closer is not None:
                    closer.closes((False, w))

    def subst(j: int, in_quotes: bool) -> int:
        k, sub, put = _substitution(text, j, depth, in_quotes, pairs)
        subs.append(sub)
        add(put)
        return k + 1

    while i < n:
        c = text[i]
        if m := _PLAIN.match(text, i):
            add(m.group(0))
            i = m.end()
        elif c == "\\":
            if text[i + 1 : i + 2] != "\n":  # a backslash-newline joins the lines; any other escape is literal
                add(text[i + 1 : i + 2])
            i += 2
        elif c == "'":
            k = text.find("'", i + 1)
            k = n if k < 0 else k
            add(text[i + 1 : k])
            i = k + 1
        elif c == '"':
            add("")
            i += 1
            while i < n and text[i] != '"':
                if m := _DQ_PLAIN.match(text, i):
                    add(m.group(0))
                    i = m.end()
                elif text[i] == "\\":
                    add(_dq_escape(text, i))
                    i += 2
                elif text.startswith("$$", i):
                    add("$$")
                    i += 2
                elif text.startswith("$(", i) or text[i] == "`":
                    i = subst(i, True)
                else:
                    add(text[i])
                    i += 1
            i += 1
        elif text.startswith("$$", i):  # the shell's pid: `$$(…)` is no substitution
            add("$$")
            i += 2
        elif text.startswith("$(", i) or c == "`":
            i = subst(i, False)
        elif text.startswith("$'", i):  # ANSI-C quoting: `$'qsub' a.sh` runs qsub
            m = _ANSI_C_TEXT.match(text, i + 2)
            k = m.end() if m else n   # it always matches, if only the empty string
            add(_ansi_c(text[i + 2 : k]))
            i = k + 1
        elif text.startswith('$"', i):  # locale quoting: `$"qsub"` is "qsub"
            i += 1
        elif c == "#" and word is None:  # a comment runs to the end of its line
            k = text.find("\n", i)
            i = n if k < 0 else k
        elif text.startswith("<<<", i):   # a here-string: the next word is its command's stdin
            end_word()
            herestring = True
            i += 3
        elif text.startswith("<<", i) and text[i - 1 : i] != "<":
            if m := _HEREDOC_OP.match(text, i):
                end_word()
                delim, quoted = _unquote_delimiter(m.group(2))
                heredocs.append((delim, m.group(1) == "-", quoted, len(toks)))
                toks.append((True, "<<"))   # its body, once read, is its command's stdin
                i = m.end()
            else:
                add("<<")
                i += 2
        elif c == "\n":
            end_word()
            herestring = False
            if closer is not None:
                closer.closes((True, "\n"))
            toks.append((True, "\n"))
            i += 1
            for n_doc, (delim, tabs, quoted, at) in enumerate(heredocs, 1):  # each body, through its delimiter line
                last = n_doc == len(heredocs)   # `EOF)` ends only the last: with another still to read, bash errs
                body, i, mid_line = _heredoc_body(text, i, delim, tabs, quoted, nested and last)
                toks[at] = (True, "<<" + body)
                if not quoted:
                    subs += _expansions(body, depth)
                if mid_line:   # `EOF)` inside a $(…): the rest of the line is read as commands
                    break
            heredocs = []
        elif c in " \t\r":
            end_word()
            i += 1
        elif c in ";|()" or (c == "&" and text[i - 1 : i] not in (">", "<") and text[i + 1 : i + 2] != ">"):
            end_word()  # a command boundary (`>&2`, `&>log` are redirections)
            herestring = False
            if closer is not None and closer.closes((True, c)):
                return _lexed(toks, subs), i
            toks.append((True, c))
            i += 1
        else:
            add(c)
            i += 1
    end_word()
    return _lexed(toks, subs), n


class _Simple(NamedTuple):
    """One simple command: its words, quotes removed; the text a here-document or here-string gives it on stdin (or
    the one a `cat <<EOF … | ` before it prints), None for none; and whether its stdin is otherwise a pipe."""
    words: list[str]
    stdin: str | None = None
    piped: bool = False


def _group(toks: list[_Token], bodies: bool = False) -> list[_Simple]:
    """The simple commands among the tokens — leaving out the body of a function DEFINED here (`f() { sbatch …; }`
    runs nothing until it is called; a later call is not followed) unless `bodies` (a guard: a function a command
    defines is mostly called by it), and the patterns of a `case` (`*/qsub) …` after `;;` is a pattern, not a
    command)."""
    cmds: list[_Simple] = []
    cur: list[str] = []
    stdin: str | None = None   # the current command's here-document or here-string text
    piped = False              # the current command's stdin is a pipe
    fed: tuple[bool, str | None] = (False, None)   # what the next command's stdin is: (a pipe, a `cat`'s known text)
    body = 0             # brace depth inside a function body
    fn_pending = False   # `name ( )` seen: the next `{` opens its body
    cases = 0            # open `case … esac`
    pattern = False      # the words up to the next `)` are a case pattern
    prev: _Token | None = None
    skip = 0
    for k, (is_op, t) in enumerate(toks):
        if skip:
            skip -= 1
            continue
        if is_op and t.startswith("<<"):   # a here-document's or here-string's text: the command's stdin
            stdin = t[2:]
            continue
        if is_op:
            named = len(cur) == 1 or (len(cur) == 2 and cur[0] == "function")
            header = bool(cur) and cur[0] == "case"
            if t == "|" and prev != (True, "|"):   # a pipe (`||` is not one); a lone `cat`'s known text goes through
                fed = (True, stdin if cur in (["cat"], ["cat", "-"]) else None)
            elif not (fed[0] and t in ("&", "\n") and prev == (True, "|")):   # `|&`, a pipe across a newline
                fed = (False, None)
            if t == "(" and named and not pattern and k + 1 < len(toks) and toks[k + 1] == (True, ")"):
                fn_pending, cur, skip = True, [], 1
            elif t == ")" and (pattern or header):   # a pattern ends (the `case … in` header may share its line)
                cur, pattern = [], False
            elif not (t == "(" and pattern and not cur):   # `(slurm)`: a pattern's optional opening paren
                if cur and (bodies or not body) and not pattern:
                    cmds.append(_Simple(cur, stdin, piped))
                if header or (cases and t in (";", "&") and prev == (True, ";")):
                    pattern = True                   # after `case … in`, and after `;;` / `;&`, comes a pattern
                cur = []
            if not cur:
                stdin, piped = None, False
        elif t == "{" and (fn_pending or (len(cur) == 2 and cur[0] == "function")):
            body, fn_pending, cur = body + 1, False, []
        else:
            if not cur:
                if body:
                    body += {"{": 1, "}": -1}.get(t, 0)
                piped, stdin = fed[0], fed[1] if fed[1] is not None else stdin
                fed = (False, None)
            if not cur and t == "case":
                cases += 1
            elif not cur and t == "esac" and cases:
                cases, pattern = cases - 1, False
            fn_pending = False
            cur.append(t)
        prev = (is_op, t)
    if cur and (bodies or not body) and not pattern:
        cmds.append(_Simple(cur, stdin, piped))
    return cmds


def _commands_in(lexed: _Lexed, bodies: bool) -> list[_Simple]:
    """The simple commands of a lexed line, then those of its command substitutions, in order."""
    cmds = _group(lexed.toks, bodies)
    for sub in lexed.subs:
        cmds += _commands_in(sub, bodies)
    return cmds


def _simple_commands(command: str, depth: int = 0, bodies: bool = False) -> tuple[list[_Simple], bool]:
    """Each simple command `command` runs — command substitutions included (and the bodies of the functions it
    defines, with `bodies`) — and whether a part of it was nested too deep to read (past `_MAX_DEPTH`, with a letter
    or digit in it)."""
    if depth > _MAX_DEPTH:
        return [], not _NAMES_NOTHING.fullmatch(command)
    lexed = _lex(command, depth)
    return _commands_in(lexed, bodies), lexed.cut


def _past_wrapper(words: list[str], k: int, wrapper: str) -> int:
    """Index of the command a wrapper runs: past its options (and the value of each that takes one), env/sudo's
    VAR=value, then its plain arguments (timeout's DURATION, flock's FILE, taskset's MASK, chrt's PRIORITY)."""
    takes, plain = _WRAPPERS[wrapper]
    while k < len(words):
        w = words[k]
        if w == "--":
            k += 1
            break
        if w.startswith("-") and len(w) > 1:
            k += 2 if w in takes else 1
        elif wrapper in ("env", "sudo") and _ASSIGNMENT.match(w):
            k += 1
        else:
            break
    return k + plain


def _env_split(args: list[str]) -> list[str]:
    """env's arguments with its `-S STRING` / `--split-string=STRING` split into words, as env splits it: the string
    is a command line (`env -S 'qsub a.sh'`)."""
    j = 0
    while j < len(args) and args[j].startswith("-") and args[j] != "--":
        a = args[j]
        if a in ("-S", "--split-string") and j + 1 < len(args):
            value, rest = args[j + 1], args[j + 2 :]
        elif a.startswith("--split-string="):
            value, rest = a.split("=", 1)[1], args[j + 1 :]
        elif a.startswith("-S"):
            value, rest = a[2:], args[j + 1 :]
        else:
            j += 2 if a in _WRAPPERS["env"][0] else 1
            continue
        try:
            split = shlex.split(value)
        except ValueError:   # an unclosed quote: env would refuse it; its words all the same
            split = value.split()
        return args[:j] + split + rest
    return args


def _command_option(args: list[str]) -> str | None:
    """The command line a `-c CMD` / `--command CMD` / `--command=CMD` option gives (su, runuser, script, flock), read
    up to a `--`; None when there is none."""
    for j, a in enumerate(args):
        if a == "--":
            return None
        if a.startswith("--command="):
            return a.split("=", 1)[1]
        if (a == "--command" or _DASH_C.fullmatch(a)) and j + 1 < len(args):
            return args[j + 1]
    return None


def _reads_stdin(args: list[str]) -> bool:
    """A shell reads its commands from stdin: with `-s`, or with no script file named."""
    k = 0
    while k < len(args):
        a = args[k]
        if (r := _REDIRECT.fullmatch(a)) is not None:
            k += 1 if r.group(1) else 2
        elif a in _SHELL_VALUE:
            k += 2
        elif a == "--":
            return k + 1 >= len(args)
        elif a.startswith(("-", "+")) and len(a) > 1:
            if not a.startswith("--") and "s" in a[1:]:
                return True
            k += 1
        else:
            return False
    return True


def _trap_action(args: list[str]) -> str | None:
    """The command line `trap ACTION SIGNAL…` runs on a signal (EXIT: when the shell ends); None for none."""
    operands = list(itertools.dropwhile(lambda a: a in ("-p", "-l", "-P"), args))
    if operands[:1] == ["--"]:
        operands = operands[1:]
    return operands[0] if len(operands) >= 2 and operands[0] != "-" else None


def _leading_options(command: str, args: list[str]) -> list[str]:
    """A scheduler command's own options: those before its first positional word (the script or program)."""
    short, long_ = (_PBS_VALUE_SHORT, _NO_LONG) if command == "qsub" else (_SLURM_VALUE_SHORT, _SLURM_VALUE_LONG)
    opts: list[str] = []
    k = 0
    while k < len(args):
        a = args[k]
        if (r := _REDIRECT.fullmatch(a)) is not None:
            k += 1 if r.group(1) else 2
            continue
        if a == "--" or not a.startswith("-") or a == "-":
            break
        opts.append(a)
        k += 2 if (len(a) == 2 and a[1] in short) or a in long_ else 1
    return opts


def _starts_job(command: str, args: list[str], inside_job: bool) -> bool:
    """Whether `command args…` starts a NEW job: not a help/version/--test-only query, and not an `srun` step in an
    allocation that already exists (the block's own job, or one named with --jobid)."""
    if command == "srun" and inside_job:
        return False
    opts = _leading_options(command, args)
    if any(o in _INFO_FLAGS[command] for o in opts):
        return False
    return not (command == "srun" and any(o == "--jobid" or o.startswith("--jobid=") for o in opts))


class _Call(NamedTuple):
    name: str          # sbatch / qsub / salloc / srun; "" for a part not read
    args: list[str]
    direct: bool       # its exit code is the line's: not under `timeout`/`xargs`, not inside `bash -c`/`eval`/`find`
    unread: str = ""   # why a part was not read (`_TOO_DEEP`, `_FROM_PIPE`): not known to start no job


_UNREAD_DEEP = _Call("", [], False, _TOO_DEEP)    # a part nested past _MAX_DEPTH
_UNREAD_PIPE = _Call("", [], False, _FROM_PIPE)   # commands a shell, `source` or `eval` reads from a pipe
# Wrappers whose exit code is not the wrapped command's: `timeout` (124 on a timeout), `xargs` (123 for any failure).
_OWN_EXIT_HIDDEN = frozenset({"timeout", "xargs"})


def _with_stdin(script: str, cmd: _Simple) -> str | None:
    """`script` with what its command reads on stdin put in where it is read (`_STDIN`): its here-document's or
    here-string's text, else nothing — or None when that stdin is a pipe, whose text is not known here."""
    if _STDIN not in script:
        return script
    if cmd.stdin is not None:
        return script.replace(_STDIN, cmd.stdin)
    return None if cmd.piped else script.replace(_STDIN, "")


def _script_call(script: str, cmd: _Simple, depth: int, inside_job: bool, bodies: bool) -> _Call | None:
    """The first submit a command line run by another command makes (`bash -c`, `eval`, `su -c`, `trap`, a shell or
    `source` reading stdin): never direct. _UNREAD_PIPE when that line comes through a pipe."""
    text = _with_stdin(script, cmd)
    if text is None:
        return _UNREAD_PIPE
    inner = _first_call(text, depth + 1, inside_job, bodies)
    return inner._replace(direct=False) if inner else None


def _submit_call(cmd: _Simple, depth: int, inside_job: bool, bodies: bool = False) -> _Call | None:
    """The submit command one simple command runs, with its arguments — past keywords, `coproc`, VAR=value,
    redirections and wrappers; into the command line `bash -c`, `eval`, `su -c`, `flock … -c`, `script -c`, `env -S`
    and `trap` run, a shell or `source` reading stdin, and `find -exec` (`bodies`: as `_group`). A part not read:
    `_UNREAD_DEEP`, `_UNREAD_PIPE`. A reserved word (`if`, `!`, `{`, `coproc`) is one only where bash reads one: first,
    after another, or after `time` — `nohup coproc qsub` runs a program named coproc; and after a wrapper that starts a
    program, `eval`, `source`, `.`, `trap` and `builtin` are no command at all."""
    words = cmd.words
    k, direct, keywords, builtins = 0, True, True, True
    xargs_input: _Simple | None = None   # under xargs: what xargs reads, which becomes the command's last arguments
    while k < len(words):
        w, base = words[k], words[k].rsplit("/", 1)[-1]
        if keywords and w in _LEADING_KEYWORDS:
            k += 1
        elif keywords and w == "coproc":   # bash 4+: `coproc qsub a.sh`; a NAME only before a compound command
            if words[k + 1 : k + 2] and words[k + 1] in _COMPOUND:
                k += 1
            elif words[k + 2 : k + 3] and words[k + 2] in _COMPOUND:
                k += 2
            else:   # a simple command: its first word is its name, whatever it is (`coproc ! x` runs `!`)
                k, keywords = k + 1, False
        elif _ASSIGNMENT.match(w):
            k, keywords = k + 1, False
        elif (r := _REDIRECT.fullmatch(w)) is not None:
            k, keywords = k + (1 if r.group(1) else 2), False
        elif base in _COMMAND_OPTION and (line := _command_option(words[k + 1 :])) is not None:
            return _script_call(line, cmd, depth, inside_job, bodies)   # `su -c '…'`, `script -qc '…'`
        elif base in _WRAPPERS:
            own = list(itertools.takewhile(lambda a: a.startswith("-"), words[k + 1 :]))
            if base == "command" and {"-v", "-V"} & set(own):
                return None  # `command -v sbatch` looks the name up; it runs nothing
            if base == "env":
                words = words[: k + 1] + _env_split(words[k + 1 :])
            if base == "xargs" and not any(a.startswith(("-a", "--arg-file")) for a in own):
                # its stdin is its arguments: the command reads no pipe (an inner xargs's input is the outer's)
                xargs_input, cmd = xargs_input or cmd, _Simple(cmd.words)
            direct = direct and base not in _OWN_EXIT_HIDDEN
            builtins = builtins and base in _RUN_BUILTINS
            k, keywords = _past_wrapper(words, k + 1, base), base == "time"
            if base == "flock" and (line := _command_option(words[k : k + 2])) is not None:
                return _script_call(line, cmd, depth, inside_job, bodies)   # `flock FILE -c '…'`
        else:
            break
    if k >= len(words):
        return None
    name, args = words[k].rsplit("/", 1)[-1], words[k + 1 :]
    if name in _SUBMIT_COMMANDS:
        return _Call(name, args, direct) if _starts_job(name, args, inside_job) else None
    if name in _LINE_BUILTINS and not builtins:
        return None
    if name in _SHELLS:  # `bash -lc 'module load slurm; sbatch job.sh'`; `bash <<EOF`, `… | bash`: stdin
        script = next((args[j + 1] for j, a in enumerate(args[:-1]) if _DASH_C.fullmatch(a)), None)
        if script is None and xargs_input is not None and args and _DASH_C.fullmatch(args[-1]):
            return _script_call(_STDIN, xargs_input, depth, inside_job, bodies)   # `… | xargs bash -c`: its line
        if script is None and _reads_stdin(args):
            script = _STDIN
        return _script_call(script, cmd, depth, inside_job, bodies) if script else None
    if name in ("source", "."):  # `source /dev/stdin <<'EOF'`
        target = next((a for a in args if not _REDIRECT.fullmatch(a)), None)
        return _script_call(_STDIN, cmd, depth, inside_job, bodies) if target in _STDIN_FILES else None
    if name == "eval":
        return _script_call(" ".join(args), cmd, depth, inside_job, bodies)
    if name == "trap":  # `trap 'qsub a.sh' EXIT`
        action = _trap_action(args)
        return _script_call(action, cmd, depth, inside_job, bodies) if action else None
    if name == "find":  # `find . -name '*.sh' -exec sbatch {} \;`
        for j, a in enumerate(args):
            if a in _FIND_EXEC:
                if depth >= _MAX_DEPTH:
                    return _UNREAD_DEEP
                end = next((e for e in range(j + 1, len(args)) if args[e] in (";", "+")), len(args))
                if found := _submit_call(_Simple(args[j + 1 : end]), depth + 1, inside_job, bodies):
                    return found._replace(direct=False)
    return None


def _first_call(command: str, depth: int, inside_job: bool, bodies: bool = False) -> _Call | None:
    """The first submit call `command` makes; else a part not read (`_UNREAD_DEEP`, `_UNREAD_PIPE`); else None."""
    cmds, cut = _simple_commands(command, depth, bodies)
    unread = _UNREAD_DEEP if cut else None
    for cmd in cmds:
        found = _submit_call(cmd, depth, inside_job, bodies)
        if found is not None and found.name:
            return found
        unread = unread or found
    return unread


def _scheduler_submission(command: str, *, inside_job: bool = False, depth: int = 0) -> str | None:
    """The scheduler command — sbatch, srun, salloc or qsub — with which `command` STARTS a new job, or None.
    `inside_job`: the command runs inside a compute block, where `srun` is a step of the block's own job. Read only at
    a command position, never in a comment, a quoted string, a quoted here-document's body or a function body defined
    here, and not for a help/version/--test-only query of the scheduler's own. Linear in the command's length.
    Precision first: a submission hidden in a script the command runs, behind a variable (`$SB job.sh`), in another
    language (`python -c`) or over `ssh` is missed; a mention (`man sbatch`, `grep sbatch`, `command -v sbatch`)
    never counts. Raises `Unanalysable` when no submit is found and a part could not be read (nested too deep, or
    commands a shell reads from a pipe)."""
    found = _first_call(command, depth, inside_job)
    if found is not None and not found.name:
        raise Unanalysable(found.unread)
    return found.name if found else None


def _waits(command: str, args: list[str]) -> bool:
    """`sbatch --wait` / `qsub -W block=true` wait for the JOB: their exit code is the job's, not the submission's."""
    opts = _leading_options(command, args)
    if command == "qsub":
        return any(o.startswith("-W") for o in opts) and any("block=true" in a for a in args)
    return command == "sbatch" and ("--wait" in opts or "-W" in opts)


def _submission(command: str, *, inside_job: bool = False, bodies: bool = False) -> Submission | None:
    """The scheduler job `command` starts by hand (see `_scheduler_submission`), how many submit calls the line makes,
    and whether the line's exit code is that one submission's own answer: the line's LAST command, its only submit,
    run directly (not under `timeout`/`xargs`/`bash -c`), not waiting for the job (then the exit code is the job's).
    `bodies`: the bodies of the functions the line defines are read too (a swarm node's guard). Raises `Unanalysable`
    when no submit is found and a part of the line could not be read (nested too deep, or commands a shell reads from
    a pipe): not known to start no job. A submit found elsewhere on the line is the answer all the same."""
    cmds, cut = _simple_commands(command, bodies=bodies)
    found = [c for cmd in cmds if (c := _submit_call(cmd, 0, inside_job, bodies)) is not None]
    calls = [c for c in found if c.name]
    if not calls:
        if unread := next((c.unread for c in found), _TOO_DEEP if cut else ""):
            raise Unanalysable(unread)
        return None
    top = _group(_lex(command).toks)
    last = _submit_call(top[-1], 0, inside_job) if top else None
    own_exit = len(calls) == 1 and last is not None and last.direct and not _waits(last.name, last.args)
    return Submission(calls[0].name, len(calls), own_exit, tuple(c.name for c in calls))


def _submission_refused(sub: Submission, exit_code: int | None, stdout: str) -> bool:
    """May the result say the scheduler REFUSED the job (none was created)? Only when the line's exit code is the one
    sbatch/qsub call's own answer (`Submission.own_exit`), it is non-zero, and no job receipt was printed — a loop or a
    dependency chain whose last submit failed, a failing check after a submit, or a `timeout` may still have queued
    jobs."""
    return (sub.command in ("sbatch", "qsub") and sub.own_exit and exit_code not in (0, None)
            and not _RECEIPT.search(stdout or ""))


