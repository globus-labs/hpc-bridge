from __future__ import annotations

import base64
import math
import re
import secrets
import shlex
from dataclasses import dataclass

_VALID_SESSION_ID = re.compile(r"^[A-Za-z0-9_-]{1,64}$")

# Scheduler/runtime-injected vars that must never be carried across calls: they belong to
# the *current* allocation, so persisting them would freeze a past job/node and replay it
# (e.g. `$SLURM_JOB_ID` reporting a stale block). Expressed as a bash `case` glob over
# variable NAMES (applied in wrap() below). Belt-and-suspenders next to the ambient-diff:
# this also self-heals a `.env` already dirtied by an older build.
# NB: HOSTNAME (scheduler/compute-node injected) is filtered, but NOT bare HOST — that's a
# common user var (e.g. HOST=0.0.0.0 for a dev server) we must let the session persist.
# Nor what hpc-bridge itself tells the commands of ONE job or node: where to write their metrics (HPCB_METRICS_*), and
# the names kept for its services and its fabric address. Carried into the next job, each would name the last one's
# (counterpart._SKIP_ENV: the same names, for the sessions a node keeps).
_VOLATILE_NAME_GLOBS = "SLURM*|HOSTNAME|PBS_*|PMI_*|OMPI_*|FLUX_*|HPCB_METRICS_*|HPCB_SERVICES_*|HPCB_FABRIC_HOST"

# -- the wrong-block guard ---------------------------------------------------------------------------------------------
# The scheduler job a worker runs in: Slurm's or PBS's job id, empty on a LocalProvider block. The canary reports this
# SAME expression as HPCB_JOB (runner._CANARY_CMD), which is where a block's `block_job` comes from. NB a worker that a
# PBS site starts on a SISTER node (mpiexec / pbsdsh) may not inherit PBS_JOBID: there the expression is empty and a
# command runs unguarded, as on a block with no job — the canary, which can land on any worker, says the same.
JOB_ID_EXPR = "${SLURM_JOB_ID:-${PBS_JOBID:-}}"
# A read that can hang — a scheduler RPC with its server down, `nvidia-smi` on a GPU fallen off the bus — runs through
# `__hb_capped`, which waits for it at most READ_CAP_S (the meter's own bound for one scheduler read) and prints its
# output only when it finished and succeeded: a slow but healthy read still fits; a cut or failed one prints nothing
# and returns non-zero, so its answer is unknown — never a partial one (a cut `stime` had read as 2020 and been cached
# for the block). Uncapped, one hung read in the canary took its whole walltime, past the client's wait, so every
# fresh check of a billing block read "allocating" (review 2026-12, #9).
# - The read writes to a temp file and runs in the background, and the shell only polls it: a reader that outlives its
#   kill — stuck in the driver (D state), or a child of it outside its process group still holding its output — can
#   hold neither a pipe nor a wait. Where coreutils `timeout` exists it runs the read (TERM at the cap, KILL a second
#   later); a read still there after that is KILLed with its process group (`timeout` leads one) and left behind.
# - Where no temp file can be made (a TMPDIR the node lacks) the read still runs, under `timeout` alone.
# - `__hb_reads_until` (an epoch, when set): no read waits past it. The canary sets it, so all its reads together fit
#   inside its own walltime (runner.CANARY_READS_S).
READ_CAP_S = 15
CAPPED_SH = r"""__hb_capped() {
  __hb_cap_s=@@CAP@@
  if [ -n "${__hb_reads_until:-}" ]; then
    __hb_cap_n=$(( __hb_reads_until - $(date +%s) ))
    [ "$__hb_cap_n" -lt "$__hb_cap_s" ] && __hb_cap_s=$__hb_cap_n
  fi
  [ "$__hb_cap_s" -ge 1 ] || return 124
  if ! __hb_cap_f=$(mktemp "${TMPDIR:-/tmp}/hpcb-read.XXXXXX" 2>/dev/null); then
    if command -v timeout >/dev/null 2>&1; then __hb_cap_o=$(timeout -k 1 "$__hb_cap_s" "$@" 2>/dev/null)
    else __hb_cap_o=$("$@" 2>/dev/null); fi && printf '%s\n' "$__hb_cap_o"
    return
  fi
  if command -v timeout >/dev/null 2>&1; then
    timeout -k 1 "$__hb_cap_s" "$@" > "$__hb_cap_f" 2>/dev/null &
  else
    "$@" > "$__hb_cap_f" 2>/dev/null &
  fi
  __hb_cap_p=$!
  __hb_cap_e=$(( $(date +%s) + __hb_cap_s + 1 ))
  while kill -0 "$__hb_cap_p" 2>/dev/null && [ "$(date +%s)" -lt "$__hb_cap_e" ]; do
    sleep 0.1 2>/dev/null || sleep 1
  done
  if kill -0 "$__hb_cap_p" 2>/dev/null; then
    kill -KILL -- "-$__hb_cap_p" 2>/dev/null || kill -KILL "$__hb_cap_p" 2>/dev/null
    __hb_cap_r=124
  else
    wait "$__hb_cap_p"; __hb_cap_r=$?
  fi
  [ "$__hb_cap_r" -eq 0 ] && cat "$__hb_cap_f" 2>/dev/null
  rm -f "$__hb_cap_f"
  return "$__hb_cap_r"
}
""".replace("@@CAP@@", str(READ_CAP_S))
# The block's remaining walltime, read from inside it (batch phase 1, spike S8): sets `__hb_rem` to whole seconds, or
# leaves it empty (unknown). Slurm: SLURM_JOB_END_TIME, exact with no RPC; else `squeue -h -j <job> -o %L` (+1 s: it
# rounds down). PBS: `qstat -f` stime + Resource_List.walltime (never resources_used.walltime, which lags). The block's
# END time is cached once per block on node-local ${TMPDIR:-/tmp}, so the next task there asks nothing — in this user's
# own directory there (`hpcb-<uid>`, made 0700), read and written only while this user owns it and nobody else can
# write it: a shared TMPDIR's predictable name let another user plant an end that overstated the time left (code review
# 2026-12). No job id (the login shape) is unknown — `squeue -j ""` answers rc 0 and nothing. POSIX sh plus bash's $(…);
# bash 3.2 runs it too. Each scheduler read is capped (`CAPPED_SH`): one that hangs leaves the remaining time unknown,
# never the task held.
REMAINING_SH = (
    CAPPED_SH + '__hb_rem=""; __hb_j="${SLURM_JOB_ID:-${PBS_JOBID:-}}"; '
    'if [ -n "$__hb_j" ]; then '
    '__hb_now=$(date +%s); '
    '__hb_cd="${TMPDIR:-/tmp}/hpcb-$(id -u 2>/dev/null)"; mkdir -m 700 "$__hb_cd" 2>/dev/null; __hb_c=""; '
    'if [ -d "$__hb_cd" ] && [ ! -L "$__hb_cd" ] && [ -O "$__hb_cd" ]; then '
    'case "$(ls -ld "$__hb_cd" 2>/dev/null)" in d????-??-*) '
    '__hb_c="$__hb_cd/end-$(printf %s "$__hb_j" | tr -c "A-Za-z0-9._-" _)";; esac; fi; '
    '__hb_end="${SLURM_JOB_END_TIME:-}"; '
    'case "$__hb_end" in ""|*[!0-9]*) [ -n "$__hb_c" ] && __hb_end=$(cat "$__hb_c" 2>/dev/null);; esac; '
    'case "$__hb_end" in ""|*[!0-9]*) __hb_end="";; esac; '
    'if [ -z "$__hb_end" ] && [ -n "${SLURM_JOB_ID:-}" ]; then '
    '__hb_s=$(__hb_capped squeue -h -j "$SLURM_JOB_ID" -o %L 2>/dev/null | head -n 1 | awk \'{ s=$1; d=0; '
    'if (index(s,"-")) { d=substr(s,1,index(s,"-")-1); s=substr(s,index(s,"-")+1) } '
    'if (s !~ /^[0-9:]+$/ || d !~ /^[0-9]*$/) exit 1; n=split(s,a,":"); t=0; for (i=1;i<=n;i++) t=t*60+a[i]; '
    'print d*86400+t }\'); '
    'case "$__hb_s" in ""|*[!0-9]*) ;; *) __hb_end=$((__hb_now + __hb_s + 1));; esac; fi; '
    'if [ -z "$__hb_end" ] && [ -n "${PBS_JOBID:-}" ]; then '
    '__hb_qstat=$(__hb_capped qstat -f "$PBS_JOBID" 2>/dev/null); '
    '__hb_st=$(printf "%s\\n" "$__hb_qstat" | sed -n "s/^ *stime = //p" | head -n 1); '
    '__hb_w=$(printf "%s\\n" "$__hb_qstat" | sed -n "s/^ *Resource_List.walltime = //p" | head -n 1 | '
    'awk -F: \'NF==3{print $1*3600+$2*60+$3}\'); '
    # each part on its own: GNU (and uutils) `date -d ""` is today's midnight, rc 0, and an empty walltime counts 0 in
    # $(( )) — a qstat that says nothing had given a block that "ended" this morning (CI, Linux, 2026-12-02)
    '__hb_t0=""; if [ -n "$__hb_st" ]; then __hb_t0=$(date -d "$__hb_st" +%s 2>/dev/null); fi; '
    'case "$__hb_t0" in ""|*[!0-9]*) ;; *) case "$__hb_w" in ""|*[!0-9]*) ;; '
    '*) __hb_end=$((__hb_t0 + __hb_w));; esac;; esac; fi; '
    'case "$__hb_end" in ""|*[!0-9]*) ;; *) [ -n "$__hb_c" ] && printf %s "$__hb_end" > "$__hb_c" 2>/dev/null; '
    '__hb_rem=$((__hb_end - __hb_now));; esac; '
    'fi'
)
# hpc-bridge's own endpoint venv — the venv the endpoint's worker runs from, which its env_setup and worker_init
# activate (endpoint_venv's line: VIRTUAL_ENV, and its `bin` first on PATH; a registry entry's worker venv
# `…/gce-venv-<gce>-py<X.Y>` the same way) — is never a user command's (the Anvil live test, F4: `uv pip install`
# targets $VIRTUAL_ENV, and a bare `pip install` the first pip on PATH, so either wrote into the worker's own venv).
# Known by its arch marker (endpoint_venv.ARCH_MARKER, written by every build) or by hpc-bridge's `gce-venv` names;
# any other venv — the user's own, a BYO endpoint's — is left as it is. VIRTUAL_ENV goes when it names one, and EVERY
# PATH entry `<d>/bin` whose `<d>` is one leaves PATH — not only the current venv's (review round 1: a `.env` an earlier
# command persisted — before this fix, or before an endpoint version or Python bump — carries an OLDER keyed venv's
# bin). PATH is rewritten only when an entry goes. Run first (the wrappers' own tools come from the node, never from
# the venv: nothing of hpc-bridge's in a command needs it), and again after the session's `.env`. Globbing is off and
# IFS restored (or left unset) around it. The canary is never wrapped: it reports the worker's own python and dill.
ENDPOINT_VENV_SCRUB = (
    'if [ -n "${VIRTUAL_ENV:-}" ] && { [ -f "$VIRTUAL_ENV/.hpcb-arch" ] || case "${VIRTUAL_ENV%/}" in '
    "(*/gce-venv|*/gce-venv-*) true;; (*) false;; esac; }; then\n"
    "  unset VIRTUAL_ENV VIRTUAL_ENV_PROMPT\n"
    "fi\n"
    '__hb_vp=""; __hb_vd=""; __hb_vf=0; case $- in (*f*) __hb_vf=1;; esac\n'
    'if [ -n "${IFS+x}" ]; then __hb_vo=$IFS; __hb_vz=1; else __hb_vz=0; fi\n'
    # one `:` more, so splitting keeps a trailing empty entry (the current directory): it drops a trailing empty field
    "set -f; IFS=:; __hb_vq=$PATH:\n"
    "for __hb_vx in $__hb_vq; do\n"
    '  case "${__hb_vx%/}" in (*/bin)\n'
    '    __hb_vy=${__hb_vx%/}; __hb_vy=${__hb_vy%/bin}\n'
    '    if [ -f "$__hb_vy/.hpcb-arch" ]; then __hb_vd=1; continue; fi\n'
    '    case "$__hb_vy" in (*/gce-venv|*/gce-venv-*) __hb_vd=1; continue;; esac;;\n'
    "  esac\n"
    '  __hb_vp="$__hb_vp:$__hb_vx"\n'
    "done\n"
    'if [ "$__hb_vz" = 1 ]; then IFS=$__hb_vo; else unset IFS; fi\n'
    '[ "$__hb_vf" = 1 ] || set +f\n'
    '[ -z "$__hb_vd" ] || PATH=${__hb_vp#:}\n'
    "unset __hb_vp __hb_vd __hb_vf __hb_vo __hb_vz __hb_vx __hb_vy __hb_vq\n"
)

# A command sent for one block must not run on another. The block the user confirmed spend for can be replaced
# (released, cancelled, preempted) between two commands, and a command sent while its last proof of life is fresh
# (CANARY_TTL_S) is not checked first, so it would run on the replacement unasked (live 2026-10-13: job 112 scancel'd,
# `sleep 75` ran on job 113). So the wrapper refuses first: when the worker's job is set and is not the expected one, it
# prints ONE line, `HPCB_WRONG_BLOCK <nonce> <job>`, to stderr and exits 86 — before the cd, the session state and the
# command. POSIX sh, so it holds whatever the rest of the wrapper needs.
#
# Read back by the line carrying THIS dispatch's nonce, wherever it sits on stderr (`refusal`). Other lines come before
# it — a shell's start-up (a setlocale warning, BASH_ENV, a conda libtinfo note) — and after it: the SDK's own sandbox
# warning on an endpoint without task sandboxing (a facility's, NCSA Delta's) is flushed AFTER the child's output, and a
# `set -x` (`+ exit 86`) or an EXIT trap prints after the marker too. A first-line rule lost the refusal to the first
# kind, a last-line rule to the second. The nonce, not the position, is what output cannot forge: a command never saw
# it (it would have to read its own wrapper, $BASH_EXECUTION_STRING, on purpose).
WRONG_BLOCK_MARKER = "HPCB_WRONG_BLOCK"
WRONG_BLOCK_EXIT = 86
_GUARD_TEMPLATE = (
    f"__hb_job={JOB_ID_EXPR}\n"
    'if [ -n "$__hb_job" ] && [ "$__hb_job" != @@EXPECT@@ ]; then\n'
    f"  printf '{WRONG_BLOCK_MARKER} @@NONCE@@ %s\\n' \"$__hb_job\" >&2; exit {WRONG_BLOCK_EXIT}\n"
    "fi\n"
)
_NONCE = re.compile(r"[0-9a-f]{16,64}")
# What a job id may hold before it is named in a notice: Slurm (`123`, `123_4`, `123+0`) and PBS (`123.server.domain`,
# `123[4].server`) ids, starting with a digit as the canary's do, and bounded. Anything else is "a job hpc-bridge cannot
# read", never echoed.
_JOB_ID = re.compile(r"[0-9][A-Za-z0-9._+:\[\]-]{0,95}")


@dataclass(frozen=True)
class Guard:
    """The wrong-block guard of ONE dispatch: the block job it must run in, and a fresh nonce only its refusal
    carries. The server keeps it with the dispatch (and a poll handle, TaskHandle.guard) to read the result back."""

    job: str
    nonce: str

    def __post_init__(self) -> None:
        if not _NONCE.fullmatch(self.nonce):  # spliced into the guard's printf format: hex only
            raise ValueError(f"invalid guard nonce {self.nonce!r}")

    @classmethod
    def new(cls, job: str) -> Guard:
        return cls(job, secrets.token_hex(8))


@dataclass(frozen=True)
class Refusal:
    """A guarded command the worker refused: it did NOT run. `job`: the job it reached, or None when that id is not one
    hpc-bridge can read (then it is never put in a notice)."""

    job: str | None


def _guard(guard: Guard | None) -> str:
    if guard is None:
        return ""
    return _GUARD_TEMPLATE.replace("@@EXPECT@@", shlex.quote(guard.job)).replace("@@NONCE@@", guard.nonce)


def guard_prefix(guard: Guard | None) -> str:
    """The wrong-block guard as a script's first lines (a batch task's wrapper carries it too)."""
    return _guard(guard)


def refusal(exit_code: int | None, stderr: str, guard: Guard) -> Refusal | None:
    """The guard's refusal of this dispatch, or None when the command ran: exit 86, and a stderr line — any — that is
    `HPCB_WRONG_BLOCK <this nonce> <job>`. A command that exits 86 by itself, or prints a marker without the nonce, is
    an ordinary result."""
    if exit_code != WRONG_BLOCK_EXIT:
        return None
    head = f"{WRONG_BLOCK_MARKER} {guard.nonce} "
    line = next((ln.strip() for ln in stderr.splitlines() if ln.strip().startswith(head)), None)
    if line is None:
        return None
    job = line[len(head):].strip()
    if job == guard.job:  # the guard never refuses the job it expects
        return None
    return Refusal(job if _JOB_ID.fullmatch(job) else None)


@dataclass(frozen=True)
class Session:
    """A persistent shell session backed by cwd/env files on the shared filesystem.

    `root` is a directory the worker can read/write (e.g. $SCRATCH on HPC, or
    ~/.hpc-bridge locally). Each session keeps its working directory and exported
    environment in `<root>/sessions/<session_id>/{.cwd,.env}` so they survive the
    fresh-subprocess model of Globus Compute ShellFunction.

    `session_id` comes from an untrusted MCP parameter, so it is validated against a
    strict allowlist to prevent path traversal (`../`) and shell-metacharacter abuse.
    """

    session_id: str
    root: str

    def __post_init__(self) -> None:
        if not _VALID_SESSION_ID.match(self.session_id):
            raise ValueError(
                f"invalid session_id {self.session_id!r}: must match [A-Za-z0-9_-]{{1,64}}"
            )

    @property
    def state_dir(self) -> str:
        return f"{self.root}/sessions/{self.session_id}"

    def quoted_state_dir(self) -> str:
        """The state dir as a shell word safe to splice into the wrapper.

        A root may be written relative to the worker's home — ``$HOME/...``, ``${HOME}/...`` or
        ``~/...`` — for a facility whose local username we CANNOT know client-side (a multi-user
        endpoint maps our Globus identity to a local account the facility owns; the SSH path, by
        contrast, resolves ``{user}`` from the login name). Quoting such a root whole would make
        ``'$HOME/...'`` a literal string — no expansion, so ``mkdir`` fails — so we emit
        ``"$HOME"'/rest'``: the variable expands on the worker, the remainder stays quoted.
        Anything else is quoted whole, exactly as before.
        """
        for prefix in ("$HOME/", "${HOME}/", "~/"):
            if self.state_dir.startswith(prefix):
                return '"$HOME"' + shlex.quote("/" + self.state_dir[len(prefix):])
        return shlex.quote(self.state_dir)


_WRAP_TEMPLATE = r"""@@SCRUB@@umask 077
mkdir -p @@SD@@
__hb_cwd=$(cat @@SD@@/.cwd 2>/dev/null)
if [ -n "$__hb_cwd" ]; then cd "$__hb_cwd" 2>/dev/null || cd @@SD@@; else cd @@SD@@; fi
# Snapshot every exported var IN THIS SHELL — its value copied to <prefix><NAME> (never exported), its name listed in
# the variable named by $2 — so every comparison below is a string test: record-safe for multi-line values and trailing
# newlines alike (a line diff on raw `export -p` corrupted multi-line values and broke the next `. .env`), with no file
# and no process per variable (review U10: one `compgen` per snapshot; the base64-and-grep form took ~1 s a command
# with a hundred exported vars, twice that with an env).
__hb_snap() {
  local __hb_k __hb_l=" " IFS=$' \t\n'
  for __hb_k in $(compgen -A export); do
    printf -v "$1$__hb_k" '%s' "${!__hb_k}"
    __hb_l="$__hb_l$__hb_k "
  done
  printf -v "$2" '%s' "$__hb_l"
}
__hb_snap __hb_B_ __hb_BN
[ -f @@SD@@/.env ] && . @@SD@@/.env 2>/dev/null
@@SCRUB@@@@ENV@@@@OPEN@@eval "$(printf %s @@B64@@ | base64 -d)"@@TEE@@
__hb_rc=$?
@@RESULT@@pwd >| @@SD@@/.cwd.hb"$$" 2>/dev/null
# The persist loops run in a known shell state whatever the command left (review NS8: its `set -x` would trace every
# value, `set -a` export the wrapper's own variables, an `IFS=:` join every name into one word, a nocasematch match
# names loosely), restored after; the wrapper's own `__hb_*` variables are never the session's.
__hb_so=$-; if [ -n "${IFS+x}" ]; then __hb_sifs=$IFS; __hb_sifz=1; else __hb_sifz=0; fi
__hb_sncm=0; shopt -q nocasematch 2>/dev/null && __hb_sncm=1
set +x +a +e +u; IFS=$' \t\n'; shopt -u nocasematch 2>/dev/null
# Persist only vars the command added/changed vs the ambient baseline (__hb_B_*), dropping scheduler runtime vars
# (@@VOLATILE@@). `printf %q` keeps each record single-line and re-sourceable even for multi-line values, so the
# persisted .env can never corrupt the next source. The wrapper's own writes are `>|`: a noclobber the command set
# never stops them. Both go to files of this shell's own first (`.cwd.hb$$`, `.env.hb$$`) and are then renamed into
# place, the two renames last and together: a wrapper killed while it writes (a stop, a ceiling) leaves the session's
# cwd and env as they were, never a truncated .env (review round 1 of #386, K1: a 20000-line .env read 0 lines).
{
  for __hb_n in $(compgen -A export); do
    case "$__hb_n" in @@VOLATILE@@|__hb_*) continue;; esac
    __hb_x="__hb_B_$__hb_n"
@@ENVKEEP@@    case "$__hb_BN" in *" $__hb_n "*) [[ "${!__hb_n}" == "${!__hb_x}" ]] && continue;; esac
    printf 'export %s=%q\n' "$__hb_n" "${!__hb_n}"
  done
@@ENVGONE@@} >| @@SD@@/.env.hb$$ 2>/dev/null
mv -f @@SD@@/.cwd.hb$$ @@SD@@/.cwd 2>/dev/null || rm -f @@SD@@/.cwd.hb$$ 2>/dev/null
mv -f @@SD@@/.env.hb$$ @@SD@@/.env 2>/dev/null || rm -f @@SD@@/.env.hb$$ 2>/dev/null
if [ "$__hb_sifz" = 1 ]; then IFS=$__hb_sifs; else unset IFS; fi
[ "$__hb_sncm" = 0 ] || shopt -s nocasematch
case "$__hb_so" in *a*) set -a;; esac; case "$__hb_so" in *e*) set -e;; esac; case "$__hb_so" in *u*) set -u;; esac
@@EXIT@@case "$__hb_so" in *x*) set -x;; esac
exit "$__hb_rc"
"""

# The session's env (block environments, hpc_bridge.envs), activated AFTER the session's own .env (so it wins over a
# PATH an earlier command persisted) and between two snapshots (__hb_P_: before it, __hb_A_: after it): what the
# activation alone changed is never persisted — a var the command left as the activation set it is saved as the session
# had it (or not at all), so a switch of env (or none) leaves nothing of the old one behind; and a var the activation
# UNSET (a venv's PYTHONHOME, a `module purge`) that the command left unset is saved as the session had it (review N4).
# A var the command itself changed after the activation is saved as it is (a PATH it edited keeps the env's bin in it:
# said in the docs).
_ENV_PRE = "__hb_snap __hb_P_ __hb_PN\n"
_ENV_POST = "__hb_snap __hb_A_ __hb_AN\n"
_ENV_KEEP = r"""    case "$__hb_AN" in *" $__hb_n "*)
      __hb_y="__hb_A_$__hb_n"
      if [[ "${!__hb_n}" == "${!__hb_y}" ]]; then
        __hb_p="__hb_P_$__hb_n"
        case "$__hb_PN" in
          *" $__hb_n "*)
            if [[ "${!__hb_y}" != "${!__hb_p}" ]]; then
              case "$__hb_BN" in *" $__hb_n "*) [[ "${!__hb_p}" == "${!__hb_x}" ]] && continue;; esac
              printf 'export %s=%q\n' "$__hb_n" "${!__hb_p}"
              continue
            fi;;
          *) continue;;
        esac
      fi;;
    esac
"""
_ENV_GONE = r"""  for __hb_n in $__hb_PN; do
    case "$__hb_n" in @@VOLATILE@@|__hb_*) continue;; esac
    case "$__hb_AN" in *" $__hb_n "*) continue;; esac
    [ -n "${!__hb_n+x}" ] && continue
    __hb_p="__hb_P_$__hb_n"; __hb_x="__hb_B_$__hb_n"
    case "$__hb_BN" in *" $__hb_n "*) [[ "${!__hb_p}" == "${!__hb_x}" ]] && continue;; esac
    printf 'export %s=%q\n' "$__hb_n" "${!__hb_p}"
  done
"""


# The interactive result kept in the session dir (batch phase 1: poll_task by Globus task id, spike S2): the command's
# stdout passes through `tee` as it always did, its last 4 kB also go to `results/<key>/tail`, and its exit status to
# `results/<key>/rc` — readable after the service's 30-minute window and after a restart that lost the handle.
# GNU's `tee` where there are two (Ubuntu from 25.10: `tee` is uutils' there, which can crash as it starts, the command
# then dead of SIGPIPE or its output lost: row_wrapper.sh).
# The `tee` is no child of the command's shell: the substitution's own shell (`__hb_tp`) starts it in the background,
# writes its pid to `results/<key>/tee` and ends. From 5.1 on, bash's plain `wait` waits for process substitutions too,
# and the `tee` ends only when the command does: until 2026-12-27 `a & b & wait` hung there until its time was up.
# (`<&0`: a background command's stdin is /dev/null otherwise.)
# bash 5 (not 4.4, nor macOS's 3.2) keeps its own end of the pipe open beside the command's stdout, as fd 63 (`> >(…)`
# is `> /dev/fd/63`), and every program the command starts inherits it. So a program left running held the `tee` though
# its output was elsewhere (`nohup prog > log 2>&1 &`), and until 2026-12-28 such a command took TEE_WAIT_S longer. That
# end is pointed at /dev/null as the command begins. Not closed: bash counts its number as taken until the command is
# over, and would keep open, in the command's own shell, a `>(…)` or `<(…)` of the command's that got it. It is the
# highest number that was free: 62 inside another such command. (`-ef`: the same pipe as stdout's.)
_RESULT_OPEN = ("{ __hb_tp=$!; for ((__hb_n=63; __hb_n > 3; __hb_n--)); do "
                "[ \"/proc/self/fd/$__hb_n\" -ef /proc/self/fd/1 ] || continue; "
                "builtin eval \"exec $__hb_n>/dev/null\"; break; done; ")
_RESULT_TEE = ("; } > >(__hb_tee=tee; __hb_tail=tail; command -v gnutee >/dev/null 2>&1 && __hb_tee=gnutee; "
               "command -v gnutail >/dev/null 2>&1 && __hb_tail=gnutail; "
               '"$__hb_tee" >("$__hb_tail" -c 4096 > @@SD@@/results/@@KEY@@/tail 2>/dev/null) <&0 & '
               "echo \"$!\" >| @@SD@@/results/@@KEY@@/tee)")
# The `tee` runs beside the shell, and whoever waits for the shell reads its stdout as soon as it has gone
# (ShellFunction, a node's program: a file): so the shell ends once the `tee` has passed everything on. Until 2026-12-27
# it did not wait, and about 3 in 100 of the commands that call `exit` themselves, or end under `set -e`, had no output
# (the red test_a_command_s_own_trap_stands[exits] on main). A program left running keeps the `tee` too: one that holds
# the command's stdout, or a shell's loop begun inside a group whose output was sent elsewhere (`{ loop & } > log`: bash
# keeps a copy of the group's own stdout, which no program it runs inherits). So at most TEE_WAIT_S. (The EXIT trap
# closes the shell's own stdout first: from 5.2 on, bash still has the pipe there when a function called `exit`.) By
# `kill -0`, as it is no child of this shell; its trace is nobody's. A command that ends at once may be here before
# the `tee`'s pid is: first until that is written, or its writer has gone without (a full disk), then until the `tee`
# has. One that has ended and was never reaped (process 1 of some containers reaps nothing) has gone too. The command
# may have emptied PATH or unset it, `set -u` on: the system's own `sleep`, never one from the directory it is in. IFS
# may hold digits: `read` would drop the pid's last.
TEE_WAIT_S = 2
_RESULT_READ = ("__hb_nap() {\n"
                f"  [ \"$__hb_i\" -lt {TEE_WAIT_S * 50} ] || return 1\n"
                "  PATH=\"/usr/bin:/bin${PATH:+:$PATH}\" command sleep 0.02; __hb_i=$((__hb_i+1))\n"
                "}\n"
                "__hb_there() {\n"
                "  builtin kill -0 \"$1\" || return 1\n"
                "  __hb_ts=; [ ! -r \"/proc/$1/stat\" ] || IFS= builtin read -r __hb_ts < \"/proc/$1/stat\"\n"
                "  case \"$__hb_ts\" in *\") Z \"*) return 1;; esac\n"
                "}\n"
                "__hb_read() {\n"
                "  [ -n \"${__hb_tp:-}\" ] || return 0\n"
                "  __hb_i=0; __hb_tf=${__hb_rcf%/rc}/tee\n"
                "  while [ ! -s \"$__hb_tf\" ] && __hb_there \"$__hb_tp\" && __hb_nap; do :; done\n"
                "  __hb_tp=; IFS= builtin read -r __hb_tp < \"$__hb_tf\"\n"
                "  [ -n \"$__hb_tp\" ] || return 0\n"
                "  while __hb_there \"$__hb_tp\" && __hb_nap; do :; done\n"
                "  __hb_tp=\n"
                "}\n")
# An EXIT trap, so a command that calls `exit` itself (it runs in this shell) still leaves its status. In a shell that a
# signal ends, `$?` there is the status of whatever it had run last, a 0 as a rule. So the signals a block's end sends
# have traps of their own: TERM (`timeout`, the scheduler), HUP (the kernel's, to a command left stopped when what
# started it is gone), and PIPE, where that end reached the reader of the command's output before its shell. They write
# the status themselves, for a command with an EXIT trap of its own too. bash runs a trap once the child in front has
# ended; one that ignores the signal is waited for, up to the KILL, which leaves no status. A trap the command sets
# for itself (`trap - TERM` too) replaces ours, and then the status is what it makes of it. No one is known to send INT:
# it has none. (`|| :`: under the command's `set -e` a write that fails would end the shell with its own 1.)
# (One with an EXIT trap of its own that calls `exit` as well leaves no status; what started it waits for its `tee`:
# `output_wait`.)
# From there on they are `:`, not ignored: what an EXIT trap starts would ignore them too, `timeout`'s TERM included.
# Only the command's own shell writes, by its pid (`BASHPID`; bash 3.2 has none, and writes as before). From 5.1 on, a
# child it has just forked (`prog &`) still has the EXIT trap, and a signal that comes before the child drops it runs it
# there, with a `$?` of 0. Until 2026-12-31 that 0 landed on the shell's 143 (a TERM to the whole group), or was there
# while the command still ran (`prog & kill $!`).
_ENDED_BY = {"TERM": 143, "HUP": 129, "PIPE": 141}
_ENDS = " ".join(_ENDED_BY)
# The exit codes of a command that a signal ended (137: a KILL). 141 is also what `... | head -1` ends with under
# `pipefail`, with nothing wrong and everything saved: whoever words one must allow for that.
SIGNALLED = (137, *_ENDED_BY.values())
_RESULT_RC = ("__hb_rcf=@@SD@@/results/@@KEY@@/rc\n__hb_me=${BASHPID:-$$}\n" + _RESULT_READ +
              "trap '{ case \"${BASHPID:-$$}\" in \"$__hb_me\") printf \"%s\\n\" \"$?\" >| \"$__hb_rcf\"; exec >&-; "
              "__hb_read;; esac; } 2>/dev/null || :' EXIT\n"
              + "".join(f"trap '__hb_tp=; trap : {_ENDS}; printf \"{rc}\\n\" >| \"$__hb_rcf\" 2>/dev/null || :; "
                        f"exit {rc}' {sig}\n" for sig, rc in _ENDED_BY.items()))
# The command has ended by itself: its status before the persist, which no signal but a KILL cuts short then (nor its
# children: a `compgen` ended by one would leave an empty .env).
_RESULT_DONE = (f"trap '' {_ENDS}\n"
                "printf '%s\\n' \"$__hb_rc\" >| @@SD@@/results/@@KEY@@/rc 2>/dev/null\n")
_RESULT_EXIT = f"trap : {_ENDS}\n{{ __hb_read; }} 2>/dev/null || :\n"
_RESULT_KEY = re.compile(r"^[A-Za-z0-9_-]{1,64}$")
_RESULT_RC_LINE = re.compile(r"^__hb_rcf=.+/results/[A-Za-z0-9_-]{1,64}/rc$", re.M)


def output_wait(command: str) -> str:
    """What the shell that started `command` (a `wrap`ped one) runs once it has ended, before it ends itself: a wait for
    the command's `tee`, at most TEE_WAIT_S, where the wrapper could not wait. That is a command that replaced its shell
    (`exec prog`) or whose own EXIT trap took the wrapper's: it left no `rc`. Until 2026-12-27 nobody waited then, and
    on a busy machine about 1 in 20 of them had no output. Nothing to wait for: a command that keeps no result (""), one
    refused before it made its results dir, one with an `rc` (its wrapper waited, or a signal or a stop ended it)."""
    m = _RESULT_RC_LINE.search(command)
    # (`__hb_tp`: this shell stands for the one that writes the `tee`'s pid, which it cannot name)
    return "" if m is None else (
        f"{m.group()}\nif [ -d \"${{__hb_rcf%/rc}}\" ] && [ ! -e \"$__hb_rcf\" ]; then\n{_RESULT_READ}"
        "__hb_tp=$$; { __hb_read; } 2>/dev/null; fi\n")


# Past its ceiling, how long a killed command may still take to end: the KILL that follows an ignored TERM
# (runner.KILL_GRACE_S) and a little more.
KILL_MARGIN_S = 10

# -- stopping one command (the pilot of 2026-12-16, product finding 1) ------------------------------------------------
# An agent's login-node command whose call the client cancelled (Esc) kept running on the login shape's worker, and the
# cancel that followed queued behind it. A STOPPABLE command (`wrap(stoppable=True)`) leaves its wrapper's pid in its
# own results dir (`results/<key>/pid`) and, before anything else runs, checks for a stop marker there (`results/<key>/
# stop`): one already there (its call cancelled while it was still queued) ends it at once, rc 143, having run nothing.
# `stop_command` is the other half, sent on a channel of hpc-bridge's own: the marker FIRST, then the pid — so a wrapper
# that starts in between sees the marker, and one that started before is found by its pid. It kills only that
# command: the process its pid file names, and only while that process is this user's AND its command line names this
# command's own results dir (its random key: no other command's wrapper carries it, so a recycled pid is never
# taken), and then only that process's descendants — frozen first (STOP), so none can fork or exit in between; TERM,
# then, after STOP_GRACE_S (STOP_SCHED_GRACE_S for a scheduler client), KILL for the ones still there (the same pid
# with the same start time: one that execs is still itself). The wrapper itself is KILLed last (it would run the rest
# of the command), and the command's rc reads 143. A process it started that left the tree before the stop (a daemon
# that detached itself) is no longer the command's and is left, with what it starts meanwhile. A wrapper that had
# ended its command writes its status before it persists,
# and the stop reads it again with the wrapper frozen: one persisting is let go (ENDED), so a stopped command persists
# nothing and an ended one all of it (review round 1 of #386, K1). Every `ps` is capped (K3).
STOP_MARK = "HPCB_STOP"
STOP_GRACE_S = 3
# …and a scheduler client's (salloc, srun on the login node): it hands its allocation back to the scheduler on TERM
STOP_SCHED_GRACE_S = 10
# every process-table read of a stop together (`__hb_capped`): a read stuck in the kernel never holds the worker
STOP_READS_S = 20
_STOP_HEAD = ("printf '%s\\n' \"$$\" >| @@SD@@/results/@@KEY@@/pid 2>/dev/null\n"
              # every process the command starts carries its key in its environment (never persisted: `__hb_*`), so
              # one it starts while a stop ends it is found even once it has left the tree (`stop_command`)
              "export __hb_stopkey=@@KEY@@\n"
              "if [ -e @@SD@@/results/@@KEY@@/stop ]; then\n"
              f"  printf '{STOP_MARK} stopped before it started: its call was cancelled\\n' >&2; exit 143\n"
              "fi\n")
_STOP_KEY_LINE = re.compile(r"^export __hb_stopkey=([A-Za-z0-9_-]{1,64})$", re.M)


def stop_label(command: str) -> str | None:
    """What the command line of the shell that runs `command` must still carry when the command is too long to be on it
    (sent as a file, runner.submit: the line names the file, and carries this as a comment): for a stoppable command,
    its results dir as its own text would have named it (`/results/<key>/`), by which `stop_command` proves its
    wrapper; None for any other."""
    m = _STOP_KEY_LINE.search(command)
    return f"/results/{m.group(1)}/" if m else None


_STOP_SH = r"""__hb_d=@@SD@@/results/@@KEY@@
umask 077; mkdir -p "$__hb_d" 2>/dev/null
if ! : >| "$__hb_d/stop" 2>/dev/null; then echo "@@MARK@@ FAILED cannot write its stop marker"; exit 0; fi
if [ -e "$__hb_d/rc" ]; then echo "@@MARK@@ ENDED"; exit 0; fi
__hb_p=$(cat "$__hb_d/pid" 2>/dev/null)
case "$__hb_p" in ""|*[!0-9]*) echo "@@MARK@@ QUEUED"; exit 0;; esac
__hb_me=$(id -u)
# every process-table read is capped (`__hb_capped`): all of them together finish within @@READS@@ s, so a read stuck
# in the kernel never holds the worker this stop rides; a read that fails or is cut prints nothing
__hb_reads_until=$(( $(date +%s) + @@READS@@ ))
@@CAPPED@@
# the one process the pid file names, only while it is ours and its command line names this command's results dir:
# 0 it is; 1 it is not (gone, another user's, another command line); 2 its read failed or was cut while the process is
# there (`kill -0`: signalable, so ours) — never read as "gone" (review round 2 of #386, C3)
__hb_is() {
  if ! __hb_w=$(__hb_capped ps -ww -o uid= -o args= -p "$1"); then
    kill -0 "$1" 2>/dev/null && return 2
    return 1
  fi
  case "$__hb_w" in *"/results/@@KEY@@/"*) ;; *) return 1;; esac
  [ "$(printf '%s\n' "$__hb_w" | awk '{ print $1; exit }')" = "$__hb_me" ]
}
__hb_is "$__hb_p"; __hb_r=$?
if [ "$__hb_r" = 2 ]; then echo "@@MARK@@ FAILED could not read the process table: nothing was killed"; exit 0; fi
if [ "$__hb_r" != 0 ]; then
  if [ -e "$__hb_d/rc" ]; then echo "@@MARK@@ ENDED"
  # still there and signalable (ours) under that pid, but no longer the wrapper: the command replaced itself (exec) —
  # never proven the command's, so never killed
  elif kill -0 "$__hb_p" 2>/dev/null; then echo "@@MARK@@ GONE replaced"
  else echo "@@MARK@@ GONE"; fi
  exit 0
fi
__hb_held=""
__hb_undo() {   # a read failed midway: everything frozen goes on as it was, nothing killed
  kill -CONT $__hb_held "$__hb_p" 2>/dev/null
  echo "@@MARK@@ FAILED could not read the process table ($1): nothing was killed"
  exit 0
}
kill -STOP "$__hb_p" 2>/dev/null
# frozen: it may have ended its command and begun persisting the session's cwd and env (it writes its status first)
# — it then goes on and persists; a stopped command persists nothing
if [ -e "$__hb_d/rc" ]; then kill -CONT "$__hb_p" 2>/dev/null; echo "@@MARK@@ ENDED"; exit 0; fi
# every process's pid, parent, state, start time and command line, read once a round (ps prints each on one line: a
# newline in a command line reads as a space on Linux, as \012 on BSD; LC_ALL=C: the start time in five words)
__hb_table() { ( LC_ALL=C; export LC_ALL; __hb_capped ps -A -ww -o pid= -o ppid= -o stat= -o lstart= -o args= ); }
# the descendants of $1 in the table on stdin, each as "pid<TAB>start time<TAB>command line" — a process is the one
# tracked while its pid and start time hold, whatever it calls itself since (an exec in a TERM handler: review round 1
# at 434b7d12, item 3); a zombie is never among them (it has ended: only its parent's wait is left)
__hb_tree() {
  awk -v r="$1" 'BEGIN { w = "[^ \t]+[ \t]+"; lead = "^[ \t]*" w w w w w w w w }   # pid ppid stat, 5 of start
    { p = $1; a = $0; kid[$2] = kid[$2] " " p; st[p] = $3; id[p] = $4 " " $5 " " $6 " " $7 " " $8
      sub(lead, "", a); args[p] = a }
    END { n = split(kid[r], s, " "); i = 1
          while (i <= n) { x = s[i++]; if (st[x] !~ /^Z/) printf "%s\t%s\t%s\n", x, id[x], args[x]
                           m = split(kid[x], c, " "); for (j = 1; j <= m; j++) s[++n] = c[j] } }'
}
# the pids whose environment carries this command's key (the wrapper exports it: `__hb_stopkey`), read from /proc
__hb_keyed() {
  __hb_kx=$(__hb_capped sh -c 'grep -l -a -F -s -- "$0" /proc/[0-9]*/environ; exit 0' "__hb_stopkey=@@KEY@@") \
    || return 1
  printf '%s\n' "$__hb_kx" | sed -n 's|^/proc/\([0-9][0-9]*\)/environ$|\1|p'
}
# frozen, its tree too, until a round finds no one new: nothing forks or exits meanwhile
__hb_t=""; __hb_i=0; __hb_k0=""; __hb_k0_unread=""
while [ "$__hb_i" -lt 8 ]; do
  __hb_i=$((__hb_i + 1))
  __hb_tab=$(__hb_table) || __hb_undo "freeze"
  if [ "$__hb_i" = 1 ]; then
    # every pid there when the stop began: what carries the command's key and is not among them was started during it
    __hb_t0=$(printf '%s\n' "$__hb_tab" | awk '{ printf "%s ", $1 }')
    # …and which of them carry the key (where /proc is): one outside the tree had left it before the stop — a daemon
    if [ -r /proc/self/environ ]; then __hb_k0=$(__hb_keyed) || __hb_k0_unread=1; fi
  fi
  __hb_n=$(printf '%s\n' "$__hb_tab" | __hb_tree "$__hb_p")
  if [ -n "$__hb_n" ]; then
    __hb_np=$(printf '%s\n' "$__hb_n" | cut -f1)
    kill -STOP $__hb_np 2>/dev/null
    __hb_held="$__hb_held $__hb_np"
  fi
  [ "$__hb_n" = "$__hb_t" ] && break
  __hb_t=$__hb_n
done
__hb_k=0; __hb_sched=""; __hb_grace=@@GRACE@@; __hb_unsure=""; __hb_lingered=""
# what the tree started while it ended — a TERM handler's child — is the command's too (review round 3 of #386, item 4):
# the descendants of the wrapper and of the processes tracked, not tracked yet, as "pid<TAB>command line"
__hb_newer() {   # (by pid)
  { for __hb_x in "$__hb_p" $1; do printf '%s\n' "$__hb_tab" | __hb_tree "$__hb_x"; done; } |
    awk -F '\t' 'NR == FNR { want[$1] = 1; next } !($1 in want) && !seen[$1]++' "$__hb_tf" -
}
if [ -n "$__hb_t" ]; then
  __hb_tp=$(printf '%s\n' "$__hb_t" | cut -f1)
  __hb_k=$(printf '%s\n' "$__hb_tp" | wc -l | tr -d ' ')
  # a scheduler client (salloc, srun) gets longer to end on TERM: it gives its allocation back to the scheduler
  if printf '%s\n' "$__hb_t" | cut -f3- | grep -E -q '(^|/)(salloc|srun)( |$)'; then
    __hb_sched=termed; __hb_grace=@@SCHED_GRACE@@
  fi
  # the processes tracked, as frozen (pid and start time): the tree, and what it starts from here on
  __hb_tf=$(mktemp "${TMPDIR:-/tmp}/hpcb-stop.XXXXXX" 2>/dev/null) && printf '%s\n' "$__hb_t" >| "$__hb_tf" \
    || __hb_tf=""
  # TERM to the tree as it stands; CONT to it and to every process frozen in an earlier round that has left it since (a
  # child whose parent exited between a read and its STOP is reparented: resumed, never killed — review round 2, C2)
  kill -TERM $__hb_tp 2>/dev/null; kill -CONT $__hb_tp $__hb_held 2>/dev/null
  __hb_e=$(( $(date +%s) + __hb_grace ))
  __hb_reads_until=$(( __hb_e + @@READS@@ ))
  while :; do
    # a read that fails after the TERM: what is left is not known — said, never DONE (review round 2, C1)
    __hb_tab=$(__hb_table) || { __hb_l=""; __hb_unsure=1; break; }
    if [ -n "$__hb_tf" ]; then
      # the ones tracked still there: the same pid with the same start time — the same process, whatever its command
      # line says now (one that execs in its TERM handler runs on as itself), and not a zombie (it has ended)
      __hb_l=$(printf '%s\n' "$__hb_tab" | awk 'NR == FNR { split($0, f, "\t"); want[f[1] " " f[2]] = 1; next }
        $3 !~ /^Z/ && (($1 " " $4 " " $5 " " $6 " " $7 " " $8) in want) { print $1 }' "$__hb_tf" -)
      # …and what appeared under the wrapper or under them since: tracked from now on, and sent TERM too
      __hb_n=$(__hb_newer "$__hb_l")
      if [ -n "$__hb_n" ]; then
        __hb_lingered=1   # a process ran on after the TERM and started more: its handler, perhaps
        printf '%s\n' "$__hb_n" >> "$__hb_tf"
        __hb_np=$(printf '%s\n' "$__hb_n" | cut -f1)
        kill -TERM $__hb_np 2>/dev/null
        __hb_l="$__hb_l $__hb_np"
      fi
    else
      __hb_l=$(printf '%s\n' "$__hb_tab" | __hb_tree "$__hb_p" | cut -f1)
    fi
    [ -z "$(printf '%s' "$__hb_l" | tr -d ' \n')" ] && break
    if [ "$(date +%s)" -ge "$__hb_e" ]; then
      __hb_lingered=1   # something outlived the whole grace: it ran on, and may have started more
      # frozen again, so nothing more starts; what they started meanwhile joins them; then all KILLed
      kill -STOP $__hb_l 2>/dev/null
      if [ -n "$__hb_tf" ] && __hb_tab=$(__hb_table); then
        __hb_n=$(__hb_newer "$__hb_l" | cut -f1)
        [ -n "$__hb_n" ] && kill -STOP $__hb_n 2>/dev/null
        __hb_l="$__hb_l $__hb_n"
      else
        __hb_unsure=1
      fi
      kill -KILL $__hb_l 2>/dev/null
      [ -n "$__hb_sched" ] && __hb_sched=killed
      break
    fi
    sleep 0.2 2>/dev/null || sleep 1
  done
  [ -n "$__hb_tf" ] && rm -f "$__hb_tf"
elif [ -n "$__hb_held" ]; then
  kill -CONT $__hb_held 2>/dev/null   # its last process left the tree between a read and its STOP: resumed, as above
fi
# whatever carries this command's own key (the wrapper exports it: `__hb_stopkey`) and was not there when the stop began
# was started during it — by a process that forked and then ended, its child reparented out of every tree: KILLed too,
# never left running behind a DONE (item 4). It reads /proc (every login node's Linux); where there is none, a stop
# whose processes outlived the TERM cannot say nothing was left: PARTIAL.
if [ -r /proc/self/environ ]; then
  if __hb_esc=$(__hb_keyed); then
    __hb_esc=$(printf '%s\n' "$__hb_esc" |
      awk -v t0="$__hb_t0" 'BEGIN { n = split(t0, a, " "); for (i = 1; i <= n; i++) old[a[i]] = 1 } !($1 in old)')
    # …except what a daemon the command detached BEFORE the stop starts meanwhile (it inherits the key): the daemon's,
    # left as the daemon is (review round 1 at 434b7d12, item 2). Those daemons: there when the stop began, carrying
    # the key, never in the tree; what descends from one is theirs
    __hb_d0=$(printf '%s\n' "$__hb_k0" | awk -v t0="$__hb_t0" -v mine="$__hb_held $__hb_p" '
      BEGIN { n = split(t0, a, " "); for (i = 1; i <= n; i++) old[a[i]] = 1
              n = split(mine, a, " "); for (i = 1; i <= n; i++) tree[a[i]] = 1 }
      ($1 in old) && !($1 in tree) { printf "%s ", $1 }')
    if [ -n "$__hb_esc" ] && [ -n "$__hb_k0_unread" ]; then
      __hb_esc=""; __hb_unsure=1   # no daemon could be told from the command's: none killed, and said
    elif [ -n "$__hb_esc" ] && [ -n "$__hb_d0" ]; then
      if __hb_tab=$(__hb_table); then
        __hb_esc=$(printf '%s\n' "$__hb_tab" | awk -v d="$__hb_d0" -v c="$(printf '%s ' $__hb_esc)" '
          BEGIN { n = split(d, a, " "); for (i = 1; i <= n; i++) det[a[i]] = 1 }
          { par[$1] = $2 }
          END { m = split(c, b, " ")
                for (i = 1; i <= m; i++) { x = b[i]; k = 0
                  for (j = 0; j < 64 && x != ""; j++) { if (x in det) { k = 1; break }; x = par[x] }
                  if (!k) print b[i] } }')
      else
        __hb_esc=""; __hb_unsure=1
      fi
    fi
    [ -n "$__hb_esc" ] && { kill -STOP $__hb_esc 2>/dev/null; kill -KILL $__hb_esc 2>/dev/null; }
  else
    [ -n "$__hb_lingered" ] && __hb_unsure=1
  fi
elif [ -n "$__hb_lingered" ]; then
  __hb_unsure=1
fi
[ -e "$__hb_d/rc" ] || printf '143\n' >| "$__hb_d/rc" 2>/dev/null
# the wrapper has been frozen since its identity was proven: it can neither exec nor exit, so it is KILLed without a
# read that could fail and leave it stopped for good (review round 2, C1)
kill -KILL "$__hb_p" 2>/dev/null
if [ -n "$__hb_unsure" ]; then echo "@@MARK@@ PARTIAL $__hb_k${__hb_sched:+ sched-$__hb_sched}"; exit 0; fi
echo "@@MARK@@ DONE $__hb_k${__hb_sched:+ sched-$__hb_sched}"
"""


def stop_command(session: Session, result_key: str) -> str:
    """The script that stops ONE stoppable command (`wrap(stoppable=True)`): `session`'s command with `result_key` —
    never another's (the block comment above). Its last line is `HPCB_STOP <verdict>`: DONE <n> (stopped: n processes
    under its wrapper were sent TERM, the ones that ignored it KILLed; `sched-killed` after it when a scheduler client
    among them ignored TERM and was KILLed, `sched-termed` when one was there and ended on TERM), PARTIAL <n> (its
    wrapper KILLed and its n processes sent TERM, but the process table could not be read after: some may still run),
    QUEUED (it had not started: the marker ends it when it does), ENDED (it had already ended — or had ended its command
    and was persisting: it is left to finish), GONE (its wrapper is not there and left no exit status; `GONE replaced`
    when that pid is still there and ours under another command line — the command may have `exec`ed itself: never
    proven the command's, never killed), or FAILED <why> (the marker could not be written, or a process-table read
    failed — the identity read included: nothing was killed, what was frozen goes on)."""
    if not _RESULT_KEY.match(result_key):
        raise ValueError(f"invalid result key {result_key!r}")
    return (_STOP_SH.replace("@@CAPPED@@", CAPPED_SH.rstrip("\n"))
            .replace("@@SD@@", session.quoted_state_dir()).replace("@@KEY@@", result_key)
            .replace("@@MARK@@", STOP_MARK).replace("@@GRACE@@", str(STOP_GRACE_S))
            .replace("@@SCHED_GRACE@@", str(STOP_SCHED_GRACE_S)).replace("@@READS@@", str(STOP_READS_S)))


_STOP_VERDICT = re.compile(rf"^{STOP_MARK} (DONE|PARTIAL|QUEUED|ENDED|GONE|FAILED)\b(.*)$", re.M)


def stop_verdict(stdout: str | None) -> tuple[str, str] | None:
    """`stop_command`'s verdict and the rest of its line, read from its output (the LAST such line); None when it
    printed none (it did not run to its end)."""
    found = _STOP_VERDICT.findall(stdout or "")
    if not found:
        return None
    verdict, rest = found[-1]
    return verdict.lower(), rest.strip()


def wrap(command: str, session: Session, *, guard: Guard | None = None, result_key: str | None = None,
         env_sh: str | None = None, kill_after_s: float | None = None, stoppable: bool = False) -> str:
    """Wrap a command so cwd and env persist across calls (invisible to the model).

    ``guard``: the scheduler job the command must run in (the confirmed block's) and this dispatch's nonce. On any
    other job the wrapper refuses before touching anything (the wrong-block guard above); with the job unset on the
    worker (a LocalProvider block), or no guard, it runs as before.

    ``env_sh``: the session's env (block environments: envs.activation_sh), run after the session's own .env and before
    the command; nothing it changed is persisted (`_ENV_KEEP`). When it refuses (the env gone, another architecture,
    the user's line failed) it exits envs.ENV_RC before the command, and the session's cwd and env stay as they were.

    ``stoppable`` (needs ``result_key``): the wrapper leaves its pid in the command's results dir and ends at once,
    rc 143, when a stop marker is already there — so `stop_command` can stop this command, and only this one.

    ``result_key``: the command's status and the end of its output stay in ``results/<key>``. One that a signal ended
    reads as that signal's (`SIGNALLED`), never as the status of what it had run last, and persists nothing, as a
    stopped one: the session's cwd and env stay as they were before it (every wrapper persists through files renamed
    into place, never truncating the old ones). One that had ended by itself writes its status before persisting, so a
    stop or a signal then leaves it to finish.

    The command is base64-encoded and decoded+`eval`'d in the *current* shell, so
    arbitrary shell (brace groups, quotes, ``${VAR}``) cannot textually break out of
    the wrapper, while ``cd``/``export`` inside it still affect the persisted cwd/env.

    Only env vars the command itself set/changed are persisted: we fingerprint the ambient
    (scheduler-injected) environment *before* layering the session's own vars, persist only
    what differs, and drop known runtime vars (``SLURM_*``/``HOSTNAME``/...). Otherwise the
    first command's values would freeze and be replayed into a later, *different* allocation,
    so ``echo $SLURM_JOB_ID`` would report a stale node/job. Fingerprinting per-var (not a
    line diff) and emitting with ``printf %q`` make this correct for multi-line values too.
    Runs under bash (Globus Compute ShellFunction executes via /bin/bash).
    """
    sd = session.quoted_state_dir()
    b64 = shlex.quote(base64.b64encode(command.encode()).decode())
    opens = tee = rc = done = leave = ""
    if result_key is not None:
        if not _RESULT_KEY.match(result_key):
            raise ValueError(f"invalid result key {result_key!r}")
        opens, tee = _RESULT_OPEN, _RESULT_TEE.replace("@@KEY@@", result_key)
        rc = _RESULT_RC.replace("@@KEY@@", result_key)
        done, leave = _RESULT_DONE.replace("@@KEY@@", result_key), _RESULT_EXIT
    head = f"mkdir -p {sd}/results/{result_key}\n{rc}" if result_key is not None else ""
    if stoppable:
        if result_key is None:
            raise ValueError("a stoppable command needs a result key")
        head += _STOP_HEAD.replace("@@KEY@@", result_key)
    if result_key is not None and kill_after_s is not None:
        # a billed shape's ceiling KILLs a command that a TERM did not end, and its shell with it, which writes no rc:
        # the epoch past which it cannot be running any more, so a read after the service's window can end (batch). Only
        # where the kill is in place (runner._under_ceiling runs `timeout` only where the worker has it). Read on the
        # login node's clock, across a shared filesystem: a clock skew or an NFS delay of a few seconds shifts it a
        # little; KILL_MARGIN_S covers that.
        head += (f"command -v timeout >/dev/null 2>&1 && printf '%s\\n' "
                 f"\"$(( $(date +%s) + {math.ceil(kill_after_s) + KILL_MARGIN_S} ))\" "
                 f">| {sd}/results/{result_key}/until 2>/dev/null\n")
    env = keep = gone = ""
    if env_sh:
        env = _ENV_PRE + env_sh.rstrip("\n") + "\n" + _ENV_POST
        keep, gone = _ENV_KEEP, _ENV_GONE
    return _guard(guard) + head.replace("@@SD@@", sd) + (
        _WRAP_TEMPLATE.replace("@@SCRUB@@", ENDPOINT_VENV_SCRUB)
        .replace("@@OPEN@@", opens).replace("@@TEE@@", tee).replace("@@RESULT@@", done).replace("@@EXIT@@", leave)
        .replace("@@ENV@@", env).replace("@@ENVKEEP@@", keep).replace("@@ENVGONE@@", gone)
        .replace("@@SD@@", sd)
        .replace("@@B64@@", b64)
        .replace("@@VOLATILE@@", _VOLATILE_NAME_GLOBS)
    )


def reset_command(session: Session, *, guard: Guard | None = None) -> str:
    """A command that clears the session's persisted cwd/env (fresh slate). ``guard``: as for `wrap` — a reset is
    work on the block too, so on a replacement it is refused and the state left as it was."""
    sd = session.quoted_state_dir()
    # also sweep any .env.base.* snapshot a command leaked by exiting mid-wrapper, and the persist's own files a wrapper
    # killed mid-write left (.cwd.hb<pid>, .env.hb<pid>)
    return _guard(guard) + f"rm -f {sd}/.cwd {sd}/.env {sd}/.env.base.* {sd}/.cwd.hb* {sd}/.env.hb*"
