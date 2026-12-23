"""Batch phase 3a: campaign pools on an endpoint hpc-bridge stood up over SSH (vault `Planned/Batch and swarm
execution.md` §0, §3, §5, §7, §10 "Phase 3", "Phase 3a, stage A").

A campaign is a pool of its own: its own user endpoint (a block request of its own, `hpcb_block` — the same line of
hpc-bridge's template that names the session's blocks in their user endpoints' logs), `init_blocks: 0` (nothing starts
before a row is admitted), `min_blocks: 0` (the template's literal), up to `max_blocks` one-node blocks, a
`drain_period` that leaves every task its whole bound before the block's walltime, and the pool's own `max_idletime`.
Its config is fixed when it opens; its worst case to the deadline is reserved against the session's budget envelope
(phase 2a) for its whole life.

- **The window** is `max_blocks × nodes × workers` tasks, one worker per block until a result reports the block's
  `PARSL_WORKER_COUNT`. No worker is kept back: interactive work runs on the session's own block.
- **Chunks.** One row per task until a few rows have been measured, then ⌈60 s ÷ the median row⌉ rows per task (at
  most CHUNK_MAX, at most the backlog's share of the window). A chunk's wrapper starts no row once it is CHUNK_SPAN_S
  old, so a task runs at most CHUNK_SPAN_S + task_walltime_s (+ the wrapper's tail): `drain_period` is the walltime
  less that and a margin. The rows a chunk never started go back to the backlog unrun.
- **The stop is the campaign's.** An abort retires the pool's config first, drops the backlog, then — over the free
  login shape, as run_shell(shape="login") runs any command — SIGTERMs the user endpoint whose log names the pool's
  block request (only where that process's own arguments name its directory) and cancels the jobs of that directory
  alone (`abort_cmd`). Other campaigns, Jobs-mode jobs and the session's own block are never touched.
- **Facility endpoints** (batch phase 3b). On a facility's multi-user endpoint (Polaris, …) a campaign is DRAIN-ONLY:
  hpc-bridge has no channel to that facility's scheduler, so an abort is refused by name and a drain answers
  `draining` for good, naming each block job its rows reported and the user's own qdel/scancel; it holds its
  reservation until its deadline. Its pool is what the facility's template renders or fixes (`fit_facility_pool`, the
  gate a reader can follow rule by rule): keys it fixes otherwise are refused by name. Its own user endpoint comes from
  a pool token (`hpcb_pool`): an unrendered key on an open schema (spike S3a), else the start of `worker_init`.
"""
from __future__ import annotations

import asyncio
import base64
import functools
import gzip
import hashlib
import json
import math
import re
import secrets
import shlex
import statistics
import sys
import time
from collections.abc import Iterable
from dataclasses import dataclass, field
from typing import Any, Protocol, assert_never

from . import (
    batch,
    governance,
    ledger_session,
    live_work,
    meter,
    pool_backend,
    resources,
    row_engine,
    sched_channel,
    sched_jobs,
    session_shell,
    stewards,
    warmth,
)
from . import envs as env_mod
from .config import _parse_hhmmss
from .context import (
    AppCtx,
    _no_facility_bound,
    facility_caps,
    facility_key,
    facility_meta,
    facility_uep,
    sched_of,
    scheduler_of,
)
from .facility.remote import BLOCK_MAX, BLOCK_REQUEST_LOG, block_number
from .ledger import (
    ENVELOPE_ADMITTING,
    HOLDING,
    CampaignNotOpen,
    EnvelopeError,
    EnvelopeExhausted,
    Owner,
    RetiredConfig,
)
from .models import (
    NAME,
    NATIVE_ID,
    UUID,
    WALLTIME,
    BatchCounts,
    BatchStatus,
    BlockLeft,
    CampaignInfo,
    CampaignResult,
    CampaignTerms,
    CancelResult,
    EndpointStatus,
    EnvelopeInfo,
    EnvelopeRequest,
)
from .notices.phrases import _skipped_end, more_cpus_clause, personal_route_pointer
from .sched_adapter import adapter_for
from .sched_channel import fig, iso_utc
from .scheduler_ops import _GC_DIR, _release_cmd, _scope_sh
from .terms import (
    billing_cost,
    block_size,
    cost_line,
    cost_words,
    gpu_line_refusal,
    own_columns,
    queue_word,
    with_default_gpus,
)

CAMP_ID = re.compile(r"^camp-[0-9a-f]{12}$")
STATES = ("open", "paused", "aborting", "closed")
CHUNK_TARGET_S = 60.0          # a task runs about this long once rows are measured
CHUNK_SPAN_S = 60.0            # a chunk's wrapper starts no row once the task is this old
CHUNK_MAX = 64                 # rows in one task, at most
CHUNK_PROBE = 4                # rows measured before chunks grow (at most this many; the window's, if smaller)
# What one admission pass (`_admit`) sends at most, in scripts (#354): the SDK sends the tasks of one pass as one
# submission, and Globus Compute refuses a submission over 10 MB (TASK_PAYLOAD_TOO_LARGE; serialized, ~4/3 of the
# scripts). 2 MiB leaves room for two passes that meet. A chunk over what is left gives its last rows back to the
# backlog until it fits; a pass's first chunk always goes (one row, at least), and the next pass sends the rest.
PASS_MAX_BYTES = 2 * 1024 * 1024
POOL_MARGIN_S = 120.0          # drain_period's margin: the admission margin plus a manager's start after its job's
POOL_IDLE_S = 120.0            # a pool block's idle release on SSH (§7)
MIN_DRAIN_S = 60               # a block that drains sooner than this after it starts carries almost nothing
MAX_BLOCKS = 64
MAX_WORKERS = 1024
MIN_IDLE_S = 30.0
MAX_IDLE_S = 86400.0
WALLS_KEPT = 64
TICK_S = 2.0
IDLE_TICK_S = 10.0             # the background pass while nothing of the campaign is out (its deadline still acts)
SEND_GRACE_S = 60.0            # an abort is `down` only this long after the last send and the abort (S5: a stray
                               # submit revived a user endpoint and a block in ~18 s)
REST_EVERY_S = 10.0            # how often a restarted server pulls the chunks it holds no future for
STEWARD_READ_EVERY_S = 10.0    # how often a campaign's own server reads its stewards' mailbox (hpc_bridge.stewards)
# …within this: a real read is a round trip, then a 1 s idle listen that says the mailbox is empty, and stewards.read
# keeps 1 s of its budget as the listen's own margin — at 1 s an empty mailbox's read could never succeed
STEWARD_READ_S = 3.0
PHASE = {"open": "open", "paused": "needs_confirmation", "aborting": "draining", "closed": "closed"}
_KEYS = frozenset({"max_blocks", "walltime", "task_walltime_s", "partition", "account", "nodes", "cores", "memory_gb",
                   "gpus", "whole_node", "workers_per_node", "max_idletime"})
_SERVERS = {
    "hpcb_block": "the pool's block request is hpc-bridge's own (it makes the pool's user endpoint its own): never "
                  "the caller's",
    "min_blocks": "a campaign's pool holds no block: it is sent min_blocks 0 on every facility",
    "hpcb_pool": "the pool's own token is hpc-bridge's (it makes the pool's user endpoint its own): never the caller's",
    "init_blocks": "a pool starts with no block (init_blocks 0): its first block starts with its first row",
    "drain_period": "hpc-bridge sets drain_period itself, from walltime and task_walltime_s",
    "max_workers_per_node": "use workers_per_node",
}


class PoolStateError(ValueError):
    """A campaign event its state does not allow (nothing admits unless open; nothing brings back an aborting or closed
    campaign; only a stop with its evidence settles one)."""


class PoolRefusal(ValueError):
    """A pool that cannot be opened: `reason` (invalid, unbounded, …) and the text."""

    def __init__(self, msg: str, reason: str = "invalid") -> None:
        super().__init__(msg)
        self.reason = reason


def _now() -> float:
    return time.time()


# ---- pure rules ---------------------------------------------------------------------------------------------------

def step(state: str, event: str, *, at_deadline: str = "drain", past_deadline: bool = False) -> str:
    """The campaign's state after `event` (see the module doc): open → paused (drain, restart, new_session, exhausted,
    deadline with at_deadline drain) → open again only on `resume`, never past the deadline; open or paused → aborting
    (abort, or a deadline with at_deadline abort) → closed on `settled` (the stop's evidence; a paused campaign only
    once its deadline passed); paused → closed on `drained` (its envelope admits nothing more and nothing of it is out
    or listed: review round 2). PoolStateError for what is never allowed."""
    if state not in STATES:
        raise PoolStateError(f"unknown campaign state {state!r}")
    if state == "closed":
        if event in ("resume", "admit"):
            raise PoolStateError("a closed campaign is over: open a new one")
        return "closed"
    if event == "admit":
        if state != "open":
            raise PoolStateError(f"a {state} campaign admits nothing")
        return "open"
    if event == "resume":
        if state != "paused":
            raise PoolStateError(f"a {state} campaign cannot be resumed")
        if past_deadline:
            raise PoolStateError("the campaign's deadline has passed: it cannot be resumed")
        return "open"
    if event == "abort":
        return "aborting"
    if event == "deadline":
        if state == "aborting":
            return "aborting"
        return "aborting" if at_deadline == "abort" else "paused"
    if event in ("drain", "restart", "new_session", "exhausted", "stop"):
        return "aborting" if state == "aborting" else "paused"
    if event == "settled":
        if state == "aborting" or (state == "paused" and past_deadline):
            return "closed"
        raise PoolStateError(f"a {state} campaign is not ended by a read")
    if event == "drained":
        if state == "paused":
            return "closed"
        raise PoolStateError(f"a {state} campaign is not closed by a drain")
    raise PoolStateError(f"unknown campaign event {event!r}")


def window(max_blocks: int, workers_per_node: int | None, *, nodes_per_block: int = 1,
           measured: int | None = None) -> int:
    """Tasks out at once: max_blocks × nodes × workers — one worker per block until a block reported its own count
    (`measured`, PARSL_WORKER_COUNT), never more than the config allows."""
    if measured is None or measured < 1:
        per = 1
    elif workers_per_node:
        per = min(int(measured), int(workers_per_node))
    else:
        per = int(measured)
    return max(1, int(max_blocks) * max(1, int(nodes_per_block)) * per)


def next_chunk(row_walls: list[float], *, window: int, backlog: int) -> int:
    """Rows per task: 1 until enough rows were measured (the window's worth, at most CHUNK_PROBE, at least 2), then
    ⌈CHUNK_TARGET_S ÷ the median row⌉, at most CHUNK_MAX and at most the backlog's share of the window."""
    walls = [float(w) for w in row_walls if w is not None and float(w) >= 0]
    probe = min(max(int(window), 2), CHUNK_PROBE)
    if len(walls) < probe:
        return 1
    med = statistics.median(walls)
    k = CHUNK_MAX if med <= 0 else math.ceil(CHUNK_TARGET_S / med)
    share = math.ceil(max(0, int(backlog)) / max(1, int(window)))
    return max(1, min(k, CHUNK_MAX, max(1, share)))


def chunk_bound_s(task_walltime_s: float) -> float:
    """The most one task (a chunk) runs: its span, then one more row's task_walltime_s, and the wrapper's tail."""
    return float(task_walltime_s) + CHUNK_SPAN_S + row_engine.WRAPPER_TAIL_S


def drain_period_s(walltime_s: float, task_walltime_s: float) -> int:
    """parsl's drain_period for the pool: a manager takes no task this long after it starts, so the block has a whole
    task's bound (and a margin that also covers the manager's start after its job's) left for any task it took."""
    d = int(float(walltime_s) - chunk_bound_s(task_walltime_s) - POOL_MARGIN_S)
    if d < MIN_DRAIN_S:
        need = math.ceil(chunk_bound_s(task_walltime_s) + POOL_MARGIN_S + MIN_DRAIN_S)
        raise PoolRefusal(f"a block's walltime of {int(walltime_s)} s leaves no room for a task of task_walltime_s "
                          f"{float(task_walltime_s):g} s (a task runs at most "
                          f"{chunk_bound_s(task_walltime_s):g} s, and a block needs a {POOL_MARGIN_S:g} s margin): "
                          f"ask for a walltime of at least {need} s or a shorter task_walltime_s")
    return d


def worst_case(*, max_blocks: int, rate: float, walltime_s: float, idle_s: float, min_charge_h: float | None,
               horizon_s: float, drain_s: float | None = None, scheduler: str = "slurm",
               after: int | None = None) -> float:
    """The most a campaign's pool can bill to its deadline. Each of its `max_blocks` slots
    holds one block at a time (parsl counts a draining block among them), back to back. `rate`: one block's billing
    per hour. A block holds its slot from its submission to its end — its slot time, queued and running — and is
    charged max(its run + A, the queue's minimum), A the charge allowance a facility may bill a job past its end
    (resources.CHARGE_ALLOWANCE_S); one that never runs is charged nothing. Its slot time is at least
    `shortest_life_s` — min(idle release, drain_period, walltime): its idle clock starts no earlier than its
    submission (parsl submits a block only for work queued), so even a block idle-released soon after it starts has
    held its slot that long; a busy one drains at its drain_period and parsl starts the next for the work queued
    (review round 1); walltime counts from its start. So its charge is at most its slot time × max(life + A, minimum)
    ÷ that life: the allowance and the minimum weigh most on the shortest block. In a slot, every block submitted
    before the deadline but the last had ended before the last was submitted, so their slot times sum to at most the
    horizon (review 2026-12, round 1: slot time, not run time — a run alone can be shorter than the life); the last,
    and on PBS (no --deadline) one more submitted after it for rows already out — `after` blocks in all — are charged
    at most max(walltime + A, minimum) each:

        per slot = horizon × max(life + A, minimum) ÷ life + after × max(walltime + A, minimum)

    With no minimum that is the horizon × (1 + A ÷ life) plus `after` × (walltime + A). (The pool's own bound, with
    drain_period counted — review 2026-12 — and, the allowance aside, never above round 2's min(n × max(minimum,
    walltime), horizon + after × walltime + n × minimum), n = ⌈horizon ÷ life⌉ + after, which it replaces.)"""
    hours = max(0.0, float(horizon_s)) / 3600
    if after is None:   # a facility endpoint's blocks never carry --deadline: two there (the caller says so)
        after = adapter_for(scheduler).pool_overrun_blocks
    factor = slot_factor(shortest_life_s(idle_s, drain_s, walltime_s), min_charge_h)
    return float(max_blocks) * float(rate) * (hours * factor + after * resources.billed_hours(walltime_s,
                                                                                              min_charge_h))


def slot_factor(life_s: float, min_charge_h: float | None) -> float:
    """How many times its slot time a pool block can bill at most (`worst_case`): max(life + the charge allowance, the
    queue's minimum) ÷ life, `life_s` its shortest life (`shortest_life_s`)."""
    return max(resources.bill_bound_s(life_s), float(min_charge_h or 0.0) * 3600) / life_s


def slot_words(life_s: float, min_charge_h: float | None, walltime: str) -> tuple[str, str]:
    """How a pool's terms say what one block is charged (`worst_case`): (a block inside the horizon, one after it) —
    "its run + 3 min a facility may bill past it" or "max(…, the queue's 2 h minimum)"; "01:00:00 walltime + 3 min" or
    "max(…, 2 h minimum)"."""
    run = f"its run + {resources.ALLOWANCE_WORDS}"
    last = f"{walltime} walltime + {resources.CHARGE_ALLOWANCE_MIN} min"
    if min_charge_h:
        return (f"max({run}, the queue's {float(min_charge_h):g} h minimum)",
                f"max({last}, {float(min_charge_h):g} h minimum)")
    return run, last


def shortest_life_s(idle_s: float, drain_s: float | None, walltime_s: float) -> float:
    """The shortest a pool block lives: its idle release, its drain_period (none: its walltime), or its walltime."""
    return max(1.0, min(float(idle_s), float(drain_s or walltime_s), float(walltime_s)))


# ---- the login-node commands (run over the free login shape, never a fresh SSH) --------------------------------------

def _checked(eid: str, token: Any) -> int:
    if not UUID.fullmatch(eid or ""):
        raise ValueError(f"not an endpoint id: {eid!r}")
    n = block_number(token)
    if n is None:
        raise ValueError(f"not a block request hpc-bridge draws: {token!r}")
    return n


def abort_cmd(scheduler: str, eid: str, token: Any) -> str:
    """Login-shape one-liner that ends a campaign's pool: SIGTERM the user endpoint whose own log names the pool's block
    request (a whole line's end: 12 is not 123) — only where the process daemon.pid names still has that user endpoint's
    directory in its arguments (a pid file outlives its process, and a pid is reused) — then cancel the jobs of that
    user endpoint's directory only (`scheduler_ops._release_cmd(only=…)`): never `uep.<endpoint>` alone, which is every
    user endpoint's. Prints `HPCB_POOL_UEP <id> <pid|-> term|stale|gone|refused` per user endpoint, then the release's
    own line. Built from a UUID and a whole number only."""
    n = _checked(eid, token)
    pat = shlex.quote(BLOCK_REQUEST_LOG + str(n) + "$")
    term = (f'e={eid}; r="{_GC_DIR}"; '
            f'grep -lE {pat} "$r"/uep."$e".*/endpoint.log 2>/dev/null | while IFS= read -r f; do '
            'd=${f%/endpoint.log}; i=${d##*/uep.$e.}; case "$i" in *[!0-9a-fA-F-]*|"") continue;; esac; '
            '[ ${#i} -eq 36 ] || continue; p=$(tr -cd 0-9 < "$d/daemon.pid" 2>/dev/null); '
            'if [ -z "$p" ]; then echo "HPCB_POOL_UEP $i - gone"; '
            'elif a=$(ps -ww -o args= -p "$p" 2>/dev/null) && [ -n "$a" ]; then '
            'case "$a" in *"uep.$e.$i"*) if kill -TERM "$p" 2>/dev/null; then echo "HPCB_POOL_UEP $i $p term"; '
            'else echo "HPCB_POOL_UEP $i $p refused"; fi;; *) echo "HPCB_POOL_UEP $i $p stale";; esac; '
            'else echo "HPCB_POOL_UEP $i $p gone"; fi; done; ')
    return term + _release_cmd(scheduler, eid, only=((), (n,))) + "\necho HPCB_POOL_ABORT_END"   # its end marker


def listing_cmd(scheduler: str, eid: str, token: Any) -> str:
    """Login-shape one-liner: what of a campaign's pool the login node still shows — the processes whose arguments
    name its user endpoint's directory (`HPCB_POOL_PROCS <n>`, the process list read before anything names one) and
    the scheduler's jobs of that directory (`HPCB_POOL_JOBS <ids…>`; `HPCB_POOL_JOBS_FAILED` when the scheduler
    could not be read; `HPCB_POOL_NOUEP` when no user endpoint of it was ever started)."""
    n = _checked(eid, token)
    m = shlex.quote(f"uep.{eid}")
    ad = adapter_for(scheduler)
    match ad.name:
        case "pbs":
            query = "qstat -f"
            prog = ('BEGIN{RS="Job Id: "; k=split(x,X," ")} index($0,m){h=0; for(i=1;i<=k;i++) '
                    'if(index($0, X[i] "/")) h=1; if(h) print $1}')
            pick = f"sed ':a;N;$!ba;s/\\n\\t//g' | awk -v m={m} -v x=\"$x\" {shlex.quote(prog)}"
        case "slurm":
            query = 'squeue -u "$USER" -h -O "JobID:30,StdOut:1024"'
            prog = ('BEGIN{k=split(x,X," ")} index($0,m){h=0; for(i=1;i<=k;i++) if(index($0, X[i] "/")) h=1; '
                    'if(h) print $1}')
            pick = f"awk -v m={m} -v x=\"$x\" {shlex.quote(prog)}"
        case _:
            assert_never(ad.name)
    core = shlex.quote(f"========== Core Endpoint begins: {eid}")
    js = shlex.quote(f'"endpoint_id": "{eid}"')
    return ('pl=$(ps -ww -U "$(id -u)" -o args= 2>/dev/null); '
            + _scope_sh(eid, ((), (n,)))
            + 'c=0; for u in $x; do k=$(printf "%s\\n" "$pl" | awk -v m="$u" \'index($0,m){c++} END{print c+0}\'); '
              'c=$((c + k)); done; echo "HPCB_POOL_PROCS $c"; '
              # the manager's own log (the directory outside the user endpoints' that names this endpoint): each user
              # endpoint's last start and last exit, by line
              # — as the evidence command finds it (scheduler_ops._uep_evidence_cmd): exactly one such directory (else
              # nothing is read, and nothing is settled on it), its log read through the rotation, the older part first
            + f'r="{_GC_DIR}"; mg=""; m1=""; nm=0; for d in "$r"/*/; do d=${{d%/}}; '
              'case "$d" in "$r"/uep.*) continue;; esac; '
              f'if grep -qF {js} "$d/endpoint.json" 2>/dev/null || grep -qxF {core} "$d/endpoint.log" 2>/dev/null || '
              f'grep -qxF {core} "$d/endpoint.log.1" 2>/dev/null; then mg=$d; nm=$((nm + 1)); fi; done; '
              '[ "$nm" -eq 1 ] && [ -r "$mg/endpoint.log" ] || mg=""; '
              '[ -n "$mg" ] && [ -e "$mg/endpoint.log.1" ] && m1="$mg/endpoint.log.1"; '
              'for u in $x; do if [ -n "$mg" ] && g=$(awk -v m="$u" ' + shlex.quote(_MGR_EXIT_AWK)
            + ' ${m1:+"$m1"} "$mg/endpoint.log"); then echo "HPCB_POOL_MGR $u $g"; '
              'else echo "HPCB_POOL_MGR_FAILED $u"; fi; done; '
              'if [ -z "$(printf %s "$x" | tr -d " ")" ]; then echo "HPCB_POOL_NOUEP"; echo "HPCB_POOL_JOBS"; '
            f'elif q=$({query} 2>/dev/null); then echo "HPCB_POOL_JOBS $(printf \'%s\\n\' "$q" | {pick} | '
              "tr '\\n' ' ')\"; else echo HPCB_POOL_JOBS_FAILED; fi")


# The manager's log, for one user endpoint's directory `m`: the line of its last start and of its last exit (the
# manager's own words for a child that ended: scheduler_ops._MGR_AWK's phrases).
_MGR_EXIT_AWK = ("index($0,m){if(index($0,\"Creating new user endpoint\"))s=NR; "
                 "if(index($0,\"Command stopped normally\")||index($0,\"Command terminated by signal\")||"
                 "index($0,\"Command return code\")||index($0,\"Command unknown return code\"))x=NR} "
                 "END{print (s+0)\" \"(x+0)}")


@dataclass
class Listing:
    """What a stop channel reads of a pool: `jobs` still listed, `procs` of its user endpoint(s), `no_uep` (none ever
    started), `exited` (the manager's log shows every one of them exit, with no start after: True; not: False; the log
    unread: None)."""

    ok: bool
    jobs: list[str] = field(default_factory=list)
    procs: int = 0
    no_uep: bool = False
    said: str = ""
    exited: bool | None = None


def parse_listing(text: str) -> Listing:
    procs = re.search(r"^HPCB_POOL_PROCS (\d+)\s*$", text or "", re.M)
    jobs_ = re.search(r"^HPCB_POOL_JOBS(?: (.*))?$", text or "", re.M)
    if procs is None or jobs_ is None or "HPCB_POOL_JOBS_FAILED" in (text or ""):
        return Listing(False, said=(text or "").strip()[-200:] or "the login shape did not answer")
    ids = [j for j in (jobs_.group(1) or "").split() if re.fullmatch(r"[0-9]+(?:\[\d*\])?(?:\.[\w.-]+)?", j)]
    mgr = re.findall(r"^HPCB_POOL_MGR \S+ (\d+) (\d+)\s*$", text or "", re.M)
    exited: bool | None
    if "HPCB_POOL_MGR_FAILED" in (text or ""):
        exited = None
    else:
        exited = all(int(x) > 0 and int(x) > int(st) for st, x in mgr) if mgr else None
    return Listing(True, ids, int(procs.group(1)), "HPCB_POOL_NOUEP" in text, exited=exited)


# ---- a chunk's wrapper -----------------------------------------------------------------------------------------------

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
    (`row_engine.task_script`: its attempt claim, its own task_walltime_s, its output files, its HPCB_RESULT line), in
    order — the next one only while the task is younger than `span_s` and the batch has no CANCELLED marker;
    `HPCB_UNSTARTED <index>` for each row it never started (no attempt was claimed for it). The rows' wrappers travel
    gzipped (they are near-identical) and are unpacked into a private temporary directory. `results_dir` is the
    batch's base: its own directory is `row_engine.batch_dir(results_dir, batch_id)`. Its first line names its `chunk`
    (the ledger's key for its rows): a restarted server finds a task it never recorded by it. `need_left_s` > 0 (a pool
    whose facility template renders no drain_period): no row starts while its block has less than that walltime left,
    read as every row's wrapper reads it (`session_shell.REMAINING_SH`) — `HPCB_UNSTARTED <index> walltime <s left>
    <job>`, the row back to the backlog unrun. An end that cannot be read starts the row (fix round 1: never bounce
    forever); its result says so (`remaining_s` unknown) and status names the block."""
    if not re.fullmatch(r"[-a-z0-9]{1,40}", chunk):
        raise ValueError(f"not a chunk key: {chunk!r}")
    rd = row_engine.batch_dir(results_dir, batch_id)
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
        w = row_engine.task_script(row_engine.substitute(command, row, int(index), names), results_dir=rd,
                                   index=int(index), attempt=int(attempt), task_walltime_s=float(task_walltime_s),
                                   session=session, fields=row_engine.row_values(row, int(index), names),
                                   env_sh=env_sh, env_nonce=nonce)
        parts.append(f"cat > \"$__hc_d/{k}.sh\" <<'__HCEOF_{tag}'\n{w}\n__HCEOF_{tag}\n")
    blob = base64.b64encode(gzip.compress("".join(parts).encode(), mtime=0)).decode()
    span = f"{max(0.0, float(span_s)):g}"
    idx = " ".join(str(int(i)) for i, _a, _r in rows)
    return (_DRIVER.replace("@@B64@@", shlex.quote(blob)).replace("@@IDX@@", idx)
            .replace("@@SPAN@@", span).replace("@@RD@@", row_engine.quoted_dir(rd))
            .replace("@@CANCEL@@", row_engine.CANCEL_MARKER).replace("@@CHUNK@@", chunk)
            .replace("@@NEED@@", str(max(0, math.ceil(float(need_left_s)))))
            .replace("@@REMAINING@@", session_shell.REMAINING_SH))


@dataclass
class ChunkResult:
    reports: list[row_engine.TaskReport] = field(default_factory=list)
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
        if line.startswith(row_engine.RESULT_MARK + " "):
            rep = row_engine.parse_result(line)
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


# ---- the pool's spec -------------------------------------------------------------------------------------------------

@dataclass(frozen=True)
class PoolSpec:
    max_blocks: int
    walltime: str
    walltime_s: float
    task_walltime_s: float
    drain_period_s: int
    partition: str | None = None
    account: str | None = None
    nodes: int = 1
    cores: int | None = None
    memory_gb: float | None = None
    gpus: int | None = None
    whole_node: bool | None = None
    workers_per_node: int | None = None
    max_idletime: float | None = None

    def asked(self) -> dict[str, Any]:
        return {k: v for k, v in self.__dict__.items() if v is not None}


def _num(v: Any) -> float | None:
    """A number the pool takes: finite (an infinity had reached the drain period's int() and raised), else None."""
    if isinstance(v, bool) or not isinstance(v, int | float) or not math.isfinite(v):
        return None
    return float(v)


def parse_pool(raw: Any) -> PoolSpec:
    """open_campaign's `pool`, checked: every key one hpc-bridge knows, every value plain data — refused by name."""
    if not isinstance(raw, dict):
        raise PoolRefusal("pool is required: {max_blocks, walltime, task_walltime_s, …}")
    for k in raw:
        if k not in _KEYS:
            why = _SERVERS.get(str(k), "a key a campaign's pool does not take")
            raise PoolRefusal(f"pool key {k!r}: {why}. A pool takes {', '.join(sorted(_KEYS))}")
    mb = raw.get("max_blocks")
    if mb is None:
        raise PoolRefusal("max_blocks is required: the most blocks the pool holds at once")
    if isinstance(mb, bool) or not isinstance(mb, int) or not 1 <= mb <= MAX_BLOCKS:
        raise PoolRefusal(f"invalid max_blocks {mb!r}: a whole number from 1 to {MAX_BLOCKS}")
    wt = raw.get("walltime")
    if wt is None:
        raise PoolRefusal("walltime is required: each block's walltime, HH:MM:SS")
    if not isinstance(wt, str) or not WALLTIME.fullmatch(wt):
        raise PoolRefusal(f"invalid walltime {wt!r}: HH:MM:SS (or D-HH:MM:SS)")
    wall_s = float(_parse_hhmmss(wt))
    if wall_s <= 0:
        raise PoolRefusal(f"invalid walltime {wt!r}: HH:MM:SS, more than 0")
    tw = raw.get("task_walltime_s")
    if tw is None:
        raise PoolRefusal("task_walltime_s is required: the most seconds one row of the campaign may run (it fixes the "
                          "pool's drain_period)")
    tws = _num(tw)
    if tws is None or not 0 < tws <= row_engine.MAX_TASK_WALLTIME_S:
        raise PoolRefusal(f"invalid task_walltime_s {tw!r}: {row_engine.TASK_WALLTIME_WORDS}")
    nodes = raw.get("nodes", 1)
    if nodes is None:
        nodes = 1
    if isinstance(nodes, bool) or not isinstance(nodes, int) or nodes < 1:
        raise PoolRefusal(f"invalid nodes {nodes!r}: 1")
    if nodes != 1:
        raise PoolRefusal(f"nodes {nodes}: a campaign's pool runs one-node blocks (several of them: max_blocks); "
                          "multi-node pools are not built")
    for k in ("partition", "account"):
        v = raw.get(k)
        if v is not None and (not isinstance(v, str) or not NAME.fullmatch(v)):
            raise PoolRefusal(f"invalid {k} {v!r}: a scheduler name (letters, digits, _ . : -)")
    _upd, bad = resources.requested(cores=raw.get("cores"), memory_gb=raw.get("memory_gb"), gpus=raw.get("gpus"),
                                    whole_node=raw.get("whole_node"))
    if bad is not None:
        raise PoolRefusal(bad)
    wpn = raw.get("workers_per_node")
    if wpn is not None and (isinstance(wpn, bool) or not isinstance(wpn, int) or not 1 <= wpn <= MAX_WORKERS):
        raise PoolRefusal(f"invalid workers_per_node {wpn!r}: a whole number from 1 to {MAX_WORKERS}")
    idle = raw.get("max_idletime")
    if idle is not None:
        iv = _num(idle)
        if iv is None or not MIN_IDLE_S <= iv <= MAX_IDLE_S:
            raise PoolRefusal(f"invalid max_idletime {idle!r}: seconds from {MIN_IDLE_S:g} to {MAX_IDLE_S:g}")
    try:
        drain = drain_period_s(wall_s, tws)
    except PoolRefusal as exc:
        raise PoolRefusal(f"walltime {wt} and task_walltime_s {tws:g}: {exc}") from None
    return PoolSpec(max_blocks=mb, walltime=wt, walltime_s=wall_s, task_walltime_s=tws, drain_period_s=drain,
                    partition=raw.get("partition"), account=raw.get("account"), nodes=1, cores=raw.get("cores"),
                    memory_gb=_num(raw.get("memory_gb")), gpus=raw.get("gpus"), whole_node=raw.get("whole_node"),
                    workers_per_node=wpn, max_idletime=_num(idle))


# ---- this process's part of a campaign -------------------------------------------------------------------------------

@dataclass
class _Live:
    """The pool's runner (its own Executor, for its own config) and the chunks this process has out."""

    cid: str
    runner: Any
    uec_hash: str
    futures: dict[str, Any] = field(default_factory=dict)       # chunk -> future
    names: dict[str, set[str]] = field(default_factory=dict)    # batch id -> its placeholder names
    loop: asyncio.Task[None] | None = None
    passing: asyncio.Lock = field(default_factory=asyncio.Lock)
    ids_seen: set[str] = field(default_factory=set)              # chunks whose task id is on the record
    groups: set[str] = field(default_factory=set)                # task groups on the record
    last_rest: float = 0.0
    last_abort: float = 0.0
    steward_read: float = 0.0                                    # when its stewards' mailbox was last read
    # blocks too near their end that sent a chunk's rows back: job -> (when it has ended or idle-released, s left)
    late: dict[str, tuple[float, float]] = field(default_factory=dict)


def _led(app: AppCtx) -> Any:
    return ledger_session.ledger_of(app)


def _eid(app: AppCtx) -> str:
    return str(app.state.endpoint_id or "")


def _owner_row(camp: dict[str, Any]) -> Owner:
    return Owner(str(camp.get("owner_host") or ""), int(camp.get("owner_pid") or 0), camp.get("owner_start"))


def _mine(app: AppCtx, camp: dict[str, Any]) -> bool:
    return camp.get("session") == app.session_token


def _uec(camp: dict[str, Any]) -> dict[str, Any]:
    try:
        out = json.loads(camp.get("uec") or "{}")
    except ValueError:
        return {}
    return out if isinstance(out, dict) else {}


def _walls(camp: dict[str, Any]) -> list[float]:
    try:
        return [float(w) for w in json.loads(camp.get("walls") or "[]")]
    except (TypeError, ValueError):
        return []


def _window_of(camp: dict[str, Any]) -> int:
    seen = camp.get("workers_seen")
    return window(int(camp["max_blocks"]), camp.get("workers_per_node"), nodes_per_block=int(camp.get("nodes") or 1),
                  measured=int(seen) if seen else None)


def _backlog(led: Any, cid: str) -> int:
    return sum(led.counts(b["id"]).get("backlog", 0) for b in led.campaign_batches(cid) if b["state"] == "admitting")


def _chunk_now(led: Any, camp: dict[str, Any]) -> int:
    return next_chunk(_walls(camp), window=_window_of(camp), backlog=_backlog(led, camp["id"]))


def _runner_for(app: AppCtx, camp: dict[str, Any]) -> Any:
    """The pool's runner: for the campaign's OWN endpoint and its recorded config (never the bound endpoint's: a server
    bound elsewhere never sends a campaign's rows — `_elsewhere`)."""
    uec = _uec(camp)
    ceiling = chunk_bound_s(float(camp["task_walltime_s"])) + 60.0
    return app.runner_factory(str(camp.get("endpoint_id") or ""), user_endpoint_config=uec, walltime=ceiling,
                              timeout=min(30.0, ceiling))


def _elsewhere(app: AppCtx, camp: dict[str, Any]) -> str | None:
    """Why this server cannot run the campaign's pool here, or None: it is bound to another endpoint or facility than
    the campaign's (its rows, its user endpoint and its stop are that endpoint's alone)."""
    eid, fac = camp.get("endpoint_id"), camp.get("facility")
    if app.state.endpoint_id != eid or (fac and facility_key(app) != fac):
        return (f"{camp['id']} runs on endpoint {eid} of {fac or 'its facility'}, and this server is bound to "
                f"{app.state.endpoint_id or 'no endpoint'}: connect_facility to {fac or 'that facility'} first. "
                "Nothing was sent")
    return None


def _live(app: AppCtx, camp: dict[str, Any]) -> _Live:
    """This process's live part of the campaign: one, whichever facility of the session asks. One that was only read on
    another facility, its own not connected then, moves here once this is its own."""
    cid = camp["id"]
    live = app.campaigns.get(cid)
    if live is not None:
        return live
    there = next((v for v in app.views() if cid in v.campaigns), None)
    if there is None:
        live = _Live(cid, _runner_for(app, camp), str(camp["uec_hash"]))
    else:
        live = there.campaigns[cid]
        if _elsewhere(app, camp) is not None:
            return live
        del there.campaigns[cid]
        if live.loop is not None:
            live.loop.cancel()
            live.loop = None
    app.campaigns[cid] = live
    return live


def info_of(app: AppCtx, camp: dict[str, Any]) -> CampaignInfo:
    led = _led(app)
    bids = [b["id"] for b in led.campaign_batches(camp["id"])]
    counts = {k: v for k, v in led.campaign_counts(camp["id"]).items() if v}
    return CampaignInfo(
        campaign_id=camp["id"], state=camp["state"], reason=camp.get("pause_reason"),
        user_endpoint_config=_uec(camp), token=int(camp["token"]), uep_id_seen=camp.get("uep_id"),
        window=_window_of(camp), workers_per_block=camp.get("workers_seen"), chunk=_chunk_now(led, camp),
        batch_ids=bids, blocks_seen=json.loads(camp.get("blocks_seen") or "[]"), counts=counts,
        deadline=iso_utc(float(camp["deadline"])), drain_period_s=int(float(camp.get("drain_period_s") or 0)),
        max_idletime_s=float(camp.get("max_idletime_s") or 0.0), envelope_id=camp.get("envelope_id"))


def _terms_of(camp: dict[str, Any]) -> CampaignTerms | None:
    try:
        return CampaignTerms(**json.loads(camp.get("terms") or "{}"))
    except (ValueError, TypeError):
        return None


def _envelope_of(app: AppCtx, camp: dict[str, Any]) -> EnvelopeInfo | None:
    e = _led(app).envelope(camp.get("envelope_id") or "")
    return governance.envelope_info(app, e) if e is not None else None


def _set_state(app: AppCtx, camp: dict[str, Any], event: str, *, reason: str | None = None) -> dict[str, Any]:
    past = _now() >= float(camp["deadline"])
    new = step(camp["state"], event, at_deadline=str(camp.get("at_deadline") or "drain"), past_deadline=past)
    fields: dict[str, Any] = {"state": new}
    if new == "paused":
        fields["pause_reason"] = reason or event
    elif new == "open":
        fields["pause_reason"] = None
    elif new == "closed":
        fields["closed_at"] = _now()
        fields["close_reason"] = reason or event
    _led(app).update_campaign(camp["id"], **fields)
    _led(app).event(camp["id"], f"campaign.{event}", {"from": camp["state"], "to": new, "reason": reason})
    ledger_session.journal({"event": f"campaign.{event}", "campaign_id": camp["id"], "state": new, "reason": reason})
    if new == "closed":
        _close_reservation(app, camp)
        live = app.campaigns.pop(camp["id"], None)
        if live is not None:
            live.futures.clear()
    return {**camp, **fields}


def _close_reservation(app: AppCtx, camp: dict[str, Any]) -> None:
    """The campaign is over: its reservation ends, held at its worst case (as a confirmed block's is at a stop: never
    less than it could have billed)."""
    led = _led(app)
    j = led.job(camp.get("job_id") or "")
    if j is not None and j.get("state") in ("reserved", "queued", "running"):
        led.update_job(j["id"], state="done", charged=float(j.get("worst_case") or 0.0), committed=0.0,
                       meter_source=meter.RESERVATION, ended_at=_now())


def _refresh(app: AppCtx, camp: dict[str, Any]) -> dict[str, Any]:
    """The campaign as this server finds it: another session's whose server is gone is paused (its yes lived in that
    session); one past its deadline is drained or aborted, as its envelope says."""
    led = _led(app)
    if camp["state"] in ("open",) and not _mine(app, camp) and not led.holder_alive(_owner_row(camp)):
        camp = _set_state(app, camp, "restart", reason="restart")
    e = led.envelope(camp.get("envelope_id") or "")
    if camp["state"] == "open" and e is not None and e["state"] not in ("open", "exhausted"):
        camp = _set_state(app, camp, "drain", reason="envelope")   # its envelope admits nothing more
    if camp["state"] in ("open", "paused") and _now() >= float(camp["deadline"]) and camp.get("pause_reason") != \
            "deadline":
        camp = _set_state(app, camp, "deadline", reason="deadline")
        if camp["state"] == "aborting":
            _begin_abort(app, camp)
    aborted = camp["state"] == "aborting" and _steward_placed(app, camp)
    if ((camp["state"] == "paused" or aborted) and _facility_pool(camp) and _now() >= float(camp["deadline"])
            and not led.campaign_holding(camp["id"])):
        # a facility endpoint's drained campaign holds its reservation until its deadline (the user's choice,
        # 2026-12-02): nothing can read its blocks there, so it closes then, by the clock — one aborted through its
        # stewards too (its listing never settles it: §13 Q4)
        camp = _set_state(app, camp, "settled", reason="deadline")
    return camp


def _refused(reason: str, notice: str, **kw: Any) -> CampaignResult:
    return CampaignResult(phase="refused", reason=reason, notice=notice, **kw)


# ---- open_campaign ---------------------------------------------------------------------------------------------------

async def _deadline_local(app: AppCtx, deadline: float) -> tuple[str | None, tuple[str, str] | None]:
    """The deadline in the cluster's own local time (Slurm's --deadline is read in it), said by the login node once
    hpc-bridge's login channel is free (waited for, as the meter's reads are). (it, None) — or, not said just now,
    (None, (reason, why)): transient — login_channel_busy, or deadline_unread (review 2026-12, round 1: never a
    refusal naming the wrong cause)."""
    if (held := await sched_channel._login_free(app, sched_channel.LOGIN_BUSY_WAIT_S)) is not None:
        return None, ("login_channel_busy", sched_channel._busy_words(held, sched_channel.LOGIN_BUSY_WAIT_S))
    cmd = f'{sched_channel.local_time_sh(deadline)}; echo "HPCB_DEADLINE ${{__dl:-}}"'
    try:
        out = await sched_channel._login(app, cmd)
    except sched_channel.EndpointChanged:   # not sent: the open's entry answers busy / endpoint_changed (round 2)
        raise
    except Exception as exc:  # noqa: BLE001 - not said: the caller answers busy
        return None, ("deadline_unread", f"the login node did not say the deadline in its own local time "
                                         f"({type(exc).__name__}: {exc})")
    m = re.search(r"HPCB_DEADLINE (\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})", sched_channel._text(out))
    if m is not None:
        return m.group(1), None
    return None, ("deadline_unread", "the login node did not say the deadline in its own local time just now")


def _size_refusal(app: AppCtx, spec: PoolSpec, uec: dict[str, Any]) -> None:
    """A pool size its partition cannot give — a slice of a whole-node partition, more cores, memory or GPUs than a node
    has, whole_node with fewer cores than a node — refused by name, as ensure_endpoint_up's is (resources.refusal on
    the pool's runtime config `uec`): never sent as another size (the Anvil field report of 2026-12-09: `cores: 8` on
    `wholenode` was accepted, and the 8 dropped at the wire). `gpus` is a size on hpc-bridge's own SSH template only
    (its `--gpus-per-node`); on a facility endpoint it pins workers, and `_facility_plan` checks it against the node's
    GPUs. Raises PoolRefusal."""
    ssh = facility_caps(app).owns_template
    words = ("cores", "memory_gb", "whole_node", "gpus") if ssh else ("cores", "memory_gb", "whole_node")
    named = {resources.ARG_KEYS[w] for w in words if getattr(spec, w) is not None}
    if not named:
        return
    parts = facility_meta(app).partitions
    why = resources.refusal(uec, resources.shape_of(parts, uec.get("partition")), named=named, word=queue_word(app),
                            partitions=parts, channel="ssh" if ssh else "mep")
    if why is not None:
        raise PoolRefusal(why)


def _pool_uec(app: AppCtx, spec: PoolSpec, *, workers: int | None, idle_s: float) -> dict[str, Any]:
    """The pool's runtime config (hpc-bridge's names; `dispatch_uec` maps it to the wire): the facility's compute
    defaults with the session's partition and account, never the session's block size."""
    uec = warmth._seed_uec(app, "compute", session_size=False)
    if spec.partition:
        uec["partition"] = spec.partition
    if spec.account:
        uec["account"] = spec.account
    for k in (*resources.SIZE_KEYS, resources.WORKERS, "hpcb_block"):
        uec.pop(k, None)
    upd, _why = resources.requested(cores=spec.cores, memory_gb=spec.memory_gb, gpus=spec.gpus,
                                    whole_node=spec.whole_node)
    for k, v in upd.items():
        if v is None:
            uec.pop(k, None)
        else:
            uec[k] = v
    # the route's default GPUs, by the pool's partition, unless the pool asked its own (gpus: 0 included): a pool block
    # on Delta's personal `gpuA40x4` asked none, which sbatch refuses (review round 2 of the Delta shapes)
    with_default_gpus(app, uec, asked=spec.gpus is not None)
    uec.update({"compute": True, "nodes_per_block": 1, "max_blocks": spec.max_blocks, "init_blocks": 0,
                "walltime": spec.walltime, "drain_period": spec.drain_period_s, "max_idletime": float(idle_s)})
    if workers:
        uec[resources.WORKERS] = int(workers)
    if spec.gpus:   # one worker per GPU, each pinned to its own (parsl sets CUDA_VISIBLE_DEVICES and its kin)
        uec["available_accelerators"] = int(spec.gpus)
    return uec


@dataclass
class _Plan:
    spec: PoolSpec
    uec: dict[str, Any]
    terms: CampaignTerms
    rate: float
    min_h: float | None
    idle_s: float
    workers: int | None
    account: str | None
    partition: str | None
    deadline: float
    unit: str = sched_channel.UNIT
    shown: dict[str, Any] = field(default_factory=dict)   # the template keys it would send (the ask shows them)
    facility: bool = False                                # a facility endpoint's pool (fit_facility_pool)


def _plan(app: AppCtx, spec: PoolSpec, deadline: float, backstop: str | None) -> _Plan:
    """The pool's config and terms: the block's size and rate as the facility gives them, the idle release raised to a
    queue's minimum charge, the worst case to `deadline`. A facility endpoint's: `_facility_plan`."""
    if not facility_caps(app).owns_template:
        return _facility_plan(app, spec, deadline, backstop)
    probe = _pool_uec(app, spec, workers=None, idle_s=POOL_IDLE_S)
    _size_refusal(app, spec, probe)
    size, shape = block_size(app, probe)
    sched = scheduler_of(app)
    got = resources.rate_of(size, shape, sched)
    if got is None or not got[0]:
        raise PoolRefusal("the pool's cost cannot be bounded: its partition's node size (or billing) is not known — "
                          "name cores= (or the partition hpc-bridge discovered) so a block's rate can be read",
                          reason="unbounded")
    rate, unit, _per = got
    min_h = shape.min_charge_h if shape is not None else None
    idle = max(float(spec.max_idletime or POOL_IDLE_S), float(min_h or 0.0) * 3600)
    workers = spec.workers_per_node or spec.gpus or size.gpus or size.cores or None
    uec = _pool_uec(app, spec, workers=workers, idle_s=idle)
    horizon = max(0.0, deadline - _now())
    worst = worst_case(max_blocks=spec.max_blocks, rate=float(rate), walltime_s=spec.walltime_s, idle_s=idle,
                       min_charge_h=min_h, horizon_s=horizon, drain_s=spec.drain_period_s, scheduler=sched)
    worst = sched_channel._up(worst, 2)
    after = "one more" if adapter_for(sched).has_deadline else "two more (PBS has no --deadline)"
    life = shortest_life_s(idle, spec.drain_period_s, spec.walltime_s)
    charged, last = slot_words(life, min_h, spec.walltime)
    basis = (f"{spec.max_blocks} block slot(s) × {fig(float(rate))} {unit}/h, each slot's blocks back to back: "
             f"a block lives at least {life:g} s (the idle release or the drain period) and is charged {charged}, so "
             f"the {horizon / 3600:.4g} h to the deadline bill at most {slot_factor(life, min_h):.4g}× their hours, "
             f"plus {after}, each charged {last}")
    partition = uec.get("partition")
    account = uec.get("account") or None
    line = cost_line(app, billing_cost(worst, unit, basis, shape), shape)   # the one writer (terms.cost_line)
    terms = CampaignTerms(
        facility=facility_key(app), scheduler=sched, account=account, partition=partition, nodes_per_block=1,
        max_blocks=spec.max_blocks, init_blocks=0, min_blocks=0, cores_per_node=size.cores,
        memory_gb=size.memory_gb, gpus_per_node=size.gpus, workers_per_node=workers, walltime=spec.walltime,
        task_walltime_s=spec.task_walltime_s, drain_period_s=spec.drain_period_s, max_idletime_s=idle, rate=float(rate),
        unit=unit, min_charge_h=min_h, worst_case=worst, basis=basis, deadline=iso_utc(deadline) or "",
        binds=governance.BINDS + (" Every pool block carries the deadline (Slurm --deadline)."
                                  if adapter_for(sched).has_deadline else
                                  " PBS has no --deadline: a pool block's own walltime is its end."),
        site_backstop=backstop or "none", max_charge=line.max_charge, charge_unit=line.charge_unit,
        charge_basis=line.charge_basis)
    shown = facility_uep(app).dispatch_uec(dict(uec))
    return _Plan(spec, uec, terms, float(rate), min_h, idle, workers, account, partition, deadline, unit=unit,
                 shown=shown)


# ---- a facility endpoint's pool (batch phase 3b; design §7's gate) ---------------------------------------------------
#
# What it is: on a facility's multi-user endpoint hpc-bridge does not own the template, so a campaign's pool is what
# that template renders or fixes. `fit_facility_pool` builds the config the pool would send and reads it back through
# the template, rule by rule, refusing by name what the pool cannot use:
# - KNOWN — rendered from the config or fixed by the template: max_blocks (the pool's), min_blocks 0, init_blocks 0,
#   walltime (the pool's), nodes_per_block 1, and the idle release (max_idletime; the engine's 120 s where the template
#   sets none, said so). Fixed at another value: `not_rendered`; computed: `unbounded`.
# - RENDERED where it is used: drain_period (where the template takes none, each row starts only while its block has
#   its task_walltime_s left — `chunk_script(need_left_s=)`); max_workers_per_node for workers_per_node; both
#   available_accelerators and max_workers_per_node for a pinned pool (`gpus` = one worker per GPU).
# - THE POOL TOKEN (`hpcb_pool`; S3a: its own user endpoint): an unrendered key on an open schema, else at the
#   start of worker_init on a strict one (where the schema lists it), else refused.
# - The facility's schema bounds every value sent (`schema`); a required account is asked for (`needs_account`).
# A key the template does not render is not sent (the template's own value stands); only `hpcb_pool` goes unrendered.

ENGINE_IDLE_S = 120.0          # GlobusComputeEngine's job_status_kwargs max_idletime, where a template sets none (S7)
LATE_IDLE_MARGIN_S = 30.0      # a block's idle release comes up to parsl's strategy period after max_idletime
_MEP_UNREAD = ("this facility endpoint's template could not be read, so what a pool there would render — its blocks, "
               "walltime and idle release — is not known (a campaign there is shaped by it). Try again; if it "
               "persists, use run_batch on the session's block")


@dataclass
class _Fitted:
    """A facility endpoint's pool as its template will run it: the runtime config (hpc-bridge's names), the wire config
    (the facility's names; every key rendered but `hpcb_pool`), and what the template makes of it."""

    runtime: dict[str, Any]
    wire: dict[str, Any]
    idle_s: float
    idle_said: str
    drain_s: int
    workers: int | None
    uep_exit_s: int | None
    scheduler: str
    usable_cpus: int | None = None   # the CPUs the template gives a block's worker (uep_template.usable_cpus), if set


def _facility_pool(camp: dict[str, Any]) -> bool:
    """A campaign of a facility endpoint: its config carries no block request of hpc-bridge's own SSH template."""
    return block_number(_uec(camp).get("hpcb_block")) is None


def fit_facility_pool(app: AppCtx, spec: PoolSpec, *, pool_token: int | None,
                      min_charge_h: float | None = None, steward: dict[str, str] | None = None) -> _Fitted:
    """The pool's config on the bound facility endpoint, gated by its template (see the section's note). Raises
    PoolRefusal (reason mep | not_rendered | unbounded | schema | invalid | needs_account). `pool_token` (`hpcb_pool`)
    None: the config without it (the ask), its place still checked. `steward`: the pool blocks' steward key
    (stewards.KEY), which the facility's dispatch_uec turns into the first line of worker_init."""
    from . import template_render, uep_template

    uep = facility_uep(app)
    text = uep.template_text
    if not isinstance(text, str) or not text.strip():
        raise PoolRefusal(_MEP_UNREAD, reason="mep")
    try:
        template_render.names(text)
    except template_render.TemplateUnread as e:
        raise PoolRefusal(f"this facility endpoint's template cannot be read — {e} — so what a pool there would render "
                          "is not known; use run_batch on the session's block", reason="mep") from None
    raw_schema = uep.schema
    schema: dict[str, Any] = raw_schema if isinstance(raw_schema, dict) else {}
    raw_props = schema.get("properties")
    props: dict[str, Any] = raw_props if isinstance(raw_props, dict) else {}
    strict = schema.get("additionalProperties") is False
    kmap = dict(uep.key_map)
    sched = scheduler_of(app)

    def wk(k: str) -> str:
        return str(kmap.get(k, k))

    def renders(k: str) -> bool:
        return template_render.renders(text, wk(k)) and (not strict or wk(k) in props)

    def not_rendered(k: str, why: str) -> PoolRefusal:
        return PoolRefusal(f"this facility's template does not render `{wk(k)}`: {why}", reason="not_rendered")

    # the size words: only where the facility's own template takes them (`gpus` is the pin, below)
    for word, key in (("cores", resources.CORES), ("memory_gb", resources.MEM), ("whole_node", resources.WHOLE)):
        if getattr(spec, word) is not None and not (uep.takes_size_key is not None and uep.takes_size_key(key)):
            raise not_rendered(key, f"the facility's endpoint sets the block size — leave {word}= out")
    rt = warmth._seed_uec(app, "compute", session_size=False)   # the facility's compute defaults, fitted to its schema
    for k in (*resources.SIZE_KEYS, resources.WORKERS, "hpcb_block", "hpcb_pool", "max_idletime", "drain_period",
              "available_accelerators"):
        rt.pop(k, None)
    if spec.partition:
        rt["partition"] = spec.partition
    if spec.account:
        rt["account"] = spec.account
    upd, _why = resources.requested(cores=spec.cores, memory_gb=spec.memory_gb, whole_node=spec.whole_node)
    rt.update({k: v for k, v in upd.items() if v is not None})
    _size_refusal(app, spec, rt)
    rt.update({"compute": True, "nodes_per_block": 1, "max_blocks": spec.max_blocks, "init_blocks": 0,
               "min_blocks": 0, "walltime": spec.walltime})
    if renders("drain_period"):
        rt["drain_period"] = int(spec.drain_period_s)
    if spec.max_idletime is not None:
        if not renders("max_idletime"):
            raise not_rendered("max_idletime", "its blocks' idle release is the template's own — leave "
                                               "max_idletime out")
        rt["max_idletime"] = round(max(float(spec.max_idletime), float(min_charge_h or 0.0) * 3600))
    elif min_charge_h and renders("max_idletime"):   # never below the queue's minimum charge (§7)
        held = uep_template.unsent_value(text, "max_idletime", runtime=template_render.client_runtime(),
                                         endpoint_version=uep.endpoint_version)
        if not isinstance(held, int | float) or held < min_charge_h * 3600:
            rt["max_idletime"] = math.ceil(min_charge_h * 3600)
    if spec.gpus:   # a pinned pool: one worker per GPU, each its own device (parsl's available_accelerators; A9)
        missing = [wk(k) for k in ("available_accelerators", "max_workers_per_node") if not renders(k)]
        if missing:
            raise PoolRefusal(f"gpus={spec.gpus} pins one worker per GPU, which needs this facility's template to "
                              f"render available_accelerators and max_workers_per_node; it does not render "
                              f"{', '.join(missing)} — leave gpus out (unpinned)", reason="not_rendered")
        if spec.workers_per_node is not None and spec.workers_per_node != spec.gpus:
            raise PoolRefusal(f"workers_per_node {spec.workers_per_node} with gpus={spec.gpus}: a pinned pool runs one "
                              f"worker per GPU — leave workers_per_node out, or send {spec.gpus}")
        rt["available_accelerators"] = int(spec.gpus)
        rt["max_workers_per_node"] = int(spec.gpus)
    elif spec.workers_per_node is not None:
        if not renders("max_workers_per_node"):
            raise not_rendered("max_workers_per_node", "it fixes its own workers per node — leave workers_per_node out")
        rt["max_workers_per_node"] = int(spec.workers_per_node)
    # the pool's own user endpoint: the service keys one on the config it is sent
    wi_key = wk("worker_init")
    if not strict:
        if pool_token is not None:
            rt["hpcb_pool"] = int(pool_token)
    elif wi_key in props and template_render.renders(text, wi_key):
        if pool_token is not None:
            own = str(rt.get("worker_init") or "").strip()
            rt["worker_init"] = f"true hpcb_pool={int(pool_token)}" + (f"; {own}" if own else "")
    else:
        raise PoolRefusal("this facility's schema is strict and takes no worker_init, so no value can make the pool "
                          "its own user endpoint (its blocks would be the session's) — campaigns cannot run here; use "
                          "run_batch on the session's block", reason="not_rendered")
    if steward is not None:
        stewards.set_key(rt, steward)
    wire = dict(uep.dispatch_uec(dict(rt)))
    for k in list(wire):   # not rendered: not sent — the template's own value stands (read below)
        if k in ("compute", "interface") or (k != "hpcb_pool" and not template_render.renders(text, k)):
            wire.pop(k)   # (compute, interface: hpc-bridge's own markers, never a facility template's keys)

    for k, v in wire.items():   # the schema first: the endpoint checks a config against it before it renders
        if isinstance(props.get(k), dict) and (why := uep_template._schema_problem(k, v, props[k])) is not None:
            raise PoolRefusal(f"`{k}`={v!r}: {why}", reason="schema")
    missing_keys = [k for k in (schema.get("required") or []) if isinstance(k, str) and k not in wire]
    if missing_keys == [wk("account")]:
        raise PoolRefusal("this facility charges every block to an account, and neither the pool nor the session "
                          "names one: ask the user which account (project) to charge, then send pool.account",
                          reason="needs_account")
    if missing_keys:
        raise PoolRefusal(f"the facility's schema requires {missing_keys}", reason="schema")
    try:   # submitted by hpc-bridge: rendered with the runtime its SDK sends, as the endpoint's version passes it
        cfg = template_render.render(text, wire, runtime=template_render.client_runtime(),
                                     endpoint_version=uep.endpoint_version)
    except template_render.TemplateUnread as e:
        if e.name is not None:
            raise PoolRefusal(f"this facility's template cannot be read here — {e} — so what a pool there would "
                              "render cannot be told; campaigns cannot run here; use run_batch on the session's block",
                              reason="unbounded") from None
        raise PoolRefusal(f"this facility's template does not render for the pool's config ({e}), so its blocks, "
                          "walltime and idle release are not known — campaigns cannot run here; use run_batch on the "
                          "session's block", reason="unbounded") from None
    if (directive := uep_template.template_directive(cfg, wire, scheduler_of(app))) is not None:
        raise PoolRefusal(f"this facility's template {directive}, so the terms would not describe the blocks that "
                          "run; campaigns cannot run here; use run_batch on the session's block", reason="unbounded")

    def fixed(key: str, got: Any, want: Any, fix: str) -> PoolRefusal:
        return PoolRefusal(f"this facility's template gives {key} as {template_render.said(repr(got))}, not the pool's "
                           f"own, and the pool needs {want!r} — {fix}", reason="not_rendered")

    def unread(key: str) -> PoolRefusal:
        return PoolRefusal(f"this facility's template gives no {key} the pool can read, so the pool cannot be bounded "
                           "— campaigns cannot run here; use run_batch on the session's block", reason="unbounded")

    for key, want, dflt, fix in (
            ("max_blocks", spec.max_blocks, 1, "ask for that many blocks at most"),
            ("min_blocks", 0, 0, "a campaign holds no block, so campaigns cannot run here"),
            ("init_blocks", 0, 1, "a campaign starts no block before a row, so campaigns cannot run here"),
            ("nodes_per_block", 1, 1, "a campaign's pool runs one-node blocks, so campaigns cannot run here")):
        got = uep_template.read(cfg, key, dflt)
        if not isinstance(got, int) or isinstance(got, bool):
            raise unread(key)
        if got != want:
            raise fixed(key, got, want, fix)
    wall = uep_template.walltime_of(cfg, sched, adapter_for(sched).default_block_walltime)
    if not isinstance(wall, str) or not _parse_hhmmss(wall):
        raise unread("walltime")
    if float(_parse_hhmmss(wall)) != spec.walltime_s:
        raise fixed("walltime", wall, spec.walltime, f"ask for walltime {wall!r}")
    idle = uep_template.read(cfg, "max_idletime", None)
    if idle is None:
        idle_s, said = ENGINE_IDLE_S, f"{ENGINE_IDLE_S:g} s — the engine's default; the template doesn't set it"
    elif isinstance(idle, int | float) and not isinstance(idle, bool) and idle > 0:
        idle_s = float(idle)
        said = f"{idle_s:g} s" + ("" if wk("max_idletime") in wire else " (the template's)")
    else:
        raise unread("max_idletime")
    # the drain_period that renders (the pool's own where the template takes it): a shorter one cycles blocks faster
    drain = uep_template.read(cfg, "drain_period", None)
    if drain is not None and (isinstance(drain, bool) or not isinstance(drain, int | float) or drain < 0):
        raise unread("drain_period")
    if wk("drain_period") in wire and int(drain or 0) != rt["drain_period"]:
        raise fixed("drain_period", drain, rt["drain_period"], "campaigns cannot run here")
    got_exit = uep_template.uep_exit(cfg)
    # the workers parsl runs: the template's max_workers_per_node, at most one per CPU its worker gets (PARSL_CORES —
    # the field report's block ran 1 worker where the terms had said the template's 128)
    return _Fitted(runtime=rt, wire=wire, idle_s=idle_s, idle_said=said, drain_s=int(drain or 0),
                   workers=uep_template.workers_of(cfg, sched), uep_exit_s=got_exit[2] if got_exit else None,
                   scheduler=sched, usable_cpus=uep_template.usable_cpus(cfg, sched))


def _facility_plan(app: AppCtx, spec: PoolSpec, deadline: float, backstop: str | None) -> _Plan:
    """A facility endpoint's pool (`fit_facility_pool`) and its terms: the rate in the facility's billing where its
    weights are known, else node-hours; the worst case with two walltimes after the horizon (no --deadline reaches a
    facility's blocks); the idle release as the usual end, the walltime as the sure one (#258, S6)."""
    from . import uep_template

    parts = facility_meta(app).partitions
    seed = warmth._seed_uec(app, "compute", session_size=False)
    partition = spec.partition or seed.get("partition")
    shape = resources.shape_of(parts, partition)
    if (why := gpu_line_refusal(app, seed, shape)) is not None:   # the entry's own GPU line, on a GPU-less partition
        raise PoolRefusal(why)
    min_h = shape.min_charge_h if shape is not None else None
    node_gpus = None if shape is None else shape.node_gpus
    if spec.gpus and node_gpus == 0:
        raise PoolRefusal(f"gpus={spec.gpus}: queue {partition!r} has no GPUs (its nodes, as the registry knows "
                          "them) — leave gpus out, or name a GPU queue")
    if spec.gpus and node_gpus is not None and spec.gpus > node_gpus:
        raise PoolRefusal(f"gpus={spec.gpus}: a node of queue {partition!r} has {node_gpus} GPUs — ask for gpus="
                          f"{node_gpus} or fewer (one worker each)")
    fit = fit_facility_pool(app, spec, pool_token=None, min_charge_h=min_h)
    size, _shape = block_size(app, fit.runtime)
    got = resources.rate_of(size, shape, fit.scheduler)
    # none known (a whole node whose cores are not): its one node an hour — nothing meters a facility pool's blocks in
    # another unit, so the envelope opens in node-hours
    rate, unit = (got[0], got[1]) if got is not None and got[0] else (1.0, sched_channel.NODE_HOURS)
    horizon = max(0.0, deadline - _now())
    worst = sched_channel._up(worst_case(max_blocks=spec.max_blocks, rate=rate, walltime_s=spec.walltime_s,
                                         idle_s=fit.idle_s, min_charge_h=min_h, horizon_s=horizon,
                                         drain_s=fit.drain_s or None, scheduler=fit.scheduler, after=2), 2)
    ends = (f"idle release: {fit.idle_said}; a block is released after it"
            + uep_template.skipped_end(fit.uep_exit_s, end=f"at its walltime ({spec.walltime})")
            + ", which this bound counts")
    blocks = (f"{spec.max_blocks} one-node block(s), billed in node-hours" if unit == "node-hours" else
              f"{spec.max_blocks} block(s) × {fig(rate)} {unit} an hour")
    pinned = ""
    if spec.gpus:
        pinned = ((f"; pinned: {spec.gpus} of the node's {node_gpus} GPUs, one worker each"
                   + (" (the whole node bills)" if spec.gpus < node_gpus else "")) if node_gpus else
                  f"; pinned: {spec.gpus} workers, one GPU each (the node's GPU count is not known here)")
    life = shortest_life_s(fit.idle_s, fit.drain_s or None, spec.walltime_s)
    charged, last = slot_words(life, min_h, spec.walltime)
    basis = (f"{blocks}, back to back for the {horizon / 3600:.4g} h to the deadline — a block lives at least "
             f"{life:g} s and is charged {charged}, so those hours bill at most {slot_factor(life, min_h):.4g}× — plus "
             f"two more past it (no --deadline reaches a facility's blocks), each charged {last}; {ends}{pinned}"
             + _usable_words(app, spec, size, partition, fit.usable_cpus, fit.workers))
    binds = (FACILITY_BINDS + " Drain-only: a facility endpoint gives hpc-bridge no channel to its scheduler, so it "
             "cannot read or end this pool's blocks — a drain stops admission and each block ends by itself; "
             + _drain_words(fit.drain_s) + ". " + personal_route_pointer(app))
    account = fit.runtime.get("account") or None
    line = cost_line(app, billing_cost(worst, unit, basis, shape), shape)   # the one writer (terms.cost_line)
    terms = CampaignTerms(
        facility=facility_key(app), scheduler=fit.scheduler, account=account, partition=partition,
        nodes_per_block=1, max_blocks=spec.max_blocks, init_blocks=0, min_blocks=0, cores_per_node=size.cores,
        memory_gb=size.memory_gb, gpus_per_node=node_gpus or spec.gpus or size.gpus, workers_per_node=fit.workers,
        usable_cpus=fit.usable_cpus, walltime=spec.walltime, task_walltime_s=spec.task_walltime_s,
        drain_period_s=fit.drain_s,
        row_walltime_check=fit.drain_s == 0, max_idletime_s=fit.idle_s, rate=rate, unit=unit, min_charge_h=min_h,
        worst_case=worst, basis=basis, deadline=iso_utc(deadline) or "", binds=binds, site_backstop=backstop or "none",
        max_charge=line.max_charge, charge_unit=line.charge_unit, charge_basis=line.charge_basis)
    return _Plan(spec, fit.runtime, terms, rate, min_h, fit.idle_s, fit.workers, account, partition, deadline,
                 unit=unit, shown=fit.wire, facility=True)


def _usable_words(app: AppCtx, spec: PoolSpec, size: resources.Size, partition: str | None, cpus: int | None,
                  workers: int | None) -> str:
    """Where a block's worker gets fewer CPUs than the block may hold and bill, the CPUs a row's processes can use and
    how to get more (`more_cpus_clause`), said in the terms' basis — never the node's count alone (the Anvil field
    report of 2026-12-09). The session's rule (notices.spend `_usable_cpus_sentence`): a whole node that gives its
    worker fewer than its cores, or a block the template sizes that may be a whole node; not a slice, nor a size the
    pool asked where the partition decides."""
    cores, whole = size.cores, size.whole_node
    if cpus is None or whole is False or (whole and cores is not None and cpus >= cores):
        return ""
    if whole is None and (spec.cores is not None or spec.memory_gb is not None or spec.whole_node is False):
        return ""   # a size the pool asked (a slice), where the partition decides: as the session's (review round 2)
    held = (f" of the {cores} a block holds and bills" if whole and cores is not None else
            " of the whole node a block bills" if whole else ", though a block may hold — and bill — the whole node")
    ran = f", shared by its {workers} worker{'' if workers == 1 else 's'}" if workers is not None else ""
    return (f"; a row's processes can use {cpus} CPU{'' if cpus == 1 else 's'}{held}: the block's worker gets "
            f"cores_per_node {cpus} (Slurm --cpus-per-task={cpus}){ran} — "
            + more_cpus_clause(app, cpus, partition, whole=bool(spec.whole_node), arg="pool cores: N",
                               gpus=bool(spec.gpus or size.gpus)))


def _plan_refused(exc: PoolRefusal) -> CampaignResult:
    if exc.reason == "needs_account":
        return CampaignResult(phase="needs_account", reason="needs_account", notice=f"Nothing was opened: {exc}.")
    return _refused(exc.reason, f"Refused, nothing was opened: {exc}")


FACILITY_BINDS = ("The envelope binds what hpc-bridge starts: this campaign's pool, at most its max_blocks blocks at "
                  "once. It cannot bind a shell or code it cannot see — a qsub or sbatch inside a row, Python's "
                  "subprocess. A hard cap needs the site: an sbank suballocation, a Slurm GrpTRESMins, or a small "
                  "dedicated account.")


def _drain_words(drain_s: int) -> str:
    """The pool's drain_period, by its name (a campaign's own drain — cancel(…, "drain") — is another thing)."""
    if drain_s:
        return f"drain_period {drain_s} s: a block takes no new row that long after it starts"
    return ("no drain_period (the template renders none), so each row checks its block's remaining walltime: it starts "
            "only while its block has the row's task_walltime_s left")


def _pool_life(app: AppCtx, plan: _Plan) -> str:
    """How each block of the pool lives and ends, as the answers say it."""
    words = f"{_drain_words(plan.terms.drain_period_s)}; released after {plan.idle_s:g} s idle"
    if plan.facility:   # the terms' basis already says how a facility's block ends
        return words
    return words + _skipped_end(app)


def _token_words(plan: _Plan) -> str:
    """The one value that makes the pool its own user endpoint, by its one name."""
    return "its pool token (`hpcb_pool`)" if plan.facility else "its own block request (`hpcb_block`)"


def _binds(plan: _Plan) -> str:
    return FACILITY_BINDS if plan.facility else governance.BINDS


def _shown(wire: dict[str, Any]) -> str:
    """The template keys a pool sends, as a user reads them (`queue=debug, max_blocks=2, …`)."""
    return "the template keys " + ", ".join(f"{k}={v}" for k, v in wire.items())


def _key(app: AppCtx, spec: PoolSpec) -> tuple[Any, ...]:
    return (facility_key(app), json.dumps(spec.asked(), sort_keys=True, default=str))


def _narrowed(theirs: Any, call: Any) -> int | None:
    """An envelope's limit as a call may state it: the envelope's own (the user's consent) — lowered by the call,
    never raised. With no envelope yet the call's is the one the yes approves."""
    vals = [int(v) for v in (theirs, call) if v]
    return min(vals) if vals else None


def _limit_refusal(led: Any, e: dict[str, Any] | None, req: EnvelopeRequest, spec: PoolSpec) -> str | None:
    """The pool against the envelope's other dimensions. With no envelope yet (`e` None) the call's own limits are the
    ones its yes approves, so a larger max_concurrent_blocks is a real way out; inside an open envelope its limits are
    fixed (`_narrowed`), so the ways out are a smaller pool, or waiting for its other campaigns to end — unless the
    limit that binds is the one the call narrowed itself, whose ways out are the call's own (review round 2)."""
    mcb = _narrowed((e or {}).get("max_concurrent_blocks"), req.max_concurrent_blocks) if e else \
        req.max_concurrent_blocks
    if mcb:
        held = sum(int(c["max_blocks"]) for c in led.campaigns(envelope_id=e["id"], states=("open", "paused",
                                                                                          "aborting"))) if e else 0
        theirs = int((e or {}).get("max_concurrent_blocks") or 0)
        need = held + spec.max_blocks
        if e is not None and need > int(mcb) and req.max_concurrent_blocks and (not theirs or need <= theirs):
            return (f"this call's own max_concurrent_blocks {int(req.max_concurrent_blocks)} admits no more: the "
                    f"envelope's campaigns may hold up to {held} block(s) already, and this pool asks for "
                    f"{spec.max_blocks} more ("
                    + (f"the envelope's own limit is {theirs}" if theirs else "the envelope sets none")
                    + f") — call again without it, or with one of at least {need}")
        if need > int(mcb):
            out = (f"the envelope's max_concurrent_blocks is {int(mcb)}: its campaigns may hold up to {held} block(s) "
                   f"already, and this pool asks for {spec.max_blocks} more — ")
            if e is None:
                return out + "ask the user for a larger max_concurrent_blocks, or a smaller max_blocks"
            out += "an open envelope's limit is fixed (a yes cannot change it): "
            if int(mcb) - held >= 1:
                return out + f"ask the user for a smaller pool, a max_blocks of at most {int(mcb) - held}"
            return out + "ask the user to wait until the envelope's other campaigns end, or to end one of them"
    mnb = _narrowed((e or {}).get("max_nodes_per_block"), req.max_nodes_per_block) if e else req.max_nodes_per_block
    if mnb and spec.nodes > int(mnb):
        return f"{spec.nodes} nodes is over the envelope's max_nodes_per_block {int(mnb)}"
    allowed = json.loads((e or {}).get("partitions") or "[]") if e else []
    parts = ([x for x in allowed if not req.partitions or x in req.partitions] if allowed else
             list(req.partitions or []))
    if parts and spec.partition and spec.partition not in parts:
        return f"partition {spec.partition!r} is not one the envelope allows ({', '.join(parts)})"
    return None


def _changed_open(exc: sched_channel.EndpointChanged) -> CampaignResult:
    """An open_campaign one of whose sends was refused because the session's endpoint changed under it: nothing
    opened, recorded or reserved — `busy`, `endpoint_changed`, the same call again only on the same facility."""
    again = " Call open_campaign again with the same arguments." if exc.same_facility else ""
    return CampaignResult(phase="busy", reason="endpoint_changed", notice=f"Not opened, and not refused: {exc}.{again}")


# its envelope's first reading may go over an SSH connection already open: said (review r1, E)
@sched_channel.says_ssh_rides
@sched_channel.binds_call_endpoint(   # its sends: the endpoint it started on
    lambda exc, app, **_kw: _changed_open(exc), tool="open_campaign",
    waiting=lambda exc, app, **_kw: CampaignResult(phase="busy", reason=sched_channel.CALL_IN_FLIGHT,
                                                   notice=f"Not opened, and not refused: {exc}."))
async def open_campaign(app: AppCtx, *, pool: Any = None, envelope: Any = None, confirm_spend: bool = False,
                        campaign_id: str | None = None, agent_id: str = "", exclude_jobs: Any = None
                        ) -> CampaignResult:
    """open_campaign (see the tool). The first call states the terms and opens nothing; the user's yes
    (confirm_spend=True) opens the envelope with the campaign, or — inside this session's open envelope — the campaign
    alone; a campaign that fits that envelope opens on its first call (the envelope is the approval, as for a job) —
    when the envelope's yes covers this call (`agent_id`: its consent key, swarm phase 2; another conversation's
    needs its own yes).
    `exclude_jobs`: as submit_job's — the jobs the user says are not theirs to count, applied with their yes and kept
    on the envelope (review round 2: a campaign had no way past a job of another unit)."""
    if _no_facility_bound(app):
        return _refused("no_facility", "No facility is connected: connect_facility first. Nothing was opened.")
    if exclude_jobs is not None and (not isinstance(exclude_jobs, list)
                                     or not all(isinstance(x, str) and NATIVE_ID.fullmatch(x) for x in exclude_jobs)):
        return _refused("invalid", "Refused, nothing was opened: exclude_jobs is a list of scheduler job ids (the ones "
                                   "the notice names)")
    if (own := governance.own_block_refusal(app, exclude_jobs)) is not None:
        return _refused("invalid", f"Refused, nothing was opened: {own}")
    if campaign_id is not None:
        if exclude_jobs:
            return _refused("invalid", "Refused, nothing was resumed: exclude_jobs goes with a new campaign's open, "
                                       "not a resume (campaign_id), which counts nothing new")
        return await _resume(app, campaign_id, confirm_spend=confirm_spend, agent_id=agent_id)
    facility = facility_caps(app).facility_endpoint   # a facility endpoint: drain-only, shaped by its template (3b)
    eid = app.state.endpoint_id
    if eid is None:
        return _refused("no_facility", "No endpoint is up: connect_facility first. Nothing was opened.")
    try:
        spec = parse_pool(pool)
    except PoolRefusal as exc:
        return _refused(exc.reason, f"Refused, nothing was opened: {exc}")
    load = facility_uep(app).load_template
    if facility and facility_uep(app).template_text is None and load is not None:
        try:   # the template not read yet: read before anything is offered
            await load()
        except Exception:  # noqa: BLE001 - not read: fit_facility_pool refuses by name (mep)
            pass
    takes = True if facility else facility_uep(app).takes_pools
    adopt = facility_uep(app).adopt_endpoint
    if takes is None and adopt is not None:   # the template not read yet: read before anything is offered
        try:
            await adopt(eid)
        except Exception:  # noqa: BLE001 - not read: said below
            pass
        takes = facility_uep(app).takes_pools
    if takes is not True:
        if takes is False:
            return _refused("stale_template", (
                "Refused, nothing was opened: this endpoint was configured before hpc-bridge wrote a pool's keys "
                "(drain_period, max_idletime) into its template, so a pool's blocks would never drain before their "
                "walltime (a task taken as a block ends dies with it) and would idle-release at the endpoint's own "
                "window. To run campaigns here: teardown_endpoint, then connect_facility, to configure it again — or "
                "run_batch on the session's block."))
        return _refused("stale_template", (
            "Refused, nothing was opened: the endpoint's template could not be read, so whether it renders a pool's "
            "keys (drain_period, max_idletime) is not known. Try again; if it persists, teardown_endpoint, then "
            "connect_facility, to configure it again."))
    try:
        req = EnvelopeRequest(**(envelope or {})) if not isinstance(envelope, EnvelopeRequest) else envelope
        governance.check_envelope(req)
        hours = governance._deadline_hours(req)
    except (TypeError, ValueError, sched_channel.JobRefusal) as exc:
        return _refused("invalid", f"Refused, nothing was opened: the envelope: {exc}")
    if facility and req.at_deadline == "abort":
        return _refused("invalid", "Refused, nothing was opened: at_deadline 'abort' cannot be done on a facility "
                                   "endpoint (hpc-bridge has no channel to its scheduler, so nothing here can end the "
                                   "pool): send at_deadline 'drain' — the campaign stops admitting at its deadline. "
                                   + personal_route_pointer(app))
    led = _led(app)
    account = spec.account or warmth._seed_uec(app, "compute", session_size=False).get("account") or None
    mine, orphan = governance.find_envelope(app, account)
    if mine is None and orphan is not None:
        return await _offer_again(app, orphan, spec, req, confirm_spend=confirm_spend, agent_id=agent_id,
                                  exclude=exclude_jobs)
    if mine is not None and not governance.covers(mine, agent_id):
        if not confirm_spend:
            return CampaignResult(phase="needs_confirmation", reason="envelope_other_agent",
                                  envelope=governance.envelope_info(app, mine),
                                  notice=governance.another_agents_envelope(mine, "campaigns"))
        governance.add_agent(app, mine, agent_id)
    key = _key(app, spec)
    deadline = (float(mine["deadline"]) if mine is not None else
                governance.proposal_deadline(app.campaign_proposals, key, spec.walltime_s, hours))
    try:   # off the event loop: a facility's template renders in a child process
        plan = await asyncio.to_thread(_plan, app, spec, deadline, req.site_backstop)
    except PoolRefusal as exc:
        return _plan_refused(exc)
    if spec.walltime_s > deadline - _now():
        return _refused("invalid", f"Refused, nothing was opened: a block's walltime ({spec.walltime}) does not fit "
                                   "before the envelope's deadline — ask for a longer deadline or a shorter walltime")
    if (why := _limit_refusal(led, mine, req, spec)) is not None:
        return CampaignResult(phase="needs_confirmation", reason="envelope_limit", terms=plan.terms,
                              notice=f"{why}. Nothing was opened.")
    if mine is not None:
        if exclude_jobs and confirm_spend:
            if (why := governance.exclusion_refusal(app, mine, exclude_jobs)) is not None:
                return _refused("invalid", f"Refused, nothing was opened: {why}")
            mine = sched_jobs.exclude_on_yes(app, mine, exclude_jobs)
        return await _open_in(app, mine, plan, limit_blocks=req.max_concurrent_blocks)
    # no envelope of this session here: propose one (the campaign's terms), or open it on the yes (governance.propose)
    p = await governance.propose(app, req, proposals=app.campaign_proposals, key=key, account=account, unit=plan.unit,
                                 worst=plan.terms.worst_case, basis=plan.terms.basis, deadline=deadline,
                                 confirm_spend=confirm_spend, what="campaign", call="open_campaign",
                                 nothing="Nothing was opened.", binds=_binds(plan), exclude=exclude_jobs,
                                 readable=not plan.facility)
    if p.answer == "refused":
        return _refused(p.reason, p.words)
    if p.answer == "ask":
        return CampaignResult(phase="needs_confirmation", reason=p.reason, terms=plan.terms, envelope=p.info,
                              notice=p.words)
    if p.answer == "propose":
        return CampaignResult(phase="needs_confirmation", reason=p.reason, terms=plan.terms, envelope=p.info,
                              user_endpoint_config=dict(plan.shown), notice=(
                                  p.words
                                  + f"This campaign needs the user's yes to a budget envelope first — nothing was "
                                  f"opened or started. The pool: {plan.terms.basis} = at most "
                                  f"{sched_channel.fig_up(plan.terms.worst_case)} {plan.unit}"
                                  f"{cost_words(plan.terms, plan.unit)}; init_blocks 0 (no block starts "
                                  f"before a row is admitted), min_blocks 0, up to {spec.max_blocks} block(s) of "
                                  f"{spec.walltime}; {_pool_life(app, plan)}. It would send {_shown(plan.shown)}, "
                                  f"and {_token_words(plan)} on the yes. The envelope: a cap of "
                                  f"{sched_channel.fig_up(p.cap)} {plan.unit}, deadline {p.info.deadline}, site "
                                  f"backstop {req.site_backstop or 'none'}.{p.note} "
                                  f"{_binds(plan)} Ask the user; on their yes call open_campaign again with the same "
                                  "arguments and confirm_spend=True."))
    e, refused = governance.open_envelope(app, req, p, account=account, unit=plan.unit, agent_id=agent_id,
                                          exclude=exclude_jobs)
    if e is None:
        return _refused("envelope_ceiling", (refused.notice if refused is not None else None) or "")
    return await _open_in(app, e, plan)


async def _offer_again(app: AppCtx, e: dict[str, Any], spec: PoolSpec, req: EnvelopeRequest, *,
                       confirm_spend: bool, agent_id: str = "", exclude: list[str] | None = None) -> CampaignResult:
    """An envelope another session approved (its server is gone): offered again (`sched_jobs.offer_again`); the yes
    makes it this session's (`sched_jobs.take_offer`), and the campaign opens in it."""
    try:
        plan = await asyncio.to_thread(_plan, app, spec, float(e["deadline"]), e.get("site_backstop"))
    except PoolRefusal as exc:
        return _plan_refused(exc)
    if not confirm_spend:
        e, info, words = await sched_jobs.offer_again(app, e, need=plan.terms.worst_case, basis=plan.terms.basis,
                                                      what="campaign", call="open_campaign",
                                                      nothing="Nothing was opened.")
        return CampaignResult(phase="needs_confirmation", reason="envelope_new_session", terms=plan.terms,
                              envelope=info, notice=words)
    if (refused := sched_jobs.take_offer(app, e, req.cap, agent_id, exclude,   # the ceiling, as for a job
                                         nothing="Nothing was opened.")) is not None:
        return _refused(refused.reason or "envelope_ceiling", refused.notice or "")
    return await _open_in(app, _led(app).envelope(e["id"]) or e, plan)


def _busy(app: AppCtx, e: dict[str, Any], plan: _Plan, wait: tuple[str, str]) -> CampaignResult:
    return CampaignResult(phase="busy", reason=wait[0], terms=plan.terms, envelope=governance.envelope_info(app, e),
                          notice=wait[1])


async def _open_in(app: AppCtx, e: dict[str, Any], plan: _Plan, *, limit_blocks: int | None = None
                   ) -> CampaignResult:
    """Reserve the campaign's worst case in envelope `e` (BEGIN IMMEDIATE: it fits, or nothing is recorded) — on an
    SSH endpoint only once what else the user runs has been read into it (`governance.first_reading`) and, on Slurm, the
    deadline said in the cluster's local time (`_deadline_local`); either not done just now answers `busy`, the yes kept
    on the open envelope — then record the campaign with its own block request and build its pool's runner. No task is
    sent: init_blocks 0. On SSH its pool blocks' steward is placed first (off app.lock), its key in the config the
    campaign keeps whole."""
    led = _led(app)
    if not plan.facility:   # a facility endpoint's scheduler is never read (no channel): its envelope said so
        try:
            e, wait, _read = await governance.first_reading(app, e, call="open_campaign", done="opened")
        except sched_channel.LoginRefusal as exc:   # no Globus login works: refused as submit_job's, the yes kept
            return _refused("no_login", sched_channel.login_refusal_words(e, str(exc)[:1000], call="open_campaign",
                                                                          nothing="Refused, nothing was opened:"),
                            terms=plan.terms, envelope=governance.envelope_info(app, e))
        if wait is not None:
            return _busy(app, e, plan, wait)
    # a yes cannot fix it: refused
    if (why := governance.unit_refusal(e, plan.unit, call="open_campaign")) is not None:
        return _refused("envelope_unit",
                        f"Refused: the campaign: {why}. Nothing was opened.{governance.close_words(e)}",
                        terms=plan.terms, envelope=governance.envelope_info(app, e))
    local: str | None = None
    if not plan.facility and sched_of(app).has_deadline:
        local, unsaid = await _deadline_local(app, plan.deadline)
        if unsaid is not None:
            return _busy(app, e, plan, (unsaid[0], governance.wait_words(
                e, f"{unsaid[1]}, and every pool block carries it as --deadline", call="open_campaign", done="opened",
                tail="" if unsaid[0] == "login_channel_busy" else (" If it keeps answering this, tell the user."
                                                                         + governance.close_words(e)))))
    used = {int(c["token"]) for c in led.campaigns()}
    rt = app.shapes.get("compute")
    if rt is not None and block_number(rt.user_endpoint_config.get("hpcb_block")) is not None:
        used.add(int(rt.user_endpoint_config["hpcb_block"]))
    token = secrets.randbelow(BLOCK_MAX - 1) + 1
    while token in used:
        token = secrets.randbelow(BLOCK_MAX - 1) + 1
    cid = "camp-" + secrets.token_hex(6)
    prep: stewards.Prepared | None = None
    if plan.facility:   # a facility endpoint: its pool token (`hpcb_pool`) where its template lets one ride
        try:
            fitted = await asyncio.to_thread(fit_facility_pool, app, plan.spec, pool_token=token,
                                             min_charge_h=plan.min_h)
        except PoolRefusal as exc:
            return _plan_refused(exc)
        # a steward in each pool block, ITS stop (StewardChannel): its key in the config the campaign keeps whole, only
        # where the template carries it as an added line (stewards off: nothing, and the config as it was)
        wire, prep = await _facility_steward(app, plan, token, cid, fitted)
    else:
        runtime = dict(plan.uec)
        runtime["hpcb_block"] = token
        if local:
            runtime["scheduler_options"] = resources._with_line(runtime.get("scheduler_options"),
                                                                f"#SBATCH --deadline={local}")
        # a steward in each pool block, a witness (the stop stays LoginShapeChannel's): its key in the config the
        # campaign keeps whole (hpc_bridge.stewards; stewards off: nothing, and the config as it was)
        prep = await stewards.prepare_pool(app, runtime, walltime_s=plan.spec.walltime_s)
        if prep is not None and prep.placement.mailbox:
            stewards.set_key(runtime, stewards.key_of(prep.placement.mailbox, cid))
        wire = facility_uep(app).dispatch_uec(runtime)
    try:
        # nothing reserved or recorded for an endpoint that went
        if (changed := sched_channel.call_changed(app)) is not None:
            return _changed_open(changed)
        return await _record_open(app, e, plan, cid, token, wire, prep, limit_blocks=limit_blocks)
    finally:
        await stewards.discard(app, prep)   # a campaign not recorded: its steward's mailbox goes


async def _facility_steward(app: AppCtx, plan: _Plan, token: int, cid: str,
                            fitted: _Fitted) -> tuple[dict[str, Any], stewards.Prepared | None]:
    """A facility pool's steward (off app.lock): the placement (stewards.prepare_pool, facility: the install and a
    credential this process laid down there must cover the pool's walltime), then the pool fitted again with its key —
    taken only where the template renders the steward's line added before what it renders with none
    (stewards.adds_only_the_steward) and the schema's bounds still hold. Anything else: the pool's config as it was,
    and why none (`not_rendered`), its placement's mailbox discarded. Returns (the wire to send, the placement)."""
    prep = await stewards.prepare_pool(app, fitted.runtime, walltime_s=plan.spec.walltime_s, facility=True)
    if prep is None or not prep.placement.mailbox:
        return fitted.wire, prep
    key = stewards.key_of(prep.placement.mailbox, cid)
    text = stewards.snippet(prep.placement.mailbox, cid, plan.spec.walltime_s, wait=True)
    try:
        keyed = await asyncio.to_thread(fit_facility_pool, app, plan.spec, pool_token=token, min_charge_h=plan.min_h,
                                        steward=key)
        ok = await asyncio.to_thread(stewards.adds_only_the_steward, app, fitted.wire, keyed.wire, text)
    except PoolRefusal:
        ok = False
    if ok:
        return keyed.wire, prep
    await stewards.discard(app, prep)
    return fitted.wire, stewards.Prepared(stewards.Placement(None, "not_rendered"))


async def _record_open(app: AppCtx, e: dict[str, Any], plan: _Plan, cid: str, token: int, wire: dict[str, Any],
                       prep: stewards.Prepared | None, *, limit_blocks: int | None) -> CampaignResult:
    """`_open_in`'s last step: the worst case reserved in envelope `e`, the campaign `cid` recorded with its own block
    request (`token`) and its config as sent (`wire`), its steward's row written once it is (`prep`), and its pool's
    runner built."""
    led = _led(app)
    eid = _eid(app)
    uh = pool_backend.uec_hash(wire)
    job_id = sched_channel._new_id("job")
    try:
        led.reserve_job(e["id"], job_id, session=app.session_token, worst_case=plan.terms.worst_case,
                        nodes=1, account=plan.account, partition=plan.partition, source="campaign",
                        walltime_s=plan.spec.walltime_s, rate=plan.rate, min_charge_h=plan.min_h,
                        deadline=float(e["deadline"]), blocks=plan.spec.max_blocks, limit_blocks=limit_blocks,
                        **own_columns(app, plan.unit, plan.partition))
    except EnvelopeExhausted as exc:
        info = governance.envelope_info(app, led.envelope(e["id"]) or e)
        if not math.isfinite(exc.held):   # the ledger failed closed on a hold it cannot read: said, never a figure
            return CampaignResult(phase="needs_confirmation", reason="envelope_exhausted", terms=plan.terms,
                                  envelope=info, notice=f"{governance.unreadable_hold(e)} Nothing was opened.")
        smaller = "for a smaller pool (fewer max_blocks) or " if plan.spec.max_blocks > 1 else ""   # none below 1
        return CampaignResult(phase="needs_confirmation", reason="envelope_exhausted", terms=plan.terms, envelope=info,
                              notice=(f"This campaign does not fit envelope {e['id']}, which binds everything "
                                      f"hpc-bridge starts: its worst case is "
                                      f"{sched_channel.fig_up(plan.terms.worst_case)} {plan.unit} "
                                      f"({plan.terms.basis}) and {sched_channel.fig_down(info.remaining)} of "
                                      f"{fig(info.cap)} is left "
                                      f"({exc}). open_campaign cannot raise this envelope's cap. Ask the user "
                                      f"{smaller}to wait for the envelope's other work to end (or to end some of "
                                      "it) — do not split the work to fit. Nothing was opened."))
    except EnvelopeError as exc:
        return CampaignResult(phase="needs_confirmation", reason="envelope_limit", terms=plan.terms,
                              envelope=governance.envelope_info(app, led.envelope(e["id"]) or e),
                              notice=f"The envelope does not admit this campaign: {exc}. Nothing was opened.")
    terms = plan.terms.model_copy(update={"deadline": iso_utc(float(e["deadline"])) or plan.terms.deadline})
    led.add_campaign(cid, facility=facility_key(app), endpoint_id=eid, scheduler=scheduler_of(app),
                     session=app.session_token, owner=ledger_session.owner_of(app), uec=wire, uec_hash=uh,
                     pool=plan.spec.asked(), terms=terms.model_dump(), task_walltime_s=plan.spec.task_walltime_s,
                     walltime_s=plan.spec.walltime_s, max_blocks=plan.spec.max_blocks, nodes=1,
                     workers_per_node=plan.workers, drain_period_s=plan.terms.drain_period_s,
                     max_idletime_s=plan.idle_s, deadline=float(e["deadline"]),
                     at_deadline=str(e.get("at_deadline") or "drain"), envelope_id=e["id"], job_id=job_id,
                     block_request=token)
    if prep is not None:
        stewards.keep_box(app, "campaign", cid, prep)   # its steward's row, now that its record exists
    camp = led.campaign(cid)
    assert camp is not None
    _live(app, camp)
    _start_loop(app, cid)   # its deadline acts with no tool call (review round 1)
    ledger_session.journal({"event": "campaign.open", "campaign_id": cid, "max_blocks": plan.spec.max_blocks,
                            "worst_case": terms.worst_case})
    info = governance.envelope_info(app, led.envelope(e["id"]) or e)
    ends = (f"end it with cancel('{cid}', 'drain') — drain-only here: a facility endpoint gives hpc-bridge no channel "
            "to its scheduler, so an abort cannot be done" if plan.facility else
            f"end it with cancel('{cid}', 'drain') or cancel('{cid}', 'abort')")
    return CampaignResult(phase="open", campaign=info_of(app, camp), terms=terms, envelope=info,
                          user_endpoint_config=dict(wire), notice=(
        f"{cid} is open in envelope {e['id']} with NO block started: its pool's first block starts with the first row "
        f"admitted. Its own user endpoint, up to {plan.spec.max_blocks} block(s) of {plan.spec.walltime} "
        f"({terms.basis}: at most {sched_channel.fig_up(terms.worst_case)} {plan.unit}{cost_words(terms, plan.unit)}); "
        f"{_pool_life(app, plan)}. "
        f"Send rows with run_batch(command, rows, "
        f"task_walltime_s ≤ {plan.spec.task_walltime_s:g}, campaign_id='{cid}'); follow it with status('{cid}'); "
        f"{ends}."))


async def _resume(app: AppCtx, cid: str, *, confirm_spend: bool, agent_id: str = "") -> CampaignResult:
    """open_campaign(campaign_id=…): a paused campaign — a drain, a restart, another session — resumes only on the
    user's yes; the same pool, the same config, the same user endpoint."""
    if not isinstance(cid, str) or not CAMP_ID.match(cid):
        return _refused("invalid", f"{cid!r} is no campaign id (camp-<12 hex>)")
    led = _led(app)
    camp = led.campaign(cid)
    if camp is None:
        return _refused("invalid", f"no campaign {cid} in the ledger")
    camp = _refresh(app, camp)
    terms = _terms_of(camp)
    if camp["state"] in ("aborting", "closed"):
        return _refused("closed", f"{cid} is {camp['state']}: it cannot be resumed. Open a new campaign.",
                        campaign=info_of(app, camp), terms=terms)
    if camp["state"] == "open" and _mine(app, camp):
        if (why := _elsewhere(app, camp)) is not None:   # before anything of it is made here
            return _refused("elsewhere", f"Refused: {why}.", campaign=info_of(app, camp), terms=terms)
        _live(app, camp)
        return CampaignResult(phase="open", campaign=info_of(app, camp), terms=terms, envelope=_envelope_of(app, camp),
                              notice=f"{cid} is open: nothing to resume.")
    if camp["state"] == "open" and led.holder_alive(_owner_row(camp)):
        return _refused("invalid", f"{cid} is run by another hpc-bridge server ({_owner_row(camp)}): only that server "
                                   f"admits for it. status('{cid}') reads it from here.", campaign=info_of(app, camp))
    if _now() >= float(camp["deadline"]):
        return _refused("closed", f"{cid}'s deadline has passed: it cannot be resumed. Open a new campaign.",
                        campaign=info_of(app, camp), terms=terms)
    if (why := _elsewhere(app, camp)) is not None:
        return _refused("elsewhere", f"Refused: {why}.", campaign=info_of(app, camp), terms=terms)
    e0 = led.envelope(camp.get("envelope_id") or "")
    if e0 is not None and e0.get("approved_by") != app.session_token and governance._owner_alive(app, e0):
        return _refused("invalid", f"{cid}'s envelope {e0['id']} is another hpc-bridge session's, whose server still "
                                   f"runs: only that session admits for it. status('{cid}') reads it from here.",
                        campaign=info_of(app, camp), terms=terms)
    if e0 is None or e0["state"] not in ENVELOPE_ADMITTING:   # review round 2: the envelope governs a resume too
        what = f"envelope {e0['id']} is {e0['state']}" if e0 is not None else "envelope is gone from the ledger"
        return _refused("closed", f"Refused, nothing was sent: {cid}'s {what} — it admits nothing more, so the "
                                  "campaign cannot be resumed. Open a new campaign (it proposes a new envelope).",
                        campaign=info_of(app, camp), terms=terms, envelope=_envelope_of(app, camp))
    reason = camp.get("pause_reason") or "restart"
    if not confirm_spend:
        return CampaignResult(phase="needs_confirmation", reason="restart" if reason in ("restart", "new_session")
                              else reason, campaign=info_of(app, camp), terms=terms, envelope=_envelope_of(app, camp),
                              notice=(f"{cid} is paused ({reason}): it admits nothing until the user says yes again — "
                                      f"open_campaign(campaign_id='{cid}', confirm_spend=True). Its terms are "
                                      "unchanged (the same pool and config)."))
    e = led.envelope(camp.get("envelope_id") or "")
    if e is not None and e.get("approved_by") != app.session_token:
        sched_jobs.take_offer(app, e, None, agent_id)       # rebound at its own cap: the ceiling is not asked again
    elif e is not None:
        governance.add_agent(app, e, agent_id)              # this agent's own yes to the envelope it resumes under
    own = ledger_session.owner_of(app)
    led.update_campaign(cid, session=app.session_token, owner_host=own.host, owner_pid=own.pid,
                        owner_start=own.started, heartbeat=_now())
    camp = _set_state(app, {**camp, "session": app.session_token}, "resume", reason=None)
    old = app.campaigns.pop(cid, None)
    live = _live(app, camp)
    if old is not None:   # this process's own chunks still out: kept, never sent again
        live.futures, live.ids_seen = old.futures, old.ids_seen
    await _reconcile(app, camp, live)
    async with app.lock:
        admitted = _admit(app, led.campaign(cid) or camp)
    _start_loop(app, cid)
    camp = led.campaign(cid) or camp
    return CampaignResult(phase="open", campaign=info_of(app, camp), terms=terms, envelope=_envelope_of(app, camp),
                          notice=f"{cid} resumed on the user's yes: {admitted} task(s) admitted now.")


# ---- admission and collection --------------------------------------------------------------------------------------

def _names_of(led: Any, live: _Live, bid: str) -> set[str]:
    if bid not in live.names:
        names = {"index"}
        for row in led.tasks(bid):
            r = json.loads(row["row_json"])
            names |= set(r) if isinstance(r, dict) else {"row"}
        live.names[bid] = names
    return live.names[bid]


def _admit(app: AppCtx, camp: dict[str, Any]) -> int:
    """Fill the campaign's window: each free task takes the next chunk of the batch with the fewest tasks out (round
    robin), reserved in the ledger (BEGIN IMMEDIATE: open, this session's, not retired, a free slot) and sent to the
    pool's own runner — at most PASS_MAX_BYTES of scripts a pass. Callers hold app.lock."""
    if camp["state"] != "open" or not _mine(app, camp) or _elsewhere(app, camp) is not None:
        return 0
    led = _led(app)
    live = _live(app, camp)
    if _held_until(app, camp, live) is not None:
        return 0
    cid = camp["id"]
    win = _window_of(camp)
    row_engine.wrapper_code()   # read before a chunk is reserved: a missing file raises with nothing changed
    sent = 0
    left = PASS_MAX_BYTES
    for _ in range(win):
        bs = [b for b in led.campaign_batches(cid) if b["state"] == "admitting"]
        cands = []
        for b in bs:
            c = led.counts(b["id"])
            if c.get("backlog", 0):
                out = len({t["chunk"] for t in led.tasks(b["id"], states=HOLDING) if t.get("chunk")})
                cands.append((out, float(b["created_at"]), b))
        if not cands:
            break
        _o, _t, b = min(cands, key=lambda x: (x[0], x[1]))
        backlog = sum(led.counts(x["id"]).get("backlog", 0) for _a, _b2, x in cands)
        k = next_chunk(_walls(camp), window=win, backlog=backlog)
        chunk = "c" + secrets.token_hex(8)
        try:
            rows = led.reserve_chunk(cid, b["id"], ledger_session.owner_of(app), k, window=win, chunk=chunk,
                                     uec_hash=live.uec_hash, endpoint_id=str(camp.get("endpoint_id") or ""),
                                     session=app.session_token)
        except (CampaignNotOpen, RetiredConfig):
            break
        if not rows:
            break
        session = session_shell.Session(str(b.get("session_id") or "default"), app.scratch_root)
        # the terms' row_walltime_check (a facility template that renders no drain_period): each row first checks
        # that its block has the row's bound left
        check = bool(getattr(_terms_of(camp), "row_walltime_check", False))
        need = float(b["task_walltime_s"]) + row_engine.WRAPPER_TAIL_S + row_engine.MARGIN_S if check else 0.0
        build = functools.partial(chunk_script, str(b["command"]), results_dir=str(b["results_dir"]),
                                  batch_id=b["id"], task_walltime_s=float(b["task_walltime_s"]), session=session,
                                  names=_names_of(led, live, b["id"]), env_rec=env_mod.record_of(b), chunk=chunk,
                                  need_left_s=need)
        script = build([(t.index, t.attempt, t.row) for t in rows])
        while len(script) > left and len(rows) > 1:   # over what this pass may still send: its last rows go back
            keep = max(1, min(len(rows) - 1, len(rows) * max(0, left) // len(script)))
            for t in rows[keep:]:
                led.unsend(b["id"], t.index, t.attempt)
            rows = rows[:keep]
            script = build([(t.index, t.attempt, t.row) for t in rows])
        if len(script) > left and sent:   # not one row fits what is left: the next pass sends it
            for t in rows:
                led.unsend(b["id"], t.index, t.attempt)
            break
        left -= len(script)
        try:
            fut = live.runner.submit(script)
        except Exception as exc:  # noqa: BLE001 - never sent: the rows go back as they were
            for t in rows:
                led.unsend(b["id"], t.index, t.attempt)
            live.runner = _runner_for(app, camp)
            print(f"hpc-bridge: campaign {cid} chunk was not sent ({type(exc).__name__}: {exc})", file=sys.stderr)
            break
        live.futures[chunk] = fut
        led.update_campaign(cid, last_send_at=_now())
        tid = getattr(fut, "task_id", None)
        for t in rows:
            if tid:
                led.set_task_id(b["id"], t.index, t.attempt, str(tid))
                live.ids_seen.add(chunk)
            ledger_session.journal({"event": "batch.admit", "batch_id": b["id"], "campaign_id": cid, "index": t.index,
                                    "attempt": t.attempt, "task_id": tid, "chunk": chunk, "rows": len(rows),
                                    "in_flight": led.chunks_out(cid), "capacity": win})
        sent += 1
    if sent:
        led.update_campaign(cid, heartbeat=_now())
        _note_group(app, camp, live)
    return sent


def _note_group(app: AppCtx, camp: dict[str, Any], live: _Live) -> None:
    """The pool runner's task group, once the service minted it, on the record: a restarted server finds there the
    chunks whose ids it never recorded."""
    tg = getattr(live.runner, "task_group_id", None)
    if tg and str(tg) not in live.groups:
        _led(app).add_task_group(camp["id"], str(tg))
        live.groups.add(str(tg))


def _note_ids(app: AppCtx, camp: dict[str, Any], live: _Live) -> None:
    """Task ids the SDK set after the submit returned (its submitter thread sends, and the service answers, later):
    recorded on the chunk's rows as soon as they exist — the moment of the actual send, which the abort's grace counts
    from."""
    led = _led(app)
    for chunk, fut in list(live.futures.items()):
        tid = getattr(fut, "task_id", None)
        if not tid or chunk in live.ids_seen:
            continue
        for t in led.chunk_rows(chunk):
            if t["state"] in HOLDING and not t.get("task_id"):
                led.set_task_id(t["batch_id"], int(t["idx"]), int(t["attempt"]), str(tid))
        live.ids_seen.add(chunk)
        led.update_campaign(camp["id"], last_send_at=_now())
    _note_group(app, camp, live)


_FIELDS = ("rc", "tail", "stderr_tail", "stdout_path", "stdout_bytes", "truncated", "job_id", "host", "workers",
           "remaining_s", "started_at", "wall_s", "cpu_s", "peak_rss_kb", "why", "nproc", "cpus", "gpu_ids")


def _report_fields(rep: row_engine.TaskReport) -> dict[str, Any]:
    out = {"rc": rep.rc, "tail": rep.tail[-row_engine.TAIL_BYTES:],
           "stderr_tail": rep.stderr_tail[-row_engine.STDERR_TAIL_BYTES:],
           "stdout_path": rep.stdout_path, "stdout_bytes": rep.stdout_bytes, "truncated": int(bool(rep.truncated)),
           "job_id": rep.job, "host": rep.host, "workers": rep.workers, "remaining_s": rep.remaining_s,
           "started_at": rep.started, "wall_s": rep.wall_s, "cpu_s": rep.cpu_s, "peak_rss_kb": rep.peak_rss_kb,
           "why": rep.why, "nproc": rep.nproc, "cpus": rep.cpus, "gpu_ids": rep.gpu_ids}
    return {k: v for k, v in out.items() if k in _FIELDS}


def _ended_state(b: dict[str, Any]) -> str:
    return "cancelled" if b.get("cancel_requested") == "abort" or b["state"] == "cancelled" else "backlog"


def _collect(app: AppCtx, camp: dict[str, Any]) -> dict[str, Any]:
    """Every chunk of this process's that came back: its rows settled from their own results, the rows it never
    started back to the backlog (cancelled once their batch is), the block's workers and job learnt, the rows' walls
    kept for the next chunk's size. A row its chunk said nothing of is lost, on that evidence."""
    live = app.campaigns.get(camp["id"])
    if live is None:
        return camp
    _note_ids(app, camp, live)
    for chunk, fut in list(live.futures.items()):
        if not fut.done():
            continue
        live.futures.pop(chunk, None)
        try:
            res = fut.result()
            err = None
        except Exception as exc:  # noqa: BLE001 - the endpoint's verdict on the whole task
            res, err = None, f"{type(exc).__name__}: {exc}"
        _settle_chunk(app, camp, chunk, res, err)
    _finish_batches(app, camp["id"])
    return _led(app).campaign(camp["id"]) or camp


def _settle_chunk(app: AppCtx, camp: dict[str, Any], chunk: str, res: Any, err: str | None) -> None:
    """One chunk's answer — its future's, or a REST pull's after a restart: its rows settled from their own results,
    the rows it never started back to the backlog (cancelled once their batch is), a duplicate attempt holding its slot
    as submit_unknown (its first copy's result is still to come), the block's workers and job learnt, the rows' walls
    kept for the next chunk's size. A row its chunk said nothing of is lost, on that evidence."""
    led = _led(app)
    camp = led.campaign(camp["id"]) or camp
    walls = _walls(camp)
    seen = json.loads(camp.get("blocks_seen") or "[]")
    workers = camp.get("workers_seen")
    rows = [r for r in led.chunk_rows(chunk) if r["state"] in HOLDING]
    if rows:
        bid = rows[0]["batch_id"]
        b = led.batch(bid)
        got = parse_chunk(row_engine.shell_fields(res)[1]) if res is not None else ChunkResult()
        if got.failed and not got.reports:
            err = err or f"the chunk could not run: {got.failed}"
        by = {(r["idx"], int(r["attempt"])): r for r in rows}
        done: set[tuple[int, int]] = set()
        for rep in got.reports:
            key = (rep.index, rep.attempt)
            if key not in by:
                continue
            done.add(key)
            if rep.duplicate:
                led.settle(bid, rep.index, rep.attempt, "submit_unknown", only_from=HOLDING, unknown_since=_now(),
                           evidence="a duplicate attempt (a retried send ran it twice): its first copy's result is "
                                    "still to come")
                continue
            if rep.cancelled:
                state = "cancelled"
            elif rep.rc == 0:
                state = "done"
            else:
                state = "failed"
            fields = _report_fields(rep)
            led.settle(bid, rep.index, rep.attempt, state, only_from=HOLDING, settled_by="result", **fields)
            ledger_session.event(bid, "batch.settle", rep.index, rep.attempt, state, campaign_id=camp["id"],
                                 job_id=rep.job, rc=rep.rc)
            if rep.wall_s is not None:
                walls.append(float(rep.wall_s))
            if rep.workers:
                workers = int(rep.workers)
            if rep.job and rep.job not in seen:
                seen.append(rep.job)
                led.add_block_seen(bid, rep.job)
        for i in got.unstarted:
            r = next((x for x in rows if x["idx"] == i), None)
            if r is not None and (i, int(r["attempt"])) not in done:
                led.unsend(bid, i, int(r["attempt"]), state=_ended_state(b))
                done.add((i, int(r["attempt"])))
        if got.late_job and got.late_job not in seen:   # a block that took the chunk: seen, though it ran nothing
            seen.append(got.late_job)
            led.add_block_seen(bid, got.late_job)
        live = app.campaigns.get(camp["id"])
        if got.late and not got.reports and live is not None:
            # its block was too near its end for any of them: send nothing until it ends (the time it reported left) or
            # idle-releases with nothing sent (the pool's idle release and parsl's strategy margin), whichever is first
            # — so it goes, and new work gets a fresh block (fix round 1: a 30 s hold kept it busy, never released)
            left = max(0.0, float(got.late_left or 0))
            idle = float(camp.get("max_idletime_s") or ENGINE_IDLE_S) + LATE_IDLE_MARGIN_S
            live.late[got.late_job or "?"] = (_now() + min(left, idle), left)
        for key in by:
            if key in done:
                continue
            why = err or "its task ended with no result for it"
            if int(b.get("idempotent") or 0) and _ended_state(b) == "backlog":
                led.settle(bid, key[0], key[1], "backlog", only_from=HOLDING, evidence=why)
            else:
                led.settle(bid, key[0], key[1], "lost", only_from=HOLDING, settled_by=f"evidence: {why}"[:400],
                           evidence=why[:400])
            ledger_session.event(bid, "batch.settle", key[0], key[1], "lost", campaign_id=camp["id"], why=why[:200])
    upd: dict[str, Any] = {"walls": json.dumps(walls[-WALLS_KEPT:]), "blocks_seen": json.dumps(seen)}
    if workers:
        upd["workers_seen"] = int(workers)
    led.update_campaign(camp["id"], **upd)


async def _reconcile(app: AppCtx, camp: dict[str, Any], live: _Live) -> None:
    """After a restart (§4, as phase 1): the chunks a dead server sent, which this process holds no future for. One
    whose task id is on the record is pulled by REST and settled from its answer (pending: it may still run, and holds
    its slot). One whose id was never recorded is looked for in the campaign's task groups: a task the ledger does not
    know is pulled, and its answer names its chunk (`HPCB_CHUNK`); once every task of the recorded groups is accounted
    for, a row of an idempotent batch still without one goes back to the backlog. A non-idempotent one is never sent
    again on absence alone: its task may be in a group no record names, so it is lost on that evidence. A task
    of the groups that failed was sent, and its answer names no chunk: while one is there, no row is called never sent —
    each chunk still unplaced is settled from that failure, as phase 1 settles a failed task (review round 2).
    It only reads the service: in any state but closed, it starts nothing."""
    led = _led(app)
    stray = [t for t in led.campaign_holding(camp["id"]) if t.get("chunk") not in live.futures]
    if not stray or (live.last_rest and _now() - live.last_rest < REST_EVERY_S):
        return
    client = _rest_client(app, live)
    if client is None:
        return
    live.last_rest = _now()
    by_tid: dict[str, str] = {}
    for t in stray:
        if t.get("task_id") and t.get("chunk"):
            by_tid[str(t["task_id"])] = str(t["chunk"])
    if by_tid:
        try:
            got = await asyncio.to_thread(row_engine.collect_rest, client, list(by_tid))
        except Exception as exc:  # noqa: BLE001 - the service unreachable: the next pass tries again
            print(f"hpc-bridge: campaign {camp['id']}: REST pull failed ({exc})", file=sys.stderr)
            got = {}
        for tid, r in got.items():
            if r.state == "success":
                _settle_chunk(app, camp, by_tid[tid], r.result, None)
            elif r.state == "failed":
                _settle_chunk(app, camp, by_tid[tid], None, r.error)
    # rows whose task the record does not name — never recorded, or a duplicate whose first copy's id is unknown —
    # are looked for in the task groups
    unsent = [t for t in led.campaign_holding(camp["id"]) if t.get("chunk") not in live.futures
              and (not t.get("task_id") or t["state"] == "submit_unknown")]
    groups = led.task_groups(camp["id"])
    if not unsent or not groups:
        _finish_batches(app, camp["id"])
        return
    ids = await row_engine.group_tasks(client, camp["id"], groups)
    if ids is None:
        return
    known = {str(t["task_id"]) for b in led.campaign_batches(camp["id"]) for t in led.tasks(b["id"])
             if t.get("task_id")}
    strays = [i for i in ids if i not in known]
    pending = False
    unplaced: list[str] = []   # a task the service lists, sent, whose answer names no chunk (a failure)
    if strays:
        got2 = await asyncio.to_thread(row_engine.collect_rest, client, strays)
        for tid, r in got2.items():
            if r.state == "pending":
                pending = True
                continue
            ch = parse_chunk(row_engine.shell_fields(r.result)[1]).chunk if r.state == "success" else None
            if not ch:
                unplaced.append(r.error or "its task ended with no result the record can place")
                continue
            for t in led.chunk_rows(ch):
                if t["state"] in HOLDING and not t.get("task_id"):
                    led.set_task_id(t["batch_id"], int(t["idx"]), int(t["attempt"]), tid)
            _settle_chunk(app, camp, ch, r.result, None)
    if not pending:
        rest = [t for t in led.campaign_holding(camp["id"])
                if not t.get("task_id") and t.get("chunk") not in live.futures]
        if unplaced:
            why = (f"a task of the campaign's task group failed at the service ({unplaced[0][:200]}), and the record "
                   "cannot tell which of its unplaced chunks it was: each is settled from that failure, never sent "
                   "again on a presumption")
            for ch in sorted({str(t["chunk"]) for t in rest if t.get("chunk")}):
                _settle_chunk(app, camp, ch, None, why)
        else:
            for t in rest:   # back to the backlog — or cancelled, once its batch is (an abort)
                b = led.batch(t["batch_id"])
                if not int(b.get("idempotent") or 0) and _ended_state(b) == "backlog":
                    # never sent again on absence alone: its task may be in a group no record names (a runner rebuilt
                    # after a failed send mints its own), so it may have run — lost on that evidence, as a chunk's
                    # row with no result is (`_settle_chunk`; batch._reconcile_unsent's rule, code review #25)
                    why = ("its server died before recording its task, and the recorded task groups list nothing for "
                           "it: it may have run in a group no record names. Not sent again: the batch is not "
                           "idempotent")
                    led.settle(t["batch_id"], int(t["idx"]), int(t["attempt"]), "lost", only_from=HOLDING,
                               settled_by=f"evidence: {why}", evidence=why)
                    ledger_session.event(t["batch_id"], "batch.settle", int(t["idx"]), int(t["attempt"]), "lost",
                                         campaign_id=camp["id"], why="unknown fate, not idempotent")
                    continue
                led.unsend(t["batch_id"], int(t["idx"]), int(t["attempt"]), state=_ended_state(b))
                ledger_session.event(t["batch_id"], "batch.settle", int(t["idx"]), int(t["attempt"]), "never_sent",
                                     campaign_id=camp["id"])
    _finish_batches(app, camp["id"])


def _rest_client(app: AppCtx, live: _Live) -> Any:
    """A client that reads the service's tasks by id: the pool runner's own (it exists once the runner sent), else one
    of this server's shapes', else the pool runner's Executor built for it — building one sends nothing, so no block
    starts (a restarted server reads a paused campaign's chunks before anything of its own was sent)."""
    client = getattr(live.runner, "task_client", lambda: None)()
    if client is None:
        client = batch.lookup_client(app)
    if client is None and callable(getattr(live.runner, "executor", None)):
        try:
            live.runner.executor()
        except Exception as exc:  # noqa: BLE001 - no client now: the next pass tries again
            print(f"hpc-bridge: campaign {live.cid}: no client to read its tasks ({type(exc).__name__}: {exc})",
                  file=sys.stderr)
            return None
        client = getattr(live.runner, "task_client", lambda: None)()
    return client


def _finish_batches(app: AppCtx, cid: str) -> None:
    led = _led(app)
    for b in led.campaign_batches(cid):
        if b["state"] in ("done", "cancelled"):
            continue
        c = led.counts(b["id"])
        if c.get("backlog", 0) == 0 and not any(c.get(s, 0) for s in HOLDING):
            led.update_batch(b["id"], state="cancelled" if b.get("cancel_requested") == "abort" else "done")


async def tick(app: AppCtx, cid: str) -> dict[str, Any] | None:
    """One pass of a campaign: collect what came back, take what this server finds (a restart, a deadline), admit what
    the window has room for."""
    led = _led(app)
    camp = led.campaign(cid)
    if camp is None:
        return None
    live = app.campaigns.get(cid)
    if live is None and _reads(app, camp):
        live = _live(app, camp)          # a restarted server: what the dead one left out is read (review round 2)
    if live is not None:
        async with live.passing:
            camp = _collect(app, camp)
            camp = _refresh(app, camp)
            if camp["state"] == "aborting" and _mine(app, camp) and _now() - live.last_abort >= REST_EVERY_S:
                live.last_abort = _now()
                camp, _lst, _ended = await _abort_step(app, camp)   # an at_deadline abort acts with no tool call
            if _reads(app, camp):
                await _reconcile(app, camp, live)            # any state but closed: it only reads the service
            await _read_stewards(app, camp, live)
            camp = led.campaign(cid) or camp
            if camp["state"] == "open" and _mine(app, camp) and _elsewhere(app, camp) is None:
                async with app.lock:
                    _admit(app, camp)
    else:
        camp = _refresh(app, camp)
    return led.campaign(cid) or camp


async def _read_stewards(app: AppCtx, camp: dict[str, Any], live: _Live) -> None:
    """The campaign's stewards' mailbox, read by its own server at most every STEWARD_READ_EVERY_S, within
    STEWARD_READ_S (hpc_bridge.stewards: what they say is kept in the steward table, never in a campaign, batch or row
    record — it settles nothing). So a pass of `tick` spends at most STEWARD_READ_S (3 s) more, one pass in ten
    seconds at most, only in the campaign's own session, never under app.lock. Stewards off, no mailbox, or closed:
    nothing."""
    if not (app.stewards and _mine(app, camp) and camp["state"] != "closed"):
        return
    if _now() - live.steward_read < STEWARD_READ_EVERY_S:
        return
    live.steward_read = _now()
    try:
        await stewards.read(app, "campaign", str(camp["id"]), budget_s=STEWARD_READ_S)
    except Exception:  # noqa: BLE001 - a read that failed is no evidence of anything: tried again next time
        pass


def _reads(app: AppCtx, camp: dict[str, Any]) -> bool:
    """Whether this server reconciles the campaign's chunks: not closed, and its own — or its server is gone (a paused
    or aborting campaign a restart left: its finished chunks are collected, so a drain or an abort can end). Never a
    live server's: its own sends may still be on their way."""
    if camp["state"] == "closed":
        return False
    return _mine(app, camp) or not _led(app).holder_alive(_owner_row(camp))


def _start_loop(app: AppCtx, cid: str) -> None:
    live = app.campaigns.get(cid)
    if live is None or not app.batch_autoloop or (live.loop is not None and not live.loop.done()):
        return
    live.loop = app.reconciler.start_or_none("campaign", _loop(app, cid), key=cid,
                                             context=sched_channel.detached_context())


async def _loop(app: AppCtx, cid: str) -> None:
    """The campaign's background pass: collect, admit, and act at its deadline (an at_deadline abort included) with no
    tool call — every TICK_S while anything of it is out or waiting, every IDLE_TICK_S otherwise — until it is closed
    or another session's."""
    led = _led(app)
    while True:
        try:
            camp = await tick(app, cid)
        except Exception as exc:  # noqa: BLE001 - one failed pass is not the campaign's end
            print(f"hpc-bridge: campaign {cid} pass failed ({type(exc).__name__}: {exc})", file=sys.stderr)
            camp = led.campaign(cid)
        if camp is None or camp["state"] == "closed" or cid not in app.campaigns or not _mine(app, camp):
            return
        busy = (bool(app.campaigns[cid].futures) or camp["state"] == "aborting"
                or (camp["state"] == "open" and _backlog(led, cid)))
        await asyncio.sleep(TICK_S if busy else IDLE_TICK_S)


# ---- run_batch into a campaign ---------------------------------------------------------------------------------------

async def run_into(app: AppCtx, cid: str, *, command: Any, rows: Any, task_walltime_s: Any, results_dir: str | None,
                   session_id: str, idempotent: bool, env: Any, sized: bool, agent_id: str = "",
                   confirm_spend: bool = False) -> BatchStatus:
    """run_batch(…, campaign_id=…): the rows go to the campaign's own pool — never the session's block — with no spend
    question (the campaign's envelope is the approval) when that envelope's yes covers this call (`agent_id`, swarm
    phase 2: another conversation's rows need its own yes, confirm_spend=True); refused while the campaign admits
    nothing."""
    if not isinstance(cid, str) or not CAMP_ID.match(cid):
        return batch.refused(f"{cid!r} is no campaign id (camp-<12 hex>)")
    led = _led(app)
    camp = led.campaign(cid)
    if camp is None:
        return batch.refused(f"no campaign {cid} in the ledger: open one with open_campaign")
    if sized:
        return batch.refused(f"a campaign's rows take its pool's size (each block's, one worker a row): cores=, "
                              f"memory_gb=, gpus=, concurrency=, pin= and pilot= do not apply to {cid}. Run the rows "
                              "without them, or open a campaign of another size.")
    try:
        command, rows, wall, _names = row_engine.validate(command, rows, task_walltime_s)
    except row_engine.BatchRefusal as exc:
        return batch.refused(str(exc))
    if wall > float(camp["task_walltime_s"]) + 1e-9:
        return batch.refused(f"task_walltime_s {wall:g} is over {cid}'s own task_walltime_s "
                              f"{float(camp['task_walltime_s']):g} (its pool's drain period leaves room for that "
                              "much): split the rows' work, or open a campaign with a longer task_walltime_s")
    if results_dir is not None and not row_engine.RESULTS_DIR_RE.match(results_dir):
        return batch.refused(f"results_dir {results_dir!r} is not a plain absolute path (or one under $HOME / ~)")
    if (why := _elsewhere(app, camp)) is not None:
        return batch.refused(why)
    camp = await tick(app, cid) or camp
    if camp["state"] in ("aborting", "closed"):
        return BatchStatus(phase="refused", reason=camp["state"], tasks=len(rows),
                           notice=f"{cid} is {camp['state']}: it admits nothing. Nothing was recorded.")
    if camp["state"] == "paused" or not _mine(app, camp):
        why = camp.get("pause_reason") or ("another session's" if not _mine(app, camp) else "paused")
        return BatchStatus(phase="needs_confirmation", reason=why, tasks=len(rows), notice=(
            f"{cid} admits nothing now ({why}): resume it only on the user's yes — "
            f"open_campaign(campaign_id='{cid}', confirm_spend=True) — then send the rows again. Nothing was "
            "recorded."))
    e = led.envelope(camp.get("envelope_id") or "")
    if e is not None and not governance.covers(e, agent_id):
        if not confirm_spend:
            return BatchStatus(phase="needs_confirmation", reason="envelope_other_agent", tasks=len(rows),
                               notice=governance.another_agents_envelope(e, "rows"))
        governance.add_agent(app, e, agent_id)
    env_rec, env_said, env_refusal = await batch.batch_env(app, env)
    if env_refusal is not None:
        return env_refusal
    bid = batch.new_id()
    rd = results_dir or f"{app.scratch_root.rstrip('/')}/batches"
    if not row_engine.RESULTS_DIR_RE.match(row_engine.batch_dir(rd, bid)):
        return batch.refused(f"the default results directory {rd!r} cannot be used; pass results_dir=")
    led.add_batch(bid, command=command, rows=rows, task_walltime_s=wall, capacity=_window_of(camp), results_dir=rd,
                  idempotent=idempotent, endpoint_id=camp.get("endpoint_id"), uec_hash=camp["uec_hash"],
                  session_id=session_id, owner=ledger_session.owner_of(app), facility=facility_key(app),
                  script_hash=hashlib.sha256(command.encode()).hexdigest()[:16], sized=False, env=env_rec,
                  campaign_id=cid)
    async with app.lock:
        admitted = _admit(app, led.campaign(cid) or camp)
    _start_loop(app, cid)
    out = _batch_status(app, bid)
    out.admitted = admitted
    out.notice = (f"{bid}: {len(rows)} row(s) accepted into {cid}; {admitted} task(s) sent now, at most {out.capacity} "
                  f"out at once ({out.chunk} row(s) a task; the window grows as its blocks report their workers). "
                  f"Results land in {row_engine.batch_dir(rd, bid)}. Follow it with status('{bid}', wait_s=60).") + (
                      f" The batch's env: {env_said}" if env_said else "")
    return out


def _batch_status(app: AppCtx, bid: str, *, detail: str = "summary", offset: int = 0, limit: int = 50) -> BatchStatus:
    led = _led(app)
    b = led.batch(bid)
    camp = led.campaign(b.get("campaign_id") or "") or {}
    c = led.counts(bid)
    total = sum(c.values())
    limit = max(1, min(int(limit or 50), 500))
    offset = max(0, int(offset or 0))
    if detail == "page":
        rows = led.tasks(bid, offset=offset, limit=limit)
        nxt = offset + len(rows) if offset + len(rows) < total else None
    elif detail == "failed":
        rows = led.tasks(bid, states=("failed", "lost", "presumed_lost", "submit_unknown"), offset=offset, limit=limit)
        nxt = offset + len(rows) if len(rows) == limit else None
    else:
        rows, nxt = [], None
    held = sum(c.get(s, 0) for s in HOLDING)
    reason = None
    phase: Any
    if b["state"] in ("done", "cancelled"):
        phase = b["state"]
    elif b["state"] == "needs_confirmation":
        phase, reason = "needs_confirmation", b.get("pause_reason")
    elif camp and camp["state"] == "paused":
        phase, reason = "needs_confirmation", camp.get("pause_reason")
    elif camp and camp["state"] in ("aborting", "closed"):
        phase, reason = "cancelled", f"its campaign is {camp['state']}"
    else:
        phase = "admitting" if held or c.get("done") or c.get("failed") else "waiting"
    cid = camp.get("id")
    text = (f"{bid} (campaign {cid}): {c.get('done', 0)} done, {c.get('failed', 0)} failed, {held} out, "
            f"{c.get('backlog', 0)} in the backlog of {total}")
    for k in ("lost", "cancelled"):
        if c.get(k):
            text += f", {c[k]} {k}"
    text += "."
    if phase == "needs_confirmation":
        text += (f" Paused ({reason}): it resumes when its campaign does — open_campaign(campaign_id='{cid}', "
                 "confirm_spend=True), on the user's yes.")
    if c.get("failed") and detail == "summary":
        text += f" status('{bid}', detail='failed') lists the failed rows with their exit codes."
    if camp:
        text += _short_words(app, camp, bid)
    return BatchStatus(
        batch_id=bid, phase=phase, tasks=total, chunk=_chunk_now(led, camp) if camp else 1,
        capacity=_window_of(camp) if camp else int(b["capacity"] or 1),
        counts=BatchCounts(**{k: c.get(k, 0) for k in BatchCounts.model_fields}),
        results=[batch.task_result(t, b) for t in rows], offset=offset, next_offset=nxt,
        results_dir=row_engine.batch_dir(str(b["results_dir"]), bid) if b.get("results_dir") else None,
        blocks_seen=json.loads(b.get("blocks_seen") or "[]"), reason=reason, notice=text,
        campaign=info_of(app, camp) if camp else None)


async def status_batch(app: AppCtx, bid: str, *, detail: str = "summary", offset: int = 0, limit: int = 50,
                       wait_s: float = 0.0) -> BatchStatus:
    """status() of a batch that runs in a campaign: the campaign's pass first (collect, admit), then the batch — waiting
    up to `wait_s` for a change."""
    led = _led(app)
    cid = str(led.batch(bid).get("campaign_id") or "")
    deadline = time.monotonic() + max(0.0, min(float(wait_s or 0.0), batch.MAX_WAIT_S))
    before = batch.change_key(led, bid)
    await tick(app, cid)
    while time.monotonic() < deadline and batch.change_key(led, bid) == before:
        await asyncio.sleep(1.0)
        await tick(app, cid)
    _start_loop(app, cid)
    return _batch_status(app, bid, detail=detail, offset=offset, limit=limit)


async def resume_batch(app: AppCtx, bid: str, *, confirm_spend: bool) -> BatchStatus:
    """run_batch(batch_id=…) of a campaign's batch: one drained alone (cancel('batch-…', 'drain')) admits again on the
    user's yes while its campaign is open; a batch whose CAMPAIGN is paused resumes with it —
    open_campaign(campaign_id=…, confirm_spend=True)."""
    led = _led(app)
    b = led.batch(bid)
    cid = str(b.get("campaign_id") or "")
    camp = await tick(app, cid)
    if camp is None:
        return batch.refused(f"{bid}'s campaign {cid} is not in the ledger", bid=bid)
    if camp["state"] != "open" or not _mine(app, camp):
        out = _batch_status(app, bid)
        out.notice = (f"{bid} runs in {cid}, which is {camp['state']}"
                      + (f" ({camp.get('pause_reason')})" if camp.get("pause_reason") else "")
                      + (f": resume the campaign, on the user's yes — open_campaign(campaign_id='{cid}', "
                         "confirm_spend=True)." if camp["state"] == "paused" or not _mine(app, camp) else
                         ": it admits nothing more."))
        return out
    if b["state"] == "needs_confirmation":
        if not confirm_spend:
            out = _batch_status(app, bid)
            out.notice = (f"{bid} was drained: it admits again only on the user's yes — run_batch(batch_id='{bid}', "
                          "confirm_spend=True).")
            return out
        led.update_batch(bid, state="admitting", pause_reason=None)
        async with app.lock:
            _admit(app, led.campaign(cid) or camp)
        _start_loop(app, cid)
    return _batch_status(app, bid)


# ---- status and cancel of a campaign ---------------------------------------------------------------------------------

def _left(app: AppCtx, jobs_: Iterable[str]) -> list[BlockLeft]:
    cancel = sched_of(app).cancel
    return [BlockLeft(job_id=j, bill_until=None, how_to_end=f"{cancel} {j} (it is cancelled with the campaign's pool; "
                                                            "call cancel again to see it gone)") for j in jobs_]


def _left_facility(app: AppCtx, camp: dict[str, Any]) -> list[BlockLeft]:
    """A facility endpoint's pool blocks, as its rows reported them: nothing here can read or end them. Each bills at
    the latest until its walltime from its first row's start (the block started before it) and the charge allowance a
    facility may bill past it (resources.bill_bound_s), and the user's own qdel/scancel on the facility ends it
    sooner."""
    led = _led(app)
    wall = float(camp.get("walltime_s") or 0.0)
    first: dict[str, float] = {}
    for b in led.campaign_batches(camp["id"]):
        for t in led.tasks(b["id"]):
            job, st = t.get("job_id"), t.get("started_at")
            if job and isinstance(st, int | float) and st > 0:
                first[str(job)] = min(first.get(str(job), float(st)), float(st))
    cancel = adapter_for(str(camp.get("scheduler") or "")).cancel   # the campaign's own facility's
    out = []
    for j in json.loads(camp.get("blocks_seen") or "[]"):
        until = (first[str(j)] if str(j) in first else _now()) + resources.bill_bound_s(wall)
        out.append(BlockLeft(job_id=str(j), bill_until=iso_utc(until), how_to_end=(
            f"`{cancel} {shlex.quote(str(j))}` on the facility ends it — once nothing of the campaign is queued or "
            "running: a cancel while work is queued gets a replacement block (S6); nothing here can cancel it. Else it "
            f"ends by itself after {float(camp.get('max_idletime_s') or 0):g} s idle{_skipped_end(app)}")))
    return out


def _blocks_words(blocks: list[BlockLeft]) -> str:
    """The blocks a facility endpoint's campaign left, for an answer that has no blocks_left of its own."""
    if not blocks:
        return ""
    return " Its block(s): " + "; ".join(f"{b.job_id}, billing at the latest until {b.bill_until} — {b.how_to_end}"
                                          for b in blocks) + "."


async def _login(app: AppCtx, cmd: str) -> str:
    """One command over the free login shape (the product's own channel: run_shell(shape="login")), its output."""
    out = await sched_channel._login(app, cmd)
    return sched_channel._text(out)


# ---- the stop channel: the one part of a campaign's stop that depends on the facility --------------------------------

@dataclass
class Ended:
    """What a channel's `end` said: its own words, the pool's user endpoint when it found one, and whether a pid file
    named a process that was not it (nothing was signalled there). `cancelled` (StewardChannel): each job a steward's
    `end()` was accepted for → (the agent, our clock when it answered). `changed`: not sent at all — the session's
    endpoint is not the one the call started on (sched_channel.EndpointChanged): the refusal, which says
    what changed."""

    said: str
    uep_id: str | None = None
    stale: bool = False
    cancelled: dict[str, tuple[str, float]] = field(default_factory=dict)
    changed: sched_channel.EndpointChanged | None = None
    went: str = "none"   # the three states (review round 6): "sent" — its end marker came back, or a steward accepted
    # it; "maybe" — no answer came back, so it may have run; "none" — positive evidence it was never sent


class StopChannel(Protocol):
    """How a campaign's pool is ended and read on its facility. Retiring the config, dropping the backlog, the state
    machine, the window, chunking, the drain and the envelope are the pool's own and never depend on it. A facility
    with no channel (`channel_for` → None: a facility multi-user endpoint, drain-only) can only drain: an abort there is
    refused by name, and a drain is never `down` (nothing can read its blocks)."""

    name: str

    async def end(self, app: AppCtx, camp: dict[str, Any]) -> Ended:
        """End the pool's user endpoint and its blocks (only its own)."""
        ...

    async def listing(self, app: AppCtx, camp: dict[str, Any]) -> Listing:
        """What of the pool can still bill: its blocks still listed, and its user endpoint's processes — the evidence
        a `down` needs."""
        ...


class LoginShapeChannel:
    """Today's channel, on an endpoint hpc-bridge stood up over SSH: through the endpoint's own login shape (the
    product's channel, as run_shell(shape="login") runs any command — never a fresh SSH), SIGTERM the user endpoint
    whose log names the pool's block request and cancel the jobs of that user endpoint's directory (`abort_cmd`); read
    what is left (`listing_cmd`)."""

    name = "login_shape"

    async def end(self, app: AppCtx, camp: dict[str, Any]) -> Ended:
        try:
            out = await sched_channel._login(app, abort_cmd(scheduler_of(app), str(camp["endpoint_id"]),
                                                            int(camp["token"])))
            said = sched_channel._text(out)
            # sent on its end marker; certainly not sent on positive evidence (`_sent_nothing`); else it may have run
            went = "sent" if "HPCB_POOL_ABORT_END" in said else "none" if sched_channel._sent_nothing(out) else "maybe"
        # not sent anywhere: the answer says so, never "SIGTERM sent" (round 3)
        except sched_channel.EndpointChanged as exc:
            return Ended(str(exc), changed=exc)
        except Exception as exc:  # noqa: BLE001 - the listing says what is left; whether it went is not known
            said, went = f"{type(exc).__name__}: {exc}", "maybe"
        m = re.search(r"^HPCB_POOL_UEP ([0-9a-fA-F-]{36}) ", said, re.M)
        return Ended(said, m.group(1) if m else None, bool(re.search(r"^HPCB_POOL_UEP \S+ \S+ stale$", said, re.M)),
                     went=went)

    async def listing(self, app: AppCtx, camp: dict[str, Any]) -> Listing:
        try:
            return parse_listing(await _login(app, listing_cmd(scheduler_of(app), str(camp["endpoint_id"]),
                                                               int(camp["token"]))))
        except sched_channel.EndpointChanged as exc:   # not read: never `down`, and said as not sent
            return Listing(False, said=str(exc))
        except Exception as exc:  # noqa: BLE001 - not read: never `down`
            return Listing(False, said=f"{type(exc).__name__}: {exc}")


class StewardChannel:
    """A campaign's pool ended and read through its blocks' stewards (hpc_bridge.stewards; vault `Planned/Stewards.md`
    §9) — for an endpoint whose scheduler no login shape reaches: a facility endpoint's pool with a steward placed
    (`channel_for`, step 5). On SSH `channel_for` keeps `LoginShapeChannel`, which ends the pool's user endpoint first
    (`end()` cannot); this one was built and proven against it there (step 4).

    - `end`: only once the campaign is drained — no row of it holds a slot, and the last send and the abort are
      SEND_GRACE_S old — since a queued or in-flight task makes a replacement block (A4); then `end()` to each of its
      current stewards (several blocks may run at once; one whose `end()` was accepted is never called again),
      concurrently, each call bounded. `Ended.cancelled`: the jobs they said they cancel.
    - `listing`: its mailbox read (`ok`: the read succeeded). `jobs`: its block jobs not ended first-hand — those of its
      stewards still up (running, or silent), and the blocks its rows reported where no steward was heard. `procs` 0
      and `exited` None (there is no manager log here), so `_abort_step` never settles `down` on this listing:
      silence, or the stewards alone, never close a campaign."""

    name = "steward"

    async def end(self, app: AppCtx, camp: dict[str, Any]) -> Ended:
        holding = len(_led(app).campaign_holding(camp["id"]))
        age = _now() - max(float(camp.get("abort_at") or 0.0), float(camp.get("last_send_at") or 0.0))
        if holding or age < SEND_GRACE_S:
            why = (f"{holding} row(s) of it still hold a slot" if holding else
                   f"the last send or the abort was {max(0.0, age):.0f} s ago")
            return Ended(f"not drained: {why}, and a queued or running task makes a replacement block, so no end() "
                         "was sent")
        done = await stewards._end_calls(app, "campaign", [str(camp["id"])], once=True,
                                         budget_s=stewards.STOP_READ_S + stewards.STOP_END_S)
        return Ended(f"end() was accepted by {len(done)} steward(s) of its blocks",   # none answered: it may have
                     cancelled={str(a["cancelling"]): (agent, at) for agent, a, at in done},   # run (no answer came)
                     went="sent" if done else "maybe")

    async def listing(self, app: AppCtx, camp: dict[str, Any]) -> Listing:
        cid = str(camp["id"])
        if not app.stewards:   # (channel_for never hands this channel out then; a server with them off reads none)
            return Listing(False, said="this server has stewards off: its stewards' mailbox is not read")
        try:
            ok = await stewards.read(app, "campaign", cid, budget_s=stewards.READ_S) is True
            heard = _led(app).stewards_of("campaign", cid)
        except Exception as exc:  # noqa: BLE001 - not read: never `down`
            return Listing(False, said=f"{type(exc).__name__}: {exc}")
        up = [str(s["native"]) for s in heard if s["state"] == "up" and s.get("native")]
        known = {str(s["native"]) for s in heard if s.get("native")}
        unheard = [str(j) for j in json.loads(camp.get("blocks_seen") or "[]") if str(j) not in known]
        jobs_ = list(dict.fromkeys([*up, *unheard]))
        return Listing(ok, jobs=jobs_, procs=0, exited=None,
                       said="" if ok else "its stewards' mailbox could not be read")


def channel_for(app: AppCtx, camp: dict[str, Any]) -> StopChannel | None:
    """The channel that can end and read this campaign's pool here: the login shape of the endpoint it runs on, when
    that endpoint is the bound one and has a login shape; a facility endpoint's pool with a steward placed in its blocks
    (its mailbox open), with stewards on: its stewards (`StewardChannel`, reached through the exchange); None otherwise
    (drain-only)."""
    if (facility_caps(app).has_login_channel and app.state.endpoint_id is not None
            and camp.get("endpoint_id") == app.state.endpoint_id):
        return LoginShapeChannel()
    if app.stewards and _facility_pool(camp) and _steward_placed(app, camp):
        return StewardChannel()
    return None


def _steward_placed(app: AppCtx, camp: dict[str, Any]) -> bool:
    """The campaign's pool blocks carry a steward: its mailbox row has a mailbox, not closed (ledger read only)."""
    try:
        box = _led(app).steward_box("campaign", str(camp["id"]))
    except Exception:  # noqa: BLE001 - unread: none, drain-only as before
        return False
    return box is not None and bool(box.get("mailbox")) and box.get("closed_at") is None


_NO_CHANNEL = ("no channel here can read or end this pool's blocks (a facility endpoint, or another endpoint than the "
               "bound one): its blocks idle-release on their own — or, if that is skipped (as after an external "
               "cancel), at the latest at their walltime")


async def _listing(app: AppCtx, camp: dict[str, Any]) -> Listing:
    ch = channel_for(app, camp)
    if ch is None:
        return Listing(False, said=_NO_CHANNEL)
    return await ch.listing(app, camp)


def _begin_abort(app: AppCtx, camp: dict[str, Any]) -> int:
    """The abort's first, local steps: retire the pool's config (no admission path can revive the pool), drop the
    backlog of every batch of the campaign (cancelled), mark the batches cancelled."""
    led = _led(app)
    led.retire(str(camp.get("endpoint_id") or ""), str(camp["uec_hash"]), why=f"{camp['id']} aborted")
    led.update_campaign(camp["id"], abort_at=_now())
    live = app.campaigns.get(camp["id"])
    if live is not None and live.runner is not None:
        _note_ids(app, camp, live)
        try:   # a task the SDK has not handed to the service yet is cancelled: it is never sent
            live.runner.close()
        except Exception:  # noqa: BLE001 - closing is best-effort: the grace covers a send in flight
            pass
    dropped = 0
    for b in led.campaign_batches(camp["id"]):
        dropped += led.cancel_backlog(b["id"])
        if b["state"] not in ("done", "cancelled"):
            led.update_batch(b["id"], state="cancelled", cancel_requested="abort")
    return dropped


async def _abort_step(app: AppCtx, camp: dict[str, Any]) -> tuple[dict[str, Any], Listing, Ended]:
    """The abort's facility steps, through the campaign's stop channel (`channel_for`; today the login shape): end the
    pool's user endpoint and its blocks, then read what is left. Nothing of it listed and no process of it left: the
    rows still out are settled on that evidence, and the campaign is closed once none is."""
    led = _led(app)
    ch = channel_for(app, camp)
    if ch is None:
        return camp, Listing(False, said=_NO_CHANNEL), Ended("")
    ended = await ch.end(app, camp)
    if ended.uep_id and not camp.get("uep_id"):
        led.update_campaign(camp["id"], uep_id=ended.uep_id)
    lst = await ch.listing(app, camp)
    camp = led.campaign(camp["id"]) or camp
    seen = json.loads(camp.get("blocks_seen") or "[]")
    if new := [j for j in lst.jobs if j not in seen]:   # its own, though no row ever ran there: never taken for the
        led.update_campaign(camp["id"], blocks_seen=json.dumps([*seen, *new]))   # REPL's block (governance.unclaimed)
    # `down` needs the manager's own word that the pool's user endpoint exited with no start after it (or that none
    # ever started) AND the last send and the abort SEND_GRACE_S old: a send still in flight — the SDK sends later than
    # the submit returns — revives a user endpoint within ~18 s (S5), its log or not (review round 1)
    last = max(float(camp.get("abort_at") or 0.0), float(camp.get("last_send_at") or 0.0))
    young = _now() - last < SEND_GRACE_S
    exit_ok = lst.no_uep or lst.exited is True
    if lst.ok and young:
        lst.said = (f"the last send or the abort was {max(0.0, _now() - last):.0f} s ago; a send still in flight can "
                    f"start its user endpoint again, so nothing is settled before {SEND_GRACE_S:g} s")
    elif lst.ok and not exit_ok and not lst.jobs and lst.procs == 0:
        lst.said = ("its user endpoint's exit is not in the manager's log" if lst.exited is False else
                    "the manager's log could not be read")
    if lst.ok and not lst.jobs and lst.procs == 0 and exit_ok and not young:
        why = ("the campaign's abort ended its user endpoint, and the scheduler lists none of its blocks")
        for t in led.campaign_holding(camp["id"]):
            led.settle(t["batch_id"], int(t["idx"]), int(t["attempt"]), "cancelled" if t["state"] == "in_flight"
                       else "lost", only_from=HOLDING, settled_by=f"evidence: {why}", evidence=why)
        live = app.campaigns.get(camp["id"])
        if live is not None:
            live.futures.clear()
        _finish_batches(app, camp["id"])
        camp = led.campaign(camp["id"]) or camp
        if camp["state"] == "aborting" and not led.campaign_holding(camp["id"]):
            camp = _set_state(app, camp, "settled", reason="abort")
    return camp, lst, ended


async def status_campaign(app: AppCtx, cid: str) -> BatchStatus:
    if not isinstance(cid, str) or not CAMP_ID.match(cid):
        return batch.refused(f"{cid!r} is no campaign id (camp-<12 hex>)")
    led = _led(app)
    camp = led.campaign(cid)
    if camp is None:
        return batch.refused(f"no campaign {cid} in the ledger")
    camp = await tick(app, cid) or camp
    lst: Listing | None = None
    if camp["state"] == "aborting":
        camp, lst, _ended = await _abort_step(app, camp)
    elif camp["state"] == "paused" and _now() >= float(camp["deadline"]) and not led.campaign_holding(cid):
        lst = await _listing(app, camp)   # past its deadline, drained: over once nothing of its pool is listed
        if lst.ok and not lst.jobs:
            camp = _set_state(app, camp, "settled", reason="deadline")
    _start_loop(app, cid)
    return _campaign_status(app, camp, lst)


def _held_until(app: AppCtx, camp: dict[str, Any], live: _Live) -> float | None:
    """Until when the pool sends nothing: only while EVERY block it knows of is too near its end for a row (fix round
    2: a hold for one near-end block starved a healthy one, which idled out) — the blocks its rows ran on still inside
    their walltime, and the near-end ones that sent rows back. Then until the first of those ends or idle-releases,
    so new work gets a fresh block; None: send."""
    now = _now()
    near = {job: until for job, (until, _left) in live.late.items() if until > now}
    if not near:
        return None
    wall = float(camp.get("walltime_s") or 0.0)
    led = _led(app)
    healthy = {str(t["job_id"]) for b in led.campaign_batches(camp["id"]) for t in led.tasks(b["id"])
               if t.get("job_id") and isinstance(t.get("started_at"), int | float)
               and float(t["started_at"]) + wall > now} - set(near)
    return None if healthy else min(near.values())


def _row_check_words(app: AppCtx, camp: dict[str, Any]) -> str:
    """What each row's check of its block's remaining walltime did, said plainly: a block too near its end that sent
    rows back, and until when nothing is sent; blocks whose end could not be read (their rows started unchecked)."""
    if not getattr(_terms_of(camp), "row_walltime_check", False):
        return ""
    out = ""
    live = app.campaigns.get(camp["id"])
    for job, (until, left) in (live.late.items() if live is not None else ()):
        if until > _now():
            out += f" Block {job} had {left:.0f} s left — too near its end for a row: its rows went back unrun."
    held = _held_until(app, camp, live) if live is not None else None
    if held is not None:
        out += (f" Every block of the pool is that near its end, so it sends nothing before {iso_utc(held)} "
                "(by then one has ended or idle-released, and new work gets a fresh block).")
    led = _led(app)
    unknown = sorted({str(t["job_id"]) for b in led.campaign_batches(camp["id"]) for t in led.tasks(b["id"])
                      if t.get("job_id") and t.get("started_at") and t.get("remaining_s") is None})
    if unknown:
        out += (f" Block(s) {', '.join(unknown)}: the end is not known (the scheduler did not say), so their rows "
                "started without the walltime check, and one may be cut at the block's walltime (settled as such).")
    return out


def _short_words(app: AppCtx, camp: dict[str, Any], bid: str | None = None) -> str:
    """What a block gave the campaign's rows below what its terms said, from what the rows reported — the rows of
    batch `bid`, else of every batch of the campaign: the workers a block runs (PARSL_WORKER_COUNT), and the CPUs a row
    saw at its start (`nproc`) against its share of the terms' CPUs, ⌊CPUs ÷ its block's workers⌋ — a template that
    pins each worker to its own CPUs (Polaris's cpu_affinity) gives a row only its share, which is no shortfall. Read
    as one aggregate per call (`Ledger.nproc_by_block`), never the rows. A block is named only while it may still run —
    a row of it started less than the pool's walltime ago, as `_held_until` counts a healthy block; one with no start
    on record is named — so a block that has ended stops being named (review round 2). Not named: workers sharing a
    step bound below its --cpus-per-task (a launcher override), each of which sees more than its share. The Anvil field
    report of 2026-12-09: terms of 128 workers and 128 cores, a block of 1 worker on 1 CPU, nothing said while two
    blocks billed."""
    t = _terms_of(camp)
    if t is None:
        return ""
    out = ""
    seen = camp.get("workers_seen")
    if seen and t.workers_per_node and int(seen) < int(t.workers_per_node):
        out += (f" Its blocks report {int(seen)} worker{'' if int(seen) == 1 else 's'} (PARSL_WORKER_COUNT), not the "
                f"{t.workers_per_node} its terms said: fewer rows run at once than the terms counted.")
    want = t.usable_cpus or t.cores_per_node
    if not want:
        return out
    wall = float(camp.get("walltime_s") or 0.0)
    low: dict[str, tuple[int, int]] = {}   # block (its job) -> (the fewest CPUs a row saw, its share)
    for job, workers, nproc, started in _led(app).nproc_by_block(campaign_id=camp["id"], batch_id=bid):
        share = int(want) // max(1, int(workers or seen or 1))
        ended = isinstance(started, int | float) and wall > 0 and float(started) + wall <= _now()
        if nproc < share and not ended:
            low.setdefault(str(job or "unknown"), (nproc, share))
    if low:
        n, share = min(low.values())
        out += (f" Rows on block(s) {', '.join(sorted(low))} can use fewer CPUs than their terms said: a row saw {n} "
                f"CPU{'' if n == 1 else 's'} at its start (nproc), where its share of the {want} the terms said is "
                f"{share}. The block bills what its terms said. Tell the user; cancel('" + camp["id"] + "', 'drain') "
                "admits nothing more.")
    return out


def _campaign_status(app: AppCtx, camp: dict[str, Any], lst: Listing | None = None) -> BatchStatus:
    led = _led(app)
    info = info_of(app, camp)
    c = led.campaign_counts(camp["id"])
    held = sum(c.get(s, 0) for s in HOLDING)
    cid = camp["id"]
    text = (f"{cid} is {camp['state']}" + (f" ({camp.get('pause_reason')})" if camp.get("pause_reason") else "")
            + f": {len(info.batch_ids)} batch(es), {c.get('done', 0)} row(s) done, {c.get('failed', 0)} failed, "
              f"{held} out, {c.get('backlog', 0)} in the backlog; window {info.window} task(s) of {info.chunk} row(s); "
              f"blocks seen {info.blocks_seen or 'none'}.")
    if not _mine(app, camp) and camp["state"] == "open":
        text += f" Another hpc-bridge server runs it ({_owner_row(camp)}): this is a read of the ledger."
    if camp["state"] == "paused":
        text += (f" It admits nothing until the user says yes again: open_campaign(campaign_id='{cid}', "
                 "confirm_spend=True).")
        if _facility_pool(camp):
            text += " " + _facility_ends(app, camp)
    if lst is not None and lst.jobs:
        text += f" Still listed by the scheduler: {' '.join(lst.jobs)}."
    text += _row_check_words(app, camp) + _short_words(app, camp)
    return BatchStatus(kind="campaign", phase=PHASE[camp["state"]], tasks=sum(c.values()),  # type: ignore[arg-type]
                       chunk=info.chunk, capacity=info.window,
                       counts=BatchCounts(**{k: c.get(k, 0) for k in BatchCounts.model_fields}),
                       blocks_seen=info.blocks_seen, reason=camp.get("pause_reason"), notice=text, campaign=info,
                       envelope=_envelope_of(app, camp))


def _moved_campaign(app: AppCtx, cid: str, mode: str, went: str, dropped: int, holding: int) -> CancelResult:
    """A campaign cancel the session moved during: THE answer (sched_jobs.moved_words), its end in its three states —
    never a "call again" of its own beside it (review round 6: one could send a second abort)."""
    words = sched_jobs.moved_words(app, [(f"{cid}'s {mode}", went)], again=f"Call cancel('{cid}', '{mode}') again",
                                   look=f"check status('{cid}')")
    out = CancelResult(id=str(cid), status="draining", mode="abort" if mode == "abort" else "drain",
                       backlog_dropped=dropped, in_flight=holding, notice=f"{cid}: {words}")
    out._went = went
    return out


@sched_channel.binds_call_endpoint(
    lambda exc, app, cid, mode="drain", **_kw: _moved_campaign(app, cid, mode, "none", 0, 0), tool="cancel",
    waiting=lambda exc, app, cid, mode="drain", **_kw: sched_channel.in_flight_cancel(cid, mode, exc))
async def cancel_campaign(app: AppCtx, cid: str, mode: str = "drain") -> CancelResult:
    """cancel("camp-…"): drain — admit nothing more, let what is out finish (`down` once nothing is out and nothing of
    the pool is listed); abort — retire the config, drop the backlog, end the pool's user endpoint and its jobs, ITS
    only (`down` once nothing of it is listed or running and nothing is out). Never another campaign's, a Jobs-mode
    job or the session's block."""
    if mode not in ("drain", "abort"):
        return CancelResult(id=str(cid), status="refused", notice=f"mode must be drain or abort, not {mode!r}")
    if not isinstance(cid, str) or not CAMP_ID.match(cid):
        return CancelResult(id=str(cid), status="refused", mode=mode,  # type: ignore[arg-type]
                            notice=f"{cid!r} is no campaign id (camp-<12 hex>)")
    led = _led(app)
    camp = led.campaign(cid)
    if camp is None:
        return CancelResult(id=cid, status="refused", mode=mode,  # type: ignore[arg-type]
                            notice=f"no campaign {cid} in the ledger")
    ch = channel_for(app, camp)
    if mode == "abort" and camp["state"] in ("open", "paused") and ch is None:
        # a facility endpoint's pool can never be aborted, whatever the session connects next: it stays on the endpoint
        # it started on (review round 1: following the pointer left it billing, still drain-only). A campaign opened on
        # your own endpoint can be: the pointer is for that one — and only while that same facility's endpoint is bound,
        # since the pointer names the bound facility (review round 2: a polaris campaign was pointed at anvil's route)
        stays = (" It stays drain-only wherever this session connects next: a campaign stays on the endpoint it "
                 "started on. A campaign opened on your own endpoint can be aborted." if _facility_pool(camp) else "")
        here = camp.get("facility") == facility_key(app)
        lifted = (" " + personal_route_pointer(app)
                  if _facility_pool(camp) and facility_caps(app).facility_endpoint and here else "")
        if sched_channel.call_changed(app) is not None:   # no channel because the session moved: THE answer (round 6)
            return _moved_campaign(app, cid, mode, "none", 0, 0)
        return CancelResult(id=cid, status="refused", mode=mode,  # type: ignore[arg-type]
                            notice=(f"Refused, nothing was changed: {cid} is drain-only here — {_NO_CHANNEL}. "
                                    f"cancel('{cid}', 'drain') admits nothing more.{stays}{lifted}"))
    dropped = 0
    async with app.lock:   # admission stops FIRST, under the lock, before anything is released (§5)
        camp = led.campaign(cid) or camp
        if mode == "abort" and camp["state"] in ("open", "paused"):
            camp = _set_state(app, camp, "abort", reason="abort")
            dropped = _begin_abort(app, camp)
        elif mode == "drain" and camp["state"] == "open":
            camp = _set_state(app, camp, "drain", reason="drain")
    if _reads(app, camp):   # what came back, and what a dead server left out (review round 2): read, never sent
        live_ = _live(app, camp)
        async with live_.passing:
            camp = _collect(app, camp)
            await _reconcile(app, camp, live_)
        camp = led.campaign(cid) or camp
    if camp["state"] == "aborting":
        camp, lst, ended = await _abort_step(app, camp)
    elif mode == "abort" and camp["state"] == "closed" and isinstance(ch, StewardChannel):
        # its last row's return closed it past its deadline, and a block of it may still be up, idle until the facility
        # releases it (the Anvil live check, 2026-12-14): its steward is the one channel that ends it, as an open
        # campaign's abort would, under the same drained rule (`StewardChannel.end`); the campaign stays closed
        ended = await ch.end(app, camp)
        lst = await ch.listing(app, camp)
    else:
        lst, ended = await _listing(app, camp), Ended("")
    holding = len(led.campaign_holding(cid))
    if _facility_pool(camp) and (ch is None or not isinstance(ch, StewardChannel) or mode == "drain"):
        return _drained_facility(app, camp, holding, mode)
    if _facility_pool(camp):   # an abort through the pool's stewards: never `down` on what they say (§13 Q4)
        out = _aborted_facility(app, camp, holding, dropped, ended)
        out._went = ended.went
        return out
    down = camp["state"] == "closed" or (lst.ok and not lst.jobs and holding == 0 and mode == "drain")
    over = False
    if down and mode == "drain" and camp["state"] == "paused":
        e = led.envelope(camp.get("envelope_id") or "")
        if e is None or e["state"] not in ENVELOPE_ADMITTING:   # nothing can resume it: closed, so its envelope can
            camp = _set_state(app, camp, "drained", reason="drained")
            over = True
    # the session moved during it: THE answer, its end in its three states
    if sched_channel.call_changed(app) is not None:
        return _moved_campaign(app, cid, mode, "none" if ended.changed is not None else ended.went, dropped, holding)
    if mode == "abort":
        word = (f"aborted: its config retired, {dropped} backlog row(s) cancelled, its user endpoint sent SIGTERM and "
                "its jobs cancelled (the session's block, other campaigns and Jobs-mode jobs untouched)")
        if ended.stale:
            word += "; a daemon.pid named a process that is not its user endpoint, so nothing was signalled there"
    elif over:
        word = ("drained and closed: nothing of it is out or listed, and its envelope admits nothing more, so it "
                "cannot be resumed")
    else:
        word = (f"drained: it admits nothing more; {holding} row(s) out finish on their own, and its blocks "
                f"idle-release after {float(camp.get('max_idletime_s') or 0):g} s"
                f"{_skipped_end(app, their=True)}"
                f" (resume with open_campaign(campaign_id='{cid}', confirm_spend=True))")
    if down:
        tail = " Nothing of its pool is out or listed now."
    else:
        bits = []
        if holding:
            bits.append(f"{holding} row(s) still out")
        if lst.jobs:
            bits.append(f"its job(s) {' '.join(lst.jobs)} still listed")
        if lst.procs and camp["state"] == "aborting":
            bits.append("its user endpoint's process is still there")
        if not lst.ok:
            bits.append(f"what is left of it could not be read ({lst.said})")
        elif lst.said:
            bits.append(lst.said)
        tail = f" Not down yet: {'; '.join(bits) or 'its end is not confirmed'} — call cancel('{cid}', '{mode}') again."
    out = CancelResult(id=cid, status="down" if down else "draining", mode=mode,  # type: ignore[arg-type]
                       backlog_dropped=dropped, in_flight=holding, blocks_left=_left(app, lst.jobs),
                       notice=f"{cid} {word}.{tail}")
    out._went = ended.went   # sent only on its end marker or a steward's acceptance: never inferred from silence
    return out


def _facility_ends(app: AppCtx, camp: dict[str, Any], *, stewards: bool = False) -> str:
    """How a facility endpoint's drained campaign ends, said plainly (the user's choice, 2026-12-02): `draining`, its
    reservation held until its deadline; its blocks end by themselves. `stewards`: an abort through its blocks'
    stewards, which can end a block but never read the scheduler."""
    held = ("Its reservation ended at its deadline." if camp["state"] == "closed" else
            f"Draining — reservation held until {iso_utc(float(camp['deadline']))}.")
    if stewards:
        return (f"{held} A facility endpoint gives hpc-bridge no channel to its scheduler: only a block's own steward "
                "can end it, and nothing here reads the scheduler, so this answer stays `draining`. A block no steward "
                f"ended ends by itself, released after {float(camp.get('max_idletime_s') or 0):g} s idle"
                f"{_skipped_end(app)}. A block still pending in the queue reported nothing and cannot be named here "
                "(the user's own qstat/squeue lists it).")
    return (f"{held} A facility endpoint gives hpc-bridge no channel to its scheduler, so nothing here can read or end "
            "its blocks, and this answer stays `draining`. Each block ends by itself, released after "
            f"{float(camp.get('max_idletime_s') or 0):g} s idle{_skipped_end(app)}. A block still pending in "
            "the queue reported nothing and cannot be named here (the user's own qstat/squeue lists it).")


def _aborted_facility(app: AppCtx, camp: dict[str, Any], holding: int, dropped: int, ended: Ended) -> CancelResult:
    """cancel(camp, "abort") on a facility endpoint through the pool's stewards (`StewardChannel`): its config retired
    and its backlog dropped (`_begin_abort`), then — once drained — `end()` to its blocks' current stewards. The answer
    is `draining` for good, as a facility pool's always is (closing keeps today's evidence, or its deadline): each block
    its rows reported, the ones a steward's `end()` was accepted for said so (first-hand: its answer, `cancelling
    <job>`; the scheduler's accounting the confirmation, the user's own qdel/scancel the fallback if it is still
    listed), and the others with the user's own qdel/scancel, as before."""
    from .notices.stop import _same_job, _steward_ended

    cid, said = camp["id"], set()
    cancel = adapter_for(str(camp.get("scheduler") or "")).cancel + " {job}"
    left: list[BlockLeft] = []
    lines: list[str] = []
    accepted: set[str] = set()
    for b in _left_facility(app, camp):
        hit = next((j for j in ended.cancelled if _same_job(j, b.job_id)), None)
        if hit is None:
            left.append(b)
            continue
        said.add(hit)
        accepted.add(str(b.job_id))
        lines.append(_steward_ended(str(b.job_id), ended.cancelled[hit], cancel))
        left.append(BlockLeft(job_id=b.job_id, bill_until=b.bill_until, how_to_end=(
            f"its steward accepted end() and answered `cancelling {b.job_id}` — the scheduler's accounting is the "
            f"confirmation; if it is still listed, `{cancel.format(job=b.job_id)}` on the facility ends it")))
    lines += [_steward_ended(j, at, cancel) for j, at in ended.cancelled.items() if j not in said]
    out = " ".join(lines)
    more = "" if not holding else (f" {holding} row(s) of it are still out: once they are, cancel('{cid}', 'abort') "
                                   "again sends end() to its blocks' stewards (a queued task would make a replacement "
                                   "block).")
    rest = _blocks_words([b for b in left if str(b.job_id) not in accepted])
    return CancelResult(id=cid, status="draining", mode="abort", backlog_dropped=dropped, in_flight=holding,
                        blocks_left=left,
                        notice=(f"{cid} aborted: its config retired, {dropped} backlog row(s) cancelled; "
                                f"{ended.said or 'no end() sent'}.{(' ' + out) if out else ''}{more}{rest} "
                                f"{_facility_ends(app, camp, stewards=True)}"))


def _drained_facility(app: AppCtx, camp: dict[str, Any], holding: int, mode: str = "drain") -> CancelResult:
    """cancel(camp, "drain") on a facility endpoint: admission stopped (the caller paused it), and the answer is
    `draining` for good — never `down` — naming each block its rows reported and the user's own qdel/scancel."""
    cid = camp["id"]
    what = ("closed at its deadline" if camp["state"] == "closed" else
            f"drained: it admits nothing more; {holding} row(s) out finish on their own (resume with "
            f"open_campaign(campaign_id='{cid}', confirm_spend=True))")
    return CancelResult(id=cid, status="draining", mode=mode, in_flight=holding,  # type: ignore[arg-type]
                        blocks_left=_left_facility(app, camp), notice=f"{cid} {what}. {_facility_ends(app, camp)}")


async def cancel_batch(app: AppCtx, bid: str, mode: str = "drain") -> CancelResult:
    """cancel("batch-…") of a batch in a campaign: that batch alone — drain stops admitting its rows, abort also drops
    its backlog and writes its CANCELLED marker (over the login shape) so its rows out stop; the campaign runs on."""
    led = _led(app)
    b = led.batch(bid)
    dropped = 0
    async with app.lock:
        if mode == "abort":
            dropped = led.cancel_backlog(bid)
            led.update_batch(bid, state="cancelled", cancel_requested="abort")
        elif b["state"] == "admitting":
            led.update_batch(bid, state="needs_confirmation", pause_reason="drained")
    cid = str(b.get("campaign_id") or "")
    camp = led.campaign(cid)
    # its marker goes to its campaign's own facility, never to the login node of another one
    here = camp is not None and _elsewhere(app, camp) is None
    if mode == "abort" and b.get("results_dir") and here and facility_caps(app).has_login_channel:
        d = row_engine.quoted_dir(row_engine.batch_dir(str(b["results_dir"]), bid))
        try:
            await _login(app, f"umask 077; mkdir -p {d} && : > {d}/{row_engine.CANCEL_MARKER}")
        except Exception:  # noqa: BLE001 - its rows run to their own end then: said below
            pass
    if camp is not None and cid in app.campaigns:
        _collect(app, camp)
    c = led.counts(bid)
    out = sum(c.get(s, 0) for s in HOLDING)
    return CancelResult(id=bid, status="draining" if out else "down", mode=mode,  # type: ignore[arg-type]
                        backlog_dropped=dropped, in_flight=out,
                        notice=f"{bid} ({'aborted' if mode == 'abort' else 'drained'}) in campaign {cid}: {out} row(s) "
                               "still out" + ("" if mode != "abort" or not out else
                                              ", each ends within a few seconds (its CANCELLED marker)" if here else
                                              ", each to its own end (its facility is not connected: nothing told "
                                              "them to stop)") + ". The campaign runs on.")


# ---- the stop (stop_endpoint / teardown_endpoint) --------------------------------------------------------------------

def live(app: AppCtx) -> list[dict[str, Any]]:
    """The bound endpoint's campaigns that can still bill (not closed). Raises LedgerError where the ledger is there
    and cannot be read now."""
    return live_work.read(app).campaigns_on(app.state.endpoint_id)


def _named(camps: list[dict[str, Any]]) -> str:
    return "; ".join(f"{c['id']} ({c['state']}, up to {c['max_blocks']} block(s))" for c in camps)


def stop_question(app: AppCtx, camps: list[dict[str, Any]], *, op: str = "stop") -> EndpointStatus:
    """A stop or teardown with a campaign of this endpoint that can still bill: ask first, change nothing. A teardown
    takes only campaigns="cancel" (it ends their pools with the endpoint): its words never offer it "keep"."""
    call = "stop_endpoint(campaigns=…)" if op == "stop" else "teardown_endpoint(campaigns=\"cancel\")"
    what = ("stop_endpoint(campaigns=\"cancel\") aborts each campaign (its pool's user endpoint and blocks end) and "
            "releases the session's block; stop_endpoint(campaigns=\"keep\") releases only the session's block and "
            "leaves each campaign's pool running what it has out (it admits nothing more; draining, naming them)."
            if op == "stop" else
            "A teardown stops every user endpoint of this endpoint — each campaign's pool too: "
            "teardown_endpoint(campaigns=\"cancel\") aborts them first. To keep a campaign, do not tear down: "
            "stop_endpoint(campaigns=\"keep\").")
    st = EndpointStatus(status="needs_confirmation", block_state="cold", endpoint_id=app.state.endpoint_id,
                        notice=(f"Nothing was done: campaign(s) of this endpoint can still bill — {_named(camps)}. "
                                f"{what} Ask the user, then call {call}."))
    st._asks = ("campaigns",)
    return st


def _room(deadline: float | None) -> float | None:
    """What is left of a stop's `deadline` for its next campaign step, or None (no deadline); 0 when nothing is."""
    if deadline is None:
        return None
    room = deadline - time.monotonic()
    return room if room > 0.5 else 0.0


def keep_scope(camps: list[dict[str, Any]]) -> tuple[tuple[str, ...], tuple[int, ...]]:
    """What a stop that keeps the campaigns must spare: each one's user endpoint, by its block request (and by its id,
    once an abort recorded one). Nothing is read here: the release finds them in the very command that cancels
    (scheduler_ops._scope_sh), and one that never started a user endpoint has no block there and spares nothing — so
    the session's own block is released all the same (review round 1). The branch's review round 4: a read here, of
    whether each had started one, shared the swarms' and aborts' time, and one not read in time made the release
    refuse while the session's block billed on."""
    return (tuple(str(c["uep_id"]) for c in camps if c.get("uep_id")), tuple(int(c["token"]) for c in camps))


async def stop_cancel(app: AppCtx, camps: list[dict[str, Any]], *,
                      deadline: float | None = None) -> list[CancelResult]:
    """A stop's campaigns="cancel": each campaign aborted in turn (`cancel_campaign`), within the stop's `deadline` for
    them (the branch's review round 3: the aborts had no bound, and took the time of the steps after them). One the
    deadline cut short or did not reach has no result here (`after_stop` names it as not ended): it is paused, so it
    admits nothing more, and cancel('camp-…', 'abort') ends it."""
    out: list[CancelResult] = []
    for c in camps:
        try:
            if (room := _room(deadline)) == 0.0:
                raise TimeoutError
            out.append(await asyncio.wait_for(cancel_campaign(app, c["id"], "abort"), room))
        except TimeoutError:
            stop_keep(app, [_led(app).campaign(c["id"]) or c])
    return out


def stop_keep(app: AppCtx, camps: list[dict[str, Any]]) -> None:
    """A stop that keeps the campaigns: nothing more is admitted after a stop; what each has out runs on."""
    for c in camps:
        if c["state"] == "open":
            _set_state(app, c, "stop", reason="stop_endpoint")


def after_stop_facility(app: AppCtx, st: EndpointStatus, camps: list[dict[str, Any]],
                        choice: str | None) -> EndpointStatus:
    """A stop or teardown on a facility endpoint drained its campaigns first (`stop_keep`: nothing more is admitted) —
    with no question, since nothing there can be ended — and its answer names them as they are now, each with the
    blocks its rows reported (until when each bills, at the latest, and the user's own qdel/scancel): `draining`,
    never `down`."""
    if st.status == "down":
        st.status, st.spend_stopped = "draining", None
    led = _led(app)
    now = [led.campaign(c["id"]) or c for c in camps]   # read after the pause (fix round 1: it said "open")
    cannot = ("An abort cannot be done on a facility endpoint (hpc-bridge has no channel to its scheduler): "
              if choice == "cancel" else "")
    blocks = "".join(_blocks_words(_left_facility(app, c)) for c in now)
    st.notice = (f"{cannot}Drained — nothing more is admitted: {_named(now)}. Each holds its reservation until its "
                 f"deadline, and its blocks end by themselves (drain-only on a facility endpoint).{blocks} "
                 f"The session's own block: {st.notice or 'nothing to say.'}")
    return st


def after_stop(st: EndpointStatus, camps: list[dict[str, Any]], choice: str,
               results: list[CancelResult] | None = None) -> EndpointStatus:
    """The stop's answer with this endpoint's campaigns in it: `keep` and `cancel`, the user's answer; `late`, campaigns
    that were not in the stop's question (one turned up after it, or its read failed) — kept as `keep` keeps them, and
    said so: a stop that has acted never answers "Nothing was done" (the branch's review round 1, D7 again). One whose
    release refused after this (our work on the block) says what it had done to them all the same, its status kept
    (the branch's review round 3: a refusal had said nothing of the campaigns it aborted or paused first) — one it
    paused, and one already paused or aborting as it was. A kept pool is "spared by the release" only when the
    scheduler confirmed that release (`st._released`; the branch's review round 4: said of a release that never
    went)."""
    if st.status not in ("down", "draining"):
        if choice != "cancel":
            paused = [c for c in camps if c["state"] == "open"]   # read before the stop paused them
            rest = [c for c in camps if c not in paused]
            st.notice = ((f"Paused first (nothing more is admitted): campaign(s) {', '.join(c['id'] for c in paused)}"
                          " — open_campaign(campaign_id=…, confirm_spend=True) resumes one. " if paused else "")
                         + (f"Left as they were (nothing more is admitted): {_named(rest)}. " if rest else "")
                         + (st.notice or ""))
            return st
    elif choice in ("late", "keep"):
        spared = ("each campaign's pool was spared by the release and runs what it has out" if st._released else
                  "each campaign's pool runs what it has out — this stop's release was not confirmed (below), and it "
                  "never cancels their blocks")
        if choice == "late":
            st.status, st.spend_stopped = "draining", False
            st.notice = (f"Not ended: campaign(s) {_named(camps)} were not in this stop's question (one turned up "
                         f"after it, or its read failed), so it kept them — {spared} (nothing more is admitted). "
                         "stop_endpoint(campaigns=\"cancel\") or "
                         + ", ".join(f"cancel('{c['id']}', 'abort')" for c in camps) + " ends one. "
                         + (st.notice or ""))
            return st
        if st.status == "down":
            st.status, st.spend_stopped = "draining", None
        st.notice = (f"Kept running, as asked: {_named(camps)} — {spared} (nothing more is admitted; "
                     "open_campaign(campaign_id=…, confirm_spend=True) resumes one). " + (st.notice or ""))
        return st
    got = {r.id for r in results or []}
    short = [c for c in camps if c["id"] not in got] if results is not None else []
    done = [c for c in camps if c not in short]
    left = [r for r in (results or []) if r.status != "down"]
    if left and st.status == "down":
        st.status, st.spend_stopped = "draining", None
    words = ""
    if short:   # the stop's time ran out before their abort was done (stop_cancel): never down (review round 3)
        st.spend_stopped = False
        if st.status == "down":
            st.status = "draining"
        words = (f"Not ended: campaign(s) {', '.join(c['id'] for c in short)} — the stop's time ran out before its "
                 "abort was done; it admits nothing more, but what it has out can still bill: "
                 + ", ".join(f"cancel('{c['id']}', 'abort')" for c in short) + " ends it. ")
    if done:
        words += (f"Aborted, as asked: {_named(done)}"
                  + (f" — not all ended yet ({'; '.join(r.notice or r.id for r in left)})" if left else
                     " — nothing of their pools is out or listed") + ". ")
    st.notice = words + (st.notice or "")
    return st
