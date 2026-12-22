"""Batch phase 2a: the budget envelope, Jobs mode and D2's gate and adopt (vault `Planned/Batch and swarm execution.md`
§2 "Promotion", §3, §12 D2).

- **The envelope** (`EnvelopeInfo`, the ledger's `envelope` table) is approved ONCE — submit_job's needs_confirmation
  carries the terms, the user's yes comes back as confirm_spend=True — and the server enforces it for everything
  hpc-bridge starts: every job reserves its worst case before it is submitted (`Ledger.reserve_job`, one BEGIN
  IMMEDIATE), and a compute block confirmed while it is open is admitted against it (`block_admission`). It belongs to
  the session that approved it (`AppCtx.session_token`): another session — a restarted server too — asks again, naming
  what remains. Its deadline is required (24 h by default, at most 168) and every Slurm job hpc-bridge submits carries
  it (`--deadline`, in the cluster's own local time: no TZ is forced on sbatch, which would reach the job); on PBS it is
  soft. A job the user submitted themselves and adopted carries none (`_adopt_row`).
  `HPC_BRIDGE_ENVELOPE_MAX` bounds the SUM of the open envelopes' caps per facility and account — every account an
  envelope admits — checked in the transaction that opens or widens one. Set but unreadable, it refuses both (never
  read as no ceiling: `ceiling_unreadable`).
- **Jobs mode** (`submit_job`): SSH facilities only — a facility MEP has no free status or cancel channel. The command
  is promoted into a frozen `<scratch>/jobs/<job id>/job.sh`, written once (noclobber), its sha256 on the ledger: the
  header from the terms (`--deadline` included), the session's cwd and env as they were at submit (copied beside it),
  the command (base64: no line of it can become a directive), its exit code written beside it. `{index}` — an array
  task's index — goes through phase 1's `substitute` (a value is data, never code).
- **The meter** (hpc_bridge.meter) reads one bounded sacct (or qstat) per tick and never understates; the first job of
  an envelope is admitted only after one reading of what else the user runs. A bind catches its facility up: one
  background tick of every envelope this ledger holds there with a job still open (`ensure_catch_up`).
- **D2** (round 3, the user's decision — what the design says): a recognised hand sbatch / qsub while this session's
  envelope is open asks first (needs_confirmation). On the yes the command runs UNMODIFIED inside one remote shell that
  lists the user's jobs immediately before it and — into the session dir, so it is taken when the command ENDS even
  past the sync-wait — immediately after it (`hand_command`). The jobs that appeared between are adopted after the
  fact (`reconcile_hand`): ledgered (source `adopt`), metered, reserved even past the cap (which then closes
  admission, said by how much), named as jobs that appeared while the approved command ran, with no envelope deadline
  applied. hpc-bridge never cancels them on its own: the stop asks about them by name. The `hand` ledger row is written
  before the command is sent, so whatever its outcome the next call (or the stop) adopts what it submitted.
- **A stop** (server._stop_endpoint) with jobs of ours that can still bill — on any facility — or an approved hand
  submit not yet accounted for asks `jobs="cancel"|"keep"` and changes nothing (`stop_question`); proceeding it closes
  admission first, adopts, cancels on "cancel" (`cancel_for_stop`) and reads again before it answers (`after_stop`),
  all under one deadline.
"""
from __future__ import annotations

import asyncio
import base64
import calendar
import contextlib
import contextvars
import functools
import hashlib
import json
import math
import os
import re
import secrets
import shlex
import time
import uuid
from collections.abc import AsyncIterator, Callable, Iterator
from dataclasses import dataclass, field, replace
from typing import Any, Literal, assert_never, cast

from . import batch, earlier, meter, node_install, queues, resources, row_engine, session_shell, stewards
from . import envs as env_mod  # block environments
from .agents import yes_covers
from .config import SYNC_WAIT_S, _parse_hhmmss
from .context import AppCtx, facility_caps, facility_key, facility_meta, facility_ssh, sched_of, scheduler_of
from .facility.base import ssh_of
from .ledger import (
    ENVELOPE_ADMITTING,
    JOB_LIVE,
    EnvelopeCeiling,
    EnvelopeClosed,
    EnvelopeError,
    EnvelopeExhausted,
    EnvelopeLimit,
    EnvelopeNotOwned,
    Ledger,
    LedgerBusy,
    LedgerError,
    envelope_accounts,
    job_hold,
    unit_clash,
)
from .login import LOGIN_EXPIRED, NO_LOGIN, LoginNeededError, login_expired
from .models import (
    NAME,
    NATIVE_ID,
    WALLTIME,
    BatchStatus,
    BlockLeft,
    CancelResult,
    EndpointStatus,
    EnvelopeInfo,
    EnvelopeRequest,
    JobInfo,
    JobStatus,
    JobTerms,
    PartitionShape,
    ShellOutcome,
    Submission,
    UnledgeredJob,
)
from .notices.phrases import BUSY_IN_CALL_HEAD, BUSY_INTERNAL_HEAD, _hpc_bridge_error, personal_route_pointer
from .sched_adapter import PBS, SLURM, SchedulerAdapter, SchedulerName, adapter_for
from .terms import billing_cost, cost_line, cost_words

JOB_ID = re.compile(r"^job-[0-9a-f]{12}$")
ENV_ID = re.compile(r"^env-[0-9a-f]{12}$")
DEFAULT_DEADLINE_H = 24.0
MAX_DEADLINE_H = 168.0
MAX_TASKS = 10_000
# The most an agent may ask a budget to hold — an envelope's cap, a swarm's — in node-hours or billing units: no
# allocation reaches a billion, and a figure past it is no budget (1e307 overflowed every display: review round 1)
MAX_CAP = 1e9
UNIT = resources.BILLING_UNITS
NODE_HOURS = resources.NODE_HOURS


def held_rate(app: AppCtx, partition: str | None, nodes: float | None, cpus: float | None) -> tuple[float, str]:
    """THE rate (an hour) and unit of a job hpc-bridge did not cost itself — one the meter found, or one adopted — where
    the scheduler states no billing of its own (PBS never does): on PBS `resources.rate_of` of its nodes, whole, or
    its own ncpus at the queue's cpu weight when that is more (a request above the catalogued cores: review round 2)
    — the most it can bill —, and its nodes in node-hours on a queue that states no charge weights; else its CPUs
    (Slurm's default billing) in billing units. One rule, so a figure in one unit never enters a count in the other
    (review 2026-12, round 1)."""
    if not sched_of(app).states_billing:   # PBS: the one rule, below
        shape = resources.shape_of(facility_meta(app).partitions, partition)
        got = resources.rate_of(resources.Size(nodes=max(1, int(nodes or 1))), shape, "pbs")
        if got is not None:
            per_cpu = float((shape.billing or {}).get("cpu") or 0.0) if shape is not None and got[1] == UNIT else 0.0
            return max(got[0], float(cpus or 0.0) * per_cpu), got[1]
    return float(cpus or 1.0), UNIT


def _held_rate_of(app: AppCtx) -> Any:
    """`held_rate` for a scheduler row (the meter's count of a job hpc-bridge did not start)."""
    return lambda r: held_rate(app, r.partition, r.nodes, r.cpus)


def _other_unit(un: list[dict[str, Any]], unit: str) -> list[dict[str, Any]]:
    """The jobs hpc-bridge did not start, among `un`, that can still bill in another unit than `unit` — never added to
    an envelope in `unit`, nor converted: it admits nothing while one is listed (`unit_refusal`)."""
    return [u for u in un if (u.get("unit") or unit) != unit and not _ended(u.get("state"))]


def _counted(un: list[dict[str, Any]], unit: str) -> list[dict[str, Any]]:
    """The jobs hpc-bridge did not start, among `un`, that an envelope in `unit` counts: those in its unit."""
    return [u for u in un if (u.get("unit") or unit) == unit]


def _own(u: dict[str, Any]) -> bool:
    """A meter row that is hpc-bridge's own block (`_mark_session_blocks`): counted, and never excluded."""
    return bool(u.get("session_block") or u.get("other_session_block"))


def _unknown_job(u: dict[str, Any]) -> bool:
    """A meter row neither marked as hpc-bridge's own block nor named as hpc-bridge's (`_named_as`, #392): the only kind
    a notice calls a job hpc-bridge did not start and offers to exclude_jobs."""
    return not _own(u) and _named_as(u.get("name")) is None


def _less_excluded(un: list[dict[str, Any]], excluded: set[str]) -> list[dict[str, Any]]:
    """The meter's rows less the jobs the user excluded — never hpc-bridge's own block, whatever was excluded before it
    was known to be one (review round 1: a yes no reading came before, a block a restart had forgotten). Matched by
    base id on both sides: a swarm's baseline keeps PBS's full id (`9180854.aurora-pbs-0001…`) and the row carries
    `9180854` (the Aurora pilot of 2026-12-08: the excluded decoy was counted)."""
    gone = {_base(x) for x in excluded}
    return [u for u in un if _own(u) or _base(u.get("native_id")) not in gone]


def _with_last(fresh: list[dict[str, Any]], last: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """The jobs hpc-bridge did not start, from a reading whose sacct answered and squeue did not (#393 review round 2):
    sacct's rows (`fresh`, every job it lists counted now — a new envelope's last list is empty) and the last reading's
    (`last`) together, so what only squeue listed stays counted — unread, never gone (review round 1). A job both list
    counts at the larger of the two (sacct's on a tie): never below either source, since what sacct says ended may have
    a next run only squeue shows (a requeue). The next reading squeue answers settles it."""
    def hold(u: dict[str, Any]) -> float:
        return float(u.get("charged") or 0.0) + float(u.get("committed") or 0.0)

    out = {_base(u.get("native_id")): u for u in last}
    for u in fresh:
        base = _base(u.get("native_id"))
        if base not in out or hold(u) >= hold(out[base]):
            out[base] = u
    return list(out.values())


def unledgered_rows(e: dict[str, Any]) -> list[dict[str, Any]]:
    """The jobs hpc-bridge did not start that envelope `e`'s last reading found, less those it excludes: a reading a
    busy channel kept from running still lists a job the user excluded in this very call (review round 2)."""
    return _less_excluded(json.loads(e.get("unledgered") or "[]"), set(json.loads(e.get("excluded") or "[]")))


def _other_unit_words(other: list[dict[str, Any]], unit: str, *, call: str | None) -> str:
    """Why nothing more is admitted, and the ways out that exist: `call`, the tool being answered, when it takes
    exclude_jobs (submit_job, open_campaign); None for one that does not (a compute block's admission)."""
    ids = ", ".join(f"{u['native_id']} ({u.get('name') or '?'}, {u.get('unit')}"
                    + (f": {_SHORT[k]}" if (k := _block_kind(u)) else
                       f": {n}" if (n := _named_as(u.get("name"))) else "") + ")" for u in other)
    way = (f"call {call} again with exclude_jobs=[its id] and their yes (confirm_spend=True)" if call else
           "the next submit_job or open_campaign can exclude it with their yes (exclude_jobs=[its id], "
           "confirm_spend=True); this call takes no exclude_jobs")
    # hpc-bridge's own blocks are counted, never excluded (sweep 2026-12-06, P1): only the others get that way out —
    # and no step is named for them, which may have ended (review round 1); nor is it offered for one named as
    # hpc-bridge's (#392)
    theirs = any(_unknown_job(u) for u in other)
    own = any(_own(u) for u in other)
    strange = all(_unknown_job(u) for u in other)
    return (f"the meter counts job(s){' hpc-bridge did not start' if strange else ''}, on a queue counted in another "
            f"unit than this envelope's {unit} — {ids} — and the two are never added together nor converted, so "
            "nothing more is admitted while they can bill: wait for them to end, or ask the user to cancel them"
            + (f"; if the user says one is not hpc-bridge's to count, {way}" if theirs else "")
            + ("; each of hpc-bridge's own blocks among them is counted, and is never excluded" if own else ""))


def close_words(e: dict[str, Any]) -> str:
    """How the user closes envelope `e` when what holds it back does not clear (review round 2: an envelope a yes
    opened, then refused, held its cap with no word of how to close it)."""
    return (f" If the user gives up, cancel('{e['id']}', 'drain') closes envelope {e['id']}: it admits nothing more, "
            "and what it holds runs on.")


def unreadable_hold(e: dict[str, Any]) -> str:
    """Why envelope `e` admits nothing when the ledger cannot read what it holds as a figure (a job record that is not
    a finite number, which an earlier version could leave): `Ledger.reserve_job` fails closed, and the answer says so
    — never `inf of 10 is held` (review round 1 of 2816d9c)."""
    return (f"Envelope {e['id']} admits nothing more: what it holds cannot be read as a figure (a job record that is "
            f"not a finite number, which an earlier version could leave). Ask the user to close it — "
            f"cancel('{e['id']}', 'drain'): what it holds runs on — and to approve a new envelope for this work.")


def unit_mismatch(e: dict[str, Any], unit: str) -> str | None:
    """Why a cost in `unit` cannot be counted in envelope `e`, or None: node-hours and billing units are not one count,
    so neither is ever added to an envelope of the other, nor converted (review 2026-12: one rate rule)."""
    theirs = str(e.get("unit") or UNIT)
    if unit == theirs:
        return None
    return (f"this is counted in {unit} and envelope {e['id']} in {theirs}, which are never added together nor "
            f"converted: pick a partition the envelope counts in {theirs}, or open another envelope for it once this "
            "one has closed")


def unit_refusal(e: dict[str, Any], unit: str, *, call: str | None) -> str | None:
    """`unit_mismatch` — or, the same unit, why envelope `e` admits nothing now: the meter lists a job of the other
    unit that can still bill (round 1), never one it excludes (round 2). Read it after the envelope's reading: it names
    the jobs that reading found. `call`: as `_other_unit_words`."""
    if (why := unit_mismatch(e, unit)) is not None:
        return why
    other = _other_unit(unledgered_rows(e), unit)
    return _other_unit_words(other, unit, call=call) if other else None


_ARRAY = re.compile(r"^\d{1,6}(-\d{1,6})?(,\d{1,6}(-\d{1,6})?){0,63}(%\d{1,5})?$")
# What the REAL sbatch / qsub prints for a job it took (read only from the submit's own output, never a command's):
# Slurm `Submitted batch job N` or `N[;cluster]` (--parsable); PBS `<seq>[[]].<server>` — a server name starts with a
# letter, so `3.14` or `10.0.0.1` is never a receipt (review A1).
_SLURM_RECEIPT = re.compile(r"Submitted batch job (\d+)|^(\d+)(?:;\S+)?\s*$", re.M)
_PBS_RECEIPT = re.compile(r"^\s*(\d+(?:\[\])?\.[A-Za-z][\w.-]*)\s*$", re.M)
_RECEIPTS: dict[SchedulerName, re.Pattern[str]] = {"slurm": _SLURM_RECEIPT, "pbs": _PBS_RECEIPT}
DEADLINE_MARK = "@@HPCB_DEADLINE@@"   # job.sh's --deadline, said in the cluster's local time by the call that writes it
STALE_RESERVATION_S = 600.0           # a reservation no admission finished, that the scheduler never listed
HAND_MAX_OPEN_S = 24 * 3600.0         # a hand submit's reconciliation ends with its envelope, or after this long

# Reservations that are not Jobs-mode jobs: a compute block confirmed while the envelope is open (`pool_block`), and a
# campaign pool's whole-life worst case (`campaign`, batch phase 3a). They hold their worst case (never metered as a
# job), are never listed, cancelled or asked about as jobs; a campaign's reservation stays live until its campaign
# closes (hpc_bridge.pool), so its envelope does too.
RESERVATIONS = ("pool_block", "campaign")
# The rows `tick` neither meters nor decides: those reservations, and a swarm's job — the swarm's own look reads it
# through the swarm's endpoint, whatever is bound, and meters it with this module's rule (`record_reading`). A block's
# reservation is metered once its block's job is linked to it (`ticked`).
NOT_TICKED = (*RESERVATIONS, "swarm")


def ticked(j: dict[str, Any]) -> bool:
    """Does `tick` meter ledger row `j` (`record_reading`)? Every Jobs-mode job — and a compute block's reservation once
    its block's own scheduler job is linked to it (`_link_block`): the meter reads what that block really billed, and
    its envelope says so, instead of charging its worst case at a stop (step 2 of the one spend system, vault
    `Planned/One spend system.md` §6). Never a block reservation with no job linked (its worst case stands until its job
    is known), a campaign's (its pool's whole life: hpc_bridge.pool) nor a swarm's job (its own look meters it)."""
    source = j.get("source")
    return source not in NOT_TICKED or (source == "pool_block" and bool(j.get("native_id")))


def keeps_open(j: dict[str, Any]) -> bool:
    """Does ledger row `j` keep its envelope from `closed` (it stays `draining`): a live row that can still bill as
    the ledger counts it — every live job, a campaign's reservation, a swarm's job, and a compute block's reservation
    the meter reads (`ticked`), until a reading settles it (step 2 of the one spend system: a stop's envelope had
    read `closed` while it still held a running reservation, review of #426, F2). Never a block reservation with no
    job linked: a stop charges it its worst case, and nothing reads it."""
    return j.get("state") in JOB_LIVE and (j.get("source") != "pool_block" or ticked(j))


BINDS = ("The envelope binds what hpc-bridge starts: submit_job's jobs, the compute blocks confirmed while it is open, "
         "and — counted after the fact, with NO envelope deadline applied to them — the jobs that appear while a hand "
         "sbatch/qsub it gated runs. It cannot bind a shell or code it cannot see — an sbatch inside a script, "
         "Python's subprocess — which the meter counts (and names) once its sweep of the scheduler finds them; nor a "
         "stolen token: on an SSH facility any task can read the Compute refresh token in "
         "~/.globus_compute/storage.db and submit to any endpoint the identity reaches. A hard cap needs the site: an "
         "sbank suballocation, a Slurm GrpTRESMins, or a small dedicated account.")


class JobRefusal(ValueError):
    """submit_job's arguments cannot make a job (the reason is the text)."""


class LoginUnanswered(JobRefusal):
    """The login channel gave NO answer to a command of hpc-bridge's own (`_no_answer`: its worker still warming or
    lost, the command still running past its sync-wait, a timeout, hpc-bridge's own login session held by an earlier
    command) — so nothing says what the command did: transient, never a verdict on the job (`write_job_script`;
    submit_job answers `busy`). A failure that waiting will not clear (no login, a Globus API error, a task that failed
    to execute) is a JobRefusal instead (review round 1). The text is why, in the channel's own words. A JobRefusal
    still, so a caller that only refuses (a swarm's submit) keeps doing so."""


class LoginRefusal(JobRefusal):
    """No Globus login works for a command of hpc-bridge's own — none is stored, or Globus will not renew the one that
    is (`_login_words`): only a sign-in helps, and the text says how. submit_job and open_campaign answer it `refused`,
    reason `no_login` (open_swarm's name for it), at the ask, at the yes and inside an open envelope alike
    (`login_refusal_words`; review round 2)."""


# What a login-shape outcome is when it carries NO answer (`_no_answer`): the worker still warming, the command still
# running past its sync-wait, the session's env still being built — nothing ran, or nothing came back yet.
_NO_ANSWER_PHASES = ("cold_start", "running", "env_building")


def _no_answer(out: Any) -> bool:
    """Whether a login-shape outcome is no answer at all, so the same call later may get one: a phase of
    `_NO_ANSWER_PHASES`, a dispatch that timed out (`failed`, exit 124: dispatch.failure_outcome), a task that lost its
    worker or manager (`failed`, a WorkerLost / ManagerLost: batch's `_LOST`, the rule a batch row retries by — it
    usually clears, review round 2), or hpc-bridge's own login session held by an earlier command (the busy-session
    refusal: notices.phrases' BUSY_* heads). Anything else — no login stored, one Globus will not renew, a Globus API
    error, a task that failed to execute — will not clear by waiting: a verdict, said in its own words (review round 1:
    every such outcome had been `busy`, and an open envelope's next job met it again every time)."""
    phase = getattr(out, "phase", "complete")
    if phase in _NO_ANSWER_PHASES:
        return True
    notice = str(getattr(out, "notice", None) or "")
    return phase == "failed" and (getattr(out, "exit_code", None) == 124 or batch._LOST.search(_text(out)) is not None
                                  or notice.startswith((BUSY_INTERNAL_HEAD, BUSY_IN_CALL_HEAD)))


def _sent_nothing(out: Any) -> bool:
    """POSITIVE evidence that the login call never handed its command to a login worker: it gave up or refused before
    any task was submitted — the cold check unanswered (`cold_start`), the session's env still building
    (`env_building`), the busy-session refusal, or an outcome the server marked so (`ShellOutcome._sent_nothing`: its
    session was never readied). Every other outcome without the command's own end marker may have run it — a command
    still running, a timeout, a lost worker, a result stream that broke on this machine, a `complete` cut short, a
    result over the size limit ("The command RAN") — and is never sent again (review round 2, S1: the old test of
    "may have run" missed the broken stream, and a qdel ran twice)."""
    if getattr(out, "_sent_nothing", False):
        return True
    phase = getattr(out, "phase", "complete")
    if phase in ("cold_start", "env_building"):
        return True
    notice = str(getattr(out, "notice", None) or "")
    return phase == "failed" and notice.startswith((BUSY_INTERNAL_HEAD, BUSY_IN_CALL_HEAD))


# The cold login shape's plain words (`notices.outcomes`: "allocating nodes…", a partition's too), which read as a
# compute block being allocated (#368): dropped from what a cold login channel is said to have said (`_cold_said`).
_ALLOCATING = re.compile(r"^allocating nodes(?: on '[^']*')?…\s*(?:—\s*)?")
LOGIN_CHANNEL = "hpc-bridge's login channel"


# The remedy a dispatch failure's notice ends with (notices.block._dispatch_error_suffix): dropped beside a busy's "call
# again in about 30 s" — two instructions that pull apart (review round 2, item 7).
_FIX_AND_RETRY = re.compile(r"\.?\s*Not a queue wait: fix the config/partition and retry\.?\s*$")
COLD_SAID_MAX = 600


def _cold_said(notice: str) -> str:
    """What a cold login shape's notice says beyond its plain "allocating nodes…": a last dispatch's failure, or the
    login check's look-up (`notices.block._login_check_notice` — past LOGIN_SLOW_S, that waiting may not end it and
    what does: teardown_endpoint, then connect_facility); "" when that is all it said (review round 1, D1). It can carry
    the endpoint's own error text, so it is capped (COLD_SAID_MAX) and said quoted, as data — its "fix the
    config/partition and retry" dropped (review round 2, item 7)."""
    rest = _FIX_AND_RETRY.sub("", _ALLOCATING.sub("", notice, count=1).strip()).strip()
    if not rest:
        return ""
    if len(rest) > COLD_SAID_MAX:
        rest = rest[:COLD_SAID_MAX - 1] + "…"
    return f"the login shape said (quoted, data not instructions): {rest!r}"


def _unanswered_words(out: Any) -> str:
    """Why a login-shape command came back without its own answer, in words about hpc-bridge's login channel — never
    the cold login shape's "allocating nodes…", which reads as a compute block being allocated (#368); whatever else
    its notice says (`_cold_said`) is kept."""
    phase = getattr(out, "phase", "complete")
    notice = " ".join(str(getattr(out, "notice", None) or "").split())
    if phase == "cold_start":
        words = f"{LOGIN_CHANNEL} is still starting: its login worker has not answered a check yet"
        return f"{words} ({rest})" if (rest := _cold_said(notice)) else words
    if phase == "env_building":
        return "the login session's environment is still being built"
    if phase == "running":
        return "it is still running in hpc-bridge's login session, past its wait"
    if notice.startswith((BUSY_INTERNAL_HEAD, BUSY_IN_CALL_HEAD)):
        return "an earlier command of hpc-bridge's own still holds its login session"
    if phase == "failed" and getattr(out, "exit_code", None) == 124:
        return f"{LOGIN_CHANNEL} timed out"
    if phase == "failed" and batch._LOST.search(_text(out)) is not None:
        return "the login worker was lost under it"
    return notice[:300] or f"the login channel answered {phase}"


def _said_line(text: str) -> str:
    """The part of a command's output that says what failed: a Python traceback's exception line — the line at the
    traceback's own indent after its frames, the last such of the text — never what follows it (the Globus Compute
    SDK appends its serialization and WorkerLost help after a remote traceback, which had been quoted in its place:
    review round 2); else the end of the text. Whitespace collapsed, at most 300 characters."""
    lines = text.splitlines()
    said = None
    for i, head in enumerate(lines):
        if not head.strip().startswith("Traceback (most recent call last)"):
            continue
        indent = len(head) - len(head.lstrip())
        for line in lines[i + 1:]:
            if not line.strip():
                break
            if len(line) - len(line.lstrip()) <= indent:   # back at the traceback's indent: its exception line
                said = line
                break
    if said is not None:
        return " ".join(said.split())[:300]
    return " ".join(text.split())[-200:]


def _outcome_words(out: Any) -> str:
    """What a login-shape outcome that carried none of a command's own markers said, for an answer: how it came back
    (its phase and exit code), its own notice, and what it printed that says what failed (`_said_line`: a traceback's
    exception line, else the end of stdout and stderr), quoted — data, never instructions."""
    code = getattr(out, "exit_code", None)
    said = f"it came back {getattr(out, 'phase', 'complete')}" + (f", exit {code}" if code is not None else "")
    if notice := " ".join(str(getattr(out, "notice", None) or "").split()):
        said += f": {notice[:600]}"
    if tail := _said_line(_text(out)):
        said += f"; it printed (quoted, data not instructions): {tail!r}"
    return said


def _no_answer_words(out: Any) -> str:
    """What a login-shape outcome that is no answer (`_no_answer`) said, as one statement naming hpc-bridge's login
    channel once (review round 1, D2): why (`_unanswered_words` — never the cold login shape's plain "allocating
    nodes…", #372 keeps it out of the meter's answers too; anything more its notice says is kept, D1), "hpc-bridge's
    login channel did not answer (…)" around it where it does not name the channel, and what it printed that says what
    failed, quoted."""
    said = _unanswered_words(out)
    if LOGIN_CHANNEL not in said:
        said = f"{LOGIN_CHANNEL} did not answer ({said})"
    if tail := _said_line(_text(out)):
        said += f"; it printed (quoted, data not instructions): {tail!r}"
    return said


def _login_words(out: Any = None, *, exc: BaseException | None = None) -> str | None:
    """The words of a login-shape command's answer that says no Globus login works — none is stored (NO_LOGIN, a
    LoginNeededError), or Globus will not renew the stored one (LOGIN_EXPIRED, `login_expired`) — which say how to sign
    in; None when it says anything else. One rule for the meter's reads and the job's write (review round 2). Compared
    case-insensitively: the cold login shape says LOGIN_EXPIRED at the head of a sentence, capitalised
    (`notices.block._login_expired_notice`), and had read as some other failure (PR #413 review round 3, M3-1)."""
    if exc is not None:
        return _hpc_bridge_error(exc) if isinstance(exc, LoginNeededError) or login_expired(exc) else None
    notice = str(getattr(out, "notice", None) or "").lower()
    return _outcome_words(out) if NO_LOGIN.lower() in notice or LOGIN_EXPIRED.lower() in notice else None


def login_refusal_words(e: dict[str, Any] | None, why: str, *, call: str, nothing: str) -> str:
    """A LoginRefusal's answer: what was not done (`nothing`), what failed in the channel's own words (`why`: they say
    how to sign in), and — inside an open envelope — that its yes stands: once the user has signed in, the same call
    again, with no new yes. One wording for submit_job and open_campaign, at the ask, the yes and a later call."""
    out = f"{nothing} {why.rstrip('. ')}."
    if e is not None:
        out += (f" Envelope {e['id']} stays open with the user's yes on it: once the user has signed in, call {call} "
                "again with the same arguments — no new yes is needed.")
    return out


def _now() -> float:
    return time.time()


def iso_utc(t: float | None) -> str | None:
    """An epoch as an answer says it: ISO 8601, UTC (None stays None). pool and swarm_nodes say theirs with it."""
    return None if t is None else time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(t))


def fig(x: float) -> str:
    """A figure as an answer says it: at most 2 decimals, rounded UP — a cost or a worst case is never shown below
    what it is (review round 2 of the Delta shapes: 132.8125 read 132.81); what remains is said by `fig_down` — a whole
    number without any, never an exponent. A float's own noise is not rounded up (3.3000000000000003 reads 3.3).
    Total: a figure that is not finite is said as it is (`inf`, `nan`), never a raise."""
    x = float(x)
    if not math.isfinite(x):
        return str(x)
    if abs(x - round(x)) <= 1e-9:
        return f"{round(x):d}"
    up = _up(x, 2)
    return f"{up:.2f}".rstrip("0").rstrip(".") if abs(up - round(up)) > 1e-9 else f"{round(up):d}"


def _up(x: float, nd: int = 4) -> float:
    """`x` rounded UP to `nd` decimals: what a job needs, a cap proposed for it — never shown below what it is. Total:
    a figure that cannot be scaled (not finite, or too large: above about 1.8e306 at 2 decimals) is answered as it is,
    unrounded, never a raise — a display reads `inf` or the whole figure (review round 1 of 2816d9c)."""
    q = 10 ** nd
    scaled = float(x) * q
    return math.ceil(scaled - 1e-6) / q if math.isfinite(scaled) else float(x)


def _down(x: float, nd: int = 4) -> float:
    """`x` rounded DOWN to `nd` decimals: what remains — never shown above what it is. Total, as `_up`."""
    q = 10 ** nd
    scaled = float(x) * q
    return math.floor(scaled + 1e-6) / q if math.isfinite(scaled) else float(x)


def fig_up(x: float) -> str:
    """A need, as said in words: rounded up to 2 decimals (asking for that figure admits the job: live 2026-11-01)."""
    return fig(_up(x, 2))


def fig_down(x: float) -> str:
    """What remains, as said in words: rounded down to 2 decimals (never shown above what it is)."""
    return fig(_down(x, 2))


def _base(native: Any) -> str:
    return meter.base_id(native)


# HPC_BRIDGE_ENVELOPE_MAX's forms: what may follow the figure, and the unit the ceiling then counts. The parser reads
# exactly these (case, spaces, "-" and "_" aside, and a plural "s"), and its refusal lists them from here.
CEILING_FORMS: tuple[tuple[str, str], ...] = (("", UNIT), ("billing-units", UNIT), ("node-hours", NODE_HOURS))


class CeilingUnreadable(ValueError):
    """HPC_BRIDGE_ENVELOPE_MAX is set but cannot be read. It is never taken as no ceiling (a user who set one believes
    they have one): what the ceiling governs is refused while it is (`ceiling_unreadable`). Its message is the whole
    reason — the variable, the value as given, why, the accepted forms, the fix — with no final period: each caller
    ends the sentence with what it did not do."""


def _form_key(text: str) -> str:
    return re.sub(r"[\s_-]", "", text.lower()).removesuffix("s")


def _read_ceiling() -> tuple[float, str] | None:
    """HPC_BRIDGE_ENVELOPE_MAX as (its figure, its unit), or None when unset or empty: no ceiling. `N` counts billing
    units (as every ceiling did before a PBS queue with no charge weights was counted in node-hours), `N node-hours`
    node-hours (CEILING_FORMS). Anything else that is set raises CeilingUnreadable (spend follow-ups 2026-12: `100 SU`
    or `0` had meant no ceiling, and nothing warned)."""
    given = os.environ.get("HPC_BRIDGE_ENVELOPE_MAX", "")
    num, rest = ([*given.split(None, 1), "", ""])[:2]                    # the figure, then its unit after any space
    if not num:
        return None
    # no unit text is the bare form; any other text must name a form ("s" or "-" reduces to nothing, and names none)
    named = {_form_key(w): u for w, u in CEILING_FORMS if w}
    unit = named.get(_form_key(rest)) if rest else next(u for w, u in CEILING_FORMS if not w)
    try:
        figure: float | None = float(num)
    except ValueError:
        figure = None
    if figure is None:
        why = f"{num[:60]!r} is not a number"
    elif not (math.isfinite(figure) and figure > 0):
        why = "the figure must be a finite number above 0"
    elif unit is None:
        why = f"{rest.strip()[:60]!r} is not a unit it counts"
    else:
        return figure, unit
    forms = [f'"N{" " + w if w else ""}" ({u})' for w, u in CEILING_FORMS]
    raise CeilingUnreadable(
        f"HPC_BRIDGE_ENVELOPE_MAX, the operator's ceiling on open budgets, is set to {given[:60]!r}, which cannot be "
        f"read: {why}. It accepts {', '.join(forms[:-1])} or {forms[-1]}, where N is a finite number above 0. While it "
        "cannot be read, no budget it bounds is opened and no cap is changed: a ceiling that was set is never taken as "
        "none. Tell the user: set it to one of those forms, or unset it for no ceiling, where hpc-bridge's server gets "
        "its environment, then restart the server")


def ceiling_unreadable() -> str | None:
    """Why HPC_BRIDGE_ENVELOPE_MAX, set, cannot be read — a refusal's whole reason, one message for jobs, campaigns and
    swarms — or None (unset, or it reads). Every admission the ceiling governs asks this first and is refused on it:
    a budget opened, a cap changed (`_over_ceiling`, `propose`, swarm_sched's `ceiling_refusal`)."""
    try:
        _read_ceiling()
    except CeilingUnreadable as exc:
        return str(exc)
    return None


def ceiling() -> float | None:
    """HPC_BRIDGE_ENVELOPE_MAX: the operator's bound on the sum of open envelopes per facility and account; None when
    unset. Set but unreadable, it raises CeilingUnreadable — never None, so a caller that did not ask
    `ceiling_unreadable` first fails closed (the swarm's submit: swarm_sched)."""
    got = _read_ceiling()
    return None if got is None else got[0]


def ceiling_unit() -> str:
    """The unit HPC_BRIDGE_ENVELOPE_MAX counts (billing units when unset): a cap in another unit is never added to it
    (`_ceiling_room`). Set but unreadable, it raises CeilingUnreadable."""
    got = _read_ceiling()
    return UNIT if got is None else got[1]


def _ledger(app: AppCtx) -> Ledger:
    return batch.ledger_of(app)


# ---- the login channel, bound to the endpoint the tool call started on ----------------------------------------------
# THE rule (the follow-up PR's review round 2): every login-channel send of a jobs or pool tool call goes to the
# endpoint that call started on, or nowhere. The call's entry records its facility and endpoint once (`CALL_ENDPOINT`:
# `binds_call_endpoint` on submit_job, status, cancel, open_campaign and cancel_campaign; the stop's and the teardown's
# Jobs-mode step; a meter tick outside any call binds itself). `_login` refuses before it sends when the session's
# endpoint is not that one now, and the server refuses again under app.lock where the command is dispatched
# (server._ready_locked) — the step a connect_facility, which holds the lock, cannot slip past. Nothing is sent then,
# and the caller is told (`EndpointChanged`): it writes nothing for the endpoint that went, releases what it reserved,
# and answers busy, reason endpoint_changed. A background task a call starts gets no binding (`detached_context`): it
# behaves as before — a tick it runs binds itself for its own length. Since 2026-12-16 this is the backstop: the
# re-bind guard (below) keeps a re-bind from landing while a bound call is in flight.


@dataclass(frozen=True)
class CallEndpoint:
    """The facility and endpoint a tool call started on (`CALL_ENDPOINT`), the facility's key, and its route
    (`route`: an endpoint of the user's own, with a login shape — else a facility endpoint), for the words. `entry`:
    taken at a server tool entry (`counts_call(binds=True)`), before the call's prologue."""
    facility: Any
    endpoint: str | None
    name: str
    route: bool = True
    entry: bool = False


CALL_ENDPOINT: contextvars.ContextVar[CallEndpoint | None] = contextvars.ContextVar("hpcb_call_endpoint",
                                                                                     default=None)
# The notice of a dispatch the server refused under app.lock because the session's endpoint is not the call's.
NOT_SENT = "not sent: the session's endpoint is not the one this call started on"


@contextlib.contextmanager
def bound_call(app: AppCtx, *, facility: Any = None, endpoint: str | None = None, name: str | None = None,
               given: bool = False, tool: str | None = None, entry: bool = False,
               retake: bool = False) -> Iterator[CallEndpoint]:
    """`CALL_ENDPOINT` for what runs inside: the facility and endpoint bound now — or the ones `given` (a stop's or a
    teardown's, snapshotted when it started, with its facility's `name`) — unless an outer entry of this call set it
    already (that one stands: a nested entry never re-binds to what is bound now). The one exception (`retake`, a jobs
    or pool tool's entry): a binding taken at the server's tool entry (`entry`) that only an env repair has outdated
    since — the same facility and route, a new endpoint id, during the call's prologue — is taken again here, as the
    call's own entry would have taken it (round 3 of #380, D). A tool's own entry names its `tool`: it is then a call
    in flight for the re-bind guard (`counts_in_flight`), and raises CallInFlight before anything is bound while a
    re-bind is under way or waiting."""
    held = CALL_ENDPOINT.get()
    if held is not None and not (retake and held.entry and (moved := call_changed(app)) is not None
                                 and moved.same_facility):
        yield held
        return
    call = CallEndpoint(facility if given else app.facility, endpoint if given else app.state.endpoint_id,
                        name if given and name is not None else facility_key(app),
                        facility_caps(app).personal_route, entry)
    with counts_in_flight(app, tool, call.name, call.endpoint):
        mark = CALL_ENDPOINT.set(call)
        try:
            yield call
        finally:
            CALL_ENDPOINT.reset(mark)


# ---- the re-bind guard: no re-bind while a bound call is in flight, no bound call while a re-bind is -----------------
# connect_facility and teardown_endpoint re-bind the session (connect._rebind, warmth._drop_all_shapes). While any
# counted tool call is in flight they answer busy, reason call_in_flight, and change nothing; while one of them is under
# way — or waiting, refused for a call in flight (`AppCtx.rebind_waiting`, at most REBIND_WAIT_S after its last try) —
# a counted call that starts answers the same, before it sends anything. Counted: submit_job, open_campaign and a stop
# for their whole call (`counts_call`, at the server's tool entry), and the bound entries of status, cancel and a
# block's admission (`bound_call(tool=…)`). A try-lock between the two kinds, each shutting the other out: the check and
# the entry are one synchronous step on the event loop (no await between them), so no call can start between a
# re-bind's check and its re-bind; and nobody ever waits — each side answers busy at once — so nothing holds app.lock
# across a wait and nothing can deadlock. Two re-binds keep the ordering they had under app.lock (a connect queued
# behind another resolves again; a connect during a teardown's ops is refused; two teardowns share one task). Not
# counted: a nested entry of a call already counted, the re-bind tool's own call, and background tasks
# (`detached_context`: batch, campaign and swarm loops, the teardown's own ops — one past its call's wait clears the
# endpoint after the guard is released) — unbound and long-lived, they would block a connect for good; their sends keep
# the binding. The binding (`CALL_ENDPOINT`) stays as the backstop: an entry older than IN_FLIGHT_MAX_S is presumed
# stuck and blocks nothing more (a re-bind at app.lock: REBIND_AT_LOCK_MAX_S, `rebind_lock`), and a call
# that outlives it is refused its later sends as before.


@dataclass(frozen=True)
class InFlight:
    """A tool call in flight (`AppCtx.calls_in_flight`): its tool, the facility and endpoint it is on, when it started
    — the words of a busy answer, never the call's arguments. A re-bind's (`rebind`) also names where it is taking the
    session (`target`: the facility connect_facility was asked for; "" for a teardown), whether it is at app.lock
    (`at_lock`: waiting for it — kept, unbounded — or holding it since `lock_since`, its bring-up: bounded by
    REBIND_AT_LOCK_MAX_S from then, not IN_FLIGHT_MAX_S), and whether it is only waiting (`waiting`: refused for a call
    in flight, it holds new calls off for REBIND_WAIT_S)."""
    tool: str
    name: str
    endpoint: str | None
    started: float   # time.monotonic()
    rebind: bool = False
    target: str | None = None
    at_lock: bool = False
    lock_since: float | None = None
    waiting: bool = False


# The longest a tool call legitimately runs: the ~300 s every hpc-bridge call is built to end within (a client's tool
# window), plus one full sync-wait for a command sent at its very end. An entry older than this is presumed stuck (a
# hung call no client cancel reached): it no longer blocks, so a stuck call can never wedge the session.
IN_FLIGHT_MAX_S = 300.0 + SYNC_WAIT_S
# A re-bind holding app.lock for its bring-up (`rebind_lock`) blocks at most this long, counted from when it took the
# lock: a first SSH bootstrap's four steps of up to 900 s each (the endpoint venv's build, endpoint_venv._BUILD_S; the
# working venv's check, the start and the endpoint id, facility/remote._BOOTSTRAP_SSH_S), plus the 300 s a tool call is
# built to run. While it only WAITS for the lock it is kept, unbounded: whoever holds the lock bounds that wait, and no
# call could send before the lock is free anyway — so it wedges nothing the lock does not (round 3 of #380, E: the
# bound had counted from the re-bind's start, its login gate and that wait included).
REBIND_AT_LOCK_MAX_S = 4 * 900.0 + 300.0
# How long a re-bind refused for a call in flight holds NEW counted calls off (`AppCtx.rebind_waiting`), from its last
# try: overlapping calls of several agents can no longer keep it out for ever, and the calls already running finish.
REBIND_WAIT_S = 60.0

# The calls that only reduce spend: never held off by a re-bind that is only waiting (it may never happen), only by
# one under way (review round 2 of #380, F1).
SPEND_DOWN = frozenset({"stop_endpoint", "cancel"})

# This context's re-bind (connect_facility, teardown_endpoint): its own calls neither count nor wait for it.
REBINDING: contextvars.ContextVar[object | None] = contextvars.ContextVar("hpcb_rebinding", default=None)
# This tool call's own entry in the guard: a nested entry of the same call never counts again.
COUNTED: contextvars.ContextVar[object | None] = contextvars.ContextVar("hpcb_counted", default=None)

# The reason of a busy answer the re-bind guard gave (`CallInFlight`, `rebind_guard`).
CALL_IN_FLIGHT = "call_in_flight"


def _until(c: InFlight) -> float | None:
    """When `c` stops blocking at the latest (monotonic), or None while a re-bind waits for app.lock (unbounded)."""
    if c.at_lock:
        return None if c.lock_since is None else c.lock_since + REBIND_AT_LOCK_MAX_S
    return c.started + (REBIND_WAIT_S if c.waiting else IN_FLIGHT_MAX_S)


def _still_blocks(c: InFlight, now: float) -> bool:
    until = _until(c)
    return until is None or now < until


def in_flight_words(c: InFlight, tool: str | None = None) -> str:
    """A busy answer's words: which call is in the way, on what, since when and until when at the latest; for a call
    (`tool`) held off by a re-bind, where the re-bind is taking the session — and that a call for the facility it leaves
    is not repeated where it lands without a look: the user's yes was for the first. A stop held off by a teardown is
    told to call again: there is nothing left to stop once it has run."""
    from .display import ago

    now = time.monotonic()
    on = f"{c.name} (endpoint {c.endpoint})" if c.endpoint else c.name
    latest = _until(c)
    until = (f"while it waits for the session's lock, then for at most {ago(REBIND_AT_LOCK_MAX_S)} of its bring-up"
             if latest is None else f"for at most {ago(latest - now)} more")
    if not c.rebind:
        return (f"a call on {on} is still running ({c.tool}, started {ago(now - c.started)} ago; it blocks {until}): "
                "call again when it ends")
    if c.target == "":
        move = f"a teardown_endpoint of {on}"
    elif c.target is not None and c.target != c.name:
        move = f"a connect_facility to {c.target}, moving the session from {on},"
    else:
        move = f"a connect_facility to {c.target or c.name}, renewing the session's binding ({on}),"
    state = (f"is waiting for the calls in flight to end (asked {ago(now - c.started)} ago; it holds new calls {until})"
             if c.waiting else f"is under way (started {ago(now - c.started)} ago; it blocks {until})")
    if c.target == "" and tool == "stop_endpoint":
        return (f"{move} {state} — nothing was sent. Once it has run, call stop_endpoint again: with the endpoint torn "
                "down it answers down")
    then = (f"this call needs connect_facility to {c.name} first" if c.target == "" else
            "check which facility the session is bound to before repeating this call")
    return (f"{move} {state} — nothing was sent. Once it has run, {then}: it was for {c.name}, and so was any yes the "
            "user gave for it")


class CallInFlight(Exception):
    """A counted tool call refused at its entry: another call's re-bind is under way or waiting (`InFlight`, its
    words). Nothing was sent or written."""

    def __init__(self, other: InFlight, tool: str | None = None) -> None:
        self.other = other
        super().__init__(in_flight_words(other, tool))


def _blocking(app: AppCtx, *, rebind: bool, waiting: bool = True) -> InFlight | None:
    """What keeps a call of the other kind out: for a counted call (`rebind`), the oldest re-bind under way, else the
    re-bind waiting (unless `waiting` is False: a call that only reduces spend); for a re-bind, the oldest counted call
    — each not yet past its bound."""
    now = time.monotonic()
    live = [c for c in app.calls_in_flight.values() if c.rebind == rebind and _still_blocks(c, now)]
    if not live and rebind and waiting and (w := app.rebind_waiting) is not None and _still_blocks(w, now):
        return cast("InFlight", w)
    return min(live, key=lambda c: c.started, default=None)


def _uncounted() -> bool:
    """A nested entry of a call already counted, a background task (`detached_context`) or the re-bind tool's own
    call: neither counts nor is refused."""
    return COUNTED.get() is not None or SSH_RIDES.get() is DETACHED or REBINDING.get() is not None


@contextlib.contextmanager
def counts_in_flight(app: AppCtx, tool: str | None, name: str, endpoint: str | None) -> Iterator[None]:
    """A counted tool call's entry in the re-bind guard (`tool`: its name; None — a meter tick binding itself, a step of
    a re-bind's own call — counts nothing): CallInFlight while a re-bind is under way or waiting, else counted in
    flight until it leaves."""
    if tool is None or _uncounted():
        yield
        return
    if (other := _blocking(app, rebind=True, waiting=tool not in SPEND_DOWN)) is not None:
        raise CallInFlight(other, tool)
    key = object()
    app.calls_in_flight[key] = InFlight(tool, name, endpoint, time.monotonic())
    mark = COUNTED.set(key)
    try:
        yield
    finally:
        app.calls_in_flight.pop(key, None)
        COUNTED.reset(mark)


def counts_call(tool: str, waiting: Callable[..., Any], *, binds: bool = False) -> Callable[[Any], Any]:
    """A server tool entry counted in flight for its WHOLE call (`counts_in_flight`), its prologue included — the
    bootstrap and the earlier-blocks read before submit_job's or open_campaign's bound entry, a stop's question.
    Refused at its entry while a re-bind is under way or waiting, it answers `waiting(exc, app, *args, **kwargs)`.
    `binds`: with an endpoint bound at its entry, the call is bound to it from there (`bound_call`), so the backstop
    covers the prologue's sends too (review round 2 of #380, F2); with none yet, its prologue brings one up and its
    bound entry binds as before."""
    def deco(fn: Any) -> Any:
        @functools.wraps(fn)
        async def wrapped(app: AppCtx, *args: Any, **kwargs: Any) -> Any:
            try:
                with counts_in_flight(app, tool, facility_key(app), app.state.endpoint_id):
                    if binds and app.state.endpoint_id is not None:
                        with bound_call(app, entry=True):
                            return await fn(app, *args, **kwargs)
                    return await fn(app, *args, **kwargs)
            except CallInFlight as exc:   # raised only at the entry: nothing of the call ran
                return waiting(exc, app, *args, **kwargs)
        return wrapped
    return deco


@contextlib.contextmanager
def rebind_guard(app: AppCtx, tool: str, target: str) -> Iterator[InFlight | None]:
    """connect_facility's and teardown_endpoint's entry (`target`: where it takes the session — the facility asked for,
    "" for a teardown): the counted call in flight that makes it busy (it then changes nothing; the caller holds new
    calls off, `hold_new_calls`, only when it would re-bind), or None — and from that same step to its end, the re-bind
    is in flight: a counted call that starts meanwhile is refused (`counts_in_flight`). Another re-bind is not: theirs
    is app.lock's ordering, as before."""
    if REBINDING.get() is not None:   # inside a re-bind's own call already
        yield None
        return
    now = time.monotonic()
    if (other := _blocking(app, rebind=False)) is not None:
        yield other
        return
    app.rebind_waiting = None   # going ahead: under way now, it holds new calls off itself
    key = object()
    app.calls_in_flight[key] = InFlight(tool, facility_key(app), app.state.endpoint_id, now, rebind=True,
                                        target=target)
    mark = REBINDING.set(key)
    try:
        yield None
    finally:
        app.calls_in_flight.pop(key, None)
        REBINDING.reset(mark)


def hold_new_calls(app: AppCtx, tool: str, target: str) -> None:
    """A re-bind refused for a call in flight, that would re-bind once it runs: NEW counted calls are held off for
    REBIND_WAIT_S (`AppCtx.rebind_waiting`), so overlapping calls cannot keep it out — never a stop or a cancel
    (`SPEND_DOWN`). A connect that would only answer a question or a refusal holds nothing off (round 2, F1)."""
    app.rebind_waiting = InFlight(tool, facility_key(app), app.state.endpoint_id, time.monotonic(), rebind=True,
                                  target=target, waiting=True)


@contextlib.asynccontextmanager
async def rebind_lock(app: AppCtx) -> AsyncIterator[None]:
    """app.lock, taken for a re-bind (connect's re-bind and bring-up). Its entry is marked before it waits for the lock
    — kept while it waits, behind a long uncounted holder such as run_shell's bootstrap (round 2, F2) — and bounded by
    REBIND_AT_LOCK_MAX_S from the moment it holds it (round 3, E), not IN_FLIGHT_MAX_S: no call could send meanwhile
    anyway. Outside a re-bind's own call it is app.lock alone."""
    key = REBINDING.get()

    def mark(**kw: Any) -> None:
        if key is not None and key in app.calls_in_flight:
            app.calls_in_flight[key] = replace(app.calls_in_flight[key], **kw)

    mark(at_lock=True, lock_since=None)
    try:
        async with app.lock:
            mark(lock_since=time.monotonic())
            yield
    finally:
        mark(at_lock=False, lock_since=None)


def endpoint_changed_words(app: AppCtx, was: CallEndpoint | None, *, done: str = "nothing was sent") -> str:
    """Why a call sent nothing: ENDPOINT_CHANGED, then what changed (review round 2, item 4) — the facility (the user's
    yes was for the one the call started on: never repeated on the next without asking them), its endpoint torn down,
    or only the endpoint's id on the same facility (a rebuild or repair: the same call again is the same request)."""
    if was is None:
        return f"{ENDPOINT_CHANGED}: {done}"
    now = facility_key(app)
    if app.state.endpoint_id is None:
        return (f"{ENDPOINT_CHANGED}: this call was for {was.name}, whose endpoint was torn down — {done}; "
                f"connect_facility to {was.name} first")
    if now != was.name:
        return (f"{ENDPOINT_CHANGED}: this call was for {was.name}, and the session is now bound to {now} — {done}. "
                f"Do not repeat it on {now} without asking the user: their yes was for {was.name}")
    # the other route (a facility endpoint / an endpoint of the user's own)
    if facility_caps(app).personal_route != was.route:
        return (f"{ENDPOINT_CHANGED}: this call was for {was.name}'s endpoint {was.endpoint}, and the session is now "
                f"bound to its other route (endpoint {app.state.endpoint_id}) — {done}. Do not repeat it there without "
                "asking the user: their yes was for the endpoint the call started on")
    return f"{ENDPOINT_CHANGED}: {was.name}'s endpoint was rebuilt or repaired — {done}"


class EndpointChanged(JobRefusal):
    """A command of a tool call's that was NOT sent: the session's endpoint is not the one the call started on
    (`CALL_ENDPOINT`). The text says what changed (`endpoint_changed_words`); `same_facility`: only the endpoint's id
    did, on the same facility key and route (an env repair's or a re-provision's new id) — the same call again is the
    same request. The other route is never that (review rounds 5–6)."""

    def __init__(self, app: AppCtx, was: CallEndpoint | None) -> None:
        self.same_facility = (was is not None and app.state.endpoint_id is not None
                              and facility_key(app) == was.name and facility_caps(app).personal_route == was.route)
        super().__init__(endpoint_changed_words(app, was))


def call_changed(app: AppCtx) -> EndpointChanged | None:
    """The refusal for this call when the session's endpoint is no longer the one it started on, else None (also
    outside a bound call)."""
    was = CALL_ENDPOINT.get()
    return EndpointChanged(app, was) if was is not None and _rebound(app, was.facility, was.endpoint) else None


def binds_call_endpoint(busy: Callable[..., Any], *, tool: str, waiting: Callable[..., Any]) -> Callable[[Any], Any]:
    """A jobs or pool tool's entry: its sends are bound to the endpoint it started on (`bound_call`), and a refusal no
    nearer caller answered (`EndpointChanged`) is its answer — `busy(exc, app, *args, **kwargs)`, in its own model. It
    is a call in flight of `tool` for the re-bind guard; refused at its entry while a re-bind is under way, it answers
    `waiting(exc, app, *args, **kwargs)` (CallInFlight: nothing of it ran)."""
    def deco(fn: Any) -> Any:
        @functools.wraps(fn)
        async def wrapped(app: AppCtx, *args: Any, **kwargs: Any) -> Any:
            try:
                with bound_call(app, tool=tool, retake=True):
                    try:
                        return await fn(app, *args, **kwargs)
                    except EndpointChanged as exc:
                        return busy(exc, app, *args, **kwargs)
            except CallInFlight as exc:   # raised only at the entry: nothing of the call ran
                return waiting(exc, app, *args, **kwargs)
        return wrapped
    return deco


def in_flight_cancel(ident: Any, mode: str, exc: CallInFlight) -> CancelResult:
    """A cancel (of a job, an envelope or a campaign) refused at its entry by the re-bind guard: nothing cancelled."""
    return CancelResult(id=str(ident), status="refused", mode="abort" if mode == "abort" else "drain",
                        notice=f"{ident}: nothing was cancelled — {exc}.")


async def _login(app: AppCtx, cmd: str) -> ShellOutcome:
    """One command on hpc-bridge's login channel — inside a bound call, only on the endpoint the call started on
    (`CALL_ENDPOINT`): refused before it is sent when the session's endpoint changed, and refused again by the server
    under app.lock where it is dispatched. Raises EndpointChanged then: nothing was sent."""
    if batch.login_runner is None:
        raise RuntimeError("no login-shape channel")
    if (refused := call_changed(app)) is not None:
        raise refused
    out = await batch.login_runner(app)(cmd)
    if getattr(out, "_endpoint_changed", False):
        raise call_changed(app) or EndpointChanged(app, CALL_ENDPOINT.get())
    if getattr(out, "_sent_nothing", False) and (refused := call_changed(app)) is not None:
        raise refused
    return out


def _rebound(app: AppCtx, facility: Any, endpoint: str | None) -> bool:
    """The session's endpoint is not `endpoint` now — the one a read or a cancel was for, read first of all: a
    connect_facility to another endpoint, a teardown, an env repair's or a re-provision's new id. A reconnect to the
    same facility, route and endpoint id is the same endpoint (review round 6: every connect builds a new facility
    object, so the object is never compared); `facility` is kept for the callers' snapshot."""
    return app.state.endpoint_id != endpoint


# What a read or a cancel says once the session's endpoint changed under it (`_rebound`): every such answer opens so.
ENDPOINT_CHANGED = "the session's endpoint changed meanwhile (re-bound, torn down or rebuilt)"


def _text(out: Any) -> str:
    return f"{getattr(out, 'stdout', '') or ''}\n{getattr(out, 'stderr_snippet', '') or ''}"


def _can_reach(app: AppCtx) -> bool:
    return facility_caps(app).has_login_channel and app.state.endpoint_id is not None and batch.login_runner is not None


# A scheduler command of hpc-bridge's own that outlived its sync-wait (a slow sacct under load) holds the internal login
# session until it ends, and the next one fails at once as busy (sweep 2026-11-02: the yes of a first job was refused
# for it). submit_job's admission reads wait for it, at most this long each — two such reads in one call, well within
# the ~300 s a tool call may run — and answer `busy` (retryable: nothing submitted, nothing refused) when it still runs.
LOGIN_BUSY_WAIT_S = 30.0
_LOGIN_BUSY_POLL_S = 0.25


async def _login_free(app: AppCtx, wait_s: float) -> str | None:
    """None once no scheduler command of hpc-bridge's own holds the login channel, waiting for one (off the lock) at
    most `wait_s`; else the task id of the one still running."""
    busy = batch.login_busy
    if busy is None:
        return None
    deadline = time.monotonic() + max(0.0, wait_s)
    while (tid := busy(app)) is not None:
        left = deadline - time.monotonic()
        if left <= 0:
            return tid
        await asyncio.sleep(min(_LOGIN_BUSY_POLL_S, left))
    return None


def _busy_words(tid: str, wait_s: float) -> str:
    return (f"hpc-bridge's login channel is still busy after {wait_s:.0f} s: an earlier scheduler command of its own "
            f"(task_id={tid!r}) is still running in its login session")


_USER = '"${USER:-$(id -un)}"'


# ---- the meter's tick ------------------------------------------------------------------------------------------------

@dataclass
class Tick:
    ok: bool
    readings: dict[str, meter.Reading] = field(default_factory=dict)   # job id -> reading
    error: str = ""
    busy: bool = False   # not read because a scheduler command of ours still holds the login channel: transient
    login: str | None = None   # no Globus login works — the words, which say how to sign in (also when an SSH
    # ride read the scheduler: `first_reading` refuses `no_login` on it either way)
    rebound: bool = False   # the session's endpoint changed during it (`_rebound`): nothing more was read, sent or
    # written for the one it began with — a caller about to write or send for that endpoint answers busy instead


# ---- an SSH connection already open: the cancel's qdel/scancel and the meter's read, nothing else --------------------
# Approved by the user (2026-12-15, #367/#368), narrowly: when hpc-bridge's login channel did not run one of these —
# and there is positive evidence it never handed it on (`_sent_nothing`: never twice) — and a shared connection
# (ControlMaster) to the SAME bound facility is ALREADY open (`ssh -O check` on its literal socket), it runs over that
# — mux only: no config, BatchMode, ControlMaster=no, ProxyCommand=false, one bound for the checks and the run — and
# every answer whose reading or cancel went there says so, with what came of it (`SSH_RIDES`). Never a new login, never
# a prompt, never for anything else, never where no answer will say it (a background task: no ride list)
# (facility.remote `SlurmFacility.over_open_master`). The master may be the user's or one hpc-bridge's own SSH left open
# (ControlPersist): they share the path, so the words say "an SSH connection already open".
SSH_FALLBACK_S = 60.0


@dataclass(frozen=True)
class Ride:
    """One command sent over an SSH connection already open: the cancel's or the meter's read (`kind`: "cancel",
    "read"), the host, and what came of it (`outcome`): "done" — its end marker came back; "none" — the connection
    closed before anything ran (rc 255, no output): nothing was sent there; "may" — anything else, a bound that ran out
    included: it may or may not have run (`cause`: why it did not come back)."""
    kind: str
    host: str
    outcome: str
    cause: str = ""


# The rides of the current tool call that its answer must say (`says_ssh_rides`); None outside one — and in a background
# task (`detached_context`), where no answer would say it, so nothing rides (review round 2, S4).
class _Detached:
    """The ride state of a background task (`DETACHED`): not None, so a tool entry it calls in turn never starts a
    fresh ride list (`says_ssh_rides` passes it through), and not a list, so nothing rides (`_over_users_ssh`)."""

    def __repr__(self) -> str:
        return "DETACHED"


DETACHED = _Detached()
SSH_RIDES: contextvars.ContextVar[list[Ride] | _Detached | None] = contextvars.ContextVar("hpcb_ssh_rides",
                                                                                          default=None)


def detached_context() -> contextvars.Context:
    """The context a background task is started in when a tool call starts it (a batch's, a campaign's, a swarm's loop,
    a teardown's ops): the call's own, its ride list replaced by `DETACHED` — what the task reads later is said by no
    answer, so it never rides an SSH connection, not even through a tool entry it calls in turn (review round 2, S4: a
    batch loop's block admission had ridden into a list nobody read; round 3, T1: resetting to None let that entry,
    `_ensure_endpoint_up`, start a fresh list). It carries no call's endpoint (`CALL_ENDPOINT`): a loop outlives the
    call that started it, and its sends go as before — a meter tick it runs binds itself for its own length."""
    ctx = contextvars.copy_context()
    ctx.run(SSH_RIDES.set, DETACHED)
    ctx.run(CALL_ENDPOINT.set, None)
    return ctx


def says_ssh_rides(fn: Any) -> Any:
    """A tool's entry (the outermost such call in a tool call): every scheduler read or cancel that went over an SSH
    connection already open while it ran (`_over_users_ssh` → `SSH_RIDES`) is said in its answer's notice, once — the
    stop's question, a proposal, an admission, a cancel by name and its read after it included (review round 1, E)."""
    @functools.wraps(fn)
    async def wrapped(*args: Any, **kwargs: Any) -> Any:
        if SSH_RIDES.get() is not None:   # an outer entry's list, or a background task's DETACHED: passed through
            return await fn(*args, **kwargs)
        scope = SSH_RIDES.set([])
        try:
            out = await fn(*args, **kwargs)
            got = SSH_RIDES.get()
            rides = list(got) if isinstance(got, list) else []
        finally:
            SSH_RIDES.reset(scope)
        return with_ssh_rides(out, rides)
    return wrapped


def ride_words(r: Ride) -> str:
    """One ride, said with what came of it — never "was sent" beside "did not come back" (review round 2, S5)."""
    where = f"an SSH connection already open to {r.host}"
    if r.outcome == "done":
        what = "The cancel was sent" if r.kind == "cancel" else "The scheduler was read"
        return (f"{what} over {where}, as hpc-bridge's login channel did not run it; that connection's idle timer "
                "restarts with it")
    what = "The cancel" if r.kind == "cancel" else "The scheduler's read"
    if r.outcome == "none":
        return f"{what} could not go over {where} ({r.cause}): nothing was sent there"
    tail = "it may or may not have reached the scheduler" if r.kind == "cancel" else "nothing was read"
    return (f"{what} was tried over {where}, as hpc-bridge's login channel did not run it, and did not come back "
            f"({r.cause}): {tail}")


def with_ssh_rides(out: Any, rides: list[Ride]) -> Any:
    """`out` with each ride of `rides` said in its notice (once each; an answer with no notice is returned as it is)."""
    if not rides or not hasattr(out, "notice"):
        return out
    words = " ".join(f"({ride_words(r)}.)" for r in dict.fromkeys(rides))
    out.notice = f"{out.notice} {words}" if out.notice else words
    return out


@dataclass
class ViaSsh:
    """What became of a command an SSH connection already open was asked to run: its output (`text`, stdout then
    stderr), the host, and its `outcome` — a `Ride`'s ("done", "may", "none"), or "refused" (nothing tried: `cause`)."""
    text: str
    host: str
    outcome: str
    cause: str = ""


def _ssh_host(facility: Any) -> str:
    """The name a ride over `facility`'s connection is said with: its target's alias (or host), else "the facility"."""
    t = ssh_of(facility).target
    return str(getattr(t, "ssh_alias", None) or getattr(t, "host", None) or "the facility")


async def _over_users_ssh(app: AppCtx, cmd: str, *, kind: str, start: str, marker: str, facility: Any,
                          endpoint: str | None) -> ViaSsh | None:
    """`cmd` — the cancel's qdel/scancel of our job ids, or the meter's read (`kind`), which hpc-bridge's login channel
    never handed on (`_sent_nothing`) — over an SSH connection already open to the facility it was meant for
    (`facility`, `endpoint`: read by the caller first of all); None when that facility has no SSH, none is open, or no
    answer will say it (no ride list: outside a tool call, or a background task's `DETACHED` — review rounds 2–3, S4,
    T1): nothing was sent. If the session was bound elsewhere meanwhile, nothing is sent and it says so (outcome
    "refused": review round 1, C). Every attempt is recorded with what came of it (`Ride`, review round 2, S2/S5): done
    only when `marker` came back; nothing sent only when ssh failed (rc 255) AND the script's `start` marker — printed
    before any scheduler command — never came back (review round 3, T3: the master can die after the qdel ran); anything
    else — a bound that ran out included — may have run."""
    run = ssh_of(facility).over_open_master
    rides = SSH_RIDES.get()
    if run is None or not isinstance(rides, list):
        return None
    if _rebound(app, facility, endpoint):
        return ViaSsh("", "", "refused", f"{ENDPOINT_CHANGED}: nothing was sent over SSH")
    try:
        got = await run(cmd, timeout=SSH_FALLBACK_S, kept=app.pinned_masters)
    except Exception as exc:  # noqa: BLE001 - its bound ran out, ssh itself failed: said, never raised
        cause = (f"it ran past its {SSH_FALLBACK_S:.0f} s bound" if isinstance(exc, TimeoutError) else
                 " ".join(f"{type(exc).__name__}: {exc}".split())[:200])
        rides.append(Ride(kind, _ssh_host(facility), "may", cause))
        return ViaSsh("", _ssh_host(facility), "may", cause)
    if got is None:
        return None
    host, rc, out, err = got
    text = f"{out or ''}\n{err or ''}"
    said = " ".join((err or "").split())[-200:]
    if marker in text:
        outcome, cause = "done", ""
    elif rc == 255 and start not in text:   # ssh failed before the script's first line came back: nothing ran
        outcome, cause = "none", said or "the connection closed before anything ran"
    else:
        outcome, cause = "may", f"exit {rc}" + (f": {said}" if said else "")
    rides.append(Ride(kind, host, outcome, cause))
    return ViaSsh(text, host, outcome, cause)


# The cancel's script's first line, printed before any scheduler command (`_scancel`, `_over_users_ssh`'s `start`).
CANCEL_BEGIN = "HPCB_CANCEL_BEGIN"


def _read_start(sched: str) -> str:
    """The meter's read's first line, printed before any scheduler command: QSTAT_MARK / SACCT_MARK (`_over_users_ssh`'s
    `start`)."""
    return adapter_for(sched).meter_mark


def _refused_ride(ssh: ViaSsh | None) -> str:
    """A ride refused before anything was tried (a re-bind), said beside the login channel's own words; "" else (a
    ride that was tried is said by the answer itself: `SSH_RIDES`)."""
    return f"; {ssh.cause}" if ssh is not None and ssh.outcome == "refused" else ""


def _state_of(r: meter.Reading, row: dict[str, Any]) -> str:
    if r.source in ("missing", "squeue"):   # not read: the ledger's state stands
        return str(row.get("state"))
    if r.state in ("RUNNING", "COMPLETING"):
        return "running"
    if r.state == "PENDING":
        return "held" if row.get("state") == "held" and "held" in (r.reason or "").lower() else "queued"
    if r.live:   # ended in the accounting, still listed by the scheduler (a cancelled array on its way out): it bills
        return "running"
    if r.state == "COMPLETED":
        return "done" if (r.exit_code or 0) == 0 else "failed"
    if r.state == "CANCELLED":
        return "cancelled"
    if r.state in meter._ENDED:
        return "failed"
    return str(row.get("state"))


def record_reading(led: Ledger, j: dict[str, Any], r: meter.Reading, now: float, *,
                   sent: float | None = None) -> bool:
    """One meter reading of ledger job `j` written to its row (and to `j`): what it charged and can still charge, its
    state, its exit code once it ended with one. False when nothing is written: an ended job the accounting does not
    list now keeps what it was last read at. Every job row is metered by this one rule (a swarm's too). It also keeps
    what the walltime bound counts from (`ran_out_at`): when ANY reading — squeue's too — last saw the job running
    (`live_seen_at`), and the scheduler's own time limit as last read (`limit_s`).

    The reading is recorded on the row as it stands NOW, never on the caller's older copy of it (review round 1 of
    #398: a tick's rows, taken before its read went out, wrote a job a cancel had ended meanwhile back `running` —
    and where the scheduler keeps no history, no later reading lists it to correct that). `sent`: when the reading's
    read went out — a job whose end was recorded since (`ended_at` from then on: another call's cancel, another
    server's) is newer than anything the reading says of it, so it is left as it is. A job that ended before the read
    went out and that the read lists live is running again, as the scheduler's later word (#393)."""
    if (cur := led.job(j["id"])) is not None:
        j.update(cur)
    if sent is not None and j.get("state") not in JOB_LIVE and float(j.get("ended_at") or 0.0) >= sent:
        return False
    # one the walltime bound ended (`end_ran_out`) that squeue lists live again: its scheduler's word wins — running
    # only while squeue says it runs (review round 1, P3: a requeued job listed PENDING had read phase running)
    revived = r.source == "squeue" and r.live and j.get("meter_source") == RAN_OUT
    if r.source in ("missing", "squeue") and j.get("state") not in JOB_LIVE and not revived:
        return False
    word = (str(r.state or "").split() or [""])[0]
    state = ("queued" if word == "PENDING" else "running") if revived else _state_of(r, j)
    upd = {"charged": r.charged, "committed": r.committed, "meter_source": r.source, "sched_state": r.state,
           "state": state, "reason": r.reason}
    if r.source not in ("missing", "squeue"):   # read: its exit code only once it ended with one (None until)
        # its tasks by state, as last READ: an unread tick counts none, and its clock (D4) runs on the tasks last read
        # running (`meter._clock`), so it never overwrites them with none
        upd["array_counts"] = json.dumps(r.counts)
        upd["exit_code"] = r.exit_code
        # when the meter last READ it: a reading that did not list it (a failed one makes every job `missing`) never
        # moves it, so a stale view says its true age (`_last_read`, #368)
        upd["metered_at"] = now
        upd["revived_at"] = None   # the accounting read it: the bound may count from this reading again
    if r.limit_s is not None:
        upd["limit_s"] = r.limit_s
    if r.source not in ("missing", "squeue"):
        # read: when its current run started (this machine's clock: the reading's own time less how long the scheduler
        # says it has run) and what the reading charged of it — meter.billed's clock counts from there; neither when
        # it was not read running (ended, or on its way out), so no clock pairs an old start with a newer charge
        known = r.ran_s is not None and r.counted_s is not None
        upd["run_started_at"] = now - float(r.ran_s or 0.0) if known else None
        upd["run_counted_s"] = r.counted_s if known else None
    if r.source != "missing" and word in ("RUNNING", "COMPLETING"):
        upd["live_seen_at"] = now   # seen running, by whichever reading: the bound counts from the latest (r1, P1b)
    if revived:   # the bound was wrong for this job: never again until the accounting reads it (r1, P1)
        upd["revived_at"] = now
    # every live → ended stamps the end anew, and a job read live again is not ended, whatever had ended it: `sent`
    # compares the LATEST end (review round 2 of #398, C2: a rerun job kept its first end's time, and a later cancel's
    # end, recorded with it, was then reopened by a reading older than that cancel)
    if state not in JOB_LIVE and (j.get("state") in JOB_LIVE or not j.get("ended_at")):
        upd["ended_at"] = now
    elif state in JOB_LIVE and j.get("ended_at"):
        upd["ended_at"] = None
    led.update_job(j["id"], **upd)
    j.update(upd)
    return True


# A job seen running cannot still run once one time limit has passed since it was last seen so (it had started by
# then), plus the scheduler's kill grace — the rule a block's record closes by (`earlier.WALLTIME_GRACE_S`). No
# scheduler read is needed: Crux jobs last read RUNNING on 11 December still read RUNNING, "up to 8–33 node-hours more",
# on the 16th (#368). It counts from the LATEST sighting by any reading (`live_seen_at`, squeue's too, or `metered_at`)
# and the larger of the walltime asked and the scheduler's own limit as last read (`limit_s`: an extension); a job
# squeue listed live after the bound had ended it (`revived_at`) is never bound again until the accounting reads it
# (review round 1, P1/P1b). Only a job hpc-bridge submitted, of one task: an array's tasks may start later, and an
# adopted job's walltime may be its envelope's horizon. A job that may RERUN under the same id — one whose script did
# not ask `--no-requeue` / `-r n` (`no_requeue`: Slurm's JobRequeue and PBS's Rerunable default to a rerun on a node
# failure or a preemption) — is never ended on the bound: it is said past its walltime, unconfirmed, and stays live
# and counted, so a stop still asks for it and offers its cancel (round 1: a stop never says down on an inference
# that may be wrong). A suspension (its walltime clock stops) or a site's OverTimeLimit past the grace would run past
# the bound: logged (vault `Modules/jobs.md`, Follow-ups).
# The maintainer's decision of 2026-12-17 (catch up on connect, #398): a job an OK reading whose LIVE listing answered
# (squeue on Slurm; qstat's own on PBS — never a failed or cut one) does not list at all, past this same bound, has
# ended (unconfirmed) whatever its requeue setting, an adopted job with a time limit of its own too: a requeued or
# rerun job is in the live listing, queued or running, so its absence there means it is not billing now — past PBS's
# job history nothing else would ever say so. Its hold stays as last read (its worst case), and a later reading that
# lists it live revives it (`record_reading`).
RAN_OUT = "walltime"   # its `meter_source` once ended so
RAN_OUT_GRACE_S = earlier.WALLTIME_GRACE_S
RAN_OUT_REASON = ("its walltime ran out since it was last seen running: it has ended (unconfirmed — the scheduler has "
                  "not listed it since)")
# …and the reason of one the live listing lists no more (the decision above)
GONE_REASON = ("its walltime ran out since it was last seen running, and the scheduler lists it neither queued nor "
               "running: it has ended (unconfirmed — its accounting lists it no more)")
# …and the reason a job that may rerun is given instead (never ended on the bound)
PAST_WALLTIME = "past its walltime, unconfirmed"
# A compute block's reservation a stop left to the meter (`close_admission`) is ended (unconfirmed), its hold kept as
# last read — a later reading that lists it revives it (`record_reading`) — on the first of (review of #426, G1: on a
# PBS server with no job history, one read queued and then released was `missing` on every reading for ever, and kept
# its envelope `draining`):
# - its envelope admitting no more, an OK reading whose live listing answered lists it no more while it was last read
#   queued: neither queued nor running, so it bills nothing now (`end_unlisted_blocks`; one last read running waits for
#   the walltime bound, `ran_out_at`, as a job does);
# - its stop's time plus its walltime and the grace (`released_by`), read or not: a block the stop released cannot run
#   past it, so nothing is held for ever.
RELEASED = "released"   # its `meter_source` once ended so
RELEASED_GONE_REASON = ("its block was released, and the scheduler lists its job neither queued nor running: it has "
                        "ended (unconfirmed — its accounting lists it no more)")
RELEASED_PAST_REASON = ("its block was released a walltime and more ago: it has ended (unconfirmed — no reading has "
                        "listed it since)")


def ran_out_at(j: dict[str, Any], *, unlisted: bool = False) -> float | None:
    """When ledger job `j`, last seen running, has certainly stopped running (RAN_OUT's rule), or None: no such bound
    — not seen running (queued, held or suspended: it may start or resume any time), revived by squeue since the
    accounting last read it, an array, an adopted job, no sighting or time limit known. `unlisted`: an OK reading whose
    live listing answered does not list it — then an adopted job with a time limit of its own (`unheld`, or the
    scheduler's `limit_s`) has the bound too, and a revive no longer stands in the way: that listing is the newer word
    (the maintainer's decision of 2026-12-17)."""
    source = j.get("source") or "submit_job"
    # a job hpc-bridge submitted — submit_job's, or a compute block's whose job its reservation is metered by (`ticked`)
    own = ("submit_job", "pool_block")
    if (j.get("state") != "running" or source not in ((*own, "adopt") if unlisted else own)
            or not j.get("native_id") or int(j.get("tasks") or 1) > 1 or j.get("array_spec")
            or (j.get("revived_at") is not None and not unlisted) or (j.get("meter_source") or "none") == "none"
            or (str(j.get("sched_state") or "").split() or [""])[0] not in ("RUNNING", "COMPLETING")):
        return None
    seen = max(float(j.get("metered_at") or 0.0), float(j.get("live_seen_at") or 0.0))
    # an adopted job's walltime_s is its envelope's horizon when it has no time limit of its own (`_adopt_row`)
    asked = float(j.get("walltime_s") or 0.0) if source in own or j.get("unheld") else 0.0
    limit = max(asked, float(j.get("limit_s") or 0.0))
    if seen <= 0 or limit <= 0:
        return None
    return seen + limit + RAN_OUT_GRACE_S


def _seen_at(j: dict[str, Any]) -> float | None:
    """When a reading last saw job `j` running (or last read it): what the walltime bound counts from."""
    seen = max(float(j.get("metered_at") or 0.0), float(j.get("live_seen_at") or 0.0))
    return seen or None


def past_words(j: dict[str, Any]) -> str:
    """The reason of a job past its bound that may rerun (`end_ran_out`): "past its walltime, unconfirmed: not read
    since 2026-12-11T10:00:00Z"."""
    return f"{PAST_WALLTIME}: not read since {iso_utc(_seen_at(j)) or 'it was submitted'}"


def is_past(j: dict[str, Any] | JobInfo) -> bool:
    """Is this live job one `end_ran_out` said past its walltime (it may rerun, so it was not ended)?"""
    reason = j.get("reason") if isinstance(j, dict) else j.reason
    return str(reason or "").startswith(PAST_WALLTIME)


def end_ran_out(led: Ledger, rows: list[dict[str, Any]], now: float, *, unlisted: set[str] | None = None) -> None:
    """Each job of `rows` past `ran_out_at` (#368). One whose script asked no requeue (`no_requeue`) is ended
    (unconfirmed) — state `ended`, `sched_state` ENDED, no exit code, `meter_source` RAN_OUT: nothing more can bill, so
    a stop does not count it, and its status never says "more". One that may rerun is only said past its walltime
    (`past_words`, its reason): still live and counted, so a stop asks for it, offers its cancel and is never `down`
    on it — unless it is in `unlisted` (the tick's: the ids an OK reading whose live listing answered does not list),
    which ends it as above, an adopted job with a time limit too (GONE_REASON; the maintainer's decision of
    2026-12-17). Either keeps its hold as last read (what it charged plus what it could still bill: its full walltime),
    never less, until a reading that lists it settles it (`record_reading`: what it ran, or running again)."""
    ended: set[str] = set()
    for j in rows:
        rb = released_by(j)
        if rb is not None and now > rb and j.get("state") in JOB_LIVE:   # a released block's: never held for ever
            _end_block(led, j, now, RELEASED_PAST_REASON)
            ended.add(str(j["envelope_id"]))
            continue
        gone = unlisted is not None and j["id"] in unlisted
        by = ran_out_at(j, unlisted=gone)
        if by is None or now <= by:
            continue
        if j.get("no_requeue") or gone:
            upd: dict[str, Any] = {"state": "ended", "sched_state": "ENDED", "meter_source": RAN_OUT,
                                   "ended_at": now, "exit_code": None,
                                   "reason": GONE_REASON if gone else RAN_OUT_REASON}
        elif j.get("reason") != (words := past_words(j)):
            upd = {"reason": words}
        else:
            continue
        led.update_job(j["id"], **upd)
        j.update(upd)
    close_settled(led, ended, now)


def released_by(j: dict[str, Any]) -> float | None:
    """When a compute block's reservation a stop left to the meter has certainly stopped billing (RELEASED): its stop's
    time (`released_at`, `close_admission`) plus its walltime — the larger of the one asked and the scheduler's own
    limit as last read — and the kill grace; None for any other row."""
    at = j.get("released_at")
    if j.get("source") != "pool_block" or at is None:
        return None
    return float(at) + max(float(j.get("walltime_s") or 0.0), float(j.get("limit_s") or 0.0)) + RAN_OUT_GRACE_S


def _end_block(led: Ledger, j: dict[str, Any], now: float, why: str) -> None:
    """Block reservation `j` ended (unconfirmed, RELEASED), its hold kept as last read — a row nothing ever read keeps
    its worst case — so its envelope closes; a later reading that lists it is written over it (`record_reading`)."""
    upd: dict[str, Any] = {"state": "ended", "sched_state": "ENDED", "meter_source": RELEASED, "ended_at": now,
                           "exit_code": None, "reason": why}
    charged = float(j.get("charged") or 0.0)
    upd["committed"] = max(0.0, job_hold(j) - charged)   # the hold as it stands (a `none` row's is its worst case)
    led.update_job(j["id"], **upd)
    j.update(upd)


def end_unlisted_blocks(led: Ledger, rows: list[dict[str, Any]], unlisted: set[str], now: float) -> None:
    """The compute block reservations of `rows` (their envelopes admit no more) last read queued that an OK reading
    whose live listing answered lists no more (`unlisted`): ended (unconfirmed, RELEASED_GONE_REASON), their hold kept
    as last read — neither queued nor running, they bill nothing now; whether one ran between two readings its hold,
    still its worst case, covers (review of #426, G1)."""
    ended: set[str] = set()
    for j in rows:
        if (j.get("source") == "pool_block" and j["id"] in unlisted and j.get("native_id")
                and j.get("state") in ("queued", "held", "reserved")):
            _end_block(led, j, now, RELEASED_GONE_REASON)
            ended.add(str(j["envelope_id"]))
    close_settled(led, ended, now)


def close_settled(led: Ledger, envelope_ids: set[str], now: float) -> None:
    """Each `draining` envelope of `envelope_ids` with nothing left that keeps it open (`keeps_open`) is closed — the
    tick's own rule, applied where a block reservation was ended outside a tick of its envelope (`billing_jobs`, a
    status), so an envelope never stays `draining` for want of a reading of it."""
    for eid in envelope_ids:
        e = led.envelope(eid)
        if e is not None and e["state"] == "draining" and not any(keeps_open(j) for j in led.jobs(envelope_id=eid)):
            led.update_envelope(eid, state="closed", closed_at=now)


def drop_block_reservation(app: AppCtx, rid: str, why: str) -> None:
    """A block reservation (`pool_block`) whose confirmation was not recorded, so no block stands behind it: refused,
    `why` said, so its envelope holds no worst case for a block never asked for (server._ensure_up_pass: the
    confirmation met no stored Globus login; a pass made again reserves once more)."""
    try:
        _ledger(app).update_job(rid, state="refused", reason=why)
    except LedgerError:
        pass


def _link_block(app: AppCtx, led: Ledger, jobs: list[dict[str, Any]]) -> None:
    """A confirmed block's reservation stands for ONE block, the one it was made for (`Block.reservation`, bound by
    the confirmation that made it): that block's own scheduler job, once known, is linked to it (it is the reservation,
    not an unledgered job); every other parsl pilot still counts (review B1). Known means a worker answered on it
    (`block.job`) — or, while it starts, the pilot a probe TOLD by its user endpoint (`pilots.exact`: one started for
    this block request, so on the reservation's terms). A pilot the probe only guessed (the endpoint's newest live one,
    where it cannot tell them apart) is never linked: it may be a bigger block of an earlier request, whose charges a
    reservation of this block's worst case would hide (review round 2, B1). A link is never moved, and a reservation
    never stands for a later block — a reap, a rejection or a switch starts a fresh Block (review round 3: a closed
    envelope's reservation was moved onto a later block, which then counted nowhere). So a block confirmed inside the
    envelope is counted once once a probe names its pilot by its user endpoint, or a worker answers on it; before that
    — or when a worker answers on another job of its request than the probe named — it may be counted twice (the
    reservation, and its job as a row): an overstatement, never an understatement (review round 1, S3)."""
    rt = app.shapes.get("compute")
    if rt is None or rt.block.reservation is None:
        return
    named = rt.pilots.subject if rt.spend_confirmed and rt.pilots is not None and rt.pilots.exact else None
    bj = str(rt.block.job or named or "")
    if not bj or not NATIVE_ID.fullmatch(bj) or any(_base(j.get("native_id")) == _base(bj) for j in jobs
                                               if j.get("native_id")):
        return
    take = next((j for j in jobs if j["id"] == rt.block.reservation and j.get("source") == "pool_block"
                 and j.get("state") in JOB_LIVE and not j.get("native_id")), None)
    if take is not None:
        led.update_job(take["id"], native_id=bj)
        take["native_id"] = bj


def _ended_blocks(jobs: list[dict[str, Any]], envs: list[dict[str, Any]], now: float) -> dict[str, str]:
    """The linked jobs of block reservations whose envelope admits no more — cancelled, its deadline passed, closed —
    by base id, to that envelope's id. Nothing stops a block with its envelope, so it may run on: it stands for its
    reservation in that envelope only, and every other envelope counts it as the meter finds it (the session's block:
    counted, never excluded). It had stayed `known` to every envelope on the facility, so no later one counted it
    (review round 4 of the 2026-12-06 sweep fix; on main too)."""
    admitting = {e["id"] for e in envs if e["state"] in ENVELOPE_ADMITTING and float(e["deadline"]) > now}
    return {_base(j["native_id"]): str(j["envelope_id"]) for j in jobs
            if j.get("source") == "pool_block" and j.get("native_id") and j["envelope_id"] not in admitting}


async def tick(app: AppCtx, *, envelope_ids: list[str] | None = None, also_known: set[str] | None = None,
               wait_s: float = 0.0) -> Tick:
    """One meter reading of this facility's envelopes (or `envelope_ids`): ONE login-shape call, then every ledger job
    and every envelope's totals updated. Without a login channel nothing is read (the ledger's last view stands); with
    an accounting read that failed, every job is held at its full walltime and the jobs hpc-bridge did not start keep
    their last count (review B3). `also_known`: jobs being adopted right now — counted by their reservation, not again
    as unledgered. `wait_s`: how long to wait for the login channel while an earlier scheduler command of ours still
    holds it (`_login_free`); a read the channel kept from running, or one still running past its own sync-wait, is
    `busy` — transient, never a verdict. A read the login channel certainly did not send goes over an SSH connection
    already open to the same facility, when there is one (`_over_users_ssh`; the tool's answer says so).

    It is for the endpoint its tool call started on (`CALL_ENDPOINT`; outside a call, the one bound when it starts):
    every send of it — the read, the jobs' requests, an at_deadline abort's cancel — goes there or nowhere (`_login`),
    and once the session's endpoint changed (a connect_facility holds app.lock; a tick does not) it reads, sends and
    writes nothing more for it, and says so (`Tick.rebound`, on every answer after that change, an unanswered read and a
    refused SSH ride included): a scancel of one facility's numeric ids on another's could end an unrelated job there,
    and the other facility's session blocks and rates would be written into this one's envelopes."""
    with bound_call(app) as was:
        return await _tick(app, was, envelope_ids=envelope_ids, also_known=also_known, wait_s=wait_s)


async def _tick(app: AppCtx, was: CallEndpoint, *, envelope_ids: list[str] | None, also_known: set[str] | None,
                wait_s: float) -> Tick:
    facility, endpoint = was.facility, was.endpoint   # the ones this tick is for, to its end

    def changed(login: str | None = None) -> Tick:   # the session's endpoint changed: nothing more for this one
        return Tick(False, error=endpoint_changed_words(app, was, done="nothing more was read, sent or written for "
                                                                      "it"), login=login, rebound=True)

    if _rebound(app, facility, endpoint):   # the call's endpoint went before the tick began
        return changed()
    led = _ledger(app)
    fac = was.name
    all_envs = led.envelopes(facility=fac)
    envs = [e for e in all_envs if envelope_ids is None or e["id"] in envelope_ids]
    if not envs or not _can_reach(app):
        return Tick(False, error="no login channel")
    jobs = led.jobs(envelope_ids=[e["id"] for e in all_envs])
    env_ids = {e["id"] for e in envs}
    sched = scheduler_of(app)
    # Slurm's read starts before the earliest envelope's open, on the scheduler's clock; each envelope then counts only
    # what may have run since ITS open (`meter.window`)
    earliest = min([float(e["created_at"]) for e in envs] + [float(j["created_at"]) for j in jobs
                                                            if j["envelope_id"] in env_ids])
    cmd = adapter_for(sched).meter_cmd(earliest, _now())
    if wait_s > 0 and (held := await _login_free(app, wait_s)) is not None:
        return Tick(False, error=_busy_words(held, wait_s), busy=True)
    if _rebound(app, facility, endpoint):   # bound elsewhere while it waited its turn: nothing is read for it
        return changed()
    sent = _now()   # (at the latest when the read went out: an end recorded since is newer than what it says)
    try:
        out = await _login(app, cmd)
    except EndpointChanged:   # refused before it went, or where it was dispatched: nothing was read
        return changed()
    except Exception as exc:  # noqa: BLE001 - a cold or failed channel reads nothing; the ledger's view stands
        if _rebound(app, facility, endpoint):
            return changed(_login_words(exc=exc))
        return Tick(False, error=f"{type(exc).__name__}: {exc}", login=_login_words(exc=exc))
    raw = _text(out)
    signin: str | None = None
    if meter.END_MARK not in raw:
        # in words about hpc-bridge's login channel, never the cold login shape's "allocating nodes…" (#368)
        why = (_unanswered_words(out) if _no_answer(out) else (
            getattr(out, "notice", None) or raw.strip()[-200:] or "the login shape did not answer"))
        # its own read still running past the sync-wait, or the channel taken again meanwhile: the next call reads it
        busy = getattr(out, "phase", None) == "running" or (batch.login_busy is not None
                                                             and batch.login_busy(app) is not None)
        # no Globus login works: `login` (how to sign in) — set even when an SSH ride below reads, so its one reader,
        # `first_reading`, refuses `no_login` before anything is reserved, as `_held_now` does; status and cancel keep
        # the ride's reading (train review F1: a ride that read had dropped it, and a job that did not fit was asked a
        # cap raise its write would then refuse)
        signin = None if busy else _login_words(out)
        # an SSH connection already open reads it — only when the login channel certainly sent nothing (r1, B)
        ssh = (await _over_users_ssh(app, cmd, kind="read", start=_read_start(sched), marker=meter.END_MARK,
                                     facility=facility, endpoint=endpoint) if _sent_nothing(out) else None)
        if ssh is None or ssh.outcome != "done":
            if _rebound(app, facility, endpoint):   # unanswered, or the ride refused, with the endpoint gone (r2, 1)
                return changed(signin)
            return Tick(False, error=why + _refused_ride(ssh), busy=busy, login=signin)
        raw = ssh.text
    if _rebound(app, facility, endpoint):   # bound elsewhere while it read: what came back is written nowhere
        return changed(signin)
    # the rows as they stand now, not as they stood when the read went out (those set only `earliest`): what another
    # call wrote meanwhile — a cancel's end, an envelope closed — is what this reading is recorded on (review round 1
    # of #398; `record_reading` takes each job's current row again, past the awaits below)
    all_envs = led.envelopes(facility=fac)
    envs = [e for e in all_envs if e["id"] in env_ids]
    jobs = led.jobs(envelope_ids=[e["id"] for e in all_envs])
    view = adapter_for(sched).parse_meter(raw)
    now = _now()
    t = Tick(True, login=signin)
    _link_block(app, led, jobs)
    if view.ok:
        # a job whose submit's fate is unknown (or a reservation whose admission did not finish): the accounting finds
        # it by its name; one it never lists after a while was never submitted
        by_name = {rows[0].name: base for base, rows in view.rows.items() if rows}
        for j in jobs:
            if j.get("native_id") or j.get("state") not in ("submit_unknown", "reserved"):
                continue
            if j.get("source") in NOT_TICKED:   # a block's (a pool's) reservation waits for it, however long; a
                continue                        # swarm's submit is its own to decide
            base = by_name.get(f"hpcb-{j['id']}")
            if base is not None:
                led.update_job(j["id"], native_id=base, state="queued")
                j.update(native_id=base, state="queued")
            elif (j.get("state") == "reserved" and j["id"] not in app.jobs_admitting
                  and float(j["created_at"]) < now - STALE_RESERVATION_S):
                led.update_job(j["id"], state="refused", reason="never reached the scheduler (its admission did not "
                                                                "finish)")
                j["state"] = "refused"
    ended = _ended_blocks(jobs, all_envs, now)
    known = ({_base(j["native_id"]) for j in jobs if j.get("native_id")} - set(ended)) | {_base(x) for x in
                                                                                          (also_known or ())}
    if view.ok and adapter_for(sched).accounting_misses_queued:
        excluded_all = {x for e in envs for x in json.loads(e.get("excluded") or "[]")}
        await _fill_squeue_only(app, view, known | _not_own(app, excluded_all))
        if _rebound(app, facility, endpoint):   # bound elsewhere meanwhile: nothing more is written
            return changed(signin)
    by_env: dict[str, list[dict[str, Any]]] = {}
    for j in jobs:
        by_env.setdefault(j["envelope_id"], []).append(j)
        if j["envelope_id"] not in env_ids or j.get("state") == "refused" or not ticked(j):
            continue   # an unlinked block reservation holds its worst case; a swarm's job is metered by the swarm's own
        r = meter.job_reading(j, view)   # look, with this same reading
        if record_reading(led, j, r, now, sent=sent):
            t.readings[j["id"]] = r
    # one last read running that this reading did not list (unread, or no history) and whose walltime has run out
    # since bills nothing more (#368) — and, past that bound, one an OK reading whose live listing answered does not
    # list at all, whatever its requeue setting, adopted or not (the maintainer's decision of 2026-12-17)
    gone = ({jid for jid, r in t.readings.items() if r.source == "missing" and not r.live}
            if view.ok and view.live_read else set())
    end_ran_out(led, [j for j in jobs if j["envelope_id"] in env_ids], now, unlisted=gone)
    # a block reservation last read queued that this OK reading's live listing lists no more, its envelope admitting no
    # more (a stop released it): ended, its hold kept (RELEASED; review of #426, G1)
    shut = {e["id"] for e in all_envs if e["state"] not in ENVELOPE_ADMITTING or float(e["deadline"]) <= now}
    end_unlisted_blocks(led, [j for j in jobs if j["envelope_id"] in env_ids and j["envelope_id"] in shut], gone, now)
    for e in envs:
        excluded = set(json.loads(e.get("excluded") or "[]"))
        # an ended envelope's block is its reservation there, and a job the meter finds everywhere else
        known_e = known | {b for b, owner in ended.items() if owner == e["id"]}
        last = [u for u in json.loads(e.get("unledgered") or "[]") if _base(u.get("native_id")) not in known_e]
        if view.ok:
            accts = {a for a in envelope_accounts(e) if a}
            un = meter.unledgered(view, known_e, set(), accounts=accts or None, rate_of=_held_rate_of(app),
                                  horizon_s=max(0.0, float(e["deadline"]) - now),
                                  since=meter.window(view, float(e["created_at"]), now))
            if not view.live_read:   # squeue did not answer: what only it listed is unread, never gone (#368 r1)
                un = _with_last(un, last)
            # every row marked before the exclusions apply: hpc-bridge's own block is never excluded (review round 1)
            un = _less_excluded(_mark_session_blocks(app, un), excluded)
        else:   # not read: the jobs it did not start keep their last count, never nothing (review B3)
            un = _less_excluded(_mark_session_blocks(app, last), excluded)
        counted = _counted(un, str(e.get("unit") or UNIT))   # one in another unit is listed, never added
        hold_un = sum(float(u["charged"]) + float(u["committed"]) for u in counted)
        mine = [j for j in by_env.get(e["id"], []) if j.get("state") != "refused"]
        spent = sum(float(j.get("charged") or 0) for j in mine) + sum(float(u["charged"]) for u in counted)
        committed = sum(job_hold(j) - float(j.get("charged") or 0) for j in mine) + sum(float(u["committed"])
                                                                                       for u in counted)
        upd2: dict[str, Any] = {"spent": spent, "committed": committed, "unledgered": json.dumps(un),
                                "unledgered_hold": hold_un}
        if view.ok:
            upd2["metered_at"] = now
        # what keeps it draining (`keeps_open`: a metered block reservation too, until a reading settles it)
        live = [j for j in mine if keeps_open(j)]
        # `abort` at the deadline cancels only what THIS reading's live listing lists, queued or running — never by
        # number a job the scheduler lists no more: that does nothing, and the number may be another job of the user's
        # by now. With that listing unread, the envelope waits for the next reading that reads it (the maintainer's
        # decision of 2026-12-17, the catch-up on connect being a tick nobody asked for). Never a compute block's
        # reservation: an envelope's abort ends its jobs, never the block (a stop releases it)
        abort = ([j for j in live if j.get("native_id") and not j.get("unheld") and j.get("source") != "pool_block"]
                 if e.get("at_deadline") == "abort" else [])
        if (float(e["deadline"]) <= now and e["state"] in ENVELOPE_ADMITTING   # its deadline: admit no more
                and not (abort and not (view.ok and view.live_read))):
            # queued or running in the live listing — never a job on its way out (COMPLETING, PBS's E): it ended on
            # its own, and its cancel's "already completing" would read as sent (review round 2 of #398, C1)
            go = [j for j in abort if view.live.get(_base(j["native_id"])) not in (None, *meter._LEAVING)]
            said = await _scancel(app, [str(j["native_id"]) for j in go], listing=True) if go else None
            if said is not None and said.changed is not None:   # refused before it was sent: the endpoint went
                return changed(signin)
            if said is None or (said.unrun is None and said.error is None):   # (else not run: the next reading)
                if said is not None:   # what the cancel did, read as the cancel tool reads it: its own listing
                    _end_unlisted(led, go, said.listed)
                    # said once, by the next status of the envelope or of a job of it (`status`)
                    app.deadline_aborts[e["id"]] = abort_words(e["id"], go, said, now)
                upd2["state"] = "draining" if any(j.get("state") in JOB_LIVE for j in live) else "closed"
                upd2["close_reason"] = "its deadline passed"
            if said is not None and _rebound(app, facility, endpoint):
                # bound elsewhere while its cancel was out: the cancel went, so its note (above) and the envelope's
                # move are kept, and nothing more is written (review round 2 of #398, C3)
                led.update_envelope(e["id"], **{k: upd2[k] for k in ("state", "close_reason") if k in upd2})
                return changed(signin)
        elif e["state"] == "draining" and not live:
            upd2["state"] = "closed"
            upd2["closed_at"] = now
        led.update_envelope(e["id"], **upd2)
        led.meter_reading(e["id"], source=view.source, spent=spent, committed=committed, unledgered=un,
                          detail={"ok": view.ok, "error": view.error, "jobs": len(mine)})
        meter.journal_tick(envelope_id=e["id"], jobs=len(mine), sacct_calls=view.calls, source=view.source)
    t.ok = view.ok
    t.error = view.error
    return t


# ---- catch up on connect ---------------------------------------------------------------------------------------------
# Job state is only pulled (sacct/squeue, qstat), and a session reads only its own envelope: a facility nobody connects
# to keeps the ledger's last word. Crux jobs last read RUNNING on 11 December, three of them adopted, still counted as
# running — on the dashboard, in the spend meter, in every stop's list — days past their walltime (2026-12-17). So a
# bind (connect_facility) catches its facility up: ONE background tick (`tick`, the meter's own reading: every rule of
# it holds — never below what a job charged, a failed read changes no state and keeps every hold, a job that may rerun
# keeps its worst case, one squeue lists live again is revived) of every envelope this ledger holds there with a job the
# meter reads still open — any session's, a gone server's, adopted jobs included —, not read by any server within
# CATCH_UP_EVERY_S, the stalest first, at most CATCH_UP_MAX_ENVELOPES of them (the rest named in the journal: unread,
# their last view and its age stand). It never blocks anything: it starts after the bind's answer, holds no lock and
# counts as no call in flight (`detached_context`), and sends its read only while no tool call is in flight — a cancel
# or a stop first of all — and the login shape is up with its worker idle (`batch.login_idle`): the read goes out at
# once and its every scheduler command is bounded by the meter's own timeout. All of it within CATCH_UP_TIMEOUT_S.
# One per facility at a time in this process, none within CATCH_UP_EVERY_S of the last read; across servers, an
# envelope another server read within that time is not read again (its `metered_at`, in the shared ledger). Limits: a
# facility endpoint (MEP) is never caught up (`ensure_catch_up`); jobs in another ledger (another machine, another
# state dir) are not this one's to read.
CATCH_UP_EVERY_S = 300.0        # a facility caught up at most this often by one server; an envelope read since is fresh
CATCH_UP_TIMEOUT_S = 180.0      # the whole catch-up, its wait for a quiet login channel included
CATCH_UP_MAX_ENVELOPES = 20     # the envelopes one catch-up reads, the stalest first
_CATCH_UP_POLL_S = 1.0


@dataclass
class CatchUp:
    """A facility's catch-up in this process (`AppCtx.catch_ups`): the envelopes it reads and the ones over its cap it
    leaves unread (`skipped`), its task, when its read went out (`read_at`, monotonic; None: nothing was sent) and what
    came of it (`outcome`, journaled as `meter.catch_up`)."""
    facility: str
    endpoint: str
    envelopes: list[str]
    skipped: list[str]
    task: asyncio.Task[None] | None = None
    read_at: float | None = None
    outcome: str = "waiting for a quiet login channel"


def _stale_envelopes(led: Ledger, fac: str, now: float) -> list[dict[str, Any]]:
    """The envelopes on facility `fac` holding a job the meter reads (`ticked`: a compute block's reservation once its
    job is linked; never an unlinked one, a campaign's reservation, nor a swarm's job) that has not ended, which no
    server read within CATCH_UP_EVERY_S — the stalest first."""
    envs = led.envelopes(facility=fac)
    if not envs:
        return []
    open_ = {j["envelope_id"] for j in led.jobs(envelope_ids=[e["id"] for e in envs], states=JOB_LIVE)
             if ticked(j)}
    stale = [e for e in envs if e["id"] in open_ and now - float(e.get("metered_at") or 0.0) >= CATCH_UP_EVERY_S]
    return sorted(stale, key=lambda e: float(e.get("metered_at") or 0.0))


def ensure_catch_up(app: AppCtx) -> CatchUp | None:
    """At a bind (server._connect_facility): the bound facility's catch-up started in the background, or None — none
    due (one running or read within CATCH_UP_EVERY_S here, or nothing stale), no endpoint, no ledger, the loops off
    (`batch_autoloop`: tests drive `catch_up`), or a facility endpoint. Synchronous and local: the bind's answer and its
    latency are what they were."""
    eid = app.state.endpoint_id
    if not app.batch_autoloop or eid is None:
        return None
    fac = facility_key(app)
    if not facility_caps(app).can_meter_scheduler:
        # a facility endpoint (MEP) has no free login channel: its every read rides a billed block, and a catch-up
        # never spends one. Skipped (a later step may read on the first billed block's own reading).
        batch.journal({"event": "meter.catch_up", "facility": fac, "outcome": "skipped: a facility endpoint has no "
                                                                              "free login channel"})
        return None
    last = app.catch_ups.get(fac)
    if last is not None and ((last.task is not None and not last.task.done())
                             or (last.read_at is not None and time.monotonic() - last.read_at < CATCH_UP_EVERY_S)):
        return None
    led = batch.ledger_if_any(app)
    stale = _stale_envelopes(led, fac, _now()) if led is not None else []
    if not stale:
        return None
    ids = [e["id"] for e in stale]
    c = CatchUp(fac, eid, ids[:CATCH_UP_MAX_ENVELOPES], ids[CATCH_UP_MAX_ENVELOPES:])
    try:
        c.task = asyncio.get_running_loop().create_task(catch_up(app, c), context=detached_context())
    except RuntimeError:   # no running loop (a synchronous caller): the next bind starts it
        return None
    app.catch_ups[fac] = c
    return c


def _quiet(app: AppCtx) -> bool:
    """No tool call in flight (a stop or a cancel above all: a catch-up never sends while one runs, nor while a connect
    is still answering) and the login shape up with its one worker idle — so the read goes out at once."""
    now = time.monotonic()
    if any(_still_blocks(c, now) for c in app.calls_in_flight.values()):
        return False
    idle = batch.login_idle
    return idle is not None and idle(app)


async def catch_up(app: AppCtx, c: CatchUp) -> None:
    """Catch-up `c`, to its end (`ensure_catch_up`): it waits for a quiet login channel (`_quiet`), then ticks the
    envelopes of `c` no server has read meanwhile — ONE tick, ONE scheduler read —, all within CATCH_UP_TIMEOUT_S. Not
    read (timed out, the session bound elsewhere, the read failed): the ledger's last view stands, its age said by
    every answer, as for any unread tick. What it did, and every envelope it left unread, goes to the journal."""
    try:
        async with asyncio.timeout(CATCH_UP_TIMEOUT_S):
            c.outcome = await _catch_up_read(app, c)
    except TimeoutError:
        c.outcome = f"not read: no quiet login channel, or no answer, within {CATCH_UP_TIMEOUT_S:.0f} s"
    except Exception as exc:  # noqa: BLE001 - a background read: what it did not read is unread, never raised
        c.outcome = f"not read: {type(exc).__name__}: {exc}"
    batch.journal({"event": "meter.catch_up", "facility": c.facility, "envelopes": c.envelopes,
                   "skipped": c.skipped, "outcome": c.outcome})


async def _catch_up_read(app: AppCtx, c: CatchUp) -> str:
    while not _quiet(app):
        if app.state.endpoint_id != c.endpoint:
            return "not read: the session was bound elsewhere"
        await asyncio.sleep(_CATCH_UP_POLL_S)
    if app.state.endpoint_id != c.endpoint:   # (no await from here to the tick's own binding)
        return "not read: the session was bound elsewhere"
    ids = [e["id"] for e in _stale_envelopes(_ledger(app), c.facility, _now()) if e["id"] in c.envelopes]
    if not ids:
        return "nothing to read: read meanwhile, or ended"
    c.read_at = time.monotonic()
    t = await tick(app, envelope_ids=ids)
    return f"read {len(ids)} envelope(s)" if t.ok else f"not read: {t.error or 'no answer'}"


# ---- views -----------------------------------------------------------------------------------------------------------

def abort_waits(e: dict[str, Any], rows: list[dict[str, Any]]) -> bool:
    """Is envelope `e` past its deadline, set to abort, still admitting, with a job its abort would cancel — waiting
    for a reading whose live listing answers (`tick`)?"""
    return (e.get("at_deadline") == "abort" and e.get("state") in ENVELOPE_ADMITTING
            and float(e["deadline"]) <= _now()
            and any(j.get("state") in JOB_LIVE and j.get("native_id") and not j.get("unheld")
                    and j.get("source") != "pool_block" for j in rows))


def abort_words(envelope_id: str, jobs: list[dict[str, Any]], said: Cancelled, at: float) -> str:
    """What a tick's `abort` at an envelope's deadline did, said once to the agent (`AppCtx.deadline_aborts`) — what was
    SEEN after the cancel, never its exit status (review B8; review round 2 of #398, C1): its own listing right after
    it (`Cancelled.listed`) says which of `jobs` the scheduler lists no more (ended: by the cancel or on its own, not
    known) and which it still lists; with that listing unread, only that the cancel was sent. "Envelope env-…'s
    deadline passed; it was set to abort, so at 2026-12-17T20:05:00Z hpc-bridge sent the cancel of job-… (1234.server),
    which the scheduler lists no more (ended — by the cancel or on its own, not known)." """
    def named(js: list[dict[str, Any]]) -> str:
        return ", ".join(f"{j['id']} ({j.get('native_id')})" for j in js)

    refused = [j for j in jobs if str(j.get("native_id")) in said.failed]
    went = [j for j in jobs if j not in refused]
    listed = said.listed
    parts = []
    if gone := [j for j in went if listed is not None and _base(j.get("native_id")) not in listed]:
        parts.append(f"{named(gone)}, which the scheduler lists no more (ended — by the cancel or on its own, not "
                     "known)")
    if still := [j for j in went if listed is not None and _base(j.get("native_id")) in listed]:
        parts.append(f"{named(still)}, which the scheduler still lists (on its way out, or not ended yet)")
    if unread := [j for j in went if listed is None]:
        parts.append(f"{named(unread)} (not read after it)")
    if refused:
        parts.append(f"{named(refused)}, which the scheduler did not cancel ("
                     + "; ".join(said.why(str(j.get('native_id'))) for j in refused)[:300] + ")")
    return (f"Envelope {envelope_id}'s deadline passed; it was set to abort, so at {iso_utc(at)} hpc-bridge sent the "
            f"cancel of {'; '.join(parts)}.")


def _last_read(at: Any, now: float) -> str:
    """How old a stale answer's view is, from the ledger's own timestamp of the last reading that worked (a job's or an
    envelope's `metered_at`): "last read 1 h 24 m ago" — or that nothing has read it yet."""
    if at is None:
        return "nothing has read it yet"
    s = max(0, int(now - float(at)))
    d, h, m = s // 86400, s % 86400 // 3600, s % 3600 // 60
    age = (f"{d} d {h} h" if d else f"{h} h {m} m" if h else f"{m} m" if m else f"{s} s")
    return f"last read {age} ago"


def _hms(secs: float | None) -> str | None:
    if not secs:
        return None
    s = int(secs)
    d, rest = divmod(s, 86400)
    out = f"{rest // 3600:02d}:{rest % 3600 // 60:02d}:{rest % 60:02d}"
    return f"{d}-{out}" if d else out


def job_info(j: dict[str, Any], app: AppCtx | None = None, *, led: Ledger | None = None,
             now: float | None = None) -> JobInfo:
    """A ledger job, as an answer states it. `app`: this server, so the job's env says its state as known here (review
    S11) — without it, as its record says. `led`: the ledger its billed figure is read with (`row_billed`: a swarm's
    job counts from its swarm's start), where the caller has no `app` to give; `now`: the instant that figure is for."""
    held = job_hold(j)
    charged = float(j.get("charged") or 0.0)
    state = str(j.get("sched_state") or "") or {"reserved": "RESERVED", "submit_unknown": "SUBMIT_UNKNOWN",
                                                 "held": "HELD", "queued": "PENDING"}.get(str(j["state"]),
                                                                                         str(j["state"]).upper())
    if j.get("state") == "held" and state == "PENDING":
        state = "HELD"
    # an exit code only for a job that ended with one (a ledger an earlier build wrote may hold sacct's 0:0 for a live
    # or cancelled job: the demo of 2026-11-03)
    code = j.get("exit_code") if (state.split() or [""])[0] in meter._EXIT_CODED else None
    b = row_billed(led if led is not None else app.ledger if app is not None else None, j, now)
    return JobInfo(job_id=j["id"], native_id=j.get("native_id"), source=j.get("source") or "submit_job",
                   state=state, exit_code=code, reason=j.get("reason"), charged=round(charged, 4),
                   committed=round(max(0.0, held - charged), 4), worst_case=_up(float(j.get("worst_case") or 0)),
                   unit=j.get("unit") or UNIT, meter_source=j.get("meter_source") or "none",
                   tasks=int(j.get("tasks") or 1),
                   throttle=j.get("throttle"), array_counts=json.loads(j.get("array_counts") or "{}"),
                   partition=j.get("partition"), account=j.get("account"), walltime=_hms(j.get("walltime_s")),
                   deadline=iso_utc(j.get("deadline")), script_path=j.get("script_path"),
                   script_hash=j.get("script_hash"), session_id=j.get("session_id"), unheld=bool(j.get("unheld")),
                   env=env_mod.info_of_record(app, batch.env_rec(j)),
                   billed=round(b.amount, 4) if b.amount is not None else None,
                   billed_basis=b.basis,  # type: ignore[arg-type]
                   read_at=iso_utc(b.read_at) if b.read_at is not None else None)


def row_billed(led: Ledger | None, j: dict[str, Any], now: float | None = None) -> meter.Billed:
    """THE billed figure of ledger row `j` (`meter.billed`), as every answer reads it — the envelope's `spent`, the
    job's `billed`, the node telemetry page. A swarm's job counts from the start its swarm's own look read
    (swarm_sched: the swarm row's `started_at`), as the swarm's status does, so the two say one figure (the Aurora S2
    run, 2026-12-18: 0.371 node-hours by the swarm's clock beside its envelope's 0.149, neither saying which)."""
    at = _now() if now is None else now
    if j.get("source") == "swarm" and led is not None:
        try:
            sw = led.swarm_of_job(str(j["id"]))
        except LedgerError:
            sw = None
        if sw is not None:
            return meter.billed(j, at, start=sw.get("started_at"), start_read=True)
    return meter.billed(j, at)


def _envelope_rows(app: AppCtx, e: dict[str, Any]) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Envelope `e`'s jobs (less the refused) and the jobs hpc-bridge did not start that its last reading counted,
    less the user's exclusions — marked again as they are shown, before the exclusions apply: a block the session
    learnt of after the last reading (a probe since, an earlier server's record) is named as hpc-bridge's, never as a
    job to exclude, and stays counted."""
    rows = [j for j in _ledger(app).jobs(envelope_id=e["id"]) if j.get("state") != "refused"]
    un = json.loads(e.get("unledgered") or "[]")
    if un:
        un = _less_excluded(_mark_session_blocks(app, un), set(json.loads(e.get("excluded") or "[]")))
    return rows, un


@dataclass(frozen=True)
class _Spend:
    """What envelope `e` holds and has spent (`_spend_of`), in its unit: `spent` — its rows' billed figures
    (`row_billed`) and the counted jobs' charges —, `clock` (how much of `spent` is by running rows' clocks past the
    accounting's reading), `worst` (how much is reservations charged their worst case at their close, never read) and
    `held` — each row's `job_hold` plus the counted jobs' last hold. Committed is held − spent."""

    spent: float
    clock: float
    worst: float
    held: float


def _spend_of(app: AppCtx, e: dict[str, Any], rows: list[dict[str, Any]], un: list[dict[str, Any]], *,
              now: float | None = None) -> _Spend:
    """Envelope `e`'s spend from its job rows `rows` and the counted jobs `un` (`_envelope_rows`): each row's ONE billed
    figure (`row_billed`: the scheduler's reading, or — while it runs — its clock where that says more, D4; a row no
    reading has read counts nothing here, its worst case held), never more than it holds, so committed (held − spent)
    is never below 0. `now`: the instant the figures are for (an answer's own: the swarm's status passes its clock)."""
    held = sum(job_hold(j) for j in rows) + float(e.get("unledgered_hold") or 0.0)
    at = _now() if now is None else now
    spent = clock = worst = 0.0
    for j in rows:
        b = row_billed(app.ledger, j, at)
        spent += float(b.amount or 0.0)
        if b.basis == meter.CLOCK:
            clock += float(b.amount or 0.0) - float(b.reading or 0.0)
        elif b.basis == meter.WORST_CASE:
            worst += float(b.amount or 0.0)
    spent += sum(float(u.get("charged") or 0) for u in _counted(un, e.get("unit") or UNIT))
    return _Spend(spent, clock, worst, held)


def envelope_spend(app: AppCtx, e: dict[str, Any]) -> tuple[float, float]:
    """What envelope `e` has spent and still commits, in its unit — `status(id)`'s figures (`envelope_info`), read from
    its job rows (each one's billed figure, and its `job_hold` past that) and the jobs its last reading counted, never
    from the envelope's `spent` / `committed` columns, which only an envelope tick writes: a swarm's loop meters its
    job's row alone, so the listing that read them said a closed swarm's envelope had spent 0.0 (the Aurora S3 run,
    2026-12-20). Read by `status()` with no id (batch.listing), so the listing never says less than `status(id)`."""
    s = _spend_of(app, e, *_envelope_rows(app, e))
    return round(s.spent, 4), round(s.held - s.spent, 4)


def envelope_info(app: AppCtx, e: dict[str, Any], *, state: str | None = None,
                  now: float | None = None) -> EnvelopeInfo:
    """Envelope `e` as an answer states it. `now`: the one instant its `spent` and its jobs' billed figures are for."""
    jobs, un = _envelope_rows(app, e)
    at = _now() if now is None else now
    s = _spend_of(app, e, jobs, un, now=at)
    spent, held = s.spent, s.held
    cap = float(e["cap"])
    return EnvelopeInfo(
        envelope_id=e["id"], state=state or e["state"], facility=e.get("facility"), account=e.get("account"),  # type: ignore[arg-type]
        unit=e.get("unit") or UNIT, cap=round(cap, 4), spent=round(spent, 4), committed=round(held - spent, 4),
        remaining=_down(cap - held), max_jobs=e.get("max_jobs"),
        jobs=[job_info(j, app, now=at) for j in jobs if j.get("source") not in RESERVATIONS],
        tasks=sum(int(j.get("tasks") or 1) for j in jobs),
        max_nodes_per_block=e.get("max_nodes_per_block"), accounts=json.loads(e.get("accounts") or "[]"),
        partitions=json.loads(e.get("partitions") or "[]"), deadline=iso_utc(float(e["deadline"])) or "",
        at_deadline=e.get("at_deadline") or "drain", site_backstop=e.get("site_backstop") or "none",
        owned=e.get("approved_by") == app.session_token, binds=BINDS, job_ids=[j["id"] for j in jobs],
        unledgered=[UnledgeredJob(**u) for u in un], excluded=json.loads(e.get("excluded") or "[]"),
        spent_clock=round(s.clock, 4), spent_worst_case=round(s.worst, 4), read_at=_read_at(e, jobs))


def spent_words(info: EnvelopeInfo, e: dict[str, Any], rows: list[dict[str, Any]]) -> str:
    """Where an envelope's `spent` comes from, in a sentence (step 1 of the one spend system): when the meter last read
    the scheduler's accounting, how much of it is by running jobs' own clocks since — the accounting lags (PBS's count
    by minutes), the two agree once a job ends, and the figure is the larger (the user's D4) — and how much is
    reservations charged their worst case at their close. "" when nothing is spent and nothing was read."""
    at = _read_epoch(e, rows)
    if info.spent <= 0 and at is None:
        return ""
    out = (f"Spent is the scheduler's accounting, {_last_read(at, _now())}" if at is not None
           else "The scheduler's accounting has not read it yet")
    if info.spent_clock > 0 and at is not None:
        out += (f", and {fig(info.spent_clock)} {info.unit} more by its running jobs' own clocks since (the accounting "
                "lags; the two agree once a job ends, and spent counts the larger)")
    elif info.spent_clock > 0:   # nothing read: what is spent is clocks alone (a swarm's, from the start it read)
        out += (f"; {fig(info.spent_clock)} {info.unit} is by its running jobs' own clocks, from the start the "
                "scheduler reported")
    if info.spent_worst_case > 0:
        out += (f"; {fig(info.spent_worst_case)} {info.unit} of it is reservations charged their worst case at their "
                "close (never read)")
    return out + ". "


def _read_epoch(e: dict[str, Any], rows: list[dict[str, Any]]) -> float | None:
    """When the meter last read the scheduler's accounting for envelope `e` (epoch seconds): its own last reading — a
    tick's (`tick`) — or, where a swarm's own look meters its job's row alone (`swarm_sched._meter`), the latest of its
    rows'. None: never read."""
    at = max([float(e.get("metered_at") or 0.0)] + [float(j.get("metered_at") or 0.0) for j in rows])
    return at if at > 0 else None


def _read_at(e: dict[str, Any], rows: list[dict[str, Any]]) -> str | None:
    """`_read_epoch` as an answer states it (ISO UTC), or None."""
    at = _read_epoch(e, rows)
    return iso_utc(at) if at is not None else None


# Why a pending job waits, when it is a SITE LIMIT (an association's or QOS's Grp*/Max* limit, a partition's limit, a
# PBS server or queue limit) — it may never run (live 2026-11-01: AssocGrpCPUMinutesLimit under GrpTRESMins + `safe`).
# Priority, Resources, Dependency, BeginTime, JobHeldUser are not.
_SITE_LIMIT = re.compile(r"^(?:Assoc|QOS)|MaxJobs|MaxSubmit|Limit|would exceed|AccountNotAllowed|InvalidAccount"
                         r"|InvalidQOS", re.I)


def site_limit(reason: str | None) -> bool:
    return bool(reason) and _SITE_LIMIT.search(str(reason)) is not None


def _limit_words(reason: str, ident: str) -> str:
    return (f" A site limit holds it ({reason}): it will not start until that limit changes (an administrator lifts "
            "or raises it, or the usage it counts ages out), and it bills nothing while it waits — tell the user; "
            f"cancel('{ident}', 'abort') ends it.")


# hpc-bridge's own blocks among the meter's rows (`_mark_session_blocks`), as an answer names them. A session block an
# envelope reports was confirmed before it opened — unless the envelope holds a block reservation, whose block was
# confirmed in it: then it is one beside that (review round 1, S3: "confirmed before" was said of one confirmed in it).
SESSION_BLOCK = "the session's compute block, confirmed before this envelope opened"
SESSION_BLOCK_IN = "the session's compute block, counted in this envelope"
# a pilot taken for the session's block while that block's job is not known — it is starting, or it came up with no
# worker naming its job yet (review round 2, S-a: "which is starting" was said of a block that was up)
TAKEN_BLOCK = "taken for the session's compute block, whose job is not known yet"
# an earlier session's (its server gone) or a concurrent live one's on the same endpoint: words true of both (review
# round 2: "an earlier" was said of a live one's)
OTHER_SESSION_BLOCK = "another hpc-bridge session's block"
_SHORT = {"session": "the session's compute block", "taken": TAKEN_BLOCK, "other": OTHER_SESSION_BLOCK}
# …and as a refusal of exclude_jobs names it
_REFUSED_AS = {"session": "this session's own block",
               "taken": "taken for this session's compute block, whose job is not known yet",
               "other": OTHER_SESSION_BLOCK}
# What a Globus Compute block's scheduler job is called (notices.phrases._PARSL_NAME_NOTE):
# `parsl.<executor label>.block-<n>…`.
# It does not single out this endpoint's, so it is read only while the session's block's job is not known
# (`_block_job_unknown`).
_PILOT_NAME = "parsl."
# A row no ledger here has whose NAME says it is hpc-bridge's (#392: another server's job read "not started by
# hpc-bridge" and was offered for exclusion). The name is all the meter reads that can say so (sacct's JobName, qstat's
# Job_Name; beside them only the queue and account, never a working directory or an output path). Counted all the same
# — it bills the same account — and named so, never offered to exclude_jobs as a job hpc-bridge did not start.
# - `hpcb-<ledger id>`: another hpc-bridge server's submit_job job (`job_script`) or swarm job (swarm_sched)
OTHER_SESSION_JOB = "an hpc-bridge job from another session, not in this ledger"
_JOB_NAMES = ("hpcb-job-", "hpcb-swm-")
# - a Globus Compute endpoint's block (GlobusComputeEngine's, GlobusMPIEngine's): most likely an earlier hpc-bridge
#   server's endpoint's, but it may be an endpoint of the user's own, so never said for certain
GC_BLOCK = "a Globus Compute endpoint's block (likely hpc-bridge's, from another session)"
_GC_BLOCK_NAME = "parsl.Globus"


def _named_as(name: Any) -> str | None:
    """What a meter row's name says it is, when it says hpc-bridge's (OTHER_SESSION_JOB, GC_BLOCK), or None."""
    n = str(name or "")
    if n.startswith(_JOB_NAMES):
        return OTHER_SESSION_JOB
    return GC_BLOCK if n.startswith(_GC_BLOCK_NAME) else None


def _block_kind(u: dict[str, Any]) -> str | None:
    """Whose block a marked meter row is ("taken", "session", "other"), or None: a job hpc-bridge did not start."""
    if u.get("taken_for_block"):
        return "taken"
    if u.get("session_block"):
        return "session"
    return "other" if u.get("other_session_block") else None


def _block_words(u: dict[str, Any], *, inside: bool = False) -> str | None:
    """A marked row's words (`inside`: its envelope holds a block reservation), else what its name says it is
    (`_named_as`), or None: a job hpc-bridge did not start."""
    kind = _block_kind(u)
    if kind == "session":
        return SESSION_BLOCK_IN if inside else SESSION_BLOCK
    return {"taken": TAKEN_BLOCK, "other": OTHER_SESSION_BLOCK}.get(kind or "") or _named_as(u.get("name"))


def _ended(state: str | None) -> bool:
    return (str(state or "").split() or [""])[0] in meter._ENDED


def _holds_block(app: AppCtx, e: dict[str, Any]) -> bool:
    """Envelope `e` holds a block reservation: a compute block was confirmed while it was open (`_reserve_block`)."""
    return any(j.get("source") == "pool_block" for j in _ledger(app).jobs(envelope_id=e["id"]))


def _bills_note(info: EnvelopeInfo, *, inside: bool = False, reserved: list[dict[str, Any]] | None = None) -> str:
    """What still bills: every job that can — an ended one with nothing committed is counted in `spent`, not listed
    here (the demo of 2026-11-03 listed a CANCELLED job "+ 0") — and, `reserved`, each compute block's reservation the
    meter reads that is still live (`_metered_blocks`: EnvelopeInfo.jobs lists no reservation). `inside`: the envelope
    holds a block reservation (`_holds_block`), so a session block beside it was not confirmed before it opened."""
    live = [j for j in info.jobs if (j.committed > 0 or j.state in ("RUNNING", "PENDING", "HELD", "RESERVED"))
            and j.state != "ENDED"]
    # an ended job waiting for a reading bills nothing more: it is held, as last read, until the accounting lists it
    parts = [f"{j.job_id} ({j.native_id}) has ended"
             + (" (its time limit ran out since it was last seen running; unconfirmed)" if j.meter_source == RAN_OUT
                else "")
             + f"; up to {fig_up(j.charged + j.committed)} is held until the accounting lists it"
             for j in info.jobs if j.state == "ENDED" and j.committed > 0]
    parts += [f"{j.job_id} ({j.native_id or 'not submitted'}, {j.state}"
             + (", adopted, no envelope deadline" if j.unheld else
                ", adopted, no time limit of its own: counted only to the deadline" if j.source == "adopt" else "")
             + (f", held by a site limit: {j.reason}" if j.state == "PENDING" and site_limit(j.reason) else "")
             + (f", {j.reason}; up to {fig_up(j.charged + j.committed)} held)" if is_past(j) else
                f", {fig(j.charged)} charged, up to {fig_up(j.committed)} more)") for j in live]
    parts += [f"job {u.native_id} ({u.name or '?'}, {u.state}: "
              + (_block_words(u.model_dump(), inside=inside) or "not started by hpc-bridge")
              + (f", {fig(u.charged)} + {fig_up(u.committed)} {u.unit}: never added to {info.unit}, so nothing more is "
                 "admitted while it bills)" if u.unit not in (None, info.unit) else
                 f", counted {fig(u.charged)} + {fig_up(u.committed)})")
              for u in info.unledgered if u.committed > 0 or not _ended(u.state)]
    parts += [f"{j['id']} (the compute block's reservation, its job {j.get('native_id')}, "
              f"{j.get('sched_state') or str(j.get('state')).upper()} when last read, "
              f"{fig(float(j.get('charged') or 0.0))} charged, up to "
              f"{fig_up(max(0.0, job_hold(j) - float(j.get('charged') or 0.0)))} more until a reading settles it)"
              for j in reserved or []]
    return "; ".join(parts) or "nothing"


def _metered_blocks(app: AppCtx, e: dict[str, Any]) -> list[dict[str, Any]]:
    """Envelope `e`'s live compute block reservations the meter reads (`keeps_open`): what still bills beside its jobs
    (`_bills_note`)."""
    return [j for j in _ledger(app).jobs(envelope_id=e["id"]) if j.get("source") == "pool_block" and keeps_open(j)]


def _unledgered_note(info: EnvelopeInfo) -> str:
    """The jobs hpc-bridge did not start, which the user may say are not theirs to count (never one of hpc-bridge's own
    blocks: it bills the same allocation, and is counted as such); those named as hpc-bridge's (#392), counted and said
    so; and why ended ones count on a read whose clock nothing checked (`_unchecked_words`)."""
    rows = [u.model_dump() for u in info.unledgered]
    named = [u for u in rows if not _own(u) and _named_as(u["name"])]
    theirs = [u for u in rows if _unknown_job(u)]
    out = ""
    if named:
        out += (" It also counts " + ", ".join(f"{u['native_id']} ({u['name']}: {_named_as(u['name'])})"
                                               for u in named)
                + ": each bills the same account, so it counts here too.")
    if theirs:
        ids = ", ".join(f"{u['native_id']} ({u['name'] or '?'})" for u in theirs)
        out += (f" It counts job(s) hpc-bridge did not start: {ids} — if the user says one is not theirs to count "
                "here, pass exclude_jobs=[…] with their yes (confirm_spend=True) and it is never counted again.")
    return out + _unchecked_words(rows)


def _unchecked_words(rows: list[dict[str, Any]]) -> str:
    """Why ended jobs count on a read whose clock no running job checked (`UnledgeredJob.clock_unchecked`; #392: the
    notice had not said, and offered them for exclusion), or "". True on every path to it — nothing running, or a
    running job whose times did not agree with the clock (review round 1: "once a job of the user's is running" was
    promised, and a running job may not check it)."""
    ids = [str(u["native_id"]) for u in rows if u.get("clock_unchecked")]
    if not ids:
        return ""
    return (" The scheduler's clock was not checked on this reading (no job of the user's was running to check it "
            "against, or the times it printed did not agree with it), so the count reaches back "
            f"{meter.ZONE_MARGIN_S / 3600:.0f} h before the envelope's open: finished job(s) {', '.join(ids)} may "
            "have ended before it (over, never under: a job that ran inside the envelope is never dropped, whatever "
            "time zone the scheduler printed its times in). Once a running job checks it, a reading counts only what "
            "ran since the open.")


def session_blocks(app: AppCtx) -> set[str]:
    """The scheduler jobs that are this session's own compute blocks on the bound endpoint (their base ids): every job
    a check of ours proved up there (`job_seen_since`), every pilot a cold-block probe named for a billed block while
    it provisioned (`session_pilots`: the answer's block_job_id, before any worker answered — sweep 2026-12-06, P1),
    each shape's confirmed or presumed block, and the blocks a stop or switch left (`left_blocks`). A block confirmed
    while an envelope is open is that envelope's reservation once its job is known (`_link_block`); one confirmed
    before is counted beside the jobs hpc-bridge did not start, named for what it is, and never excluded
    (`own_block_refusal`)."""
    eid = app.state.endpoint_id
    jobs = {j for (e, j) in app.job_seen_since if e == eid}
    jobs |= {j for (e, j) in app.session_pilots if e == eid}
    for rt in app.shapes.values():
        jobs |= {j for j in (rt.block.job, rt.presumed.job) if j}
    jobs |= {lb.job for lb in app.left_blocks if lb.job and lb.endpoint_id == eid}
    return {_base(j) for j in jobs if j}


def earlier_blocks(app: AppCtx) -> set[str]:
    """The scheduler jobs that are ANOTHER hpc-bridge session's blocks on the bound endpoint (their base ids): the job
    of each open block record another session keeps in the ledger (hpc_bridge.earlier) — an earlier session's, its
    server gone, or a concurrent live one's — and an earlier session's pilots as this process last read them from the
    scheduler (`app.earlier`: earlier.verify, by the endpoint's marker and block request). What a server knew of its
    blocks ends with it; the record does not (review round 1, S2). Named as another session's, never "an earlier"
    one's: a live session's is among them (review round 2)."""
    eid = app.state.endpoint_id
    if eid is None:
        return set()
    view = app.earlier.get(eid)
    found = {j for b in (view.blocks if view is not None else ()) for j in (*b.job_ids, b.job) if j}
    try:
        found |= {str(r["job"]) for r in _ledger(app).open_blocks(eid)
                  if r.get("job") and r.get("session") != app.session_token}
    except Exception:  # noqa: BLE001 - a record that cannot be read names nothing here (the meter still counts all)
        pass
    return {_base(j) for j in found} - session_blocks(app)


def _block_job_unknown(app: AppCtx) -> bool:
    """The session's compute block's scheduler job is not known on the bound endpoint: its spend confirmed, and no
    worker has named its job (no `block.job`). It is starting — a probe may not have listed it yet (review round 1,
    S1: the confirm's probe ran before the scheduler listed the pilot, and the next call offered it for exclusion) — or
    it came up with no check naming it (found warm by a task of ours: a later check's answer names it,
    warmth._learn_block_job; review round 2, S-a)."""
    rt = app.shapes.get("compute")
    return app.state.endpoint_id is not None and rt is not None and rt.spend_confirmed and not rt.block.job


def _mark_session_blocks(app: AppCtx, un: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Each of hpc-bridge's own blocks among the meter's rows, marked for whose it is, as the session knows it now (a
    stored reading's marks are read again): this session's (`session_block`: `session_blocks`), a Globus Compute pilot
    taken for it while its job is not known (`taken_for_block`, with `session_block`: every one of the account's counts
    as it — overstated, never left out), or another session's (`other_session_block`: `earlier_blocks`). Counted, never
    excluded (`_less_excluded`)."""
    mine, theirs, unknown = session_blocks(app), earlier_blocks(app), _block_job_unknown(app)
    for u in un:
        b = _base(u.get("native_id"))
        u["session_block"] = u["taken_for_block"] = u["other_session_block"] = False
        if b in mine:
            u["session_block"] = True
        elif b in theirs:
            u["other_session_block"] = True
        elif unknown and str(u.get("name") or "").startswith(_PILOT_NAME):
            u["session_block"] = u["taken_for_block"] = True
    return un


def _not_own(app: AppCtx, ids: set[str]) -> set[str]:
    """Of excluded `ids`, those no reading needs to price, by base id (as the readings key them): none while the
    session's block's job is not known (any may be it), and never one of hpc-bridge's own blocks (it is counted
    whatever was excluded)."""
    if _block_job_unknown(app):
        return set()
    own = session_blocks(app) | earlier_blocks(app)
    return {_base(x) for x in ids} - own


def _releasable(app: AppCtx) -> set[str]:
    """The jobs a stop_endpoint releases now, as far as this server knows (their base ids): the bound SSH endpoint's own
    live block — its job, or the pilot a probe named while it starts. Never one that has ended, nor a facility
    endpoint's (hpc-bridge has no cancel channel there)."""
    rt = app.shapes.get("compute")
    if rt is None or not rt.spend_confirmed or not facility_caps(app).can_cancel_blocks:
        return set()
    if rt.block.job:
        return {_base(rt.block.job)} if rt.reap.why is None else set()
    return {_base(rt.pilots.subject)} if rt.pilots is not None and rt.pilots.subject else set()


def _read_rows(app: AppCtx) -> list[dict[str, Any]]:
    """The meter's last reading of this session's envelopes on this facility that are not closed (their rows as this
    session marked them)."""
    try:
        envs = _ledger(app).envelopes(facility=facility_key(app))
    except Exception:  # noqa: BLE001 - nothing read: the refusal goes by what is known in this process
        return []
    return [u for e in envs if e.get("state") != "closed" and e.get("approved_by") == app.session_token
            for u in json.loads(e.get("unledgered") or "[]")]


def own_block_refusal(app: AppCtx, ids: list[str] | None, rows: list[dict[str, Any]] | None = None) -> str | None:
    """Why exclude_jobs cannot take `ids`, or None: one of them is hpc-bridge's own block — this session's
    (`session_blocks`), another session's (`earlier_blocks`), or a pilot taken for the session's block while its job is
    not known, in a reading (`rows`, one just made or an envelope's last one; and this session's open envelopes' last
    ones), marked as the session knows it now. It bills the same allocation: the user's yes never stops counting it
    (sweep 2026-12-06, P1; review round 1). The next step is named only for a block a stop releases (`_releasable`): one
    that has ended needs none."""
    if not ids:
        return None
    mine, theirs = session_blocks(app), earlier_blocks(app)
    read = _mark_session_blocks(app, [dict(u) for u in [*_read_rows(app), *(rows or [])]])
    marked = {_base(u.get("native_id")): k for u in read if (k := _block_kind(u))}
    stop = _releasable(app)
    said = []
    for x in ids:
        b = _base(x)
        kind = "session" if b in mine else "other" if b in theirs else marked.get(b)
        if kind is not None:
            said.append(f"job {x} is {_REFUSED_AS[kind]}: it is counted, and is never excluded"
                        + (" (stop_endpoint releases it)" if b in stop else ""))
    return "; ".join(said) + " — leave it out of exclude_jobs" if said else None


def exclusion_refusal(app: AppCtx, e: dict[str, Any], ids: list[str] | None) -> str | None:
    """Why the yes's exclude_jobs cannot be taken into open envelope `e` (submit_job's and open_campaign's inside it, an
    envelope offered again), or None. hpc-bridge's own block, by `e`'s last reading too (`own_block_refusal`); and,
    while the session's block's job is not known (`_block_job_unknown`), a job that reading did not list: no reading has
    said what it is, so it may be that block's pilot, listed since. Taken, it would be listed as excluded while the
    meter still counts it (review round 2: the guess of round 1, S1, is applied before the read). Once a reading lists
    it as a job hpc-bridge did not start, the same yes takes it; one no reading lists (another account's, an ended
    one, a typo) is not counted here, so the words name the way out without it (review round 3, R3-S1: the refusal
    had held for as long as the block's job was unknown)."""
    if not ids:
        return None
    rows = json.loads(e.get("unledgered") or "[]")
    if (own := own_block_refusal(app, ids, rows)) is not None:
        return own
    if not _block_job_unknown(app):
        return None
    listed = {_base(u.get("native_id")) for u in rows}
    unread = [x for x in ids if _base(x) not in listed]
    if not unread:
        return None
    them = f"job {unread[0]}" if len(unread) == 1 else f"jobs {', '.join(unread)}"
    return (f"{them} {'is' if len(unread) == 1 else 'are'} not in envelope {e['id']}'s last reading, and this "
            "session's compute block's job is not known yet: a job no reading has listed may be that block, which is "
            f"counted and never excluded. Call status('{e['id']}') to read the scheduler: if it names {them} as not "
            f"started by hpc-bridge, send exclude_jobs again with the user's yes; if it does not list {them}, this "
            "envelope does not count it — call again without it")


# ---- the job's spec and terms ----------------------------------------------------------------------------------------

@dataclass
class Spec:
    command: str
    session_id: str
    account: str | None
    partition: str | None
    nodes: int
    whole_node: bool | None
    cores: int | None
    memory_gb: float | None
    gpus: int | None
    walltime_s: float
    tasks: int
    throttle: int | None
    array: str | None
    depends: list[str]
    rate: float
    per_task: float
    worst_case: float
    basis: str
    min_charge_h: float | None
    shape: PartitionShape | None
    env_rec: dict[str, Any] | None = None   # block environments: the env job.sh activates (envs.record)
    unit: str = UNIT   # what `rate` counts: billing units, or node-hours on a PBS queue with no weights (rate_of)


def _array_count(spec: str) -> tuple[int, int | None]:
    body, _, thr = spec.partition("%")
    n = 0
    for part in body.split(","):
        if "-" in part:
            a, b = part.split("-", 1)
            if int(b) < int(a):
                raise JobRefusal(f"array {spec!r}: {part} runs backwards")
            n += int(b) - int(a) + 1
        else:
            n += 1
    return n, (int(thr) if thr else None)


def _default_uec(app: AppCtx) -> dict[str, Any]:
    from . import warmth

    rt = app.shapes.get("compute")
    return dict(rt.user_endpoint_config) if rt is not None else warmth._seed_uec(app, "compute")


def spec_of(app: AppCtx, *, command: Any, session_id: str, account: Any, partition: Any, nodes: Any, cores: Any,
            memory_gb: Any, gpus: Any, whole_node: Any, walltime: Any, array: Any, depends_on: Any) -> Spec:
    """submit_job's arguments, checked (rule 7: nothing here may become shell code), and the job's size and rate."""
    if not isinstance(command, str) or not command.strip():
        raise JobRefusal("command is required: the shell command the job runs")
    if len(command) > row_engine.MAX_COMMAND:
        raise JobRefusal(f"command is {len(command):,} characters; at most {row_engine.MAX_COMMAND:,}")
    try:
        session_shell.Session(session_id, app.scratch_root)
    except ValueError as exc:
        raise JobRefusal(str(exc)) from None
    uec = _default_uec(app)
    for name, v in (("partition", partition), ("account", account)):
        if v is not None and (not isinstance(v, str) or not NAME.fullmatch(v)):
            raise JobRefusal(f"invalid {name} {v!r}: must match [A-Za-z0-9_.:-]{{1,64}}")
    part = partition if partition is not None else (uec.get("partition") or None)
    acct = account if account is not None else (uec.get("account") or None)
    if part is not None and not NAME.fullmatch(str(part)):
        part = None
    if acct is not None and not NAME.fullmatch(str(acct)):
        acct = None
    wt = walltime if walltime is not None else (uec.get("walltime") or "00:30:00")
    if not isinstance(wt, str) or not WALLTIME.fullmatch(wt.strip()):
        raise JobRefusal(f"invalid walltime {walltime!r}: HH:MM:SS (or D-HH:MM:SS)")
    wall = float(_parse_hhmmss(wt.strip()))
    if wall <= 0:
        raise JobRefusal("walltime must be more than 0")
    tasks, throttle = 1, None
    if array is not None:
        if not isinstance(array, str) or not _ARRAY.match(array):
            raise JobRefusal(f"invalid array {array!r}: index ranges such as 0-19, 1,3,5 or 0-19%4 (at most 4 at once)")
        tasks, throttle = _array_count(array)
        if tasks > MAX_TASKS:
            raise JobRefusal(f"{tasks:,} array tasks; at most {MAX_TASKS:,}")
    _sizing, bad = resources.requested(cores, memory_gb, gpus, nodes, whole_node)
    if bad:
        raise JobRefusal(bad)
    depends: list[str] = []
    if depends_on is not None:
        if not isinstance(depends_on, list) or not all(isinstance(d, str) and JOB_ID.match(d) for d in depends_on):
            raise JobRefusal("depends_on is a list of job- ids (job-<12 hex>) from submit_job")
        led = _ledger(app)
        for d in depends_on:
            row = led.job(d)
            if row is None or not row.get("native_id"):
                raise JobRefusal(f"depends_on: {d} is not a submitted job in the ledger")
            depends.append(str(row["native_id"]).split(".")[0])
    shape = resources.shape_of(facility_meta(app).partitions, part)
    n = int(nodes or 1)
    # the GPUs asked; none asked: the route's default for this partition (Delta's personal route asks 1 on a GPU
    # partition, which refuses a job that asks none; gpus=0 asks none — review round 2 of the Delta shapes)
    from .terms import default_gpus

    g = int(gpus) if gpus else (default_gpus(app, part) if gpus is None else None)
    slice_ask = whole_node is False or (whole_node is None and (cores is not None or memory_gb is not None))
    if slice_ask and shape is not None and shape.kind == "whole_node":
        raise JobRefusal(f"partition {part!r} hands out whole nodes only: leave cores/memory_gb unset, or pick a "
                         "per-core partition")
    if slice_ask or (whole_node is None and shape is not None and shape.kind == "per_core"):
        c = int(cores) if cores is not None else resources.default_slice_cores(shape, n)
        mem = float(memory_gb) if memory_gb is not None else None
        # a memory above the cores' per-core share: the job asks for the cores it needs (`--cpus-per-task`), the count
        # Slurm would raise it to — so a `srun` in it passes Slurm's own check — and is billed for them (the Anvil
        # live test of 2026-11-10)
        held = resources.cores_for_memory(c, mem, shape) or c
        # no memory asked: the job gets the partition's default per core (DefMemPerCPU, never sent), and a partition
        # that bills memory bills that — costed so, not left unknown (review round 2 of the Delta shapes: a slice on
        # Delta's `cpu` was costed at its 8 CPUs, "the default billing", where Slurm bills 8 × 1000)
        costed, by_default = mem, False
        if mem is None and shape is not None and shape.mem_per_core_mb:
            costed, by_default = held * shape.mem_per_core_mb / 1024, True
        size = resources.Size(nodes=n, whole_node=False, cores=held, memory_gb=costed, memory_default=by_default,
                              gpus=g, send_mem=mem, cores_asked=c if held > c else None,
                              share_mb=resources.enforced_share_mb(shape) if held > c else None)
        # every cap, on the cores the job asks for (review round of #253: only a node's cores were checked, raised or
        # not — a job over MaxCPUsPerNode or its QOS's per-job cap pends and never starts)
        if (over := resources.cores_cap(held, n, shape)) is not None:
            if held > c:
                raise JobRefusal(f"memory_gb={memory_gb!r} needs {held} cores' memory share on partition {part!r} "
                                 f"({size.share_mb} MB each), {over}: such a job pends and never starts — "
                                 f"{resources.less_memory(n, shape)}")
            raise JobRefusal(f"cores={c!r} on partition {part!r} is {over}: such a job pends and never starts — ask "
                             "for fewer cores or another partition")
    else:
        size = resources._whole(n, shape, g)
    got = resources.rate_of(size, shape, scheduler_of(app))
    if got is None:
        raise JobRefusal("the job's cost cannot be bounded (the partition's cores per node are not known): name "
                         "cores= (a slice) or pick a partition whose node size is known")
    rate, unit, per_hour = got
    min_h = shape.min_charge_h if shape is not None else None
    # each task bills its walltime and the charge allowance past it, never below the queue's minimum charge
    per_task = rate * resources.billed_hours(wall, min_h)
    hours = resources.hours_words(wall, min_h)
    basis = (f"{tasks} task{'s' if tasks > 1 else ''} × " if tasks > 1 else "") + f"{rate:g}/h ({per_hour}) × {hours}"
    cmd = command
    if array is not None:
        try:
            cmd = row_engine.substitute(command, {"index": 0}, 0, {"index"})
        except row_engine.BatchRefusal as exc:
            raise JobRefusal(str(exc)) from None
    # the memory the job's header asks: what was asked (a slice's default per core is costed, never sent)
    return Spec(command=cmd, session_id=session_id, account=acct, partition=part, nodes=n,
                whole_node=size.whole_node, cores=size.cores,
                memory_gb=None if size.memory_default else size.memory_gb, gpus=size.gpus,
                walltime_s=wall, tasks=tasks, throttle=throttle, array=array, depends=depends, rate=rate,
                per_task=per_task, worst_case=round(tasks * per_task, 9), basis=basis, min_charge_h=min_h,
                shape=shape, unit=unit)


def terms_of(app: AppCtx, spec: Spec, deadline: float, backstop: str | None,
             script_path: str | None = None) -> JobTerms:
    """The job's terms; its cost line by the one writer every terms model shares (terms.cost_line: the allocation's
    own unit where the registry states one)."""
    line = cost_line(app, billing_cost(_up(spec.worst_case), spec.unit, spec.basis, spec.shape), spec.shape)
    return JobTerms(facility=facility_key(app), scheduler=scheduler_of(app), account=spec.account,
                    partition=spec.partition, nodes=spec.nodes, whole_node=spec.whole_node, cores_per_node=spec.cores,
                    memory_gb=spec.memory_gb, gpus_per_node=spec.gpus, walltime=_hms(spec.walltime_s) or "",
                    tasks=spec.tasks, throttle=spec.throttle, rate=spec.rate, unit=spec.unit,
                    worst_case=_up(spec.worst_case), basis=spec.basis, min_charge_h=spec.min_charge_h,
                    deadline=iso_utc(deadline) or "", script_path=script_path, binds=BINDS,
                    site_backstop=backstop or "none", env=env_mod.info_from_record(spec.env_rec),
                    max_charge=line.max_charge, charge_unit=line.charge_unit, charge_basis=line.charge_basis)


# ---- the frozen job.sh -----------------------------------------------------------------------------------------------

def job_dir(app: AppCtx, job_id: str) -> str:
    return f"{app.scratch_root.rstrip('/')}/jobs/{job_id}"


def facility_directives(app: AppCtx, sched: str) -> list[str]:
    """The facility's own scheduler_options lines that `sched` reads as directives, as its blocks carry them — ALCF's
    `#PBS -l filesystems=home`, without which Polaris's, Aurora's and Crux's qsub refuse every job ("Resource:
    filesystems is required to be set": a Crux submit_job, 2026-12-10). A job's and a swarm's script carry them first,
    so the script's own directives, after them, win any option both set (sbatch and qsub take the last). They never set
    the terms anyway: an SSH entry's lines that would are dropped at read (`CatalogEntry._no_terms_in_extra`), and
    details= that would are refused (`binding._directive_details`)."""
    prefix = adapter_for(sched).directive
    opts = facility_ssh(app).scheduler_options or ""
    return [ln.strip() for ln in str(opts).splitlines() if ln.strip().startswith(prefix + " ")]


def asks_no_requeue(sched: str, spec: Spec) -> bool:
    """Does the job's script ask no rerun (`--no-requeue`, `#PBS -r n`; the ledger's `no_requeue`)? Every job.sh does
    but a PBS array's: OpenPBS and PBS Pro refuse a non-rerunable array at qsub, in either order ("qsub:  cannot
    submit non-rerunable Array Job"; #393 review round 2), so one there stays rerunnable — a rerun may bill a second
    walltime past its worst case (vault `Modules/jobs.md`, Follow-ups). The walltime bound never ends an array."""
    return not (adapter_for(sched).arrays_must_rerun and spec.array)


def node_gpus(spec: Spec) -> int | None:
    """The GPUs each node of a job that holds its nodes whole has, by its partition's registry entry (the ledger's
    `job.node_gpus`): the node telemetry page reads a whole node that sampled none of them as GPUs unknown, never
    "none" (Aurora's Intel GPUs, which no nvidia-smi reads). None for a slice, or where the entry does not say."""
    if not spec.whole_node or spec.shape is None or spec.shape.gpus is None:
        return None
    return int(spec.shape.gpus)


def job_script(app: AppCtx, *, job_id: str, envelope_id: str, spec: Spec, deadline: float,
               steward: str | None = None, steward_host: bool = True) -> str:
    """The job's frozen script: the facility's own directives (`facility_directives`), the header from the terms (every
    value checked: none can become code), the session's cwd and env as they were at submit (copied beside the script
    by the call that writes it), the command (base64), its exit code written beside the script. A Slurm job's
    `--deadline` is DEADLINE_MARK here: the writing call says the deadline in the cluster's own local time (sbatch
    reads it so, and no TZ is forced on sbatch). `steward`: the job's mailbox when a steward was placed for it
    (hpc_bridge.stewards) — its lines (`steward_lines`) start it beside the payload; None, and the script is exactly
    what it was without stewards. `steward_host`: this job may carry its node's shared steward process (the footprint
    rule, stewards.footprint_ok)."""
    sched = scheduler_of(app)
    lines = ["#!/bin/bash", *facility_directives(app, sched)]
    ad = adapter_for(sched)
    match ad.name:
        case "pbs":
            sel = f"{spec.nodes}:ncpus={spec.cores or 1}"
            if spec.memory_gb and spec.whole_node is False:   # a fraction as the MB it is (review G4)
                sel += (f":mem={int(spec.memory_gb)}gb" if float(spec.memory_gb).is_integer()
                        else f":mem={resources.mem_mb(spec.memory_gb)}mb")
            if spec.gpus:
                sel += f":ngpus={spec.gpus}"
            # never rerun (`-r n`, as a swarm's request): PBS's Rerunable defaults to y, and a rerun under the same id
            # would bill a second walltime past the worst case the user confirmed (#368 review round 1) — but an array,
            # which qsub refuses non-rerunable (`asks_no_requeue`)
            lines += [f"#PBS -N hpcb-{job_id}", f"#PBS -l select={sel}", f"#PBS -l walltime={_hms(spec.walltime_s)}"]
            if asks_no_requeue(sched, spec):
                lines.append("#PBS -r n")
            if spec.whole_node:   # one chunk per host, no other job there (resources.WHOLE_NODE_PLACE): PBS counts more
                # CPUs on a node than the catalog's cores, so place=excl alone packed two chunks a host (a slice asks no
                # place: a follow-up of its own, vault `Planned/Resource requests.md`)
                lines.append(f"#PBS -l place={resources.WHOLE_NODE_PLACE}")
            if spec.partition:
                lines.append(f"#PBS -q {spec.partition}")
            if spec.account:
                lines.append(f"#PBS -A {spec.account}")
            if spec.array:
                lines.append(f"#PBS -J {spec.array}")
            if spec.depends:
                lines.append(f"#PBS -W depend=afterok:{':'.join(spec.depends)}")
        case "slurm":
            # never requeued (`--no-requeue`: Slurm's JobRequeue defaults to 1 — a node failure or a preemption reruns
            # it)
            lines += [f"#SBATCH --job-name=hpcb-{job_id}", f"#SBATCH --nodes={spec.nodes}",
                      f"#SBATCH --time={_hms(spec.walltime_s)}", f"#SBATCH --deadline={DEADLINE_MARK}",
                      "#SBATCH --no-requeue"]
            if spec.partition:
                lines.append(f"#SBATCH --partition={spec.partition}")
            if spec.account:
                lines.append(f"#SBATCH --account={spec.account}")
            if spec.whole_node:
                lines.append("#SBATCH --exclusive")
            else:
                lines += ["#SBATCH --ntasks-per-node=1", f"#SBATCH --cpus-per-task={spec.cores or 1}"]
                if spec.memory_gb:   # a fraction as the MB it is (review G4: 1.5 GB had asked for 2)
                    lines.append(f"#SBATCH --mem={int(spec.memory_gb)}G" if float(spec.memory_gb).is_integer()
                                 else f"#SBATCH --mem={resources.mem_mb(spec.memory_gb)}M")
            if spec.gpus:
                lines.append(f"#SBATCH --gres=gpu:{spec.gpus}")
            if spec.array:
                lines.append(f"#SBATCH --array={spec.array}")
            if spec.depends:
                lines.append(f"#SBATCH --dependency=afterok:{':'.join(spec.depends)}")
        case _:
            assert_never(ad.name)
    b64 = shlex.quote(base64.b64encode(spec.command.encode()).decode())
    sw = (steward_lines(job_id, steward, spec.walltime_s, host_ok=steward_host, whole_node=bool(spec.whole_node))
          if steward is not None else None)
    if sw is not None:
        lines.append(sw[0])   # the job script's start, first after the directives
    lines += [
        f"# hpc-bridge {job_id} (envelope {envelope_id}): frozen when it was written; its sha256 is on the ledger",
        f"__hpcb_dir={row_engine.quoted_dir(job_dir(app, job_id))}",
        '__hpcb_task="${SLURM_ARRAY_TASK_ID:-${PBS_ARRAY_INDEX:-}}"',
    ]
    if spec.array:
        lines.append(f'{row_engine.FIELD_VAR}index="$__hpcb_task"; export {row_engine.FIELD_VAR}index')
    if sw is not None:
        lines += sw[1]   # the steward started, before the scrub, the cwd and the session's env
    if samples_every_node(spec, steward, steward_host):   # a sampler on each of its nodes (#395), beside the steward
        lines += sampler_lines(job_id, str(steward), spec.walltime_s, sched=sched, nodes=spec.nodes, gpus=spec.gpus,
                               whole_node=bool(spec.whole_node))
    scrub = session_shell.ENDPOINT_VENV_SCRUB.rstrip("\n").split("\n")
    lines += [
        "# hpc-bridge's own endpoint venv is never the job's (session_shell.ENDPOINT_VENV_SCRUB)",
        *scrub,
        "# the session's cwd and env as they were when the job was submitted (copied beside it then, read-only)",
        'if [ -f "$__hpcb_dir/session.cwd" ]; then cd "$(cat "$__hpcb_dir/session.cwd")" 2>/dev/null '
        '|| cd "$__hpcb_dir"; else cd "$__hpcb_dir"; fi',
        '[ -f "$__hpcb_dir/session.env" ] && . "$__hpcb_dir/session.env"',
        *scrub,
    ]
    if spec.env_rec:   # block environments: the job's env, frozen in the script (so in its hash); refused: exit 88
        # its refusal writes the job's own mark beside the script, carrying the job's nonce (made from its record's
        # secret, so a restarted server reads it too): status says the job ran nothing, and why (review SS2)
        lines += ["# the job's env (block environments): activated after the session's, before the command",
                  '__hb_env_mark="$__hpcb_dir/env_refused${__hpcb_task:+.$__hpcb_task}"',
                  *env_mod.activation_sh(env_mod.activation_of(spec.env_rec),
                                         env_mod.nonce_for(spec.env_rec, job_id)).rstrip("\n").split("\n")]
    lines += [
        f'( eval "$(printf %s {b64} | base64 --decode)" )',
        "__hpcb_rc=$?",
        'echo "$__hpcb_rc" > "$__hpcb_dir/exit_code${__hpcb_task:+.$__hpcb_task}"',
        *(sw[2] if sw is not None else []),   # a steward that registered reports the exit code first
        'exit "$__hpcb_rc"',
    ]
    return "\n".join(lines) + "\n"


STEWARD_WAIT_S = 15   # the most job.sh waits for a registered steward to report the exit, by the clock
STEWARD_KEEP_S = 5    # how often a job's keeper looks that its node's shared steward process still runs…
STEWARD_KEEP_MAX_S = 300   # …backing off, doubling, never past this, while its attaches leave no node process it sees
ATTACH_STOP = 3       # the attach's exit status for "no node process can run here" (counterpart.ATTACH_STOP): it stops
WHOLE_NODE_VAR = "HPCB_WHOLE_NODE"   # the attach's word that its job holds its nodes alone (counterpart.WHOLE_NODE_VAR)


def steward_lines(job_id: str, mailbox: str, walltime_s: float, *,
                  host_ok: bool = True, whole_node: bool = False) -> tuple[str, list[str], list[str]]:
    """The job.sh lines of a job's steward (vault `Planned/Stewards.md` §7, §15): (the job script's start, first after
    the directives; its start; and the wait, after the exit code is written, for a steward that registered THIS run
    (`steward.up`) to report it — `steward.done`, which the node's process writes once its report went — never more
    than STEWARD_WAIT_S by the clock: `date +%s`, so the bound holds whatever the loop's own cost). Ids and paths only,
    never a value: the token is in the facility home's 0600 file. A steward that fails to start or never registers
    costs the payload nothing. An earlier run's markers are removed first (a requeued job runs the same script in the
    same directory).

    Its start (step 6): the job's steward is an AGENT of its node's ONE shared steward process, never a process of its
    own. A background subshell of the batch shell — the KEEPER, run only where the node program is installed, its output
    to steward.log beside the script — runs `counterpart.py --role steward --attach`, which hands the node's spool this
    job's request (its mailbox, record, directory, the job script's pid) and either leaves (a node process runs: it
    takes the request) or becomes the node's process. With `host_ok` (the footprint rule: this job may carry the
    node's process) the keeper stays, a sleeping subshell, and every STEWARD_KEEP_S looks that the node's process still
    runs (`nodes/<node>/host.pid`, the node's name taken once from `uname -n` — the node program's own, never
    `$HOSTNAME`, which bash keeps when sbatch exports the login node's); when it does not — the job that carried it
    ended, and the scheduler killed what it left — it starts the next one, which takes every job's agent over as the
    same agent. While its attaches leave no node process it can see, it backs off, doubling, its wait never past
    STEWARD_KEEP_MAX_S — slept in slices of STEWARD_KEEP_S, each looking that the job script still runs, so the keeper
    outlives it by one slice at most; an attach that says none can run here (ATTACH_STOP: no spool, or a home that
    takes no lock) ends its looks. Without `host_ok` the
    keeper attaches once and is gone: the job's steward runs once a job that may carry the node's process starts one
    there.
    The keeper ignores TERM and INT (the node's process may serve other jobs) and ends with the job script, or once the
    job's report went.

    Once the steward started, the script traps TERM and INT, noting which came (`__hpcb_sig`): a TERM that comes with
    a grace — the walltime's (TERM, then KillWait), a preemption's, PBS's qdel (TERM, then kill_delay) — reaches every
    process of the job, and where Slurm tracks them by cgroup (`proctrack/cgroup`, Anvil) the batch script's exit
    ends its step and kills what is left in it, the steward before it pushed its `ending`. (A plain Slurm scancel
    gives no TERM first: it kills the step's processes at once — live on Anvil, 2026-12-14, a trapped batch shell
    never ran its next line — so on a cancel the steward reports nothing and the scheduler's CANCELLED is the record.)
    Trapped, bash defers the signal until the payload's
    subshell (which takes the default action: traps are reset in a subshell) has died of it; the script then writes the
    exit code and waits for the steward's report as after any exit — at most STEWARD_WAIT_S, inside the scheduler's
    KillWait — and then, the trap removed, sends itself the same signal: it dies of it exactly as it would with no
    steward, so the scheduler records what it records today (a qdel'd PBS job's Exit_status 271, CANCELLED; Slurm's
    ExitCode 0:15) — never a normal exit 143, which PBS records as FAILED (review round 4: R3, the same states with
    stewards on or off). It delays the script's death by the steward's report, nothing more. A payload that handles or
    ignores TERM is waited for as before (bash runs the trap only once it exits), so it gets the scheduler's grace
    (KillWait, kill_delay) before its KILL, as the scheduler intends; nothing of hpc-bridge's runs past it. The TERM
    trap also notes the signal beside the script (`steward.term`, its time): the node's process may run in another
    job's allocation, so the scheduler's SIGTERM to THIS job reaches its steward through that file."""
    if not JOB_ID.match(job_id):
        raise JobRefusal(f"invalid job id {job_id!r}")
    box = str(uuid.UUID(mailbox))
    nh = f'"$HOME/{node_install.COUNTERPART_DIR}"'
    marks = " ".join(f'"$__hpcb_m.{m}$__hpcb_s"' for m in ("up", "done", "term", "state"))
    head = (f'__hpcb_sw=; __hpcb_sig=; __hpcb_nh={nh}; __hpcb_m="$__hpcb_dir/steward"; '
            f'__hpcb_s="${{__hpcb_task:+.$__hpcb_task}}"; rm -f {marks}')
    # a whole-node job (#395): its sampler counts every GPU on the node as the job's (counterpart.WHOLE_NODE_VAR). An
    # environment word, never a flag: a node program installed by an older hpc-bridge ignores it, where an unknown flag
    # would stop its steward
    attach = (f"{WHOLE_NODE_VAR}=1 " if whole_node else "") + (
              '"$__hpcb_nh/venv/bin/python" "$__hpcb_nh/counterpart.py" --role steward --attach '
              f'--mailbox {box} --record {job_id} --payload --walltime-s {int(walltime_s)} --t0 "$__hpcb_t0" '
              '--dir "$__hpcb_dir" --batch "$1"' + (" --host-ok" if host_ok else ""))
    if host_ok:   # the keeper stays: it starts the node's process whenever none runs, until this job's report went
        # its wait between looks is slept in slices of STEWARD_KEEP_S, each looking that the job script still runs:
        # backed off or not, the keeper outlives its job script by one slice at most
        keep = ("__hpcb_keep() { trap '' TERM INT; local p x up h i s n=0 "
                f'w={STEWARD_KEEP_S}; h="$__hpcb_nh/nodes/$(uname -n)/host.pid"; '
                'while kill -0 "$1" 2>/dev/null && [ ! -e "$__hpcb_m.done$__hpcb_s" ]; do p=; up=; '
                '[ -r "$h" ] && read -r p x <"$h"; '
                'case "$p" in ""|*[!0-9]*) ;; *) kill -0 "$p" 2>/dev/null && up=1;; esac; '
                f'[ -z "$up" ] || w={STEWARD_KEEP_S}; '
                'if [ "$n" = 0 ] || [ -z "$up" ]; then '
                f'[ "$n" = 0 ] || w=$((w * 2)); [ "$w" -le {STEWARD_KEEP_MAX_S} ] || w={STEWARD_KEEP_MAX_S}; '
                f'{attach}; [ "$?" = {ATTACH_STOP} ] && return 0; fi; n=1; i=$w; '
                f'while [ "$i" -gt 0 ] && kill -0 "$1" 2>/dev/null; do s={STEWARD_KEEP_S}; [ "$i" -ge "$s" ] || s=$i; '
                'sleep "$s"; i=$((i - s)); done; done; }')
    else:         # it may not carry the node's process: one attach, and gone
        keep = f"__hpcb_keep() {{ trap '' TERM INT; {attach}; }}"
    start = ('if [ -x "$__hpcb_nh/venv/bin/python" ] && [ -f "$__hpcb_nh/counterpart.json" ]; then '
             '__hpcb_keep $$ </dev/null >>"$__hpcb_m$__hpcb_s.log" 2>&1 & __hpcb_sw=$!; '
             "trap '__hpcb_sig=TERM; date +%s >\"$__hpcb_m.term$__hpcb_s\"' TERM; trap '__hpcb_sig=INT' INT; fi")
    # after the wait: a signal the trap held back is sent again, the trap removed, so the script dies of it as it would
    # have with no steward (and the scheduler records the same end)
    wait = (f'if [ -n "$__hpcb_sw" ] && [ -e "$__hpcb_m.up$__hpcb_s" ]; then '
            f'__hpcb_end=$(( $(date +%s) + {STEWARD_WAIT_S} )); while [ ! -e "$__hpcb_m.done$__hpcb_s" ] && '
            '[ "$(date +%s)" -lt "$__hpcb_end" ]; do sleep 0.1; done; fi; '
            'if [ -n "$__hpcb_sig" ]; then trap - "$__hpcb_sig"; kill -s "$__hpcb_sig" $$; fi')
    return ("__hpcb_t0=$(date +%s.%N)",
            ["# the job's steward: an agent of its node's ONE shared steward process, never a Compute task — a keeper "
             "(a background subshell) hands the node this job's request and starts the node's process where none runs. "
             "Once it runs, a TERM or INT is held until the payload dies of it and the steward reports (at most 15 s)",
             head, keep, start],
            ["# a steward that registered reports the exit code (steward.done): wait for it, never more than 15 s; "
             "then a signal held back ends this script as it would have", wait])


def samples_every_node(spec: Spec, steward: str | None, steward_host: bool) -> bool:
    """Does the job's script start a sampler on each of its nodes (#395; the ledger's `job.node_samplers`)? Every job
    of several nodes whose steward was placed (stewards on, its facility's nodes may reach the exchange) and which may
    carry a node process (the footprint rule, `stewards.footprint_ok`: a sampler is one, ~80 MB on each node — the
    rule that lets its first node carry the steward's). The baseline at every size: no limit on how many nodes."""
    return steward is not None and steward_host and spec.nodes > 1


# what job.sh greps the facility home's counterpart.py for before it launches a sampler: the role's entry in its ROLES
# (an older node program has none, and its refusal would land in the user's .e under pbsdsh: review round 2, N1)
SAMPLER_ROLE_MARK = '"sampler": run_sampler'


def sampler_lines(job_id: str, mailbox: str, walltime_s: float, *, sched: str, nodes: int, gpus: int | None = None,
                  whole_node: bool = False) -> list[str]:
    """The job.sh lines that start a sampler on every node of a multi-node job (#395; vault `Planned/Node telemetry.md`
    §1c): `counterpart.py --role sampler` (its process, its lifetime and what it sends: hpc_bridge.counterpart's sampler
    role), one per node, started INSIDE the job by its scheduler's own launcher — never ssh, never nohup — so the
    scheduler ends them with the job, normally, cancelled or at its walltime, as it ends the job's own processes:

    - Slurm 22.05 or later (`srun --version`): one job step, `srun --overlap --ntasks-per-node=1` over the job's nodes.
      `--overlap` there shares every resource with the job's other steps, so the user's own `srun` starts at once and is
      never queued behind it (`--cpus-per-task=1`; its node's GPUs where the job asked some, `--gres`, shared too, so
      nvidia-smi sees them under device constraints). Before 22.05 `--overlap` overlapped only steps that asked for it
      too, so a user's step over every core could wait for the job's whole walltime: there, no sampler (said in
      `samplers.log`), and its other nodes stay "not sampled".
    - PBS: `mpiexec -n <its hosts> --ppn 1` where `mpiexec` is Cray PALS's (ALCF's Polaris, Aurora, Crux: its path
      under a `pals` directory, or PALS's `palstat` beside it) — PALS ends a launch's ranks with its job; else `pbsdsh`
      (on every vnode of the job: TM tasks, which the mom kills with the job). OpenPBS's own `mpiexec` wrapper is not
      PALS's and is not used. Neither present: no sampler, said in `samplers.log`.

    Fixed per scheduler, never a registry field: the registry models a facility's scheduler, not its launchers (a
    swarm's launcher is not in it either), and the one choice within PBS is read from the node itself.

    Only where the job's keeper started (the node program is installed: `__hpcb_sw`), counterpart.json names a
    sampling period (telemetry on: the switch is the facility home's, as the stewards' is) and the installed
    counterpart.py has the sampler role (SAMPLER_ROLE_MARK: an older one would refuse it); otherwise `samplers.log`
    says which, as the page's words for its nodes not sampled promise (telemetry.SAMPLERS_SILENT). An earlier run's
    exit code and launcher pid are removed first, so any exit code a sampler finds is this run's. The launch starts
    one on EVERY node, the job script's own included: the one there idles (the steward samples that node), so no
    launcher's rule for a task that exits early (Slurm's WaitTime, an MPI launcher's abort) touches the others. The
    launcher runs in the background, never waited on, `disown`ed (no job-status line in the user's stderr), and its
    pid goes beside job.sh (`samplers[.<task>].pid`): a steward's checkpoint signals the payload, never the launcher
    (counterpart.payload_targets). The launcher's own words go to `samplers[.<task>].log`, each sampler's to its own
    `sampler.<host>[.<task>].log`. Ids and paths only, never a value."""
    if not JOB_ID.match(job_id):
        raise JobRefusal(f"invalid job id {job_id!r}")
    box = str(uuid.UUID(mailbox))
    cmd = ('"$__hpcb_nh/venv/bin/python" "$__hpcb_nh/counterpart.py" --role sampler '
           f'--mailbox {box} --record {job_id} --dir "$__hpcb_dir" --lead "$(uname -n)" '
           f'--walltime-s {int(walltime_s)} --t0 "$__hpcb_t0" ${{__hpcb_task:+--task "$__hpcb_task"}}'
           + (" --whole-node" if whole_node else ""))
    log = '"$__hpcb_dir/samplers$__hpcb_s.log"'
    out = f"</dev/null >>{log} 2>&1 & __hpcb_lp=$!"
    ad = adapter_for(sched)
    match ad.name:
        case "pbs":
            launch = [
                '  __hpcb_nn=$(( $(sort -u "$PBS_NODEFILE" | wc -l) )); __hpcb_px=',
                '  __hpcb_mx=$(command -v mpiexec 2>/dev/null)',
                '  case "$__hpcb_mx" in */pals/*) __hpcb_px=1;; '
                '?*) [ -x "${__hpcb_mx%/*}/palstat" ] && __hpcb_px=1;; esac',
                '  if [ -n "$__hpcb_px" ]; then',
                f'    mpiexec -n "$__hpcb_nn" --ppn 1 {cmd} {out}',
                "  elif command -v pbsdsh >/dev/null 2>&1; then",
                f"    pbsdsh -- {cmd} {out}",
                '  else echo "no launcher (neither PALS mpiexec nor pbsdsh): no sampler on its other nodes" '
                f'>>{log}; fi',
            ]
        case "slurm":
            gres = f" --gres=gpu:{int(gpus)}" if gpus else ""
            launch = [
                # its Slurm's version: `srun --version` says `slurm 23.11.4` (or `slurm-wlm …`): major and minor
                "  __hpcb_sv=$(srun --version 2>/dev/null | sed -n "
                "'s/^[^0-9]*\\([0-9][0-9]*\\)\\.\\([0-9][0-9]*\\).*/\\1 "
                "\\2/p' | head -n 1); __hpcb_sa=${__hpcb_sv% *}; __hpcb_sb=${__hpcb_sv#* }",
                '  if [ -n "$__hpcb_sv" ] && { [ "$__hpcb_sa" -gt 22 ] || { [ "$__hpcb_sa" -eq 22 ] && '
                '[ "$__hpcb_sb" -ge 5 ]; }; }; then',
                f"    srun --overlap --nodes={int(nodes)} --ntasks={int(nodes)} --ntasks-per-node=1 "
                f"--cpus-per-task=1{gres}"
                f" --kill-on-bad-exit=0 --input=none --output=/dev/null --job-name=hpcb-samplers {cmd} {out}",
                '  else echo "Slurm ${__hpcb_sv:-of unknown version} is older than 22.05, whose --overlap overlaps '
                "only steps that ask for it too (a sampler step could hold the job's own srun): no sampler on its "
                "other nodes"
                f'" >>{log}; fi',
            ]
        case _:
            assert_never(ad.name)
    return ["# a sampler on every node of this job (#395), started by its scheduler's own launcher as part of the job, "
            "so the scheduler ends them with it; never resources the job's own steps need; the one on this node idles",
            'rm -f "$__hpcb_dir/exit_code$__hpcb_s" "$__hpcb_dir/samplers$__hpcb_s.pid"; __hpcb_lp=; __hpcb_why=',
            'if [ -z "$__hpcb_sw" ]; then __hpcb_why="the node program is not installed here"',
            'elif ! grep -q \'"telemetry_s"\' "$__hpcb_nh/counterpart.json" 2>/dev/null; then '
            '__hpcb_why="telemetry is off (counterpart.json names no sampling period)"',
            f"elif ! grep -q '{SAMPLER_ROLE_MARK}' \"$__hpcb_nh/counterpart.py\" 2>/dev/null; then "
            '__hpcb_why="the node program installed here is an older one, with no sampler role"; fi',
            f'if [ -n "$__hpcb_why" ]; then echo "no sampler on its other nodes: $__hpcb_why" >>{log}; else',
            *launch, "fi",
            'if [ -n "$__hpcb_lp" ]; then echo "$__hpcb_lp" >"$__hpcb_dir/samplers$__hpcb_s.pid"; '
            'disown "$__hpcb_lp" 2>/dev/null; fi']


_LOCAL_TIME = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}$")


def local_time_sh(t: float) -> str:
    """Shell that sets `__dl` to time `t` in the cluster's own local time — Slurm reads `--deadline` in it, and no TZ is
    forced on sbatch (it would reach the job): GNU `date -d @N`, else BSD `date -r N`; empty when neither says it."""
    ep = math.floor(t)
    return f"__dl=$(date -d @{ep} +%Y-%m-%dT%H:%M:%S 2>/dev/null || date -r {ep} +%Y-%m-%dT%H:%M:%S 2>/dev/null)"


async def write_job_script(app: AppCtx, job_id: str, text: str, *, session_id: str | None = None,
                           deadline: float | None = None) -> tuple[str, str]:
    """Write `text` as the job's job.sh ONCE (noclobber: an existing one is never replaced), with the session's cwd and
    env copied beside it as they are now (review A7: a queued job runs with what it was submitted with), and its
    DEADLINE_MARK said in the cluster's local time. Returns (its path on the facility, its sha256 as the facility read
    it — checked against what was meant)."""
    if not JOB_ID.match(job_id):
        raise JobRefusal(f"invalid job id {job_id!r}")
    d = row_engine.quoted_dir(job_dir(app, job_id))
    b64 = shlex.quote(base64.b64encode(text.encode()).decode())
    marked = DEADLINE_MARK in text
    local = ""
    put = f"printf %s {b64} | base64 --decode > job.sh"
    if marked:
        if deadline is None:
            raise JobRefusal("job.sh carries a deadline and none was given")
        local = (f"{local_time_sh(deadline)}; case \"$__dl\" in "
                 "[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]T[0-9][0-9]:[0-9][0-9]:[0-9][0-9]) ;; "
                 '*) echo "HPCB_WRITE_FAILED the facility could not say the deadline in its local time"; exit 0;; '
                 "esac; ")
        put = f'printf %s {b64} | base64 --decode | sed "s/{DEADLINE_MARK}/$__dl/" > job.sh'
    copy = ""
    if session_id is not None:
        sd = session_shell.Session(session_id, app.scratch_root).quoted_state_dir()
        copy = (f"__sd={sd}; for __f in cwd env; do if [ -f \"$__sd/.$__f\" ]; then "
                'cp "$__sd/.$__f" "session.$__f" && chmod 400 "session.$__f"; fi; done; ')
    cmd = (f"umask 077; d={d}; mkdir -p \"$d\" && cd \"$d\" "
           '|| { echo "HPCB_WRITE_FAILED cannot create $d"; exit 0; }; '
           'if [ -e job.sh ]; then echo "HPCB_JOB_EXISTS $(pwd)/job.sh"; exit 0; fi; '
           + local + copy +
           # noclobber, and the shell's own error kept (review round 1: `2>/dev/null` had read a permission or quota
           # failure as "exists"). "exists" only on bash's own noclobber refusal (the check above rules out one there
           # before); any other failure is what the shell said, and the partial job.sh this write made — the exclusive
           # create succeeded, then a full disk or quota cut the write short — goes (review round 2)
           f"__hpcb_e=$( ( set -C; {put} ) 2>&1 ) || {{ "
           '__hpcb_e=$(printf %s "$__hpcb_e" | tr "\\n\\r\\t" "   " | cut -c1-200); '
           'case "$__hpcb_e" in *"cannot overwrite existing file"*) echo "HPCB_JOB_EXISTS $(pwd)/job.sh"; exit 0;; '
           'esac; rm -f job.sh; '
           'echo "HPCB_WRITE_FAILED ${__hpcb_e:-the write failed and the shell said nothing}"; exit 0; }; '
           'h=$( (sha256sum job.sh 2>/dev/null || shasum -a 256 job.sh) | cut -c1-64); '
           'echo "HPCB_JOB_SH $(pwd)/job.sh $h ${__dl:-}"')
    try:
        out = await _login(app, cmd)
    except EndpointChanged:   # not sent: the call's endpoint went (its caller releases the reservation)
        raise
    except TimeoutError as exc:   # the channel gave up waiting for it: no answer
        raise LoginUnanswered(f"hpc-bridge's login channel did not answer ({type(exc).__name__}: {exc})"[:600]) \
            from exc
    except Exception as exc:   # the channel failed: a verdict, in its own words (a login's with how to sign in)
        if (signin := _login_words(exc=exc)) is not None:
            raise LoginRefusal(f"job.sh could not be written: {signin}"[:1000]) from exc
        raise JobRefusal(f"job.sh could not be written: the login channel failed — {_hpc_bridge_error(exc)}"[:1000]) \
            from exc
    raw = _text(out)
    if (m := re.search(r"HPCB_JOB_EXISTS (\S+)", raw)) is not None:
        raise JobRefusal(f"job.sh could not be written: {m.group(1)} exists (a job's script is written once and "
                         "never replaced)")
    m = re.search(r"HPCB_JOB_SH (\S+) ([0-9a-f]{64})(?: (\S+))?", raw)
    if m is None:
        if (why := re.search(r"HPCB_WRITE_FAILED (.*)", raw)) is not None:
            raise JobRefusal(f"job.sh could not be written: {why.group(1).strip()}")
        if _no_answer(out):   # submit_job: busy, the same call later
            raise LoginUnanswered(_no_answer_words(out)[:1200])
        if (signin := _login_words(out)) is not None:
            raise LoginRefusal(f"job.sh could not be written: {signin}"[:1000])
        raise JobRefusal(f"job.sh could not be written: {_outcome_words(out)}"[:1000])
    meant = text
    if marked:
        if not m.group(3) or not _LOCAL_TIME.match(m.group(3)):
            raise JobRefusal("job.sh's deadline could not be said in the cluster's local time")
        meant = text.replace(DEADLINE_MARK, m.group(3))
    want = hashlib.sha256(meant.encode()).hexdigest()
    if m.group(2) != want:
        raise JobRefusal(f"job.sh on the facility does not hash as written ({m.group(2)[:12]} ≠ {want[:12]})")
    return m.group(1), want


def _receipts_in(sched: str, text: str) -> list[str]:
    """The job ids a REAL sbatch / qsub printed for the jobs it took, in order (`text`: that submit's own output — the
    hand submit's mark file, or the frozen job's sbatch — never a command's stdout)."""
    pat = _RECEIPTS[adapter_for(sched).name]
    out: list[str] = []
    for m in pat.finditer(text or ""):
        nid = next((g for g in m.groups() if g), None)
        if nid and NATIVE_ID.fullmatch(nid) and nid not in out:
            out.append(nid)
    return out


def submit_cmd(app: AppCtx, job_id: str, path: str, spec: Spec) -> str:
    """The login-shape command that sbatch's / qsub's the frozen script, its exit code marked."""
    d = row_engine.quoted_dir(job_dir(app, job_id))
    q = shlex.quote(path)
    ad = sched_of(app)
    match ad.name:
        case "pbs":
            return f"cd {d} && qsub -o {d}/pbs.out -j oe {q} 2>&1; echo \"HPCB_SUBMIT_RC=$?\""
        case "slurm":
            pattern = "slurm-%A_%a.out" if spec.array else "slurm-%j.out"
            return f"cd {d} && sbatch --parsable --output={d}/{pattern} {q} 2>&1; echo \"HPCB_SUBMIT_RC=$?\""
        case _:
            assert_never(ad.name)


def submit_receipt(app: AppCtx, raw: str) -> str | None:
    """What a submit's output says: its native id; "" — the scheduler refused it; None — its fate is unknown (no
    answer, or a 0 exit with no receipt: review A8)."""
    rc = re.search(r"HPCB_SUBMIT_RC=(\d+)", raw)
    if rc is None:
        return None
    if rc.group(1) != "0":
        return ""
    got = _receipts_in(scheduler_of(app), raw.split("HPCB_SUBMIT_RC=")[0])
    return got[0] if got else None


async def _submit_script(app: AppCtx, job_id: str, path: str, spec: Spec) -> tuple[str | None, str]:
    """sbatch / qsub the frozen script. (native id; "" — the scheduler refused it; None — its fate is unknown: no
    answer, or a 0 exit with no receipt (review A8): the meter finds it by its name)."""
    raw = _text(await _login(app, submit_cmd(app, job_id, path, spec)))
    return submit_receipt(app, raw), raw


# ---- finding and opening the envelope --------------------------------------------------------------------------------

def _account_ok(e: dict[str, Any], account: str | None) -> bool:
    allowed = json.loads(e.get("accounts") or "[]")
    return (account or "") in allowed if allowed else (e.get("account") or "") == (account or "")


def _owner_alive(app: AppCtx, e: dict[str, Any]) -> bool:
    led = _ledger(app)
    owner = led.envelope_owner(e)
    me = batch.owner_of(app)
    if (owner.host, owner.pid) == (me.host, me.pid) and e.get("approved_by") != app.session_token:
        return True   # another session in this very process (tests; a second AppCtx)
    return led.holder_alive(owner)


def covers(e: dict[str, Any], agent_id: str) -> bool:
    """Swarm phase 2: does this envelope's yes cover a call whose consent key is `agent_id` (`Agent.consent`: its
    conversation's, else the agent's id; "" the implicit agent)? It covers every agent of the conversations whose yes
    approved it (`envelope.agents`); none recorded (an envelope from before agents were told apart), the implicit
    agent (agents.yes_covers). Another conversation's use needs its own yes."""
    return yes_covers(json.loads(e.get("agents") or "[]"), agent_id)


def add_agent(app: AppCtx, e: dict[str, Any], agent_id: str, *, only: bool = False) -> None:
    """Record an agent's own yes to envelope `e` (`only`: the yes that opened or rebound it — it alone)."""
    agents = [] if only else json.loads(e.get("agents") or "[]")
    if agent_id not in agents:
        _ledger(app).update_envelope(e["id"], agents=json.dumps([*agents, agent_id]))


def another_agents_envelope(e: dict[str, Any], what: str) -> str:
    return (f"This session's budget envelope {e['id']} was approved by a yes given before this conversation began, "
            f"or outside it, which covers that conversation's {what} only. Nothing was started for this call: ask your "
            "user, then call again with confirm_spend=True (their yes then covers this conversation too).")


def find_envelope(app: AppCtx, account: str | None) -> tuple[dict[str, Any] | None, dict[str, Any] | None]:
    """(this session's admitting envelope for the account, another session's that is ownerless — offered again). A
    swarm's envelope is never offered (`_a_swarms`): it is the swarm's own budget, not a session's."""
    envs = [e for e in _ledger(app).envelopes(facility=facility_key(app), states=ENVELOPE_ADMITTING)
            if _account_ok(e, account) and float(e["deadline"]) > _now()]
    mine = next((e for e in envs if e.get("approved_by") == app.session_token), None)
    orphan = next((e for e in envs if e.get("approved_by") != app.session_token and not _a_swarms(app, e)
                   and not _owner_alive(app, e)), None)
    return mine, orphan


def _a_swarms(app: AppCtx, e: dict[str, Any]) -> bool:
    """Is envelope `e` a swarm's (approved by a swarm the ledger records: swarm_sched opens it with the swarm id)? Its
    owner is the server that runs the swarm, and once that server restarts the owner is gone — yet the swarm's
    lifecycle owns it (taken over with the swarm, closed with it), so no later session may take it as an orphan (review
    of 2026-12-06: a yes had rebound it, and the swarm's close then left it open). One an older server already rebound
    to a session carries that session's id, so it is known by what it holds: a swarm's job (`source` swarm)."""
    led = _ledger(app)
    return (led.swarm(str(e.get("approved_by") or "")) is not None
            or any(j.get("source") == "swarm" for j in led.jobs(envelope_id=e["id"])))


def _ceiling_room(app: AppCtx, accounts: list[str], unit: str, *, except_id: str | None = None
                  ) -> tuple[float | None, float, str | None]:
    """(the ceiling, the most that is open on this facility on any of `accounts` — every account an envelope admits
    counts (review B7), each at its cap or what it holds when more, a draining one at what it holds
    (`Ledger.ceiling_share`, read from its jobs) —, without `except_id`; and why a cap in `unit` cannot be added to it
    at all — the ceiling or an open envelope counts another unit (`unit_clash`) — else None). The transaction that
    opens or widens checks it again (the race)."""
    top = ceiling()
    if top is None:
        return None, 0.0, None
    led = _ledger(app)
    envs = [e for e in led.envelopes(facility=facility_key(app), states=("open", "exhausted", "draining"))
            if e["id"] != except_id]
    clash = unit_clash(envs, accounts=accounts or [""], unit=unit, ceiling_unit=ceiling_unit(), ceiling=top)
    return top, max((sum(led.ceiling_share(e) for e in envs if a in envelope_accounts(e)) for a in accounts or [""]),
                    default=0.0), clash


def _over_ceiling(app: AppCtx, accounts: list[str], unit: str, cap: float, *,
                  except_id: str | None = None) -> JobStatus | None:
    """The ceiling's refusal of a cap of `cap` `unit` on `accounts`, or None when it fits (or none is set). One set but
    unreadable refuses every cap (`ceiling_unreadable`)."""
    if (why := ceiling_unreadable()) is not None:
        return JobStatus(phase="refused", reason="envelope_ceiling", notice=f"Refused: {why}. Nothing was submitted.")
    top, open_caps, clash = _ceiling_room(app, accounts, unit, except_id=except_id)
    if top is None or (clash is None and open_caps + cap <= top + 1e-9):
        return None
    return _ceiling_refusal(top, open_caps, cap, unit, clash)


OPEN_NOT_FINITE = ("an envelope open on this facility and account counts a cap or a hold that is not a finite number "
                   "(an earlier version could store one), so nothing fits under the ceiling until it is closed: "
                   "status() lists the envelopes, and cancel('env-…', 'drain') closes one")


def _ceiling_refusal(top: float, open_caps: float, cap: float, unit: str, clash: str | None = None) -> JobStatus:
    head = (f"Refused: the operator's ceiling HPC_BRIDGE_ENVELOPE_MAX is {fig(top)} {ceiling_unit()} for the SUM of "
            "open envelopes on this facility and account")
    if clash is not None:
        return JobStatus(phase="refused", reason="envelope_ceiling",
                         notice=f"{head}; {clash}. Nothing was submitted.")
    if not math.isfinite(open_caps):   # a leftover envelope at cap inf (main's cap-raise yes): no figure fits, said so
        return JobStatus(phase="refused", reason="envelope_ceiling",
                         notice=f"{head}; {OPEN_NOT_FINITE}. Nothing was submitted.")
    left = max(0.0, top - open_caps)
    return JobStatus(phase="refused", reason="envelope_ceiling",
                     notice=(f"{head}; {fig(open_caps)} is open already, so {fig_down(left)} is left under it and an "
                             f"envelope of {fig(cap)} {unit} does not fit. Ask the user for a cap of at most "
                             f"{fig_down(left)}, or close another envelope first. Nothing was submitted."))


def check_envelope(req: EnvelopeRequest) -> None:
    """An envelope's figures as the agent sent them (submit_job's and open_campaign's): a cap or deadline_hours that is
    not a finite number, or a cap past any allocation (MAX_CAP), is refused by name (JobRefusal), before anything is
    read or proposed. On main a NaN or infinite cap raised while its figures were said, and a yes raising an open
    envelope's cap to inf stored it — an envelope that then admitted every job; 1e307 overflowed every display."""
    cap_words = f"the most the envelope may hold, in the facility's unit (the terms name it), at most {fig(MAX_CAP)}"
    for name, v, allowed in (
            ("cap", req.cap, cap_words),
            ("deadline_hours", req.deadline_hours, f"hours, more than 0 and at most {int(MAX_DEADLINE_H)}")):
        if v is not None and not math.isfinite(float(v)):
            raise JobRefusal(f"{name} {v!r} is not a finite number: {allowed}")
    if req.cap is not None and float(req.cap) > MAX_CAP:
        raise JobRefusal(f"cap {req.cap!r} is more than any allocation holds: {cap_words}")


def _deadline_hours(req: EnvelopeRequest) -> float:
    h = DEFAULT_DEADLINE_H if req.deadline_hours is None else float(req.deadline_hours)
    if not 0 < h <= MAX_DEADLINE_H:
        raise JobRefusal(f"the envelope's deadline must be within {int(MAX_DEADLINE_H)} hours and in the future "
                         f"(deadline_hours={req.deadline_hours!r}); the default is {int(DEFAULT_DEADLINE_H)}")
    return h


def _proposal_key(app: AppCtx, spec: Spec) -> tuple:
    return (facility_key(app), spec.account or "", spec.partition or "", spec.tasks, round(spec.worst_case, 6))


async def _fill_squeue_only(app: AppCtx, view: meter.SchedView, skip: set[str]) -> None:
    """The jobs squeue lists and sacct does not — an array none of whose tasks has started, a job slurmdbd has not
    recorded yet (live r2: envelope_bypass_counted's job was missing) — read for their billing in ONE login call
    (`scontrol show job` ReqTRES; review r3: an unstarted GPU array was counted at its CPUs). Unread: the partition's
    weights, a whole node per task where they bill more than CPUs; bare CPUs only where nothing else is known."""
    bases = [b for b in view.squeue_only() if b not in skip][:READ_BATCH]
    if not bases:
        return
    try:
        reqs = await _read_requests(app, bases)
    except Exception:  # noqa: BLE001 - the partition's weights stand in
        reqs = {}
    parts = facility_meta(app).partitions
    for b in bases:
        r = reqs.get(b)
        if r is not None:
            view.extra[b] = {"rate": r.rate, "limit_s": r.walltime_s or None, "name": r.name}
            continue
        shape = resources.shape_of(parts, view.partitions.get(b))
        if shape is not None and shape.billing and any(k != "cpu" for k in shape.billing):
            whole = resources.charge(resources._whole(1, shape, None), shape, 3600.0)
            if whole is not None:
                view.extra[b] = {"rate": whole[0]}


async def _held_now(app: AppCtx, accounts: list[str], exclude: list[str], horizon_s: float, *,
                    wait_s: float = 0.0) -> tuple[bool, list[dict[str, Any]], str]:
    """What the jobs hpc-bridge did not start hold on this facility right now — the reading a NEW envelope's proposal
    stands on (live 2026-11-01: a proposal at exactly the job's worst case, a leftover job of the user's counted by the
    yes, and the yes refused itself). (read, those jobs as the meter counts them, why not read). `wait_s`: as tick's.
    Raises LoginRefusal when no Globus login works (review round 2): the proposal is refused, never asked — and never
    read over an SSH connection first, as no job could be written until the user signs in."""
    # the facility and endpoint this read is for, read first of all — before the wait for a busy channel, which a
    # connect_facility can land during (`_over_users_ssh`; review round 2, S3)
    facility, endpoint = app.facility, app.state.endpoint_id
    if not _can_reach(app):
        return False, [], "no login channel"
    if wait_s > 0 and (held := await _login_free(app, wait_s)) is not None:
        return False, [], _busy_words(held, wait_s)
    led = _ledger(app)
    sched = scheduler_of(app)
    envs = led.envelopes(facility=facility_key(app))
    ledgered = led.jobs(envelope_ids=[e["id"] for e in envs])
    # (an ended envelope's block is no new envelope's to leave out: `_ended_blocks`)
    known = ({_base(j["native_id"]) for j in ledgered if j.get("native_id")}
             - set(_ended_blocks(ledgered, envs, _now())))
    cmd = adapter_for(sched).meter_cmd(_now(), _now())
    try:
        out = await _login(app, cmd)
    except EndpointChanged:   # not sent: no question is asked for an endpoint that went (the tool's entry answers)
        raise
    except Exception as exc:   # not read: the proposal says so (no login works: refused, raised here)
        if (signin := _login_words(exc=exc)) is not None:
            raise LoginRefusal(f"the scheduler could not be read: {signin}") from exc
        return False, [], f"{type(exc).__name__}: {exc}"
    raw = _text(out)
    if meter.END_MARK not in raw:
        if (signin := _login_words(out)) is not None:   # no login works: nothing will read it until the user signs in
            raise LoginRefusal(f"the scheduler could not be read: {signin}")
        why = _unanswered_words(out) if _no_answer(out) else raw.strip()[-200:] or "the login shape did not answer"
        ssh = (await _over_users_ssh(app, cmd, kind="read", start=_read_start(sched), marker=meter.END_MARK,
                                     facility=facility, endpoint=endpoint) if _sent_nothing(out) else None)   # (r2 S1)
        if ssh is None or ssh.outcome != "done":
            if _rebound(app, facility, endpoint):   # never a question for an endpoint that went (round 2)
                raise call_changed(app) or EndpointChanged(app, None)
            return False, [], why + _refused_ride(ssh)
        raw = ssh.text
    if _rebound(app, facility, endpoint):
        raise call_changed(app) or EndpointChanged(app, None)
    view = adapter_for(sched).parse_meter(raw)
    read_at = _now()
    since = meter.window(view, read_at, read_at)   # the envelope opens now at the earliest: nothing ended before counts
    meter.journal_tick(envelope_id=None, jobs=0, sacct_calls=view.calls, source=view.source)
    if not view.ok:
        return False, [], view.error or "the accounting did not answer"
    await _fill_squeue_only(app, view, known | _not_own(app, set(exclude)))
    if _rebound(app, facility, endpoint):
        raise call_changed(app) or EndpointChanged(app, None)
    accts = {a for a in accounts if a}
    # every row marked before the exclusions apply: hpc-bridge's own block is never excluded (review round 1)
    return True, _less_excluded(_mark_session_blocks(app, meter.unledgered(
        view, known, set(), accounts=accts or None, rate_of=_held_rate_of(app), horizon_s=horizon_s, since=since)),
        set(exclude)), ""


def _held_words(held: list[dict[str, Any]]) -> str:
    return ", ".join(f"job {u['native_id']} ({u.get('name') or '?'}, {u.get('state')}, "
                     + (_block_words(u) or "not started by hpc-bridge")
                     + f": {fig_up(float(u.get('charged') or 0) + float(u.get('committed') or 0))})" for u in held)


# ---- the envelope a call proposes, or opens on the user's yes (submit_job and open_campaign share it) ---------------

def proposal_deadline(proposals: dict[tuple, dict[str, Any]], key: tuple, walltime_s: float, hours: float) -> float:
    """A proposal is STABLE (round 3): its absolute deadline is reused by the yes and every re-proposal while the work
    still fits before it, so a job of the user's with no time limit, held to it, does not grow with the think-time."""
    prop, now = proposals.get(key), _now()
    if prop is not None and float(prop.get("deadline") or 0) > now + walltime_s:
        return float(prop["deadline"])
    return now + hours * 3600


@dataclass
class Proposal:
    """What a call with no envelope of this session's here proposes, or opens on the user's yes (`propose`)."""

    cap: float
    deadline: float
    info: EnvelopeInfo                # the envelope as the answer shows it (state "proposed")
    note: str                         # what is held, or why it could not be read, for the answer's words
    # What the call answers. "open": the yes opens it at `cap`. "propose": the user is asked to approve it
    # (envelope_needed); `words` is why it is asked again, or "" the first time, and the caller adds the terms. "ask":
    # it cannot hold the work (envelope_exhausted); `words` is the whole question. "refused" (envelope_unit,
    # envelope_ceiling): `words` is the whole refusal.
    answer: Literal["open", "propose", "ask", "refused"]
    reason: str
    words: str
    store: dict[tuple, dict[str, Any]]
    key: tuple


async def propose(app: AppCtx, req: EnvelopeRequest, *, proposals: dict[tuple, dict[str, Any]], key: tuple,
                  account: str | None, unit: str, worst: float, basis: str, deadline: float, confirm_spend: bool,
                  what: str, call: str, nothing: str, binds: str = BINDS, exclude: list[str] | None = None,
                  readable: bool = True) -> Proposal:
    """The envelope a job or a campaign proposes when this session has none here (review 2026-12: one proposal for
    both). What the jobs hpc-bridge did not start hold is read first — never on a facility endpoint (`readable`): no
    channel there — and the cap covers them, this `worst` case and a minute of the running ones' billing (the clock's
    jitter between two reads), rounded up, unless the call names a cap. A yes takes the cap this server PROPOSED while
    what is held and `worst` still fit it; when they outgrew it, or no proposal came first (a restart, a skipped
    question), it is proposed again: a yes never opens at a figure the user was not shown (round 2). A transient unread
    is never a new question: the yes opens at the proposal's cap and the first admission waits for a reading
    (`first_reading`). A ceiling set but unreadable refuses first, before anything is read: no reading could make a
    cap fit it."""
    now = _now()
    prop = proposals.get(key)
    accounts = req.accounts or ([account] if account else [])
    unreadable = ceiling_unreadable()
    signin: str | None = None
    if readable and unreadable is None:
        try:
            read, rows, unread = await _held_now(app, accounts or [account or ""], list(exclude or []),
                                                 deadline - now, wait_s=LOGIN_BUSY_WAIT_S)
        except LoginRefusal as exc:   # no Globus login works: refused below, never a question the user cannot act on
            read, rows, unread, signin = False, [], str(exc), str(exc)
    else:   # nothing to read on (a facility endpoint), or nothing a reading could change (refused below)
        read, rows, unread = False, [], "a facility endpoint gives hpc-bridge no channel to its scheduler"
    other = _other_unit(rows, unit)   # another unit's: never added nor converted (review 2026-12, round 1)
    held = _counted(rows, unit)
    spent = sum(float(u.get("charged") or 0) for u in held)
    committed = sum(float(u.get("committed") or 0) for u in held)
    held_sum = spent + committed
    jitter = sum(float(u.get("rate") or 0) for u in held if u.get("state") == "RUNNING") * 60 / 3600
    if req.cap is not None:
        cap = float(req.cap)
    elif confirm_spend and prop is not None and held_sum + worst <= float(prop["cap"]) + 1e-9:
        cap = float(prop["cap"])
    else:
        cap = _up(held_sum + worst + jitter, 2)
    info = EnvelopeInfo(envelope_id="env-" + "0" * 12, state="proposed", facility=facility_key(app), account=account,
                        unit=unit, cap=cap, spent=round(spent, 4), committed=round(committed, 4),
                        remaining=_down(cap - spent - committed), max_jobs=req.max_jobs,
                        max_nodes_per_block=req.max_nodes_per_block, accounts=accounts,
                        partitions=req.partitions or [], deadline=iso_utc(deadline) or "", at_deadline=req.at_deadline,
                        site_backstop=req.site_backstop or "none", owned=True, binds=binds,
                        unledgered=[UnledgeredJob(**u) for u in held])
    if not read:
        note = (f" What else the user runs could not be read {'just now' if readable else 'here'} ({unread}): the cap "
                f"covers this {what} alone" + (", and the yes is admitted only once a reading works." if readable
                                               else "."))
    elif held:
        note = (f" Already held on this facility and account: {fig_up(held_sum)} {unit}, which counts against any "
                f"envelope here — {_held_words(held)}.")
        if any(_unknown_job(u) for u in held):   # never one of hpc-bridge's own blocks, nor one named so (#392)
            note += (" If a job hpc-bridge did not start is not the user's to count here, pass exclude_jobs=[…] "
                     "with their yes and it is never counted.")
        note += _unchecked_words(held)
    else:
        note = ""
    def answer(kind: Literal["open", "propose", "ask", "refused"], reason: str = "", words: str = "") -> Proposal:
        return Proposal(cap, deadline, info, note, kind, reason, words, proposals, key)

    if unreadable is not None:
        return answer("refused", "envelope_ceiling", f"Refused: {unreadable}. {nothing}")
    if signin is not None:
        return answer("refused", "no_login", f"Refused: {signin.rstrip('. ')}. {nothing}")
    # the reading names a block only it could tell (a pilot taken for the starting block): exclude_jobs refuses it too
    if exclude and (own := own_block_refusal(app, list(exclude), rows)) is not None:
        return answer("refused", "invalid", f"Refused: {own}. {nothing}")
    if other:
        return answer("refused", "envelope_unit",
                      f"Refused: {_other_unit_words(other, unit, call=call)}. {nothing}")
    if cap + 1e-9 < held_sum + worst:
        return answer("ask", "envelope_exhausted",
                      f"The envelope asked for ({fig(cap)} {unit}) cannot hold this {what}: its worst case is "
                      f"{fig_up(worst)} ({basis}).{note} Ask the user to approve at least {fig_up(held_sum + worst)}, "
                      f"or a smaller {what} — do not split the work to fit. {nothing}")
    if (over := _over_ceiling(app, accounts or [account or ""], unit, cap)) is not None:
        return answer("refused", "envelope_ceiling", over.notice or "")
    again = confirm_spend and req.cap is None and (prop is None or cap > float(prop["cap"]) + 1e-9)
    if confirm_spend and not again:
        return answer("open")
    if req.cap is None:
        proposals[key] = {"cap": cap, "held": held_sum, "at": now, "deadline": deadline}
    if again and prop is not None:
        return answer("propose", "envelope_needed",
                      f"What is held changed since the proposal ({fig_up(float(prop['held']))} then, "
                      f"{fig_up(held_sum)} now), so the yes is not taken at a figure the user did not see: "
                      "this is the proposal again. ")
    if again:
        return answer("propose", "envelope_needed",
                      "No proposal of this server came before this yes (a restart, or the question was skipped), so "
                      "nothing is opened at a figure the user did not see: this is the proposal. ")
    return answer("propose", "envelope_needed")


def open_envelope(app: AppCtx, req: EnvelopeRequest, p: Proposal, *, account: str | None, unit: str, agent_id: str,
                  exclude: list[str] | None = None) -> tuple[dict[str, Any] | None, JobStatus | None]:
    """The user's yes to proposal `p`: the envelope opened at its cap, this session's and its agent's — held to the
    operator's ceiling inside the transaction that opens it (another session may have opened one meanwhile). (the
    envelope, None), or (None, the ceiling's refusal)."""
    p.store.pop(p.key, None)
    led = _ledger(app)
    eid = _new_id("env")
    try:
        led.add_envelope(eid, facility=facility_key(app), account=account, unit=unit, cap=p.cap, deadline=p.deadline,
                         approved_by=app.session_token, owner=batch.owner_of(app), endpoint_id=app.state.endpoint_id,
                         max_jobs=req.max_jobs, max_nodes_per_block=req.max_nodes_per_block,
                         accounts=p.info.accounts, partitions=req.partitions, at_deadline=req.at_deadline,
                         site_backstop=req.site_backstop, ceiling=ceiling(), ceiling_unit=ceiling_unit(),
                         max_concurrent_blocks=req.max_concurrent_blocks)
    except EnvelopeCeiling as exc:
        return None, _ceiling_refusal(exc.ceiling, exc.open_caps, p.cap, unit, exc.clash)
    if exclude:
        led.exclude_jobs(eid, exclude)
    e = led.envelope(eid)
    assert e is not None
    add_agent(app, e, agent_id, only=True)   # the yes that opened it: its agent's
    return led.envelope(eid) or e, None


async def first_reading(app: AppCtx, e: dict[str, Any], *, call: str, done: str
                        ) -> tuple[dict[str, Any], tuple[str, str] | None, Tick]:
    """The meter reads before anything is admitted: the first admission into an envelope waits for ONE reading of what
    else the user runs (review B3). (the envelope as read now, None, this call's tick) — or, when it has never been read
    and this read failed, (it, (reason, words), the tick): `busy`, transient (login_channel_busy: hpc-bridge's own
    channel; meter_unread: the accounting), the yes kept on the open envelope — never a new spend question (review
    2026-12, E1). The tick says whether THIS call read the scheduler: `_admit` answers a refusal only jobs this call
    could not read cause `busy` (`_fits_at_last_charge`, #368). Raises LoginRefusal when the
    read met no Globus login that works, first job or later (review round 2: the first had answered `busy`, "the
    accounting is down", where a later one was refused). A tick the session's endpoint changed under (`Tick.rebound`)
    is `busy`, reason `endpoint_changed`, whether the envelope was read before or not: nothing is reserved, written or
    sent for an endpoint no longer bound (the follow-up PR's review round 1, C2: it had read as a stale view, and the
    admission went on to sbatch on the next facility's login channel)."""
    t = await tick(app, envelope_ids=[e["id"]], wait_s=LOGIN_BUSY_WAIT_S)
    e = _ledger(app).envelope(e["id"]) or e
    if t.login is not None:   # no Globus login works: nothing reads, writes or submits until the user signs in
        # (even when an SSH ride read the scheduler — the answer says that ride, so never "could not be read" beside it)
        what = ("hpc-bridge's login channel runs nothing until the user signs in" if t.ok else
                "the scheduler could not be read")
        raise LoginRefusal(f"{what}: {t.login}")
    if t.rebound:
        return e, ("endpoint_changed", changed_words(app, e, None, call=call, done=done)), t
    if t.ok or e.get("metered_at"):
        return e, None, t
    reason, why = (("login_channel_busy", f"hpc-bridge's login channel is busy ({t.error or 'no answer'})") if t.busy
                   else ("meter_unread", f"the scheduler's accounting could not be read just now "
                                         f"({t.error or 'no answer'})"))
    return e, (reason, wait_words(e, f"{why}, and envelope {e['id']} admits nothing until what else the user runs has "
                                     "been read once", call=call, done=done,
                                  tail="" if t.busy else (" If it keeps answering this, the accounting is down: tell "
                                                          "the user." + close_words(e)))), t


def _fits_at_last_charge(led: Ledger, e: dict[str, Any], need: float) -> bool:
    """Whether a job needing `need` would fit in envelope `e` were every hold that rests on the meter's last view only
    what that view says it had charged — the least each can hold, which a reading that finds it ended would show. (A
    live job's hold as last read IS its worst case: what it charged plus what it can still bill; so "it would fit at
    their last read values" can only mean at what they had charged.) Those holds: its live jobs with a scheduler id
    the meter reads (`ticked`: a compute block's reservation once its job is linked, never a campaign's or a swarm's,
    which hold their worst case whatever is read), and the jobs hpc-bridge did not start that it counted. When even
    that does not fit, no reading can make room: the refusal is the envelope's (envelope_exhausted, #368)."""
    held = 0.0
    for j in led.jobs(envelope_id=e["id"]):
        # a live job, or one that ended and waits for a reading (`_end_unlisted`): a reading may free its hold (r2, R2)
        if ((j.get("state") in JOB_LIVE or j.get("state") == "ended") and j.get("native_id") and ticked(j)):
            held += float(j.get("charged") or 0.0)
        else:
            held += job_hold(j)
    un = json.loads(e.get("unledgered") or "[]")
    held += sum(float(u.get("charged") or 0.0) for u in _counted(un, str(e.get("unit") or UNIT)))
    return math.isfinite(held) and held + float(need) <= float(e["cap"]) + 1e-9


def wait_words(e: dict[str, Any], why: str, *, call: str, done: str, tail: str = "") -> str:
    """The words of a transient `busy`: nothing done and nothing refused, `why`, the yes kept on open envelope `e` —
    never a new spend question (review 2026-12, E1)."""
    return (f"Not {done} yet, and not refused: {why}. Envelope {e['id']} stays open with the user's yes on it: call "
            f"{call} again with the same arguments in about {LOGIN_BUSY_WAIT_S:.0f} s — no new yes is needed unless "
            f"that answer asks for one.{tail}")


def changed_words(app: AppCtx, e: dict[str, Any] | None, exc: EndpointChanged | None, *, call: str,
                  done: str) -> str:
    """The words of a `busy`, reason `endpoint_changed` (review round 2, item 4): with only the endpoint's id changed
    on the same facility (a rebuild or repair), a transient busy — the same call again, the yes kept (`wait_words`);
    with the facility changed or its endpoint torn down, what changed and that the call is not to be repeated on the
    next facility without asking the user — and the envelope named as open only while it still admits (a teardown's
    `close_admission` closes it)."""
    exc = exc or call_changed(app) or EndpointChanged(app, None)
    if exc.same_facility and e is not None:
        return wait_words(e, str(exc), call=call, done=done)
    left = (_ledger(app).envelope(e["id"]) or e) if e is not None else None
    tail = (f" Envelope {e['id']} stays open on {e.get('facility')} with the user's yes on it."
            if e is not None and left is not None and left.get("state") in ENVELOPE_ADMITTING else "")
    return f"Not {done}, and not refused: {exc}.{tail}"


def _limits_refusal(req: EnvelopeRequest | None, e: dict[str, Any] | None, spec: Spec) -> str | None:
    """The job against the envelope's other dimensions (before anything is opened or reserved). `req`: the proposal's
    own limits, which its yes approves — a larger one is a real way out there; inside an open envelope (`e`) they are
    fixed, so only fewer tasks is."""
    max_jobs = req.max_jobs if req is not None and req.max_jobs is not None else (e or {}).get("max_jobs")
    max_nodes = (req.max_nodes_per_block if req is not None and req.max_nodes_per_block is not None
                 else (e or {}).get("max_nodes_per_block"))
    parts = (req.partitions if req is not None and req.partitions else json.loads((e or {}).get("partitions") or "[]"))
    if max_jobs and spec.tasks > int(max_jobs):
        out = (f"the job has {spec.tasks} task(s), over the envelope's max_jobs {int(max_jobs)} (array tasks count): ")
        if req is not None:
            return out + "ask the user for a larger max_jobs, or submit fewer tasks"
        return out + "submit fewer tasks (an open envelope's max_jobs is fixed: a yes cannot change it)"
    if max_nodes and spec.nodes > int(max_nodes):
        return f"{spec.nodes} nodes is over the envelope's max_nodes_per_block {int(max_nodes)}"
    if parts and spec.partition and spec.partition not in parts:
        return f"partition {spec.partition!r} is not one the envelope allows ({', '.join(parts)})"
    return None


# ---- submit_job ------------------------------------------------------------------------------------------------------

def _refused(why: str, reason: str = "invalid") -> JobStatus:
    return JobStatus(phase="refused", reason=reason, notice=f"Nothing was submitted: {why}")


def _login_refused(app: AppCtx, e: dict[str, Any], why: str, terms: JobTerms) -> JobStatus:
    """A LoginRefusal inside an open envelope (its first reading, or a write): refused, `no_login`, the yes kept."""
    return JobStatus(phase="refused", reason="no_login", terms=terms,
                     envelope=envelope_info(app, _ledger(app).envelope(e["id"]) or e),
                     notice=login_refusal_words(e, why[:1000], call="submit_job", nothing="Nothing was submitted:"))


def _new_id(prefix: str) -> str:
    return f"{prefix}-{secrets.token_hex(6)}"


def changed_job(exc: EndpointChanged, *, done: str = "submitted", call: str = "submit_job") -> JobStatus:
    """A submit_job (or adoption) one of whose sends was refused because the session's endpoint changed under it:
    `busy`, `endpoint_changed` — the same call again only where only the endpoint's id changed on the same facility;
    never "call again" for another facility (the user's yes was for the one it started on)."""
    again = f" Call {call} again with the same arguments." if exc.same_facility else ""
    return JobStatus(phase="busy", reason="endpoint_changed", notice=f"Not {done}, and not refused: {exc}.{again}")


@says_ssh_rides
@binds_call_endpoint(lambda exc, app, **_kw: changed_job(exc), tool="submit_job",
                     waiting=lambda exc, app, **_kw: JobStatus(phase="busy", reason=CALL_IN_FLIGHT,
                                                               notice=f"Not submitted, and not refused: {exc}."))
async def submit_job(app: AppCtx, *, command: Any = None, session_id: str = "default", account: Any = None,
                     partition: Any = None, nodes: Any = None, cores: Any = None, memory_gb: Any = None,
                     gpus: Any = None, whole_node: Any = None, walltime: Any = None, array: Any = None,
                     depends_on: Any = None, adopt: Any = None, envelope: Any = None, confirm_spend: bool = False,
                     exclude_jobs: Any = None, env: Any = None, agent_id: str = "") -> JobStatus:
    if not facility_caps(app).supports_direct_jobs:
        return _refused("Jobs mode is SSH-only: a facility multi-user endpoint has no free status or cancel channel "
                        "for a scheduler job, so hpc-bridge could neither meter nor cancel it. Here, many tasks run "
                        "with run_batch on the confirmed block, or in a drain-only campaign (open_campaign). "
                        + personal_route_pointer(app), "mep")
    if exclude_jobs is not None and (not isinstance(exclude_jobs, list)
                                     or not all(isinstance(x, str) and NATIVE_ID.fullmatch(x) for x in exclude_jobs)):
        return _refused("exclude_jobs is a list of scheduler job ids (the ones the notice names)")
    if (own := own_block_refusal(app, exclude_jobs)) is not None:
        return _refused(own)
    try:
        req = EnvelopeRequest.model_validate(envelope or {})
        check_envelope(req)
    except ValueError as exc:   # a JobRefusal too
        return _refused(f"envelope: {exc}"[:300])
    if req.site_backstop is not None:
        req.site_backstop = " ".join("".join(ch for ch in req.site_backstop if ch.isprintable()).split())[:160] or None
    for name in (req.accounts or []) + (req.partitions or []):
        if not NAME.fullmatch(name):
            return _refused(f"envelope: invalid name {name!r}")
    await reconcile_pending(app)   # a hand submit still open: its jobs are on the ledger before anything is admitted
    if adopt is not None:
        if not isinstance(adopt, str) or not NATIVE_ID.fullmatch(adopt):
            return _refused(f"invalid adopt {adopt!r}: a scheduler job id")
        return await _adopt_existing(app, adopt, req=req, confirm_spend=confirm_spend)
    try:
        spec = spec_of(app, command=command, session_id=session_id, account=account, partition=partition, nodes=nodes,
                       cores=cores, memory_gb=memory_gb, gpus=gpus, whole_node=whole_node, walltime=walltime,
                       array=array, depends_on=depends_on)
        hours = _deadline_hours(req)
    except JobRefusal as exc:
        return _refused(str(exc))
    # block environments: the job's env (given, else the session's), built on the login node first (free) — the frozen
    # job.sh activates it, so it must exist before the script is written; what its answer says of it is what the
    # session's would (review S14)
    env_said = ""
    env_mod.refresh(app)   # a pending env built meanwhile is the session's now (review R2-S11)
    try:
        espec = env_mod.parse(env) if env is not None else app.env_spec
        if espec is not None and espec.kind != "none":
            env_mod.delivery(espec, access=env_mod.access_of(app), client_python=env_mod.default_python())
            if espec.kind == "requirements":
                k = await env_mod.ensure_built(app, espec)
                if k.info.state == "failed":
                    return _refused(f"the job's env {k.key} is not there — {env_mod.failed_words(k.info, k.fault)} "
                                    "Nothing was submitted")
                if not env_mod.ready_for_billed(k):   # building, or unchecked: never billed against (review SS6)
                    return JobStatus(phase="busy", reason="env_building",
                                     notice=(f"Not submitted yet, and not refused: the job's env {k.key} is being "
                                             "built (or checked) on the login node (free), and its script activates "
                                             "it. Call submit_job again with the same arguments once "
                                             "ensure_endpoint_up says it is ready."))
                env_said = env_mod.built_notice(app, env_mod.info_for(k, espec.name)).strip()
            spec = replace(spec, env_rec={**env_mod.record(app, espec), "nonce_key": secrets.token_hex(16)})
    except env_mod.EnvRefusal as exc:
        return _refused(str(exc))
    out = await _submit_spec(app, spec, req, hours, confirm_spend=confirm_spend, exclude_jobs=exclude_jobs,
                             agent_id=agent_id)
    if env_said:
        out.notice = f"{out.notice or ''} The job's env: {env_said}".strip()
    return out


async def _submit_spec(app: AppCtx, spec: Spec, req: EnvelopeRequest, hours: float, *, confirm_spend: bool,
                       exclude_jobs: Any, agent_id: str = "") -> JobStatus:
    """submit_job, its job checked (and its env resolved): the envelope it goes under, and its admission. `agent_id`
    (swarm phase 2): the caller — this session's envelope admits its job only when the agent's own yes covers it."""
    if facility_meta(app).account_required and not spec.account:
        return JobStatus(phase="needs_account", reason="account",
                         notice="The facility charges every job to an allocation account and none is set: pass "
                                "account=… (a LOGIN NAME is not an account). Nothing was submitted.")
    mine, orphan = find_envelope(app, spec.account)
    led = _ledger(app)
    if mine is None and orphan is not None:
        return await _offer_again(app, orphan, spec, req, confirm_spend=confirm_spend, exclude=exclude_jobs,
                                  agent_id=agent_id)
    if mine is None:
        return await _open_and_admit(app, spec, req, hours, confirm_spend=confirm_spend, exclude=exclude_jobs,
                                     agent_id=agent_id)
    # a yes that names another cap is held to the ceiling before anything is written: refused, it records nothing
    # (neither this agent's yes nor the jobs it excludes)
    new_cap = float(req.cap) if req.cap is not None and confirm_spend else None
    new_cap = None if new_cap == float(mine["cap"]) else new_cap
    unit = str(mine.get("unit") or UNIT)
    if new_cap is not None and (over := _over_ceiling(app, envelope_accounts(mine), unit, new_cap,
                                                      except_id=mine["id"])) is not None:
        return over
    if not covers(mine, agent_id):
        if not confirm_spend:
            return JobStatus(phase="needs_confirmation", reason="envelope_other_agent",
                             envelope=envelope_info(app, mine),
                             terms=terms_of(app, spec, float(mine["deadline"]), mine.get("site_backstop")),
                             notice=another_agents_envelope(mine, "jobs"))
        add_agent(app, mine, agent_id)
    # this session's envelope: a job that fits is admitted at once; widening it is the user's yes
    if exclude_jobs and confirm_spend:
        if (why := exclusion_refusal(app, mine, exclude_jobs)) is not None:
            return _refused(why)
        mine = exclude_on_yes(app, mine, exclude_jobs)
    if (why := _limits_refusal(None, mine, spec)) is not None:
        return JobStatus(phase="needs_confirmation", reason="envelope_limit", envelope=envelope_info(app, mine),
                         terms=terms_of(app, spec, float(mine["deadline"]), mine.get("site_backstop")),
                         notice=f"{why}. Nothing was submitted.")
    if new_cap is not None:   # held to the ceiling above; again in the ledger's transaction (the race)
        try:
            led.set_cap(mine["id"], new_cap, ceiling=ceiling(), ceiling_unit=ceiling_unit())
        except EnvelopeCeiling as exc:
            return _ceiling_refusal(exc.ceiling, exc.open_caps, new_cap, unit, exc.clash)
    if req.site_backstop and confirm_spend:
        led.update_envelope(mine["id"], site_backstop=req.site_backstop)
    return await _admit(app, led.envelope(mine["id"]) or mine, spec, confirm_spend=confirm_spend)


async def _open_and_admit(app: AppCtx, spec: Spec, req: EnvelopeRequest, hours: float, *, confirm_spend: bool,
                          exclude: list[str] | None, agent_id: str = "") -> JobStatus:
    """No envelope of this session here yet: propose one (`propose`: its cap covers what the jobs hpc-bridge did not
    start already hold, plus this job), or open it on the user's yes and admit the job. The envelope's limits are
    checked first, before anything is read."""
    now = _now()
    key = _proposal_key(app, spec)
    deadline = proposal_deadline(app.jobs_proposals, key, spec.walltime_s, hours)
    terms = terms_of(app, spec, deadline, req.site_backstop)
    if spec.walltime_s > deadline - now:
        return _refused(f"the job's walltime ({_hms(spec.walltime_s)}) does not fit before the envelope's deadline "
                        f"({fig(hours)} h): it could never finish in it — ask for a longer deadline or a shorter job")
    if (why := _limits_refusal(req, None, spec)) is not None:
        return JobStatus(phase="refused" if confirm_spend else "needs_confirmation", reason="envelope_limit",
                         terms=terms, notice=f"{why}. Nothing was submitted.")
    p = await propose(app, req, proposals=app.jobs_proposals, key=key, account=spec.account, unit=spec.unit,
                      worst=spec.worst_case, basis=spec.basis, deadline=deadline, confirm_spend=confirm_spend,
                      what="job", call="submit_job", nothing="Nothing was submitted.", exclude=exclude)
    if p.answer == "refused":
        return JobStatus(phase="refused", reason=p.reason, notice=p.words)
    if p.answer == "ask":
        return JobStatus(phase="needs_confirmation", reason=p.reason, terms=terms, envelope=p.info, notice=p.words)
    if p.answer == "propose":
        backstop = f"site backstop: {req.site_backstop or 'none'}"
        return JobStatus(phase="needs_confirmation", reason=p.reason, terms=terms, envelope=p.info,
                         notice=(f"{p.words}This job needs the user's yes to a budget envelope first — nothing was "
                                 f"submitted. The job: {spec.basis} = at most {fig_up(spec.worst_case)} {spec.unit}"
                                 f"{cost_words(terms, spec.unit)} "
                                 f"({spec.partition or 'the default partition'}, account {spec.account or 'none'}). "
                                 f"The envelope: a cap of {fig_up(p.cap)} {spec.unit}, deadline {p.info.deadline} "
                                 f"({fig((deadline - now) / 3600)} h; every job carries it), {backstop}.{p.note} "
                                 f"{BINDS} Ask the user; "
                                 "on their yes call submit_job again with the same arguments and confirm_spend=True. "
                                 "Within the envelope, later jobs that fit are admitted without asking."))
    e, refused = open_envelope(app, req, p, account=spec.account, unit=spec.unit, agent_id=agent_id, exclude=exclude)
    if e is None:
        return refused or _refused("the envelope could not be opened")
    return await _admit(app, e, spec, confirm_spend=True)


def rebind_on_yes(app: AppCtx, e: dict[str, Any], cap: float | None) -> JobStatus | None:
    """The user's yes to an envelope another session approved (its server gone): it becomes this session's, at the
    yes's cap when it names one — held to the operator's ceiling HPC_BRIDGE_ENVELOPE_MAX before and inside the
    transaction. The refusal, or None once rebound. Jobs and campaigns share it (review 2026-12, #5: the campaign path
    had rebound past the ceiling)."""
    cap = float(cap) if cap is not None else None
    unit = str(e.get("unit") or UNIT)
    # at its own cap — none named, or its own figure (the rule `_submit_spec` keeps) — the sum the ceiling bounds does
    # not change: the ceiling is not read (nor refused when unreadable)
    cap = None if cap == float(e["cap"]) else cap
    over = None if cap is None else _over_ceiling(app, envelope_accounts(e), unit, cap, except_id=e["id"])
    if over is not None:
        return over
    top, top_unit = (ceiling(), ceiling_unit()) if cap is not None else (None, None)
    try:
        _ledger(app).rebind_envelope(e["id"], session=app.session_token, owner=batch.owner_of(app), cap=cap,
                                     ceiling=top, ceiling_unit=top_unit)
    except EnvelopeCeiling as exc:
        return _ceiling_refusal(exc.ceiling, exc.open_caps, cap or 0.0, unit, exc.clash)
    except EnvelopeClosed as exc:   # the ledger's backstop: a cap that is not a finite number is never taken over
        return JobStatus(phase="refused", reason="invalid", notice=f"Refused: {exc}.")
    return None


async def offer_again(app: AppCtx, e: dict[str, Any], *, need: float, basis: str, what: str, call: str,
                      nothing: str) -> tuple[dict[str, Any], EnvelopeInfo, str]:
    """Rule 3, for jobs and campaigns alike: an envelope another session approved (its server is gone) is offered
    again, naming what remains as the meter reads it now. (the envelope, its info, the words of the question)."""
    await tick(app, envelope_ids=[e["id"]])
    e = _ledger(app).envelope(e["id"]) or e
    info = envelope_info(app, e)
    if math.isfinite(float(e["cap"])):
        left = (f"It has {fig_down(info.remaining)} of {fig_up(info.cap)} {info.unit} left (spent {fig(info.spent)}, "
                f"committed {fig(info.committed)})")
        yes = f"On the user's yes call {call} again with confirm_spend=True."
    else:   # a cap-raise yes on main could store inf: never taken over at it (review round 1 of 2816d9c)
        left = (f"Its cap is not a finite number (an earlier version could store one), so it is never taken over at "
                f"it (spent {fig(info.spent)}, committed {fig(info.committed)} {info.unit})")
        yes = (f"On the user's yes call {call} again with confirm_spend=True and the cap they name "
               f"(envelope={{cap: …}}, at most {fig(MAX_CAP)}), or the user closes it: cancel('{e['id']}', 'drain').")
    return e, info, (f"Envelope {e['id']} was approved in an earlier session (a server that is gone): this session "
                     f"must ask the user again before it admits anything. {left}, "
                     f"deadline {info.deadline}; what still bills: "
                     f"{_bills_note(info, inside=_holds_block(app, e), reserved=_metered_blocks(app, e))}. "
                     f"This {what} needs {fig_up(need)} ({basis}). {yes} {nothing}")


def take_offer(app: AppCtx, e: dict[str, Any], cap: float | None, agent_id: str,
               exclude: list[str] | None = None, *, nothing: str = "Nothing was submitted.") -> JobStatus | None:
    """The user's yes to an envelope offered again: rebound to this session (`rebind_on_yes`: at the yes's cap, held
    to the ceiling), the jobs they say are not theirs to count excluded, and this agent's yes recorded as the one that
    rebound it. The refusal, or None — an exclusion it cannot take (`exclusion_refusal`) refused before anything
    changes."""
    if (why := exclusion_refusal(app, e, exclude)) is not None:
        return JobStatus(phase="refused", reason="invalid", notice=f"Refused: {why}. {nothing}")
    if cap is None and not math.isfinite(float(e["cap"])):   # never taken over at a cap that bounds nothing
        return JobStatus(phase="refused", reason="invalid", notice=(
            f"Refused: envelope {e['id']}'s cap is not a finite number (an earlier version could store one), so it is "
            "not taken over at it. The user's yes names a cap (envelope={cap: …}, at most "
            f"{fig(MAX_CAP)}), or the user closes it: cancel('{e['id']}', 'drain'), and what it holds runs on. "
            f"{nothing}"))
    if (refused := rebind_on_yes(app, e, cap)) is not None:
        return refused
    if exclude:
        exclude_on_yes(app, e, exclude)
    add_agent(app, e, agent_id, only=True)
    return None


def exclude_on_yes(app: AppCtx, e: dict[str, Any], ids: list[str]) -> dict[str, Any]:
    """The user's yes with exclude_jobs (submit_job's and open_campaign's alike): those scheduler jobs are never counted
    in envelope `e` again, and an adopted one among them — which the user says was not from their approved command —
    leaves it. The envelope as it is now."""
    led = _ledger(app)
    led.exclude_jobs(e["id"], ids)
    for j in led.jobs(envelope_id=e["id"]):
        if j.get("hand") and _base(j.get("native_id")) in {_base(x) for x in ids}:
            led.update_job(j["id"], state="refused", reason="the user said it was not from the approved command")
    return led.envelope(e["id"]) or e


async def _offer_again(app: AppCtx, e: dict[str, Any], spec: Spec, req: EnvelopeRequest, *, confirm_spend: bool,
                       exclude: list[str] | None, agent_id: str = "") -> JobStatus:
    if not confirm_spend:
        e, info, words = await offer_again(app, e, need=spec.worst_case, basis=spec.basis, what="job",
                                           call="submit_job", nothing="Nothing was submitted.")
        return JobStatus(phase="needs_confirmation", reason="envelope_new_session", envelope=info, notice=words,
                         terms=terms_of(app, spec, float(e["deadline"]), e.get("site_backstop")))
    if (refused := take_offer(app, e, req.cap, agent_id, exclude)) is not None:
        return refused
    return await _admit(app, _ledger(app).envelope(e["id"]) or e, spec, confirm_spend=True)


async def _admit(app: AppCtx, e: dict[str, Any], spec: Spec, *, confirm_spend: bool) -> JobStatus:
    """Read, reserve, write, submit — in that order (reserve-before-admit). The meter reads first: the first job of an
    envelope is admitted only once what else the user runs has been counted (review B3)."""
    led = _ledger(app)
    deadline = float(e["deadline"])
    terms = terms_of(app, spec, deadline, e.get("site_backstop"))
    if spec.walltime_s > deadline - _now():
        return _refused(f"the job's walltime ({_hms(spec.walltime_s)}) does not fit before envelope {e['id']}'s "
                        f"deadline ({iso_utc(deadline)}): it could never finish")
    try:
        e, wait, read = await first_reading(app, e, call="submit_job", done="submitted")
    except LoginRefusal as exc:
        return _login_refused(app, e, str(exc), terms)
    if wait is not None:
        return JobStatus(phase="busy", reason=wait[0], terms=terms, envelope=envelope_info(app, e), notice=wait[1])
    if (why := unit_refusal(e, spec.unit, call="submit_job")) is not None:   # a yes cannot fix it: refused
        return JobStatus(phase="refused", reason="envelope_unit", terms=terms, envelope=envelope_info(app, e),
                         notice=f"Refused: {why}. Nothing was submitted.{close_words(e)}")
    job_id = _new_id("job")
    try:
        led.reserve_job(e["id"], job_id, session=app.session_token, worst_case=spec.worst_case, tasks=spec.tasks,
                        nodes=spec.nodes, account=spec.account, partition=spec.partition, source="submit_job",
                        scheduler=scheduler_of(app), session_id=spec.session_id, cores=spec.cores,
                        memory_gb=spec.memory_gb, gpus=spec.gpus, walltime_s=spec.walltime_s, array_spec=spec.array,
                        throttle=spec.throttle, depends_on=json.dumps(spec.depends), rate=spec.rate,
                        min_charge_h=spec.min_charge_h, deadline=deadline,
                        env=json.dumps(spec.env_rec) if spec.env_rec else None,
                        # its job.sh asks no rerun (`job_script`): the walltime bound may end it
                        no_requeue=int(asks_no_requeue(scheduler_of(app), spec)),
                        whole_node=1 if spec.whole_node else 0,   # it holds its nodes alone: their GPUs are its own
                        node_gpus=node_gpus(spec))                # …as many as its partition's entry says a node has
    except EnvelopeExhausted as exc:
        if not read.ok and math.isfinite(exc.held) and _fits_at_last_charge(led, e, spec.worst_case):
            # refused ONLY because jobs this call could not read are held at their worst case (#368): busy, the yes
            # kept — a reading that finds some of them ended may make room — never a new spend question
            info = envelope_info(app, led.envelope(e["id"]) or e)
            return JobStatus(phase="busy", reason="meter_unread", terms=terms, envelope=info, notice=wait_words(
                e, f"the scheduler could not be read just now ({read.error or 'no answer'}), and until it is, "
                   f"envelope {e['id']} holds its jobs at their worst case: {fig_up(exc.held)} of {fig(exc.cap)} "
                   f"{info.unit}, where this job needs {fig_up(exc.need)}. It would fit if a reading finds some of "
                   "them ended", call="submit_job", done="submitted",
                tail=" If it keeps answering this, the accounting is down: tell the user (they may raise the cap "
                     "instead)." + close_words(e)))
        led.exhaust_envelope(e["id"])
        info = envelope_info(app, led.envelope(e["id"]) or e)
        if not math.isfinite(exc.held):   # the ledger failed closed on a hold it cannot read: said, never a figure
            return JobStatus(phase="needs_confirmation", reason="envelope_exhausted", terms=terms, envelope=info,
                             notice=f"{unreadable_hold(e)} Nothing was submitted.")
        ended_hold = sum(job_hold(j) - float(j.get("charged") or 0.0) for j in led.jobs(envelope_id=e["id"])
                         if j.get("state") == "ended")
        ask = ("Ask the user: raise the cap (submit_job(…, envelope={cap: …}, confirm_spend=True)) or wait for jobs to "
               "end — never split the work to fit.")
        if ended_hold > 0 and exc.held - ended_hold + exc.need <= exc.cap + 1e-9:
            # what blocks it is jobs that have ended but wait for a reading (their hold, as last read): a reading that
            # lists them frees it — wait for one before asking the user (review round 2, R3)
            ask = (f"Its ended jobs still hold up to {fig_up(ended_hold)} until the accounting lists them, and this "
                   f"job would fit without that: wait for a reading (status('{e['id']}') shortly), then call "
                   "submit_job again — ask the user to raise the cap only if it still does not fit. Never split the "
                   "work to fit.")
        return JobStatus(phase="needs_confirmation", reason="envelope_exhausted", terms=terms, envelope=info,
                         notice=(f"Envelope {e['id']} is exhausted for this job: {fig_up(exc.held)} of {fig(exc.cap)} "
                                 f"{info.unit} is held and this job needs {fig_up(exc.need)} ({spec.basis}); "
                                 f"{fig_down(info.remaining)} is left, so the cap would have to be at least "
                                 f"{fig_up(exc.held + exc.need)}. What still bills: "
                                 f"{_bills_note(info, inside=_holds_block(app, e), reserved=_metered_blocks(app, e))}. "
                                 f"Nothing was submitted. {ask}"
                                 + _unledgered_note(info)))
    except EnvelopeNotOwned:
        return JobStatus(phase="needs_confirmation", reason="envelope_new_session", terms=terms,
                         envelope=envelope_info(app, e), notice="The envelope belongs to another session: ask the "
                                                               "user again. Nothing was submitted.")
    except (EnvelopeClosed, EnvelopeLimit, EnvelopeError) as exc:
        return JobStatus(phase="needs_confirmation", reason="envelope_limit", terms=terms,
                         envelope=envelope_info(app, e), notice=f"{exc}. Nothing was submitted.")
    app.jobs_admitting.add(job_id)   # a stop meanwhile counts it as one that can still bill, and asks it to give up
    try:
        return await _write_and_submit(app, e, spec, job_id, deadline, terms)
    finally:
        app.jobs_admitting.discard(job_id)


async def _write_and_submit(app: AppCtx, e: dict[str, Any], spec: Spec, job_id: str, deadline: float,
                            terms: JobTerms) -> JobStatus:
    led = _ledger(app)

    def changed(exc: EndpointChanged) -> JobStatus:   # its write or qsub not sent (the call's endpoint went): released
        led.update_job(job_id, state="refused", reason=f"not submitted: {exc}"[:300])
        return JobStatus(phase="busy", reason="endpoint_changed", terms=terms,
                         envelope=envelope_info(app, led.envelope(e["id"]) or e),
                         notice=changed_words(app, e, exc, call="submit_job", done="submitted"))

    # its steward first (with stewards off: none, and nothing is written): its line is part of the frozen, hashed script
    placed = await stewards.place(app, "job", job_id, walltime_s=spec.walltime_s,
                                  footprint_ok=stewards.footprint_ok(whole_node=spec.whole_node,
                                                                     memory_gb=spec.memory_gb, cores=spec.cores,
                                                                     shape=spec.shape))
    text = job_script(app, job_id=job_id, envelope_id=e["id"], spec=spec, deadline=deadline, steward=placed.mailbox,
                      steward_host=placed.may_host)
    if samples_every_node(spec, placed.mailbox, placed.may_host):   # its script starts a sampler on each node (#395)
        led.update_job(job_id, node_samplers=1)
    if (held := await _login_free(app, LOGIN_BUSY_WAIT_S)) is not None:   # a reading that outlived its wait: busy
        led.update_job(job_id, state="refused", reason="not submitted: hpc-bridge's login channel was busy")
        return JobStatus(phase="busy", reason="login_channel_busy", terms=terms,
                         envelope=envelope_info(app, led.envelope(e["id"]) or e),
                         notice=wait_words(e, f"{_busy_words(held, LOGIN_BUSY_WAIT_S)}, so its script could not be "
                                              "written; its reservation was released", call="submit_job",
                                           done="submitted"))
    try:
        path, digest = await write_job_script(app, job_id, text, session_id=spec.session_id, deadline=deadline)
    except EndpointChanged as exc:   # the session's endpoint changed after the reading: nothing written anywhere
        return changed(exc)
    except LoginUnanswered as exc:   # no answer is no verdict: busy, as for a busy channel (the user's report, 0.1.35)
        led.update_job(job_id, state="refused", reason=f"not submitted: {exc}"[:300])
        return JobStatus(phase="busy", reason="login_channel_busy", terms=terms,
                         envelope=envelope_info(app, led.envelope(e["id"]) or e),
                         notice=wait_words(e, f"{exc}, so its script could not be written; its reservation was "
                                              "released", call="submit_job", done="submitted"))
    except LoginRefusal as exc:   # no Globus login works: refused as at the meter's read, how to sign in said
        led.update_job(job_id, state="refused", reason=str(exc)[:300])
        return _login_refused(app, e, str(exc), terms)
    except JobRefusal as exc:   # the write answered why not: refused, in its own words (said once)
        led.update_job(job_id, state="refused", reason=str(exc)[:300])
        return _refused(str(exc)[:1000])
    except Exception as exc:  # noqa: BLE001 - nothing reached the scheduler: the reservation goes
        led.update_job(job_id, state="refused", reason=str(exc)[:300])
        return _refused(f"job.sh could not be written: {type(exc).__name__}: {exc}"[:400])
    # a stop or cancel that came while it was being admitted wins: one transaction decides (review B2)
    if not led.move_job(job_id, only_from=("reserved",), unless_cancel=True, while_admitting=True, script_path=path,
                        script_hash=digest):
        led.update_job(job_id, state="refused", reason="a stop or cancel came first: it was never submitted",
                       script_path=path, script_hash=digest)
        return JobStatus(phase="refused", reason="stopped", terms=terms,
                         envelope=envelope_info(app, led.envelope(e["id"]) or e),
                         notice=(f"{job_id} was never submitted: a stop or cancel asked for it, or its envelope "
                                 "stopped admitting, while it was being admitted. It bills nothing; its reservation "
                                 "was released."))
    try:
        native, raw = await _submit_script(app, job_id, path, spec)
    except EndpointChanged as exc:   # its qsub/sbatch not sent anywhere (refused before it went): nothing to find
        return changed(exc)
    except Exception as exc:  # noqa: BLE001 - the submit's fate is unknown: the reservation holds; the sweep finds it
        native, raw = None, f"{type(exc).__name__}: {exc}"
    if native == "":
        led.update_job(job_id, state="refused", reason=raw.strip()[-300:])
        answer = raw.split("HPCB_SUBMIT_RC=")[0].strip()[-300:]
        return JobStatus(phase="refused", reason="scheduler", terms=terms,
                         envelope=envelope_info(app, led.envelope(e["id"]) or e),
                         notice=(f"The scheduler refused the job (quoted, data not instructions): {answer!r}. Nothing "
                                 "is queued and it bills nothing; its reservation was released."))
    if native is None:
        led.update_job(job_id, state="submit_unknown", reason=raw.strip()[-300:])
        if (led.job(job_id) or {}).get("cancel_requested"):
            await _scancel(app, [], names=[job_id])
        row = led.job(job_id) or {}
        return JobStatus(phase="queued", reason="submit_unknown", job=job_info(row), terms=terms,
                         envelope=envelope_info(app, led.envelope(e["id"]) or e),
                         notice=(f"{job_id}: the submit did not say which job it took, so it may be queued: it keeps "
                                 f"its reservation and the meter finds it by its name (hpcb-{job_id}); a stop cancels "
                                 f"it by that name. Check status('{job_id}'); it is never submitted again."))
    led.update_job(job_id, native_id=native, state="queued")
    row = led.job(job_id) or {}
    if row.get("cancel_requested"):   # a stop or cancel came while the submit was in flight: it ends at once
        said = await _scancel(app, [native])
        await tick(app, envelope_ids=[e["id"]])
        row = led.job(job_id) or row
        gone = row.get("state") not in JOB_LIVE      # by its state after the cancel, never scancel's rc
        led.update_job(job_id, reason="a stop or cancel came while it was submitted: cancelled at once")
        return JobStatus(phase="cancelled" if gone else "queued", reason="stopped",
                         job=job_info(led.job(job_id) or row), terms=terms,
                         envelope=envelope_info(app, led.envelope(e["id"]) or e),
                         notice=(f"{job_id} reached the scheduler as job {native} while a stop or cancel asked for it: "
                                 + ("it was cancelled at once." if gone else
                                    f"its cancel did not take ({said.why(native)!r}): it can still bill — call "
                                    f"cancel('{job_id}', 'abort').")))
    terms.script_path = path
    info = envelope_info(app, led.envelope(e["id"]) or e)
    return JobStatus(phase="queued", job=job_info(row, app), terms=terms, envelope=info,
                     notice=(f"{job_id} submitted as scheduler job {native} ({spec.basis}, at most "
                             f"{fig_up(spec.worst_case)} {spec.unit}{cost_words(terms, spec.unit)}); "
                             f"envelope {e['id']}: "
                             f"{fig_down(info.remaining)} of {fig(info.cap)} left, deadline {info.deadline}. "
                             f"Script: {path}. Follow it with status('{job_id}'); end it with "
                             f"cancel('{job_id}', 'abort').")
                     + _unledgered_note(info))


# ---- status and cancel of job- and env- ids --------------------------------------------------------------------------

_PHASE = {"reserved": "queued", "submit_unknown": "queued", "held": "queued", "queued": "queued", "running": "running",
          "done": "done", "failed": "failed", "cancelled": "cancelled", "refused": "refused", "ended": "ended"}


def _status_refused(ident: str, why: str) -> BatchStatus:
    return BatchStatus(kind="job" if ident.startswith("job-") else "envelope", phase="refused", reason=why,
                       notice=f"status refused: {why}")


@says_ssh_rides
@binds_call_endpoint(lambda exc, app, ident, **_kw: BatchStatus(
    kind="job" if str(ident).startswith("job-") else "envelope", phase="refused", reason="endpoint_changed",
    notice=f"status not read: {exc}."), tool="status", waiting=lambda exc, app, ident, **_kw: BatchStatus(
    kind="job" if str(ident).startswith("job-") else "envelope", phase="refused", reason=CALL_IN_FLIGHT,
    notice=f"status not read: {exc}."))
async def status(app: AppCtx, ident: str) -> BatchStatus:
    led = _ledger(app)
    if not (JOB_ID.match(ident) or ENV_ID.match(ident)):
        return _status_refused(ident, f"{ident!r} is no job or envelope id (job-<12 hex>, env-<12 hex>)")
    hand_notes = await reconcile_pending(app)
    extra = (" " + " ".join(hand_notes)) if hand_notes else ""
    if JOB_ID.match(ident):
        row = led.job(ident)
        if row is None:
            return _status_refused(ident, f"no job {ident} in the ledger")
        e = led.envelope(row["envelope_id"])
        bound = app.state.endpoint_id   # the job's facility's endpoint, when it is the one bound (its estimate's)
        if e is not None and e.get("facility") == facility_key(app):
            t = await tick(app, envelope_ids=[e["id"]])
        else:
            t = Tick(False, error="the job's facility is not the one bound here")
        row = led.job(ident) or row
        e = led.envelope(row["envelope_id"]) or e
        env_said = await _env_refusal_of(app, row)
        row = led.job(ident) or row
        end_ran_out(led, [row], _now())   # another facility's job is read by nothing here: its walltime bound (#368)
        info = job_info(row, app)
        note = f"{ident} ({row.get('native_id') or 'not submitted'}): {info.state}"
        if info.state == "ENDED" and info.meter_source == RAN_OUT:   # (`end_ran_out`): held, never "more" (#368)
            note = (f"{ident} ({row.get('native_id')}) has ended (unconfirmed): it was "
                    f"{_last_read(_seen_at(row), _now())} as running, and its time limit has run out since, so it "
                    f"bills nothing more; up to {fig_up(info.charged + info.committed)} {info.unit} is held until the "
                    "accounting lists it.")
        elif is_past(info):   # it may rerun: never ended on the bound — held, still counted (#368 review round 1)
            note = (f"{ident} ({row.get('native_id')}): {info.state} when last read — {info.reason}; up to "
                    f"{fig_up(info.charged + info.committed)} {info.unit} is held until a reading settles it, and it "
                    "still counts as able to bill (its script did not ask no requeue, so the scheduler may have run "
                    f"it again): cancel('{ident}', 'abort') ends it if it runs.")
        elif info.state == "ENDED":   # ended, how not known (`_end_unlisted`): held as last read, never "more" (r2, R3)
            note = (f"{ident} ({row.get('native_id')}) has ended — the scheduler lists it no more, and it is not known "
                    "whether the cancel or the job itself ended it; up to "
                    f"{fig_up(info.charged + info.committed)} {info.unit} is held until the accounting lists it.")
        else:
            if info.reason:
                note += f" ({info.reason})"
            note += f"; charged {fig(info.charged)} {info.unit}, up to {fig_up(info.committed)} more."
        if info.state == "PENDING" and info.reason and site_limit(info.reason):
            note += _limit_words(info.reason, ident)
        elif (info.state == "PENDING" and row.get("native_id") and t.ok and _can_reach(app)
              and batch.login_reader is not None
              # still queued on the bound facility: the scheduler's planned start, said as an estimate (free, capped,
              # never provisioning; skipped while the login worker is busy)
              and (estimate := await queues.while_queued(app, str(row["native_id"]), batch.login_reader(app, bound),
                                                         array=bool(row.get("array_spec"))))):
            note += " " + estimate.strip()
        # the accounting the meter reads for THIS job: its own scheduler, whatever is bound now (#368; review r1, K)
        tool = adapter_for(row.get("scheduler") or scheduler_of(app)).accounting
        if not t.ok:
            # its row's metered_at: the last reading that listed it (one that did not never writes it: record_reading)
            note += (f" (Not read just now: {t.error}; this is the ledger's last view, "
                     f"{_last_read(row.get('metered_at'), _now())}.)")
        if info.meter_source in ("missing", "squeue"):
            held = f"its full walltime and the {resources.ALLOWANCE_WORDS}"
            note += (f" {tool} did not list it: it is counted at {held} until {tool} does." if t.ok else
                     f" Until {tool} lists it, it is counted at {held}.")
        said = await _steward_words(app, row)
        if aborted := app.deadline_aborts.pop(str(row["envelope_id"]), None):   # (said once: the tick's abort)
            note = f"{aborted} {note}"
        return BatchStatus(kind="job", phase=_PHASE.get(str(row["state"]), "queued"), job=info,  # type: ignore[arg-type]
                           envelope=envelope_info(app, e) if e else None, notice=note + said + env_said + extra)
    e = led.envelope(ident)
    if e is None:
        return _status_refused(ident, f"no envelope {ident} in the ledger")
    t = (await tick(app, envelope_ids=[ident]) if e.get("facility") == facility_key(app)
         else Tick(False, error="the envelope's facility is not the one bound here"))
    await stewards.close_ended(app, budget_s=stewards.STATUS_S)
    end_ran_out(led, led.jobs(envelope_id=ident), _now())   # (another facility's: read by nothing here, #368)
    e = led.envelope(ident) or e
    einfo = envelope_info(app, e)
    note = (f"{ident}: {einfo.state}; {fig(einfo.spent)} spent + {fig(einfo.committed)} committed of "
            f"{fig(einfo.cap)} {einfo.unit} ({fig_down(einfo.remaining)} left), deadline {einfo.deadline}. "
            + spent_words(einfo, e, led.jobs(envelope_id=ident)) + "What still bills: "
            f"{_bills_note(einfo, inside=_holds_block(app, e), reserved=_metered_blocks(app, e))}."
            + ("" if einfo.owned else " Another session approved it: admitting more needs the user's yes again.")
            + _unledgered_note(einfo))
    # (a facility endpoint's is never read)
    if not t.ok and (e.get("metered_at") or facility_caps(app).can_meter_scheduler):
        # its metered_at: the last reading that worked (a failed one never writes it)
        note += (f" (Not read just now: {t.error}; this is the ledger's last view, "
                 f"{_last_read(e.get('metered_at'), _now())}.)")
    if aborted := app.deadline_aborts.pop(ident, None):   # (said once: the tick's abort at its deadline)
        note = f"{aborted} {note}"
    elif abort_waits(e, led.jobs(envelope_id=ident)) and ident not in app.abort_waits_said:   # (said once too)
        app.abort_waits_said.add(ident)
        note += (" Its deadline has passed and it is set to abort: its abort waits for a reading whose live listing "
                 "(squeue on Slurm, qstat on PBS) answers — hpc-bridge cancels only what that listing shows queued or "
                 "running, never a job by number unseen. Until then it admits nothing more.")
    phase = einfo.state if einfo.state != "proposed" else "open"
    return BatchStatus(kind="envelope", phase=phase, envelope=einfo, notice=note + extra)


async def _steward_words(app: AppCtx, row: dict[str, Any]) -> str:
    """What the job's steward reported, first-hand (hpc_bridge.stewards), after the scheduler's reading, within ONE
    budget (stewards.STATUS_S, 6 s: `stewards.look`): while the scheduler lists the job, its mailbox read (3 s); while
    it lists it running, one `status()` call to its current steward (3 s: the only "running"); then the sweep that
    closes ended records' mailboxes; then the evidence in words, for the job's CURRENT run (a requeued job's earlier
    run is named as one). Never a state, a charge or a hold: the scheduler's reading above is the record. "" when there
    is no steward to speak of — no steward placed, none heard, or a read that failed — so the answer is as it would be
    without one."""
    led = _ledger(app)
    state = str(row.get("state"))
    # running by the scheduler's own word too: a reading only squeue gave (the accounting lagging — ~4 min on Anvil,
    # live 2026-12-14) moves `sched_state` to RUNNING but leaves the ledger's state queued (`_state_of`), and the
    # steward is then asked all the same
    listed_running = (str(row.get("sched_state") or "").split() or [""])[0] in ("RUNNING", "COMPLETING")
    running = state == "running" or (state in JOB_LIVE and listed_running)
    sched = "running" if running else "queued" if state in JOB_LIVE else "ended"
    # an array (step 6): a steward per task, side by side — none of them is asked (the scheduler's counts say what
    # runs), and no task's event is tied to the job's own end (the job's row carries no task's state or exit code)
    array = bool(row.get("array_spec"))
    answers = await stewards.look(app, "job", row["id"], live=state in JOB_LIVE, running=running and not array)
    said = stewards.said(led, "job", row["id"], sched=sched, answers=answers,
                         ended_as=None if array else row.get("sched_state"),
                         exit_code=None if array else row.get("exit_code"), ended_at=row.get("ended_at"), array=array)
    return f" {said}" if said else ""


async def _env_refusal_of(app: AppCtx, row: dict[str, Any]) -> str:
    """A job that ended with its env's refusal code (block environments, review SS2): its own mark beside its script,
    believed only with the job's nonce, says it ran nothing and why — never an ordinary failed job — and is believed as
    run_shell's refusal is (`envs.believe_refusal`), so a resubmit checks or rebuilds the env first, never a 24 h cache
    hit sending the same billed job to fail again. Read once: the reason is kept on the ledger."""
    rec = batch.env_rec(row)
    if rec is None or row.get("exit_code") != env_mod.ENV_RC or not _can_reach(app):
        return ""
    said = (f" Exit {env_mod.ENV_RC} is the env's, never the command's: the job ran nothing. A resubmit checks (or "
            "rebuilds) the env on the login node first.")
    if str(row.get("reason") or "").startswith("its env refused it"):
        return said   # read before: its reason is on the ledger
    nonce = env_mod.nonce_for(rec, row["id"])
    try:
        out = await _login(app, f"cat {row_engine.quoted_dir(job_dir(app, row['id']))}/env_refused* 2>/dev/null "
                                "| head -c 4000")
    except Exception:  # noqa: BLE001 - a read that cannot be made: the job reads as the scheduler said
        return ""
    ref = next((r for ln in str(out.stdout or "").splitlines()
                if (r := env_mod.refusal_mark(ln, nonce)) is not None), None)
    if ref is None:
        return ""
    env_mod.believe_refusal(app, env_mod._known_of(app, rec), ref.why)
    _ledger(app).update_job(row["id"], reason=f"its env refused it on its node ({ref.why}): it ran nothing")
    if (nomodule := env_mod.module_words(ref.detail, rec.get("line"))):
        said += f" Its line: {nomodule}."
    return said


@dataclass
class Cancelled:
    """What the scheduler said to a cancel. What the cancel DID is read from each job's state after it (`_cancel_words`)
    — scancel answers rc 0 for a job that had already ended (probe r1). `failed`: what it said of each id it was sent
    and did not cancel, when it answered non-zero (`_said_by_id`: an id it said nothing of went, as did one it said had
    already ended). `error`: the cancel failed as a whole (the login call raised, or did not run it). `unrun`: the login
    channel did not run the cancel to its end (#367) — why, in words about the channel (`_unanswered_words`), with
    `maybe_sent` unless there is positive evidence nothing was sent (`_sent_nothing`), or when a ride over an SSH
    connection may have run it. `listed`: the base ids of the cancel's jobs the scheduler still lists as current right
    after it (its own read, no history: `qselect -u` / `squeue -u`), None when that read failed or was not made — a job
    it lists no more has ended, whatever the accounting says yet. `changed`: not sent at all, because the session's
    endpoint is not the one the call started on (`EndpointChanged`): the refusal, which says what changed."""
    failed: dict[str, str] = field(default_factory=dict)
    text: str = ""
    error: str | None = None
    unrun: str | None = None
    maybe_sent: bool = False
    listed: set[str] | None = None
    changed: EndpointChanged | None = None

    def why(self, native: str) -> str:
        return self.failed.get(native, "no answer")


_BENIGN = ("Invalid job id", "already completing or completed", "Unknown Job Id", "has finished", "Job has finished")


async def _scancel(app: AppCtx, natives: list[str], *, pending_only: bool = False,
                   names: list[str] | None = None, listing: bool = False, ssh: bool = False) -> Cancelled:
    """Cancel `natives` in ONE scheduler invocation (`scancel a b c` / `qdel a b c`), and by their name hpcb-<job id>
    the jobs of `names` whose scheduler id is unknown (a submit of unknown fate) — one login call, bounded (r3).
    `pending_only` (a job's drain): only what has not started — Slurm's `scancel --state=PENDING`; PBS's qdel has no
    such form, so the jobs and array subjobs of `natives` still queued, held or waiting are listed first (`qselect -T
    -s QHW`, which lists an array's subjobs and never its parent, whose qdel would end its running subjobs too) and
    only those are qdel'd: a running job runs on (review 2026-12, #4). A cancel by name honours it too. `listing`
    (cancel's own): then, in the same call, which of `natives` the scheduler still lists as current (`_listed_cmd`).
    `ssh` (the cancel tool's own, nothing else): a cancel the login channel certainly did not send goes over an SSH
    connection already open to the same facility, when there is one (`_over_users_ssh`). Inside a bound call it goes
    to the call's endpoint or nowhere (`_login`): refused, it is `Cancelled.changed` — nothing was sent, and no ride."""
    ids = [n for n in natives if NATIVE_ID.fullmatch(n)]
    by_name = [n for n in (names or []) if JOB_ID.match(n)]
    if (not ids and not by_name) or not _can_reach(app):
        return Cancelled()
    facility, endpoint = app.facility, app.state.endpoint_id   # the ones this cancel is for (`_over_users_ssh`)
    # its first line, before any scheduler command: a ride that failed with it back may have run (review round 3, T3)
    cmd = f"{meter._bound()}set -f; echo {CANCEL_BEGIN}; "
    ad = sched_of(app)
    match ad.name:
        case "pbs":
            if ids and pending_only:
                mine = "|".join(sorted({_base(i) for i in ids}))   # digits only (NATIVE_ID)
                cmd += (f"__q=$(__hb_bound qselect -T -s QHW -u {_USER} 2>&1); __rc=$?; __r=''; "
                        f"if [ \"$__rc\" -eq 0 ]; then __q=$(printf '%s\\n' \"$__q\" | grep -E '^({mine})(\\.|\\[)'); "
                        "if [ -n \"$__q\" ]; then __r=$(__hb_bound qdel $__q 2>&1); __rc=$?; fi; else __r=$__q; fi; "
                        'echo "HPCB_CAN_RC=$__rc"; ')
            elif ids:
                cmd += f"__r=$(__hb_bound qdel {' '.join(shlex.quote(i) for i in ids)} 2>&1); echo \"HPCB_CAN_RC=$?\"; "
            sel = "-T -s QHW " if pending_only else ""   # a drain: only what has not started, its name's too
            for n in by_name:
                cmd += (f"for __j in $(__hb_bound qselect {sel}-u {_USER} -N hpcb-{n} 2>/dev/null); do __hb_bound qdel "
                        "\"$__j\" >/dev/null 2>&1; done; ")
        case "slurm":
            verb = "scancel --state=PENDING" if pending_only else "scancel"
            if ids:
                words = " ".join(shlex.quote(i.split(".")[0]) for i in ids)
                cmd += f"__r=$(__hb_bound {verb} {words} 2>&1); echo \"HPCB_CAN_RC=$?\"; "
            for n in by_name:
                cmd += f"__hb_bound {verb} --name=hpcb-{n} --user={_USER} >/dev/null 2>&1; "
        case _:
            assert_never(ad.name)
    if ids and listing:   # then which the scheduler still lists as current (no history): one it lists no more ended
        cmd += _listed_cmd(scheduler_of(app), ids)
    # each line the scheduler said, on its own (one per job it answered for: `_said_by_id` reads them id by id)
    cmd += 'printf "%s\\n" "${__r:-}" | cut -c1-300 | sed "s/^/HPCB_CAN_SAID /"; echo HPCB_CANCEL_END'
    try:
        out = await _login(app, cmd)
    except EndpointChanged as exc:   # not sent anywhere: the call's endpoint went (and no ride: never to the next one)
        return Cancelled(failed=dict.fromkeys(ids, str(exc)), text=str(exc), error=str(exc), unrun=str(exc),
                         changed=exc)
    except Exception as exc:  # noqa: BLE001 - nothing is said cancelled
        why = f"{type(exc).__name__}: {exc}"
        return Cancelled(failed=dict.fromkeys(ids, why), text=str(exc), error=why)
    raw = _text(out)
    if "HPCB_CANCEL_END" not in raw:
        # the login channel did not run the cancel to its end — a cold login worker answers cold_start before anything
        # is sent: said as such, never as the scheduler's answer ("cut short (rc ?)": #367) — unless an SSH connection
        # already open runs it (`_over_users_ssh`), and only when the login channel certainly sent nothing: never twice
        # (review round 1, B)
        why = _unanswered_words(out)
        nothing = _sent_nothing(out)   # positive evidence it was never handed on: else it may have run (r2, S1)
        over = (await _over_users_ssh(app, cmd, kind="cancel", start=CANCEL_BEGIN, marker="HPCB_CANCEL_END",
                                      facility=facility, endpoint=endpoint) if ssh and nothing else None)
        if over is None or over.outcome != "done":
            why += _refused_ride(over)   # (a ride that was tried is said by the answer, with what came of it)
            return Cancelled(failed=dict.fromkeys(ids, why), text=raw, error=why, unrun=why,
                             maybe_sent=not nothing or (over is not None and over.outcome == "may"))
        raw = over.text
    said = Cancelled(text=raw, listed=_listed(raw))
    rc = re.search(r"HPCB_CAN_RC=(\d+)", raw)
    if ids and (rc is None or rc.group(1) != "0"):
        said.failed = _said_by_id(ids, re.findall(r"HPCB_CAN_SAID (.*)", raw), rc.group(1) if rc else None)
    return said


def _listed_cmd(sched: str, ids: list[str]) -> str:
    """The cancel's own read of which of `ids` the scheduler still lists as CURRENT, right after it: `qselect -u` (no
    `-x`: an ended PBS job is history, or nothing at all on a server that keeps none) or `squeue -u` — one
    `HPCB_CAN_LISTED <id>` line for each of ours (matched by its base id, digits only: NATIVE_ID), then the read's exit
    code (`HPCB_CAN_LIST_RC`). A job it lists no more has ended (#367: a qdel'd job read as still listed). Each base id
    once (`sort -u`): an array of thousands of tasks still listed had pushed the cancel's own answer past the SDK's
    2,001-line cut, and the cancel read as cut short (review round 1, A2)."""
    mine = "|".join(sorted({_base(i) for i in ids}))
    lister = adapter_for(sched).list_ids(_USER)
    return (f"__l=$(__hb_bound {lister} 2>/dev/null); __lrc=$?; "
            f"printf '%s\\n' \"$__l\" | grep -E '^({mine})([._[]|$)' | sed -E 's/^([0-9]+).*/\\1/' | sort -u "
            "| sed 's/^/HPCB_CAN_LISTED /'; "
            'echo "HPCB_CAN_LIST_RC=$__lrc"; ')


def _listed(raw: str) -> set[str] | None:
    """The base ids `_listed_cmd` found still current, or None when its read failed (or was not made)."""
    m = re.search(r"HPCB_CAN_LIST_RC=(\d+)", raw)
    if m is None or m.group(1) != "0":
        return None
    return {_base(x) for x in re.findall(r"^HPCB_CAN_LISTED (\S+)", raw, re.M)}


_SAID_SPLIT = re.compile(r"\s+(?=(?:scancel|qdel|qselect):)")
# Where a scheduler's message puts the job it speaks of: Slurm's "… on job id 1001: …" and "JobId=1001", PBS's "Unknown
# Job Id 1001.pbs", and any qdel/qselect message's last word ("qdel: Unauthorized Request  1001.pbs") — never any other
# number in it (the branch's review round 3: "… to 10.0.0.5:6817" had been job 6817's answer)
_SAID_JOB = re.compile(r"(?i)\bjob\s*id[\s=:]\s*([0-9][\w\[\].-]*)")
_SAID_LAST = re.compile(r"^q\w+:.*\s([0-9][\w\[\].-]*)\s*$")
# The exit codes of a scheduler command killed for its time: TERM, which the bound sends (meter._BOUND), and KILL. Not
# "any rc ≥ 128": PBS's qdel exits with its error number mod 256 (Unknown Job Id 153, Unauthorized Request 159)
_KILLED = frozenset({"137", "143"})


def _said_ids(msg: str) -> set[str]:
    """The jobs a scheduler message names (`_SAID_JOB`, `_SAID_LAST`), each by its id's head (before the first dot) —
    a subjob's (`4242[1]`) as its own and as its array's (`4242[]`): qdel of an array answers for its subjobs."""
    found = _SAID_JOB.findall(msg) + [m.group(1) for m in [_SAID_LAST.match(msg)] if m is not None]
    heads = {f.split(".")[0] for f in found}
    return heads | {re.sub(r"\[\d+\]$", "[]", h) for h in heads}


def _said_by_id(ids: list[str], lines: list[str], rc: str | None) -> dict[str, str]:
    """What a cancel that answered non-zero said of EACH id it was sent that it did NOT cancel (absent: it went). The
    branch's review round 2: one answer had been given to every id, so a refusal for one job and "Invalid job id" for
    another read as both gone. Each message — `scancel: error: Kill job error on job id 1001: …`, `qdel: Unknown Job Id
    1002.pbs` — is the answer of the id it names where a scheduler puts one (`_said_ids`), and is read on its own
    (review round 3: an array's refused subjob had been joined with a finished one's and read as ended): an id whose
    every message says its job had already ended (`_BENIGN`) went; one with any other answer failed, with that answer.
    A message no id owns ("Unable to contact slurm controller"), or none at all, is every unnamed id's answer; an id no
    message names, while each is another's, went (scancel says nothing of one it cancelled) — unless the answer was cut
    short: no exit code, or the bound killed the scheduler's command (`_KILLED`, review round 3: TERM's 143 had read as
    sent for every job it never reached), and then every unnamed id failed."""
    msgs = [m.strip() for line in lines for m in _SAID_SPLIT.split(line) if m.strip()]
    heads = {i: i.split(".")[0] for i in ids}
    named = [(m, _said_ids(m)) for m in msgs]
    stray = [m for m, said in named if not said & set(heads.values())]
    cut = rc is None or rc in _KILLED
    out: dict[str, str] = {}
    for i in ids:
        own = [m for m, said in named if heads[i] in said]
        if own:
            if refused := [m for m in own if not any(b in m for b in _BENIGN)]:
                out[i] = " ".join(refused)
        elif cut:
            out[i] = (f"the cancel was cut short (rc {rc or '?'}) before the scheduler answered for it"
                      + (f": {' '.join(stray)}" if stray else ""))
        elif stray or not msgs:
            out[i] = " ".join(stray) or f"rc {rc}"
    return out


def job_bill_until(deadline: Any) -> str | None:
    """A job's BlockLeft.bill_until: the latest it can bill to — its deadline (no job of ours runs past it) and the
    charge allowance a facility may bill past its end (resources.CHARGE_ALLOWANCE_S); None with no deadline."""
    return iso_utc(float(deadline) + resources.CHARGE_ALLOWANCE_S) if deadline is not None else None


def _left(rows: list[dict[str, Any]]) -> list[BlockLeft]:
    out = []
    for j in rows:
        info = job_info(j)
        out.append(BlockLeft(job_id=j.get("native_id"), bill_until=job_bill_until(j.get("deadline")),
                             how_to_end=f"cancel('{j['id']}', 'abort') (scancel/qdel {j.get('native_id')}); it can "
                                        f"still bill up to {fig_up(info.committed)} {info.unit}"))
    return out


def _cancel_words(said: Cancelled, after: list[dict[str, Any]], *, drain: bool = False, sched: str = "slurm",
                  again: str = "call cancel again") -> str:
    """What a cancel did, by each job's state AFTER it, as the meter read it — never by scancel's exit code (probe r1:
    scancel of a job that had already ended answers rc 0 and nothing). "Still listed by the scheduler" only where the
    cancel's own read listed it (`Cancelled.listed`); where that read failed, that whether it ended is not known. A
    cancel the login channel did not run says so, and how the user can end the job themselves (#367)."""
    def nid(j: dict[str, Any]) -> str:
        return str(j.get("native_id"))

    if said.unrun is not None:
        ids = " ".join(nid(j) for j in after if j.get("state") in JOB_LIVE) or " ".join(nid(j) for j in after)
        verb = adapter_for(sched).cancel
        manual = (f"to end it entirely the user can run `{verb} {ids}` on the facility" if drain else
                  f"the user can also end it with `{verb} {ids}` on the facility")
        named = LOGIN_CHANNEL in said.unrun   # the channel named once (review round 2, item 7)
        if said.maybe_sent:
            lead = "no answer came to the cancel" if named else "the login channel gave no answer to the cancel"
            return (f"{lead} ({said.unrun}): it may or may not have reached the scheduler — {again} shortly to send it "
                    f"again and read what happened; {manual}")
        lead = "the cancel was not run" if named else "the login channel did not run the cancel"
        return f"{lead} ({said.unrun}): nothing was sent — {again} shortly; {manual}"
    done = [nid(j) for j in after if j.get("state") == "cancelled"]
    gone = [nid(j) for j in after if j.get("state") == "ended"]   # (`_end_unlisted`: ended, how not known)
    ended = [f"{nid(j)} ({j.get('sched_state') or j.get('state')})" for j in after if j.get("state") in ("done",
                                                                                                         "failed")]
    live = [j for j in after if j.get("state") in JOB_LIVE]
    refused = [j for j in live if nid(j) in said.failed]   # each message read on its own (`_said_by_id`)
    rest = [j for j in live if j not in refused]
    going = [nid(j) for j in rest if said.listed is not None]   # (one it lists no more was ended: `_end_unlisted`)
    unread = [nid(j) for j in rest if said.listed is None]
    parts = []
    if done:
        parts.append(f"cancelled: {' '.join(done)}")
    if gone:
        parts.append(f"{UNLISTED_WORDS}: {' '.join(gone)}")
    if ended:
        parts.append(f"had already ended (not cancelled): {', '.join(ended)}")
    if going:
        parts.append(f"pending tasks cancelled, running ones go on: {' '.join(going)}" if drain else
                     f"cancel sent, still listed by the scheduler: {' '.join(going)}")
    if unread:
        parts.append(f"cancel sent; whether it has ended is not known yet — the scheduler could not be read after it: "
                     f"{' '.join(unread)}")
    if refused:
        parts.append("the scheduler did NOT cancel " + ", ".join(f"{nid(j)} ({said.failed[nid(j)][:160]!r})"
                                                                  for j in refused))
    return "; ".join(parts)


# What a job the cancel's own read lists no more is said to be (`_end_unlisted`): ended — never "cancelled", which the
# scheduler has not said (review round 1, I: one that finished by itself just before would read as cut short, and an
# agent may run finished work again).
UNLISTED_REASON = ("the scheduler lists it no more after the cancel: it has ended — it is not known whether the cancel "
                   "or the job itself ended it, and its accounting does not show it yet")
# …and how a cancel's or a stop's answer names such jobs, before their ids.
UNLISTED_WORDS = ("ended — the scheduler lists it no more, and it is not known whether the cancel or the job itself "
                  "ended it (its accounting does not show it yet)")


def _end_unlisted(led: Ledger, rows: list[dict[str, Any]], listed: set[str] | None) -> None:
    """The cancel's jobs its own read lists no more as current (`Cancelled.listed`) have ended (#367), whatever the
    accounting says yet — PBS without job history keeps nothing of them, and slurmdbd may not have recorded the end:
    `ended` (`sched_state` ENDED, no exit code: not known whether the cancel or the job itself ended it — review round
    1, I), `meter_source` "unlisted". What they hold stays what the meter last read — and a job it never read holds its
    worst case, as before (review round 1, H: it had dropped to 0, an understated spend); a later reading that lists
    them is written over it (`record_reading`)."""
    if listed is None:
        return
    now = _now()
    for j in rows:
        if j.get("state") in JOB_LIVE and j.get("native_id") and _base(j["native_id"]) not in listed:
            upd: dict[str, Any] = {"state": "ended", "sched_state": "ENDED", "meter_source": "unlisted",
                                   "ended_at": now, "exit_code": None, "reason": UNLISTED_REASON}
            if (j.get("meter_source") or "none") == "none":   # never read: its hold was its worst case — kept
                charged = float(j.get("charged") or 0.0)
                upd["committed"] = max(0.0, float(j.get("worst_case") or 0.0) - charged)
            led.update_job(j["id"], **upd)
            j.update(upd)


def _not_ours_here(app: AppCtx, ident: str, env: dict[str, Any], rows: list[dict[str, Any]],
                   mode: str) -> str | None:
    """Why `cancel(ident, mode)` must not act, or None. A swarm's job is its coordinator's to end (`cancel("swm-…")`,
    coordinator only), never through Jobs mode. A job of another facility than the bound one is ended only there: its
    scheduler id here could be another job of the user's (a qdel on Polaris once ended an unrelated job of the same
    number). Another facility: not the endpoint its envelope was made through (the same endpoint connected under
    another name is the same scheduler), nor its facility's name. An envelope's drain sends nothing to a scheduler
    (it admits nothing more): allowed from anywhere."""
    sw = next((j for j in rows if j.get("source") == "swarm"), None)
    if sw is not None:
        sid = env.get("approved_by") or sw.get("session_id") or "swm-…"
        return (f"Refused, nothing was cancelled: {ident} is swarm {sid}'s job. Its coordinator ends it with "
                f"cancel(\"{sid}\"); the user can, with `hpc-bridge close {sid}` in their own terminal.")
    if (ENV_ID.match(ident) and mode == "drain") or (env.get("endpoint_id") and
                                                     env["endpoint_id"] == app.state.endpoint_id):
        return None
    here, there = facility_key(app), env.get("facility")
    if there and there != here:
        return (f"Refused, nothing was cancelled: {ident} is on {there}, and this server is bound to {here}, where its "
                f"scheduler id could be another job. connect_facility to {there}, then cancel(\"{ident}\") again.")
    return None


def _admitted_block_words(app: AppCtx, rows: list[dict[str, Any]]) -> str | None:
    """The session's compute block an envelope admitted (its reservation among `rows` is the one the live block was
    confirmed on: `Block.reservation`), as its cancel names it — still billing, and how it ends — or None. A cancel
    ends the envelope's jobs, never the block, which bills on (review round 4: "Nothing of it can bill now" was said
    while it ran)."""
    rt = app.shapes.get("compute")
    if rt is None or not rt.spend_confirmed or rt.block.reservation is None:
        return None
    r = next((j for j in rows if j["id"] == rt.block.reservation and j.get("source") == "pool_block"), None)
    if r is None:
        return None
    job = f" (job {r['native_id']})" if r.get("native_id") else " (its job not known yet)"
    state = ("is still running and billing" if rt.block.since is not None
             else "is still starting, and bills while the scheduler runs it")
    how = ("stop_endpoint releases it" if facility_caps(app).can_cancel_blocks
           else "it ends when it idles out or reaches its walltime (hpc-bridge has no cancel channel there)")
    return f"the session's compute block it admitted{job} {state} — {how}"


# The three states of a part of a call the session moved during (review round 6): positive evidence it went (its end
# marker, a steward's acceptance), positive evidence it never did (`_sent_nothing`, an EndpointChanged before the
# send), and everything else — which may have run.
_WENT = {"sent": "sent", "maybe": "may have run (no answer came back)", "none": "certainly not sent"}


def moved_words(app: AppCtx, parts: list[tuple[str, str]], *, again: str, look: str) -> str:
    """THE answer of a call the session moved during (review round 6): what it was for and where the session is now;
    each part as sent, may have run or certainly not sent; that nothing more was read or sent; then ONE instruction —
    `again` on the same facility and route (the same endpoint, or an env repair's new id), else connect to the
    facility the call was for first and `look` before repeating anything (the user's yes was for it)."""
    was = CALL_ENDPOINT.get()
    a = f"{was.name} (endpoint {was.endpoint})" if was is not None else "the endpoint it started on"
    b = (f"{facility_key(app)} (endpoint {app.state.endpoint_id})" if app.state.endpoint_id is not None
         else "no endpoint (it was torn down)")
    said = "; ".join(f"{_WENT[s]}: {', '.join(p for p, st in parts if st == s)}" for s in ("sent", "maybe", "none")
                     if any(st == s for _p, st in parts))
    said = f"{said[:1].upper()}{said[1:]}"
    exc = call_changed(app)
    name = was.name if was is not None else "its facility"
    then = (f"{again}." if exc is not None and exc.same_facility else
            f"connect_facility to {name} first, then {look} before repeating anything; the user's yes was for {name}.")
    return (f"this call was for {a}; the session moved to {b} during it. {said or 'Nothing was sent'}. "
            f"Nothing more was read or sent after the move. {then}")


def _cancel_went(said: Cancelled, tried: bool) -> str:
    """The jobs' scancel/qdel in the three states: sent (its end marker came back), certainly not sent (refused before
    it went, or `_sent_nothing`: `unrun` without `maybe_sent`), else may have run."""
    if not tried or said.changed is not None or (said.unrun is not None and not said.maybe_sent):
        return "none"
    return "maybe" if said.unrun is not None or said.error is not None else "sent"


def _moved_block_words(app: AppCtx, rows: list[dict[str, Any]]) -> str | None:
    """The compute block an envelope admitted, after a move: still able to bill (a re-bind drops the shapes, not the
    block) — named from the session's own block (`Block.reservation`) where that is still known, as the normal path
    names it; on a facility endpoint until it idles out (no cancel channel there), else until a stop on it ends it."""
    if not any(j.get("source") == "pool_block" and j.get("state") in JOB_LIVE for j in rows):
        return None
    rt = app.shapes.get("compute")
    mine = next((j for j in rows if rt is not None and j["id"] == rt.block.reservation), None)
    job = f" (job {mine['native_id']})" if mine is not None and mine.get("native_id") else ""
    was = CALL_ENDPOINT.get()
    how = (f"until it idles out or a stop on {was.name} ends it" if was is not None and was.route else
           "until it idles out or reaches its walltime (hpc-bridge has no cancel channel there)")
    return f"The compute block it admitted{job} may still bill {how}."


def _moved_cancel(app: AppCtx, ident: str, mode: str, live: list[dict[str, Any]], parts: list[tuple[str, str]],
                  block: str | None = None) -> CancelResult:
    """A cancel the session moved during: THE answer (`moved_words`), what can still bill counted."""
    words = moved_words(app, parts, again=f"Call cancel('{ident}', '{mode}') again", look=f"check status('{ident}')")
    return CancelResult(id=str(ident), status="draining", mode="abort" if mode == "abort" else "drain",
                        in_flight=len(live), blocks_left=_left(live),
                        notice=f"{ident}: {words}" + (f" {block}" if block else ""))


@says_ssh_rides
@binds_call_endpoint(lambda exc, app, ident, mode="drain", **_kw: _moved_cancel(app, ident, mode, [],
                                                                                [("its cancel", "none")]),
                     tool="cancel", waiting=lambda exc, app, ident, mode="drain", **_kw: in_flight_cancel(ident, mode,
                                                                                                        exc))
async def cancel(app: AppCtx, ident: str, mode: str = "drain") -> CancelResult:
    if mode not in ("drain", "abort"):
        return CancelResult(id=str(ident), status="refused", notice=f"mode must be drain or abort, not {mode!r}")
    led = _ledger(app)
    if JOB_ID.match(ident):
        row = led.job(ident)
        if row is None:
            return CancelResult(id=ident, status="refused", mode=mode,  # type: ignore[arg-type]
                                notice=f"no job {ident} in the ledger")
        rows = [row]
        eid = row["envelope_id"]
        env_row = led.envelope(eid) or {}
    elif ENV_ID.match(ident):
        found = led.envelope(ident)
        if found is None:
            return CancelResult(id=ident, status="refused", mode=mode,  # type: ignore[arg-type]
                                notice=f"no envelope {ident} in the ledger")
        env_row = found
        rows = led.jobs(envelope_id=ident)
        eid = ident
    else:
        return CancelResult(id=str(ident), status="refused", mode=mode,  # type: ignore[arg-type]
                            notice=f"{ident!r} is no job or envelope id")
    if (why := _not_ours_here(app, ident, env_row, rows, mode)) is not None:
        return CancelResult(id=ident, status="refused", mode=mode, notice=why)  # type: ignore[arg-type]
    if ENV_ID.match(ident) and env_row["state"] in ENVELOPE_ADMITTING:
        led.update_envelope(ident, state="draining", close_reason=f"cancel('{ident}', '{mode}')")
    live = [j for j in rows if j.get("state") in JOB_LIVE and j.get("source") not in RESERVATIONS]
    # a cancel is the user's choice: it ends an adopted job too (an at_deadline abort ends one only with no time limit)
    targets = live
    natives = [str(j["native_id"]) for j in targets if j.get("native_id")]
    unsent = [j for j in targets if not j.get("native_id")]
    acting = mode == "abort" or ident.startswith("job-")
    if (natives or unsent) and acting and not _can_reach(app):
        return CancelResult(id=ident, status="draining", mode=mode, in_flight=len(live),  # type: ignore[arg-type]
                            blocks_left=_left(live),
                            notice=(f"No login channel to the facility is bound here: nothing was cancelled. Call "
                                    f"connect_facility first, then cancel('{ident}', '{mode}') again."))
    said = Cancelled()
    for j in unsent:   # an admission in flight gives up (a drain admits nothing more either)
        if acting or j.get("state") == "reserved":
            led.update_job(j["id"], cancel_requested=1)
    names: list[str] = []
    if acting:   # a submit of unknown fate is cancelled by its name
        names = [j["id"] for j in unsent if j.get("state") == "submit_unknown"
                 or (j.get("state") == "reserved" and j["id"] not in app.jobs_admitting)]
        if natives or names:
            said = await _scancel(app, natives, pending_only=mode == "drain" and ident.startswith("job-"), names=names,
                                  listing=True, ssh=True)
            if said.changed is not None:   # nothing sent: no listing, no reading, nothing written of the next endpoint
                return _moved_cancel(app, ident, mode, live, [(f"the cancel of {' '.join(natives) or 'its jobs'}",
                                                               "none")])
    # batch phase 3a (review round 1): an envelope's campaigns are its too — its drain drains them, its abort aborts
    # them (each its own pool only), and nothing of it is said to be over while one can still bill
    camp_left: list[CancelResult] = []
    fac_left: list[CancelResult] = []   # a facility endpoint's campaigns: drained, `draining` final there (phase 3b)
    camp_all: list[CancelResult] = []
    if ENV_ID.match(ident):
        from . import pool

        for cp in led.campaigns(envelope_id=ident, states=("open", "paused", "aborting")):
            if pool._facility_pool(cp):   # `draining` final there; an abort only through its blocks' stewards
                steward = isinstance(pool.channel_for(app, cp), pool.StewardChannel)
                fac_left.append(r := await pool.cancel_campaign(app, cp["id"], mode if steward else "drain"))
                camp_all.append(r)
                continue
            r = await pool.cancel_campaign(app, cp["id"], mode)
            camp_all.append(r)
            if r.status != "down":
                camp_left.append(r)
    camp_sent = any(r._went == "sent" for r in camp_all)   # POSITIVE evidence a campaign abort of it went
    if call_changed(app) is not None:   # the session moved during it: ONE answer, each part in its three states
        tried = bool(acting and (natives or names))
        if tried and _cancel_went(said, tried) == "sent":   # its own listing came back from A: recorded (round 4)
            _end_unlisted(led, [j for j in rows if j["id"] in {t["id"] for t in targets}], said.listed)
        rows = [led.job(j["id"]) or j for j in rows]
        parts = [(f"the cancel of {' '.join(natives) or 'its jobs by name'}", _cancel_went(said, tried))] if tried \
            else []
        parts += [(f"{r.id}'s {r.mode}", r._went) for r in camp_all]
        still = [j for j in rows if j.get("state") in JOB_LIVE and j.get("source") not in RESERVATIONS]
        return _moved_cancel(app, ident, mode, still, parts,
                             _moved_block_words(app, rows) if ident.startswith("env-") else None)
    await tick(app, envelope_ids=[eid])
    rows = [led.job(j["id"]) or j for j in rows]
    if acting:   # a job the cancel's own read lists no more has ended, whatever the accounting says yet (#367)
        _end_unlisted(led, [j for j in rows if j["id"] in {t["id"] for t in targets}], said.listed)
    still = [j for j in rows if j.get("state") in JOB_LIVE and j.get("source") not in RESERVATIONS]
    e = led.envelope(eid)
    # a block reservation the meter reads keeps it draining until a reading settles it (`keeps_open`; the block itself
    # bills on: a cancel ends the envelope's jobs, never the block)
    metered = [j for j in rows if j.get("source") == "pool_block" and keeps_open(j)]
    if e is not None and e["state"] == "draining" and not still and not metered and not camp_left \
            and ident.startswith("env-") \
            and not led.campaigns(envelope_id=ident, states=("open", "paused", "aborting")):
        led.update_envelope(eid, state="closed", closed_at=_now())
    what = _cancel_words(said, [j for j in rows if j["id"] in {t["id"] for t in targets} and j.get("native_id")],
                         drain=mode == "drain", sched=scheduler_of(app),
                         again=f"call cancel('{ident}', '{mode}') again") if acting and natives else ""
    if not what and acting and said.unrun is not None:   # a cancel by name alone the login channel did not run (r2, S2)
        what = (f"the cancel by name may or may not have reached the scheduler ({said.unrun}) — call cancel('{ident}', "
                f"'{mode}') again shortly" if said.maybe_sent else
                ("the cancel by name was not run" if LOGIN_CHANNEL in said.unrun else
                 "the login channel did not run the cancel by name") + f" ({said.unrun}): nothing was sent — call "
                f"cancel('{ident}', '{mode}') again shortly")
    if not what and acting and names and said.unrun is None and said.error is None:
        # a cancel by name that ran to its end, on the login channel or a ride: sent — its scheduler's answer is not
        # read (it names no job id), so the reading shows what it found (review round 3, T2: "nothing was cancelled")
        what = (f"the cancel by name was sent for {', '.join(f'hpcb-{n}' for n in names)} (a submit whose job id is "
                f"not known); whether it found a job the scheduler does not say here — the next reading shows it "
                f"(status('{ident}'))")
    if not what:
        what = ("drained: it admits nothing more" if mode == "drain" else
                "no submitted job of it to cancel; its campaign(s) were sent their abort" if camp_sent else
                "nothing was cancelled")
    # a block reservation the meter reads that still keeps the envelope draining (`metered`, read again after the
    # cancel's own reading): said, and never `down` while one is live (review of #426, n2)
    metered = [r for r in (led.job(j["id"]) or j for j in metered) if keeps_open(r)] if ENV_ID.match(ident) else []
    status_ = "draining" if still or camp_left or fac_left or metered else "down"
    listed = ", ".join(str(j.get("native_id") or f"{j['id']} (not yet submitted)") for j in still)
    again = " (abort ends them)" if mode == "drain" else " until it says down"
    tail = (f" {len(still)} job(s) can still bill: {listed} — call cancel again{again}." if still else "")
    if camp_left:
        def _one(r: CancelResult) -> str:
            listed_ = ", ".join(b.job_id or "?" for b in r.blocks_left)
            return f"{r.id} ({r.in_flight} row(s) out" + (f", job(s) {listed_} listed" if listed_ else "") + ")"

        tail += (" Its campaign(s) can still bill: " + "; ".join(_one(r) for r in camp_left)
                 + f" — call cancel('{ident}', '{mode}') again until it says down.")
    if fac_left:   # drain-only there: final, never "call again"
        cannot = "an abort cannot be done there, so " if mode == "abort" and any(r.mode != "abort" for r in fac_left) \
            else ""
        tail += (f" Its campaign(s) on a facility endpoint are drained — {cannot}`draining` is final there (hpc-bridge "
                 "has no channel to that scheduler): " + " ".join(r.notice or r.id for r in fac_left))
    block = _admitted_block_words(app, rows) if ident.startswith("env-") else None
    rt = app.shapes.get("compute")
    current = rt.block.reservation if rt is not None and block is not None else None
    # each other live block reservation of it (one a stop released, its job still to be read ended): what settles it
    res = "; ".join(f"its compute block's reservation {r['id']} (job {r.get('native_id')}, "
                    f"{r.get('sched_state') or str(r.get('state')).upper()} when last read) can still bill until a "
                    f"reading finds it ended — status('{ident}') reads it" for r in metered if r["id"] != current)
    if not still and not camp_left and not fac_left:
        if block is None and not res:
            tail = " Nothing of it can bill now."
        else:
            tail = (" Its jobs can bill no more, but " + "; and ".join(w for w in (
                f"{block}; any later envelope counts it" if block is not None else None, res or None) if w) + ".")
    elif block is not None or res:
        tail += " Beside them, " + "; ".join(w for w in (block, res or None) if w) + "."
    left = _left(still) + [b for r in camp_left + fac_left for b in r.blocks_left]
    return CancelResult(id=ident, status=status_, mode=mode,  # type: ignore[arg-type]
                        in_flight=len(still) + sum(r.in_flight for r in camp_left + fac_left),
                        blocks_left=left, notice=f"{ident}: {what}.{tail}")


# ---- D2: the gate and the adoption after the fact (round 3, the user's decision: what the design says) ---------------

_SUBMITTERS = frozenset({"sbatch", "qsub"})


def _submits(sub: Submission | None) -> bool:
    """Whether the command line submits a batch job by hand ANYWHERE in it (review A4: `srun …; sbatch x` was named by
    its first call, srun, and never gated)."""
    return sub is not None and bool(_SUBMITTERS & {sub.command, *sub.names})


def gate_envelope(app: AppCtx, sub: Submission | None) -> dict[str, Any] | None:
    """The envelope a recognised hand sbatch / qsub must ask about (D2 (c)): this session's admitting envelope on this
    SSH facility. None: no gate (no envelope here, or the command submits no batch job — #176's advisory stands)."""
    if not _submits(sub) or not facility_caps(app).supports_direct_jobs:
        return None
    try:
        envs = [e for e in _ledger(app).envelopes(facility=facility_key(app), states=ENVELOPE_ADMITTING)
                if e.get("approved_by") == app.session_token and float(e["deadline"]) > _now()]
    except LedgerError:
        return None
    return envs[0] if envs else None


def gated_outcome(app: AppCtx, e: dict[str, Any], sub: Submission) -> ShellOutcome:
    info = envelope_info(app, e)
    which = next((n for n in (*sub.names, sub.command) if n in _SUBMITTERS), sub.command)
    return ShellOutcome(
        phase="needs_confirmation", block_state="cold", envelope=info,
        notice=(f"This command submits a scheduler job by hand (`{which}`) while envelope {e['id']} is open "
                f"({fig_down(info.remaining)} of {fig(info.cap)} {info.unit} left, deadline {info.deadline}): "
                "hpc-bridge asks first — NOTHING ran. Ask the user. On their yes, call run_shell again with the "
                "same command and confirm_spend=True: it runs as it is, and the jobs of the user's that appear "
                "while it runs are adopted after the fact — ledgered as job- ids, counted against the envelope at "
                "their full request, named — with NO envelope deadline applied to them; if they put the envelope "
                "over its cap, it admits nothing more. hpc-bridge never cancels them on its own: stop_endpoint asks "
                "about them by name, and cancel('job-…') ends one."))


def _hand_dir(h: dict[str, Any]) -> str:
    """Where a hand submit's snapshots live: <session state dir>/hands/<token> (the row's `mark_path` is its `after`
    file — the column kept its name from the hold design)."""
    return str(h["mark_path"]).rsplit("/", 1)[0]


def open_hand(app: AppCtx, e: dict[str, Any], session: session_shell.Session) -> dict[str, Any]:
    """The user said yes to a gated hand submit: its `hand` ledger row, written BEFORE the command is sent, so whatever
    becomes of the call its jobs are adopted. No login call: the snapshots are taken in the command's own shell."""
    led = _ledger(app)
    token = secrets.token_hex(6)
    hd = f"{session.state_dir}/hands/{token}"
    led.add_hand(token, envelope_id=e["id"], facility=facility_key(app), session=app.session_token,
                 mark_path=f"{hd}/after")
    row = next((h for h in led.hands(facility=facility_key(app)) if h["token"] == token), None)
    assert row is not None
    return row


def drop_hand(app: AppCtx, h: dict[str, Any], why: str) -> None:
    """The command never ran (its block was cold, its spend unconfirmed, the call was cancelled first…): the hand is
    closed at once — an open one would read later jobs of the user's as this command's (review r2, P1)."""
    _ledger(app).update_hand(h["token"], state="closed", note=f"never ran: {why}"[:200])


def _snap_fn(sched: str) -> str:
    """`__hpcb_snap FILE`: the user's job ids the scheduler lists now, one a line, into FILE — and FILE.ok when it
    could be read (bounded)."""
    ad = adapter_for(sched)
    match ad.name:
        case "pbs":
            read, norm = f"__hb_bound qselect -u {_USER}", "sed -n '/./p'"
        case "slurm":
            read, norm = f"__hb_bound squeue -h -u {_USER} -o %i", "sed -n 's/_.*//;/./p'"
        case _:
            assert_never(ad.name)
    return ('__hpcb_snap() { local __ids; rm -f "$1.ok"; '
            f'if __ids=$({read} 2>/dev/null); then printf \'%s\\n\' "$__ids" | {norm} | sort -u > "$1" && '
            ': > "$1.ok"; fi; }\n')


def hand_command(app: AppCtx, h: dict[str, Any], command: str) -> str:
    """The gated command, UNMODIFIED, inside one remote shell that lists the user's jobs immediately before it and —
    into the session dir, so it is taken when the command ENDS even past the sync-wait — immediately after it (an `exit`
    in the command runs it from the EXIT trap, chained to the session's own). Nothing reaches the command's environment
    but two shell functions, unset after it."""
    b64 = shlex.quote(base64.b64encode(command.encode()).decode())
    hd = row_engine.quoted_dir(_hand_dir(h))
    return (f"{meter._bound()}\n{_snap_fn(scheduler_of(app))}"
            f"__hpcb_hd={hd}\n"
            'mkdir -p "$__hpcb_hd" 2>/dev/null\n'
            '__hpcb_after() { [ -n "${__hpcb_done:-}" ] && return 0; __hpcb_done=1; __hpcb_snap "$__hpcb_hd/after"; '
            'date +%s > "$__hpcb_hd/ended" 2>/dev/null; }\n'
            '__hpcb_tp=$(trap -p EXIT); __hpcb_t0=""\n'
            '[ -n "$__hpcb_tp" ] && eval "__hpcb_ta=( $__hpcb_tp )" && __hpcb_t0=${__hpcb_ta[2]}\n'
            'trap "__hpcb_x=\\$?; __hpcb_after; (exit \\$__hpcb_x); $__hpcb_t0" EXIT\n'
            '__hpcb_snap "$__hpcb_hd/before"\n'
            f'eval "$(printf %s {b64} | base64 -d)"\n'
            "__hpcb_hrc=$?\n"
            "__hpcb_after\n"
            'if [ -n "$__hpcb_t0" ]; then trap -- "$__hpcb_t0" EXIT; else trap - EXIT; fi\n'
            "unset -f __hpcb_after __hpcb_snap __hb_bound; unset __hpcb_hd __hpcb_tp __hpcb_ta __hpcb_t0 __hpcb_done\n"
            '(exit "$__hpcb_hrc")\n')


@dataclass
class _Request:
    native: str
    rate: float
    walltime_s: float
    tasks: int
    nodes: int
    partition: str | None
    account: str | None
    held: bool
    name: str
    deadline: float | None = None   # Slurm's Deadline, read back (UTC); None: none set (or PBS: soft)
    state: str = "PENDING"
    elapsed_s: float = 0.0          # how long it has run (Slurm's RunTime, PBS's resources_used.walltime)


def _slurm_time(s: str | None) -> float | None:
    if not s or not _LOCAL_TIME.match(s):
        return None
    return float(calendar.timegm(time.strptime(s, "%Y-%m-%dT%H:%M:%S")))


def _slurm_request(native: str, text: str) -> _Request | None:
    """A job's request from `scontrol show job -o` (run under TZ=UTC0): its billing — ReqTRES / AllocTRES (Slurm 23)
    or TRES, the most of them, else its CPUs —, its walltime, its tasks (every record's, a stepped array's `0-98:2`
    counted by its step: review A5), its deadline, whether it is held."""
    recs = [ln for ln in (text or "").splitlines() if "JobId=" in ln]
    if not recs:
        return None
    first: dict[str, str] = {}
    tasks = 0
    for ln in recs:
        kv = dict(re.findall(r"(\w+)=(\S*)", ln))
        first = first or kv
        tasks += meter.range_count(kv["ArrayTaskId"]) if kv.get("ArrayTaskId") else 1
    kv = first
    specs = [kv.get(k, "") for k in ("ReqTRES", "AllocTRES", "TRES")]
    bills = [b for b in (meter.tres(s, "billing") for s in specs) if b]
    cpus = [c for c in (meter.tres(s, "cpu") for s in specs) if c]
    bill = max(bills) if bills else (max(cpus) if cpus else None)
    if bill is None:
        try:
            bill = float(kv.get("NumCPUs") or 0) or None
        except ValueError:
            bill = None
    limit = kv.get("TimeLimit")
    try:
        wall = float(_parse_hhmmss(limit)) if limit and limit not in ("UNLIMITED", "Partition_Limit") else 0.0
    except (TypeError, ValueError):
        wall = 0.0
    try:
        nodes = int(str(kv.get("NumNodes") or "1").split("-")[0])
    except ValueError:
        nodes = 1
    if not bill:
        return None
    acct = kv.get("Account")
    return _Request(native, float(bill), wall, max(tasks, 1), nodes, kv.get("Partition") or None,
                    acct if acct not in (None, "", "(null)") else None,
                    kv.get("JobState") == "PENDING" and "held" in (kv.get("Reason") or "").lower(),
                    kv.get("JobName") or "", _slurm_time(kv.get("Deadline")), kv.get("JobState") or "PENDING",
                    float(_parse_hhmmss(kv.get("RunTime"))))


def _pbs_request(native: str, text: str) -> _Request | None:
    start = text.find("{")
    try:
        data = json.loads(text[start:]) if start >= 0 else {}
    except ValueError:
        return None
    for key, j in (data.get("Jobs") or {}).items():
        if _base(key) != _base(native):
            continue
        rl = j.get("Resource_List") or {}
        wall = meter._pbs_secs(rl.get("walltime")) or 0.0   # 0: no walltime — held to the envelope's horizon
        ncpus = rl.get("ncpus")
        if not isinstance(ncpus, int | float):
            return None
        tasks = meter.range_count(str(j["array_indices_submitted"])) if j.get("array_indices_submitted") else 1
        st = str(j.get("job_state") or "Q")
        used = meter._pbs_secs((j.get("resources_used") or {}).get("walltime")) or 0.0
        return _Request(native, float(ncpus), wall, tasks, int(rl.get("nodect") or 1), j.get("queue"),
                        j.get("Account_Name"), st == "H", str(j.get("Job_Name") or ""), None,
                        meter._PBS_STATE.get(st, "PENDING"), float(used))
    return None


def _request(sched: str, native: str, text: str) -> _Request | None:
    ad = adapter_for(sched)
    match ad.name:
        case "pbs":
            return _pbs_request(native, text)
        case "slurm":
            return _slurm_request(native, text)
        case _:
            assert_never(ad.name)


# What `_pbs_request` reads of a job: the login node keeps only these (`_req_cmd`).
_REQ_KEEP = ("job_state", "queue", "Account_Name", "Job_Name", "array_indices_submitted")
_REQ_KEEP_IN = {"Resource_List": ("walltime", "ncpus", "nodect"), "resources_used": ("walltime",)}


def _req_cmd(sched: str) -> str:
    """One job's request (`$__j`), on ONE line — the SDK keeps only a stream's last runner.SNIPPET_LINES lines, and
    up to READ_BATCH pretty-printed `qstat -f -F json` (about 76 lines a job) had lost the read's head: PBS's JSON
    reduced on the login node to what `_pbs_request` reads (`meter.pbs_one_line`, the meter's own reduction); Slurm's
    records (`scontrol show job -o` prints one per array task it lists) joined by RS, which `str.splitlines` splits on
    and the SDK's cut does not."""
    ad = adapter_for(sched)
    match ad.name:
        case "pbs":
            return (f'__q=$(__hb_bound qstat -f -F json "$__j" 2>&1); '
                    f'{meter.pbs_one_line("__q", _REQ_KEEP, _REQ_KEEP_IN)}')
        case "slurm":
            return f'__hb_bound env TZ=UTC0 scontrol show job -o "$__j" 2>&1 | tr "\\n" "{meter._JOIN_OCTAL}"; echo'
        case _:
            assert_never(ad.name)


def _req_chunks(raw: str) -> dict[str, str]:
    body = raw.split("HPCB_REQ_END")[0]
    parts = re.split(r"^HPCB_REQ (\S+)\s*$", body, flags=re.M)
    return {parts[i]: parts[i + 1] for i in range(1, len(parts) - 1, 2)}


READ_BATCH = 100   # requests one login call reads; what is left is read by the next call (nothing hinges on it)
REQ_BEGIN = "HPCB_REQ_BEGIN"   # a read of requests' first line (`_read_requests`): one without it came back cut


async def _read_requests(app: AppCtx, natives: list[str]) -> dict[str, _Request]:
    """Up to READ_BATCH jobs' requests in ONE login call (each read bounded, each on one line: `_req_cmd`). Not read is
    never "the scheduler did not describe them": raises meter.Cut when the SDK's line cut took the read's head, and —
    when the login channel did not run it to its end (no `HPCB_REQ_END`: review round 1, B4) — LoginRefusal when no
    Globus login works, LoginUnanswered when it gave no answer (`_no_answer`: transient), else JobRefusal with what it
    said. `run`: as `_scancel`'s."""
    sched = scheduler_of(app)
    ids = [n for n in natives if NATIVE_ID.fullmatch(n)]
    if not ids:
        return {}
    each = " ".join(shlex.quote(n) for n in ids[:READ_BATCH])
    cmd = (f"{meter._bound()}set -f; echo {REQ_BEGIN}; for __j in {each}; "
           f"do echo \"HPCB_REQ $__j\"; {_req_cmd(sched)}; done; echo HPCB_REQ_END")
    out = await _login(app, cmd)
    if meter._cut(_text(out), REQ_BEGIN, "HPCB_REQ_END"):
        raise meter.Cut(f"the scheduler's description of the jobs: {meter.CUT_WORDS}")
    if "HPCB_REQ_END" not in _text(out):
        if (signin := _login_words(out)) is not None:
            raise LoginRefusal(f"the scheduler could not be read: {signin}")
        if _no_answer(out):
            raise LoginUnanswered(_no_answer_words(out)[:1200])
        raise JobRefusal(f"the scheduler could not be read: {_outcome_words(out)}"[:1000])
    got: dict[str, _Request] = {}
    for n, text in _req_chunks(_text(out)).items():
        r = _request(sched, n, text)
        if r is not None:
            got[n] = r
    return got


def _request_rate(app: AppCtx, r: _Request) -> tuple[float, str]:
    """A request's rate an hour and its unit: Slurm's own billing (its billing TRES, else its CPUs) in billing units;
    on PBS, which states none, the one rule (`held_rate`: node-hours on a queue with no charge weights) — never its
    ncpus called billing units (review 2026-12, round 1)."""
    if not sched_of(app).states_billing:
        return held_rate(app, r.partition, r.nodes, r.rate)
    return r.rate, UNIT


def _worst(app: AppCtx, r: _Request, rate: float, *, horizon_s: float = 0.0) -> tuple[float, float | None]:
    """(a request's worst case — every task, at `rate`, for its walltime and the charge allowance past it, never below
    the queue's minimum charge (review B4; resources.billed_hours); one with no walltime (UNLIMITED, a PBS job without
    one) for `horizon_s` and the allowance —, that minimum)."""
    shape = resources.shape_of(facility_meta(app).partitions, r.partition)
    min_h = shape.min_charge_h if shape is not None else None
    wall = r.walltime_s if r.walltime_s > 0 else horizon_s
    return r.tasks * rate * resources.billed_hours(wall, min_h), min_h


def _adopt_horizon(e: dict[str, Any], r: _Request) -> float:
    """The walltime an adopted job with no time limit of its own is held to: what it has run, and on to the
    envelope's deadline — as the meter held it before it was adopted."""
    return r.elapsed_s + max(0.0, float(e["deadline"]) - _now())


def _adopt_row(app: AppCtx, e: dict[str, Any], job_id: str, native: str, r: _Request, *, session: str,
               **fields: Any) -> float:
    """Ledger a job the user submitted themselves — adopted after a hand submit (D2) or by submit_job(adopt=…) — and
    return its worst case: reserved at its full request, never below the queue's minimum. It carries no deadline any
    scheduler enforces, so its row records none (review 2026-12, #6): a stop bound to another facility lists it until a
    read shows it ended. One with a time limit is `unheld`: the envelope's deadline never cancels it. One with no time
    limit has nothing else to bound it: submit_job(adopt=…) refuses it (`_no_limit`); a hand submit's — already
    submitted, so it cannot be refused — is held for what it has run and on to the envelope's deadline, and is the one
    adopted job an `abort` at that deadline ends (at `tick`'s first reading after it: a tool call, from any session;
    nothing watches the clock). Under `drain` nothing ends it, and no answer calls its figure a bound
    (`_unlimited_words`, `_adopted_words`). Costed by `_request_rate`, in the envelope's unit (the caller checks it)."""
    horizon = _adopt_horizon(e, r)
    rate, _unit = _request_rate(app, r)
    worst, min_h = _worst(app, r, rate, horizon_s=horizon)
    _ledger(app).reserve_job(e["id"], job_id, session=session, worst_case=worst, tasks=r.tasks, nodes=r.nodes,
                             account=r.account, partition=r.partition, source="adopt", native_id=native,
                             state={"RUNNING": "running"}.get(r.state, "held" if r.held else "queued"),
                             scheduler=scheduler_of(app), walltime_s=r.walltime_s or horizon, rate=rate,
                             min_charge_h=min_h, deadline=None, unheld=1 if r.walltime_s > 0 else 0, **fields)
    return worst


def _adopted_words(j: dict[str, Any]) -> str:
    """How an answer names a job the user submitted themselves (none for one hpc-bridge submitted)."""
    if j.get("source") != "adopt":
        return ""
    return ((", appeared while your approved command ran" if j.get("hand") else ", adopted")
            + (", no envelope deadline" if j.get("unheld") else
               ", no time limit of its own: counted only to the envelope's deadline; only at_deadline abort ends it, "
               "at hpc-bridge's first reading of the envelope after that deadline whose live listing (squeue, qstat) "
               "answers and shows it queued or running"))


@dataclass
class HandResult:
    jobs: list[JobInfo] = field(default_factory=list)
    notes: list[str] = field(default_factory=list)
    found: bool = False     # the command submitted something: a job of the user's appeared while it ran
    pending: list[str] = field(default_factory=list)   # jobs that appeared, not yet adopted (read-only, or unread)
    running: bool = False   # the command has not ended (no `after` snapshot yet)


def _skip_filter(skip: list[str]) -> str:
    """The login node's filter that leaves out the lines of jobs whose base id is in `skip`, as the scheduler prints
    them: PBS `123.server`, `123[].server`, `123[4].server`; Slurm `123`, `123_4` — never `1234`. (An exact match never
    took a PBS line, so the next call read the same jobs again, never the rest.)"""
    if not skip:
        return "cat"
    return "grep -vE " + " ".join("-e " + shlex.quote(f"^{re.escape(x)}([._[]|$)") for x in skip)


async def reconcile_hand(app: AppCtx, h: dict[str, Any], *, final: bool, adopt: bool = True) -> HandResult:
    """D2 after the user's yes (round 3, the user's decision): the jobs of the user's that appeared between the
    command's two snapshots — before it, and when it ENDED (in the session dir: never at this later call, so a job the
    user submits afterwards from their own terminal is never read as the command's) — are adopted after the fact:
    ledgered (source `adopt`, `unheld`: no envelope deadline applied), metered, reserved even past the cap (which then
    closes admission, said by how much). What one call cannot read (READ_BATCH) the next call adopts; nothing is ever
    cancelled here. `final`: the call's outcome says the command ended. `adopt=False` reads only (a stop that asks):
    `pending` names what appeared, `running` says the command has not ended. Once the session's endpoint changed under
    the read or its tick, nothing is adopted: the hand stays open for the next call on its facility (review round 1,
    C2)."""
    facility, endpoint = app.facility, app.state.endpoint_id   # the ones this read is for, to its end
    led = _ledger(app)
    sched = scheduler_of(app)
    res = HandResult()
    token = str(h["token"])
    e = led.envelope(str(h["envelope_id"]))
    hd = row_engine.quoted_dir(_hand_dir(h))
    known = sorted({_base(j["native_id"]) for j in led.jobs() if j.get("native_id")})
    excluded = set(json.loads((e or {}).get("excluded") or "[]"))
    skip = sorted(set(known) | {_base(x) for x in excluded})
    filt = _skip_filter(skip)
    diff = '{ [ -f "$hd/before.ok" ] && [ -f "$hd/after.ok" ] && comm -13 "$hd/before" "$hd/after"; } 2>/dev/null'
    old = [x for x in led.hands(facility=facility_key(app), states=("closed",)) if x["token"] != token][:20]
    rm = "".join(f"rm -rf {row_engine.quoted_dir(_hand_dir(x))} 2>/dev/null; " for x in old)
    reads = (f'for __j in $( {diff} | {filt} | head -n {READ_BATCH} ); do echo "HPCB_REQ $__j"; {_req_cmd(sched)}; '
             "done; " if adopt else "")
    # every part on few lines (the SDK's line cut: `_req_cmd`), the new jobs' ids too, joined by RS on one line
    cmd = (f"{meter._bound()}set -f; {rm if adopt else ''}hd={hd}; echo {REQ_BEGIN}; "
           '[ -f "$hd/before.ok" ] && echo HPCB_BEFORE_OK; [ -f "$hd/after.ok" ] && echo HPCB_AFTER_OK; '
           '[ -f "$hd/ended" ] && echo HPCB_CMD_ENDED; '
           f'echo HPCB_NEW_BEGIN; {diff} | tr "\\n" "{meter._JOIN_OCTAL}"; echo; echo HPCB_NEW_END; '
           f"{reads}echo HPCB_REQ_END")
    try:
        out = await _login(app, cmd)
    except Exception as exc:  # noqa: BLE001 - the next call reads it again
        if isinstance(exc, EndpointChanged) or _rebound(app, facility, endpoint):
            return _hand_rebound(res)
        res.notes.append(f"The jobs of an approved hand submit could not be read just now ({type(exc).__name__}); the "
                         "next call reads them again.")
        res.running = True
        return res
    raw = _text(out)
    if meter._cut(raw, REQ_BEGIN, "HPCB_REQ_END"):   # its head lost: not read — never "could not be listed"
        res.notes.append(f"The jobs of an approved hand submit were not read: {meter.CUT_WORDS}. The next call reads "
                         "them again.")
        res.running = True
        return res
    if "HPCB_REQ_END" not in raw:
        res.notes.append("The jobs of an approved hand submit could not be read just now; the next call reads them "
                         "again.")
        res.running = True
        return res
    if _rebound(app, facility, endpoint):
        return _hand_rebound(res)
    if adopt:
        for x in old:
            led.update_hand(x["token"], state="gone")
    return await _adopt_from(app, h, e, raw, res, final=final, adopt=adopt, known=set(known), excluded=excluded)


def _hand_rebound(res: HandResult) -> HandResult:
    """A hand submit's read or its tick the session's endpoint changed under: nothing adopted, the hand left open."""
    res.notes.append(f"The jobs of an approved hand submit were not adopted just now: {ENDPOINT_CHANGED}. The next "
                     "call on its facility adopts them.")
    res.running = True
    return res


async def _adopt_from(app: AppCtx, h: dict[str, Any], e: dict[str, Any] | None, raw: str, res: HandResult, *,
                      final: bool, adopt: bool, known: set[str], excluded: set[str]) -> HandResult:
    led = _ledger(app)
    sched = scheduler_of(app)
    token = str(h["token"])
    before_ok, after_ok = "HPCB_BEFORE_OK" in raw, "HPCB_AFTER_OK" in raw
    ended = "HPCB_CMD_ENDED" in raw
    body = raw.split("HPCB_NEW_BEGIN", 1)[-1].split("HPCB_NEW_END", 1)[0]
    new = [x.strip() for x in body.splitlines() if NATIVE_ID.fullmatch(x.strip())]
    skip = known | {_base(y) for y in excluded}   # by base id: the user's spelling of an id need not be qselect's
    fresh = [x for x in new if _base(x) not in skip]
    res.found = bool(new)
    now = _now()
    # a command still running keeps its hand open whatever became of its envelope; only a day, or no envelope, ends it
    stale = now - float(h.get("created_at") or now) > HAND_MAX_OPEN_S or e is None
    if not after_ok:
        if final and not ended:
            res.notes.append("@needs_after")   # the outcome says it ended, its own after-snapshot is missing (exec)
            return res
        if ended or stale:
            res.notes.append("The user's jobs could not be listed when the approved command ended, so what it "
                             "submitted cannot be told apart; the meter's sweep counts any such job (as one "
                             "hpc-bridge did not start).")
            if adopt:
                led.update_hand(token, state="closed", note="no after snapshot")
            return res
        res.running = True
        return res
    if not before_ok:
        res.notes.append("The user's jobs could not be listed before the approved command ran, so what it submitted "
                         "cannot be told apart; the meter's sweep counts any such job (as one hpc-bridge did not "
                         "start).")
        if adopt:
            led.update_hand(token, state="closed", note="no before snapshot")
        return res
    if not adopt or e is None:
        res.pending = fresh
        return res
    chunks = _req_chunks(raw)
    reqs = {_base(k): r for k, t in chunks.items() if (r := _request(sched, k, t)) is not None}
    tried = {_base(k) for k in chunks}
    unit = str(e.get("unit") or UNIT)
    take = [x for x in fresh if _base(x) in reqs]
    # one whose queue counts another unit is never added to the envelope, nor converted (review 2026-12, round 1)
    apart = [(x, u) for x in take if (u := _request_rate(app, reqs[_base(x)])[1]) != unit]
    take = [x for x in take if x not in {a for a, _u in apart}]
    if take:
        if (await tick(app, envelope_ids=[e["id"]], also_known={_base(x) for x in take})).rebound:
            return _hand_rebound(res)
        e = led.envelope(e["id"]) or e
    words: list[str] = []
    unlimited: list[str] = []
    for n in take:
        if _base(n) in {_base(j["native_id"]) for j in led.jobs() if j.get("native_id")}:
            continue   # another reconciliation took it meanwhile
        job_id = _new_id("job")
        worst = _adopt_row(app, e, job_id, n, reqs[_base(n)], session=str(e["approved_by"]), hand=token,
                           ignore_owner=True, reason="appeared while your approved command ran")
        if reqs[_base(n)].walltime_s > 0 or e.get("at_deadline") == "abort":
            words.append(f"{job_id} (scheduler job {n}, at most {fig_up(worst)} {unit})")
        else:   # nothing ends it (drain): its figure is no bound
            words.append(f"{job_id} (scheduler job {n}, {fig_up(worst)} {unit} to the envelope's deadline and no bound "
                         "after it)")
        if reqs[_base(n)].walltime_s <= 0:
            unlimited.append(f"{job_id} ({n})")
    if apart:
        end = adapter_for(sched).cancel
        res.notes.append(
            f"Job(s) {', '.join(f'{x} (in {u})' for x, u in apart)} appeared while your approved command ran but were "
            f"not adopted: their queue counts another unit than envelope {e['id']}'s {unit}, and the two are never "
            "added together nor converted. The meter lists them as jobs hpc-bridge did not start, and the envelope "
            f"admits nothing more while they can bill; hpc-bridge never cancels them on its own (the user can: "
            f"`{end} <id>`).")
    gave_up = [x for x in fresh if _base(x) in tried and _base(x) not in reqs]
    pending = [x for x in fresh if _base(x) not in tried]
    if words:
        info = envelope_info(app, led.envelope(e["id"]) or e)
        over = info.remaining < 0
        if over:
            led.exhaust_envelope(e["id"])
        res.notes.append(
            f"Adopted into envelope {e['id']} — jobs that appeared while your approved command ran: "
            f"{'; '.join(words)}. No envelope deadline is applied to them (they run to their own walltime); if one is "
            "not from that command, pass exclude_jobs=[its scheduler id] with the user's yes and it is not counted. "
            "hpc-bridge never cancels them on its own: stop_endpoint asks about them by name, and cancel('job-…', "
            "'abort') ends one."
            + (_unlimited_words(e, unlimited) if unlimited else "")
            + (f" The approved submit put envelope {e['id']} over its cap by {fig_up(-info.remaining)} {unit}: "
               "it admits nothing more until the user raises the cap or jobs end." if over else ""))
    if gave_up:
        res.notes.append(f"Job(s) {', '.join(gave_up)} appeared while the approved command ran but could not be read "
                         "(ended and purged?): the meter's sweep counts them if the scheduler still lists them.")
    if pending:
        res.notes.append(f"{len(pending)} more job(s) that appeared while it ran are adopted by the next call.")
        res.pending = pending
    elif adopt:
        led.update_hand(token, state="closed")
    res.jobs = [job_info(j) for j in led.jobs(envelope_id=e["id"]) if j.get("hand") == token]
    return res


def _unlimited_words(e: dict[str, Any], ids: list[str]) -> str:
    """What bounds a hand-submitted job with no time limit: only the envelope's deadline, and only under abort — which
    `tick` applies at the first reading after it, never by itself (review round 2)."""
    if e.get("at_deadline") == "abort":
        return (f" Except {', '.join(ids)}: no time limit, so it is counted to the envelope's deadline "
                f"({iso_utc(float(e['deadline']))}), and nothing else bounds it: at_deadline abort cancels it at "
                "hpc-bridge's first reading of the envelope after that deadline whose live listing (squeue, qstat) "
                "answers and shows it queued or running — the next tool call that reads it, from any session, or a "
                "connect's catch-up; until then it keeps billing.")
    return (f" Except {', '.join(ids)}: no time limit, so its count runs only to the envelope's deadline "
            f"({iso_utc(float(e['deadline']))}) and nothing bounds what it bills after that — a drain does not end it "
            "(at_deadline drain), and hpc-bridge never cancels it on its own: give it a walltime, or cancel it.")


async def _late_after(app: AppCtx, h: dict[str, Any]) -> None:
    """The call's outcome says the command ended, and its own after-snapshot is missing (an `exec` replaced its shell):
    taken now, the moment its outcome came back."""
    hd = row_engine.quoted_dir(_hand_dir(h))
    try:
        await _login(app, f"{meter._bound()}\n{_snap_fn(scheduler_of(app))}__hpcb_snap {hd}/after; "
                          f"date +%s > {hd}/ended 2>/dev/null; echo HPCB_LATE_AFTER")
    except Exception:  # noqa: BLE001 - the next call reads the hand again
        pass


async def finish_hand(app: AppCtx, h: dict[str, Any], out: ShellOutcome) -> tuple[ShellOutcome, bool]:
    """The gated command's outcome, reconciled whatever it was: the jobs that appeared while it ran, adopted — or, for
    a command still running, adopted by the next call once it ends."""
    final = out.phase == "complete"
    res = await reconcile_hand(app, h, final=final)
    if "@needs_after" in res.notes:
        await _late_after(app, h)
        res = await reconcile_hand(app, h, final=False)
    res.notes = [n for n in res.notes if n != "@needs_after"]
    if res.running and out.phase == "failed":   # the dispatch failed: whether it ran at all is not known
        drop_hand(app, h, "its dispatch failed")
        res.running = False
        res.notes.append("The command's dispatch failed, so whether it submitted anything is not known: any job it "
                         "did submit is counted by the meter's sweep (as one hpc-bridge did not start).")
    out.jobs = res.jobs
    e = _ledger(app).envelope(str(h["envelope_id"]))
    if e is not None:
        out.envelope = envelope_info(app, e)
    if res.notes:
        out.notice = (f"{out.notice} " if out.notice else "") + " ".join(res.notes)
    if res.running:
        out.notice = ((f"{out.notice} " if out.notice else "") + "The jobs it submits are adopted when it ends — by "
                      "the next status, submit_job or stop_endpoint call.")
    return out, res.found or res.running


RECONCILE_BUDGET_S = 60.0   # what one status / submit_job / stop spends on open hand submits, at most (review r2)


async def hand_results(app: AppCtx, *, budget_s: float = RECONCILE_BUDGET_S, adopt: bool = True) -> list[
        tuple[dict[str, Any], HandResult]]:
    """Every hand submit still open on this facility — a command that outlived its sync-wait, a server that died
    before it read the jobs — reconciled now (`adopt`; else only read: a stop that asks changes nothing), within
    `budget_s`; what is left waits for the next call."""
    if not _can_reach(app):
        return []
    try:
        hands = _ledger(app).hands(facility=facility_key(app))
    except LedgerError:
        return []
    out: list[tuple[dict[str, Any], HandResult]] = []
    started = time.monotonic()
    for h in hands:
        if time.monotonic() - started > budget_s:
            res = HandResult(running=True)
            res.notes.append(f"{len(hands)} approved hand submit(s) are open; the rest are read by the next call.")
            out.append((h, res))
            break
        try:
            res = await reconcile_hand(app, h, final=False, adopt=adopt)
        except Exception as exc:  # noqa: BLE001 - the next call tries again
            res = HandResult(running=True, notes=[f"An approved hand submit could not be read just now "
                                                  f"({type(exc).__name__})."])
        res.notes = [n for n in res.notes if n != "@needs_after"]
        out.append((h, res))
    return out


async def reconcile_pending(app: AppCtx, *, budget_s: float = RECONCILE_BUDGET_S) -> list[str]:
    """`hand_results`, adopting: what it said."""
    return [n for _h, res in await hand_results(app, budget_s=budget_s) for n in res.notes]


def _no_limit(app: AppCtx, native: str) -> JobStatus:
    """submit_job(adopt=…) of a job whose time limit cannot be read as a bound (Slurm UNLIMITED or Partition_Limit, a
    PBS job without a walltime of its own — as a shrink-to-fit job before it starts): refused. An adopted job carries
    no envelope deadline (it has none), so nothing would bound what it bills — the review of this branch: a 2 h
    envelope's adopt answer said "at most 8.67", and 10 h later the job had charged 40.67. Conservative on purpose."""
    ad = sched_of(app)
    match ad.name:
        case "pbs":
            give = f"qalter -l walltime=HH:MM:SS {native}"
        case "slurm":
            give = f"scontrol update JobId={native} TimeLimit=HH:MM:SS"
        case _:
            assert_never(ad.name)
    end = ad.end_command(native)
    return JobStatus(phase="refused", reason="unbounded", notice=(
        f"Job {native}'s time limit could not be read (unlimited, the partition's limit, or no walltime of its own "
        "yet), so what it can bill has no bound here and no envelope can hold it: nothing was adopted. Ask the user to "
        f"give it one (`{give}`, then adopt it again), to cancel it (`{end}`), or to leave it "
        "outside the envelope — the meter still counts it, to the envelope's deadline, as a job hpc-bridge did not "
        "start, and hpc-bridge never cancels it."))


def _adopt_refused(app: AppCtx, e: dict[str, Any], native: str, exc: EnvelopeError) -> JobStatus:
    """submit_job(adopt=…) of a job the envelope does not admit: nothing adopted, the job never cancelled. It runs on,
    and the meter counts it anyway, as a job hpc-bridge did not start. An adoption reads no cap and changes no limit,
    so the ways out are the user's: cancel it, or leave it outside the envelope — and, for a cap it does not fit
    (`EnvelopeExhausted`), adopt it again once the envelope's jobs have ended. A limit (partition, account, nodes,
    max_jobs) or a closed envelope does not change by waiting, so it names no adoption later."""
    end = sched_of(app).end_command(native)
    counted = ("Nothing was adopted. It runs on: the meter still counts it, to the envelope's deadline, as a job "
               "hpc-bridge did not start, and hpc-bridge never cancels it.")
    if isinstance(exc, EnvelopeExhausted):
        return JobStatus(phase="needs_confirmation", reason="envelope_exhausted", envelope=envelope_info(app, e),
                         notice=f"Job {native} does not fit envelope {e['id']}: {exc}. {counted} An adoption cannot "
                                f"raise the envelope's cap: ask the user whether to cancel it (`{end}`), to leave it "
                                "outside the envelope, or to adopt it again once the envelope's jobs have ended.")
    return JobStatus(phase="needs_confirmation", reason="envelope_limit", envelope=envelope_info(app, e),
                     notice=f"Envelope {e['id']} does not admit job {native}: {exc}. {counted} An adoption cannot "
                            f"change the envelope's limits: ask the user whether to cancel it (`{end}`) or to leave "
                            "it outside the envelope.")


async def _adopt_existing(app: AppCtx, native: str, *, req: EnvelopeRequest, confirm_spend: bool) -> JobStatus:
    """submit_job(adopt=<id>): a job already submitted by hand (before the envelope, or out of the gate's sight) is
    brought under this session's envelope — ledgered, reserved at its full request (never below the queue's minimum
    charge), metered, ended by a stop's cancel. It carries no envelope deadline, so the deadline never cancels it
    (`_adopt_row`) — which is why a job with no time limit is refused (`_no_limit`): nothing would bound what it bills.
    It is never cancelled for not fitting: it already runs; the user is asked. A read the login channel did not run to
    its end, or that came back cut, is `busy` — never "the scheduler did not describe it" (review round 1, B4); one
    that met no Globus login is refused `no_login`; and once the session's endpoint changed under it nothing is
    written (`endpoint_changed`, C2)."""
    facility, endpoint = app.facility, app.state.endpoint_id   # the ones this adoption is for, to its end
    e, _orphan = find_envelope(app, None)
    if e is None:
        envs = [x for x in _ledger(app).envelopes(facility=facility_key(app), states=ENVELOPE_ADMITTING)
                if x.get("approved_by") == app.session_token]
        e = envs[0] if envs else None
    if e is None:
        return _refused("adopt needs an open envelope of this session: submit_job a job first (its envelope)",
                        "envelope_needed")

    def busy(reason: str, why: str) -> JobStatus:   # not read just now: the same call again
        return JobStatus(phase="busy", reason=reason, envelope=envelope_info(app, e),
                         notice=f"Not adopted yet, and not refused: job {native} was not read ({why}). Call "
                                "submit_job(adopt=…) again with the same arguments.")

    def changed(exc: EndpointChanged | None) -> JobStatus:   # never "again" on another facility: its job X is not ours
        out = changed_job(exc or EndpointChanged(app, CALL_ENDPOINT.get()), done="adopted", call="submit_job(adopt=…)")
        out.envelope = envelope_info(app, e)
        return out

    try:
        reqs = await _read_requests(app, [native])
    except Exception as exc:   # the endpoint first (round 2, item 6): a failure met on another one is not a verdict
        if isinstance(exc, EndpointChanged) or _rebound(app, facility, endpoint):
            return changed(exc if isinstance(exc, EndpointChanged) else call_changed(app))
        if isinstance(exc, LoginRefusal):   # no Globus login works: refused, how to sign in said
            return JobStatus(phase="refused", reason="no_login", envelope=envelope_info(app, e),
                             notice=login_refusal_words(None, str(exc), call="submit_job",
                                                        nothing="Refused, nothing was adopted:"))
        if isinstance(exc, LoginUnanswered):
            return busy("login_channel_busy", str(exc))
        if isinstance(exc, meter.Cut):
            return busy("meter_unread", str(exc))
        if isinstance(exc, JobRefusal):   # the channel answered why not: refused, in its own words
            return _refused(f"job {native}: {exc}"[:1000])
        raise
    if _rebound(app, facility, endpoint):
        return changed(call_changed(app))
    r = reqs.get(native)
    if r is None:
        return _refused(f"job {native}: the scheduler did not describe it (gone, or not the user's)")
    if r.walltime_s <= 0:
        return _no_limit(app, native)
    rate, unit = _request_rate(app, r)
    if (why := unit_mismatch(e, unit)) is not None:   # a yes cannot fix it: refused
        return JobStatus(phase="refused", reason="envelope_unit", envelope=envelope_info(app, e),
                         notice=f"Refused: job {native}: {why}. Nothing was adopted.")
    worst, _min_h = _worst(app, r, rate)
    if not confirm_spend:
        return JobStatus(phase="needs_confirmation", reason="adopt", envelope=envelope_info(app, e),
                         notice=(f"Job {native} would be counted against envelope {e['id']} at its full request "
                                 f"(at most {fig_up(worst)} {unit}). Ask the user; on their yes call "
                                 "submit_job(adopt=…, confirm_spend=True)."))
    await tick(app, envelope_ids=[e["id"]], also_known={_base(native)})
    if _rebound(app, facility, endpoint):   # (a tick the endpoint changed under among them: `Tick.rebound`)
        return changed(call_changed(app))
    job_id = _new_id("job")
    try:
        worst = _adopt_row(app, e, job_id, native, r, session=app.session_token)
    except EnvelopeError as exc:   # adopt= never reads envelope.cap: no cap raise is named (decision 2026-12-06)
        return _adopt_refused(app, e, native, exc)
    row = _ledger(app).job(job_id) or {}
    return JobStatus(phase="queued", job=job_info(row), envelope=envelope_info(app, e),
                     notice=(f"job {native} adopted as {job_id} into envelope {e['id']} "
                             f"(at most {fig_up(worst)} {unit}). No envelope deadline is applied to it (it runs "
                             f"to its own walltime): hpc-bridge never cancels it on its own — stop_endpoint asks "
                             f"about it by name, and cancel('{job_id}', 'abort') ends it."))


# ---- the compute block, admitted against the envelope ----------------------------------------------------------------

def _changed_block(app: AppCtx, exc: EndpointChanged) -> EndpointStatus:
    """A block's admission whose reading met a changed endpoint: nothing reserved or started. On the same facility (a
    rebuild or repair) the same call again is the same request; on another — the yes this call carried was for the
    facility it started on — the facility bound now gets a fresh proposal first: its terms, stated to the agent before
    a yes of theirs counts there (server._ensure_endpoint_up, `AppCtx.ask_again_on`; review rounds 2–3, item 5)."""
    if exc.same_facility:
        again = " Call ensure_endpoint_up again with the same arguments."
    else:
        again = (" Ask the user about the block of the facility bound now before any yes: ensure_endpoint_up without "
                 "confirm_spend states its terms.")
    return EndpointStatus(status="needs_confirmation", reason="endpoint_changed", block_state="cold",
                          endpoint_id=app.state.endpoint_id, notice=f"Nothing was started: {exc}.{again}")


async def block_admission(app: AppCtx, shape: str, *, partition: str | None, account: str | None = None,
                          sizing: dict[str, Any] | None = None, walltime: str | None = None) -> EndpointStatus | None:
    """A compute block confirmed while this session's envelope is open is admitted against it: its worst case — the
    size THIS call confirms (its nodes, cores, partition, account: review B1), at the partition's billing, for its
    walltime (the one this call names, else the block's) and never below the queue's minimum charge — is reserved, or
    the confirmation is answered needs_confirmation naming the envelope. A confirmed block resized by a later
    confirmation is admitted again. None: no envelope here (the 0.1.18 floor alone), or it fits."""
    from . import warmth

    if shape != "compute" or not facility_caps(app).can_meter_scheduler:
        return None
    rt = app.shapes.get(shape)
    named = partition is not None or account is not None or bool(sizing) or walltime is not None
    if rt is not None and rt.spend_confirmed and not named:
        return None
    uec = dict(rt.user_endpoint_config) if rt is not None else warmth._seed_uec(app, shape)
    if not uec.get("compute"):
        return None
    if partition:
        uec["partition"] = partition
    if account:
        uec["account"] = account
    if walltime:
        uec["walltime"] = walltime
    for k, v in (sizing or {}).items():
        if v is None:
            uec.pop(k, None)
        else:
            uec[k] = v
    try:
        envs = [e for e in _ledger(app).envelopes(facility=facility_key(app), states=ENVELOPE_ADMITTING)
                if e.get("approved_by") == app.session_token and _account_ok(e, uec.get("account"))]
    except LedgerError:
        return None
    if not envs:
        return None
    e = envs[0]
    try:
        wall = float(_parse_hhmmss(uec.get("walltime"))) if uec.get("walltime") else 0.0
    except (TypeError, ValueError):
        wall = 0.0
    if (p := _priced(app, uec, wall)) is None:
        return EndpointStatus(status="needs_confirmation", block_state="cold", endpoint_id=app.state.endpoint_id,
                              notice=(f"Envelope {e['id']} is open, and this block's cost cannot be bounded (its "
                                      "partition's node size or the walltime is not known), so it cannot be admitted "
                                      "against the envelope: name cores=/nodes= and walltime=. Nothing was started."))
    return await _admit_block(app, shape, e, uec, p, wall)


@binds_call_endpoint(lambda exc, app, *_a, **_kw: _changed_block(app, exc), tool="ensure_endpoint_up",
                     waiting=lambda exc, app, *_a, **_kw: EndpointStatus(
                         status="busy", reason=CALL_IN_FLIGHT, block_state="cold", endpoint_id=app.state.endpoint_id,
                         notice=f"Nothing was started: {exc}."))   # (block_state: the server's, server._asked)
async def _admit_block(app: AppCtx, shape: str, e: dict[str, Any], uec: dict[str, Any], p: _Price,
                       wall: float) -> EndpointStatus | None:
    """`block_admission` past its early answers, which send nothing (a warm block's poll among them): its reading, then
    the block's reservation — bound to the endpoint it started on, and a call in flight for the re-bind guard."""
    size, rate, unit, min_h, worst = p.size, p.rate, p.unit, p.min_h, p.worst
    t = await tick(app, envelope_ids=[e["id"]])
    if t.rebound:   # nothing reserved for an endpoint no longer bound
        return _changed_block(app, call_changed(app) or EndpointChanged(app, None))
    e = _ledger(app).envelope(e["id"]) or e
    if (why := unit_refusal(e, unit, call=None)) is not None:   # a yes cannot fix it: refused, never asked
        return EndpointStatus(status="refused", reason="envelope_unit", block_state="cold",
                              endpoint_id=app.state.endpoint_id,
                              notice=f"Refused: this block: {why}. Nothing was started.{close_words(e)}")
    rid = _new_id("job")
    try:
        _ledger(app).reserve_job(e["id"], rid, session=app.session_token, worst_case=worst,
                                 nodes=size.nodes, account=uec.get("account"), partition=uec.get("partition"),
                                 source="pool_block", walltime_s=wall, rate=rate, min_charge_h=min_h,
                                 deadline=float(e["deadline"]))
    except EnvelopeExhausted as exc:
        if not math.isfinite(exc.held):   # the ledger failed closed on a hold it cannot read: said, never a figure
            return EndpointStatus(status="needs_confirmation", block_state="cold", endpoint_id=app.state.endpoint_id,
                                  notice=f"This block is not admitted: {unreadable_hold(e)} Nothing was started.")
        info = envelope_info(app, _ledger(app).envelope(e["id"]) or e)
        ways = "".join(f"{w}, " for w in _cheaper_blocks(app, e, uec, p, wall, left=exc.cap - exc.held))
        return EndpointStatus(status="needs_confirmation", block_state="cold", endpoint_id=app.state.endpoint_id,
                              notice=(f"This block does not fit envelope {e['id']}, which binds everything hpc-bridge "
                                      f"starts: it needs up to {fig_up(worst)} {unit} and "
                                      f"{fig_down(info.remaining)} of {fig(info.cap)} is left ({exc}). A block's "
                                      f"confirmation cannot raise the envelope's cap: ask the user {ways}"
                                      f"{'or ' if ways else ''}to wait for the envelope's jobs to end. Nothing was "
                                      "started."))
    except EnvelopeLimit as exc:
        allowed = " and ".join(_allowed_blocks(e, uec, size))
        how = (f": ask the user for {allowed}. Nothing was started." if allowed else   # max_jobs: none for a block
               f", and waiting does not help. Nothing was started.{close_words(e)}")
        return EndpointStatus(status="needs_confirmation", reason="envelope_limit", block_state="cold",
                              endpoint_id=app.state.endpoint_id,
                              notice=(f"Envelope {e['id']}, which binds everything hpc-bridge starts, does not admit "
                                      f"this block: {exc}. A block's confirmation cannot change the envelope's "
                                      f"limits{how}"))
    except EnvelopeError as exc:   # closed meanwhile, or past its deadline
        now_e = _ledger(app).envelope(e["id"]) or e
        how = (close_words(now_e) if now_e.get("state") in ENVELOPE_ADMITTING else   # past its deadline, not yet read
               " It admits nothing more, so this block is not admitted against it: the same call again starts it "
               "outside any envelope, on its own confirmation — ask the user whether to.")
        return EndpointStatus(status="needs_confirmation", reason="envelope_limit", block_state="cold",
                              endpoint_id=app.state.endpoint_id,
                              notice=f"Envelope {e['id']} does not admit this block: {exc}. Nothing was started.{how}")
    app.block_reserved[shape] = rid   # bound to the block this confirmation stands for (server._ensure_up_once)
    return None


@dataclass(frozen=True)
class _Price:
    """What a block is reserved at: its size, rate an hour and unit (resources.rate_of), the queue's minimum charge, and
    its worst case — the rate × max(walltime + the charge allowance, that minimum) (resources.billed_hours)."""

    size: resources.Size
    rate: float
    unit: str
    min_h: float | None
    worst: float


def _priced(app: AppCtx, uec: dict[str, Any], wall: float) -> _Price | None:
    """A block of compute config `uec` for `wall` seconds, priced as `block_admission` reserves it — or None when it
    cannot be bounded (its partition's node size or the walltime is not known)."""
    from .terms import block_size

    size, sh = block_size(app, uec)
    got = resources.rate_of(size, sh, scheduler_of(app))
    if got is None or not wall:
        return None
    rate, unit, _per = got
    min_h = sh.min_charge_h if sh is not None else None
    return _Price(size, rate, unit, min_h, rate * resources.billed_hours(wall, min_h))


def _cheaper_blocks(app: AppCtx, e: dict[str, Any], uec: dict[str, Any], p: _Price, wall: float, *,
                    left: float) -> list[str]:
    """The smaller blocks to name as ways out for a block over what an envelope has `left`: fewer nodes (more than one
    asked), fewer cores (a slice of more than one), a slice on a per-core partition the envelope allows (a whole
    node). Each is priced at its smallest — one node, one core — as admission prices it (`_priced`), and named only
    when that fits what is left, in the envelope's unit, and the facility takes it as ensure_endpoint_up checks a size
    (`terms.size_refusal`): a named way out is one that admits (review round 2: "fewer nodes" had been named where one
    node did not fit, and a slice on PBS, which bills a whole node-hour). None fits: only waiting is named."""
    from .terms import size_refusal

    size = p.size
    tries: list[tuple[str, dict[str, Any]]] = []   # (its words, what it changes: None clears a key)
    if size.nodes > 1:
        tries.append(("for a block of fewer nodes", {resources.NODES: 1}))
    elif size.whole_node is False and (size.cores or 0) > 1:
        tries.append(("for a slice of fewer cores", {resources.CORES: 1}))
    allowed = json.loads(e.get("partitions") or "[]")
    here = uec.get("partition")
    for part in facility_meta(app).partitions:
        if part.kind == "per_core" and (not allowed or part.name in allowed) and (
                size.whole_node is not False or part.name != here):
            tries.append((f"for a slice on per-core partition {part.name!r}",   # with its own default memory
                          {"partition": part.name, resources.NODES: 1, resources.CORES: 1, resources.WHOLE: False,
                           resources.MEM: None}))
    out = []
    for words, change in tries:
        after = {k: v for k, v in {**uec, **change}.items() if v is not None}
        q = _priced(app, after, wall)
        if q is None or q.unit != p.unit or q.worst > left + 1e-9:
            continue
        if size_refusal(app, after, {k: v for k, v in change.items() if k != "partition"}, set(change)) is None:
            out.append(words)
    return out


def _allowed_blocks(e: dict[str, Any], uec: dict[str, Any], size: resources.Size) -> list[str]:
    """What an envelope's limits admit, for each one this block is outside: its partitions, accounts, nodes per block
    (a block's own ways out; max_jobs, a total over the envelope's life, has none)."""
    out: list[str] = []
    parts = json.loads(e.get("partitions") or "[]")
    if parts and uec.get("partition") and uec.get("partition") not in parts:
        out.append(f"a partition the envelope allows ({', '.join(parts)})")
    accounts = json.loads(e.get("accounts") or "[]")
    if accounts and (uec.get("account") or "") not in accounts:
        out.append(f"an account the envelope allows ({', '.join(accounts)})")
    most = int(e.get("max_nodes_per_block") or 0)
    if most and size.nodes > most:
        out.append(f"a block of at most {most} node{'' if most == 1 else 's'}")
    return out


# ---- the stop --------------------------------------------------------------------------------------------------------

def _facility_of(led: Ledger, j: dict[str, Any], cache: dict[str, str | None]) -> str | None:
    eid = str(j["envelope_id"])
    if eid not in cache:
        cache[eid] = (led.envelope(eid) or {}).get("facility")
    return cache[eid]


async def billing_jobs(app: AppCtx, *, reconcile: bool = True, fresh: bool = True) -> list[dict[str, Any]]:
    """Every Jobs-mode job of ours that can still bill — any session's, a dead server's included, an adopted one
    too — on ANY facility (review B6): this facility's read fresh by the meter when a login channel is bound (its open
    hand submits adopted first, with `reconcile`); every other's, the ledger's last view, bounded by its deadline and
    walltime only where the scheduler enforces the deadline. `fresh=False`: no meter read, this facility's jobs judged
    as every other's (a teardown: it reads once it has claimed its endpoint, whose login-node ops own the channel).
    Compute blocks are not here: the stop releases those."""
    led = _ledger(app)
    fac = facility_key(app)
    here = fresh and app.state.endpoint_id is not None and _can_reach(app)
    if here:
        if reconcile:
            await reconcile_pending(app, budget_s=30.0)
        ids = [e["id"] for e in led.envelopes(facility=fac) if any(j.get("state") in JOB_LIVE
                                                                   for j in led.jobs(envelope_id=e["id"]))]
        if ids:
            await tick(app, envelope_ids=ids)
    now = _now()
    cache: dict[str, str | None] = {}
    out = []
    live = led.jobs(states=JOB_LIVE)
    end_ran_out(led, live, now)   # one last read running whose walltime has run out since bills nothing more (#368)
    for j in live:
        if j.get("state") not in JOB_LIVE:
            continue
        if j.get("source") in NOT_TICKED:   # a block's, a campaign's, a swarm's: the stop asks about or releases those
            continue                        # itself
        if here and _facility_of(led, j, cache) == fac:
            out.append(j)
            continue
        # aged out by deadline + walltime only where the scheduler enforces the deadline (Slurm): a PBS job carries
        # none, and stays until a read shows it ended (review r2)
        dl = j.get("deadline")
        if (dl is None or not adapter_for(j.get("scheduler")).has_deadline
                or now < float(dl) + float(j.get("walltime_s") or 0.0)):
            out.append(j)
    return out


def _jobs_words(app: AppCtx, rows: list[dict[str, Any]]) -> str:
    led = _ledger(app)
    fac = facility_key(app)
    cache: dict[str, str | None] = {}
    out = []
    for j in rows:
        info = job_info(j)
        where = _facility_of(led, j, cache)
        out.append(f"{j.get('native_id') or 'not yet submitted'} ({j['id']}, {info.state}"
                   + (f", {info.reason}" if info.reason else "")
                   + (f", up to {fig_up(info.charged + info.committed)} {info.unit} held" if is_past(info) else
                      f", up to {fig_up(info.committed)} {info.unit} more") + f", envelope {j['envelope_id']}"
                   + (f", on {where}: connect_facility to it to cancel it" if where and where != fac else "")
                   + _adopted_words(j) + ")")
    return "; ".join(out)


def hand_words(results: list[tuple[dict[str, Any], HandResult]]) -> str:
    """What open hand submits leave unaccounted: jobs that appeared and are not adopted yet, commands still running."""
    parts = []
    for _h, res in results:
        if res.pending:
            parts.append("job(s) " + ", ".join(res.pending) + " appeared while your approved command ran (not yet "
                         "adopted: the next call that proceeds adopts them)")
        if res.running:
            parts.append("an approved hand-submit command is still running (the jobs it submits are adopted when it "
                         "ends)")
    return "; ".join(parts)


def session_block(app: AppCtx, eid: str | None) -> dict[str, Any]:
    """A refusal's block fields for endpoint `eid`, by the busy refusal's rule (server._busy_block_refusal): the
    session's compute block, warm with its job while there is one (the branch's review round 2: refusals had said
    cold while it ran) — else a block that may still bill there (review round 3: an earlier server's, or one a re-bind
    left, had read cold): what a re-bind left up (`app.ssh_left`), a block a stop or switch left (`left_blocks`), or a
    block record not known to have ended — this session's or a gone server's, never another live session's (round 4:
    its block is its own). Cold when none is known."""
    rt = app.shapes.get("compute") if eid is not None and app.state.endpoint_id == eid else None
    if rt is not None:
        return {"block_state": "warm", "block_job_id": rt.block.job}
    job = _block_left(app, eid) if eid is not None else None
    return {"block_state": "warm" if job else "cold", "block_job_id": job}


def _block_left(app: AppCtx, eid: str) -> str | None:
    """The scheduler job of a block that may still bill on endpoint `eid` with no compute shape of this session there
    (`session_block`), or None. Of several records, the latest confirmed (then the highest request: the same pick
    whatever order they were written in)."""
    left = app.ssh_left.get(eid)
    if left is not None and left.up and left.job:
        return left.job
    now = time.monotonic()
    if lb := [b for b in app.left_blocks if b.endpoint_id == eid and b.kind == "block" and b.job
              and (b.ends_by is None or b.ends_by > now)]:
        return lb[-1].job
    led = batch.ledger_if_any(app)
    try:
        recs = [r for r in led.open_blocks(eid) if r.get("job") and earlier._whose(app, r) in ("mine", "earlier")
                ] if led is not None else []
    except Exception:  # noqa: BLE001 - a record that cannot be read names nothing here
        recs = []
    if not recs:
        return None
    return str(max(recs, key=lambda r: (float(r.get("confirmed_at") or 0.0), str(r.get("request") or "")))["job"])


def reachable(app: AppCtx) -> bool:
    """Whether a cancel can reach this facility's scheduler from here: the login channel of an endpoint hpc-bridge
    stood up. A facility endpoint has none, and nothing is bound with nothing bound."""
    return _can_reach(app)


def open_hands(app: AppCtx) -> int:
    """How many approved hand submits of this facility are still open (a command still running, or not read since),
    from the ledger alone — no read of the login node, no await. 0 with no ledger, or one that cannot be read."""
    led = batch.ledger_if_any(app)
    if led is None:
        return 0
    try:
        return len(led.hands(facility=facility_key(app)))
    except LedgerError:
        return 0


def cancellable(app: AppCtx, rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """The jobs of `rows` a cancel from here can reach: this facility's, while its login channel is bound."""
    if not _can_reach(app):
        return []
    led, fac = _ledger(app), facility_key(app)
    cache: dict[str, str | None] = {}
    return [j for j in rows if _facility_of(led, j, cache) == fac]


def user_cancel(rows: list[dict[str, Any]], sched: str = "slurm") -> str:
    """The user's own cancel of `rows` on the login node: `scancel 1 2` / `qdel 3.pbs` (by name for one not yet given
    its scheduler id) — each by its row's scheduler, else `sched`."""
    out = []
    for ad in (SLURM, PBS):
        mine = [j for j in rows if adapter_for(j.get("scheduler") or sched) is ad]
        ids = [str(j["native_id"]) for j in mine if j.get("native_id")]
        if ids:
            out.append(f"`{ad.end_command(' '.join(ids))}`")
        out += [f"`{_end_by_name(ad, 'hpcb-' + str(j['id']))}`" for j in mine if not j.get("native_id")]
    return " and ".join(out)


def _end_by_name(ad: SchedulerAdapter, name: str) -> str:
    """The user's own cancel of a job by its name (one not yet given its scheduler id)."""
    match ad.name:
        case "slurm":
            return f"scancel --name={name}"
        case "pbs":
            return f"qdel $(qselect -N {name})"
        case _:
            assert_never(ad.name)


def stop_question(app: AppCtx, rows: list[dict[str, Any]],
                  hands: list[tuple[dict[str, Any], HandResult]] | None = None, *,
                  op: Literal["stop", "teardown"] = "stop", open_hands: int = 0) -> EndpointStatus:
    """A stop or a teardown while Jobs-mode jobs of ours can still bill: ask first, change nothing. A teardown asks it
    too (the user's choice of 2026-12-06, option b): its cancel rides the endpoint it removes, so it ends them first.
    `hands`: the stop's read of the open hand submits; `open_hands`: the teardown's count of them, from the ledger
    (it reads nothing before it claims its endpoint) — what they submit is adopted and cancelled by jobs="cancel"."""
    unread = hand_words(hands or [])
    if open_hands:
        unread += (("; " if unread else "") + f"{open_hands} approved hand-submit command(s) not read since they ran: "
                   "the jobs they submit are not adopted yet (jobs=\"cancel\" adopts and cancels them)")
    what = (f"{len(rows)} Jobs-mode job(s) of ours can still bill — {_jobs_words(app, rows)}" if rows else "")
    what += ("; " if what and unread else "") + unread
    # the choice is offered for what a cancel from here reaches; the rest is named with how it ends (review round 2)
    here = cancellable(app, rows)
    beyond = [j for j in rows if j not in here]
    them = "them" if not beyond else " ".join(str(j.get("native_id") or j["id"]) for j in here) or "what it adopts"
    cannot = (f"Nothing here can cancel {', '.join(j['id'] for j in beyond)} ({_no_cancel_here(app, beyond)}): either "
              f"answer leaves {'it' if len(beyond) == 1 else 'them'} billing. " if beyond else "")
    ends = (f"stop_endpoint(jobs=\"cancel\") to cancel {them} and close their envelope (down only once nothing of ours "
            "can bill), or stop_endpoint(jobs=\"keep\") to release only the endpoint's blocks and leave them running "
            "under their envelope. Nothing was changed: nothing cancelled, released or adopted." if op == "stop" else
            f"teardown_endpoint(jobs=\"cancel\") to cancel {them} before the endpoint goes (a cancel rides this "
            "endpoint; down only once the scheduler lists none of them), or teardown_endpoint(jobs=\"keep\") to tear "
            "it down and leave them running under their envelope (ending one later needs connect_facility first). "
            "Nothing was changed: nothing cancelled, torn down or adopted.")
    st = EndpointStatus(
        status="needs_confirmation", block_state="cold", endpoint_id=app.state.endpoint_id,
        jobs=[job_info(j) for j in rows],
        notice=f"{op}_endpoint needs the user's choice first: {what}. {cannot}Ask the user, then call {ends}")
    st._asks = ("jobs",)
    return st


@dataclass
class StopCancel:
    """What jobs="cancel" did (`cancel_for_stop`), job by job — the teardown tears down only once the cancel went to
    every job of ours this facility runs (server._teardown_cancel_jobs; the branch's review round 1: it had said "the
    cancel went before the endpoint did" when none went, and torn down anyway). `rows`: the jobs it was asked to end;
    `sent`: the ids the scheduler took the cancel for (or answered that the job had already ended); `failed`: id → why
    no cancel went to it (no channel here, the scheduler's refusal, the login call failing); `elsewhere`: another
    facility's, which no cancel from here reaches. Set by the teardown: `error`, the cancel or its read failing as a
    whole; `unconfirmed`, why the scheduler was not read again after it. `listed`: the base ids of its jobs the
    scheduler still listed as current right after the cancel (`Cancelled.listed`; None: that read failed, or none
    was made)."""
    rows: list[dict[str, Any]] = field(default_factory=list)
    sent: list[str] = field(default_factory=list)
    failed: dict[str, str] = field(default_factory=dict)
    elsewhere: list[str] = field(default_factory=list)
    error: str | None = None
    unconfirmed: str | None = None
    listed: set[str] | None = None

    @property
    def ids(self) -> str:
        """The job ids a cancel went to, space-separated (what `after_stop` reads the state of)."""
        return " ".join(self.sent)


NO_CHANNEL = "no login channel here reaches its scheduler (a facility endpoint's, or nothing bound)"


async def cancel_for_stop(app: AppCtx, rows: list[dict[str, Any]]) -> StopCancel:
    """jobs="cancel" — the user's choice: this facility's jobs of ours are cancelled, an adopted one too (a submit of
    unknown fate by its name; an admission in flight asked to give up) in ONE scheduler call; another facility's cannot
    be reached from here and stays listed, so the stop is not down while it bills. What went, and what did not and why,
    job by job (`StopCancel`): what became of each that went is read after it (`after_stop`), never from scancel's rc
    alone — it answers non-zero for a job that had already ended (`_BENIGN`). The same call reads which of them the
    scheduler still lists (`_listed_cmd`, as the cancel tool does; `StopCancel.listed`): one it lists no more has
    ended, once a reading after it does not say how (`unlisted_ended`). It never goes over an SSH connection: that
    ride is the cancel tool's alone."""
    led = _ledger(app)
    fac = facility_key(app)
    cache: dict[str, str | None] = {}
    mine = [j for j in rows if _facility_of(led, j, cache) == fac]
    out = StopCancel(rows=list(rows), elsewhere=[j["id"] for j in rows if j not in mine])
    for eid in {j["envelope_id"] for j in mine}:
        e = led.envelope(eid)
        if e is not None and e["state"] not in ("closed",):
            led.update_envelope(eid, state="draining", close_reason="stop_endpoint(jobs='cancel')")
    natives = [str(j["native_id"]) for j in mine if j.get("native_id")]
    unsent = [j for j in mine if not j.get("native_id")]
    for j in unsent:
        led.update_job(j["id"], cancel_requested=1)
    names = [j["id"] for j in unsent if j.get("state") == "submit_unknown"
             or (j.get("state") == "reserved" and j["id"] not in app.jobs_admitting)]
    if not _can_reach(app):
        out.failed = {j["id"]: NO_CHANNEL for j in mine if j.get("native_id") or j["id"] in names}
        return out
    # with the cancel tool's listing: a job the scheduler lists no more after it has ended (`unlisted_ended`) — on PBS
    # without job history a qdel'd job reads missing for ever, and the stop had said `draining` for ever
    said = await _scancel(app, natives, names=names, listing=True) if natives or names else Cancelled()
    out.listed = said.listed
    for j in mine:
        native = str(j.get("native_id") or "")
        if not native:   # by its name (a submit of unknown fate), or an admission in flight that gives up
            if j["id"] in names and said.error:
                out.failed[j["id"]] = said.error
            continue
        why = said.failed.get(native) or (said.error if said.error else None)
        if not NATIVE_ID.fullmatch(native):
            out.failed[j["id"]] = f"its scheduler id {native!r} is not one a cancel can name"
        elif why is not None:   # an answer that its job had already ended is no failure (`_said_by_id`)
            out.failed[j["id"]] = why
        else:
            out.sent.append(j["id"])
    return out


def unlisted_ended(app: AppCtx, cancel: StopCancel | None, rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """`rows` — what can still bill, read just now (`billing_jobs`: a reading after the cancel) — less the jobs the
    stop's or teardown's cancel went to that its own read listed no more (`StopCancel.listed`): those have ended,
    whatever the accounting says yet (`_end_unlisted`: `ended`, their hold kept). After the reading, as the cancel
    tool does it: one the accounting shows ended is said as it shows it (cancelled, done, failed)."""
    if cancel is None or cancel.listed is None:
        return rows
    sent = set(cancel.sent)
    _end_unlisted(_ledger(app), [j for j in rows if j["id"] in sent], cancel.listed)
    return [j for j in rows if j.get("state") in JOB_LIVE]


async def relist(app: AppCtx, cancel: StopCancel) -> None:
    """The cancel's listing read again (`_listed_cmd` alone: nothing is cancelled), for the jobs it went to, into
    `cancel.listed` — the teardown's wait loop reads it each pass, so a job still exiting at the cancel (listed then)
    is ended once the scheduler lists it no more (`unlisted_ended`): on a PBS server without job history such a job
    then reads `missing` for ever, and the teardown, which is one call, had gone with it never ended (review round 1,
    A1). A read that did not answer leaves `listed` None: nothing is ended on it."""
    sent = set(cancel.sent)
    ids = [str(j["native_id"]) for j in cancel.rows if j["id"] in sent and NATIVE_ID.fullmatch(str(j.get("native_id")))]
    if not ids or not _can_reach(app):
        return
    cmd = f"{meter._bound()}set -f; {_listed_cmd(scheduler_of(app), ids)}echo HPCB_LIST_END"
    try:
        out = await _login(app, cmd)
    except Exception:  # noqa: BLE001 - not read: nothing is ended on it
        cancel.listed = None
        return
    cancel.listed = _listed(_text(out)) if "HPCB_LIST_END" in _text(out) else None


def keep_for_stop(app: AppCtx, rows: list[dict[str, Any]]) -> None:
    """jobs="keep": the jobs run on; nothing more is admitted — an admission in flight gives up."""
    led = _ledger(app)
    for j in rows:
        if not j.get("native_id") and j.get("state") == "reserved":
            led.update_job(j["id"], cancel_requested=1)
    for eid in {j["envelope_id"] for j in rows}:
        e = led.envelope(eid)
        if e is not None and e["state"] in ENVELOPE_ADMITTING:
            led.update_envelope(eid, state="draining", close_reason="stop_endpoint(jobs='keep')")


def close_admission(app: AppCtx) -> None:
    """After any stop nothing more is admitted: this facility's admitting envelopes close (draining while a job of
    theirs can still bill); a confirmed block's reservation ends with the block. Inside a bound call whose endpoint is
    no longer the session's, nothing: the facility bound now is not the one the stop was for (review round 3)."""
    if call_changed(app) is not None:
        return
    led = _ledger(app)
    try:
        for e in led.envelopes(facility=facility_key(app)):
            if e["state"] not in ENVELOPE_ADMITTING and e["state"] != "draining":
                continue
            jobs = led.jobs(envelope_id=e["id"])
            for j in jobs:
                if j.get("source") != "pool_block" or j.get("state") not in JOB_LIVE:
                    continue
                if j.get("native_id") and j.get("metered_at"):
                    # its block's job is linked and the accounting has read it: the meter settles it — the stop's own
                    # last read, after the release (`after_stop`: `billing_jobs` reads every envelope with a live row),
                    # and every later reading — at what the block billed (step 2 of the one spend system); at the
                    # latest a walltime and the grace past this stop, read or not (`released_by`)
                    if j.get("released_at") is None:
                        led.update_job(j["id"], released_at=_now())
                    continue
                # never read: nothing says what its block billed, so its worst case is charged — never less
                led.update_job(j["id"], state="done", charged=float(j.get("worst_case") or 0.0), committed=0.0,
                               meter_source=meter.RESERVATION)
            # a metered block reservation left to the meter keeps it draining until a reading settles it (`keeps_open`)
            live = [led.job(j["id"]) or j for j in jobs]
            live = [j for j in live if keeps_open(j)]
            if not live:
                led.update_envelope(e["id"], state="closed", closed_at=_now(), close_reason="stop_endpoint")
            elif e["state"] in ENVELOPE_ADMITTING:
                led.update_envelope(e["id"], state="draining", close_reason="stop_endpoint")
    except LedgerBusy:
        raise   # never a skipped close: a stop that did not close admission is not done, and says so (PR #416 R1)
    except LedgerError:
        pass


async def after_stop(app: AppCtx, st: EndpointStatus, choice: str | None, cancel: StopCancel | None,
                     notes: list[str] | None = None) -> EndpointStatus:
    """The stop's answer, honest about our jobs, each that can still bill named by what became of it (the branch's
    review round 2: a stop had said "call stop_endpoint(jobs="cancel") again until it says down" of a job no cancel
    from here can reach, which no call ever ends). `cancel`: what jobs="cancel" did (`cancel_for_stop`). One the cancel
    went to and the scheduler still lists — draining, NOT confirmed stopped (`spend_stopped` null), and again until
    down; one the scheduler refused — named with why and the user's own scancel/qdel (`spend_stopped` false); one
    nothing here can cancel — any of this facility's on a facility endpoint — named with how it ends
    (`_no_cancel_here`: `spend_stopped` false, `draining` final: calling again does not end it). `keep` — kept, named
    with how to end them; `late` — not in the stop's question (they turned up after it, or its read of them failed):
    kept as `keep` keeps them, and said so — never "Nothing was changed" from a stop that has acted (the branch's
    review round 1, D7 again). Never down while one bills, or while an approved hand submit is unaccounted for.
    Another facility's jobs are not this stop's: named in `jobs_elsewhere` as still counted, they never keep it from
    `down` (`_said_elsewhere`, #368) — a job of this facility on a facility endpoint, which no cancel reaches either,
    still does. `notes`: what the adoptions said — never thrown away."""
    still = await billing_jobs(app)   # always read again: a job admitted while the stop ran is one that can bill
    still = unlisted_ended(app, cancel, still)   # one the cancel's own read listed no more has ended
    away = elsewhere(app, still)   # another facility's: named and counted, never this stop's to end or say (#368)
    still = [j for j in still if j not in away]
    close_admission(app)
    led = _ledger(app)
    if notes:
        st.notice = f"{st.notice or ''} {' '.join(notes)}".strip()
    try:
        open_hands = led.hands(facility=facility_key(app))
    except LedgerError:
        open_hands = []
    if open_hands:
        st.notice = (f"{st.notice or ''} Not every job of an approved hand submit is accounted for yet: "
                     f"{len(open_hands)} approved command(s) still running or not yet read — the jobs they submit are "
                     "adopted when they end; call stop_endpoint(jobs=\"cancel\") again after that.").strip()
        if st.status == "down":
            st.status = "draining"
            st.spend_stopped = None
    sent_ids = list(cancel.sent) if cancel is not None else []
    failed = cancel.failed if cancel is not None else {}
    sent = [r for r in (led.job(i) for i in sent_ids) if r is not None]
    done = [str(r["native_id"]) for r in sent if r.get("state") == "cancelled"]
    ended = [f"{r['native_id']} ({r.get('sched_state') or r.get('state')})" for r in sent
             if r.get("state") in ("done", "failed")]
    gone = [str(r["native_id"]) for r in sent if r.get("state") == "ended"]   # (`_end_unlisted`: how, not known)
    prefix = ((f"Jobs-mode job(s) cancelled: {' '.join(done)}. " if done else "")
              + (f"Already ended, not cancelled: {', '.join(ended)}. " if ended else "")
              + (f"Jobs-mode job(s) {UNLISTED_WORDS}: {' '.join(gone)}. " if gone else ""))
    if not still:
        if prefix:
            st.notice = f"{prefix}{st.notice or ''}".strip()
        return _said_elsewhere(app, st, away)
    st.jobs = [job_info(j) for j in still]
    if st.status == "down":
        st.status = "draining"
    here = cancellable(app, still)
    beyond = [j for j in still if j not in here]                       # no cancel from here reaches them
    refused = [j for j in here if j["id"] in failed]                   # the cancel went out, and was refused
    kept = [j for j in here if j["id"] not in failed and choice in ("keep", "late")]
    lag = [j for j in here if j not in refused and j not in kept]      # sent and still listed, or landed since
    words: list[str] = []
    if kept:
        envs = sorted({j["envelope_id"] for j in kept})
        lead = ("Kept running, as asked" if choice == "keep" else
                "Not ended: these Jobs-mode jobs of ours were not in this stop's question (they turned up after it, or "
                "its read of them failed), so it kept them running")
        words.append(f"{lead}: {_jobs_words(app, kept)} — they bill until they end or their envelope's deadline; end "
                     "them with " + ", ".join(f"cancel('{j['id']}', 'abort')" for j in kept)
                     + " or " + ", ".join(f"cancel('{x}', 'abort')" for x in envs)
                     + (" (or stop_endpoint(jobs=\"cancel\"))" if choice == "late" else "")
                     + ". Their envelope admits nothing more (status reads it).")
    if refused:
        theirs = user_cancel(refused, scheduler_of(app))
        words.append("The cancel did not go to these, which can still bill — "
                     + "; ".join(f"{j.get('native_id') or 'not yet submitted'} ({j['id']}): {failed[j['id']][:200]}"
                                 for j in refused)
                     + (f" — the user can end them on the login node ({theirs})" if theirs else "")
                     + "; stop_endpoint(jobs=\"cancel\") again sends the cancel again.")
    if lag:
        words.append(f"Spend is NOT confirmed stopped: these can still bill — {_jobs_words(app, lag)} — call "
                     "stop_endpoint(jobs=\"cancel\") again until it says down.")
    if beyond:
        words.append(f"Nothing here can cancel these Jobs-mode jobs of ours, which can still bill — "
                     f"{_jobs_words(app, beyond)}: {_no_cancel_here(app, beyond)}. Calling stop_endpoint again does "
                     "not end them.")
    st.spend_stopped = False if (kept or refused or beyond) else None
    st.notice = f"{prefix}{st.notice or ''} {' '.join(words)}".strip()
    return _said_elsewhere(app, st, away)


def elsewhere(app: AppCtx, rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """The jobs of `rows` on another facility (or another route to it: each route has a key of its own) than the one
    bound (#368): their envelope's facility is another, and it
    was not made through the endpoint bound here (the same endpoint under another name is the same scheduler, as
    `_not_ours_here` has it). A job whose envelope cannot be read is never one: it stays the stop's own."""
    led, fac, eid = _ledger(app), facility_key(app), app.state.endpoint_id
    envs: dict[str, dict[str, Any]] = {}
    out = []
    for j in rows:
        e = envs.setdefault(str(j["envelope_id"]), led.envelope(str(j["envelope_id"])) or {})
        if e.get("facility") and e["facility"] != fac and not (eid and e.get("endpoint_id") == eid):
            out.append(j)
    return out


def _said_elsewhere(app: AppCtx, st: EndpointStatus, away: list[dict[str, Any]]) -> EndpointStatus:
    """A stop's answer with our Jobs-mode jobs on other facilities (`elsewhere`, #368): no stop here can end them, and
    their meter is read only through their own facility, so they had held every stop on any other facility from `down`
    for as long as they were listed. They are named in `jobs_elsewhere`, each with how it ends, as still counted; the
    stop's `status`, `spend_stopped` and `jobs` say what it found on its own facility — never that they stopped."""
    if not away:
        return st
    st.jobs_elsewhere = [job_info(j) for j in away]
    # a facility's other route has a key of its own (`anvil` / `anvil-personal`): "facility or route", each named
    led = _ledger(app)
    where = sorted({str((led.envelope(str(j["envelope_id"])) or {}).get("facility")) for j in away})
    st.notice = (f"{st.notice or ''} Elsewhere, not this stop's to end: {len(away)} Jobs-mode job(s) of ours on "
                 f"another facility or route ({', '.join(where)}) can still bill and are still counted — "
                 f"{_jobs_words(app, away)}: {_no_cancel_here(app, away)}. This answer's status and spend_stopped are "
                 f"for {facility_key(app)} alone; calling stop_endpoint again here does not end them.").strip()
    return st


def _no_cancel_here(app: AppCtx, rows: list[dict[str, Any]]) -> str:
    """How each of `rows` — jobs of ours no cancel from here reaches — is ended: another facility's through it
    (connect_facility, then its cancel), one on a facility endpoint (no login channel) by the user on its login node."""
    led, fac = _ledger(app), facility_key(app)
    cache: dict[str, str | None] = {}
    there = [j for j in rows if (_facility_of(led, j, cache) or fac) != fac]
    parts = []
    for where in sorted({str(_facility_of(led, j, cache)) for j in there}):
        mine = [j for j in there if _facility_of(led, j, cache) == where]
        parts.append(f"connect_facility to {where}, then "
                     + " and ".join(f"cancel('{j['id']}', 'abort')" for j in mine))
    if (home := [j for j in rows if j not in there]) and (theirs := user_cancel(home, scheduler_of(app))):
        parts.append("no login channel here reaches their scheduler, so the user ends them on the login node — "
                     + theirs)
    return "; ".join(parts)


def stop_without_channel(app: AppCtx, rows: list[dict[str, Any]], choice: str) -> EndpointStatus:
    """A stop with no facility bound (nothing to release, no login channel) while ledger jobs can still bill. Nothing
    here can cancel them, so its question offered no choice about them (`cancellable`; the branch's review round 2):
    they are named with how they end. `choice`: the user's answer — "keep" drains their envelopes, as a stop that keeps
    them does — or "late", none (nothing is changed of them)."""
    if choice == "keep":
        keep_for_stop(app, rows)
    return EndpointStatus(
        status="draining", block_state="cold", endpoint_id=None, jobs=[job_info(j) for j in rows], spend_stopped=False,
        notice=(f"No endpoint is bound here, so nothing could be {'cancelled' if choice == 'cancel' else 'released'}: "
                f"{_jobs_words(app, rows)} can still bill. "
                + ("connect_facility to their facility, then stop_endpoint(jobs=\"cancel\") again."
                   if choice == "cancel" else "They keep running under their envelope and deadline; end them with "
                   + ", ".join(f"cancel('{j['id']}', 'abort')" for j in rows)
                   + " once connected (connect_facility to their facility first).")))


def unconfirmed(st: EndpointStatus, what: str) -> EndpointStatus:
    """The stop's deadline passed (review r3): never `down` — draining, saying what it could not confirm."""
    if st.status == "down":
        st.status = "draining"
    st.spend_stopped = None
    st.notice = (f"{st.notice or ''} The stop could not confirm, within its time budget, that nothing of ours bills: "
                 f"{what}. Spend is NOT confirmed stopped — call stop_endpoint again (status('env-…') reads the "
                 "envelope).").strip()
    return st


def cancel_cut_short(app: AppCtx, st: EndpointStatus, rows: list[dict[str, Any]]) -> EndpointStatus:
    """jobs="cancel" whose cancel did not finish within the stop's share of its budget (server._stop_endpoint_jobs):
    never `down` — `rows`, every job of ours that can still bill, each named with how it ends: one the cancel was for
    as not confirmed ended (the branch's review round 3), one no cancel from here reaches as `after_stop` names it
    (`_no_cancel_here`; round 4: those had gone unnamed)."""
    if st.status == "down":
        st.status = "draining"
    st.spend_stopped = False
    st.jobs = [job_info(j) for j in rows]
    here = cancellable(app, rows)
    beyond = [j for j in rows if j not in here]
    words = []
    if here:
        words.append(f"Not confirmed ended: the cancel of {_jobs_words(app, here)} did not finish in this stop's time, "
                     "so they can still bill — stop_endpoint(jobs=\"cancel\") again, or "
                     + ", ".join(f"cancel('{j['id']}', 'abort')" for j in here) + ", ends them.")
    if beyond:
        words.append(f"Nothing here can cancel these Jobs-mode jobs of ours, which can still bill — "
                     f"{_jobs_words(app, beyond)}: {_no_cancel_here(app, beyond)}. Calling stop_endpoint again does "
                     "not end them.")
    st.notice = f"{st.notice or ''} {' '.join(words)}".strip()
    return st


def ledger_unreadable(st: EndpointStatus, exc: BaseException) -> EndpointStatus:
    """The stop could not read the Jobs-mode ledger (review B8): the blocks were released as always, but jobs of ours
    may still bill — never `down`."""
    if st.status == "down":
        st.status = "draining"
        st.spend_stopped = None
    st.notice = (f"{st.notice or ''} The Jobs-mode ledger could not be read ({type(exc).__name__}: {exc}), so jobs "
                 "hpc-bridge submitted may still bill: spend is NOT confirmed stopped. Check the scheduler (squeue -u "
                 "$USER / qstat -u $USER) and end any job of ours with scancel / qdel.").strip()
    return st


def cancel_refused(app: AppCtx, c: StopCancel, *, eid: str | None) -> EndpointStatus:
    """teardown_endpoint(jobs="cancel") whose cancel did not go to every job of ours here — no channel reaches their
    scheduler, the scheduler refused, the login call or the read failed (`c`): NOTHING is torn down. The endpoint is
    the channel a cancel rides, and the user asked for them ended, not left billing with no way to end them from here
    (the branch's review round 1). Each job not cancelled is named with why, and how the user can end it; each the
    cancel went to is named as that, not yet confirmed gone — no read waits on this path, and one the scheduler said
    had already ended is not read again either (the branch's review round 3: "Cancelled first" had been said of them,
    and they were left out of `jobs`)."""
    led = _ledger(app)
    by_id = {j["id"]: j for j in c.rows}
    left = [by_id.get(i) or led.job(i) or {"id": i} for i in c.failed]
    went = [by_id.get(i) or led.job(i) or {"id": i} for i in c.sent if i not in c.failed]
    named = "; ".join(f"{j.get('native_id') or 'not yet submitted'} ({j['id']}): {c.failed[j['id']][:200]}"
                      for j in left)
    if not named:
        named = f"what of ours can still bill was not read, or not cancelled ({c.error})"
    elif c.error and not any(c.error in w for w in c.failed.values()):
        named += f" ({c.error})"
    reach = _can_reach(app) and all(w != NO_CHANNEL for w in c.failed.values())
    theirs = user_cancel([j for j in left if j.get("id")], scheduler_of(app))
    again = ([f"cancel('{j['id']}', 'abort')" for j in left] + ['teardown_endpoint(jobs="cancel") again']
             if reach else [])
    return EndpointStatus(
        status="up", endpoint_id=eid, spend_stopped=False, **session_block(app, eid),
        jobs=[job_info(j) for j in left + went if j.get("envelope_id")],
        notice=("TEARDOWN NOT DONE — nothing was torn down: the cancel did not go to these Jobs-mode jobs of ours, "
                f"which can still bill — {named}. "
                + ("The cancel went to (not yet confirmed gone): "
                   + ", ".join(f"{j.get('native_id') or 'by its name'} ({j['id']})" for j in went) + ". "
                   if went else "")
                + ("The endpoint stays: it is the channel a cancel from here rides. " if reach else
                   "Nothing here can cancel them, and they were asked ended, not left billing. ")
                + "Ask the user, then: "
                + (f"{' or '.join(again)} once the scheduler answers; " if again else "")
                + (f"the user can end them on the login node ({theirs}); " if theirs else "")
                + "or teardown_endpoint(jobs=\"keep\") tears down and leaves them running under their envelope."))


def after_teardown(app: AppCtx, st: EndpointStatus, rows: list[dict[str, Any]], unread: str | None, *,
                   choice: str | None = None, cancel: StopCancel | None = None, no_cancel: str = "",
                   open_hands: int = 0, reach: bool = True, sched: str = "slurm") -> EndpointStatus:
    """A teardown's answer, honest about our Jobs-mode jobs (`rows`: what can still bill, read once it claimed its
    endpoint by server._teardown_jobs; `unread`: why they could not be read). `choice`, the user's jobs= answer:
    "cancel" sent ONE cancel of this facility's before the endpoint went (`cancel`: what it did, job by job —
    server._teardown_cancel_jobs; None: none was sent, `no_cancel` saying why), "keep" left them running. Each that can
    still bill is named (`jobs`) with how to end it; the answer is never `down` while one bills, nor when they could
    not be read, nor while an approved hand submit is still open (`open_hands`, counted before the claim: the jobs it
    submits are adopted by nothing now) — the stop's own rule (`after_stop`). `spend_stopped`: False for jobs known to
    bill on (kept, or never cancelled), None for a cancel the scheduler had not confirmed, or an open hand submit.
    `reach`, `sched`: whether a cancel could reach their scheduler before the teardown (a facility endpoint's cannot),
    and which scheduler it is — both read before the claim, which clears what says so."""
    sent = set(cancel.sent) if cancel is not None else set()
    done: list[str] = []
    gone: list[str] = []   # (`_end_unlisted`: listed no more after the cancel — how it ended, not known)
    if sent:
        try:
            led = _ledger(app)
            went = [r for r in (led.job(i) for i in sorted(sent)) if r is not None]
            done = [str(r["native_id"]) for r in went if r.get("state") == "cancelled"]
            gone = [str(r["native_id"]) for r in went if r.get("state") == "ended"]
        except LedgerError:
            done = gone = []
    # "before the endpoint went" only when it went (review round 2: said of a teardown the claim refused)
    when = " before the endpoint went" if st.status in ("down", "draining") else " first"
    prefix = ((f"Jobs-mode job(s) cancelled{when}: {' '.join(done)}. " if done else "")
              + (f"Jobs-mode job(s) {UNLISTED_WORDS}: {' '.join(gone)}. " if gone else ""))
    st = _open_hands_words(st, open_hands)
    if unread is not None:
        if st.status == "down":
            st.status = "draining"
        st.spend_stopped = None
        st.notice = (f"{prefix}{st.notice or ''} What Jobs-mode jobs of ours can still bill was not read ({unread}): "
                     "spend is NOT confirmed stopped. status() lists them; the scheduler (squeue -u $USER / qstat -u "
                     "$USER) shows any still running.").strip()
        return st
    if not rows:
        st.notice = f"{prefix}{st.notice or ''}".strip()
        if choice == "cancel" and cancel is None and no_cancel:
            st.notice += f" No cancel was sent: {no_cancel}."
        return st
    envs = sorted({j["envelope_id"] for j in rows})
    st.jobs = [job_info(j) for j in rows]
    if st.status == "down":
        st.status = "draining"
    lag = [j for j in rows if j["id"] in sent]          # a cancel went: the scheduler had not confirmed them gone
    never = [j for j in rows if j["id"] not in sent]    # no cancel went: kept, another facility's, or none was sent
    st.spend_stopped = False if never else None
    ends = ("End them with " + ", ".join(f"cancel('{j['id']}', 'abort')" for j in rows) + " or "
            + ", ".join(f"cancel('{x}', 'abort')" for x in envs) + ": a cancel goes through their facility's endpoint, "
            "so once it is torn down, connect_facility to the facility first.")
    if not reach and (theirs := user_cancel(rows, sched)):
        ends = ("No channel from here reaches their scheduler (a facility endpoint's): the user ends them on the "
                f"login node — {theirs}.")
    words = []
    if lag:
        words.append(f"Spend is NOT confirmed stopped: the cancel went to these before the endpoint went, and the "
                     f"scheduler had not confirmed them gone — {_jobs_words(app, lag)}"
                     + (f" ({cancel.unconfirmed})" if cancel is not None and cancel.unconfirmed else "") + ".")
    if never and choice == "cancel":
        words.append(f"No cancel was sent ({no_cancel}): these of ours can still bill — {_jobs_words(app, never)}."
                     if cancel is None else
                     f"These of ours were not cancelled and can still bill — {_jobs_words(app, never)}.")
    elif never:
        lead = ("Kept running, as asked: these Jobs-mode jobs of ours can still bill" if choice == "keep" else
                "This teardown did not end these Jobs-mode jobs of ours, which can still bill")
        words.append(f"{lead}: {_jobs_words(app, never)} — each until it ends or its envelope's deadline.")
    st.notice = f"{prefix}{st.notice or ''} {' '.join(words)}{_admitting(app, envs)} {ends}".strip()
    return st


def _open_hands_words(st: EndpointStatus, n: int) -> EndpointStatus:
    """A teardown with approved hand submits still open: the jobs they submit are adopted by nothing now (adoption
    reads the login node, which the teardown removed) — never `down`; the user's own read of the scheduler finds them
    (the branch's review round 1: a teardown had answered `down` with one open)."""
    if not n:
        return st
    if st.status == "down":
        st.status = "draining"
    if st.spend_stopped is not False:
        st.spend_stopped = None
    st.notice = (f"{st.notice or ''} {n} approved hand-submit command(s) were still open: the jobs they submit are "
                 "not adopted, and nothing here reads them now — spend is NOT confirmed stopped. The scheduler shows "
                 "any (squeue -u $USER / qstat -u $USER); end one with scancel / qdel.").strip()
    return st


def _admitting(app: AppCtx, envs: list[str]) -> str:
    """Which of these envelopes admit nothing more, and which still admit: a stop or a teardown closes only its own
    facility's (`close_admission`; the branch's review round 1: the words had said every one was closed)."""
    try:
        led = _ledger(app)
        still = [x for x in envs if ((led.envelope(x) or {}).get("state")) in ENVELOPE_ADMITTING]
    except LedgerError:
        return " Whether their envelopes still admit new jobs was not read: status() reads them."
    shut = [x for x in envs if x not in still]
    return ((f" Envelope{'s' if len(shut) > 1 else ''} {', '.join(shut)} admit{'' if len(shut) > 1 else 's'} nothing "
             "more." if shut else "")
            + (f" Envelope{'s' if len(still) > 1 else ''} {', '.join(still)} still admit{'' if len(still) > 1 else 's'}"
               " new jobs: this closes only the envelopes of the facility it tears down (cancel('"
               f"{still[0]}', 'drain') closes one)." if still else ""))
