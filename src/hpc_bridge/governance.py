"""The budget envelope's governance: the envelope and its ceiling, the meter's ledger side, and the reservations
held against it (consolidation Stage 6, out of the former `jobs.py`; vault `Modules/governance.md`; design
`Planned/Batch and swarm execution.md` §2 "Promotion", §3, §12 D2).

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
- **The meter** (hpc_bridge.meter) reads one bounded sacct (or qstat) per tick and never understates; the first job of
  an envelope is admitted only after one reading of what else the user runs. A bind catches its facility up: one
  background tick of every envelope this ledger holds there with a job still open (`ensure_catch_up`).
- **Reservations** (`RESERVATIONS`): what an envelope holds that is not a Jobs-mode job — a compute block
  confirmed while it is open (`block_admission`, its job linked once known: `_link_block`), a campaign pool's
  whole-life worst case, and each block of a pool that keeps a row for each (`Ledger.reserve_block`), its part of that
  worst case — held at their worst case until a reading settles them.
- **A campaign whose blocks have rows** is metered by them: each is read by its tick as a job is, `campaign_spend` adds
  them up, and at its close the reservation bills nothing (`close_by_blocks`).

Built on `sched_channel`; `sched_jobs` is built on it.
"""
from __future__ import annotations

import asyncio
import json
import math
import os
import posixpath
import re
import sqlite3
import time
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field, replace
from typing import Any, Literal, NamedTuple

from . import config, earlier, ledger_session, meter, resources, sched_channel, shapes
from . import envs as env_mod
from .agents import yes_covers
from .context import AppCtx, ShapeRuntime, facility_caps, facility_key, facility_meta, is_ours, scheduler_of, serves
from .ledger import (
    ENVELOPE_ADMITTING,
    JOB_LIVE,
    EnvelopeCeiling,
    EnvelopeError,
    EnvelopeExhausted,
    EnvelopeLimit,
    Ledger,
    LedgerBusy,
    LedgerError,
    close_step,
    envelope_accounts,
    job_hold,
    unit_clash,
)
from .models import NATIVE_ID, EndpointStatus, EnvelopeInfo, EnvelopeRequest, JobInfo, JobStatus, UnledgeredJob
from .sched_adapter import adapter_for
from .sched_channel import (
    CALL_IN_FLIGHT,
    NODE_HOURS,
    UNIT,
    CallEndpoint,
    Cancelled,
    EndpointChanged,
    JobRefusal,
    LoginRefusal,
    SubmitClaim,
    _allowed_blocks,
    _base,
    _busy_words,
    _can_reach,
    _down,
    _held_rate_of,
    _login_words,
    _min_hours_of,
    _new_id,
    _no_answer,
    _over_users_ssh,
    _Price,
    _priced,
    _read_start,
    _rebound,
    _refused_ride,
    _sent_nothing,
    _still_blocks,
    _text,
    _unanswered_words,
    _up,
    binds_call_endpoint,
    bound_call,
    call_changed,
    close_submits,
    detached_context,
    endpoint_changed_words,
    fig,
    fig_down,
    fig_up,
    iso_utc,
    read_claims,
    submit_verdict,
)
from .terms import block_size, block_wall_s, own_columns, own_unit, terms_key, wire_keys, with_terms

DEFAULT_DEADLINE_H = 24.0
MAX_DEADLINE_H = 168.0
# The most an agent may ask a budget to hold — an envelope's cap, a swarm's — in node-hours or billing units: no
# allocation reaches a billion, and a figure past it is no budget (1e307 overflowed every display: review round 1)
MAX_CAP = 1e9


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
    return (f" If the user gives up, stop_endpoint releases the compute block envelope {e['id']} counts and closes it."
            if is_block_budget(e) else
            f" If the user gives up, cancel('{e['id']}', 'drain') closes envelope {e['id']}: it admits nothing more, "
            "and what it holds runs on.")


def unreadable_hold(e: dict[str, Any]) -> str:
    """Why envelope `e` admits nothing when the ledger cannot read what it holds as a figure (a job record that is not
    a finite number, which an earlier version could leave): `Ledger.reserve_job` fails closed, and the answer says so
    — never `inf of 10 is held` (review round 1 of 2816d9c)."""
    return (f"Envelope {e['id']} admits nothing more: what it holds cannot be read as a figure (a job record that is "
            f"not a finite number, which an earlier version could leave). Ask the user to close it — {close_step(e)} — "
            "and to approve a new envelope for this work.")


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


# One reading (`tick`) waits this long for the accounting's answer. The login channel answers by itself after its
# sync-wait, so this ends only the read that gets none: its channel held by a long bring-up, a service that is silent.
READ_S = config.SYNC_WAIT_S + 5.0
READ_SOON_S = 30.0                    # …and this long where the call has an answer without it
STALE_RESERVATION_S = 600.0           # a reservation no admission finished, that the scheduler never listed
SUBMITS_CLOSED_MAX = 20               # the submits with no answer one reading settles, the latest first

# Reservations that are not Jobs-mode jobs: a compute block confirmed while the envelope is open (`pool_block`), a
# campaign pool's whole-life worst case (`campaign`, batch phase 3a), and one block of a pool that keeps a row for each
# (`campaign_block`), its part of that worst case. They are never listed, cancelled or asked about as jobs; a campaign's
# reservation stays live until its campaign closes (hpc_bridge.work_queue), so its envelope does too, and past it while
# one of its blocks' rows is live.
RESERVATIONS = ("pool_block", "campaign", "campaign_block")
# The rows `tick` neither meters nor decides: a compute block's reservation, until its block's job is linked to it
# (`ticked`), a campaign's — its blocks' own rows are metered, where it has them —, and a swarm's job: the swarm's own
# look reads it through the swarm's endpoint, whatever is bound, and meters it with this module's rule
# (`record_reading`).
NOT_TICKED = ("pool_block", "campaign", "swarm")


def ticked(j: dict[str, Any]) -> bool:
    """Does `tick` meter ledger row `j` (`record_reading`)? Every Jobs-mode job, every campaign pool's block that has a
    row of its own (`Ledger.reserve_block`: submitted as a job is) — and a compute block's reservation once
    its block's own scheduler job is linked to it (`_link_block`): the meter reads what that block really billed, and
    its envelope says so, instead of charging its worst case at a stop (step 2 of the one spend system, vault
    `Planned/One spend system.md` §6). Never a block reservation with no job linked (its worst case stands until its job
    is known), a campaign's (its pool's whole life: work_queue) nor a swarm's job (its own look meters it)."""
    source = j.get("source")
    return source not in NOT_TICKED or (source == "pool_block" and bool(j.get("native_id")))


def found_by_name(j: dict[str, Any]) -> bool:
    """Does a reading look for the job of ledger row `j` by its name (`hpcb-<row>`) while its id is not known? Every
    Jobs-mode job and campaign pool's block, and a session's block that is a job of hpc-bridge's own, from its submit
    on (its script's path is on the row before that). Never a user endpoint's block, which is not submitted under a name
    of ours, a campaign's reservation, nor a swarm's submit, which is its own to decide."""
    source = j.get("source")
    return source not in NOT_TICKED or (source == "pool_block" and bool(j.get("script_path")))


def keeps_open(j: dict[str, Any]) -> bool:
    """Does ledger row `j` keep its envelope from `closed` (it stays `draining`): every live row, as each can still
    bill — a job, a campaign's reservation, a swarm's job, and a compute block's, until a reading or its own clock
    settles it (a stop's envelope had read `closed` while it still held a running reservation: review of #426, F2)."""
    return j.get("state") in JOB_LIVE


BINDS = ("The envelope binds what hpc-bridge starts: submit_job's jobs, the compute blocks confirmed while it is open, "
         "and — counted after the fact, with NO envelope deadline applied to them — the jobs that appear while a hand "
         "sbatch/qsub it gated runs. It cannot bind a shell or code it cannot see — an sbatch inside a script, "
         "Python's subprocess — which the meter counts (and names) once its sweep of the scheduler finds them; nor a "
         "stolen token: on an SSH facility any task can read the Compute refresh token in "
         "~/.globus_compute/storage.db and submit to any endpoint the identity reaches. A hard cap needs the site: an "
         "sbank suballocation, a Slurm GrpTRESMins, or a small dedicated account.")


# HPC_BRIDGE_ENVELOPE_MAX's forms: what may follow the figure, and the unit the ceiling then counts. The parser reads
# exactly these (case, spaces, "-" and "_" aside, and a plural "s"), and its refusal lists them from here.
CEILING_FORMS: tuple[tuple[str, str], ...] = (("", UNIT), ("billing-units", UNIT), ("node-hours", NODE_HOURS))


class CeilingUnreadable(ValueError):
    """HPC_BRIDGE_ENVELOPE_MAX is set but cannot be read, or two ceilings are set that cannot be compared. It is never
    taken as no ceiling (a user who set one believes they have one): what the ceiling governs is refused while it is
    (`ceiling_unreadable`). Its message is the whole reason — the variable, the value as given, why, the accepted forms,
    the fix — with no final period: each caller ends the sentence with what it did not do."""


def _form_key(text: str) -> str:
    return re.sub(r"[\s_-]", "", text.lower()).removesuffix("s")


class _Ceiling(NamedTuple):
    figure: float
    unit: str
    name: str   # the variable that sets it


def _read_ceiling(app: AppCtx | None) -> _Ceiling | None:
    """The ceiling that binds `app`'s client, or None where none is set: the lowest of the client's own
    HPC_BRIDGE_ENVELOPE_MAX (`ClientCtx.envelope_max`), this process's, and HPC_BRIDGE_DAEMON_ENVELOPE_MAX, which is for
    every client of a shared server. So no client raises what the server it shares was given. Two that count different
    units cannot be compared: they raise CeilingUnreadable, as one that cannot be read does."""
    said = (("this client's", "HPC_BRIDGE_ENVELOPE_MAX", app.envelope_max if app is not None else None),
            ("its server's", "HPC_BRIDGE_ENVELOPE_MAX", os.environ.get("HPC_BRIDGE_ENVELOPE_MAX")),
            ("its server's", "HPC_BRIDGE_DAEMON_ENVELOPE_MAX", os.environ.get("HPC_BRIDGE_DAEMON_ENVELOPE_MAX")))
    read = [(whose, got) for whose, name, given in said if (got := _parsed_ceiling(name, given or "")) is not None]
    if len({got.unit for _whose, got in read}) > 1:
        raise CeilingUnreadable(
            "the operator's ceilings on open budgets count different units: "
            + " and ".join(f"{whose} {got.name} is {fig(got.figure)} {got.unit}" for whose, got in read)
            + ". hpc-bridge never guesses what one is in the other's unit, so no budget they bound is opened and no "
            "cap is changed. Tell the user: set them in one unit, then restart the server")
    return min((got for _whose, got in read), default=None)


def _parsed_ceiling(name: str, given: str) -> _Ceiling | None:
    """The ceiling `given` to the variable `name`, or None where it is empty: no ceiling. `N` counts billing units (as
    every ceiling did before a PBS queue with no charge weights was counted in node-hours), `N node-hours` node-hours
    (CEILING_FORMS). Anything else that is set raises CeilingUnreadable (spend follow-ups 2026-12: `100 SU` or `0` had
    meant no ceiling, and nothing warned)."""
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
        return _Ceiling(figure, unit, name)
    forms = [f'"N{" " + w if w else ""}" ({u})' for w, u in CEILING_FORMS]
    raise CeilingUnreadable(
        f"{name}, the operator's ceiling on open budgets, is set to {given[:60]!r}, which cannot be "
        f"read: {why}. It accepts {', '.join(forms[:-1])} or {forms[-1]}, where N is a finite number above 0. While it "
        "cannot be read, no budget it bounds is opened and no cap is changed: a ceiling that was set is never taken as "
        "none. Tell the user: set it to one of those forms, or unset it for no ceiling, where hpc-bridge's server gets "
        "its environment, then restart the server")


def ceiling_unreadable(app: AppCtx | None = None) -> str | None:
    """Why HPC_BRIDGE_ENVELOPE_MAX, set, cannot be read — a refusal's whole reason, one message for jobs, campaigns and
    swarms — or None (unset, or it reads). Every admission the ceiling governs asks this first and is refused on it:
    a budget opened, a cap changed (`_over_ceiling`, `propose`, swarm_sched's `ceiling_refusal`)."""
    try:
        _read_ceiling(app)
    except CeilingUnreadable as exc:
        return str(exc)
    return None


def ceiling(app: AppCtx | None = None) -> float | None:
    """The ceiling that binds `app`'s client (`_read_ceiling`): the operator's bound on the sum of open envelopes
    per facility and account, whichever client opened them; None when unset. Set but unreadable, it raises
    CeilingUnreadable — never None, so a caller that did not ask `ceiling_unreadable` first fails closed (the swarm's
    submit: swarm_sched)."""
    got = _read_ceiling(app)
    return None if got is None else got.figure


def ceiling_unit(app: AppCtx | None = None) -> str:
    """The unit that ceiling counts (billing units when unset): a cap in another unit is never added to it
    (`_ceiling_room`). Set but unreadable, it raises CeilingUnreadable."""
    got = _read_ceiling(app)
    return UNIT if got is None else got.unit


def ceiling_name(app: AppCtx | None = None) -> str:
    """The variable that sets that ceiling, for a refusal to name."""
    got = _read_ceiling(app)
    return "HPC_BRIDGE_ENVELOPE_MAX" if got is None else got.name


def _ledger(app: AppCtx) -> Ledger:
    return ledger_session.ledger_of(app)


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


def _ended_by_our_cancel(r: meter.Reading, j: Mapping[str, Any]) -> bool:
    """The node job of `j` (it has a mailbox) ended on the TERM of a cancel hpc-bridge asked for: its script's exit is
    then 143, which PBS Pro records as it is (Crux, live 2026-12-25; OpenPBS says 271, Slurm CANCELLED). A swarm's job
    has a rule of its own (`swarm_sched._ended_by_our_stop`)."""
    return r.state == "FAILED" and r.exit_code == 128 + 15 and bool(j.get("cancel_requested") and j.get("mailbox"))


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
    server's) is newer than anything the reading says of it, so it is left as it is — unless the walltime bound alone
    ended it (RAN_OUT), which no scheduler said. A job that ended before the read went out and that the read lists live
    is running again, as the scheduler's later word (#393)."""
    if (cur := led.job(j["id"])) is not None:
        j.update(cur)
    if (sent is not None and j.get("state") not in JOB_LIVE and j.get("meter_source") != RAN_OUT
            and float(j.get("ended_at") or 0.0) >= sent):
        return False
    if _ended_by_our_cancel(r, j):
        r = replace(r, state="CANCELLED", counts={"CANCELLED": 1})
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
    if r.source != "missing":
        upd["listed_at"] = now   # queued ones too, which squeue alone may list (no `metered_at` then)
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
# the bound: logged (vault `Modules/governance.md`, Follow-ups).
# The maintainer's decision of 2026-12-17 (catch up on connect, #398): a job an OK reading whose LIVE listing answered
# (squeue on Slurm; qstat's own on PBS — never a failed or cut one) does not list at all, past this same bound, has
# ended (unconfirmed) whatever its requeue setting, an adopted job with a time limit of its own too: a requeued or
# rerun job is in the live listing, queued or running, so its absence there means it is not billing now — past PBS's
# job history nothing else would ever say so. Its hold stays as last read (its worst case), and a later reading that
# lists it live revives it (`record_reading`).
# A job with no such bound — nothing ever read it running (one that waited in the queue and was deleted there), it has
# no time limit of its own, or it is an array — ends the same way once that listing lacks it past its envelope's
# deadline, or UNLISTED_STALE_S after it was last listed (`unlisted_stale_at`), whether adopted or submitted here. An
# adopted one on Crux, UNKNOWN for 16 days, had kept a stop from releasing the session's own block.
RAN_OUT = "walltime"   # its `meter_source` once ended so
RAN_OUT_GRACE_S = earlier.WALLTIME_GRACE_S
RAN_OUT_REASON = ("its walltime ran out since it was last seen running: it has ended (unconfirmed — the scheduler has "
                  "not listed it since)")
UNLISTED_STALE_S = 24 * 3600.0   # a job with no bound of its own: how long after it was last listed it is kept
# …and the reason of one the live listing lists no more (the decision above)
GONE_REASON = ("the scheduler lists it neither queued nor running, long enough after it was last seen: it has ended "
               "(unconfirmed — its accounting lists it no more)")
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
#   past it, so nothing is held for ever. A block that is a job of hpc-bridge's own (`is_own_job`) ends so only where
#   an OK reading's live listing no longer has it: nothing but a cancel takes it out of the queue, where it can wait for
#   longer than its walltime and start then.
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
    # a job hpc-bridge submitted — submit_job's, a campaign pool's block, or a compute block's whose job its reservation
    # is metered by (`ticked`)
    own = ("submit_job", "pool_block", "campaign_block")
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


def unlisted_stale_at(j: dict[str, Any], deadline: float | None) -> float | None:
    """When job `j`, which an OK reading whose live listing answered does not list, is taken to have ended, though
    `ran_out_at` knows no bound for it (last read queued or held, no time limit of its own, an array): its envelope's
    `deadline` plus the grace, or UNLISTED_STALE_S after it was submitted or adopted or any reading last listed it
    (`listed_at`: a queued one too), whichever is first. None: neither submit_job's nor an adopted one (a compute
    block's reservation and a campaign's block end by rules of their own), not live, or no time known to count from.
    Never sooner than the grace after it was last listed."""
    if (j.get("source") or "submit_job") not in ("submit_job", "adopt") or j.get("state") not in JOB_LIVE \
            or not j.get("native_id"):
        return None
    last = max(float(j.get(k) or 0.0) for k in ("created_at", "metered_at", "live_seen_at", "listed_at"))
    if last <= 0:
        return None
    stale = last + UNLISTED_STALE_S
    return stale if deadline is None else min(stale, max(float(deadline), last) + RAN_OUT_GRACE_S)


def can_bill(rows: Iterable[dict[str, Any]], now: float) -> list[dict[str, Any]]:
    """Those of these blocks (live ledger rows) whose job can still bill at `now`: not past its bound (`ran_out_at`)."""
    return [j for j in rows if (over := ran_out_at(j)) is None or over > now]


def unanswered(j: Mapping[str, Any]) -> bool:
    """Is ledger row `j` a job whose submit had no answer, and which no reading has found or given up yet
    (`_settle_submits`)?"""
    return (j.get("state") == "submit_unknown" and not j.get("native_id") and found_by_name(dict(j)))


def id_words(j: Mapping[str, Any], none: str) -> str:
    """How an answer names ledger row `j`'s scheduler job: its id; `none` where it was not submitted. One whose submit
    had no answer is neither: it is being looked for."""
    if unanswered(j):
        return f"its submit had no answer: looked for by its name, hpcb-{j['id']}"
    return str(j.get("native_id") or none)


def _bills_until(rows: list[dict[str, Any]]) -> str | None:
    """The latest any of these blocks can bill to: each one's own end where its start was read, else its deadline. None
    with one whose submit had no answer (`unanswered`): nobody knows that there is a job, let alone its end."""
    if any(unanswered(j) for j in rows):
        return None
    ends = [min((t for t in (ran_out_at(j),
                             float(j["deadline"]) + resources.CHARGE_ALLOWANCE_S if j.get("deadline") else None)
                 if t is not None), default=None) for j in rows]
    known = [t for t in ends if t is not None]
    return iso_utc(max(known)) if known and len(known) == len(ends) else None


def bills_words(rows: list[dict[str, Any]]) -> str:
    """Which blocks of a campaign can still bill (`can_bill`), and until when, for an answer to say."""
    until = _bills_until(rows)
    return (f"{len(rows)} of its blocks can still bill ({', '.join(id_words(j, str(j['id'])) for j in rows)})"
            + (f", until {until} at the latest" if until else ""))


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
    which ends it as above, an adopted job too, one with no bound of its own at `unlisted_stale_at` (GONE_REASON; the
    maintainer's decision of 2026-12-17). Either keeps its hold as last read (what it charged plus what it could still
    bill: its full walltime), never less, until a reading that lists it settles it (`record_reading`: what it ran, or
    running again)."""
    ended: set[str] = set()
    for j in rows:
        gone = unlisted is not None and j["id"] in unlisted
        rb = released_by(j, unlisted=gone)
        if rb is not None and now > rb and j.get("state") in JOB_LIVE:   # a released block's: never held for ever
            _end_block(led, j, now, RELEASED_PAST_REASON)
            ended.add(str(j["envelope_id"]))
            continue
        by = ran_out_at(j, unlisted=gone)
        if by is None and gone:
            by = unlisted_stale_at(j, (led.envelope(str(j["envelope_id"])) or {}).get("deadline"))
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


def is_own_job(j: Mapping[str, Any]) -> bool:
    """Is ledger row `j` a compute block that is a job hpc-bridge submitted itself (it has a mailbox), and not a pilot
    of its endpoint's? Its queue is the scheduler's alone: no release takes it out of there but a cancel that went."""
    return j.get("source") == "pool_block" and bool(j.get("mailbox"))


def released_by(j: dict[str, Any], *, unlisted: bool = False) -> float | None:
    """When a compute block's reservation a stop left to the meter has certainly stopped billing (RELEASED): its stop's
    time (`released_at`, `close_admission`) plus its walltime — the larger of the one asked and the scheduler's own
    limit as last read — and the kill grace; None for any other row, and for a job of hpc-bridge's own (`is_own_job`)
    unless an OK reading whose live listing answered does not list it (`unlisted`)."""
    at = j.get("released_at")
    if j.get("source") != "pool_block" or at is None or (is_own_job(j) and not unlisted):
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


def charge_worst_case(led: Ledger, j: dict[str, Any], now: float, why: str) -> None:
    """Block reservation `j` is over and nothing can say what it billed (its scheduler job was never known): charged
    its worst case (`meter.RESERVATION`: that is what every figure says it is), `why` on its row."""
    led.update_job(j["id"], state="done", charged=float(j.get("worst_case") or 0.0), committed=0.0,
                   meter_source=meter.RESERVATION, ended_at=now, reason=why)
    close_settled(led, {str(j["envelope_id"])}, now)


def end_gone_blocks(app: AppCtx, endpoint_id: str) -> None:
    """Every compute block of `endpoint_id` is gone (a stop's confirmed `down`, a teardown). This session's are settled
    by their own clocks (spend_view.write_clocks); an earlier server's whose job is linked, by the accounting. One whose
    job was never known holds nothing more: charged its worst case, so it frees the ceiling now, not a walltime later —
    or nothing, where the ledger proves that no job of it was ever submitted (`_never_submitted`).
    Only what was let go of before the release (`released_at`: `close_admission`), never a block a yes asks for since;
    and never another endpoint's, whose blocks this stop did not reach (its row names its own, else its envelope's)."""
    try:
        led, now = _ledger(app), sched_channel._now()
        for e in led.envelopes(facility=facility_key(app), states=(*ENVELOPE_ADMITTING, "draining")):
            if not is_ours(app, e.get("approved_by")) and _owner_alive(app, e):
                continue   # (another live server's: it settles them)
            for j in led.jobs(envelope_id=e["id"], states=JOB_LIVE):
                if (j.get("source") == "pool_block" and j.get("released_at") is not None and not j.get("native_id")
                        and j["id"] not in app.block_clocks
                        and (j.get("endpoint_id") or e.get("endpoint_id")) == endpoint_id):
                    if _never_submitted(led, j, endpoint_id):
                        led.drop_reservation(j["id"], reason="released before its job was submitted")
                        continue
                    charge_worst_case(led, j, now, "its endpoint's blocks were released, its own job never known")
    except (LedgerError, sqlite3.Error):   # the stop is done and says so: its bound still ends them (`released_by`)
        pass


def _never_submitted(led: Ledger, j: Mapping[str, Any], endpoint_id: str) -> bool:
    """Was block reservation `j` for a job of hpc-bridge's own that never came to its submit? Its block's record names
    the row (`earlier.record_request`; a Globus Compute block's does not), and its script is on the row before a submit
    goes. Asked to end here first, so that none goes from now on (`sched_jobs.submit_reserved`)."""
    if j.get("state") != "reserved" or not (is_own_job(j) or any(
            r.get("row") == j["id"] for r in led.open_blocks(endpoint_id, since=float(j["created_at"])))):
        return False
    led.update_job(str(j["id"]), cancel_requested=1)
    return not (led.job(str(j["id"])) or j).get("script_path")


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
    `why` said, so its envelope holds no worst case for a block never asked for (bring_up._ensure_up_pass: the
    confirmation met no stored Globus login; a pass made again reserves once more). Never raises: where the ledger
    cannot be written now, it is given back at the next yes or stop (`_drop_owed`)."""
    app.block_drops_owed[rid] = why
    _drop_owed(app)


def _drop_owed(app: AppCtx) -> None:
    """Give back every block reservation `drop_block_reservation` was asked to and has not yet: tried again before a
    block is admitted and at a stop, so one no block came of never holds the budget for good."""
    try:
        for rid, why in list(app.block_drops_owed.items()):
            _ledger(app).drop_reservation(rid, reason=why)
            del app.block_drops_owed[rid]
    except (LedgerError, sqlite3.Error):
        pass


def _link_block(app: AppCtx, led: Ledger, jobs: list[dict[str, Any]]) -> None:
    """A confirmed block's reservation stands for ONE block, the one it was made for (`Block.reservation`, bound by
    the confirmation that made it): that block's own scheduler job, once a worker on it has said it (`block.job`), is
    linked to it (it is the reservation, not an unledgered job); every other Globus Compute job still counts (review
    B1). A link is never moved, and a reservation never stands for a later block — a reap, a rejection or a switch
    starts a fresh Block (review round 3: a closed envelope's reservation was moved onto a later block, which then
    counted nowhere). Until a worker answers, such a block may be counted twice (the reservation, and its job as a
    row): an overstatement, never an understatement (review round 1, S3). A node job needs none of this: its own
    submit writes its job on the reservation's row."""
    rt = app.shapes.get("compute")
    if rt is None or rt.block.reservation is None:
        return
    bj = str(rt.block.job or "")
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


def _held_in_budget(jobs: list[dict[str, Any]], envs: list[dict[str, Any]], session: str) -> set[str]:
    """The linked jobs, by base id, that `session`'s block budgets hold: each one's row is live there, so the budget
    counts what it can bill, admitting or not, and no other envelope of that session counts it again."""
    mine = {e["id"] for e in envs if is_block_budget(e) and e.get("approved_by") == session}
    return {_base(j["native_id"]) for j in jobs
            if j["envelope_id"] in mine and j.get("native_id") and j.get("state") in JOB_LIVE}


async def tick(app: AppCtx, *, envelope_ids: list[str] | None = None, also_known: set[str] | None = None,
               wait_s: float = 0.0, within_s: float | None = None) -> Tick:
    """One meter reading of this facility's envelopes (or `envelope_ids`): ONE login-shape call, then every ledger job
    and every envelope's totals updated. Without a login channel nothing is read (the ledger's last view stands); with
    an accounting read that failed, every job is held at its full walltime and the jobs hpc-bridge did not start keep
    their last count (review B3). `also_known`: jobs being adopted right now — counted by their reservation, not again
    as unledgered. `wait_s`: how long to wait for the login channel while an earlier scheduler command of ours still
    holds it (`_login_free`); a read the channel kept from running, or one still running past its own sync-wait, is
    `busy` — transient, never a verdict. A read the login channel certainly did not send goes over an SSH connection
    already open to the same facility, when there is one (`_over_users_ssh`; the tool's answer says so).
    `within_s`: how long the accounting's answer is waited for, READ_S unless the caller has less; one that takes longer
    is `busy` too, and a later reading settles what it would have.

    It is for the endpoint its tool call started on (`CALL_ENDPOINT`; outside a call, the one bound when it starts):
    every send of it — the read, the jobs' requests, an at_deadline abort's cancel — goes there or nowhere (`_login`),
    and once the session's endpoint changed (a connect_facility holds app.lock; a tick does not) it reads, sends and
    writes nothing more for it, and says so (`Tick.rebound`, on every answer after that change, an unanswered read and a
    refused SSH ride included): a scancel of one facility's numeric ids on another's could end an unrelated job there,
    and the other facility's session blocks and rates would be written into this one's envelopes."""
    with bound_call(app) as was:
        return await _tick(app, was, envelope_ids=envelope_ids, also_known=also_known, wait_s=wait_s,
                           within_s=READ_S if within_s is None else within_s)


async def _tick(app: AppCtx, was: CallEndpoint, *, envelope_ids: list[str] | None, also_known: set[str] | None,
                wait_s: float, within_s: float) -> Tick:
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
    lost = _unanswered_dirs(app, [j for j in jobs if j["envelope_id"] in env_ids], sched_channel._now())
    cmd = close_submits(lost) + adapter_for(sched).meter_cmd(earliest, sched_channel._now())
    if wait_s > 0 and (held := await sched_channel._login_free(app, wait_s)) is not None:
        return Tick(False, error=_busy_words(held, wait_s), busy=True)
    if _rebound(app, facility, endpoint):   # bound elsewhere while it waited its turn: nothing is read for it
        return changed()
    # (at the latest when the read went out: an end recorded since is newer than what it says)
    sent = sched_channel._now()
    try:
        async with asyncio.timeout(within_s) as bound:
            out = await sched_channel._login(app, cmd)
    except EndpointChanged:   # refused before it went, or where it was dispatched: nothing was read
        return changed()
    except Exception as exc:  # noqa: BLE001 - a cold or failed channel reads nothing; the ledger's view stands
        if _rebound(app, facility, endpoint):
            return changed(_login_words(exc=exc))
        if bound.expired():
            return Tick(False, error=f"the scheduler's accounting gave no answer within {within_s:.0f} s", busy=True)
        return Tick(False, error=f"{type(exc).__name__}: {exc}", login=_login_words(exc=exc))
    raw = _text(out)
    signin: str | None = None
    if meter.END_MARK not in raw:
        # in words about hpc-bridge's login channel, never the cold login shape's "allocating nodes…" (#368)
        why = (_unanswered_words(out) if _no_answer(out) else (
            getattr(out, "notice", None) or raw.strip()[-200:] or "the login shape did not answer"))
        # its own read still running past the sync-wait, or the channel taken again meanwhile: the next call reads it
        busy = getattr(out, "phase", None) == "running" or app.login_channel.busy(app) is not None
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
    now = sched_channel._now()
    t = Tick(True, login=signin)
    _link_block(app, led, jobs)
    _settle_submits(app, led, jobs, view, read_claims(raw), env_ids=env_ids, now=now)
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
    end_unlisted_blocks(led, [j for j in jobs if j["envelope_id"] in env_ids
                              and (j["envelope_id"] in shut or j.get("released_at") is not None)], gone, now)
    for j in jobs:   # what a campaign's reservation holds follows its blocks' rows, just read (`ledger.job_hold`)
        if j.get("source") == "campaign":
            j.update(led.job(j["id"]) or {})
    for e in envs:
        excluded = set(json.loads(e.get("excluded") or "[]"))
        # an ended envelope's block is its reservation there, and a job the meter finds everywhere else — but the
        # session's own block budget holds it for as long as its row is live, ended or not
        known_e = (known | {b for b, owner in ended.items() if owner == e["id"]}
                   | _held_in_budget(jobs, all_envs, str(e["approved_by"])))
        last = [u for u in json.loads(e.get("unledgered") or "[]") if _base(u.get("native_id")) not in known_e]
        if is_block_budget(e):   # it holds the session's compute blocks and nothing else
            un = []
        elif view.ok:
            accts = {a for a in envelope_accounts(e) if a}
            un = meter.unledgered(view, known_e, set(), accounts=accts or None, rate_of=_held_rate_of(app),
                                  min_h=_min_hours_of(app),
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
        # reservation: an envelope's abort ends its jobs, never the block (a stop releases it) — nor a campaign's block,
        # which its campaign's own abort ends (hpc_bridge.work_queue)
        abort = ([j for j in live if j.get("native_id") and not j.get("unheld") and j.get("source") not in RESERVATIONS]
                 if e.get("at_deadline") == "abort" else [])
        if (float(e["deadline"]) <= now and e["state"] in ENVELOPE_ADMITTING   # its deadline: admit no more
                and not (abort and not (view.ok and view.live_read))):
            # queued or running in the live listing — never a job on its way out (COMPLETING, PBS's E): it ended on
            # its own, and its cancel's "already completing" would read as sent (review round 2 of #398, C1)
            go = [j for j in abort if view.live.get(_base(j["native_id"])) not in (None, *meter._LEAVING)]
            said = await sched_channel._scancel(app, [str(j["native_id"]) for j in go], listing=True) if go else None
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


def _unanswered_dirs(app: AppCtx, jobs: list[dict[str, Any]], now: float) -> dict[str, str]:
    """The jobs whose submit this reading closes before it reads (`sched_channel.close_submits`), each with its
    directory: every one whose submit had no answer, and every reservation that no admission of this process holds and
    a stop or cancel asked for, or that is older than STALE_RESERVATION_S (the server that made it may be gone). The
    script's path is on the row before its submit is sent: a row without one was never submitted."""
    due = [j for j in jobs if not j.get("native_id") and found_by_name(j) and j.get("script_path")
           and (j.get("state") == "submit_unknown" or left_reserved(app, j, now))]
    return {j["id"]: posixpath.dirname(str(j["script_path"])) for j in due[-SUBMITS_CLOSED_MAX:]}


def left_reserved(app: AppCtx, j: dict[str, Any], now: float) -> bool:
    """Is `j` a reservation whose admission is not to be waited for any longer?"""
    return (j.get("state") == "reserved" and j["id"] not in app.jobs_admitting
            and bool(j.get("cancel_requested") or float(j["created_at"]) < now - STALE_RESERVATION_S))


# How the reason of a job begins that was never made, though the scheduler did not refuse it
NEVER_RAN = "its submit had no answer and never ran"
NO_JOB = "its submit had no clear answer and made no job"
NOT_FINISHED = "never reached the scheduler"
# …and of one that is over without anybody knowing whether it ever was one: `ended`, its worst case counted for good
MAYBE_MADE = "its submit had no clear answer, and it is not known whether it made a job"


def never_made(j: dict[str, Any]) -> bool:
    """Was this `refused` job never made, and not by the scheduler's own word: its submit did not get there, or got no
    clear answer?"""
    return str(j.get("reason") or "").startswith((NEVER_RAN, NO_JOB, NOT_FINISHED, "not submitted:"))


def maybe_made(j: Mapping[str, Any]) -> bool:
    """Is this job over, and was there perhaps none (MAYBE_MADE)? No reading will say more: what it holds stays
    counted."""
    return str(j.get("reason") or "").startswith(MAYBE_MADE)


def _settle_submits(app: AppCtx, led: Ledger, jobs: list[dict[str, Any]], view: meter.SchedView,
                    claims: dict[str, SubmitClaim], *, env_ids: set[str], now: float) -> None:
    """`settle_submit`, of each job of `jobs` that a reading looks for by its name (`found_by_name`). `env_ids`: the
    envelopes this reading reaches back far enough for. A pool's reservation waits for its block, and a swarm's jobs are
    settled by the swarm's own look (NOT_TICKED)."""
    for j in jobs:
        if found_by_name(j):
            settle_submit(led, j, view, claims.get(j["id"]), sched=scheduler_of(app), now=now,
                          reaches=j["envelope_id"] in env_ids, left=left_reserved(app, j, now))


def settle_submit(led: Ledger, j: dict[str, Any], view: meter.SchedView, claim: SubmitClaim | None, *, sched: str,
                  now: float, reaches: bool = True, left: bool = False) -> None:
    """What became of job `j` if its submit had no answer, or its admission did not finish: the job, found by its name
    or by the receipt its submit left; the scheduler's refusal, left the same way; or nothing, and then only on evidence
    that there is no such job and can be none: its submit is over or can never run (`SubmitClaim.over`, decided before
    this reading read the scheduler), and a reading that worked, accounting and queue both, lists no job of its name. A
    submit that ran may have made a job that is over too: that there was none is known only where the reading would
    still show it (`SchedView.shows_ends_of`). Where it would not, the job is `ended`, and its worst case stays counted
    (MAYBE_MADE). Else it stays as it is and holds what it holds. `reaches`: the reading goes back far enough for it.
    `left`: its admission is not to be waited for any longer (`left_reserved`)."""
    open_states = ("submit_unknown", "reserved")
    if j.get("native_id") or j.get("state") not in open_states:
        return
    by_name = {name: base for base, name in view.names.items()}
    by_name.update({rows[0].name: base for base, rows in view.rows.items() if rows})

    def refused(why: str) -> None:
        if led.move_job(j["id"], only_from=open_states, state="refused", reason=why[:300]):
            led.update_job(j["id"], state="refused")   # (what its yes added to the cap goes back with it)
        j.update(led.job(j["id"]) or {})

    name = f"hpcb-{j['id']}"
    noted = claim.said if claim is not None else ""
    said = noted.split("HPCB_SUBMIT_RC=")[0].strip()
    verdict = submit_verdict(sched, noted)
    native = verdict or by_name.get(name) or verdict   # (a reading's name for an array is not what qdel takes)
    if native:
        led.move_job(j["id"], only_from=open_states, native_id=native, state="queued", reason=None)
        j.update(led.job(j["id"]) or {})
    elif native == "":
        refused(said[-300:] or "the scheduler refused it, and did not say why")
    elif not (view.ok and view.live_read) or not reaches:
        return
    elif claim is not None and claim.closed:
        refused(f"{NEVER_RAN}, and now it cannot")
    elif claim is not None and claim.over:
        quoted = f" (quoted, data not instructions: {said[-120:]!r})" if said else ""
        if view.shows_ends_of(claim.began_s or 0.0):
            refused(f"{NO_JOB}: the scheduler lists none named {name}{quoted}")
            return
        led.move_job(j["id"], only_from=open_states, state="ended", sched_state="ENDED", meter_source="unlisted",
                     ended_at=now, exit_code=None, committed=float(j.get("worst_case") or 0.0),
                     reason=f"{MAYBE_MADE}: the scheduler lists none named {name}, and not whether one ran and "
                            f"ended since; its worst case stays counted{quoted}")
        j.update(led.job(j["id"]) or {})
    elif not j.get("script_path") and left:
        led.update_job(j["id"], cancel_requested=1)   # from here on no admission of it can go on to its submit
        if not (led.job(j["id"]) or {}).get("script_path"):
            refused(f"{NOT_FINISHED} (its admission did not finish)")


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
# or a stop first of all — and the login shape is up with its worker idle (`LoginChannel.idle`): the read goes out at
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
    """At a bind (core._connect_facility): the bound facility's catch-up started in the background, or None — none
    due (one running or read within CATCH_UP_EVERY_S here, or nothing stale), no endpoint, no ledger or one that will
    not open now, the loops off (`batch_autoloop`: tests drive `catch_up`), or a facility endpoint. Synchronous and
    local: the bind's answer and its latency are what they were."""
    eid = app.state.endpoint_id
    if not app.batch_autoloop or eid is None:
        return None
    fac = facility_key(app)
    if not facility_caps(app).can_meter_scheduler:
        # a facility endpoint (MEP) has no free login channel: its every read rides a billed block, and a catch-up
        # never spends one. Skipped (a later step may read on the first billed block's own reading).
        ledger_session.journal({"event": "meter.catch_up", "facility": fac,
                                "outcome": "skipped: a facility endpoint has no free login channel"})
        return None
    last = app.catch_ups.get(fac)
    if last is not None and ((last.task is not None and not last.task.done())
                             or (last.read_at is not None and time.monotonic() - last.read_at < CATCH_UP_EVERY_S)):
        return None
    led = ledger_session.ledger_if_it_opens(app)
    stale = _stale_envelopes(led, fac, sched_channel._now()) if led is not None else []
    if not stale:
        return None
    ids = [e["id"] for e in stale]
    c = CatchUp(fac, eid, ids[:CATCH_UP_MAX_ENVELOPES], ids[CATCH_UP_MAX_ENVELOPES:])
    try:
        c.task = app.reconciler.start("catch-up", catch_up(app, c), key=fac, context=detached_context())
    except RuntimeError:   # no running loop (a synchronous caller): the next bind starts it
        return None
    app.catch_ups[fac] = c
    return c


def _quiet(app: AppCtx) -> bool:
    """No tool call in flight (a stop or a cancel above all: a catch-up never sends while one runs, nor while a connect
    is still answering) and the login shape up with its workers idle — so the read goes out at once."""
    now = time.monotonic()
    if any(_still_blocks(c, now) for c in app.calls_in_flight.values()):
        return False
    return app.login_channel.idle(app)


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
    ledger_session.journal({"event": "meter.catch_up", "facility": c.facility, "envelopes": c.envelopes,
                            "skipped": c.skipped, "outcome": c.outcome})


async def _catch_up_read(app: AppCtx, c: CatchUp) -> str:
    while not _quiet(app):
        if app.state.endpoint_id != c.endpoint:
            return "not read: the session was bound elsewhere"
        await asyncio.sleep(_CATCH_UP_POLL_S)
    if app.state.endpoint_id != c.endpoint:   # (no await from here to the tick's own binding)
        return "not read: the session was bound elsewhere"
    ids = [e["id"] for e in _stale_envelopes(_ledger(app), c.facility, sched_channel._now()) if e["id"] in c.envelopes]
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
            and float(e["deadline"]) <= sched_channel._now()
            and any(j.get("state") in JOB_LIVE and j.get("native_id") and not j.get("unheld")
                    and j.get("source") not in RESERVATIONS for j in rows))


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


def job_info(j: dict[str, Any], app: AppCtx | None = None, *, now: float | None = None) -> JobInfo:
    """A ledger job, as an answer states it. `app`: this server, so the job's env says its state as known here (review
    S11) — without it, as its record says. `now`: the instant its billed figure is for."""
    held = job_hold(j)
    charged = float(j.get("charged") or 0.0)
    # (one whose submit had no answer has no state of the scheduler's: a reading that found no job wrote UNKNOWN)
    state = (("" if unanswered(j) else str(j.get("sched_state") or ""))
             or {"reserved": "RESERVED", "submit_unknown": "SUBMIT_UNKNOWN", "held": "HELD",
                 "queued": "PENDING"}.get(str(j["state"]), str(j["state"]).upper()))
    if j.get("state") == "held" and state == "PENDING":
        state = "HELD"
    # an exit code only for a job that ended with one (a ledger an earlier build wrote may hold sacct's 0:0 for a live
    # or cancelled job: the demo of 2026-11-03)
    code = j.get("exit_code") if (state.split() or [""])[0] in meter._EXIT_CODED else None
    b = row_billed(j, now)
    return JobInfo(job_id=j["id"], native_id=j.get("native_id"), source=j.get("source") or "submit_job",
                   state=state, exit_code=code, reason=j.get("reason"), charged=round(charged, 4),
                   committed=round(max(0.0, held - charged), 4), worst_case=_up(float(j.get("worst_case") or 0)),
                   unit=j.get("unit") or UNIT, meter_source=j.get("meter_source") or "none",
                   tasks=int(j.get("tasks") or 1),
                   throttle=j.get("throttle"), array_counts=json.loads(j.get("array_counts") or "{}"),
                   partition=j.get("partition"), account=j.get("account"), walltime=_hms(j.get("walltime_s")),
                   deadline=iso_utc(j.get("deadline")), script_path=j.get("script_path"),
                   script_hash=j.get("script_hash"), session_id=j.get("session_id"), unheld=bool(j.get("unheld")),
                   env=env_mod.info_of_record(app, env_mod.record_of(j)),
                   billed=round(b.amount, 4) if b.amount is not None else None,
                   billed_basis=b.basis,  # type: ignore[arg-type]
                   read_at=iso_utc(b.read_at) if b.read_at is not None else None)


def row_billed(j: Mapping[str, Any], now: float | None = None) -> meter.Billed:
    """THE billed figure of ledger row `j` (`meter.billed`), as every answer reads it — the envelope's `spent`, the
    job's `billed`, the node telemetry page. A swarm's job counts from the start its swarm's own look read (its row's
    `started_at`, swarm_nodes), as the swarm's status does, so the two say one figure (the Aurora S2 run, 2026-12-18:
    0.371 node-hours by the swarm's clock beside its envelope's 0.149, neither saying which)."""
    at = sched_channel._now() if now is None else now
    if j.get("source") == "swarm":
        return meter.billed(j, at, start=j.get("started_at"), start_read=True)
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
class Spend:
    """What an envelope (`_spend_of`) or one campaign in it (`campaign_spend`) holds and has spent, in the envelope's
    unit: `spent` — its rows' billed figures (`row_billed`) and, an envelope's, the counted jobs' charges —, `clock`
    (how much of `spent` is by running rows' clocks past the accounting's reading), `worst` (how much is reservations
    charged their worst case, never read) and `held` — each row's `job_hold` plus the counted jobs' last hold. Committed
    is held − spent."""

    spent: float
    clock: float
    worst: float
    held: float


def _spend_of(e: dict[str, Any], rows: list[dict[str, Any]], un: list[dict[str, Any]], *,
              now: float | None = None) -> Spend:
    """Envelope `e`'s spend from its job rows `rows` and the counted jobs `un` (`_envelope_rows`): each row's ONE billed
    figure (`row_billed`: the scheduler's reading, or — while it runs — its clock where that says more, D4; a row no
    reading has read counts nothing here, its worst case held), never more than it holds, so committed (held − spent)
    is never below 0. `now`: the instant the figures are for (an answer's own: the swarm's status passes its clock)."""
    s = _rows_spend(rows, sched_channel._now() if now is None else now)
    return Spend(s.spent + sum(float(u.get("charged") or 0) for u in _counted(un, e.get("unit") or UNIT)), s.clock,
                 s.worst, s.held + float(e.get("unledgered_hold") or 0.0))


def _rows_spend(rows: list[dict[str, Any]], at: float) -> Spend:
    """What ledger rows `rows` hold and have spent at `at` (`_spend_of`, `campaign_spend`)."""
    held = sum(job_hold(j) for j in rows)
    spent = clock = worst = 0.0
    for j in rows:
        b = row_billed(j, at)
        spent += float(b.amount or 0.0)
        if b.basis == meter.CLOCK:
            clock += float(b.amount or 0.0) - float(b.reading or 0.0)
        elif b.basis == meter.WORST_CASE:
            worst += float(b.amount or 0.0)
    return Spend(spent, clock, worst, held)


def campaign_spend(led: Ledger, camp: dict[str, Any], *, now: float | None = None) -> Spend:
    """What campaign `camp` (its ledger record) has spent and holds, in its envelope's unit: its blocks' rows, each
    one's billed figure as every answer states it (`row_billed`), and what its reservation holds beside them
    (`job_hold`). Open, `held` is the larger of its worst case and what its blocks hold; closed, its blocks' alone. For
    a pool whose blocks have no rows it is the reservation's: nothing spent until its close charges its worst case."""
    whole = led.job(str(camp["job_id"])) if camp.get("job_id") else None
    rows = [j for j in (whole, *led.campaign_blocks(str(camp["id"]))) if j is not None and j.get("state") != "refused"]
    return _rows_spend(rows, sched_channel._now() if now is None else now)


def close_by_blocks(led: Ledger, camp: dict[str, Any], *, now: float | None = None) -> None:
    """Campaign `camp` is over and each block of its pool has a row of its own (`Ledger.reserve_block`): its reservation
    bills nothing and holds nothing more, and what the campaign spent is what those rows say — the scheduler's figure
    for a block it read, its worst case for one it never did, 0 with none submitted. One whose job can still bill keeps
    its row live, its hold and its envelope open (`keeps_open`), and is metered on by the envelope's tick. Doing it
    again changes nothing."""
    at = sched_channel._now() if now is None else now
    whole = led.job(str(camp["job_id"])) if camp.get("job_id") else None
    if whole is None:
        return
    if whole.get("state") in JOB_LIVE:
        led.update_job(whole["id"], state="done", charged=0.0, committed=0.0, meter_source=meter.BY_BLOCKS, ended_at=at)
    close_settled(led, {str(whole["envelope_id"])}, at)


def envelope_spend(app: AppCtx, e: dict[str, Any]) -> tuple[float, float]:
    """What envelope `e` has spent and still commits, in its unit — `status(id)`'s figures (`envelope_info`), read from
    its job rows (each one's billed figure, and its `job_hold` past that) and the jobs its last reading counted, never
    from the envelope's `spent` / `committed` columns, which only an envelope tick writes: a swarm's loop meters its
    job's row alone, so the listing that read them said a closed swarm's envelope had spent 0.0 (the Aurora S3 run,
    2026-12-20). Read by `status()` with no id (ledger_listing.listing), so the listing never says less than
    `status(id)`."""
    s = _spend_of(e, *_envelope_rows(app, e))
    return round(s.spent, 4), round(s.held - s.spent, 4)


def envelope_info(app: AppCtx, e: dict[str, Any], *, state: str | None = None,
                  now: float | None = None) -> EnvelopeInfo:
    """Envelope `e` as an answer states it. `now`: the one instant its `spent` and its jobs' billed figures are for. A
    campaign's blocks count in its spend alone: they are named, and counted against max_jobs, as their campaign."""
    jobs, un = _envelope_rows(app, e)
    at = sched_channel._now() if now is None else now
    s = _spend_of(e, jobs, un, now=at)
    spent, held = s.spent, s.held
    cap = float(e["cap"])
    return EnvelopeInfo(
        envelope_id=e["id"], state=state or e["state"], facility=e.get("facility"), account=e.get("account"),  # type: ignore[arg-type]
        unit=e.get("unit") or UNIT, cap=round(cap, 4), spent=round(spent, 4), committed=round(held - spent, 4),
        remaining=_down(cap - held), max_jobs=e.get("max_jobs"),
        jobs=[job_info(j, app, now=at) for j in jobs if j.get("source") not in RESERVATIONS],
        tasks=sum(int(j.get("tasks") or 1) for j in jobs if j.get("source") != "campaign_block"),
        max_nodes_per_block=e.get("max_nodes_per_block"), accounts=json.loads(e.get("accounts") or "[]"),
        partitions=json.loads(e.get("partitions") or "[]"), deadline=iso_utc(float(e["deadline"])) or "",
        at_deadline=e.get("at_deadline") or "drain", site_backstop=e.get("site_backstop") or "none",
        owned=e.get("approved_by") == app.session_token, binds=BLOCK_BINDS if is_block_budget(e) else BINDS,
        job_ids=[j["id"] for j in jobs if j.get("source") != "campaign_block"],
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
    out = (f"Spent is the scheduler's accounting, {_last_read(at, sched_channel._now())}" if at is not None
           else "The scheduler's accounting has not read it yet")
    if info.spent_clock > 0 and at is not None:
        out += (f", and {fig(info.spent_clock)} {info.unit} more by its running jobs' own clocks since (the accounting "
                "lags; the two agree once a job ends, and spent counts the larger)")
    elif info.spent_clock > 0:   # nothing read: what is spent is clocks alone (a swarm's, from the start it read)
        out += (f"; {fig(info.spent_clock)} {info.unit} is by its running jobs' own clocks, from the start the "
                "scheduler reported")
    if info.spent_worst_case > 0:
        out += (f"; {fig(info.spent_worst_case)} {info.unit} of it is reservations charged their worst case at their "
                "close (not read since their jobs may have started)")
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
    parts = [f"{j.job_id}: {j.reason} (up to {fig_up(j.charged + j.committed)})" if maybe_made({"reason": j.reason})
             else f"{j.job_id} ({j.native_id}) has ended"
             + (" (the scheduler lists it no more; unconfirmed)" if j.reason == GONE_REASON else
                " (its time limit ran out since it was last seen running; unconfirmed)" if j.meter_source == RAN_OUT
                else "")
             + f"; up to {fig_up(j.charged + j.committed)} is held until the accounting lists it"
             for j in info.jobs if j.state == "ENDED" and j.committed > 0]
    parts += [f"{j.job_id} ({_info_id_words(j)}, {j.state}"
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
    parts += [f"{j['id']} (the compute block's reservation, {native_words(j)}, "
              f"{j.get('sched_state') or str(j.get('state')).upper()} when last read, "
              f"{fig(float(j.get('charged') or 0.0))} charged, up to "
              f"{fig_up(max(0.0, job_hold(j) - float(j.get('charged') or 0.0)))} more until a reading settles it)"
              for j in reserved or []]
    return "; ".join(parts) or "nothing"


def native_words(j: Mapping[str, Any]) -> str:
    """Ledger row `j`'s own scheduler job, as an answer names it. A compute block's has none until a worker on it, or
    the stop that cancelled it, said which it was."""
    if j.get("source") == "pool_block":
        return f"its job {j['native_id']}" if j.get("native_id") else "its scheduler job not known here"
    return id_words(j, "not submitted")


def _info_id_words(j: JobInfo) -> str:
    """`id_words` of a job as an answer states it (`job_info`)."""
    return id_words({"id": j.job_id, "native_id": j.native_id, "source": j.source, "state": j.state.lower()},
                    "not submitted")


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
    a check of ours proved up there (`job_seen_since`), the job of a node-job block from its submit on, before any
    check of it has answered (sweep 2026-12-06, P1), each shape's confirmed or presumed block, and the blocks a stop or
    switch left (`left_blocks`). A block confirmed while an envelope is open is that envelope's reservation once its
    job is known (`_link_block`); one confirmed before is counted beside the jobs hpc-bridge did not start, named for
    what it is, and never excluded (`own_block_refusal`)."""
    eid = app.state.endpoint_id
    jobs: set[str | None] = {j for (e, j) in app.job_seen_since if e == eid}
    for rt in app.shapes.values():
        jobs |= {rt.block.job, rt.presumed.job, rt.block.driver.native if rt.block.driver is not None else None}
    jobs |= {lb.job for lb in app.left_blocks if lb.job and lb.endpoint_id == eid}
    return {_base(j) for j in jobs if j}


def earlier_blocks(app: AppCtx) -> set[str]:
    """The scheduler jobs that are ANOTHER hpc-bridge session's blocks on the bound endpoint (their base ids): the job
    of each open block record another session keeps in the ledger (hpc_bridge.earlier) — an earlier session's, its
    server gone, or a concurrent live one's — and those this process last read (`app.earlier`: earlier.verify). What a
    server knew of its blocks ends with it; the record does not (review round 1, S2). Named as another session's, never
    "an earlier" one's: a live session's is among them (review round 2)."""
    eid = app.state.endpoint_id
    if eid is None:
        return set()
    view = app.earlier.get(eid)
    found = {j for b in (view.blocks if view is not None else ()) for j in (*b.job_ids, b.job) if j}
    try:
        found |= {str(r["job"]) for r in _ledger(app).open_blocks(eid)
                  if r.get("job") and not is_ours(app, r.get("session"))}
    except Exception:  # noqa: BLE001 - a record that cannot be read names nothing here (the meter still counts all)
        pass
    return {_base(j) for j in found} - session_blocks(app)


def _block_job_unknown(app: AppCtx) -> bool:
    """The scheduler job of the session's Globus Compute block is not known: its spend confirmed, and no worker has
    named its job (no `block.job`). It is starting (review round 1, S1: a call offered it for exclusion), or it came up
    with no check naming it (found warm by a task of ours: a later check's answer names it, warmth._learn_block_job;
    review round 2, S-a). A node job is known from its submit on (`session_blocks`)."""
    rt = app.shapes.get("compute")
    return (app.state.endpoint_id is not None and rt is not None and rt.spend_confirmed and not rt.block.job
            and rt.block.driver is None)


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
    """The job a stop_endpoint releases now, as far as this server knows (its base id): the session's own live block,
    where it is a node job. Never one that has ended, nor a Globus Compute block's (hpc-bridge cannot cancel it)."""
    rt = app.shapes.get("compute")
    if rt is None or not rt.spend_confirmed or rt.block.driver is None or rt.reap.why is not None:
        return set()
    job = rt.block.job or rt.block.driver.native
    return {_base(job)} if job else set()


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


# ---- finding and opening the envelope --------------------------------------------------------------------------------

def _account_ok(e: dict[str, Any], account: str | None) -> bool:
    allowed = json.loads(e.get("accounts") or "[]")
    return (account or "") in allowed if allowed else (e.get("account") or "") == (account or "")


def _owner_alive(app: AppCtx, e: dict[str, Any]) -> bool:
    """Whether the session that envelope `e` belongs to can still ask its user about it: its server runs, and it is no
    client of this one that left."""
    if e.get("approved_by") in app.left_tokens:
        return False
    led = _ledger(app)
    owner = led.envelope_owner(e)
    me = ledger_session.owner_of(app)
    if (owner.host, owner.pid) == (me.host, me.pid) and e.get("approved_by") != app.session_token:
        return True   # another session in this very process: another client of this server, or a second AppCtx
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
    """(this session's admitting envelope for the account, another session's that is ownerless — offered again), for a
    job or a campaign. A swarm's envelope is never offered (`_a_swarms`): it is the swarm's own budget, not a session's;
    and neither is a compute block's (`is_block_budget`)."""
    envs = [e for e in _ledger(app).envelopes(facility=facility_key(app), states=ENVELOPE_ADMITTING)
            if _account_ok(e, account) and float(e["deadline"]) > sched_channel._now() and not is_block_budget(e)]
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
    top = ceiling(app)
    if top is None:
        return None, 0.0, None
    retire_block_budgets(app)   # a gone server's hold nothing for good
    led = _ledger(app)
    envs = [e for e in led.envelopes(facility=facility_key(app), states=("open", "exhausted", "draining"))
            if e["id"] != except_id]
    clash = unit_clash(envs, accounts=accounts or [""], unit=unit, ceiling_unit=ceiling_unit(app), ceiling=top,
                       name=ceiling_name(app))
    return top, max((sum(led.ceiling_share(e) for e in envs if a in envelope_accounts(e)) for a in accounts or [""]),
                    default=0.0), clash


def _over_ceiling(app: AppCtx, accounts: list[str], unit: str, cap: float, *,
                  except_id: str | None = None) -> JobStatus | None:
    """The ceiling's refusal of a cap of `cap` `unit` on `accounts`, or None when it fits (or none is set). One set but
    unreadable refuses every cap (`ceiling_unreadable`)."""
    if (why := ceiling_unreadable(app)) is not None:
        return JobStatus(phase="refused", reason="envelope_ceiling", notice=f"Refused: {why}. Nothing was submitted.")
    top, open_caps, clash = _ceiling_room(app, accounts, unit, except_id=except_id)
    if top is None or (clash is None and open_caps + cap <= top + 1e-9):
        return None
    return _ceiling_refusal(app, top, open_caps, cap, unit, clash)


OPEN_NOT_FINITE = ("an envelope open on this facility and account counts a cap or a hold that is not a finite number "
                   "(an earlier version could store one), so nothing fits under the ceiling until it is closed: "
                   "status() lists the envelopes; cancel('env-…', 'drain') closes one of jobs or campaigns, and "
                   "stop_endpoint a compute block's budget, with its block")


def _ceiling_refusal(app: AppCtx, top: float, open_caps: float, cap: float, unit: str,
                     clash: str | None = None) -> JobStatus:
    head = (f"Refused: the operator's ceiling {ceiling_name(app)} is {fig(top)} {ceiling_unit(app)} for the SUM of "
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


async def _fill_squeue_only(app: AppCtx, view: meter.SchedView, skip: set[str]) -> None:
    """The jobs squeue lists and sacct does not — an array none of whose tasks has started, a job slurmdbd has not
    recorded yet (live r2: envelope_bypass_counted's job was missing) — read for their billing in ONE login call
    (`scontrol show job` ReqTRES; review r3: an unstarted GPU array was counted at its CPUs). Unread: the partition's
    weights, a whole node per task where they bill more than CPUs; bare CPUs only where nothing else is known."""
    bases = [b for b in view.squeue_only() if b not in skip][:sched_channel.READ_BATCH]
    if not bases:
        return
    try:
        reqs = await sched_channel._read_requests(app, bases)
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
    if wait_s > 0 and (held := await sched_channel._login_free(app, wait_s)) is not None:
        return False, [], _busy_words(held, wait_s)
    led = _ledger(app)
    sched = scheduler_of(app)
    envs = led.envelopes(facility=facility_key(app))
    ledgered = led.jobs(envelope_ids=[e["id"] for e in envs])
    try:
        _link_block(app, led, ledgered)   # its block is in a budget from its yes on, whether a tick has read it or not
    except (LedgerError, sqlite3.Error):
        pass   # a question needs no write: counted twice in it, the block is overstated, never left out
    # (an ended envelope's block is no new envelope's to leave out, unless the session's block budget still holds it)
    known = (({_base(j["native_id"]) for j in ledgered if j.get("native_id")}
              - set(_ended_blocks(ledgered, envs, sched_channel._now())))
             | _held_in_budget(ledgered, envs, app.session_token))
    cmd = adapter_for(sched).meter_cmd(sched_channel._now(), sched_channel._now())
    try:
        out = await sched_channel._login(app, cmd)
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
    read_at = sched_channel._now()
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
        view, known, set(), accounts=accts or None, rate_of=_held_rate_of(app), min_h=_min_hours_of(app),
        horizon_s=horizon_s, since=since)),
        set(exclude)), ""


def _held_words(held: list[dict[str, Any]]) -> str:
    return ", ".join(f"job {u['native_id']} ({u.get('name') or '?'}, {u.get('state')}, "
                     + (_block_words(u) or "not started by hpc-bridge")
                     + f": {fig_up(float(u.get('charged') or 0) + float(u.get('committed') or 0))})" for u in held)


# ---- the envelope a call proposes, or opens on the user's yes (submit_job and open_campaign share it) ---------------

def proposal_deadline(proposals: dict[tuple, dict[str, Any]], key: tuple, walltime_s: float, hours: float) -> float:
    """A proposal is STABLE (round 3): its absolute deadline is reused by the yes and every re-proposal while the work
    still fits before it, so a job of the user's with no time limit, held to it, does not grow with the think-time."""
    prop, now = proposals.get(key), sched_channel._now()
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
    now = sched_channel._now()
    prop = proposals.get(key)
    accounts = req.accounts or ([account] if account else [])
    unreadable = ceiling_unreadable(app)
    signin: str | None = None
    if readable and unreadable is None:
        try:
            read, rows, unread = await _held_now(app, accounts or [account or ""], list(exclude or []),
                                                 deadline - now, wait_s=sched_channel.LOGIN_BUSY_WAIT_S)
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
                         approved_by=app.session_token, owner=ledger_session.owner_of(app),
                         endpoint_id=app.state.endpoint_id,
                         max_jobs=req.max_jobs, max_nodes_per_block=req.max_nodes_per_block,
                         accounts=p.info.accounts, partitions=req.partitions, at_deadline=req.at_deadline,
                         site_backstop=req.site_backstop, ceiling=ceiling(app), ceiling_unit=ceiling_unit(app),
                         max_concurrent_blocks=req.max_concurrent_blocks)
    except EnvelopeCeiling as exc:
        return None, _ceiling_refusal(app, exc.ceiling, exc.open_caps, p.cap, unit, exc.clash)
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
    t = await tick(app, envelope_ids=[e["id"]], wait_s=sched_channel.LOGIN_BUSY_WAIT_S)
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
    the meter reads (`ticked`: a compute block's reservation once its job is linked, never a swarm's, which holds its
    worst case whatever is read), and the jobs hpc-bridge did not start that it counted. What a campaign's blocks free
    goes back to its reservation: while it is open they make no room. When even that does not fit, no reading can make
    room: the refusal is the envelope's (envelope_exhausted, #368)."""
    held = 0.0
    blocks: dict[str, float] = {}   # …and what each campaign's hold of it at that least
    rows = led.jobs(envelope_id=e["id"])
    for j in rows:
        if j.get("source") == "campaign":
            continue
        # a live job, or one that ended and waits for a reading (`_end_unlisted`): a reading may free its hold (r2, R2)
        least = (float(j.get("charged") or 0.0) if (j.get("state") in JOB_LIVE or j.get("state") == "ended")
                 and j.get("native_id") and ticked(j) else job_hold(j))
        held += least
        if j.get("campaign_job"):
            blocks[j["campaign_job"]] = blocks.get(j["campaign_job"], 0.0) + least
    held += sum(job_hold({**j, "blocks_held": blocks.get(j["id"], 0.0)}) for j in rows if j.get("source") == "campaign")
    un = json.loads(e.get("unledgered") or "[]")
    held += sum(float(u.get("charged") or 0.0) for u in _counted(un, str(e.get("unit") or UNIT)))
    return math.isfinite(held) and held + float(need) <= float(e["cap"]) + 1e-9


def wait_words(e: dict[str, Any], why: str, *, call: str, done: str, tail: str = "") -> str:
    """The words of a transient `busy`: nothing done and nothing refused, `why`, the yes kept on open envelope `e` —
    never a new spend question (review 2026-12, E1)."""
    return (f"Not {done} yet, and not refused: {why}. Envelope {e['id']} stays open with the user's yes on it: call "
            f"{call} again with the same arguments in about {sched_channel.LOGIN_BUSY_WAIT_S:.0f} s — no new yes is "
            f"needed unless that answer asks for one.{tail}")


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
    now = sched_channel._now()
    for j in rows:
        if j.get("state") in JOB_LIVE and j.get("native_id") and _base(j["native_id"]) not in listed:
            upd: dict[str, Any] = {"state": "ended", "sched_state": "ENDED", "meter_source": "unlisted",
                                   "ended_at": now, "exit_code": None, "reason": UNLISTED_REASON}
            if (j.get("meter_source") or "none") == "none":   # never read: its hold was its worst case — kept
                charged = float(j.get("charged") or 0.0)
                upd["committed"] = max(0.0, float(j.get("worst_case") or 0.0) - charged)
            led.update_job(j["id"], **upd)
            j.update(upd)


# ---- the compute block, admitted against the session's budget --------------------------------------------------------
# Every billed compute block is a reservation (`pool_block`) in an envelope of its session, on an SSH endpoint and on a
# facility endpoint alike (the one spend system, step 4; vault `Planned/One spend system.md`). Its yes is one block's,
# as ever; what it does to the budget (`BlockBudget`):
# - none of the session's is open for the facility and account: it opens one, at this block's worst case (D1);
# - one is open and has room: the block is reserved in it;
# - one is open and has not: it raises the cap by this block's worst case, in the transaction that reserves it (the
#   user's D2) — never a campaign's yes, which raises nothing.
# HPC_BRIDGE_ENVELOPE_MAX bounds all three in that transaction. A budget a block's yes opened is marked (`opened_for`
# "block"): it holds the session's compute blocks and nothing else. No job, campaign or hand submit is admitted in it —
# its cap is what the blocks' yeses added, so there is never room in it for anything else, and one of those would be
# refused by a budget its user never opened for it — and it counts no job hpc-bridge did not start.

BLOCK_BINDS = ("This budget holds this session's compute blocks here: each block's yes adds that block's worst case, "
               "and what a block bills counts in it. Nothing else is started in it.")


def is_block_budget(e: Mapping[str, Any]) -> bool:
    """Is envelope `e` the budget a compute block's yes opened (the session's compute blocks', nothing else's)?"""
    return e.get("opened_for") == "block"


@dataclass(frozen=True)
class BlockBudget:
    """What a compute block's yes does to its session's budget (`block_budget`): the envelope it is reserved in (None:
    the yes opens one), its price in that envelope's unit, how long it may run, what the envelope holds, and the unit
    its allocation counts in — how many of them one of the envelope's units is."""

    envelope: dict[str, Any] | None
    price: _Price
    wall: float
    held: float
    own: tuple[str, float]

    @property
    def raises(self) -> bool:
        """The envelope has no room for the block: the yes raises its cap by the block's worst case."""
        return self.envelope is not None and not self.held + self.price.worst <= float(self.envelope["cap"]) + 1e-9

    def said(self, amount: float) -> str:
        """`amount` of the envelope's unit, in the allocation's own: "0.53 GPU-hours"."""
        return f"{fig_up(amount * self.own[1])} {self.own[0]}"


def _block_price(app: AppCtx, uec: dict[str, Any]) -> tuple[_Price | None, float]:
    """A compute block of config `uec` priced for a budget of its own, and its walltime in seconds — no price where
    nothing bounds what it can bill (no walltime). In the ceiling's unit where HPC_BRIDGE_ENVELOPE_MAX is set, as it can
    hold only a figure in its own; else as the block's terms say it: billing units where the partition's charge weights
    are known, node-hours where they are not (a guess of the scheduler's default billing is never made for it)."""
    size, sh = block_size(app, uec)
    wall = float(block_wall_s(uec, size, wire_keys(app, uec)))
    if wall <= 0:
        return None, 0.0
    counts = (ceiling_unit(app) if ceiling(app) is not None else
              UNIT if sh is not None and sh.billing else NODE_HOURS)
    rate, unit = float(size.nodes), NODE_HOURS
    got = resources.rate_of(size, sh, scheduler_of(app))
    if counts == UNIT and got is not None:
        rate, unit = got[0], got[1]
    min_h = resources.min_hours(sh, got[0] if got is not None and got[1] == UNIT else None)
    return _Price(size, rate, unit, min_h, rate * resources.billed_hours(wall, min_h)), wall


def _block_envelopes(app: AppCtx, account: str | None, agent_id: str) -> list[dict[str, Any]]:
    """This session's admitting envelopes for `account` here that a block can be reserved in, their deadlines ahead: the
    one approved for its jobs or campaigns first (it binds what that conversation starts), then its compute blocks' own.
    Never another session's, nor a swarm's: a relayed yes adds nothing to what a swarm's user signed. Nor, of the first
    kind, one another conversation's yes approved (`covers`, as for a job or a campaign): `agent_id`'s yes to a block
    would add to a budget its user never saw. (A block budget is every conversation's: each block in it has its own
    yes.)"""
    mine = [e for e in _ledger(app).envelopes(facility=facility_key(app), states=ENVELOPE_ADMITTING)
            if e.get("approved_by") == app.session_token and _account_ok(e, account)
            and float(e["deadline"]) > sched_channel._now() and (is_block_budget(e) or covers(e, agent_id))]
    return sorted(mine, key=is_block_budget)


def _general_envelope(app: AppCtx, uec: dict[str, Any], agent_id: str) -> dict[str, Any] | None:
    """The envelope approved for the session's jobs or campaigns that a block of config `uec` would be reserved in, or
    None. (Its blocks' own budget is not one.)"""
    return next((e for e in _block_envelopes(app, uec.get("account"), agent_id) if not is_block_budget(e)), None)


def _unbounded(app: AppCtx, general: dict[str, Any] | None) -> str | None:
    """Why a yes to a block that nothing bounds (`block_budget`: None) starts nothing, beside the envelope `general` of
    this session's jobs or campaigns: said by that answer (`block_admission`) and by the question before it
    (`budget_words`). None: Globus Compute starts it, with no row."""
    if general is not None:
        return (f"envelope {general['id']} is open, and this block's cost cannot be bounded (its partition's node size "
                "or the walltime is not known), so it cannot be admitted against the envelope: name cores=/nodes= and "
                "walltime=.")
    by = (f"{ceiling_name(app)} is set" if ceiling(app) is not None else
          "hpc-bridge counts each of its jobs in its ledger before it submits it" if serves(app) else None)
    return by and f"{by}, and nothing bounds what this block could bill (its walltime is not known): name walltime=."


def _ceiling_unheld(app: AppCtx, exc: LedgerError) -> str:
    return f"{ceiling_name(app)} is set, and the ledger that holds it cannot be used ({exc})."


def block_budget(app: AppCtx, uec: dict[str, Any], agent_id: str) -> BlockBudget | None:
    """What a yes of `agent_id`'s conversation to a compute block of config `uec` does to this session's budget here —
    read from the ledger alone, for the spend question as for its admission — or None: nothing bounds what the block can
    bill. Raises LedgerError (no ledger can be opened here) and CeilingUnreadable."""
    envs = _block_envelopes(app, uec.get("account"), agent_id)
    sh = resources.shape_of(facility_meta(app).partitions, uec.get("partition"))
    p, wall = _block_price(app, uec)
    e: dict[str, Any] | None = None
    if envs and not is_block_budget(envs[0]):
        e, p = envs[0], _priced(app, uec, wall)
    elif p is not None:
        unit = p.unit
        e = next((x for x in envs if str(x["unit"]) == unit), None)
    if p is None:
        return None
    return BlockBudget(e, p, wall, _ledger(app).envelope_held(e["id"]) if e is not None else 0.0,
                       own_unit(app, p.unit, sh))


def budget_words(app: AppCtx, uec: dict[str, Any], agent_id: str) -> tuple[EnvelopeInfo | None, str]:
    """What a spend question to `agent_id`'s conversation says of the session's budget: the envelope as it stands, its
    deadline the one the yes gives it — or, `proposed`, the one the yes would open — and one clause. No envelope where
    the block can have none (`block_budget`) or the ledger cannot be read: the question's terms then stand on their
    own, or, where such a block does not start (`_unbounded`, `_cannot_count`, a ceiling), the clause says that the yes
    would start nothing and why, in the words of the answer to it (`block_admission`)."""
    try:
        if (why := ceiling_unreadable(app)) is not None:
            return None, f" A yes would be refused: {why}."
        retire_block_budgets(app)
        b = block_budget(app, uec, agent_id)
        general = _general_envelope(app, uec, agent_id)
    except LedgerError as exc:
        if ceiling(app) is not None:
            return None, f" A yes would be refused: {_ceiling_unheld(app, exc)}"
        return None, f" A yes would start nothing: {_cannot_count(exc)}." if serves(app) else ""
    if b is None:
        if (no := _unbounded(app, general)) is None:
            return None, ""
        refused = ceiling(app) is not None and general is None
        return None, f" A yes would {'be refused' if refused else 'start nothing'}: {no}"
    worst = b.said(b.price.worst)
    e, account = b.envelope, uec.get("account")
    if e is not None and not math.isfinite(b.held):
        return envelope_info(app, e), f" A yes would be refused: {unreadable_hold(e)}"
    if e is None:
        info = EnvelopeInfo(envelope_id="env-" + "0" * 12, state="proposed", facility=facility_key(app),
                            account=account, unit=b.price.unit, cap=_up(b.price.worst), remaining=_up(b.price.worst),
                            accounts=[account] if account else [], binds=BLOCK_BINDS,
                            deadline=iso_utc(_block_deadline(b.wall)) or "")
        words = f" The user's yes opens this session's budget here at {worst}, this block's worst case."
    else:
        info = envelope_info(app, e)
        until = _block_deadline(b.wall)
        if is_block_budget(e):   # as `_reserve_block` leaves it
            info.deadline = iso_utc(max(float(e["deadline"]), until)) or ""
        if b.raises:
            words = (f" The user's yes adds up to {worst} to this session's budget here, now {b.said(float(e['cap']))} "
                     f"({b.said(info.spent)} of it spent).")
        else:
            words = (f" It counts in this session's budget here, which has room for it: up to {worst} of the "
                     f"{fig_down(info.remaining * b.own[1])} {b.own[0]} left.")
        if not is_block_budget(e) and until > float(e["deadline"]):
            words += (f" The block may run past that budget's deadline, which stays as it is: its own is "
                      f"{iso_utc(until)}.")
    accounts = envelope_accounts(e) if e is not None else [account or ""]   # all the yes is held to
    except_id = str(e["id"]) if e is not None else None
    if _over_ceiling(app, accounts, b.price.unit, b.held + b.price.worst, except_id=except_id) is not None:
        top, open_, clash = _ceiling_room(app, accounts, b.price.unit, except_id=except_id)
        over_words = _block_over(app, b, float(top or 0.0), open_, clash)
        words += (f" It may be refused: {over_words} The yes first reads what an ended block here really billed."
                  if clash is None and _to_read_first(app, b, account) else
                  f" It would be refused as it stands: {over_words}")
    return in_own_unit(info, b.own), words


def in_own_unit(info: EnvelopeInfo, own: tuple[str, float]) -> EnvelopeInfo:
    """Envelope `info` as a block's answer states it: in the unit its allocation counts in (`own`: that unit, and how
    many of them one of the envelope's is), the one the block's terms and session_spend speak in (the user's D3: one
    unit per answer). status("env-…") states it in its own."""
    unit, per = own
    if unit == info.unit or not math.isfinite(per):
        return info
    out = info.model_copy(deep=True)
    out.unit = unit
    for name, off in (("cap", _up), ("spent", _up), ("committed", _up), ("spent_clock", _up),
                      ("spent_worst_case", _up)):
        setattr(out, name, off(getattr(info, name) * per))
    out.remaining = _down(info.remaining * per)
    for j in out.jobs:
        j.unit = unit
        j.charged, j.committed, j.worst_case = _up(j.charged * per), _up(j.committed * per), _up(j.worst_case * per)
        j.billed = _up(j.billed * per) if j.billed is not None else None
    return out


def block_envelope(app: AppCtx, reservation: str | None) -> EnvelopeInfo | None:
    """The envelope a compute block is reserved in, as the block's answer states it (`in_own_unit`), or None."""
    if reservation is None:
        return None
    try:
        led = _ledger(app)
        row = led.job(reservation)
        e = led.envelope(str(row["envelope_id"])) if row is not None else None
        if row is None or e is None:
            return None
        info = envelope_info(app, e)
    except LedgerError:
        return None
    return in_own_unit(info, (str(row["own_unit"]), float(row["own_rate"]))) if row.get("own_rate") else info


def _block_deadline(wall: float) -> float:
    """The deadline of a block confirmed now, and so of its budget at least: its walltime, after a job envelope's
    default time to wait in the queue."""
    return sched_channel._now() + DEFAULT_DEADLINE_H * 3600 + wall


def _block_over(app: AppCtx, b: BlockBudget, top: float, open_: float, clash: str | None) -> str:
    """Why the operator's ceiling has no room for the block, in the ceiling's own unit, and what would."""
    head = (f"the operator's ceiling {ceiling_name(app)} is {fig(top)} {ceiling_unit(app)} on this facility and "
            "account")
    if clash is not None:
        return f"{head}, and {clash}."
    if not math.isfinite(open_):
        return f"{head}, and a budget open there holds an amount that cannot be read as a figure."
    left = max(0.0, top - open_ - b.held)
    return (f"{head}; {fig_up(open_ + b.held)} is held already, so {fig_down(left)} is left, and this block needs up "
            f"to {fig_up(b.price.worst)}. A shorter or smaller block may fit, or this one once what is held has ended."
            + (" An earlier session's block here holds some of it: stop_endpoint releases that block."
               if serves(app) and _earlier_block_held(app) else ""))


def _earlier_block_held(app: AppCtx) -> bool:
    """Does a compute block of a server that is gone still hold budget on this facility?"""
    led = _ledger(app)
    return any(j.get("source") == "pool_block"
               for e in led.envelopes(facility=facility_key(app), states=(*ENVELOPE_ADMITTING, "draining"))
               if not is_ours(app, e.get("approved_by")) and not _owner_alive(app, e)
               for j in led.jobs(envelope_id=e["id"], states=JOB_LIVE))


def _block_refused(app: AppCtx, reason: str, notice: str) -> EndpointStatus:
    """A block a yes cannot start as it stands: nothing reserved or started."""
    return EndpointStatus(status="refused", reason=reason, block_state="cold", endpoint_id=app.state.endpoint_id,
                          notice=f"Refused: {notice} Nothing was started.")


def _uncounted(app: AppCtx, shape: str, uec: dict[str, Any], exc: LedgerError) -> EndpointStatus | None:
    """A yes to a block on `uec` that the ledger cannot count now. Where hpc-bridge submits the block's job itself
    (`serves`), nothing is submitted, and a block that is up stays: this session's, and one an earlier server left here,
    which the user is asked about again. Behind Globus Compute the block starts all the same (None): its hours are the
    in-memory clock's."""
    if not serves(app):
        return None
    why = f"The block's job was not submitted: {_cannot_count(exc)}. Nothing was started."
    rt = app.shapes.get(shape)
    if rt is not None and rt.spend_confirmed:   # (a `down` would read as that block's end)
        why += " The block confirmed before goes on as it is."
        return EndpointStatus(status="refused", reason="ledger_unreadable", block_state="cold",
                              endpoint_id=app.state.endpoint_id, notice=why)
    if here := earlier.name_blocks(app, uec):
        return EndpointStatus(status="needs_confirmation", reason="ledger_unreadable", block_state="cold",
                              endpoint_id=app.state.endpoint_id, notice=f"{why} {here.rstrip()}")
    return EndpointStatus(status="down", reason="ledger_unreadable", block_state="cold",
                          endpoint_id=app.state.endpoint_id, notice=why)


def _cannot_count(exc: LedgerError) -> str:
    return (f"hpc-bridge counts each of its jobs in its ledger before it submits it, and the ledger cannot be used now "
            f"({str(exc).rstrip('.')})")


def _changed_block(app: AppCtx, exc: EndpointChanged) -> EndpointStatus:
    """A block's admission whose reading met a changed endpoint: nothing reserved or started. On the same facility (a
    rebuild or repair) the same call again is the same request; on another — the yes this call carried was for the
    facility it started on — the facility bound now gets a fresh proposal first: its terms, stated to the agent before
    a yes of theirs counts there (bring_up._ensure_endpoint_up, `AppCtx.ask_again_on`; review rounds 2–3, item 5)."""
    if exc.same_facility:
        again = " Call ensure_endpoint_up again with the same arguments."
    else:
        again = (" Ask the user about the block of the facility bound now before any yes: ensure_endpoint_up without "
                 "confirm_spend states its terms.")
    return EndpointStatus(status="needs_confirmation", reason="endpoint_changed", block_state="cold",
                          endpoint_id=app.state.endpoint_id, notice=f"Nothing was started: {exc}.{again}")


def retire_block_budgets(app: AppCtx) -> None:
    """The block budgets here that admit nothing more, drained: one whose server is gone (its session cannot confirm
    another block in it), one whose client left this server and whose blocks are over or let go of (until then the
    other clients work on them), or one whose deadline has passed. What its blocks may still bill is held until a
    reading settles it, or until no block of it can still run (`released_by`: a walltime and the grace from now, or from
    its stop; a job of hpc-bridge's own only once the scheduler no longer lists it), and then it is closed — so a budget
    nobody is left to close never holds the ceiling for good. What a gone server never came to submit is given back at
    once. On a facility endpoint an envelope of campaigns past its deadline is drained here too, and a block let go of
    in one ended at that bound: no tick reads that scheduler, and the tick is what does both elsewhere."""
    led, now = _ledger(app), sched_channel._now()
    metered = facility_caps(app).can_meter_scheduler
    for e in led.envelopes(facility=facility_key(app), states=(*ENVELOPE_ADMITTING, "draining")):
        if not is_block_budget(e):
            if not metered:
                if float(e["deadline"]) <= now and e["state"] != "draining":
                    led.update_envelope(e["id"], state="draining", close_reason="its deadline passed")
                end_ran_out(led, [j for j in led.jobs(envelope_id=e["id"]) if j.get("released_at") is not None], now)
                close_settled(led, {str(e["id"])}, now)
            continue
        # (a client's that left too: its block is this server's, and may be in use by the others)
        mine = is_ours(app, e.get("approved_by"))
        live = [j for j in led.jobs(envelope_id=e["id"]) if j.get("state") in JOB_LIVE]
        if e["state"] != "draining":
            over = e.get("approved_by") in app.left_tokens and all(j.get("released_at") is not None for j in live)
            if float(e["deadline"]) > now and not over and (mine or _owner_alive(app, e)):
                continue
            led.update_envelope(e["id"], state="draining", close_reason="its client left" if over else
                                "its deadline passed" if mine else "its server is gone")
        for j in live if not mine and not _owner_alive(app, e) else ():
            if not j.get("script_path") and _never_submitted(led, j, str(j.get("endpoint_id") or e.get("endpoint_id"))):
                led.drop_reservation(j["id"], reason="its hpc-bridge session ended before its job was submitted")
            elif j.get("released_at") is None:
                led.update_job(j["id"], released_at=now)
        end_ran_out(led, led.jobs(envelope_id=e["id"], states=JOB_LIVE), now)
        close_settled(led, {str(e["id"])}, now)


async def block_admission(app: AppCtx, shape: str, *, partition: str | None, account: str | None = None,
                          sizing: dict[str, Any] | None = None, walltime: str | None = None,
                          agent_id: str = "") -> EndpointStatus | None:
    """A compute block this call's yes confirms, reserved in its session's budget at its worst case (`block_budget`:
    the one `agent_id`'s conversation may add to) —
    the size THIS call confirms (its nodes, cores, partition, account: review B1), for its walltime (the one this call
    names, else the block's), never below the queue's minimum charge. None: reserved (`AppCtx.block_reserved`, which the
    bring-up hands to the block: warmth._provision), or nothing to reserve — a block already confirmed on these very
    terms, a free shape, or a block of Globus Compute's that has no row: its walltime is not known (`_unbounded`), or no
    ledger can be opened here (`_uncounted`); its hours are then the in-memory clock's (spend_view). Otherwise the
    answer: why nothing was started."""
    from . import warmth

    if shape != "compute":
        return None
    rt = app.shapes.get(shape)
    now = rt.user_endpoint_config if rt is not None else warmth._seed_uec(app, shape)
    uec = with_terms(app, now, partition=partition, account=account, walltime=walltime, sizing=sizing or {})
    if not uec.get("compute") or not shapes.billable(uec):
        return None
    if rt is not None and rt.spend_confirmed and terms_key(app, uec) == terms_key(app, now):
        return None
    if (why := ceiling_unreadable(app)) is not None:
        return _block_refused(app, "envelope_ceiling", f"{why}.")
    capped = ceiling(app) is not None
    _drop_owed(app)
    try:
        retire_block_budgets(app)
        b = block_budget(app, uec, agent_id)
        general = _general_envelope(app, uec, agent_id)
    except LedgerError as exc:
        return (_block_refused(app, "envelope_ceiling", _ceiling_unheld(app, exc)) if capped
                else _uncounted(app, shape, uec, exc))
    if b is None:
        if (no := _unbounded(app, general)) is None:
            return None
        if capped and general is None:
            return _block_refused(app, "envelope_ceiling", no)
        return EndpointStatus(status="needs_confirmation", block_state="cold", endpoint_id=app.state.endpoint_id,
                              notice=f"Nothing was started: {no}")
    out = await _admit_block(app, shape, uec, b)
    if (out is not None and out.reason not in ("endpoint_changed", CALL_IN_FLIGHT) and b.envelope is not None
            and float(b.envelope["deadline"]) <= sched_channel._now()):
        # its deadline passed while it was read: the same yes, in an envelope that still admits or one of its own
        return await block_admission(app, shape, partition=partition, account=account, sizing=sizing,
                                     walltime=walltime, agent_id=agent_id)
    if (out is not None and out.reason == "envelope_ceiling" and app.turns.free(shape)
            and rt is not None and rt.block.reservation is not None   # (it holds what the ceiling lacks)
            and withdraw_unasked(app, shape, "its bring-up failed, and the user chose other terms")
            and (b := block_budget(app, uec, agent_id)) is not None
            and (out := await _admit_block(app, shape, uec, b)) is not None):
        out.notice = (f"{out.notice} The user's yes to the block whose bring-up failed is given up too: ask them again "
                      "before starting that one.")
    return out


def withdraw_unasked(app: AppCtx, shape: str, why: str) -> bool:
    """The user's yes went to a block whose bring-up failed before anything was sent: that yes is given up, and what it
    held with it, if a ledger holds it (its terms are asked about again). Done where they choose other terms the
    operator's ceiling has no room for beside it, and at a stop or teardown that finds no endpoint. False: there is no
    such block. Never raises. Nobody else may be at the shape: the caller has its turn, or saw it free with no await
    since (`turns.Turns.free`)."""
    from . import cost, warmth

    rt = app.shapes.get(shape)
    if rt is None or not rt.spend_confirmed or not warmth.never_asked(rt):
        return False
    rt.spend_confirmed = False
    if (rid := rt.block.reservation) is not None:
        cost.unstart_clock(rt, app, rid)
        drop_block_reservation(app, rid, why)
    return True


@binds_call_endpoint(lambda exc, app, *_a, **_kw: _changed_block(app, exc), tool="ensure_endpoint_up",
                     waiting=lambda exc, app, *_a, **_kw: EndpointStatus(
                         status="busy", reason=CALL_IN_FLIGHT, block_state="cold", endpoint_id=app.state.endpoint_id,
                         notice=f"Nothing was started: {exc}."))   # (block_state: the server's, server._asked)
async def _admit_block(app: AppCtx, shape: str, uec: dict[str, Any], b: BlockBudget) -> EndpointStatus | None:
    """`block_admission` past its early answers (a warm block's poll among them): the envelope's reading where one is
    needed, then the block's reservation — bound to the endpoint it started on, and a call in flight for the re-bind
    guard. A budget of a job's or a campaign's is read first, as every admission in it is; the blocks' own only where a
    reading may free some room (`_to_read_first`)."""
    e, p = b.envelope, b.price
    first = _to_read_first(app, b, uec.get("account"))
    general = e is not None and not is_block_budget(e)
    if first or general:
        own = [str(e["id"])] if e is not None else []
        t = await tick(app, envelope_ids=[*own, *(i for i in first if i not in own)],
                       within_s=None if general else READ_SOON_S)
        if t.rebound:   # nothing reserved for an endpoint no longer bound
            return _changed_block(app, call_changed(app) or EndpointChanged(app, None))
        if e is not None:
            e = _ledger(app).envelope(e["id"]) or e
    if e is not None and (why := unit_refusal(e, p.unit, call=None)) is not None:   # a yes cannot fix it: never asked
        return _block_refused(app, "envelope_unit", f"this block: {why}.{'' if is_block_budget(e) else close_words(e)}")
    if app.client not in app.clients:   # it left while its batch's loop asked for this block (`Queue.next_block`)
        return _block_refused(app, "client_left", "the client whose user said yes to this block has left.")
    try:
        rid = _reserve_block(app, e, uec, b)
    except CeilingUnreadable as exc:
        return _block_refused(app, "envelope_ceiling", f"{exc}.")
    except EnvelopeCeiling as exc:
        rt = app.shapes.get(shape)
        if rt is not None and rt.spend_confirmed and (
                terms_key(app, rt.user_endpoint_config) == terms_key(app, uec)):
            return None   # another call's yes to this very block was recorded meanwhile: it is reserved already
        if _being_confirmed(app):
            return EndpointStatus(status="busy", reason=CALL_IN_FLIGHT, block_state="cold",
                                  endpoint_id=app.state.endpoint_id,
                                  notice="Nothing was started: another call is confirming a compute block here now. "
                                         "Call ensure_endpoint_up again to see that block.")
        held = replace(b, held=_ledger(app).envelope_held(e["id"]) if e is not None else 0.0)
        return _block_refused(app, "envelope_ceiling", _block_over(app, held, exc.ceiling, exc.open_caps, exc.clash))
    except EnvelopeExhausted:   # (its cap is raised for a block: only a hold the ledger cannot read as a figure)
        assert e is not None
        return EndpointStatus(status="needs_confirmation", block_state="cold", endpoint_id=app.state.endpoint_id,
                              notice=f"This block is not admitted: {unreadable_hold(e)} Nothing was started.")
    except EnvelopeLimit as exc:
        assert e is not None
        allowed = " and ".join(_allowed_blocks(e, uec, p.size))
        how = (f": ask the user for {allowed}. Nothing was started." if allowed else   # max_jobs: none for a block
               f", and waiting does not help. Nothing was started.{close_words(e)}")
        return EndpointStatus(status="needs_confirmation", reason="envelope_limit", block_state="cold",
                              endpoint_id=app.state.endpoint_id,
                              notice=(f"Envelope {e['id']}, which binds everything hpc-bridge starts, does not admit "
                                      f"this block: {exc}. A block's confirmation cannot change the envelope's "
                                      f"limits{how}"))
    except EnvelopeError as exc:   # closed meanwhile (or past its deadline: `block_admission` chooses again)
        assert e is not None
        now_e = _ledger(app).envelope(e["id"]) or e
        how = (close_words(now_e) if now_e.get("state") in ENVELOPE_ADMITTING else   # its cap is no finite number
               " It admits nothing more, so this block is not admitted against it: the same call again starts it in a "
               "budget of its own, on its own confirmation — ask the user whether to.")
        return EndpointStatus(status="needs_confirmation", reason="envelope_limit", block_state="cold",
                              endpoint_id=app.state.endpoint_id,
                              notice=f"Envelope {e['id']} does not admit this block: {exc}. Nothing was started.{how}")
    except LedgerError as exc:   # it cannot be written now
        return (_block_refused(app, "envelope_ceiling", f"{ceiling_name(app)} is set, and the ledger that holds it "
                               "cannot be written now.") if ceiling(app) is not None else
                _uncounted(app, shape, uec, exc))
    app.block_reserved[shape] = rid   # handed to the block this confirmation stands for (bring_up._ensure_up_once)
    app.block_confirming.add(rid)
    return None


def _being_confirmed(app: AppCtx) -> bool:
    """Has another call of this session reserved a compute block here that it has not yet asked for (the block takes its
    reservation where the yes is recorded: warmth._provision)? Known from the calls themselves, never from the rows: one
    an earlier server left would say so for ever (Stage 8's second review)."""
    return any(rid not in app.block_clocks for rid in app.block_confirming)


def awaits_reading(j: dict[str, Any]) -> bool:
    """Is ledger row `j` a compute block that was let go of, or that the scheduler lists no more, or whose walltime ran
    out since a reading, and whose bill the accounting has yet to give? It holds its worst case until a reading does."""
    if j.get("source") != "pool_block" or not j.get("native_id"):
        return False
    return (j.get("released_at") is not None if j.get("state") in JOB_LIVE else
            j.get("meter_source") in ("unlisted", RAN_OUT))


def _to_read_first(app: AppCtx, b: BlockBudget, account: str | None) -> list[str]:
    """The budgets with a block in them that `awaits_reading`, which a yes to a block reads before it reserves: the room
    that frees may be the cap's or the operator's ceiling's. Its own budget; and where the ceiling has no room as it
    stands, those that this server's and a gone server's blocks on this route were counted in, for nobody else reads
    them."""
    led, e = _ledger(app), b.envelope
    left: list[dict[str, Any]] = [e] if e is not None else []
    if serves(app) and _over_ceiling(app, envelope_accounts(e) if e is not None else [account or ""], b.price.unit,
                                     b.held + b.price.worst, except_id=str(e["id"]) if e is not None else None):
        left += [x for x in led.envelopes(facility=facility_key(app), states=(*ENVELOPE_ADMITTING, "draining"))
                 if is_block_budget(x) and (e is None or x["id"] != e["id"])
                 and (is_ours(app, x.get("approved_by")) or not _owner_alive(app, x))]
    return [str(x["id"]) for x in left if any(map(awaits_reading, led.jobs(envelope_id=x["id"])))]


def _reserve_block(app: AppCtx, e: dict[str, Any] | None, uec: dict[str, Any], b: BlockBudget) -> str:
    """The block's reservation in envelope `e` — raised by its worst case where it has no room (the user's D2) — or in
    the one its yes opens here (D1). Its deadline counts from this yes, whenever the budget was opened: a budget of
    compute blocks alone is extended to it (`Ledger.reserve_job`). The ceiling is held in the ledger's own transactions,
    another server's budgets counted; one just opened that it then refuses is closed again."""
    led, p, account = _ledger(app), b.price, uec.get("account")
    rid, top, top_unit = _new_id("job"), ceiling(app), ceiling_unit(app)
    opened, deadline = e is None, _block_deadline(b.wall)
    if e is None:
        eid = _new_id("env")
        led.add_envelope(eid, facility=facility_key(app), account=account, unit=p.unit, cap=p.worst, deadline=deadline,
                         approved_by=app.session_token, owner=ledger_session.owner_of(app),
                         endpoint_id=app.state.endpoint_id,
                         accounts=[account] if account else None, ceiling=top, ceiling_unit=top_unit,
                         opened_for="block")
    else:
        eid = str(e["id"])
    fields = own_columns(app, p.unit, uec.get("partition"))
    if opened:
        fields["cap_added"] = p.worst
    try:
        led.reserve_job(eid, rid, session=app.session_token, worst_case=p.worst, nodes=p.size.nodes, account=account,
                        partition=uec.get("partition"), source="pool_block", walltime_s=b.wall, rate=p.rate,
                        min_charge_h=p.min_h, deadline=deadline, raise_cap=True, ceiling=top, ceiling_unit=top_unit,
                        **fields)
    except LedgerError:
        if opened:
            led.update_envelope(eid, state="closed", closed_at=sched_channel._now(),
                                close_reason="its block was not admitted")
        raise
    return rid


def close_admission(app: AppCtx, *, newer: str | None = None) -> None:
    """After any stop nothing more is admitted: this facility's admitting envelopes close (draining while anything of
    theirs can still bill). A block of this session's is settled by its own clock and the meter, once the stop has let
    go of it (spend_view.write_clocks): its row stands until then. `newer`: the reservation of a block confirmed since
    the stop let go of its own, whose budget is left as it is. Inside a bound call whose endpoint is no longer the
    session's, nothing: the facility bound now is not the one the stop was for (review round 3)."""
    if call_changed(app) is not None:
        return
    _drop_owed(app)
    led, now = _ledger(app), sched_channel._now()
    asking = app.block_confirming - set(app.block_clocks)   # a yes on its way to its block: none a stop can have ended
    if newer is not None:
        asking.add(newer)
    try:
        for e in led.envelopes(facility=facility_key(app), states=(*ENVELOPE_ADMITTING, "draining")):
            if is_block_budget(e) and not is_ours(app, e.get("approved_by")) and _owner_alive(app, e):
                continue   # another live server's own blocks: it settles them
            rows = led.jobs(envelope_id=e["id"])
            if is_block_budget(e) and any(j["id"] in asking for j in rows):
                continue   # that yes's own budget: its block's next stop closes it
            for j in rows:
                if (j.get("source") != "pool_block" or j.get("state") not in JOB_LIVE or j["id"] in asking
                        or j["id"] in app.block_clocks or j.get("released_at") is not None):
                    continue
                # settled by the accounting where its job is linked (step 2 of the one spend system), else once the stop
                # has seen every block here gone (`end_gone_blocks`) — at the latest a walltime and the grace past this
                # stop, read or not (`released_by`)
                led.update_job(j["id"], released_at=now)
            # whatever can still bill keeps it draining until a reading, or its clock, settles it (`keeps_open`)
            if not any(keeps_open(j) for j in led.jobs(envelope_id=e["id"])):
                led.update_envelope(e["id"], state="closed", closed_at=now, close_reason="stop_endpoint")
            elif e["state"] in ENVELOPE_ADMITTING:
                led.update_envelope(e["id"], state="draining", close_reason="stop_endpoint")
    except LedgerBusy:
        raise   # never a skipped close: a stop that did not close admission is not done, and says so (PR #416 R1)
    except LedgerError:
        pass


def ended_unsent(app: AppCtx, rt: ShapeRuntime) -> bool:
    """Did a stop end the yes to this block before its job was submitted? The block's budget admits nothing more then,
    and the submit, which asks the ledger the same (`Ledger.move_job`, `while_admitting`), is refused. Asked only of a
    node job: a closed budget does not hold back a block behind Globus Compute. False where the ledger cannot say."""
    rid = rt.block.reservation
    if rid is None or not serves(app):
        return False
    try:
        led = _ledger(app)
        j = led.job(rid)
        if j is None or j.get("state") != "reserved" or j.get("script_path"):   # (its script on it: the submit went)
            return False
        e = led.envelope(str(j["envelope_id"]))
    except (LedgerError, sqlite3.Error):
        return False
    return e is not None and e["state"] not in ENVELOPE_ADMITTING
