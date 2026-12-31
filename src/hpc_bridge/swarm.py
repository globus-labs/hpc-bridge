"""Swarms: the swarm's budget, opened only on the user's own confirmation (vault `Planned/Agent swarms.md` §5–§8, §13
"Phase 2" and "Phase 3").

What it is: a swarm is several agents of one harness working through one hpc-bridge server, each wanting its own nodes.
`open_swarm` states what the swarm may start, in the scheduler's own words (the job line, nodes, walltime, queue,
account) and its worst case, and opens only after the USER confirms those exact terms in their own terminal —
`hpc-bridge confirm <swarm_id>`, a fresh Globus sign-in in their browser (hpc_bridge.confirm). A yes the agent relays
(confirm_spend) never opens one: a harness can run tool calls with no prompt, so a tool call proves nothing about the
user. A swarm is one job the agents share, for a client that names its agents (hpc_bridge.agents): others are refused
at ask.
Collecting the user's confirmation submits the swarm's one job (hpc_bridge.swarm_sched), on the facility and endpoint
it was asked on, and nowhere else.
A swarm may be allowed to grow (`max_nodes`, `max_jobs` in the terms the user confirms): `open_swarm(add_nodes=…)`
then submits one more job inside that budget, with no further sign-in. And its coordinator may name one agent to manage
it for them (`delegate`; the agent claims the role with `lead`): the lead gives nodes out, adds and ends jobs of that
one swarm, and nothing else (`_role`: `swarm_lead`; `lead_refusal`).
While a swarm is open, every other agent of it is refused spend, and its coordinator's other billed paths are refused
too (`swarm_open`: the swarm's budget is the one the user confirmed). It ends at its deadline — its token's iat (the
user's sign-in) plus the terms' deadline_hours, queue wait included (by default the walltime plus QUEUE_ALLOWANCE_H;
the terms say past which wait the job gets less than its walltime) —, when its coordinator cancels it
(`cancel("swm-…")`) or the user closes it (`hpc-bridge close`), or when its confirmation no longer verifies; each ends
its job (swarm_sched.end_job).

Consent comes only from the Globus-signed id_token the user's sign-in returned, kept with the confirmation for the
swarm's life and deleted when it ends. Every time a swarm is taken to be open (opening it, collecting it again, asking
for it again) the token's signature, audience and issuer are verified (Globus's production Auth, pinned) and its own
claims are checked — identity, nonce, the token's iat; never the row's other columns or its state — and the terms are
hashed again against the digest the nonce binds. When Globus cannot be reached for that check nothing changes and the
answer says so. These are guard rails against a relayed or forged consent, not a boundary against an agent that holds
the user's own shell (D13).

The identity of a caller is hpc_bridge.agents' (roles go by its `name`). The swarm's rows are the ledger's (`swarm`,
`swarm_confirm`). Roles (`spend_refusal`): of the client that opened a swarm (`ClientCtx.swarms`) every agent but its
coordinator is a worker; of any client, in any process, an agent whose root is an open swarm's, or bound to one of its
handles, is a member — read from the ledger, so a restarted server enforces them too.
"""
from __future__ import annotations

import hashlib
import json
import math
import os
import re
import secrets
import shlex
import sqlite3
import sys
import time
from pathlib import Path
from typing import Any, assert_never

from . import governance, ledger_session, resources, sched_channel, sched_jobs
from .agents import MAIN_PREFIX, Agent
from .config import _parse_hhmmss
from .context import AppCtx, _no_facility_bound, facility_caps, facility_key, scheduler_of, view_of
from .ledger import SWARM_MAX_HOURS, Ledger, LedgerError
from .models import JobInfo, SwarmInfo, SwarmResult, SwarmTerms
from .notices.phrases import personal_route_pointer, unread_advice
from .sched_adapter import adapter_for

MAX_DEADLINE_H = SWARM_MAX_HOURS   # 47 h: inside the 48 h life of the exchange token minted at its submit
# The default deadline's room for a queue wait, past the walltime. The deadline counts from the user's sign-in, queue
# wait included (an absolute time in the terms they sign: never moved to the job's start); a default of the walltime
# alone left a job that waited 16 minutes 2.5 of its 20 (S2 of the Aurora scale scenarios, 2026-12-18). PBS gives no
# estimated start before a job is submitted, and a Slurm estimate would cost a login round trip per ask and move the
# terms with the queue, so the default does not read one.
QUEUE_ALLOWANCE_H = 2.0
DEAD_MAN_MINUTES = (15, 24 * 60)    # D19: from 15 minutes to 24 hours (a laptop asleep overnight)
SKEW_S = 300.0                     # how far Globus's clock (a token's iat) may differ from ours
GLOBUS_AUTH = "https://auth.globus.org"   # the only issuer a confirmation's token may come from (production Auth)
SWARM_ID = re.compile(r"^swm-[0-9a-f]{12}$")
_WALLTIME = re.compile(r"^\d{1,3}:\d{2}:\d{2}$")
BINDS = ("The swarm's budget binds what hpc-bridge starts for it: its jobs, up to the cap, the agents and the deadline "
         "above. It cannot bind a command an agent runs on its node (a qsub or sbatch of its own), and every agent "
         "acts as your one Globus identity: the roles keep honest agents in their lanes, they are not security.")
# …and of a swarm whose nodes are cut (`slices_per_node`): what the cut does not do
SHARED = ("The agents on one node are kept apart, but not walled off: each has CPUs, GPUs, a TMPDIR, ports, and "
          "metrics and services files of its own. They share the node's memory and /dev/shm: one that uses too much "
          "can get another's command killed (the node kills a command before hpc-bridge's own program: oom_score_adj "
          "+500).")
MOST_SLICES = 256   # the shares of a node that node telemetry can name (telemetry.SLICES_MAX)
LEAD_LABEL_MAX = 64   # characters of the coordinator's own name for its lead
LEAD_ID = re.compile(r"^lead-[0-9a-f]{12}$")


class SwarmRefusal(Exception):
    """open_swarm's terms cannot be held: `reason` (invalid) and the notice, which names the fix."""

    def __init__(self, reason: str, notice: str) -> None:
        super().__init__(notice)
        self.reason = reason
        self.notice = notice


class GlobusUnavailable(Exception):
    """Globus Auth's configuration or keys could not be fetched: no verdict on a token either way (transient)."""


# ---- the digest, the nonce, and the two Globus seams ----------------------------------------------------------------

def terms_digest(terms: dict[str, Any]) -> str:
    """The sha256 of the terms' canonical JSON: what the user's confirmation is bound to."""
    return hashlib.sha256(json.dumps(terms, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def confirm_nonce(swarm_id: str, digest: str) -> str:
    """The nonce the confirmation's Globus sign-in carries: it binds the sign-in to this swarm and these terms."""
    return hashlib.sha256(f"{swarm_id}:{digest}".encode()).hexdigest()[:32]


def login_identity(app: AppCtx) -> str | None:
    """The Globus identity hpc-bridge's own login holds (its token storage's `identity_id`), or None with no login.
    Local only: no network, never a prompt."""
    try:
        from .login import _default_app_factory

        ident = _default_app_factory(None).token_storage.identity_id
    except Exception:  # noqa: BLE001 - an unreadable store is no login
        return None
    return str(ident) if ident else None


def _new_decoder() -> Any:
    """Globus Auth's id_token decoder, pinned to production Auth whatever GLOBUS_SDK_ENVIRONMENT or
    GLOBUS_SDK_SERVICE_URL_AUTH say; its expiry check off (the token is kept for the swarm's life, hours or days, and
    its freshness is its nonce and its `iat` against the request). It fetches the configuration and keys on its first
    decode and keeps them."""
    from globus_compute_sdk.sdk.auth.globus_app import DEFAULT_CLIENT_ID
    from globus_sdk import NativeAppAuthClient
    from globus_sdk.services.auth import IDTokenDecoder

    client = NativeAppAuthClient(client_id=DEFAULT_CLIENT_ID, environment="production", base_url=f"{GLOBUS_AUTH}/")
    return IDTokenDecoder(client, jwt_options={"verify_exp": False})


_decoder: Any = None   # the process's decoder: Globus's keys fetched once, and once more when a signature fails


def verify_id_token(token: str) -> dict[str, Any]:
    """An id_token's claims once Globus Auth's signature, audience and issuer check out; raises otherwise —
    `GlobusUnavailable` when Globus's configuration or keys could not be fetched (no verdict), anything else when the
    token is bad. A failed signature fetches the keys once more first (Globus may have rotated them)."""
    global _decoder
    import globus_sdk
    import jwt

    for attempt in (1, 2):
        if _decoder is None:
            _decoder = _new_decoder()
        try:
            claims = dict(_decoder.decode(token))
        except jwt.InvalidSignatureError:
            if attempt == 2:
                raise
            _decoder = None
            continue
        except (globus_sdk.NetworkError, globus_sdk.GlobusAPIError, OSError) as exc:
            raise GlobusUnavailable(f"{type(exc).__name__}: {' '.join(str(exc).split())}"[:200]) from exc
        if claims.get("iss") != GLOBUS_AUTH:
            raise ValueError(f"the token was not issued by Globus Auth ({claims.get('iss')!r})")
        return claims
    raise AssertionError("unreachable")   # pragma: no cover - the loop returns or raises


# ---- the terms ------------------------------------------------------------------------------------------------------

def _count(name: str, v: Any, *, what: str) -> int:
    if v is None:
        raise SwarmRefusal("invalid", f"{name} is required: {what}")
    if isinstance(v, bool) or not isinstance(v, int) or v < 1:
        raise SwarmRefusal("invalid", f"{name} {v!r} must be a whole number, at least 1 ({what})")
    return v


def default_deadline(wall_h: float) -> float:
    """open_swarm's default deadline_hours: the walltime plus QUEUE_ALLOWANCE_H for a queue wait, rounded up to a
    hundredth of an hour, at most MAX_DEADLINE_H (a walltime past that is refused as longer than the deadline)."""
    return min(math.ceil((wall_h + QUEUE_ALLOWANCE_H) * 100 - 1e-6) / 100, MAX_DEADLINE_H)


def span(seconds: float) -> str:
    """A duration in whole minutes, rounded DOWN (never more time than there is): `2 h`, `1 h 40 min`, `7 min`."""
    m = max(0, int(seconds // 60))
    h, m = divmod(m, 60)
    return f"{h} h" + (f" {m} min" if m else "") if h else f"{m} min"


def queue_room_s(deadline_h: float, walltime: str) -> float:
    """How long the job may wait in the queue and still get its whole walltime before the deadline (seconds)."""
    return deadline_h * 3600.0 - float(_parse_hhmmss(walltime))


def deadline_words(deadline_h: float, walltime: str) -> str:
    """The terms' plain words on how the deadline counts (`SwarmTerms.deadline_counts`, in the user's voice: the
    confirm screen shows them): from the sign-in, queue wait included, and the wait past which the job gets less than
    its walltime."""
    room = queue_room_s(deadline_h, walltime)
    if room < 60:
        return (f"The deadline counts from your sign-in, queue wait included, and leaves no room past the walltime "
                f"({walltime}): any wait in the queue cuts the job short. At the deadline its commands get TERM, then "
                "the job ends.")
    return (f"The deadline counts from your sign-in, queue wait included: if the job waits more than {span(room)} in "
            f"the queue, it gets less than its walltime ({walltime}). At the deadline its commands get TERM, then the "
            "job ends. A job that starts within that wait reaches its walltime first: the scheduler ends it there, "
            "with no drain grace.")


def _request_line(scheduler: str, nodes: int, walltime: str, queue: str | None, account: str | None,
                  gpus: int | None = None) -> str:
    """The job as a user would submit it (whole nodes: an agent's node is its own), never requeued (`-r n`,
    `--no-requeue`): a rerun would bill a second walltime past the worst case the user confirmed. `gpus`: the route's
    default GPUs per node on Slurm (`spec_of`'s: Delta's personal route, whose GPU partitions refuse a job asking
    none)."""
    ad = adapter_for(scheduler)
    match ad.name:  # one whole node per chunk (scatter:excl), as Aurora's own examples ask: resources'
        case "pbs":
            # WHOLE_NODE_PLACE, the placement every whole-node PBS request of hpc-bridge's asks
            parts = ["qsub", f"-l select={nodes}", f"-l place={resources.WHOLE_NODE_PLACE}", f"-l walltime={walltime}",
                     "-r n"]
            parts += [f"-q {queue}"] if queue else []
            parts += [f"-A {account}"] if account else []
        case "slurm":
            parts = ["sbatch", f"--nodes={nodes}", "--exclusive", f"--time={walltime}", "--no-requeue"]
            parts += [f"--partition={queue}"] if queue else []
            parts += [f"--account={account}"] if account else []
            parts += [f"--gpus-per-node={int(gpus)}"] if gpus else []
        case _:
            assert_never(ad.name)
    return " ".join(parts)


def _growth(n_jobs: int, per_job: int, max_nodes: Any, max_jobs: Any) -> tuple[int, int]:
    """(the most nodes at once, the most jobs ever) of a swarm that starts with `n_jobs` job(s) of `per_job` nodes. It
    grows only where it is asked to: `max_nodes` alone lets it have as many jobs as nodes, and 4 at least."""
    at_once = _count("max_nodes", max_nodes, what="the most nodes the swarm holds at once") if max_nodes is not None \
        else n_jobs * per_job
    if at_once < n_jobs * per_job:
        raise SwarmRefusal("invalid", f"max_nodes {at_once} is below the {n_jobs * per_job} node(s) the swarm starts "
                                      "with (agents × nodes_per_agent, by slices_per_node): ask for fewer agents, or a "
                                      "higher max_nodes")
    if max_jobs is not None:
        ever = _count("max_jobs", max_jobs, what="the most jobs the swarm ever starts")
        if ever == n_jobs and at_once > n_jobs * per_job:
            raise SwarmRefusal("invalid", f"max_jobs {ever} leaves no job to add the nodes up to max_nodes {at_once} "
                                          "with: nodes are added a job at a time")
        return at_once, ever
    return at_once, max(4, at_once) if at_once > n_jobs * per_job else n_jobs


def _cut(slices_per_node: Any, gpus_per_slice: Any) -> tuple[int, int | None]:
    """(the slices of each node, the GPUs of each), checked; `_fits_the_node` checks them against the node itself."""
    slices = _count("slices_per_node", slices_per_node, what="the shares each node is cut into, one for an agent")
    if slices > MOST_SLICES:
        raise SwarmRefusal("invalid", f"slices_per_node {slices} is more than a node can be cut into ({MOST_SLICES})")
    if gpus_per_slice is None:
        return slices, None
    if isinstance(gpus_per_slice, bool) or not isinstance(gpus_per_slice, int) or gpus_per_slice < 0:
        raise SwarmRefusal("invalid", f"gpus_per_slice {gpus_per_slice!r} must be a whole number, 0 or more")
    if slices == 1:
        raise SwarmRefusal("invalid", "gpus_per_slice goes with slices_per_node: an agent that holds a whole node has "
                                      "all of its GPUs")
    return slices, gpus_per_slice


def _fits_the_node(spec: sched_jobs.Spec, slices: int, gpus_per_slice: int | None) -> None:
    """Refuses a cut that a node has no CPUs for, or the job no GPUs on it, where they are known: the GPUs it asks for
    or, asking for none by number, all the node has. The node program would refuse it only once the job runs, and
    bills."""
    cores = spec.shape.cores if spec.shape is not None else None
    gpus = spec.gpus or sched_jobs.node_gpus(spec)
    if cores and slices > cores:
        raise SwarmRefusal("invalid", f"slices_per_node {slices} is more than the {cores} cores of a node of "
                                      f"{spec.partition}: each share needs one")
    if gpus is not None and gpus_per_slice and slices * gpus_per_slice > gpus:
        raise SwarmRefusal("invalid", f"{slices} shares of {gpus_per_slice} GPU(s) each need "
                                      f"{slices * gpus_per_slice}, and its job has {gpus} on a node of "
                                      f"{spec.partition}")


def terms_for(app: AppCtx, *, agents: Any, walltime: Any, nodes_per_agent: Any = 1, queue: Any = None,
              account: Any = None, cap: Any = None, deadline_hours: Any = None, dead_man_minutes: Any = 60,
              max_nodes: Any = None, max_jobs: Any = None, slices_per_node: Any = 1, gpus_per_slice: Any = None,
              coordinator: str = "") -> SwarmTerms:
    """open_swarm's arguments, checked, as the swarm's terms: ONE job of agents × nodes_per_agent nodes the agents
    share (of as many slices of nodes, where they are cut), and how far it may grow — the coordinator's agent id among
    them, so the user's confirmation covers who asked. Refused by name (SwarmRefusal, `invalid`)."""
    n_agents = _count("agents", agents, what="how many agents may hold nodes at once")
    per_agent = _count("nodes_per_agent", nodes_per_agent, what="the nodes each agent holds")
    slices, gpus_each = _cut(slices_per_node, gpus_per_slice)
    lo, hi = DEAD_MAN_MINUTES
    if (isinstance(dead_man_minutes, bool) or not isinstance(dead_man_minutes, int)
            or not lo <= dead_man_minutes <= hi):
        raise SwarmRefusal("invalid", f"dead_man_minutes {dead_man_minutes!r} must be a whole number from {lo} to {hi} "
                                      "(24 h): how long the swarm's job runs on with no word from hpc-bridge (a "
                                      "laptop asleep) before its counterparts end it")
    if walltime is None:
        raise SwarmRefusal("invalid", "walltime is required: each job's walltime, HH:MM:SS (e.g. 02:00:00)")
    if not isinstance(walltime, str) or not _WALLTIME.match(walltime.strip()):
        raise SwarmRefusal("invalid", f"walltime {walltime!r}: write it as HH:MM:SS (e.g. 02:00:00)")
    wt = walltime.strip()
    wall_s = float(_parse_hhmmss(wt))
    wall_h = wall_s / 3600.0
    if wall_h <= 0:
        raise SwarmRefusal("invalid", "walltime must be more than 0, as HH:MM:SS")
    try:
        deadline = default_deadline(wall_h) if deadline_hours is None else float(deadline_hours)
    except (TypeError, ValueError):
        raise SwarmRefusal("invalid", f"deadline_hours {deadline_hours!r} must be a number of hours") from None
    if not math.isfinite(deadline):
        raise SwarmRefusal("invalid", f"deadline_hours {deadline_hours!r} is not a finite number: hours, more than 0 "
                           f"and at most {MAX_DEADLINE_H:g}")
    if not 0 < deadline <= MAX_DEADLINE_H:
        raise SwarmRefusal("invalid", f"deadline_hours {deadline:g} is outside what a swarm may run: more than 0, at "
                           f"most {MAX_DEADLINE_H:g} h (the life of the exchange token its nodes use)")
    if wall_h > deadline + 1e-9:
        raise SwarmRefusal("invalid", f"walltime {wt} is longer than the deadline ({deadline:g} h): ask for a shorter "
                           f"walltime or a later deadline_hours (at most {MAX_DEADLINE_H:g})")
    n_jobs, per_job = 1, math.ceil(n_agents * per_agent / slices)   # one job the agents share
    at_once, ever = _growth(n_jobs, per_job, max_nodes, max_jobs)
    if at_once > per_job:   # as many as the most nodes have room for, never fewer than were asked
        n_agents = max(n_agents, at_once * slices // per_agent)
    from .swarm_sched import START_UP_WORDS, job_spec

    try:
        spec = job_spec(app, nodes=per_job, walltime=wt, account=account, queue=queue, slices=slices)
    except sched_channel.JobRefusal as exc:
        raise SwarmRefusal("invalid", str(exc)) from None
    _fits_the_node(spec, slices, gpus_each)
    # one job: its nodes × max(walltime + the charge allowance, the queue's minimum) × rate (resources.billed_hours), in
    # spec_of's unit (resources.rate_of: node-hours on a PBS queue with no charge weights — ALCF's — as for Jobs mode)
    unit = spec.unit   # Jobs mode's: a swarm and a submit_job envelope fit one ceiling (never Anvil's "SU": RV1 C3)
    rate = spec.rate / per_job
    billed_h = resources.billed_hours(wall_s, spec.min_charge_h)
    one = sched_channel._up(spec.per_task)   # what the envelope reserves for the first job
    node_h, worst = billed_h, one
    if ever > n_jobs:
        # a node of it is followed by another only until the deadline, and each job can bill a little past its end
        each_past = resources.billed_hours(0.0, spec.min_charge_h)
        node_h = min(ever * billed_h, deadline + ever * each_past)
        worst = max(one, sched_channel._up(at_once * rate * node_h))
    if cap is None:
        cap_v = worst
    else:
        try:
            cap_v = float(cap)
        except (TypeError, ValueError):
            raise SwarmRefusal("invalid", f"cap {cap!r} must be a number in {unit}") from None
        allowed = (f"the most the swarm may bill, in {unit}, at least {sched_channel.fig_up(one)} (its first job's "
                   f"worst case) and at most {sched_channel.fig(governance.MAX_CAP)}")
        if not math.isfinite(cap_v):   # NaN compares False with anything, so it passed the check below and the ceiling
            raise SwarmRefusal("invalid", f"cap {cap!r} is not a finite number: {allowed}")
        if cap_v > governance.MAX_CAP:   # no allocation is that large (1e307 overflowed every display: review round 1)
            raise SwarmRefusal("invalid", f"cap {cap!r} is more than any allocation holds: {allowed}")
        if cap_v < one - 1e-9:
            raise SwarmRefusal("invalid", f"cap {cap_v:g} is below its first job's worst case "
                               f"({sched_channel.fig_up(one)} "
                               f"{unit}, what the swarm's envelope reserves for it): no job could ever start under it "
                               f"— ask for a cap of at least {sched_channel.fig_up(one)} {unit}, or for fewer nodes or "
                               "a shorter walltime")
    basis = (f"{n_jobs} job{'' if n_jobs == 1 else 's'} × {per_job} node{'' if per_job == 1 else 's'} × {rate:g} per "
             f"node-hour × {resources.hours_words(wall_s, spec.min_charge_h)}")
    if ever > n_jobs:
        until = (f"{ever} jobs one after another, each {resources.hours_words(wall_s, spec.min_charge_h)}"
                 if ever * billed_h <= node_h else
                 f"the {deadline:g} h to the deadline, and " + (
                     f"for each of {ever} jobs up to the queue's minimum charge, {resources.span(each_past * 3600)}"
                     if each_past > resources.billed_hours(0.0) else
                     f"what each of {ever} jobs may bill past its end"))
        basis = (f"at most {at_once} node{'' if at_once == 1 else 's'} at once × {rate:g} per node-hour × "
                 f"{math.ceil(node_h * 100 - 1e-6) / 100:g} h: {until}")
    from .terms import billing_cost, cost_line

    line = cost_line(app, billing_cost(worst, unit, basis, spec.shape), spec.shape)   # the one writer

    return SwarmTerms(facility=facility_key(app), scheduler=scheduler_of(app), coordinator=coordinator,
                      agents=n_agents, nodes_per_agent=per_agent, jobs=n_jobs,
                      nodes_per_job=per_job, walltime=wt, queue=spec.partition, account=spec.account,
                      request=_request_line(scheduler_of(app), per_job, wt, spec.partition, spec.account,
                                            gpus=spec.gpus),
                      hours_per_agent=per_agent * node_h / slices, deadline_hours=deadline, cap=cap_v,
                      unit=unit, rate=rate, worst_case=worst, basis=basis,
                      binds=BINDS if slices == 1 else f"{BINDS} {SHARED}",
                      max_nodes=at_once, max_jobs=ever, slices_per_node=slices, gpus_per_slice=gpus_each,
                      dead_man_minutes=int(dead_man_minutes), deadline_counts=deadline_words(deadline, wt),
                      start_up=f"{START_UP_WORDS[0].upper()}{START_UP_WORDS[1:]}.",
                      max_charge=line.max_charge, charge_unit=line.charge_unit, charge_basis=line.charge_basis)


def _coordinator(row: dict[str, Any]) -> str | None:
    """Who asked for the swarm: the coordinator in its signed terms (the row's column is only for lookups)."""
    c = json.loads(row["terms"]).get("coordinator")
    return c if isinstance(c, str) else None


def _lead(row: dict[str, Any]) -> str | None:
    """The agent that manages the swarm for its coordinator, once it claimed the role; None: nobody does. Beside the
    signed terms, never in them: the coordinator may take it back at any time."""
    return str(row["lead_id"]) if row.get("lead_id") else None


def manages(agent: Agent, row: dict[str, Any]) -> bool:
    """Whether this agent gives the swarm's nodes out, and adds and ends its jobs: its coordinator, or its lead. One
    with a token does so in the swarm that the token makes it the lead of, and in no other."""
    if agent.grant is not None and (agent.grant.role, agent.grant.swarm_id) != ("swarm_lead", row.get("id")):
        return False
    return bool(agent.name) and agent.name in (_coordinator(row), _lead(row))


# ---- consent: the verified token ------------------------------------------------------------------------------------

def _seconds(v: Any) -> float | None:
    """A claim's epoch seconds, or None when it is not a number."""
    return float(v) if isinstance(v, int | float) and not isinstance(v, bool) else None


def _check_token(token: Any, *, nonce: str, identity: str, now_identity: str | None,
                 asked: float) -> tuple[str, str, dict[str, Any]]:
    """("ok", "", the verified claims) when this id_token is Globus's and proves the user's fresh yes to these terms;
    ("unavailable", why, {}) when Globus could not be reached to say; ("bad", why, {}) otherwise. Everything is read
    from the VERIFIED claims."""
    if not token:
        return "bad", "The confirmation found carries no Globus token to verify.", {}
    try:
        claims = verify_id_token(str(token))
    except (GlobusUnavailable, OSError) as exc:
        return "unavailable", f"Globus Auth could not be reached to check the user's confirmation ({exc}).", {}
    except Exception:  # noqa: BLE001 - any other failure to verify is no consent
        return "bad", "The confirmation found does not verify as Globus's (its signature, audience or issuer).", {}
    if claims.get("nonce") != nonce:
        return "bad", "The confirmation found was signed in for other terms (its nonce).", {}
    if claims.get("sub") != identity or claims.get("sub") != now_identity:
        return "bad", "The confirmation found was signed in as another Globus identity than hpc-bridge's login.", {}
    iat, exp = _seconds(claims.get("iat")), _seconds(claims.get("exp"))
    if not fresh(iat, asked):
        return "bad", ("The confirmation found has a token not issued between the request and now (its iat; Globus's "
                       f"clock may differ from ours by up to {SKEW_S / 60:g} minutes)."), {}
    last = _seconds(claims.get("last_authentication"))
    if last is None:
        return "bad", ("The confirmation found has a token without last_authentication (Globus's time of the user's "
                       "last sign-in), so no fresh sign-in is shown."), {}
    if not fresh(last, asked):
        return "bad", ("The confirmation found shows the user's last sign-in (last_authentication) before the "
                       "request, or ahead of our clock: credentials were not entered again for it."), {}
    if claims.get("exp") is not None and (exp is None or iat is None or exp <= iat):
        return "bad", "The confirmation found has a token that expires before it was issued.", {}
    return "ok", "", claims


def fresh(t: float | None, asked: float) -> bool:
    """Is time `t` between the swarm's request and now (each widened by SKEW_S)? Checked for the token's `iat` and its
    `last_authentication` (Globus's time of the user's last actual sign-in; Globus's id_tokens carry that, not
    `auth_time`: the live checks of 2026-12-02). With the nonce — bound to this swarm's random id and its terms' digest
    — they show a sign-in, with the credentials entered again, completed after the request for exactly these terms."""
    return t is not None and asked - SKEW_S <= t <= time.time() + SKEW_S


def _consent(app: AppCtx, led: Ledger, row: dict[str, Any]) -> tuple[str, str, dict[str, Any]]:
    """The swarm's consent: ("ok", "", the verified claims of its newest good confirmation) | ("none", why, {}) — no
    confirmation yet | ("unavailable", why, {}) — Globus could not be reached and none verified | ("bad", why, {})."""
    if terms_digest(json.loads(row["terms"])) != row["digest"]:
        return "bad", "The swarm's recorded terms are not the terms the user was shown (their digest).", {}
    confirms = led.swarm_confirms(row["id"])
    if not confirms:
        return "none", "The user has not confirmed it yet.", {}
    nonce, asked = confirm_nonce(row["id"], row["digest"]), float(row["requested_at"])
    now_identity = login_identity(app)
    verdicts = [_check_token(c.get("id_token"), nonce=nonce, identity=row["identity"], now_identity=now_identity,
                             asked=asked) for c in reversed(confirms)]
    for wanted in ("ok", "unavailable"):
        if (hit := next((v for v in verdicts if v[0] == wanted), None)) is not None:
            return hit
    return verdicts[0]


def _deadline(claims: dict[str, Any], terms: dict[str, Any]) -> float:
    """When the swarm ends: its verified token's `iat` (the user's sign-in) plus the terms' deadline_hours (at most
    MAX_DEADLINE_H)."""
    return float(claims["iat"]) + min(float(terms["deadline_hours"]), MAX_DEADLINE_H) * 3600.0


# ---- roles ----------------------------------------------------------------------------------------------------------

def _held(app: AppCtx) -> dict[str, dict[str, Any]]:
    """The swarms this client opened that are still open: each read again from the ledger (one closed elsewhere — the
    user's `hpc-bridge close`, the background loop — lifts its roles) and its deadline the one verified when it was
    opened here."""
    if not app.swarms:
        return {}
    led, now, live = ledger_session.ledger_of(app), time.time(), {}
    for sid, held in list(app.swarms.items()):
        row = led.swarm(sid)
        if row is not None and row["state"] == "open" and float(held["deadline_at"]) <= now:   # D15: a drain from it
            row = led.close_swarm(sid, reason="its deadline passed", drain_at=float(held["deadline_at"]))
        if row is None or row["state"] != "open":
            app.swarms.pop(sid, None)
        else:
            live[sid] = held
    return live


def _ends(sid: str) -> str:
    return (f"It ends with cancel(\"{sid}\") from its coordinator, or `hpc-bridge close {sid}` in the user's own "
            "terminal.")


def refused_as(app: AppCtx, agent: Agent, swarms: frozenset[str]) -> tuple[str, str]:
    """The reason of a refusal to one of `worker_in`'s agents, and the refusal's subject: its worker, or its lead."""
    role = _role(app, agent)
    if role is not None and role[0] == "swarm_lead":
        return role[0], f"this agent manages swarm {role[1]} for its coordinator, and a lead"
    return "swarm_worker", as_its_worker(swarms)


def as_its_worker(swarms: frozenset[str]) -> str:
    """The subject of a refusal to a worker (`worker_in`), which says why this agent is one: a main conversation that
    was cleared, say, is no longer the agent that opened the swarm."""
    return (f"swarm {' and '.join(sorted(swarms))} is open or still ending, and this agent is not its coordinator but "
            "counts as its worker. Until it has closed, a worker")


def how_they_end(swarms: frozenset[str]) -> str:
    """…and the way on where the coordinator is there no more: the user's own command."""
    return " ".join(_ends(sid) for sid in sorted(swarms))


def worker_refusal(app: AppCtx, agent: Agent) -> tuple[str, str] | None:
    """A worker's refusal of spend (and of open_swarm), as (reason, notice) — an agent whose role could not be read is
    refused as one too — or None (no swarm open, or this agent is a coordinator)."""
    got = spend_refusal(app, agent)
    return None if got is None or got[0] == "swarm_open" else got


def _open_rows(app: AppCtx) -> list[dict[str, Any]]:
    """The ledger's open swarms, on any facility, before their time is up (any process's). No ledger (none yet, or
    one that cannot live on this state dir) means no swarm; one that is there but will not open raises LedgerError."""
    from . import swarm_sched

    led, now = ledger_session.ledger_if_any(app), time.time()
    if led is None:
        return []
    out = []
    for r in led.swarms(states=("open",)):
        dl = swarm_sched.deadline_of(led, r)
        if dl is None or dl > now:
            out.append(r)
    return out


def _member(app: AppCtx, agent: Agent, row: dict[str, Any]) -> bool:
    """Across processes, a swarm's members are the agents of its harness conversation (the `_meta` root its
    coordinator asked from) and the agents bound to its handles."""
    if agent.root and agent.root == row.get("root_id"):
        return True
    return ledger_session.ledger_of(app).was_given_a_node(row["id"], agent.name, live=True)


def _was_given(app: AppCtx, agent: Agent) -> str | None:
    """A swarm that has not closed yet, whether or not its job is ending, which `agent` ever held a node of. (A close
    retires the handles at once; the job's end takes its time.)"""
    led = ledger_session.ledger_if_any(app)
    if led is None or not agent.name:
        return None
    return next((str(s["id"]) for s in led.swarms(states=("open", "closing")) if _coordinator(dict(s)) != agent.name
                 and led.was_given_a_node(str(s["id"]), agent.name)), None)


def _leads(app: AppCtx, agent: Agent) -> str | None:
    """The swarm that `agent` manages for its coordinator, until it has closed or the role was taken back."""
    led = ledger_session.ledger_if_any(app)
    if led is None or not agent.name:
        return None
    return next((str(s["id"]) for s in led.swarms(states=("open", "closing")) if _lead(dict(s)) == agent.name), None)


def _is_ending(app: AppCtx, sid: str) -> bool:
    return sid not in _held(app) and all(r["id"] != sid for r in _open_rows(app))


def _until_closed(sid: str) -> str:
    return f"swarm {sid}, which this agent held a node of, is ending, and until it has closed"


def _wait_for_the_close(sid: str) -> str:
    return (f"status(\"{sid}\") says when it has closed; until then ask its coordinator. Free login-shape commands "
            "still run.")


def _role(app: AppCtx, agent: Agent) -> tuple[str, str] | None:
    """This agent's role in an open swarm: ("swarm_open", the swarm it coordinates), ("swarm_lead", the one it manages
    for its coordinator: until that has closed, or the coordinator took the role back), ("swarm_main", a swarm a
    harness's main agent coordinates, for a call that names nothing — no stamp, no `_meta`: in hooked Claude Code a
    main-thread call whose stamp the hook missed. A safety net for spend refusals only (`spend_refusal`,
    `submit_refusal`: such a call is held to the coordinator's rule); it never makes the call a coordinator or member
    (roles and swarm_sched.callers go by name; a stop on the swarm's own endpoint lists the swarm by endpoint, as
    before) —), ("swarm_worker", the swarm it is a worker of — at the client that opened it every agent but its
    coordinator (phase 2), at any client, in this process or another, an agent of its conversation or bound to one
    of its nodes; and one that ever held a node of it stays its worker until it has closed, as `worker_in` and
    node_telemetry have it (`_was_given`): what the coordinator and the others left running is no more its to end while
    the swarm's job ends —), or None: the coordinator's own rule lifts as the swarm begins to close. Read from the
    ledger, so a restarted server holds them. An agent with a token has the role and the swarm that the token names
    (hpc_bridge.grants), whatever else goes by its name."""
    if agent.grant is not None:
        return agent.grant.reason, agent.grant.swarm_id
    live = _held(app)
    rows = _open_rows(app)
    for r in rows:
        if agent.name and _coordinator(r) == agent.name:
            return "swarm_open", r["id"]
    if (leads := _leads(app, agent)) is not None:
        return "swarm_lead", leads
    main = next((r["id"] for r in rows if str(_coordinator(r) or "").startswith(MAIN_PREFIX)), None)
    if main is not None and not agent.name and not agent.root:
        return "swarm_main", main
    worker_of = next(iter(live), None) if live and not any(s["coordinator"] == agent.name for s in live.values()) \
        else next((r["id"] for r in rows if _coordinator(r) != agent.name and _member(app, agent, r)), None)
    worker_of = worker_of or _was_given(app, agent)
    return None if worker_of is None else ("swarm_worker", worker_of)


def _way_on(app: AppCtx, sid: str) -> str:
    """The coordinator's way on, naming only the tools this server has: reach off, no assign_node and no node=
    (hpc_bridge.reach)."""
    if app.reach:
        return (f"Put the work on a node of the swarm (assign_node, then run_shell(node=…)), or end the swarm first "
                f"with cancel(\"{sid}\").")
    return (f"End the swarm first with cancel(\"{sid}\"), or the user ends it with `hpc-bridge close {sid}` in their "
            "own terminal; putting work on its nodes needs HPC_BRIDGE_REACH=1, which this server was started without.")


def _unnamed_way_on(sid: str) -> str:
    """The way on for a call that names no agent (`swarm_main`): it may be another session's, and it can neither give
    nodes out nor end the swarm, so it is told only who starts spend and how the user ends the swarm."""
    return (f"The swarm's coordinator starts its spend; the user can end the swarm with `hpc-bridge close {sid}` in "
            "their own terminal.")


def worker_in(app: AppCtx, agent: Agent) -> frozenset[str]:
    """The swarms `agent` is a worker of, or leads: what it may ask about is theirs and its own (hpc_bridge.waits), and
    it is told nothing of what the session has cost (`calls._fills_spend`). A lead is refused whatever a worker is, but
    where its own swarm is asked about (`manages`). Empty for any other agent, a swarm's coordinator too. Raises what a
    ledger that cannot be read raises."""
    if agent.grant is not None:   # its token's swarm alone, whatever else goes by its name
        return frozenset({agent.grant.swarm_id})
    led = ledger_session.ledger_if_any(app)
    if led is None:
        return frozenset()
    role = _role(app, agent)
    if role is not None and role[0] == "swarm_open":
        return frozenset()
    held = {str(s["id"]) for s in led.swarms(states=("open", "closing")) if agent.name != _coordinator(dict(s))
            and led.was_given_a_node(str(s["id"]), agent.name)}
    return frozenset(held | ({role[1]} if role is not None and role[0] in ("swarm_worker", "swarm_lead") else set()))


def _lead_may(sid: str) -> str:
    """What a lead does instead, in a refusal's words."""
    return ("A lead gives the swarm's nodes out (assign_node), adds and ends jobs of it "
            f"(open_swarm(swarm_id=\"{sid}\", "
            "add_nodes=…), cancel(\"job-…\")), and reads it (status, node_telemetry, wait_for). Ask the coordinator "
            "for the rest.")


def lead_refusal(app: AppCtx, agent: Agent) -> str | None:
    """Why an agent that manages a swarm for its coordinator does not use the login node: its role is one swarm's
    nodes. None: this agent leads none, or the ledger, which says so, could not be read."""
    no = sign_in_refusal(app, agent)
    return no[1] if no is not None and no[0] == "swarm_lead" else None


def sign_in_refusal(app: AppCtx, agent: Agent) -> tuple[str, str] | None:
    """Why a swarm's worker, or its lead, does not sign in or connect to a facility, as (reason, notice): the session's
    login and its facilities are what the coordinator's swarm runs on. None: any other agent, or the ledger, which says
    which it is, could not be read (nobody's sign-in or connect waits for that)."""
    try:
        role = _role(app, agent)
    except (LedgerError, sqlite3.Error):
        return None
    if role is None or role[0] not in ("swarm_worker", "swarm_lead"):
        return None
    reason, sid = role
    if reason == "swarm_lead":
        return reason, (f"Refused, nothing was done: this agent manages swarm {sid} for its coordinator, and a lead "
                        "signs in nowhere, connects no facility and runs nothing on the login node. "
                        f"{_lead_may(sid)}")
    return reason, (f"Refused, nothing was done: {as_its_worker(frozenset({sid}))} signs in nowhere and connects no "
                    f"facility: that is its coordinator's to do. Free login-shape commands still run. {_ends(sid)}")


def _role_unread(exc: LedgerError | sqlite3.Error, done: str) -> tuple[str, str]:
    """The refusal where the ledger, which says whether a swarm is open and who coordinates it, could not be read: a
    worker is never let spend for that. `done`: what did not happen."""
    return "ledger_unreadable", (
        f"Refused, {done}: hpc-bridge's ledger could not be read ({type(exc).__name__}: {str(exc).rstrip('.')}). It "
        "says whether a swarm is open, and while one is only its coordinator may start spend. Call again; if it still "
        "cannot be read, tell the user. Free login-shape commands still run.")


def spend_refusal(app: AppCtx, agent: Agent) -> tuple[str, str] | None:
    """Whether this call may start spend while a swarm is open: ("swarm_open", why) — this agent coordinates an open
    swarm, whose budget is the only one the user confirmed (the user's ruling, 2026-12-02: its other billed paths are
    refused; a relayed yes proves nothing) —, ("swarm_worker", why) — a worker of an open swarm (`_role`) —,
    ("swarm_lead", why) — the agent that manages one: it adds nodes to that one, and starts nothing else —,
    ("ledger_unreadable", why) — whether a swarm is open could not be read —, or None."""
    try:
        role = _role(app, agent)
    except (LedgerError, sqlite3.Error) as exc:
        return _role_unread(exc, "nothing was started")
    if role is None:
        return None
    reason, sid = role
    if reason == "swarm_open":
        return reason, (
            f"Refused, nothing was started: your swarm {sid} is open, and its budget is the one the user confirmed — a "
            f"yes in this chat proves nothing about the user. {_way_on(app, sid)} Free login-shape commands still run.")
    if reason == "swarm_main":
        return "swarm_open", (
            f"Refused, nothing was started: a swarm of this user's ({sid}) is open, and while it is open its "
            "coordinator's other billed paths are refused — its budget is the one the user confirmed, and this call, "
            f"which names no agent, is held to that. {_unnamed_way_on(sid)} Free login-shape commands still run.")
    if reason == "swarm_lead":
        return reason, (
            f"Refused, nothing was started: this agent manages swarm {sid} for its coordinator, and the one spend a "
            "lead may start is that swarm's own nodes, within the budget the user confirmed. "
            f"{_lead_may(sid)}")
    if _is_ending(app, sid):
        return reason, (
            f"Refused, nothing was started: {_until_closed(sid)} this agent may start no spend (a billed block, a job, "
            f"a batch, a campaign, another swarm). {_wait_for_the_close(sid)}")
    return reason, (
        f"Refused, nothing was started: swarm {sid} is open, and while it is open only its coordinator — the agent "
        "that asked for it — may start spend (a billed block, a job, a batch, a campaign, another swarm). "
        f"Ask the coordinator. {_ends(sid)}")


def submit_refusal(app: AppCtx, agent: Agent, submit: str | None, *, unread: str = "",
                   advice: str = "") -> tuple[str, str] | None:
    """A scheduler job a command submits by hand (`submit`: sbatch, qsub, …) while a swarm is open: refused for every
    agent of it, its coordinator too — the job would bill outside the swarm's budget, the one the user confirmed. With
    `submit` None the command could not be read for one (`unread`: why; `advice`: what to do, swarm_nodes.
    CommandUnread's), and is refused all the same: a swarm's door fails closed (swarm_nodes.hand_submit). (the reason,
    a notice naming the submit), or None (no swarm open for this agent). A ledger that could not be read refuses too
    (`_role_unread`)."""
    try:
        role = _role(app, agent)
    except (LedgerError, sqlite3.Error) as exc:
        return _role_unread(exc, "nothing ran")
    if role is None:
        return None
    reason, sid = role
    advice = advice or unread_advice()
    if reason == "swarm_worker" and _is_ending(app, sid):
        what = (f"the command runs `{submit}`, a scheduler job submitted by hand" if submit is not None else
                f"hpc-bridge could not read the command to check it for a scheduler job submitted by hand ({unread})")
        return reason, (f"Refused, nothing ran: {what}, and {_until_closed(sid)} this agent submits none. "
                        f"{advice + ' ' if submit is None else ''}{_wait_for_the_close(sid)}")
    if submit is not None:
        why = (f"Refused, nothing ran: the command runs `{submit}`, a scheduler job submitted by hand, and while swarm "
               f"{sid} is open no agent of it submits one — its coordinator neither: the job would bill outside the "
               "swarm's budget, the one the user confirmed.")
    else:
        why = (f"Refused, nothing ran: hpc-bridge could not read the command to check it for a scheduler job "
               f"submitted by hand ({unread}). While swarm {sid} is open a command is run only once it is read: a job "
               f"submitted from it would bill outside the swarm's budget, the one the user confirmed. {advice}")
    if reason in ("swarm_open", "swarm_main"):
        way = _way_on(app, sid) if reason == "swarm_open" else _unnamed_way_on(sid)
        return "swarm_open", f"{why} {way} Free login-shape commands still run."
    if reason == "swarm_lead":
        return reason, f"{why} {_lead_may(sid)}"
    nodes = ("Put the work on a node of the swarm: run_shell(node=…) on your own node, which the coordinator gives "
             "with assign_node." if app.reach else
             "Its nodes take work through a server started with HPC_BRIDGE_REACH=1, which this one was started "
             "without.")
    return reason, f"{why} {nodes} Free login-shape commands still run. {_ends(sid)}"


# ---- open_swarm, and its close --------------------------------------------------------------------------------------

def confirm_command(swarm_id: str) -> str:
    """The command the USER runs in their own terminal: this server's own console script (the plugin's venv), else
    this Python with the module; the state directory when it is not the default one; and, always, this server's
    exchange settings (`default`: none set) — the sign-in there asks for the scope the submit here will use, whatever
    that terminal's own environment says."""
    exe = Path(sys.prefix) / "bin" / "hpc-bridge"
    if exe.is_file():
        base = f"{shlex.quote(str(exe))} confirm"
    else:
        base = f"{shlex.quote(sys.executable)} -m hpc_bridge.confirm"
    state = os.environ.get("HPC_BRIDGE_STATE_DIR", "").strip()
    opts = [("--state-dir", state)] if state else []
    opts += [(flag, os.environ.get(env, "").strip() or "default") for flag, env in (
        ("--exchange-url", "HPC_BRIDGE_EXCHANGE_URL"), ("--exchange-scope", "HPC_BRIDGE_EXCHANGE_SCOPE"))]
    return f"{base} {swarm_id}" + "".join(f" {flag} {shlex.quote(v)}" for flag, v in opts)


def _source_tree() -> Path | None:
    root = Path(__file__).resolve().parents[2]
    return root if (root / "pyproject.toml").is_file() else None


def _info(row: dict[str, Any], *, as_requested: bool = False, deadline_at: float | None = None) -> SwarmInfo:
    """The swarm as an answer shows it; `as_requested`: one whose confirmation is not verified shows as requested,
    whatever its row says. `deadline_at`: the verified deadline (no column holds one)."""
    if as_requested:
        return SwarmInfo(swarm_id=row["id"], state="requested", coordinator=_coordinator(row) or "",
                         requested_at=float(row["requested_at"]))
    return SwarmInfo(swarm_id=row["id"], state=row["state"], coordinator=_coordinator(row) or "",
                     lead=row.get("lead_label"),
                     requested_at=float(row["requested_at"]), opened_at=row.get("opened_at"), deadline_at=deadline_at)


def _open_answer(row: dict[str, Any], deadline_at: float, job: JobInfo | None, extra: str = "") -> SwarmResult:
    terms = SwarmTerms.model_validate(json.loads(row["terms"]))
    sid = row["id"]
    nodes = f"{terms.nodes_per_job} node{'' if terms.nodes_per_job == 1 else 's'}{_slices_words(terms)}"
    what = (f"Its job {job.native_id} is {job.state.lower()} ({nodes}, queue {terms.queue}); "
            f"give its nodes to workers with assign_node(swarm_id=\"{sid}\", worker=…)" if job is not None and
            job.native_id else (extra or "Its job is being submitted: call open_swarm(swarm_id=…) again shortly"))
    return SwarmResult(phase="open", swarm=_info(row, deadline_at=deadline_at), terms=terms, digest=row["digest"],
                       job=job, notice=(
                           f"Swarm {sid} is open on the terms the user confirmed (on {terms.facility}: "
                           f"{terms.request}; cap {amount(terms.cap, terms.unit)}; "
                           f"until {_when(deadline_at)}; dead-man {terms.dead_man_minutes} min). {what}. "
                           f"{_growth_words(terms, sid)}"
                           "While it is open your other billed paths are refused and other agents may not start "
                           f"spend. End it with cancel(\"{sid}\")."))


def _slices_words(terms: SwarmTerms) -> str:
    """`, each cut into 4 shares`: how the swarm's nodes are cut; nothing where an agent holds whole ones."""
    if terms.slices_per_node == 1:
        return ""
    gpus = "" if terms.gpus_per_slice is None else f" of {terms.gpus_per_slice} GPU(s)"
    return f", each cut into {terms.slices_per_node} shares{gpus}"


def _growth_words(terms: SwarmTerms, sid: str) -> str:
    """How the swarm may grow, where the user confirmed that it may."""
    if not terms.grows:
        return ""
    return (f"It may grow to {terms.max_nodes} nodes at once and {terms.max_jobs} jobs in all, with no new sign-in: "
            f"open_swarm(swarm_id=\"{sid}\", add_nodes=…). ")


def _when(t: float) -> str:
    return time.strftime("%Y-%m-%d %H:%M %Z", time.localtime(t))


def amount(value: float, unit: str) -> str:
    """`1 node-hour`, `2.5 node-hours`, `3 SU`: a cost as the user approves it on the confirm screen and as the agent is
    told it — the same figure in both — never below what it is: rounded UP to 2 decimals, never in exponent notation
    (`sched_channel.fig_up`). A unit written as a plural (node-hours, billing units) is singular when the figure is
    1. A figure that is not finite is written as it is (`terms_for` refuses one; a row recorded before it did may
    hold one)."""
    figure = sched_channel.fig_up(value) if math.isfinite(value) else str(value)
    if figure == "1" and unit.endswith(("-hours", " units")):
        unit = unit[:-1]
    return f"{figure} {unit}"


def _question(row: dict[str, Any], *, reason: str = "out_of_band", why: str = "") -> SwarmResult:
    """needs_confirmation: the terms, their digest and the user's own step; the swarm shown as still requested."""
    terms = SwarmTerms.model_validate(json.loads(row["terms"]))
    sid = row["id"]
    cmd = confirm_command(sid)
    tree = _source_tree()
    alt = f" (or, from the plugin's folder: uv run --directory {shlex.quote(str(tree))} hpc-bridge confirm {sid})" \
        if tree is not None else ""
    lead = f"{why} " if why else ""
    from .swarm_sched import START_UP_WORDS
    from .terms import cost_words

    return SwarmResult(phase="needs_confirmation", reason=reason, swarm=_info(row, as_requested=True), terms=terms,
                       digest=row["digest"], confirm_command=cmd, notice=(
        f"{lead}Nothing is open or started. Show the user these terms — on {terms.facility}: {terms.request}, "
        f"{terms.jobs} job{'' if terms.jobs == 1 else 's'}{_slices_words(terms)}, "
        + (f"which may grow to {terms.max_nodes} nodes at once and {terms.max_jobs} jobs in all, " if terms.grows
           else "") +
        f"worst case {amount(terms.worst_case, terms.unit)}"
        f"{cost_words(terms, terms.unit)}, "
        f"cap {amount(terms.cap, terms.unit)}, deadline "
        f"{terms.deadline_hours:g} h from their sign-in, queue wait included ({_room_words(terms)}; a swarm lasts "
        f"{MAX_DEADLINE_H:g} h at most), and {START_UP_WORDS} — and ask "
        f"THEM to run, in their own terminal: {cmd}{alt}. It shows the terms and opens a Globus sign-in in their "
        "browser; a yes in this chat (confirm_spend) does not open a swarm. Then call open_swarm(swarm_id="
        f"\"{sid}\") to collect it." + (f" {_ends(sid)}" if reason == "confirmation_invalid" else "")))


def _room_words(terms: SwarmTerms) -> str:
    """The queue wait past which the job gets less than its walltime, as the agent tells the user."""
    room = queue_room_s(terms.deadline_hours, terms.walltime)
    if room < 60:
        return "no room past the walltime: any queue wait cuts the job short"
    return f"if the job waits more than {span(room)}, it gets less than its walltime"


def _bound_elsewhere(app: AppCtx, row: dict[str, Any], terms: SwarmTerms) -> str | None:
    """Why this server may not submit the swarm's job now: the swarm was asked for — and the user confirmed it — on
    another facility (its signed terms name it) or through another endpoint (its row's) than the one bound now. A
    submit takes the bound one's login shape, so it would land on a machine the user never confirmed. None: the same."""
    here, eid = facility_key(app), app.state.endpoint_id
    if terms.facility == here and row.get("endpoint_id") == eid:
        return None
    sid, own = row["id"], view_of(app, row.get("endpoint_id"), terms.facility)
    held = own is not None and (facility_key(own), own.state.endpoint_id) == (terms.facility, row.get("endpoint_id"))
    collect = ("Collect" if held else
               f"Connect to {terms.facility} through that endpoint again (connect_facility), then collect")
    return (f"Not opened, nothing was submitted here or there: swarm {sid} was asked for on {terms.facility} "
            f"(endpoint {row.get('endpoint_id')}), and the user confirmed it there; this call is for {here} "
            f"(endpoint {eid}). {collect} it with open_swarm(swarm_id=\"{sid}\") and no facility; or ask for a new "
            f"swarm here (the user confirms it afresh). {_ends(sid)}")


def _closed(led: Ledger, row: dict[str, Any], why: str) -> SwarmResult:
    from .swarm_sched import undecided_words

    sid = row["id"]
    tail = (undecided_words(led, row) or "nothing of it was submitted" if not row.get("job_id") else
            "its job is ended (it stays `closing` until the scheduler lists it no more)")
    return SwarmResult(phase="refused", reason="closed", swarm=_info(row), notice=(
        f"Swarm {sid} is {row.get('state') if row.get('state') == 'closing' else 'closed'} ({why}): {tail}. Ask for a "
        "new one with open_swarm — the user confirms it afresh."))


async def _settle(app: AppCtx, led: Ledger, row: dict[str, Any], *, collect: bool) -> SwarmResult:
    """What a swarm is now, and the answer. A plain ask for a requested swarm asks the user. Otherwise its consent is
    verified: when Globus cannot be reached, nothing changes (its roles here too) and the answer says so; an open swarm
    whose confirmation no longer verifies, or whose time is up, is closed (it can be asked for again); a requested one
    opens on `collect` once a confirmation verifies. The deadline is the verified sign-in's, never a column's."""
    from . import swarm_nodes, swarm_sched

    sid = row["id"]
    if row["state"] == "requested" and not collect:
        return _question(row)
    deadline = _confirmed(app, led, row)
    if isinstance(deadline, SwarmResult):
        return deadline
    terms = SwarmTerms.model_validate(json.loads(row["terms"]))
    if not row.get("job_id") and (other := _bound_elsewhere(app, row, terms)) is not None:   # a submit would go there
        return SwarmResult(phase="refused", reason="other_facility",
                           swarm=_info(row, as_requested=row["state"] != "open"), notice=other)
    if row["state"] == "requested":
        if (over := swarm_sched.ceiling_refusal(app, terms)) is not None:
            return SwarmResult(phase="refused", reason="envelope_ceiling", swarm=_info(row, as_requested=True),
                               notice=f"Not opened, nothing was submitted: {over}.")
        row = led.open_swarm(sid)
    elif not row.get("job_id") and (unread := governance.ceiling_unreadable(app)) is not None:
        # open, its submit not begun: the submit opens its budget, so an unreadable ceiling refuses it here — before its
        # claim and its lay_down — and the swarm stays open (the user's confirmation is not used up)
        return SwarmResult(phase="refused", reason="envelope_ceiling", swarm=_info(row), notice=(
            f"Nothing was laid down or submitted: {unread}. Swarm {sid} stays open, its submit not begun: once the "
            f"server has restarted, collect it again with open_swarm(swarm_id=\"{sid}\"). {_ends(sid)}"))
    app.swarms[sid] = {"coordinator": _coordinator(row), "deadline_at": deadline}
    app.swarm_openers[sid] = app.session_token
    got = await swarm_sched.ensure_job(app, row, deadline)
    swarm_nodes.ensure_loop(app)
    row = led.swarm(sid) or row
    if got.reason == "not_submitted":   # a step before its qsub failed: nothing reached the scheduler, the swarm stays
        return SwarmResult(phase="refused", reason=got.reason, swarm=_info(row), notice=got.notice)   # open (its roles)
    if got.reason in ("submit_failed", "no_exchange", "envelope_ceiling", "submit_unknown", "other_facility"):
        app.swarms.pop(sid, None)
        return SwarmResult(phase="refused", reason=got.reason, swarm=_info(row), notice=got.notice)
    if row["state"] != "open":
        app.swarms.pop(sid, None)
        return SwarmResult(phase="refused", reason="closed", swarm=_info(row), job=got.job,
                           notice=got.notice or f"Swarm {sid} is {row['state']}.")
    return _open_answer(row, deadline, got.job, got.notice)


def _confirmed(app: AppCtx, led: Ledger, row: dict[str, Any], *, ends: bool = True) -> float | SwarmResult:
    """The deadline of a swarm that the user confirmed, by the sign-in as it verifies now; or the answer where there is
    none to go on: it ended, Globus could not be reached, the confirmation does not hold or its time is up (an open one
    is then closed). `ends` False: one that does not hold only refuses, as where a job is to be added to a swarm that
    works: a login that cannot be read for a moment does not verify either, and must not end what runs."""
    sid = row["id"]
    if row["state"] in ("closed", "closing"):
        app.swarms.pop(sid, None)
        return _closed(led, row, row.get("close_reason") or "ended")
    verdict, why, claims = _consent(app, led, row)
    if verdict == "unavailable":
        return SwarmResult(phase="refused", reason="globus_unreachable",
                           swarm=_info(row, as_requested=row["state"] != "open"),
                           notice=f"{why} Nothing changed: the swarm is as it was. Try again shortly. {_ends(sid)}")
    if verdict != "ok" and not ends:
        return SwarmResult(phase="refused", reason="confirmation_invalid", swarm=_info(row), notice=(
            f"Refused, nothing was started or ended: the user's confirmation of swarm {sid} does not verify now: "
            f"{why} The swarm and its jobs go on. Try again shortly."))
    if verdict != "ok":
        app.swarms.pop(sid, None)
        if row["state"] == "open":   # an open swarm whose confirmation no longer verifies is closed — its job ended
            led.close_swarm(sid, reason="its confirmation no longer verifies")    # by the loop (run_stops)
            return _closed(led, led.swarm(sid) or row, f"its confirmation no longer verifies: {why}")
        return _question(row, reason="out_of_band" if verdict == "none" else "confirmation_invalid",
                         why=why + ("" if verdict == "none" else " Ask the user to run the command again (a fresh "
                                                                 "sign-in)."))
    deadline = _deadline(claims, json.loads(row["terms"]))
    if deadline <= time.time():
        app.swarms.pop(sid, None)
        led.close_swarm(sid, reason="its deadline passed", drain_at=deadline)   # D15: a drain, never a qdel at once
        return _closed(led, led.swarm(sid) or row, "its deadline passed")
    return deadline


# ---- an open swarm changed: nodes added, a lead named, taken back or claimed -----------------------------------------

async def _changed(app: AppCtx, agent: Agent, swarm_id: Any, *, add_nodes: Any, delegate: Any, lead: Any
                   ) -> SwarmResult:
    """open_swarm with `add_nodes`, `delegate` or `lead`: one change to an open swarm. The first is its managers', the
    second its coordinator's, the third for the agent that the coordinator gave the handle to."""
    said = [name for name, v in (("add_nodes", add_nodes), ("delegate", delegate), ("lead", lead)) if v is not None]
    if len(said) > 1 or swarm_id is None:
        raise SwarmRefusal("invalid", f"{' and '.join(said)} go one to a call" if len(said) > 1 else
                           f"{said[0]} is for a swarm that is open: name it (swarm_id)")
    led, sid = ledger_session.ledger_of(app), str(swarm_id)
    row = led.swarm(sid) if SWARM_ID.match(sid) else None
    if lead is not None:
        return _claim(app, agent, led, row, sid, str(lead).strip())
    if row is None or not manages(agent, row):
        if (got := worker_refusal(app, agent)) is not None:
            return SwarmResult(phase="refused", reason=got[0], notice=got[1])
        return SwarmResult(phase="refused", reason="unknown_swarm" if row is None else "swarm_worker", notice=(
            f"No swarm {sid!r} in the ledger. Nothing was changed." if row is None else
            f"Refused, nothing was changed: swarm {sid} is another agent's, and only its coordinator, or the lead it "
            "named, changes it."))
    if row["state"] == "requested":
        return _question(row)
    if add_nodes is not None:
        return await _grown(app, agent, led, row, _count("add_nodes", add_nodes, what="how many nodes to add"))
    if agent.name != _coordinator(row):
        return SwarmResult(phase="refused", reason="swarm_lead", swarm=_info(row), notice=(
            f"Refused, nothing was changed: only the coordinator of swarm {sid} names a lead or takes the role back. "
            f"{_lead_may(sid)}"))
    if not isinstance(delegate, str) or len(delegate.strip()) > LEAD_LABEL_MAX:
        raise SwarmRefusal("invalid", f"delegate must be a name of at most {LEAD_LABEL_MAX} characters for the agent "
                                      "that will manage the swarm, or \"\" to take the role back")
    return _delegated(app, agent, led, row, delegate.strip())


async def _grown(app: AppCtx, agent: Agent, led: Ledger, row: dict[str, Any], nodes: int) -> SwarmResult:
    """One more job of `nodes` nodes, inside what the user confirmed (swarm_sched.add_job): no new sign-in, but the one
    they made must still verify."""
    from . import swarm_nodes, swarm_sched

    sid = row["id"]
    swarm_nodes.touch(app, agent, row)
    deadline = _confirmed(app, led, row, ends=False)
    if isinstance(deadline, SwarmResult):
        return deadline
    # (a server that has just started may not have looked at the swarms an earlier one left)
    led.take_swarm(sid, ledger_session.owner_of(app), now=swarm_sched._now(), stale_s=swarm_nodes.STALE_S)
    # (`row` as the asker's role was checked by it: a lead whose role was taken back since, and given to it again, is
    # another one)
    got = await swarm_sched.add_job(app, row, nodes=nodes, agent=agent)
    swarm_nodes.ensure_loop(app)
    row = led.swarm(sid) or row
    info = _info(row, deadline_at=deadline)
    if got.reason is not None:
        return SwarmResult(phase="refused", reason=got.reason, swarm=info, job=got.job, notice=got.notice)
    terms = SwarmTerms.model_validate(json.loads(row["terms"]))
    held, had = led.swarm_use(str(row["envelope_id"]))
    return SwarmResult(phase="open", swarm=info, terms=terms, digest=row["digest"], job=got.job, notice=(
        f"{got.notice} The swarm has {held} of at most {terms.max_nodes} nodes now, and has had {had} of at most "
        f"{terms.max_jobs} jobs. Give the new nodes out with assign_node(swarm_id=\"{sid}\", worker=…) once they are "
        f"up (wait_for([\"{sid}\"]))."))


def _delegated(app: AppCtx, agent: Agent, led: Ledger, row: dict[str, Any], label: str) -> SwarmResult:
    """The coordinator names the one agent that manages the swarm for them (`label`, their own word for it), or takes
    the role back (""). Whoever had it before has it no more, from now on."""
    from . import swarm_nodes, swarm_sched

    sid, before = row["id"], row.get("lead_label")
    swarm_nodes.touch(app, agent, row)
    handle = f"lead-{secrets.token_hex(6)}" if label else None
    if not led.set_swarm_lead(sid, handle, label or None, now=swarm_sched._now()):
        return _closed(led, led.swarm(sid) or row, (led.swarm(sid) or row).get("close_reason") or "ended")
    app.changes.poke()
    row = led.swarm(sid) or row
    gone = f" \"{before}\" manages it no more." if before else ""
    if handle is None:
        said = (f"Swarm {sid} has no lead.{gone or ' It had none.'} The nodes that were given out stay with their "
                "workers.")
    else:
        said = (f"\"{label}\" may manage swarm {sid} for you.{gone} Give that agent this handle, and no other: the "
                f"first to call open_swarm(swarm_id=\"{sid}\", lead=\"{handle}\") has the role. It then gives the "
                "nodes out, adds and ends jobs within the budget the user confirmed, and reads the swarm. It cannot "
                "end the swarm or start any other spend. Take the role back with "
                f"open_swarm(swarm_id=\"{sid}\", delegate=\"\").")
    return SwarmResult(phase="open", swarm=_info(row, deadline_at=swarm_sched.deadline_of(led, row)),
                       lead_handle=handle, notice=said)


def _claim(app: AppCtx, agent: Agent, led: Ledger, row: dict[str, Any] | None, sid: str, handle: str) -> SwarmResult:
    """An agent takes the role of lead with the handle that the coordinator gave it: once, an agent of the
    coordinator's conversation where the harness names one, and never one that has a swarm to manage already."""
    from . import swarm_sched

    def no(reason: str, why: str) -> SwarmResult:
        return SwarmResult(phase="refused", reason=reason, notice=f"Refused, nothing was changed: {why}.")

    if not agent.name:
        return no("not_a_lead", "this client does not name its agents, so none of them can be told apart as the lead")
    role = _role(app, agent)
    if role is not None and role[0] in ("swarm_open", "swarm_lead") and role[1] != sid:
        return no("not_a_lead", f"this agent manages swarm {role[1]}, and a lead manages one swarm and has no other")
    if row is not None and agent.name == _coordinator(row):
        return no("not_a_lead", f"this agent is the coordinator of swarm {sid} and manages it already. The handle is "
                                "for another agent")
    if row is not None and row.get("root_id") and agent.root != row["root_id"]:
        return no("not_a_lead", f"swarm {sid} is another conversation's, and its lead is an agent of that one")
    got = led.claim_swarm_lead(sid, handle, agent.name, now=swarm_sched._now()) \
        if row is not None and LEAD_ID.match(handle) else "unknown"
    if got == "taken":
        return no("lead_taken", f"another agent has claimed this handle. The coordinator of swarm {sid} can make a "
                                "new one (delegate)")
    if got != "ok" or row is None:
        return no("unknown_lead", f"swarm {sid} has no such handle for a lead: it was taken back or replaced, or the "
                                  "swarm has ended. Ask its coordinator")
    app.changes.poke()
    row = led.swarm(sid) or row
    terms = SwarmTerms.model_validate(json.loads(row["terms"]))
    return SwarmResult(phase="open", swarm=_info(row, deadline_at=swarm_sched.deadline_of(led, row)), terms=terms,
                       digest=row["digest"], notice=(
                           f"This agent manages swarm {sid} for its coordinator now. {_lead_may(sid)} "
                           f"status(\"{sid}\") says what it has."))


async def open_swarm(app: AppCtx, agent: Agent, *, agents: Any = None, walltime: Any = None, nodes_per_agent: Any = 1,
                     queue: Any = None, account: Any = None, cap: Any = None, deadline_hours: Any = None,
                     dead_man_minutes: Any = 60, swarm_id: Any = None, max_nodes: Any = None, max_jobs: Any = None,
                     slices_per_node: Any = 1, gpus_per_slice: Any = None, add_nodes: Any = None, delegate: Any = None,
                     lead: Any = None) -> SwarmResult:
    """The tool's work: a new request (terms → needs_confirmation; the same request again is the same swarm); with
    `swarm_id`, the coordinator collecting the user's confirmation (open: its job submitted), never on a relayed yes; or
    a change to an open swarm (`_changed`)."""
    from . import swarm_nodes, swarm_sched

    swarm_nodes.ensure_loop(app)
    if (add_nodes, delegate, lead) != (None, None, None):
        try:
            return await _changed(app, agent, swarm_id, add_nodes=add_nodes, delegate=delegate, lead=lead)
        except SwarmRefusal as exc:
            return SwarmResult(phase="refused", reason=exc.reason, notice=f"{exc.notice}. Nothing was changed.")
    if (got := worker_refusal(app, agent)) is not None:
        return SwarmResult(phase="refused", reason=got[0], notice=got[1])
    led = ledger_session.ledger_of(app)
    if swarm_id is not None:
        sid = str(swarm_id)
        row = led.swarm(sid) if SWARM_ID.match(sid) else None
        if row is None:
            return SwarmResult(phase="refused", reason="unknown_swarm", notice=(
                f"No swarm {sid!r} in the ledger: ask for one with open_swarm(agents=…, walltime=…)."))
        if _coordinator(row) != agent.name:
            return SwarmResult(phase="refused", reason="swarm_worker", notice=(
                f"Refused: swarm {sid} was asked for by another agent; only its coordinator collects it. Ask the "
                "coordinator."))
        swarm_nodes.touch(app, agent, row)
        return await _settle(app, led, row, collect=True)
    if _no_facility_bound(app):
        return SwarmResult(phase="refused", reason="no_facility", notice=(
            "No facility is connected: connect_facility first, then ask for the swarm again. Nothing was recorded."))
    # its counterpart is laid down, and its job submitted and read, over the login shape
    if not sched_channel._can_reach(app):
        why, then = (("a facility's multi-user endpoint has none", personal_route_pointer(app))
                     if not facility_caps(app).has_login_channel else
                     ("this endpoint's is not up yet", "Or bring it up (connect_facility) and ask again."))
        return SwarmResult(phase="refused", reason="no_login_shape", notice=(
            "A swarm needs the endpoint's free login shape — its counterpart is laid down, and its job submitted and "
            f"read, through it — and {why}. Use run_batch on a confirmed block instead. {then} Nothing was recorded."))
    if not agent.name:
        return SwarmResult(phase="refused", reason="one_agent", notice=(
            "A swarm is for a harness that names each of its agents (in its requests' MCP _meta, or through "
            "hpc-bridge's own hook); this client names none, so it is one agent and could never use a swarm's nodes. "
            "Run its work with ensure_endpoint_up and run_shell, or submit_job. Nothing was recorded."))
    try:
        terms = terms_for(app, agents=agents, walltime=walltime, nodes_per_agent=nodes_per_agent, queue=queue,
                          account=account, cap=cap, deadline_hours=deadline_hours,
                          dead_man_minutes=dead_man_minutes, max_nodes=max_nodes, max_jobs=max_jobs,
                          slices_per_node=slices_per_node, gpus_per_slice=gpus_per_slice, coordinator=agent.name)
    except SwarmRefusal as exc:
        return SwarmResult(phase="refused", reason=exc.reason, notice=f"{exc.notice}. Nothing was recorded.")
    if (over := swarm_sched.ceiling_refusal(app, terms)) is not None:
        return SwarmResult(phase="refused", reason="envelope_ceiling", notice=f"Refused: {over}. Nothing was recorded.")
    identity = login_identity(app)
    if not identity:
        return SwarmResult(phase="refused", reason="no_login", notice=(
            "hpc-bridge holds no Globus login to bind the swarm's confirmation to: run authenticate (or "
            "connect_facility, which logs in), then ask for the swarm again. Nothing was recorded."))
    dumped = terms.model_dump(mode="json")
    row = led.ask_swarm(f"swm-{secrets.token_hex(6)}", facility=facility_key(app),
                        endpoint_id=app.state.endpoint_id, root_id=agent.root, coordinator=agent.name,
                        identity=identity, terms=dumped, digest=terms_digest(dumped),
                        owner=ledger_session.owner_of(app))
    return await _settle(app, led, row, collect=False)   # the swarms the ask swept: the loop ends their jobs
