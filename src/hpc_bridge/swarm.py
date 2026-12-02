"""Swarms, phase 2: the swarm's budget, opened only on the user's own confirmation (vault `Planned/Agent swarms.md`
§5–§8, §13 "Phase 2").

What it is: a swarm is several agents of one harness working through one hpc-bridge server, each wanting its own nodes.
`open_swarm` states what the swarm may start, in the scheduler's own words (the job line, nodes, walltime, queue,
account) and its worst case, and opens only after the USER confirms those exact terms in their own terminal —
`hpc-bridge confirm <swarm_id>`, a fresh Globus sign-in in their browser (hpc_bridge.confirm). A yes the agent relays
(confirm_spend) never opens one: a harness can run tool calls with no prompt, so a tool call proves nothing about the
user. While a swarm is open in this server, only the agent that asked for it (its coordinator) may start spend; every
other agent is refused. It ends at its deadline, or when its coordinator cancels it (`cancel("swm-…")`) or the user
closes it (`hpc-bridge close`). Phase 2 submits nothing: the swarm's jobs, their nodes and the agents' assignments are
phase 3.

Consent comes only from the Globus-signed id_token the user's sign-in returned, kept with the confirmation for the
swarm's life and deleted when it ends: every time a swarm is taken to be open (opening it, collecting it again, asking
for it again), the token's signature and audience are verified, its own claims (identity, nonce, sign-in time) are
checked — never the row's other columns or its state — and the terms are hashed again against the digest the nonce
binds. These are guard rails against a relayed or forged consent, not a boundary against an agent that holds the
user's own shell (D13).

The identity of a caller is hpc_bridge.agents'. The swarm's rows are the ledger's (`swarm`, `swarm_confirm`); the
swarms this process opened, and so the roles it enforces, are `AppCtx.swarms` (a restarted server enforces none until
the coordinator collects again: phase 3).
"""
from __future__ import annotations

import hashlib
import json
import os
import re
import secrets
import shlex
import sys
import time
from pathlib import Path
from typing import Any

from . import batch, jobs
from .agents import Agent
from .config import _parse_hhmmss
from .context import AppCtx, _no_facility_bound
from .ledger import Ledger
from .models import CancelResult, SwarmInfo, SwarmResult, SwarmTerms

MAX_DEADLINE_H = 168.0     # Aurora `capacity`'s walltime: the longest a swarm may run
SKEW_S = 300.0             # how far Globus's clock (a sign-in's auth_time, a token's iat) may differ from ours
SWARM_ID = re.compile(r"^swm-[0-9a-f]{12}$")
_WALLTIME = re.compile(r"^\d{1,3}:\d{2}:\d{2}$")
BINDS = ("The swarm's budget binds what hpc-bridge starts for it: its jobs, up to the cap, the agents and the deadline "
         "above. It cannot bind a command an agent runs on its node (a qsub or sbatch of its own), and every agent "
         "acts as your one Globus identity: the roles keep honest agents in their lanes, they are not security.")


class SwarmRefusal(Exception):
    """open_swarm's terms cannot be held: `reason` (invalid) and the notice, which names the fix."""

    def __init__(self, reason: str, notice: str) -> None:
        super().__init__(notice)
        self.reason = reason
        self.notice = notice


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


_decoder: Any = None   # Globus Auth's OIDC configuration and published keys, fetched once per process


def verify_id_token(token: str) -> dict[str, Any]:
    """An id_token's claims once Globus Auth's signature and audience check out (its published keys); raises
    otherwise. Its expiry is not checked: the token is kept for the swarm's life (hours or days), and what makes it
    fresh is its `auth_time` and `iat` against the swarm's request."""
    global _decoder
    if _decoder is None:
        from globus_compute_sdk.sdk.auth.globus_app import DEFAULT_CLIENT_ID
        from globus_sdk import NativeAppAuthClient
        from globus_sdk.services.auth import IDTokenDecoder

        _decoder = IDTokenDecoder(NativeAppAuthClient(client_id=DEFAULT_CLIENT_ID), jwt_options={"verify_exp": False})
    return dict(_decoder.decode(token))


# ---- the terms ------------------------------------------------------------------------------------------------------

def _count(name: str, v: Any, *, what: str) -> int:
    if v is None:
        raise SwarmRefusal("invalid", f"{name} is required: {what}")
    if isinstance(v, bool) or not isinstance(v, int) or v < 1:
        raise SwarmRefusal("invalid", f"{name} {v!r} must be a whole number, at least 1 ({what})")
    return v


def _request_line(scheduler: str, nodes: int, walltime: str, queue: str | None, account: str | None) -> str:
    """The job as a user would submit it (whole nodes: an agent's node is its own)."""
    if scheduler == "pbs":
        parts = ["qsub", f"-l select={nodes}", "-l place=excl", f"-l walltime={walltime}"]
        parts += [f"-q {queue}"] if queue else []
        parts += [f"-A {account}"] if account else []
    else:
        parts = ["sbatch", f"--nodes={nodes}", "--exclusive", f"--time={walltime}"]
        parts += [f"--partition={queue}"] if queue else []
        parts += [f"--account={account}"] if account else []
    return " ".join(parts)


def terms_for(app: AppCtx, *, agents: Any, walltime: Any, nodes_per_agent: Any = 1, job_per_agent: Any = False,
              queue: Any = None, account: Any = None, cap: Any = None, deadline_hours: Any = None) -> SwarmTerms:
    """open_swarm's arguments, checked, as the swarm's terms. Refused by name (SwarmRefusal, `invalid`)."""
    n_agents = _count("agents", agents, what="how many agents may hold nodes at once")
    per_agent = _count("nodes_per_agent", nodes_per_agent, what="the nodes each agent holds")
    if walltime is None:
        raise SwarmRefusal("invalid", "walltime is required: each job's walltime, HH:MM:SS (e.g. 02:00:00)")
    if not isinstance(walltime, str) or not _WALLTIME.match(walltime.strip()):
        raise SwarmRefusal("invalid", f"walltime {walltime!r}: write it as HH:MM:SS (e.g. 02:00:00)")
    wt = walltime.strip()
    wall_h = float(_parse_hhmmss(wt)) / 3600.0
    if wall_h <= 0:
        raise SwarmRefusal("invalid", "walltime must be more than 0, as HH:MM:SS")
    one_job_each = bool(job_per_agent)
    try:
        deadline = wall_h if deadline_hours is None else float(deadline_hours)
    except (TypeError, ValueError):
        raise SwarmRefusal("invalid", f"deadline_hours {deadline_hours!r} must be a number of hours") from None
    if not 0 < deadline <= MAX_DEADLINE_H:
        raise SwarmRefusal("invalid", f"deadline_hours {deadline:g} is outside what a swarm may run: more than 0, at "
                           f"most {MAX_DEADLINE_H:g} h (7 days)")
    if wall_h > deadline + 1e-9:
        raise SwarmRefusal("invalid", f"walltime {wt} is longer than the deadline ({deadline:g} h): ask for a shorter "
                           f"walltime or a later deadline_hours (at most {MAX_DEADLINE_H:g})")
    n_jobs = n_agents if one_job_each else 1
    per_job = per_agent if one_job_each else n_agents * per_agent
    try:
        spec = jobs.spec_of(app, command="true", session_id="default", account=account, partition=queue,
                            nodes=per_job, cores=None, memory_gb=None, gpus=None, whole_node=True, walltime=wt,
                            array=None, depends_on=None)
    except jobs.JobRefusal as exc:
        raise SwarmRefusal("invalid", str(exc)) from None
    job_cost = spec.per_task                      # one job: its nodes × max(walltime, the queue's minimum) × rate
    worst = jobs._up(n_jobs * job_cost)
    if cap is None:
        cap_v = worst
    else:
        try:
            cap_v = float(cap)
        except (TypeError, ValueError):
            raise SwarmRefusal("invalid", f"cap {cap!r} must be a number in {app.charge_unit or jobs.UNIT}") from None
        if cap_v < job_cost - 1e-9:
            raise SwarmRefusal("invalid", f"cap {cap_v:g} is below one job's worst case ({job_cost:g}): no job could "
                               "ever start under it — raise the cap, or ask for fewer nodes or a shorter walltime")
    rate = spec.rate / per_job
    hours = f"{wall_h:g} h" + (f" (at least the queue's minimum charge of {spec.min_charge_h:g} h)"
                              if spec.min_charge_h and spec.min_charge_h > wall_h else "")
    basis = f"{n_jobs} job(s) × {per_job} node(s) × {rate:g} per node-hour × {hours}"
    return SwarmTerms(facility=jobs.facility_key(app), scheduler=jobs.scheduler_of(app), agents=n_agents,
                      nodes_per_agent=per_agent, job_per_agent=one_job_each, jobs=n_jobs, nodes_per_job=per_job,
                      walltime=wt, queue=spec.partition, account=spec.account,
                      request=_request_line(jobs.scheduler_of(app), per_job, wt, spec.partition, spec.account),
                      hours_per_agent=per_agent * wall_h, deadline_hours=deadline, cap=cap_v,
                      unit=app.charge_unit or jobs.UNIT, rate=rate, worst_case=worst, basis=basis, binds=BINDS)


# ---- consent: the verified token ------------------------------------------------------------------------------------

def _seconds(v: Any) -> float | None:
    """A claim's epoch seconds, or None when it is not a number."""
    return float(v) if isinstance(v, int | float) and not isinstance(v, bool) else None


def _token_problem(token: Any, *, nonce: str, identity: str, now_identity: str | None, asked: float) -> str | None:
    """None when this id_token is Globus's and proves the user's fresh yes to these terms; else why not. Everything is
    read from the VERIFIED claims."""
    if not token:
        return "The confirmation found carries no Globus token to verify."
    try:
        claims = verify_id_token(str(token))
    except Exception:  # noqa: BLE001 - any failure to verify is no consent
        return "The confirmation found does not verify as Globus's (its signature or audience)."
    if claims.get("nonce") != nonce:
        return "The confirmation found was signed in for other terms (its nonce)."
    if claims.get("sub") != identity or claims.get("sub") != now_identity:
        return "The confirmation found was signed in as another Globus identity than hpc-bridge's login."
    auth_time, iat, exp = _seconds(claims.get("auth_time")), _seconds(claims.get("iat")), _seconds(claims.get("exp"))
    if auth_time is None or auth_time < asked - SKEW_S:
        return "The confirmation found came from a sign-in older than the request (not a fresh login)."
    if iat is None or iat < asked - SKEW_S or (claims.get("exp") is not None and (exp is None or exp <= iat)):
        return ("The confirmation found has a token whose times do not fit (issued before the request, or expiring "
                "before it was issued).")
    return None


def _consent_problem(app: AppCtx, led: Ledger, row: dict[str, Any]) -> str | None:
    """None when a confirmation of this swarm proves the user's fresh yes to its recorded terms; else why not (the
    newest confirmation's reason)."""
    if terms_digest(json.loads(row["terms"])) != row["digest"]:
        return "The swarm's recorded terms are not the terms the user was shown (their digest)."
    confirms = led.swarm_confirms(row["id"])
    if not confirms:
        return "The user has not confirmed it yet."
    nonce, asked = confirm_nonce(row["id"], row["digest"]), float(row["requested_at"])
    now_identity = login_identity(app)
    problems = [_token_problem(c.get("id_token"), nonce=nonce, identity=row["identity"], now_identity=now_identity,
                               asked=asked) for c in reversed(confirms)]
    return None if None in problems else problems[0]


# ---- roles ----------------------------------------------------------------------------------------------------------

def _held(app: AppCtx) -> dict[str, dict[str, Any]]:
    """The swarms this process opened that are still open, each read again from the ledger: one closed elsewhere (the
    user's `hpc-bridge close`) or past its deadline (then closed here) no longer holds roles."""
    if not app.swarms:
        return {}
    led, now, live = batch.ledger_of(app), time.time(), {}
    for sid in list(app.swarms):
        row = led.swarm(sid)
        if row is not None and row["state"] == "open" and float(row.get("deadline_at") or 0.0) <= now:
            row = led.close_swarm(sid, reason="its deadline passed")
        if row is None or row["state"] != "open":
            app.swarms.pop(sid, None)
        else:
            live[sid] = row
    return live


def worker_refusal(app: AppCtx, agent: Agent) -> str | None:
    """While a swarm is open in this process, every agent but its coordinator is a worker, refused spend: the notice
    that says so (None: no swarm open, or this agent is a coordinator)."""
    live = _held(app)
    if not live or any(r["coordinator"] == agent.id for r in live.values()):
        return None
    sid = next(iter(live))
    return (f"Refused, nothing was started: swarm {sid} is open, and while it is open only its coordinator — the agent "
            "that asked for it — may start spend (a billed block, a job, a batch, a campaign, a handoff, another "
            f"swarm). Ask the coordinator. It ends the swarm with cancel(\"{sid}\"); the user can, with "
            f"`hpc-bridge close {sid}` in their own terminal.")


# ---- open_swarm, and its close --------------------------------------------------------------------------------------

def confirm_command(swarm_id: str) -> str:
    """The command the USER runs in their own terminal: this server's own console script (the plugin's venv), else
    this Python with the module; the state directory when it is not the default one."""
    exe = Path(sys.prefix) / "bin" / "hpc-bridge"
    if exe.is_file():
        base = f"{shlex.quote(str(exe))} confirm"
    else:
        base = f"{shlex.quote(sys.executable)} -m hpc_bridge.confirm"
    state = os.environ.get("HPC_BRIDGE_STATE_DIR", "").strip()
    return f"{base} {swarm_id}" + (f" --state-dir {shlex.quote(state)}" if state else "")


def _source_tree() -> Path | None:
    root = Path(__file__).resolve().parents[2]
    return root if (root / "pyproject.toml").is_file() else None


def _info(row: dict[str, Any], *, as_requested: bool = False) -> SwarmInfo:
    """The swarm as an answer shows it; `as_requested`: a swarm whose confirmation does not verify shows as still
    requested, whatever its row says."""
    if as_requested:
        return SwarmInfo(swarm_id=row["id"], state="requested", coordinator=row["coordinator"],
                         requested_at=float(row["requested_at"]))
    return SwarmInfo(swarm_id=row["id"], state=row["state"], coordinator=row["coordinator"],
                     requested_at=float(row["requested_at"]), opened_at=row.get("opened_at"),
                     deadline_at=row.get("deadline_at"))


def _answer(row: dict[str, Any], *, reason: str = "out_of_band", why: str = "") -> SwarmResult:
    """The open answer for an open (verified) swarm; else the question, the swarm shown as still requested."""
    terms = SwarmTerms.model_validate(json.loads(row["terms"]))
    sid = row["id"]
    if row["state"] == "open" and not why:
        return SwarmResult(phase="open", swarm=_info(row), terms=terms, digest=row["digest"], notice=(
            f"Swarm {sid} is open on the terms the user confirmed ({terms.request}; {terms.jobs} job(s); cap "
            f"{terms.cap:g} {terms.unit}; {terms.deadline_hours:g} h). Nothing is submitted yet: this build opens the "
            "swarm's budget only. While it is open only you, its coordinator, may start spend; other agents are "
            f"refused. End it with cancel(\"{sid}\")."))
    cmd = confirm_command(sid)
    tree = _source_tree()
    alt = f" (or, from the plugin's folder: uv run --directory {shlex.quote(str(tree))} hpc-bridge confirm {sid})" \
        if tree is not None else ""
    lead = f"{why} " if why else ""
    return SwarmResult(phase="needs_confirmation", reason=reason, swarm=_info(row, as_requested=True), terms=terms,
                       digest=row["digest"], confirm_command=cmd, notice=(
        f"{lead}Nothing is open or started. Show the user these terms — {terms.request}, {terms.jobs} job(s), worst "
        f"case {terms.worst_case:g} {terms.unit}, cap {terms.cap:g}, deadline {terms.deadline_hours:g} h — and ask "
        f"THEM to run, in their own terminal: {cmd}{alt}. It shows the terms and opens a Globus sign-in in their "
        "browser; a yes in this chat (confirm_spend) does not open a swarm. Then call open_swarm(swarm_id="
        f"\"{sid}\") to collect it."))


def _settle(app: AppCtx, led: Ledger, row: dict[str, Any], *, collect: bool) -> SwarmResult:
    """What a swarm is now, and the answer: past its deadline it is closed; it is open only while a confirmation
    verifies (checked on every answer that would say open); `collect` (open_swarm(swarm_id=…)) also opens a requested
    swarm whose confirmation verifies. A plain ask for a requested swarm does not open it."""
    sid = row["id"]
    if row["state"] == "open" and float(row.get("deadline_at") or 0.0) <= time.time():
        row = led.close_swarm(sid, reason="its deadline passed") or row
    if row["state"] == "closed":
        app.swarms.pop(sid, None)
        return SwarmResult(phase="refused", reason="closed", swarm=_info(row), notice=(
            f"Swarm {sid} is closed ({row.get('close_reason') or 'ended'}): ask for a new one with open_swarm."))
    if row["state"] == "requested" and not collect:
        return _answer(row)
    why = _consent_problem(app, led, row)
    if why is not None:
        app.swarms.pop(sid, None)   # a row that says open without a verifiable confirmation is not open
        no_confirmation = row["state"] == "requested" and not led.swarm_confirms(sid)
        return _answer(row, reason="out_of_band" if no_confirmation else "confirmation_invalid",
                       why=why + ("" if no_confirmation else " Ask the user to run the command again (a fresh "
                                                              "sign-in)."))
    if row["state"] == "requested":
        terms = json.loads(row["terms"])
        row = led.open_swarm(sid, deadline_at=time.time() + float(terms["deadline_hours"]) * 3600.0)
    app.swarms[sid] = {"coordinator": row["coordinator"], "deadline_at": row.get("deadline_at")}
    return _answer(row)


def open_swarm(app: AppCtx, agent: Agent, *, agents: Any = None, walltime: Any = None, nodes_per_agent: Any = 1,
               job_per_agent: Any = False, queue: Any = None, account: Any = None, cap: Any = None,
               deadline_hours: Any = None, swarm_id: Any = None) -> SwarmResult:
    """The tool's work: a new request (terms → needs_confirmation; the same request again is the same swarm), or —
    with `swarm_id` — the coordinator collecting the user's confirmation (open), never on a relayed yes."""
    if (why := worker_refusal(app, agent)) is not None:
        return SwarmResult(phase="refused", reason="swarm_worker", notice=why)
    led = batch.ledger_of(app)
    if swarm_id is not None:
        sid = str(swarm_id)
        row = led.swarm(sid) if SWARM_ID.match(sid) else None
        if row is None:
            return SwarmResult(phase="refused", reason="unknown_swarm", notice=(
                f"No swarm {sid!r} in the ledger: ask for one with open_swarm(agents=…, walltime=…)."))
        if row["coordinator"] != agent.id:
            return SwarmResult(phase="refused", reason="swarm_worker", notice=(
                f"Refused: swarm {sid} was asked for by another agent; only its coordinator collects it. Ask the "
                "coordinator."))
        return _settle(app, led, row, collect=True)
    if _no_facility_bound(app):
        return SwarmResult(phase="refused", reason="no_facility", notice=(
            "No facility is connected: connect_facility first, then ask for the swarm again. Nothing was recorded."))
    try:
        terms = terms_for(app, agents=agents, walltime=walltime, nodes_per_agent=nodes_per_agent,
                          job_per_agent=job_per_agent, queue=queue, account=account, cap=cap,
                          deadline_hours=deadline_hours)
    except SwarmRefusal as exc:
        return SwarmResult(phase="refused", reason=exc.reason, notice=f"{exc.notice}. Nothing was recorded.")
    identity = login_identity(app)
    if not identity:
        return SwarmResult(phase="refused", reason="no_login", notice=(
            "hpc-bridge holds no Globus login to bind the swarm's confirmation to: run authenticate (or "
            "connect_facility, which logs in), then ask for the swarm again. Nothing was recorded."))
    dumped = terms.model_dump(mode="json")
    row = led.ask_swarm(f"swm-{secrets.token_hex(6)}", facility=jobs.facility_key(app),
                        endpoint_id=app.state.endpoint_id, root_id=agent.root, coordinator=agent.id,
                        identity=identity, terms=dumped, digest=terms_digest(dumped), owner=batch.owner_of(app))
    return _settle(app, led, row, collect=False)


def close(app: AppCtx, agent: Agent, swarm_id: str) -> CancelResult:
    """cancel("swm-…"): the coordinator ends its swarm — its roles lift and its confirmations' tokens are deleted.
    Phase 2 submitted nothing for it, so nothing else ends. Another agent is refused (the user can close it with
    `hpc-bridge close`)."""
    led = batch.ledger_of(app)
    row = led.swarm(swarm_id) if SWARM_ID.match(swarm_id) else None
    if row is None:
        return CancelResult(id=swarm_id, status="refused", notice=f"No swarm {swarm_id!r} in the ledger.")
    if row["coordinator"] != agent.id:
        return CancelResult(id=swarm_id, status="refused", notice=(
            f"Refused: only the coordinator of {swarm_id} (the agent that asked for it) ends it with cancel. The user "
            f"can, with `hpc-bridge close {swarm_id}` in their own terminal."))
    led.close_swarm(swarm_id, reason="closed by its coordinator (cancel)")
    app.swarms.pop(swarm_id, None)
    return CancelResult(id=swarm_id, status="down", notice=(
        f"Swarm {swarm_id} is closed: nothing of it was submitted (this build opens a swarm's budget only), and the "
        "other agents are no longer refused."))
