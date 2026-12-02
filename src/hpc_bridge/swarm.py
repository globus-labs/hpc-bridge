"""Swarms, phase 2: the swarm's budget, opened only on the user's own confirmation (vault `Planned/Agent swarms.md`
§5–§8, §13 "Phase 2").

What it is: a swarm is several agents of one harness working through one hpc-bridge server, each wanting its own nodes.
`open_swarm` states what the swarm may start, in the scheduler's own words (the job line, nodes, walltime, queue,
account) and its worst case, and opens only after the USER confirms those exact terms in their own terminal —
`hpc-bridge confirm <swarm_id>`, a fresh Globus sign-in in their browser (hpc_bridge.confirm). A yes the agent relays
(confirm_spend) never opens one: a harness can run tool calls with no prompt, so a tool call proves nothing about the
user. While a swarm is open in this server, only the agent that asked for it (its coordinator) may start spend; every
other agent is refused. It ends at its deadline — its token's iat (the user's sign-in) plus the terms'
deadline_hours —, when its coordinator cancels it (`cancel("swm-…")`) or the user closes it (`hpc-bridge close`), or
when its confirmation no longer verifies. Phase 2 submits nothing: the swarm's jobs, their nodes and the agents'
assignments are phase 3.

Consent comes only from the Globus-signed id_token the user's sign-in returned, kept with the confirmation for the
swarm's life and deleted when it ends. Every time a swarm is taken to be open (opening it, collecting it again, asking
for it again) the token's signature, audience and issuer are verified (Globus's production Auth, pinned) and its own
claims are checked — identity, nonce, the token's iat; never the row's other columns or its state — and the terms are
hashed again against the digest the nonce binds. When Globus cannot be reached for that check nothing changes and the
answer says so. These are guard rails against a relayed or forged consent, not a boundary against an agent that holds
the user's own shell (D13).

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
from .ledger import SWARM_MAX_HOURS, Ledger
from .models import CancelResult, SwarmInfo, SwarmResult, SwarmTerms

MAX_DEADLINE_H = SWARM_MAX_HOURS   # 168 h, Aurora `capacity`'s walltime: the longest a swarm may run
SKEW_S = 300.0                     # how far Globus's clock (a token's iat) may differ from ours
GLOBUS_AUTH = "https://auth.globus.org"   # the only issuer a confirmation's token may come from (production Auth)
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
              queue: Any = None, account: Any = None, cap: Any = None, deadline_hours: Any = None,
              coordinator: str = "") -> SwarmTerms:
    """open_swarm's arguments, checked, as the swarm's terms — the coordinator's agent id among them, so the user's
    confirmation covers who asked. Refused by name (SwarmRefusal, `invalid`)."""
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
    return SwarmTerms(facility=jobs.facility_key(app), scheduler=jobs.scheduler_of(app), coordinator=coordinator,
                      agents=n_agents, nodes_per_agent=per_agent, job_per_agent=one_job_each, jobs=n_jobs,
                      nodes_per_job=per_job, walltime=wt, queue=spec.partition, account=spec.account,
                      request=_request_line(jobs.scheduler_of(app), per_job, wt, spec.partition, spec.account),
                      hours_per_agent=per_agent * wall_h, deadline_hours=deadline, cap=cap_v,
                      unit=app.charge_unit or jobs.UNIT, rate=rate, worst_case=worst, basis=basis, binds=BINDS)


def _coordinator(row: dict[str, Any]) -> str | None:
    """Who asked for the swarm: the coordinator in its signed terms (the row's column is only for lookups)."""
    c = json.loads(row["terms"]).get("coordinator")
    return c if isinstance(c, str) else None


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
    """The swarms this process opened that are still open: each read again from the ledger (one closed elsewhere — the
    user's `hpc-bridge close` — lifts its roles) and its deadline the one verified when it was opened here."""
    if not app.swarms:
        return {}
    led, now, live = batch.ledger_of(app), time.time(), {}
    for sid, held in list(app.swarms.items()):
        row = led.swarm(sid)
        if row is not None and row["state"] == "open" and float(held["deadline_at"]) <= now:
            row = led.close_swarm(sid, reason="its deadline passed")
        if row is None or row["state"] != "open":
            app.swarms.pop(sid, None)
        else:
            live[sid] = held
    return live


def _ends(sid: str) -> str:
    return (f"It ends with cancel(\"{sid}\") from its coordinator, or `hpc-bridge close {sid}` in the user's own "
            "terminal.")


def worker_refusal(app: AppCtx, agent: Agent) -> str | None:
    """While a swarm is open in this process, every agent but its coordinator is a worker, refused spend: the notice
    that says so (None: no swarm open, or this agent is a coordinator)."""
    live = _held(app)
    if not live or any(s["coordinator"] == agent.id for s in live.values()):
        return None
    sid = next(iter(live))
    return (f"Refused, nothing was started: swarm {sid} is open, and while it is open only its coordinator — the agent "
            "that asked for it — may start spend (a billed block, a job, a batch, a campaign, a handoff, another "
            f"swarm). Ask the coordinator. {_ends(sid)}")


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


def _info(row: dict[str, Any], *, as_requested: bool = False, deadline_at: float | None = None) -> SwarmInfo:
    """The swarm as an answer shows it; `as_requested`: one whose confirmation is not verified shows as requested,
    whatever its row says. `deadline_at`: the verified deadline (no column holds one)."""
    if as_requested:
        return SwarmInfo(swarm_id=row["id"], state="requested", coordinator=_coordinator(row) or "",
                         requested_at=float(row["requested_at"]))
    return SwarmInfo(swarm_id=row["id"], state=row["state"], coordinator=_coordinator(row) or "",
                     requested_at=float(row["requested_at"]), opened_at=row.get("opened_at"), deadline_at=deadline_at)


def _open_answer(row: dict[str, Any], deadline_at: float) -> SwarmResult:
    terms = SwarmTerms.model_validate(json.loads(row["terms"]))
    sid = row["id"]
    return SwarmResult(phase="open", swarm=_info(row, deadline_at=deadline_at), terms=terms, digest=row["digest"],
                       notice=(f"Swarm {sid} is open on the terms the user confirmed ({terms.request}; {terms.jobs} "
                               f"job(s); cap {terms.cap:g} {terms.unit}; until {_when(deadline_at)}). Nothing is "
                               "submitted yet: this build opens the swarm's budget only. While it is open only you, "
                               "its coordinator, may start spend; other agents are refused. End it with "
                               f"cancel(\"{sid}\")."))


def _when(t: float) -> str:
    return time.strftime("%Y-%m-%d %H:%M %Z", time.localtime(t))


def _question(row: dict[str, Any], *, reason: str = "out_of_band", why: str = "") -> SwarmResult:
    """needs_confirmation: the terms, their digest and the user's own step; the swarm shown as still requested."""
    terms = SwarmTerms.model_validate(json.loads(row["terms"]))
    sid = row["id"]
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
        f"\"{sid}\") to collect it." + (f" {_ends(sid)}" if reason == "confirmation_invalid" else "")))


def _closed(row: dict[str, Any], why: str) -> SwarmResult:
    sid = row["id"]
    return SwarmResult(phase="refused", reason="closed", swarm=_info(row), notice=(
        f"Swarm {sid} is closed ({why}): nothing of it was submitted. Ask for a new one with open_swarm — the user "
        "confirms it afresh."))


def _settle(app: AppCtx, led: Ledger, row: dict[str, Any], *, collect: bool) -> SwarmResult:
    """What a swarm is now, and the answer. A plain ask for a requested swarm asks the user. Otherwise its consent is
    verified: when Globus cannot be reached, nothing changes (its roles here too) and the answer says so; an open swarm
    whose confirmation no longer verifies, or whose time is up, is closed (it can be asked for again); a requested one
    opens on `collect` once a confirmation verifies. The deadline is the verified sign-in's, never a column's."""
    sid = row["id"]
    if row["state"] == "closed":
        app.swarms.pop(sid, None)
        return _closed(row, row.get("close_reason") or "ended")
    if row["state"] == "requested" and not collect:
        return _question(row)
    verdict, why, claims = _consent(app, led, row)
    if verdict == "unavailable":
        return SwarmResult(phase="refused", reason="globus_unreachable",
                           swarm=_info(row, as_requested=row["state"] != "open"),
                           notice=f"{why} Nothing changed: the swarm is as it was. Try again shortly. {_ends(sid)}")
    if verdict != "ok":
        app.swarms.pop(sid, None)
        if row["state"] == "open":   # an open swarm whose confirmation no longer verifies is closed
            led.close_swarm(sid, reason="its confirmation no longer verifies")
            return _closed(row, f"its confirmation no longer verifies: {why}")
        return _question(row, reason="out_of_band" if verdict == "none" else "confirmation_invalid",
                         why=why + ("" if verdict == "none" else " Ask the user to run the command again (a fresh "
                                                                 "sign-in)."))
    deadline = _deadline(claims, json.loads(row["terms"]))
    if deadline <= time.time():
        app.swarms.pop(sid, None)
        led.close_swarm(sid, reason="its deadline passed")
        return _closed(row, "its deadline passed")
    if row["state"] == "requested":
        row = led.open_swarm(sid)
    app.swarms[sid] = {"coordinator": _coordinator(row), "deadline_at": deadline}
    return _open_answer(row, deadline)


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
        if _coordinator(row) != agent.id:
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
                          deadline_hours=deadline_hours, coordinator=agent.id)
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
    if _coordinator(row) != agent.id:
        return CancelResult(id=swarm_id, status="refused", notice=(
            f"Refused: only the coordinator of {swarm_id} (the agent that asked for it) ends it with cancel. The user "
            f"can, with `hpc-bridge close {swarm_id}` in their own terminal."))
    led.close_swarm(swarm_id, reason="closed by its coordinator (cancel)")
    app.swarms.pop(swarm_id, None)
    return CancelResult(id=swarm_id, status="down", notice=(
        f"Swarm {swarm_id} is closed: nothing of it was submitted (this build opens a swarm's budget only), and the "
        "other agents are no longer refused."))
