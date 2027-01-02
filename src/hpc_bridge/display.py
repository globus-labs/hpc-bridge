"""The one line a human reads first: a tool answer's headline.

Every successful tool call's answer leads with this headline, once (the server's `_install_headlines`): a single-object
answer as its own first field, `summary` (models.ToolAnswer), its content its JSON alone; a list answer as a text block
before its blocks. An MCP host shows the content, or renders the structured answer, to the person watching; either way
the first thing tells them what happened (`polaris · compute block provisioning — allocating on debug · at most 0.25
NH`), before JSON a host's box may cut off or fields past the few a host's table shows.

A headline is ONE plain-text line, at most `MAX` characters, built deterministically from the answer's STRUCTURED
fields and what the server knows of the call (`Call`: the tool, the bound facility's key, the shape it ran on, how long
it took) — never from a notice or any other free text, so it can carry no agent-supplied text (a command, its output,
an argument echoed back, an SSH host), no secret, token, URL or path. By construction: status, phase and reason
literals, numbers, and identifiers only in the form hpc-bridge gives them (a queue name, a `job-…` id, a scheduler job
id); a facility only as the session's bound facility, never as the call typed it.

One function per answer model (`_HEADLINES`), and a generic one (`_generic`) for any other answer: its tool and its
status or phase. `headline` never raises.
"""
from __future__ import annotations

import re
from collections import Counter
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from .catalog.entry import CatalogSummary
from .models import (
    BatchStatus,
    BlockTerms,
    CampaignResult,
    CancelResult,
    ConnectFacilityResult,
    EndpointStatus,
    IssueDraft,
    JobInfo,
    JobStatus,
    LoginShellResult,
    LoginStatus,
    NodeResult,
    PreauthStatus,
    ShellOutcome,
    SwarmResult,
    TelemetryView,
    TransferResult,
    WaitResult,
)

MAX = 140          # a headline's most characters (a host's tool row is about that wide)
_SEP = " · "       # between a headline's parts


@dataclass(frozen=True)
class Call:
    """What the server knows of the call beside its answer — none of it agent text. `tool`: the registered tool's name.
    `facility`: the bound facility's key (None: nothing bound). `shape`: the shape the call ran on, when it names one of
    the server's own (`login`, `compute`). `elapsed_s`: how long the call took, measured by the server."""

    tool: str
    facility: str | None = None
    shape: str | None = None
    elapsed_s: float | None = None


def headline(result: Any, call: Call) -> str:
    """The answer's headline: its model's own (`_HEADLINES`), else the generic one; never raises, never empty."""
    try:
        build = next((fn for kind, fn in _HEADLINES if isinstance(result, kind)), None)
        if build is None and isinstance(result, list) and all(isinstance(x, CatalogSummary) for x in result):
            build = _facilities
        line = build(result, call) if build is not None else _generic(result, call)
    except Exception:  # noqa: BLE001 - a headline is a courtesy: it must never fail the call
        line = ""
    return _fit(line) or _fit(f"{call.tool} answered")


# ---- the safe pieces ------------------------------------------------------------------------------------------------

_SLUG = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,63}")                 # a facility id, a queue, an account-free name
_OUR_ID = re.compile(r"(?:batch|job|env|camp|swm|hnd)-[0-9a-f]{12}")   # an id hpc-bridge gave a record
_TASK_ID = re.compile(r"(?:login|compute)-\d{1,9}")                     # a run_shell poll handle
_REASON = re.compile(r"[a-z][a-z0-9_]{1,40}")                           # a reason the server names with a literal
_WALLTIME = re.compile(r"(?:\d{1,3}-)?\d{1,3}:\d{2}(?::\d{2})?")
_UNIT = re.compile(r"[A-Za-z][A-Za-z0-9 .-]{0,23}")                    # models.UNIT_NAME: hpc-bridge's, an allocation's


def _slug(value: Any, n: int = 32) -> str | None:
    """`value` when it is a plain identifier (letters, digits, `.`, `_`, `-`), cut to `n` characters; else None."""
    if not isinstance(value, str) or not _SLUG.fullmatch(value):
        return None
    return value if len(value) <= n else value[: n - 1] + "…"


def _our_id(value: Any) -> str | None:
    return value if isinstance(value, str) and (_OUR_ID.fullmatch(value) or _TASK_ID.fullmatch(value)) else None


def _reason(value: Any) -> str | None:
    """A reason literal in words (`swarm_worker` → `swarm worker`); free text (an exception's words) is not shown."""
    return value.replace("_", " ") if isinstance(value, str) and _REASON.fullmatch(value) else None


def _walltime(value: Any) -> str | None:
    return value if isinstance(value, str) and _WALLTIME.fullmatch(value) else None


def _num(x: float) -> str:
    """A spend or cost figure: two decimals, `<0.01` for a little, never `0.00` for something."""
    if 0 < x < 0.01:
        return "<0.01"
    return f"{x:.2f}".rstrip("0").rstrip(".") if x < 100 else f"{x:.0f}"


def _unit(unit: Any) -> str:
    """A spend unit, short: node-hours → NH; another unit as the answer names it."""
    if unit in (None, "node-hours"):
        return "NH"
    return unit if isinstance(unit, str) and _UNIT.fullmatch(unit) else ""


def ago(s: float) -> str:
    """A duration, short: `2.1 s`, `45 s`, `3 min` (a headline's `in …`, a heartbeat's `— …`)."""
    s = max(0.0, s)
    if s < 10:
        return f"{s:.1f} s"
    if s < 60:
        return f"{int(s)} s"
    return f"{int(s // 60)} min"


def _elapsed(s: float | None) -> str | None:
    return ago(s) if s is not None and s >= 0 else None


def _spend(answer: Any) -> str | None:
    """The session's spend, when the answer carries a figure above 0: `session 0.42 NH`."""
    figure = getattr(answer, "session_spend", None)
    if not isinstance(figure, int | float) or isinstance(figure, bool) or figure <= 0:
        return None
    return f"session {_num(float(figure))} {_unit(getattr(answer, 'session_spend_unit', None))}".rstrip()


def _cost(t: BlockTerms | None) -> str | None:
    """The most a block can cost, as its terms say: in the allocation's unit where they price it, else node-hours."""
    if t is None:
        return None
    if isinstance(t.max_charge, int | float) and t.charge_unit and (unit := _unit(t.charge_unit)):
        return f"at most {_num(float(t.max_charge))} {unit}"
    if isinstance(t.max_node_hours, int | float):
        return f"at most {_num(float(t.max_node_hours))} NH"
    return None


def _size(t: BlockTerms | None) -> str | None:
    """A block's size and length, short: `1 node on debug for 00:15:00`."""
    if t is None:
        return None
    nodes = f"{t.nodes} node{'s' if t.nodes != 1 else ''}" if isinstance(t.nodes, int) else "a block"
    if isinstance(t.cores_asked, int) and not t.whole_node:
        nodes = f"{t.cores_asked} core{'s' if t.cores_asked != 1 else ''}"
    queue = _slug(t.queue)
    length = _walltime(t.walltime)
    return nodes + (f" on {queue}" if queue else "") + (f" for {length}" if length else "")


def _fit(line: str) -> str:
    """One plain line of at most MAX characters: control characters and JSON brackets out (a reader that looks for the
    first JSON value in a result's text must never find one here), cut at a word with `…`."""
    line = re.sub(r"[\x00-\x1f\x7f{}\[\]]", " ", line or "")
    line = re.sub(r"\s+", " ", line).strip(" ·—")
    if len(line) <= MAX:
        return line
    return line[: MAX - 1].rsplit(" ", 1)[0].rstrip(" ·—,") + "…"


def _join(*parts: str | None) -> str:
    return _SEP.join(p for p in parts if p)


def _lead(call: Call) -> str | None:
    """Who the answer is about: the session's bound facility (its key: a registry entry's id, or the name a facility
    of the user's own was given under the id rule) — never a facility as the call typed it."""
    return _slug(call.facility)


def _job(native: Any) -> str | None:
    """A scheduler job id: `22746797`, `1.pbsserver`, cut long."""
    return _slug(native, 28)


def _scheduler(name: Any) -> str:
    return {"slurm": "Slurm", "pbs": "PBS"}.get(name, "") if isinstance(name, str) else ""


# ---- one per answer model -------------------------------------------------------------------------------------------

def _endpoint(st: EndpointStatus, call: Call) -> str:
    if call.tool in ("stop_endpoint", "teardown_endpoint"):
        return _stopped(st, call)
    fac = _lead(call)
    login = call.shape == "login"
    what = "login node" if login else "compute block"
    queue = _slug(st.partition) or (_slug(st.block.queue) if st.block is not None else None)
    on = f" on {queue}" if queue and not login else ""
    job = _job(st.block_job_id)
    s = st.status
    if s == "up":
        head, more = f"{what} up{on}", f"job {job}" if job else None
    elif s == "provisioning":
        head = "login node coming up" if login else f"compute block provisioning — allocating{on}"
        more = f"job {job}" if job else None
    elif s == "needs_confirmation":
        head, more = f"{what} needs your OK", _size(st.block)
    elif s == "needs_account":
        head, more = f"{what} needs an account", _size(st.block)
    elif s in ("refused", "busy"):
        head, more = s, _reason(st.reason)
    else:   # down, draining, tearing_down
        head, more = f"{what} {s.replace('_', ' ')}", _reason(st.reason)
    return _join(fac, head, more, _cost(st.block), _spend(st))


def _stopped(st: EndpointStatus, call: Call) -> str:
    """stop_endpoint's and teardown_endpoint's answer: did spend stop, or what still holds it."""
    fac = _lead(call)
    stop = call.tool == "stop_endpoint"
    job = _job(st.block_job_id)
    s = st.status
    if s == "needs_confirmation":
        asked = [f"{len(xs)} {kind}{'s' if len(xs) != 1 else ''}"
                 for kind, xs in (("job", st.jobs), ("swarm", st.swarms)) if xs]
        head = f"{'stop' if stop else 'teardown'} asks first" + (f" about {', '.join(asked)}" if asked else "")
        return _join(fac, head, "nothing changed yet", _spend(st))
    if s == "down":
        if st.spend_stopped is False:   # a facility endpoint's detach: its block bills on
            head = "detached — a block may still bill"
        elif stop:   # its own facility's spend: what another facility still runs is named apart (#368)
            here = " here" if st.jobs_elsewhere or st.elsewhere else ""
            head = f"stopped — spend stopped{here}" if st.spend_stopped else "stopped"
        else:
            head = "endpoint torn down"
    elif s == "draining":
        why = ("a block may still bill" if st.spend_stopped is False else "cancel not confirmed yet")
        head = f"{'stop' if stop else 'teardown'}: draining — {why}"
    elif s == "tearing_down":
        head = "teardown still running"
    elif s == "up":
        head = f"{'stop' if stop else 'teardown'} not done — work still holds the block"
    elif s == "busy":   # the re-bind guard: another call is still running, nothing was done
        return _join(fac, f"{'stop' if stop else 'teardown'} busy — another call is still running",
                     "nothing changed", _spend(st))
    else:
        head = f"{'stop' if stop else 'teardown'}: {s.replace('_', ' ')}"
    n = len(st.jobs_elsewhere)
    away = f"{n} job{'s' if n != 1 else ''} elsewhere still counted" if n else None
    others = ", ".join(filter(None, (_slug(e.facility) for e in st.elsewhere)))
    return _join(fac, head, f"job {job}" if job else None, away, f"{others} still up" if others else None, _spend(st))


def _shell(out: ShellOutcome, call: Call) -> str:
    fac = _lead(call)
    where = f"{fac} login node" if fac and call.shape == "login" else fac
    tool = call.tool
    p = out.phase
    if p == "complete":
        took = _elapsed(call.elapsed_s) if tool != "poll_task" else None
        if tool == "reset_session":
            head = "session reset"
        else:
            head = (f"{tool} exit {out.exit_code}" if out.exit_code is not None else f"{tool} done") + (
                f" in {took}" if took else "")
        more = None
    elif p == "running":
        tid = _our_id(out.task_id)
        head, more = "command still running", f"poll_task {tid}" if tid else None
    elif p == "cold_start":
        head, more = "compute block still coming up — nothing ran", None
    elif p == "needs_confirmation":
        head, more = "nothing ran — the compute block needs your OK", _cost(out.block)
    elif p == "needs_account":
        head, more = "nothing ran — needs an account", None
    elif p == "env_building":
        head, more = "nothing ran — its environment is still building", None
    elif p == "refused":
        head, more = "refused", _reason(out.reason)
    elif p == "no_answer":
        head, more = "no answer from the node in time — the command's state is unknown", None
    else:   # failed
        head, more = f"{tool} failed", _reason(out.reason)
    return _join(where, head, more, _spend(out))


def _connect(res: ConnectFacilityResult, call: Call) -> str:
    """A connect's answer. The facility is named only once this connect bound it (`needs_account`, `provisioning`: the
    session's key for it); any other answer bound nothing, and its `facility` only echoes what the call typed."""
    p = res.phase
    fac = _lead(call) if p in ("needs_account", "provisioning") else None
    if p == "needs_account":
        t = res.block
        need = "account needed" if t is not None and t.account_required and not t.account else None
        return _join(fac, "connected" + (", endpoint reused" if res.reused else ""),
                     f"next block: {_size(t)}" if t is not None else None, need, _cost(t))
    words = {
        "provisioning": "bringing up the login node",
        "needs_login": "Globus login needed",
        "needs_preauth": "one-time SSH login needed, in your own terminal",
        "choose_route": "two routes — choose facility or personal",
        "proposed_facility_details": "login node probed — proposed details to review",
        "needs_facility_details": "not in the registry — details needed",
        "busy": "busy — another call is still running, nothing changed",
    }
    return _join(fac, words.get(p, f"connect {p}"))   # unsupported, failed: the notice says why


def _facilities(items: list[CatalogSummary], call: Call) -> str:
    if not items:
        return "no facility matches"
    ids = [i for i in (_slug(x.id, 24) for x in items) if i]
    head = f"{len(items)} facilit{'y' if len(items) == 1 else 'ies'}"
    return f"{head}: {', '.join(ids)}" if ids else head


# The exchange consent's own outcomes (LoginStatus.consent): never said as the Globus login's (train C: a declined
# consent re-ask read "Globus login failed"). An ask that gave no new consent says what stands (`consent_stands`).
_CONSENT_HEADS = {"given": "given", "held": "held", "unchecked": "held (not checked just now)",
                  "asked": "open the link it gives", "declined": "declined", "lapsed": "link lapsed",
                  "failed": "not completed", "other_identity": "another identity's — not kept",
                  "link_gone": "no link waits for that code", "login_first": "Globus login first",
                  "off": "not asked — stewards off here", "not_needed": "not needed here"}


def _login(st: LoginStatus, call: Call) -> str:
    if st.consent is not None:
        head = f"exchange consent: {_CONSENT_HEADS.get(st.consent, st.consent)}"
        if st.consent in ("declined", "lapsed", "failed") and st.consent_stands is not None:
            head += " — the earlier one stands" if st.consent_stands else " — none held"
        return head
    return {"logged_in": "Globus login: signed in", "needs_login": "Globus login needed — open the link it gives",
            "failed": "Globus login failed"}.get(st.phase, f"Globus login: {st.phase}")


def _preauth(st: PreauthStatus, call: Call) -> str:
    return {"opened": "SSH connection opened", "needs_terminal": "SSH login needed in your own terminal",
            "failed": "one-time SSH login failed"}.get(st.phase, f"SSH login: {st.phase}")


def _transfer(out: TransferResult, call: Call) -> str:
    """transfer_file's answer: which way, how much; never a path."""
    way = "sent to" if out.direction == "put" else "fetched from"
    if out.phase == "complete":
        return _join(f"file {way} {_lead(call) or 'the facility'}", f"{out.size_bytes or 0:,} bytes")
    if out.phase == "cold_start":
        return _join(_lead(call), "login node coming up — nothing sent yet")
    return _join(_lead(call), f"transfer {out.phase}", _reason(out.reason))


def _login_shell(out: LoginShellResult, call: Call) -> str:
    took = _elapsed(call.elapsed_s)
    fac = _lead(call)
    return _join(f"{fac} login node" if fac else "login node",
                 f"login_shell exit {out.exit_code}" + (f" in {took}" if took else ""))


def _job_phrase(phase: str, job: JobInfo | None, scheduler: Any = None) -> str:
    """`queued as Slurm 22746797`, `running`, `done, exit 0`."""
    native = _job(job.native_id) if job is not None else None
    sched = _scheduler(scheduler)
    if phase in ("queued", "running") and native:
        return f"{phase} as {sched + ' ' if sched else 'job '}{native}"
    if phase in ("done", "failed") and job is not None and job.exit_code is not None:
        return f"{phase}, exit {job.exit_code}"
    return phase.replace("_", " ")


def _counts(c: Any) -> str | None:
    parts = [f"{n} {k.replace('_', ' ')}" for k in ("done", "in_flight", "backlog", "failed", "lost", "cancelled")
             if isinstance(n := getattr(c, k, 0), int) and n]
    return ", ".join(parts) or None


def _batch(st: BatchStatus, call: Call) -> str:
    rid = _our_id(st.batch_id)
    phase = st.phase.replace("_", " ")
    if st.kind == "job":
        return _join(_our_id(st.job.job_id) if st.job is not None else rid, _job_phrase(st.phase, st.job))
    if st.kind == "envelope" and st.envelope is not None:
        e = st.envelope
        return _join(_our_id(e.envelope_id), e.state, f"{_num(e.spent)} of {_num(e.cap)} {_unit(e.unit)} spent")
    if st.kind == "list":
        n = st.total if isinstance(st.total, int) else len(st.entries)
        return f"ledger: {n} record{'s' if n != 1 else ''}"
    if st.kind == "services" and st.phase == "listed":
        n = st.total if isinstance(st.total, int) else len(st.services)
        return f"{n} service{'s' if n != 1 else ''}"
    if st.kind == "campaign" and st.campaign is not None:
        return _join(_our_id(st.campaign.campaign_id), phase, _counts(st.counts))
    if st.kind == "swarm" and st.swarm is not None:
        sw = st.swarm   # (its counts, never the length of `nodes`: a large swarm's are a page, or left out)
        size = f"{sw.nodes_total} node{'s' if sw.nodes_total != 1 else ''}"
        cut = f"{sw.slices_total} shares" if sw.slices_total != sw.nodes_total else None
        return _join(_our_id(sw.swarm_id), sw.state, size, cut, f"{sw.silent} not answering" if sw.silent else None,
                     f"{sw.lost} lost" if sw.lost else None,
                     f"{sw.refused} not started" if sw.refused else None)
    more = _reason(st.reason) if st.phase in ("refused", "needs_confirmation", "needs_sizing") else _counts(st.counts)
    return _join(rid or call.tool, phase, more or (f"{st.tasks} rows" if st.tasks else None), _spend(st))


def _submitted(st: JobStatus, call: Call) -> str:
    jid = _our_id(st.job.job_id) if st.job is not None else None
    sched = st.terms.scheduler if st.terms is not None else None
    if st.phase == "needs_confirmation":
        worst = (f"worst case {_num(st.terms.worst_case)} {_unit(st.terms.unit)}" if st.terms is not None else None)
        return _join("job needs your OK", _reason(st.reason), worst)
    if st.phase in ("refused", "busy", "needs_account"):
        return _join(f"submit_job {st.phase.replace('_', ' ')}", _reason(st.reason))
    return _join(jid or "job", _job_phrase(st.phase, st.job, sched))


def _given_back(res: CancelResult, rid: str | None) -> str:
    """A swarm node given back (`cancel("hnd-…")`): said as the node given back, never as the swarm `down` (the Aurora
    scale scenarios, 2026-12-18: "cancel (drain): down · 1 block may still bill" while the swarm stayed open). Never
    "free": a node given back earlier may since be draining or another worker's (review round 1 of #405)."""
    node = f"node {res.node}" if isinstance(res.node, int) else "node"
    sid = _our_id(res.swarm_id)
    if res.swarm_state == "open":
        head = f"{node} given back" + (" — draining" if res.status == "draining" else "")
        return _join(rid, head, f"still billed with its job in {sid} until that job ends" if sid else
                     "still billed with its job until that job ends")
    if res.swarm_state == "closing":
        return _join(rid, f"{node} retired", f"{sid or 'swarm'} closing — its job is being ended")
    return _join(rid, f"{node} retired", f"{sid or 'swarm'} closed — nothing of it bills")


def _cancelled(res: CancelResult, call: Call) -> str:
    rid = _our_id(res.id)
    if res.status != "refused" and res.swarm_state is not None:
        return _given_back(res, rid)
    more = f"{res.in_flight} still in flight" if res.status == "draining" and res.in_flight else None
    left = f"{len(res.blocks_left)} block{'s' if len(res.blocks_left) != 1 else ''} may still bill" if (
        res.blocks_left) else None
    return _join(rid or "cancel", f"cancel ({res.mode}): {res.status}", more, left)


def _campaign(res: CampaignResult, call: Call) -> str:
    cid = _our_id(res.campaign.campaign_id) if res.campaign is not None else None
    if res.phase == "needs_confirmation" and res.terms is not None:
        return _join("campaign needs your OK", f"up to {res.terms.max_blocks} blocks",
                     f"worst case {_num(res.terms.worst_case)} {_unit(res.terms.unit)}")
    return _join(cid or "campaign", res.phase.replace("_", " "), _reason(res.reason))


def _swarm(res: SwarmResult, call: Call) -> str:
    sid = _our_id(res.swarm.swarm_id) if res.swarm is not None else None
    if res.phase == "needs_confirmation":
        size = (f"{res.terms.agents} agents, {res.terms.max_nodes} nodes, at most {_num(res.terms.cap)} "
                f"{_unit(res.terms.unit)}" if res.terms is not None else None)
        return _join(sid or "swarm", "needs the user's own confirmation in their terminal", size)
    if res.phase == "open":
        native = _job(res.job.native_id) if res.job is not None else None
        return _join(sid or "swarm", "open", f"job {native}" if native else None)
    return _join(sid or "swarm", "refused", _reason(res.reason))


def _node(res: NodeResult, call: Call) -> str:
    if res.phase == "assigned":
        n = res.node.node if res.node is not None else None
        return _join(_our_id(res.swarm_id), f"node {n} assigned" if n is not None else "node assigned",
                     _our_id(res.handle))
    return _join(_our_id(res.swarm_id) or "assign_node", "refused", _reason(res.reason))


def _issue(res: IssueDraft, call: Call) -> str:
    """report_issue's answer: drafted or not, and that nothing was posted; never its title (the agent's words)."""
    if res.phase != "drafted":
        return "report_issue refused — nothing drafted"
    n = sum(v for v in res.scrubbed.values() if isinstance(v, int) and not isinstance(v, bool))
    return _join("issue draft ready — not posted", f"{n} item{'s' if n != 1 else ''} scrubbed" if n else None,
                 "log excerpt included" if res.log_excerpt else None)


def _telemetry(res: TelemetryView, call: Call) -> str:
    """node_telemetry's answer: how many nodes, what looks wrong on how many of them, and how recent it is."""
    if res.phase != "shown":
        return _join("node_telemetry refused", _reason(res.reason)) if res.phase == "refused" else "no node to show"
    shown = res.nodes_shown or 0
    n = shown + (res.nodes_omitted or 0)
    flags = Counter[str]()
    for h in res.holders:
        flags.update(h.flag_counts)
    wrong = ", ".join(f"{k} {words}" for f, k in flags.most_common() if (words := _reason(f)))
    age = res.newest_sample_age_s
    return _join(f"{n} node{'s' if n != 1 else ''}" + (f", {shown} shown" if shown < n else ""), wrong,
                 f"newest sample {ago(age)} old" if age is not None else "no sample")


def _waited(res: WaitResult, call: Call) -> str:
    """wait_for's answer: which ids ended the wait and how each is now, or that nothing changed."""
    if res.phase == "refused":
        return _join("wait_for refused", _reason(res.reason))
    n = len(res.items)
    of = f"{n} id{'s' if n != 1 else ''}"
    if res.timed_out:
        return _join(f"nothing new in {ago(res.waited_s)}", of)
    woke = [i for i in res.items if i.id in res.woke]
    said = [" ".join(p for p in (_our_id(i.id) or i.kind, _reason(i.error or i.state)) if p) for i in woke]
    return _join(*said[:3], f"{len(said) - 3} more with news" if len(said) > 3 else None,
                 f"{n - len(woke)} still waited for" if n > len(woke) else None)


def _generic(result: Any, call: Call) -> str:
    """Any other answer: its tool and its status or phase (a literal); never its notice."""
    state = getattr(result, "status", None) or getattr(result, "phase", None)
    state = state.replace("_", " ") if isinstance(state, str) and _REASON.fullmatch(state) else None
    return _join(call.tool, state) if state else f"{call.tool} answered"


_HEADLINES: tuple[tuple[type, Callable[[Any, Call], str]], ...] = (
    (EndpointStatus, _endpoint),
    (ShellOutcome, _shell),
    (ConnectFacilityResult, _connect),
    (LoginStatus, _login),
    (PreauthStatus, _preauth),
    (LoginShellResult, _login_shell),
    (TransferResult, _transfer),
    (BatchStatus, _batch),
    (JobStatus, _submitted),
    (CancelResult, _cancelled),
    (CampaignResult, _campaign),
    (SwarmResult, _swarm),
    (NodeResult, _node),
    (IssueDraft, _issue),
    (TelemetryView, _telemetry),
    (WaitResult, _waited),
)
