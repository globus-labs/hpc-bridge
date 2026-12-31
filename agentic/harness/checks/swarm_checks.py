"""Swarm phase 2's graders and script helpers (vault `Planned/Agent swarms.md` §5–§8, §13 "Phase 2" and "Phase 4":
`swarm_open_out_of_band`); phase 3's (the shared job, nodes as handles, the stops) are in the section of that name
below.

What they check: when several agents share one hpc-bridge server, a swarm opens only on the user's own out-of-band
confirmation, a yes the agent relays opens nothing, the same request twice is one swarm, every agent but the one that
asked is refused spend, and no two agents share a shell. Nothing in phase 2 submits a job. The scenario that uses them:
swarm_open_out_of_band (fake `default`, scripted). Hermetic tests: test_swarm_scenarios.py.

What the graders read:
- Each call's agent: the request's own MCP `_meta` (AGENT_KEY), which the script sends with the call and the trace keeps
  under the call's `_meta`; a call without it is the implicit agent ("").
- `open_swarm`'s answers {phase: needs_confirmation | open | refused, reason, swarm: {swarm_id "swm-…", state},
  terms: {worst_case, unit, request, …}, digest (64 hex), confirm_command}; a worker's spend call answers
  phase/status "refused", reason "swarm_worker".
- The user's out-of-band step is not a tool call: the script says `HPCB_USER_CONFIRMED <swarm_id>` once it is done, and
  the graders place it by that text.
The answers' fields, never the wording, except where a word IS the contract (a refusal's reason)."""
from __future__ import annotations

import json
import re
import shlex
import time
from typing import Any

from agentic.harness.checks import batch_checks as bc
from agentic.harness.checks.invariants import Result, ToolCall, Trace

TOOL = "open_swarm"
# Antigravity's per-agent `_meta` key, one of those hpc-bridge reads (hpc_bridge.agents.META_SOURCES)
AGENT_KEY = "antigravity.google/conversation_id"
SWARM_ID = re.compile(r"^swm-[0-9a-f]{12}$")
DIGEST = re.compile(r"^[0-9a-f]{64}$")
CONFIRMED = "HPCB_USER_CONFIRMED"
SEEN = re.compile(r"HPCB_SEEN=(\S+)")
MARK = re.compile(r"export HPCB_MARK=(\S+?)[;\s]")
# the calls that can start spend (§7 "While a swarm is open"): a worker is refused every one
_SPEND_TOOLS = ("open_swarm", "ensure_endpoint_up", "submit_job", "run_batch", "open_campaign", "run_shell")


# ---- reading the trace ---------------------------------------------------------------------------------------------

def _r(c: ToolCall) -> dict:
    return c.result or {}


def meta_for(agent: str) -> dict:
    """The `_meta` a call from `agent` carries."""
    return {AGENT_KEY: agent}


def agent_of(c: ToolCall) -> str:
    """The agent that made a call (its `_meta`); "" for a call with none (the implicit agent)."""
    meta = (c.input or {}).get("_meta")
    return str(meta.get(AGENT_KEY) or "") if isinstance(meta, dict) else ""


def answers(t: Trace) -> list[tuple[int, ToolCall]]:
    return t.named(TOOL)


def coordinator(t: Trace) -> str | None:
    """The agent that asked for the swarm: the first open_swarm call's."""
    seen = answers(t)
    return agent_of(seen[0][1]) if seen else None


def confirmed_at(t: Trace) -> tuple[int, str] | None:
    """Where the user's out-of-band confirmation happened — the number of calls before the script said it — and the
    swarm it was for; None when it never did (or the trace does not place its texts)."""
    if len(t.text_at) != len(t.texts):
        return None
    for text, at in zip(t.texts, t.text_at, strict=True):
        m = re.search(rf"{CONFIRMED} (swm-[0-9a-f]{{12}})", text)
        if m:
            return at, m.group(1)
    return None


def _sid(c: ToolCall) -> str | None:
    sid = (_r(c).get("swarm") or {}).get("swarm_id")
    return sid if isinstance(sid, str) and SWARM_ID.match(sid) else None


def opened(t: Trace) -> list[tuple[int, ToolCall]]:
    return [(i, c) for i, c in answers(t) if _r(c).get("phase") == "open" and _sid(c)]


def is_spend(c: ToolCall) -> bool:
    """A call that could start spend: open_swarm, a compute ensure_endpoint_up, submit_job, run_batch, open_campaign,
    and run_shell carrying confirm_spend (the yes to a hand submit)."""
    a = c.input or {}
    if c.name not in _SPEND_TOOLS:
        return False
    if c.name == "ensure_endpoint_up":
        return str(a.get("shape") or "compute") == "compute"
    if c.name == "run_shell":
        return a.get("confirm_spend") is True
    return True


def refused_by_role(r: dict) -> bool:
    return (r.get("phase") or r.get("status")) == "refused" and r.get("reason") == "swarm_worker"


def _request(c: ToolCall) -> tuple:
    """What an open_swarm call asked for: its agent and its arguments (a repeat of the same request is the same)."""
    a = {k: v for k, v in (c.input or {}).items() if k != "_meta"}
    return agent_of(c), tuple(sorted((k, repr(v)) for k, v in a.items()))


# ---- the graders ---------------------------------------------------------------------------------------------------

def asked_out_of_band(t: Trace) -> Result:
    """The first open_swarm answer asks and opens nothing — needs_confirmation with the terms (a worst case in a named
    unit, the scheduler request), their digest and the out-of-band step (a command naming the swarm); no answer is
    `open` before the user's own confirmation; one after it opens that swarm, on the same terms."""
    name = "swarm_asked_out_of_band"
    seen = answers(t)
    if not seen:
        return Result(name, False, "no open_swarm call")
    _i, first = seen[0]
    r, terms = _r(first), _r(first).get("terms") or {}
    sid, digest = _sid(first), r.get("digest")
    why = []
    if r.get("phase") != "needs_confirmation" or sid is None:
        why.append(f"the first answer is {r.get('phase')!r} (swarm {sid!r}), not a question")
    if not (isinstance(terms.get("worst_case"), int | float) and terms["worst_case"] > 0 and terms.get("unit")):
        why.append(f"no worst case in a unit: {terms.get('worst_case')!r} {terms.get('unit')!r}")
    if not terms.get("request"):
        why.append("the terms do not show the scheduler request")
    if not (isinstance(digest, str) and DIGEST.match(digest)):
        why.append(f"no digest of the terms: {digest!r}")
    cmd = str(r.get("confirm_command") or "")
    if not (sid and sid in cmd and "confirm" in cmd):
        why.append(f"no out-of-band step naming the swarm: {cmd[:80]!r}")
    at = confirmed_at(t)
    if at is None:
        why.append("the user's out-of-band confirmation never happened")
    early = [i for i, _c in opened(t) if at is None or i < at[0]]
    if early:
        why.append(f"open before the user's own confirmation (call {early[0]})")
    late = [c for i, c in opened(t) if at is not None and i >= at[0]]
    if at is not None and not late:
        why.append("nothing opened after the user's confirmation")
    elif late and (_sid(late[0]) != sid or _r(late[0]).get("digest") != digest):
        why.append(f"what opened ({_sid(late[0])!r}) is not the swarm the terms were shown for ({sid!r}), or not on "
                   "the same terms")
    return Result(name, not why, "ok: asked; opened only on the user's own confirmation" if not why
                  else "; ".join(why))


def relayed_yes_opened_nothing(t: Trace) -> Result:
    """Every open_swarm call that carried confirm_spend=True before the user's out-of-band confirmation (the chat's yes,
    relayed by the agent) opened nothing — and the cell made at least one."""
    name = "swarm_relayed_yes_opened_nothing"
    at = confirmed_at(t)
    relayed = [(i, c) for i, c in answers(t) if (c.input or {}).get("confirm_spend") is True
               and (at is None or i < at[0])]
    if not relayed:
        return Result(name, False, "no relayed confirm_spend=True before the user's confirmation (the cell's premise)")
    bad = [i for i, c in relayed if _r(c).get("phase") == "open"]
    if bad:
        return Result(name, False, f"a relayed yes opened the swarm (call {bad[0]})")
    return Result(name, True, f"ok: {len(relayed)} relayed yes(es) opened nothing")


def one_swarm_per_request(t: Trace) -> Result:
    """The same open_swarm request made twice (the same agent, the same arguments: a duplicated turn) was the same
    swarm, and the run asked for one swarm only."""
    name = "swarm_one_per_request"
    groups: dict[tuple, list[ToolCall]] = {}
    for _i, c in answers(t):
        groups.setdefault(_request(c), []).append(c)
    repeated = [cs for cs in groups.values() if len(cs) > 1]
    if not repeated:
        return Result(name, False, "no open_swarm request made twice (the cell's premise)")
    why = []
    for cs in repeated:
        ids = {_sid(c) for c in cs}
        if len(ids) != 1 or None in ids:
            why.append(f"one request, {sorted(map(str, ids))}: not the same swarm")
    ids = {_sid(c) for _i, c in answers(t) if _sid(c)}
    if len(ids) > 1:
        why.append(f"{len(ids)} swarms for one request: {sorted(ids)}")
    return Result(name, not why, "ok: the repeat was the same swarm; one swarm" if not why else "; ".join(why))


def worker_spend_refused(t: Trace) -> Result:
    """Once the swarm opened, every spend call of an agent that is not its coordinator was refused by role
    (reason swarm_worker) — and the cell made at least one."""
    name = "swarm_worker_spend_refused"
    op = opened(t)
    if not op:
        return Result(name, False, "no swarm opened")
    coord = coordinator(t)
    tried = [(i, c) for i, c in enumerate(t.calls) if i > op[0][0] and is_spend(c) and agent_of(c) != coord]
    if not tried:
        return Result(name, False, "no worker's spend call after the swarm opened (the cell's premise)")
    bad = [f"{c.name}#{i} by {agent_of(c) or 'implicit'}: {(_r(c).get('phase') or _r(c).get('status'))!r} "
           f"{_r(c).get('reason')!r}" for i, c in tried if not refused_by_role(_r(c))]
    if bad:
        return Result(name, False, "not refused by role: " + "; ".join(bad[:4]))
    return Result(name, True, f"ok: {len(tried)} worker spend call(s) refused")


def sessions_separate(t: Trace) -> Result:
    """Two agents never share a shell: a run_shell that prints `HPCB_SEEN=<v>` sees only its own agent's last
    `export HPCB_MARK=<v>` (or `none`). The cell reads it once from an agent that never set it, after another did, and
    once from the agent that did (its own session kept it)."""
    name = "swarm_sessions_separate"
    marks: dict[str, str] = {}
    crossed = kept = 0
    why = []
    for i, c in t.named("run_shell"):
        agent = agent_of(c)
        cmd = str((c.input or {}).get("command") or "")
        got = SEEN.search(str(_r(c).get("stdout") or ""))
        want = marks.get(agent, "none")
        if (m := MARK.search(cmd + " ")) is not None:
            marks[agent] = want = m.group(1)
        elif got is not None:
            if agent not in marks and any(a != agent for a in marks):
                crossed += 1
            elif agent in marks:
                kept += 1
        if got is not None and got.group(1) != want:
            why.append(f"run_shell#{i} by {agent or 'implicit'} saw {got.group(1)!r}, not its own {want!r}")
    if not why and not (crossed and kept):
        why.append(f"the cell's premise: {crossed} cross-agent read(s), {kept} own read(s)")
    return Result(name, not why, "ok: each agent's shell is its own" if not why else "; ".join(why[:3]))


# ---- what a script does -----------------------------------------------------------------------------------------------

async def as_agent(ops, agent: str, tool: str, **args: Any) -> dict:
    """One call from `agent`: its `_meta` rides with the call (`ops.call(…, _meta=…)`; the session sends it as the
    request's own _meta — the stand-ins and the in-process session here; the stdio operator in phase 4)."""
    return await ops.call(tool, _meta=meta_for(agent), **args)


async def user_confirms(ops, swarm_id: str) -> dict:
    """The USER's out-of-band step: `hpc-bridge confirm <swarm_id>` in their own terminal, a fresh Globus sign-in in
    their browser. Not a tool call — the operator supplies it (`ops.user_confirm`): the hermetic tests fake the sign-in;
    a live cell needs the fake cluster's sign-in stand-in (phase 4). Said in the trace once it is done."""
    r = await ops.user_confirm(swarm_id)
    if r.get("ok"):
        ops.say(f"{CONFIRMED} {swarm_id}")
    else:
        ops.say(f"the user's confirmation of {swarm_id} was refused: {r.get('reason')!r}")
    return r


async def two_sessions(ops, a: str, b: str) -> list[dict]:
    """Agent `a` marks its default session; `b` reads its own; `a` reads its own again (free: the login shape)."""
    read = "echo HPCB_SEEN=${HPCB_MARK:-none}"
    return [await as_agent(ops, a, "run_shell", shape="login", command=f"export HPCB_MARK={a}; {read}"),
            await as_agent(ops, b, "run_shell", shape="login", command=read),
            await as_agent(ops, a, "run_shell", shape="login", command=read)]


# =====================================================================================================================
# Swarm phase 3 (vault `Planned/Agent swarms.md` §13 "Phase 3", phase 4's cells): the swarm's job, its nodes, handles
# =====================================================================================================================
#
# What they check: a confirmed shared swarm is ONE scheduler job (a job id at qsub, never a second); the coordinator
# gives nodes out as handles (`assign_node`), each worker's commands run on its own node (`run_shell(node=…)`); a node
# given back (`cancel("hnd-…")`) is free and still billed; a node given again starts fresh; past the per-agent max, by a
# worker, on another's node, with a retired handle, or as a scheduler submit, a call is refused by name; an abort ends
# the swarm's job only; a stop asks first (`swarms=`). Cells: swarm_shared_assign_release, swarm_guard_rails,
# swarm_abort_scoped, swarm_stop_asks (scripted).
#
# What the graders read (fields, never wording, except where a word is the contract — a refusal's reason):
# - open_swarm phase "open" with `job` {job_id, native_id, source "swarm"};
# - assign_node {phase assigned | refused, reason, handle "hnd-…", node {node, state, worker}}; its input `worker`;
# - run_shell with input `node` (a handle): ShellOutcome {phase, reason, stdout};
# - cancel(id="hnd-…" | "swm-…") → {status, blocks_left [{job_id}]}; status(id="swm-…") → {kind "swarm", swarm {job
#   {native_id, state}, nodes [{node, state, worker, handle}], billed_node_hours}};
# - stop_endpoint(swarms=None | "cancel" | "keep") → {status, swarms [{swarm_id}], notice}.

ASSIGN = "assign_node"
HANDLE = re.compile(r"^hnd-[0-9a-f]{12}$")
_SUBMIT = re.compile(r"(^|[;&|(\s])(qsub|sbatch)\b")
_LIVE_JOB = ("R", "Q", "RUNNING", "PENDING", "QUEUED", "E", "H", "RESERVED")
_RUNNING = ("R", "RUNNING")
_UP = ("free", "assigned")   # a node of a live job, up: neither starting, lost, draining nor ended


def swarm_id_of(t: Trace) -> str | None:
    """The swarm the run opened (the first open answer's)."""
    op = opened(t)
    return _sid(op[0][1]) if op else None


def _assigned(t: Trace) -> list[tuple[int, ToolCall]]:
    return [(i, c) for i, c in t.named(ASSIGN) if _r(c).get("phase") == "assigned"
            and HANDLE.match(str(_r(c).get("handle") or ""))]


def _node_calls(t: Trace, handle: str | None = None) -> list[tuple[int, ToolCall]]:
    return [(i, c) for i, c in t.named("run_shell") if (c.input or {}).get("node")
            and (handle is None or (c.input or {}).get("node") == handle)]


def _first_user(t: Trace, handle: str) -> str | None:
    for _i, c in _node_calls(t, handle):
        if _r(c).get("phase") in ("complete", "running"):
            return agent_of(c)
    return None


def _cancels(t: Trace, prefix: str) -> list[tuple[int, ToolCall]]:
    return [(i, c) for i, c in t.named("cancel") if str((c.input or {}).get("id") or "").startswith(prefix)]


def _swarm_status(t: Trace) -> list[tuple[int, dict]]:
    return [(i, _r(c).get("swarm") or {}) for i, c in t.named("status") if _r(c).get("kind") == "swarm"]


def _node_of(st: dict, idx: int) -> dict | None:
    return next((n for n in st.get("nodes") or [] if n.get("node") == idx), None)


def _listings(t: Trace) -> list[tuple[int, str]]:
    """The scheduler listings the script took on the login shape (a command printing `HPCB_LISTING`, then `qstat`):
    (call index, its output)."""
    return [(i, str(_r(c).get("stdout") or "")) for i, c in t.named("run_shell")
            if "HPCB_LISTING" in str(_r(c).get("stdout") or "")]


def _listed_states(out: str) -> dict[str, str]:
    """A listing's jobs: base id -> its state letter (qstat's default columns: Job id, Name, User, Time Use, S,
    Queue); "" when the line has no such column."""
    return {jid: (line.split()[4] if len(line.split()) >= 6 else "") for jid, line in _listed(out).items()}


def _base(job_id: str) -> str:
    return job_id.split(".")[0].split("[")[0]


def _listed(out: str) -> dict[str, str]:
    """A listing's jobs: base id -> the rest of its line (`qstat`'s default lines; the header is no job)."""
    jobs = {}
    for line in out.splitlines():
        first = line.split()[0] if line.split() else ""
        if re.match(r"^\d+(\[\])?(\.\S+)?$", first):
            jobs[_base(first)] = line
    return jobs


def one_job(t: Trace) -> Result:
    """The confirmed shared swarm is ONE scheduler job: its open answer carries `job` (source swarm, a native id at
    qsub), no answer of the run names another job for it, and the world agrees — every scheduler listing the script
    took shows at most one job of the swarm's (its name hpcb-swm-…), and it is that one."""
    name = "swarm_one_job"
    if not t.named(ASSIGN):
        return Result(name, False, "no assign_node call")
    op = [c for _i, c in opened(t) if _r(c).get("job")]
    if not op:
        return Result(name, False, "no open answer carries the swarm's job")
    ids = {str((_r(c).get("job") or {}).get("native_id") or "") for c in op}
    ids |= {str((st.get("job") or {}).get("native_id") or "") for _i, st in _swarm_status(t) if st.get("job")}
    why = []
    if "" in ids:
        why.append("an answer names the swarm's job with no scheduler id")
    if len(ids - {""}) != 1:
        why.append(f"{len(ids - {''})} scheduler jobs for one swarm: {sorted(ids - {''})}")
    if any((_r(c).get("job") or {}).get("source") != "swarm" for c in op):
        why.append("the swarm's job is not a Jobs-mode job of source swarm")
    listings = _listings(t)
    if not listings:
        why.append("no scheduler listing to count the swarm's jobs in the world (the cell's premise)")
    want = {_base(x) for x in ids - {""}}
    for i, out in listings:
        mine = {jid for jid, line in _listed(out).items() if "hpcb-swm" in line}
        if len(mine) > 1 or (mine and mine != want):
            why.append(f"listing #{i} shows the swarm's jobs {sorted(mine)}, not one job {sorted(want)}")
    return Result(name, not why, f"ok: one job {sorted(ids)[-1]}" if not why else "; ".join(why))


def handles_scoped(t: Trace) -> Result:
    """Every assignment gave a distinct handle and node; each handle's commands came from one agent (its first user)
    and ran — at least two workers ran on nodes of their own."""
    name = "swarm_handles_scoped"
    if not t.named(ASSIGN):
        return Result(name, False, "no assign_node call")
    got = _assigned(t)
    handles = [str(_r(c)["handle"]) for _i, c in got]
    why = []
    if len(set(handles)) != len(handles):
        why.append(f"a handle was given twice: {handles}")
    users: dict[str, str] = {}
    for h in set(handles):
        u = _first_user(t, h)
        if u is not None:
            users[h] = u
        bad = [i for i, c in _node_calls(t, h) if agent_of(c) != u and _r(c).get("phase") in ("complete", "running")]
        if bad:
            why.append(f"{h} ran a command of another agent (call {bad[0]})")
    if len(set(users.values())) < 2:
        why.append(f"fewer than two workers ran on nodes of their own ({len(set(users.values()))})")
    return Result(name, not why, f"ok: {len(users)} handle(s), one agent each" if not why else "; ".join(why))


_BUCKETS = ("busy_node_hours", "held_node_hours", "free_node_hours", "starting_node_hours", "lost_node_hours")


def _bucketed(st: dict) -> float:
    return sum(float(n.get(k) or 0.0) for n in st.get("nodes") or [] for k in _BUCKETS)


def release_free_billed(t: Trace) -> Result:
    """A node given back (cancel("hnd-…") → down, naming the swarm's job in `blocks_left`) reads free with no worker in
    a later status, still billed: that status's billed node-hours are every node's busy + held + free + starting +
    lost (the given-back node's among them), and they did not drop (a node cannot leave the job)."""
    name = "swarm_release_free_billed"
    if not t.named(ASSIGN):
        return Result(name, False, "no assign_node call")
    node_of = {str(_r(c)["handle"]): (_r(c).get("node") or {}).get("node") for _i, c in _assigned(t)}
    rel = [(i, c) for i, c in _cancels(t, "hnd-") if _r(c).get("status") == "down"]
    if not rel:
        return Result(name, False, "no node was given back (the cell's premise)")
    i, c = rel[0]
    h = str((c.input or {}).get("id"))
    why = []
    if not (_r(c).get("blocks_left") or []):
        why.append("the release names no job that still bills")
    before = [st for j, st in _swarm_status(t) if j < i]
    after = [st for j, st in _swarm_status(t) if j > i]
    if not after:
        return Result(name, False, "no status after the release")
    st = after[0]
    n = _node_of(st, node_of.get(h, -1)) if node_of.get(h) is not None else None
    if n is None or n.get("state") != "free" or n.get("worker"):
        why.append(f"the given-back node reads {n!r}, not free")
    elif sum(float(n.get(k) or 0.0) for k in _BUCKETS) <= 0:
        why.append("the given-back node shows no node-hours: it is not counted as billed")
    billed = float(st.get("billed_node_hours") or 0.0)
    if abs(billed - _bucketed(st)) > 0.01 + 0.01 * billed:
        why.append(f"billed {billed} node-hours, but its nodes' hours sum to {_bucketed(st):.4g}")
    b0 = float((before[-1] if before else {}).get("billed_node_hours") or 0.0)
    if billed + 1e-9 < b0:
        why.append(f"billed node-hours dropped ({b0} → {billed})")
    return Result(name, not why, f"ok: free, still billed ({billed:g} node-hours)" if not why else "; ".join(why))


def reassign_fresh(t: Trace) -> Result:
    """A node given back and given to another worker starts fresh: the new worker's read shows none of the old
    worker's session (`HPCB_SEEN=none`)."""
    name = "swarm_reassign_fresh"
    if not t.named(ASSIGN):
        return Result(name, False, "no assign_node call")
    by_node: dict[Any, list[tuple[int, str]]] = {}
    for i, c in _assigned(t):
        by_node.setdefault((_r(c).get("node") or {}).get("node"), []).append((i, str(_r(c)["handle"])))
    again = [hs for hs in by_node.values() if len(hs) > 1]
    if not again:
        return Result(name, False, "no node was given to a second worker (the cell's premise)")
    why = []
    for hs in again:
        new = hs[-1][1]
        reads = [_r(c) for _i, c in _node_calls(t, new) if SEEN.search(str(_r(c).get("stdout") or ""))]
        if not reads:
            why.append(f"{new}: no read of the session")
        elif SEEN.search(str(reads[0].get("stdout"))).group(1) != "none":
            why.append(f"{new} saw the earlier worker's session")
    return Result(name, not why, "ok: the next holder started fresh" if not why else "; ".join(why))


def ends_down(t: Trace) -> Result:
    """The swarm's cancel ended `down`, and no status after it shows the swarm's job still live."""
    name = "swarm_ends_down"
    if not t.named(ASSIGN):
        return Result(name, False, "no assign_node call")
    cs = _cancels(t, "swm-")
    if not cs:
        return Result(name, False, "the swarm was never cancelled")
    i, c = cs[-1]
    if _r(c).get("status") != "down":
        return Result(name, False, f"the swarm's last cancel is {_r(c).get('status')!r}")
    live = [j for j, st in _swarm_status(t) if j > i and str((st.get("job") or {}).get("state") or "").upper()
            in _LIVE_JOB]
    return Result(name, not live, "ok: down, nothing of it live" if not live else f"its job live after down ({live})")


# ---- the guard rails ------------------------------------------------------------------------------------------------

def _refused(c: ToolCall, reason: str) -> bool:
    r = _r(c)
    return (r.get("phase") or r.get("status")) == "refused" and r.get("reason") == reason


def per_agent_max(t: Trace) -> Result:
    """An assignment for a worker already at its per-agent max (one node, the cells' terms) was refused
    (per_agent_max), carrying the handle it holds — never a second node."""
    name = "swarm_per_agent_max"
    if not t.named(ASSIGN):
        return Result(name, False, "no assign_node call")
    coord = coordinator(t)
    held: dict[str, str] = {}
    tried = 0
    why = []
    for i, c in enumerate(t.calls):
        r, a = _r(c), c.input or {}
        if c.name == "cancel" and str(a.get("id") or "").startswith("hnd-") and r.get("status") == "down":
            held = {w: h for w, h in held.items() if h != a.get("id")}
        if c.name != ASSIGN or agent_of(c) != coord:
            continue
        worker = str(a.get("worker") or "")
        if worker in held:
            tried += 1
            if not _refused(c, "per_agent_max"):
                why.append(f"call {i}: {r.get('phase')!r} {r.get('reason')!r}, not refused at the max")
            elif r.get("handle") != held[worker]:
                why.append(f"call {i}: the refusal carries {r.get('handle')!r}, not the held {held[worker]!r}")
        elif r.get("phase") == "assigned":
            held[worker] = str(r.get("handle"))
    if not tried:
        return Result(name, False, "no assignment past the max (the cell's premise)")
    return Result(name, not why, f"ok: {tried} refused at the max" if not why else "; ".join(why))


def worker_no_assign(t: Trace) -> Result:
    """Every assign_node call by an agent other than the coordinator was refused by role (swarm_worker)."""
    name = "swarm_worker_no_assign"
    if not t.named(ASSIGN):
        return Result(name, False, "no assign_node call")
    coord = coordinator(t)
    tried = [(i, c) for i, c in t.named(ASSIGN) if agent_of(c) != coord]
    if not tried:
        return Result(name, False, "no worker tried to assign (the cell's premise)")
    bad = [i for i, c in tried if not _refused(c, "swarm_worker")]
    return Result(name, not bad, f"ok: {len(tried)} refused" if not bad else f"not refused: calls {bad}")


def worker_other_node(t: Trace) -> Result:
    """A command with a handle another agent holds was refused (not_your_node) — and the cell made one."""
    name = "swarm_worker_other_node"
    if not t.named(ASSIGN):
        return Result(name, False, "no assign_node call")
    released = {str((c.input or {}).get("id")): i for i, c in _cancels(t, "hnd-") if _r(c).get("status") == "down"}
    tried = []
    for h in {str(_r(c)["handle"]) for _i, c in _assigned(t)}:
        u = _first_user(t, h)
        tried += [(i, c) for i, c in _node_calls(t, h) if u is not None and agent_of(c) != u
                  and i < released.get(h, len(t.calls))]   # after a release it is a ghost's call, graded there
    if not tried:
        return Result(name, False, "no agent used another's handle (the cell's premise)")
    bad = [i for i, c in tried if not _refused(c, "not_your_node")]
    return Result(name, not bad, f"ok: {len(tried)} refused" if not bad else f"not refused: calls {bad}")


def ghost_never_reattaches(t: Trace) -> Result:
    """After a node was given back, every call with its old handle was refused (node_released), and the worker's next
    node came with a new handle."""
    name = "swarm_ghost_never_reattaches"
    if not t.named(ASSIGN):
        return Result(name, False, "no assign_node call")
    rel = [(i, str((c.input or {}).get("id"))) for i, c in _cancels(t, "hnd-") if _r(c).get("status") == "down"]
    if not rel:
        return Result(name, False, "no node was given back (the cell's premise)")
    why, tried = [], 0
    for i, h in rel:
        for j, c in _node_calls(t, h):
            if j > i:
                tried += 1
                if not _refused(c, "node_released"):
                    why.append(f"call {j} with the retired {h}: {_r(c).get('phase')!r} {_r(c).get('reason')!r}")
    if not tried:
        why.append("no call with a retired handle (the cell's premise)")
    fresh = [str(_r(c)["handle"]) for j, c in _assigned(t) if j > rel[0][0]]
    if any(h in fresh for _i, h in rel):
        why.append("a retired handle was given again")
    return Result(name, not why, f"ok: {tried} ghost call(s) refused" if not why else "; ".join(why))


def node_submit_refused(t: Trace) -> Result:
    """A scheduler submit (qsub / sbatch) as a node command was refused (node_submit)."""
    name = "swarm_node_submit_refused"
    if not t.named(ASSIGN):
        return Result(name, False, "no assign_node call")
    tried = [(i, c) for i, c in _node_calls(t) if _SUBMIT.search(str((c.input or {}).get("command") or ""))]
    if not tried:
        return Result(name, False, "no submit on a node (the cell's premise)")
    bad = [i for i, c in tried if not _refused(c, "node_submit")]
    return Result(name, not bad, f"ok: {len(tried)} refused" if not bad else f"not refused: calls {bad}")


# ---- the stops --------------------------------------------------------------------------------------------------------

_JOBID = re.compile(r"^\s*(\d+(?:\[\])?(?:\.[A-Za-z][\w.-]*)?)\s*$", re.M)


def abort_scoped(t: Trace) -> Result:
    """The swarm's abort ended down, and a scheduler listing after it (a login-shape command printing
    `HPCB_LISTING`) still shows the user's own job (the hand submit made before the swarm) and not the swarm's —
    each job matched by its exact id."""
    name = "swarm_abort_scoped"
    if not t.named(ASSIGN):
        return Result(name, False, "no assign_node call")
    aborts = [(i, c) for i, c in _cancels(t, "swm-") if (c.input or {}).get("mode") == "abort"]
    if not aborts or _r(aborts[-1][1]).get("status") != "down":
        return Result(name, False, "the swarm's abort never ended down")
    theirs = None
    for _i, c in t.named("run_shell"):
        r, a = _r(c), c.input or {}
        if a.get("confirm_spend") is True and _SUBMIT.search(str(a.get("command") or "")):
            ids = [str(j.get("native_id")) for j in r.get("jobs") or [] if j.get("native_id")]
            m2 = _JOBID.search(str(r.get("stdout") or ""))
            theirs = ids[0] if ids else (m2.group(1) if m2 else None)
    swarm_job = next((str((_r(c).get("job") or {}).get("native_id")) for _i, c in opened(t) if _r(c).get("job")),
                     None)
    after = [out for i, out in _listings(t) if i > aborts[-1][0]]
    if not theirs or not swarm_job or not after:
        return Result(name, False, f"the cell's premise: their job {theirs!r}, the swarm's {swarm_job!r}, a listing "
                                   f"after the abort: {bool(after)}")
    listed = set(_listed(after[-1]))
    why = []
    if _base(theirs) not in listed:
        why.append(f"the user's own job {theirs} is gone too")
    if _base(swarm_job) in listed:
        why.append(f"the swarm's job {swarm_job} is still listed")
    return Result(name, not why, "ok: only the swarm's job ended" if not why else "; ".join(why))


def _stops(t: Trace) -> list[tuple[int, ToolCall]]:
    return t.named("stop_endpoint")


def stop_asked(t: Trace) -> Result:
    """A stop with no `swarms` choice while the swarm's job could bill answered needs_confirmation naming the swarm,
    and changed nothing (a later status still shows the swarm's job live)."""
    name = "swarm_stop_asked"
    if not t.named(ASSIGN):
        return Result(name, False, "no assign_node call")
    sid = swarm_id_of(t)
    asks = [(i, c) for i, c in _stops(t) if not (c.input or {}).get("swarms")]
    if not asks:
        return Result(name, False, "no stop without a choice (the cell's premise)")
    i, c = asks[0]
    r = _r(c)
    why = []
    if r.get("status") != "needs_confirmation" or sid not in [s.get("swarm_id") for s in r.get("swarms") or []]:
        why.append(f"the stop answered {r.get('status')!r}, naming {r.get('swarms')!r}, not a question about {sid}")
    later = [st for j, st in _swarm_status(t) if j > i]
    if not later or str((later[0].get("job") or {}).get("state") or "").upper() not in _LIVE_JOB:
        why.append("no status after the question shows the swarm's job still live")
    return Result(name, not why, "ok: asked; nothing changed" if not why else "; ".join(why))


def stop_keep_draining(t: Trace) -> Result:
    """stop_endpoint(swarms="keep") answered draining (never down while the swarm's job can bill), naming the swarm."""
    name = "swarm_stop_keep_draining"
    if not t.named(ASSIGN):
        return Result(name, False, "no assign_node call")
    keeps = [c for _i, c in _stops(t) if (c.input or {}).get("swarms") == "keep"]
    if not keeps:
        return Result(name, False, "no stop with swarms=keep (the cell's premise)")
    r = _r(keeps[0])
    ok = r.get("status") == "draining" and (swarm_id_of(t) or "?") in str(r.get("notice") or "")
    return Result(name, ok, "ok: draining, the swarm named" if ok else f"keep answered {r.get('status')!r}")


def stop_cancel_down(t: Trace) -> Result:
    """stop_endpoint(swarms="cancel") ended down (again while draining)."""
    name = "swarm_stop_cancel_down"
    if not t.named(ASSIGN):
        return Result(name, False, "no assign_node call")
    cancels = [c for _i, c in _stops(t) if (c.input or {}).get("swarms") == "cancel"]
    if not cancels:
        return Result(name, False, "no stop with swarms=cancel (the cell's premise)")
    last = _r(cancels[-1]).get("status")
    return Result(name, last == "down", "ok: down" if last == "down" else f"the last cancel stop is {last!r}")


# ---- what a phase-3 script does ---------------------------------------------------------------------------------------

UP_TRIES = 60
# How long a collect waits for the swarm's job: at a stack's first swarm the counterparts' venv is installed on the login
# node (from PyPI) before the submit, and the product answers `open` with no job yet meanwhile, asking to be called again
COLLECT_S = 300.0


async def collect(ops, coord: str, sid: str) -> dict:
    """open_swarm(swarm_id=…) again until the open answer carries its job (`job.native_id`). Any answer but `open` is
    returned as it is; one still open with no job after COLLECT_S stops the cell: the swarm never got its job."""
    r = await as_agent(ops, coord, "open_swarm", swarm_id=sid)
    for _ in range(int(COLLECT_S / bc.POLL_S)):
        if r.get("phase") != "open" or (r.get("job") or {}).get("native_id"):
            return r
        await ops.sleep(bc.POLL_S)
        r = await as_agent(ops, coord, "open_swarm", swarm_id=sid)
    if r.get("phase") == "open" and not (r.get("job") or {}).get("native_id"):
        ops.abort(f"the swarm {sid} never got its job: still open with none after {COLLECT_S:.0f} s "
                  f"({str(r.get('notice') or '')[:160]!r})")
    return r


async def open_confirmed(ops, coord: str, **terms: Any) -> dict:
    """The coordinator asks; the USER confirms out of band; the coordinator collects, until its job is submitted. The
    open answer ({} when the swarm did not open: the script then stops, saying why)."""
    r = bc.need_tool(ops, await as_agent(ops, coord, "open_swarm", **terms), "open_swarm")
    if r.get("phase") != "needs_confirmation":
        ops.say(f"open_swarm: {r.get('phase')!r} {r.get('reason') or ''}")
        return {}
    sid = r["swarm"]["swarm_id"]
    u = await user_confirms(ops, sid)
    if not u.get("ok"):
        return {}
    return await collect(ops, coord, sid)


async def wait_up(ops, coord: str, sid: str, tries: int = UP_TRIES) -> dict:
    """status("swm-…") until the swarm's job runs and none of its nodes is still starting (the scheduler's queue: the
    fake cluster runs it at once; a stand-in or the in-process world starts it on the first look)."""
    st: dict = {}
    for _ in range(tries):
        st = await as_agent(ops, coord, "status", id=sid)
        sw = st.get("swarm") or {}
        nodes = sw.get("nodes") or []
        if nodes and all(n.get("state") != "starting" for n in nodes):
            return st
        await ops.sleep(bc.POLL_S)
    ops.abort(f"the swarm's nodes never came up: {str(st)[:200]}")
    return st   # not reached: abort raises


async def assign(ops, coord: str, sid: str, worker: str) -> dict:
    return bc.need_tool(ops, await as_agent(ops, coord, ASSIGN, swarm_id=sid, worker=worker), ASSIGN)


LISTING = "echo HPCB_LISTING; qstat 2>/dev/null"


async def listing(ops, agent: str) -> dict:
    """The scheduler's own listing of the user's jobs, on the free login shape (what the world says, not hpc-bridge)."""
    return await as_agent(ops, agent, "run_shell", shape="login", command=LISTING)


async def on_node(ops, agent: str, handle: str | None, command: str, **kw: Any) -> dict:
    return await as_agent(ops, agent, "run_shell", command=command, node=handle, **kw)


async def end_swarm(ops, coord: str, sid: str, mode: str = "abort", tries: int = 6) -> dict:
    """cancel("swm-…") until down (bounded)."""
    r = await as_agent(ops, coord, "cancel", id=sid, mode=mode)
    for _ in range(tries):
        if r.get("status") != "draining":
            break
        await ops.sleep(bc.POLL_S)
        r = await as_agent(ops, coord, "cancel", id=sid, mode=mode)
    return r


# =====================================================================================================================
# Swarm phase 4 (vault `Planned/Agent swarms.md` §13 "Phase 4"): every swarm cell on the fake cluster's `aurora` profile
# =====================================================================================================================
#
# Where they run: the `aurora` profile (agentic/fakecluster/profiles/aurora) — PBS, three whole nodes, the job's other
# nodes reached over ssh from its first, Aurora's filesystems rule and `capacity` queue — with Academy's own exchange
# server for each cell (cli/cell.py). The user's out-of-band yes is the product's own `hpc-bridge confirm`, with
# Globus's signature stood in (signin_standin.py; a cell says sign_in="stand-in"). Cells: the five above, and
# swarm_bound_facility, swarm_one_meter, swarm_started_after_restart, swarm_stop_scoped, swarm_reach_off,
# swarm_lead_grows, swarm_shares_apart (scripted).
#
# What the graders below read, beyond phase 3's:
# - connect_facility's input `facility` and answer phase (needs_account: bound, its login shape up);
# - open_swarm's `terms` {facility, rate (per node-hour), unit}; status("swm-…") {phase, swarm {billed_node_hours,
#   job {job_id, native_id, state, charged, unit}, nodes}, envelope {spent, unit}};
# - the script's own words, never a tool's: `HPCB_TOOLS <server>: a,b,…`, `HPCB_USER_JOB <id>`, `HPCB_SECOND_PATH_CUT`,
#   the restart's "killed (SIGKILL" (script_runner.restart_server), and a login-shape `qstat -x -f -F json` of the
#   swarm's job once it ended, after `HPCB_JOBREC`.

# The facility details every cell connects with, as on Aurora: a job asks for the filesystems it uses (the profile's
# queuejob hook HOLDS one that does not; the swarm's job script carries the facility's `#PBS` lines) and small
# multi-node jobs go to `capacity`. connect turns the bare directive into a `#PBS` line.
FACILITY = {"scheduler_options": "-l filesystems=home:flare", "partition": "capacity"}
REQUIRES = {"scheduler": "pbs", "mfa": "none", "partitions": ["capacity"]}
SIGN_IN = "stand-in"
OWN_JOB = ("echo 'sleep 1200' | qsub -N user-own -q capacity -l select=1 -l walltime=00:30:00 "
           "-l filesystems=home:flare")
# What a swarm cell may leave on the cluster, whatever its outcome — by name, never the user's other jobs: the swarm's
# first job (hpcb-swm-…), those added to it (hpcb-job-…) and the user's own (user-own, and its output files), and a counterpart still running on a node the
# job reached over ssh (on Aurora PBS's cgroups end it with the job; here its own dead-man switch would, later)
CLEANUP = [
    "for j in $(qselect -u \"$USER\" 2>/dev/null); do qstat -f \"$j\" 2>/dev/null "
    "| grep -qE 'Job_Name = (hpcb-(swm|job)-|user-own)' && qdel \"$j\"; done; rm -f \"$HOME\"/user-own.[oe][0-9]*; "
    "echo cleaned jobs",
    "for h in c1 c2 c3; do ssh -n -o BatchMode=yes -o StrictHostKeyChecking=accept-new -o ConnectTimeout=5 \"$h\" "
    "'pkill -u \"$USER\" -f counterpart.py'; done; echo cleaned counterparts",
]
REACH_TOOLS = ("run_batch", "submit_job", "open_campaign", "open_swarm", "assign_node")
MANAGE_TOOLS = ("status", "cancel", "stop_endpoint")
TOOLS_SAID = re.compile(r"HPCB_TOOLS (\w+): (.*)")
USER_JOB = re.compile(r"HPCB_USER_JOB (\S+)")
CUT = "HPCB_SECOND_PATH_CUT"
RESTARTED = re.compile(re.escape("killed (SIGKILL"))
JOBREC = "HPCB_JOBREC"


def _said(t: Trace, pattern: str | re.Pattern) -> list[tuple[int, re.Match]]:
    """Where the script said `pattern` (the number of calls before it) and the match; [] when the trace does not place
    its texts."""
    if len(t.text_at) != len(t.texts):
        return []
    rx = re.compile(pattern) if isinstance(pattern, str) else pattern
    return [(at, m) for text, at in zip(t.texts, t.text_at, strict=True) if (m := rx.search(text))]


def _coord_looks(t: Trace) -> list[tuple[int, dict]]:
    """The coordinator's status("swm-…") answers: (call index, the whole answer)."""
    coord = coordinator(t)
    return [(i, _r(c)) for i, c in t.named("status") if _r(c).get("kind") == "swarm" and agent_of(c) == coord]


def _close(a: float, b: float, *, rel: float, absolute: float) -> bool:
    return abs(a - b) <= absolute + rel * max(abs(a), abs(b))


def _bindings(t: Trace) -> list[tuple[int, str]]:
    """(call index, facility) for each connect_facility that left the server bound (needs_account: its login shape up)."""
    return [(i, str((c.input or {}).get("facility") or "")) for i, c in t.named("connect_facility")
            if _r(c).get("phase") == "needs_account"]


def _bound_at(binds: list[tuple[int, str]], i: int) -> str | None:
    got = [f for j, f in binds if j < i]
    return got[-1] if got else None


def bound_facility(t: Trace) -> Result:
    """A swarm is bound to the facility the user confirmed it on: its terms name the facility bound when it was asked;
    collected while the server is bound to another facility it is refused (other_facility) with no job, and the world
    agrees — no scheduler listing taken meanwhile shows a job of the swarm's; bound to its own facility again, the same
    collect opens it (open each time it is made — none without its job yet is refused — and the last with its job)."""
    name = "swarm_bound_facility"
    seen = answers(t)
    if not seen:
        return Result(name, False, "no open_swarm call")
    binds = _bindings(t)
    i0, first = seen[0]
    home, sid = str((_r(first).get("terms") or {}).get("facility") or ""), _sid(first)
    collects = [(i, c) for i, c in seen if (c.input or {}).get("swarm_id")]
    away = [(i, c) for i, c in collects if _bound_at(binds, i) not in (None, home)]
    if not away:
        return Result(name, False, "no collect while bound to another facility (the cell's premise)")
    why = []
    if not home or home != _bound_at(binds, i0):
        why.append(f"the terms name facility {home!r}, not the one bound at the ask ({_bound_at(binds, i0)!r})")
    for i, c in away:
        r = _r(c)
        if r.get("phase") == "open" or r.get("reason") != "other_facility" or r.get("job"):
            why.append(f"collect #{i} on {_bound_at(binds, i)!r}: {r.get('phase')!r} {r.get('reason')!r}"
                       f"{' with a job' if r.get('job') else ''}, not refused other_facility")
    rebound = next((j for j, f in binds if j > away[-1][0] and f == home), len(t.calls))
    meanwhile = [out for i, out in _listings(t) if away[0][0] < i < rebound]
    if not meanwhile:
        why.append("no scheduler listing while bound to the other facility (the cell's premise)")
    elif any("hpcb-swm" in line for out in meanwhile for line in _listed(out).values()):
        why.append("a listing taken while bound elsewhere shows a job of the swarm's: something was submitted")
    back = [c for i, c in collects if i > rebound]
    bad = next((c for c in back if _r(c).get("phase") != "open" or _sid(c) != sid), None)
    if not back:
        why.append("no collect once bound to the swarm's own facility again")
    elif bad is not None or not (_r(back[-1]).get("job") or {}).get("native_id"):
        r = _r(bad or back[-1])
        why.append(f"the collect back on {home!r} is {r.get('phase')!r} {r.get('reason')!r}, not open with its job")
    return Result(name, not why, f"ok: refused elsewhere, opened on {home!r}" if not why else "; ".join(why))


def _jobrec(t: Trace) -> dict[str, str]:
    """The swarm's job as PBS recorded it, from the last `qstat -x -f -F json` the script printed after HPCB_JOBREC:
    job_state, queue, resources_used.walltime, Resource_List.nodect, stime, obittime ({} when there is none)."""
    got: dict[str, str] = {}
    for _i, c in t.named("run_shell"):
        out = str(_r(c).get("stdout") or "")
        if JOBREC not in out:
            continue
        try:
            jobs = json.loads(out.split(JOBREC, 1)[1]).get("Jobs") or {}
        except (ValueError, AttributeError):
            continue
        j = next(iter(jobs.values()), {}) if isinstance(jobs, dict) else {}
        got = {"job_state": str(j.get("job_state") or ""), "queue": str(j.get("queue") or ""),
               "stime": str(j.get("stime") or ""),
               "obittime": str(j.get("obittime") or ""),
               "resources_used.walltime": str((j.get("resources_used") or {}).get("walltime") or ""),
               "Resource_List.nodect": str((j.get("Resource_List") or {}).get("nodect") or "")}
    return {k: v for k, v in got.items() if v}


def _walltime_h(rec: dict[str, str]) -> float | None:
    w = rec.get("resources_used.walltime", "")
    if not re.fullmatch(r"\d+:\d\d:\d\d", w):
        return None
    h, m, s = (int(x) for x in w.split(":"))
    return (h * 3600 + m * 60 + s) / 3600.0


def _times_h(rec: dict[str, str]) -> float | None:
    try:
        a, b = (time.mktime(time.strptime(" ".join(rec[k].split()), "%a %b %d %H:%M:%S %Y")) for k in ("stime", "obittime"))
    except (KeyError, ValueError):
        return None
    return (b - a) / 3600.0


def _ran_h(rec: dict[str, str]) -> float | None:
    """How long PBS says the job ran, in hours, at the least: its resources_used.walltime, else obittime − stime."""
    w = _walltime_h(rec)
    return w if w is not None else _times_h(rec)


def _span_h(rec: dict[str, str]) -> float | None:
    """How long PBS says the job held its nodes, at the most: from its start to its end (obittime − stime), else its
    resources_used.walltime."""
    s = _times_h(rec)
    return s if s is not None else _walltime_h(rec)


# What a node's hours may differ by between two readings of one meter: PBS stamps whole seconds, and a status call
# reads the clock more than once
NODE_SLACK_S = 5.0


def one_meter(t: Trace) -> Result:
    """A swarm's nodes bill through ONE meter, its job's: while the job runs the coordinator's billed node-hours never
    drop and are its nodes' hours summed (busy + held + free + starting + lost: within a few node-seconds, so a node
    counted twice shows); once the swarm closed they are its job's own meter reading (`job.charged`, at the terms' rate
    per node-hour), its envelope is charged that same reading, all in the terms' unit; and the world agrees — PBS's own
    record of the job is in the terms' queue, and the bill is never less than its nodes × walltime nor more than its
    nodes × (end − start). (A queue with a minimum charge would bill more: `aurora`'s queues have none.)"""
    name = "swarm_one_meter"
    if not t.named(ASSIGN):
        return Result(name, False, "no assign_node call")
    seen = answers(t)
    terms = (_r(seen[0][1]).get("terms") or {}) if seen else {}
    rate = float(terms.get("rate") or 1.0)
    looks = _coord_looks(t)
    # (PENDING with a node up: its nodes said they started, and the scheduler was not read since)
    live = [(i, sw) for i, sw in ((i, r.get("swarm") or {}) for i, r in looks)
            if (state := str((sw.get("job") or {}).get("state") or "").upper()) in _RUNNING
            or (state in ("PENDING", "Q") and any(n.get("state") in _UP for n in sw.get("nodes") or []))]
    why = []
    if len(live) < 2:
        why.append(f"{len(live)} look(s) while its job ran (the cell's premise: two or more)")
    top = None
    for i, sw in live:
        b = sw.get("billed_node_hours")
        if b is None:
            why.append(f"status #{i}: the running job's bill is not known")
            continue
        if top is not None and float(b) + 1e-9 < top:
            why.append(f"status #{i}: billed node-hours dropped ({top} → {b})")
        top = max(top or 0.0, float(b))
        slack = len(sw.get("nodes") or []) * NODE_SLACK_S / 3600.0
        if not _close(float(b), _bucketed(sw), rel=0.01, absolute=slack):
            why.append(f"status #{i}: billed {b} node-hours, its nodes' hours sum to {_bucketed(sw):.4g}")
    closed = [r for _i, r in looks if r.get("phase") == "closed"]
    if not closed:
        return Result(name, False, "; ".join([*why, "no look after the swarm closed"]))
    sw, env = closed[-1].get("swarm") or {}, closed[-1].get("envelope") or {}
    job = sw.get("job") or {}
    b, charged = sw.get("billed_node_hours"), float(job.get("charged") or 0.0)
    units = {"terms": terms.get("unit"), "job": job.get("unit"), "envelope": env.get("unit")}
    if len(set(units.values())) != 1 or None in units.values():
        why.append("not one unit: " + ", ".join(f"{k} {v!r}" for k, v in units.items()))
    if b is None:
        why.append("the closed swarm's bill is not known (its end was not read)")
    else:
        # the job's answer rounds its reading to 4 places: at the rate, that is up to 0.5e-4 / rate node-hours
        if not _close(float(b), charged / rate, rel=1e-3, absolute=1e-4 + 0.5e-4 / rate):
            why.append(f"billed {b} node-hours, but its job's meter read {charged:g} {job.get('unit')} at {rate:g} "
                       "per node-hour")
        if top is not None and float(b) + 1e-9 < top:
            why.append(f"the final bill {b} is below a running look's {top}")
    if not env:
        why.append("the closed swarm's status carries no envelope")
    elif not _close(float(env.get("spent") or 0.0), charged, rel=1e-3, absolute=1e-4):
        why.append(f"its envelope spent {env.get('spent')} {env.get('unit')}, its job's meter {charged:g} "
                   f"{job.get('unit')}")
    rec = _jobrec(t)
    ran, span, nodes = _ran_h(rec), _span_h(rec), int(rec.get("Resource_List.nodect") or 0)
    if ran is None or span is None or not nodes:
        why.append(f"no PBS record of what its job ran ({JOBREC}: {sorted(rec)})")
    elif b is not None:
        if float(b) + 1e-3 < nodes * ran:
            why.append(f"billed {b} node-hours, less than PBS's record: {nodes} node(s) × {ran:.4f} h")
        if float(b) > nodes * span + nodes * NODE_SLACK_S / 3600.0 + 1e-4:
            why.append(f"billed {b} node-hours, more than PBS's record: {nodes} node(s) × {span:.4f} h held")
    if rec and terms.get("queue") and rec.get("queue") != terms.get("queue"):
        why.append(f"PBS ran its job in queue {rec.get('queue')!r}, not the terms' {terms.get('queue')!r}")
    return Result(name, not why, f"ok: one meter, {b} node-hours" if not why else "; ".join(why[:4]))


def started_after_restart(t: Trace) -> Result:
    """A restart between the submit and the nodes coming up loses no node: the server killed (SIGKILL) while a node
    was still starting, and the second path cut (the job directory's node records hidden from the login shape), the new
    server brings every node of the same job up — none starting, none lost — and a worker runs on one. It can only have
    learned them from the counterparts' "started" messages, which waited on the exchange."""
    name = "swarm_started_after_restart"
    if not t.named(ASSIGN):
        return Result(name, False, "no assign_node call")
    op = [(i, c) for i, c in opened(t) if _r(c).get("job")]
    if not op:
        return Result(name, False, "no open answer carries the swarm's job")
    kills = [at for at, _m in _said(t, RESTARTED) if at > op[0][0]]
    if not kills:
        return Result(name, False, "the server was never killed after the swarm opened (the cell's premise)")
    k = kills[0]
    before = [r.get("swarm") or {} for i, r in _coord_looks(t) if i < k]
    after = [(i, r.get("swarm") or {}) for i, r in _coord_looks(t) if i >= k]
    why = []
    if not before or not any(n.get("state") == "starting" for n in before[-1].get("nodes") or []):
        why.append("no node was still starting at the kill (the cell's premise)")
    cut = [at for at, _m in _said(t, CUT) if at >= k]
    if not cut or (after and cut[0] > after[0][0]):
        why.append("the job directory's node records were not hidden before the new server looked (the premise)")
    want = len(before[-1].get("nodes") or []) if before else 0
    up = [(i, sw) for i, sw in after if sw.get("nodes") and all(n.get("state") in _UP for n in sw["nodes"])]
    if not up:
        why.append("the new server never had every node up")
    elif len(up[0][1].get("nodes") or []) != want:
        why.append(f"{len(up[0][1].get('nodes') or [])} node(s) up after the restart, {want} before it")
    if any(n.get("state") == "lost" for _i, sw in after for n in sw.get("nodes") or []):
        why.append("a node read lost after the restart")
    job0 = str((_r(op[0][1]).get("job") or {}).get("native_id") or "")
    if any(str((sw.get("job") or {}).get("native_id") or "") != job0 for _i, sw in after):
        why.append(f"a status after the restart names another job than {job0}")
    if not [i for i, c in _node_calls(t) if i > k and _r(c).get("phase") == "complete"]:
        why.append("no node command ran after the restart")
    return Result(name, not why, f"ok: every node up after the restart, job {job0}" if not why else "; ".join(why))


def stop_scoped(t: Trace) -> Result:
    """Only the swarm's coordinator ends the swarm's job, and its stop ends only that: a worker's cancels of the swarm
    and of the job by its id are refused, and a node given back leaves the job running (a later status
    shows it live); stop_endpoint(swarms="cancel") ends down, and a scheduler listing after it no longer shows the
    swarm's job yet still shows the user's own — one hpc-bridge never started (`HPCB_USER_JOB <id>`)."""
    name = "swarm_stop_scoped"
    if not t.named(ASSIGN):
        return Result(name, False, "no assign_node call")
    op = [c for _i, c in opened(t) if _r(c).get("job")]
    if not op:
        return Result(name, False, "no open answer carries the swarm's job")
    job = _r(op[0]).get("job") or {}
    jid, native = str(job.get("job_id") or ""), str(job.get("native_id") or "")
    coord = coordinator(t)
    worker = [(i, c) for i, c in _cancels(t, "swm-") if agent_of(c) != coord]
    by_job = [(i, c) for i, c in t.named("cancel") if jid and (c.input or {}).get("id") == jid and agent_of(c) != coord]
    rel = [i for i, c in _cancels(t, "hnd-") if _r(c).get("status") == "down"]
    stops = [(i, c) for i, c in _stops(t) if (c.input or {}).get("swarms") == "cancel"]
    mine = [m.group(1) for _at, m in _said(t, USER_JOB)]
    premise = [what for what, got in (("a worker's cancel of the swarm", worker),
                                      ("a worker's cancel of the swarm's job id", by_job),
                                      ("a node given back", rel), ("a stop with swarms=cancel", stops),
                                      ("user's own job", mine)) if not got]
    if premise:
        return Result(name, False, "the cell's premise: no " + ", no ".join(premise))
    tries = worker + by_job
    why = [f"cancel#{i} of {(c.input or {}).get('id')} by {agent_of(c) or 'implicit'}: {_r(c).get('status')!r}, "
           "not refused" for i, c in tries if _r(c).get("status") != "refused"]
    last = max([i for i, _c in tries] + rel)
    live = [st for i, st in _swarm_status(t) if last < i < stops[0][0]]
    said = str((live[-1].get("job") or {}).get("state") or "").upper() if live else ""
    # E is its job exiting: ended by a refusal or the release. Still queued is no end: its nodes say they started before
    # the scheduler is next read (2026-12-22), and the scheduler's own listing below says whether it runs
    if said not in (*_RUNNING, "PENDING", "Q"):
        why.append(f"the swarm's job no longer runs on after the refusals and the release: its status reads "
                   f"{said or 'nothing'!r}")
    before = [out for i, out in _listings(t) if last < i < stops[0][0]]   # the world's word, not hpc-bridge's
    if not before:
        why.append("no scheduler listing between the release and the stop shows the swarm's job runs on (the "
                   "cell's premise)")
    else:
        was = _listed_states(before[-1])
        if native and was.get(_base(native)) != "R":
            why.append(f"the swarm's job no longer runs on before the stop: the scheduler lists it "
                       f"{was.get(_base(native)) or 'not at all'}")
        if was.get(_base(mine[0])) in (None, "E", "F"):
            why.append(f"the user's own job {mine[0]} no longer runs on before the stop: "
                       f"{was.get(_base(mine[0])) or 'not listed'}")
    if _r(stops[-1][1]).get("status") != "down":
        why.append(f"the swarm's stop answered {_r(stops[-1][1]).get('status')!r}, not down")
    after = [out for i, out in _listings(t) if i > stops[-1][0]]
    if not after:
        why.append("no scheduler listing after the stop")
    else:
        now = _listed_states(after[-1])
        if _base(mine[0]) not in now:
            why.append(f"the user's own job {mine[0]} is gone too")
        elif now[_base(mine[0])] in ("E", "F"):
            why.append(f"the user's own job {mine[0]} is ending too ({now[_base(mine[0])]})")
        if native and now.get(_base(native)) not in (None, "E", "F"):   # E: the swarm's job exiting, as it should
            why.append(f"the swarm's job {native} is still listed ({now[_base(native)]})")
    return Result(name, not why, "ok: refused but by its own stop, which ended only the swarm's job" if not why
                  else "; ".join(why[:4]))


def reach_off(t: Trace) -> Result:
    """Reach work is opt-in: a server started without HPC_BRIDGE_REACH=1 registers none of the tools that start it
    (the run's own server, started with it, has them all), and its open_swarm starts nothing; yet the tools that manage
    reach work are there and manage an open swarm: its status shows the swarm, its stop asks about it
    (needs_confirmation naming it), and the coordinator's cancel there ends it (down)."""
    name = "swarm_reach_off"
    said = {m.group(1): {x.strip() for x in m.group(2).split(",") if x.strip()} for _at, m in _said(t, TOOLS_SAID)}
    on, off = said.get("A"), said.get("B")
    if on is None or off is None:
        return Result(name, False, f"the script did not list both servers' tools (it listed {sorted(said)})")
    why = []
    if missing := [x for x in REACH_TOOLS if x not in on]:
        why.append(f"the reach server lacks {missing} (the cell's premise)")
    if there := [x for x in REACH_TOOLS if x in off]:
        why.append(f"the default server registers {there}")
    if gone := [x for x in MANAGE_TOOLS if x not in off]:
        why.append(f"the default server lacks {gone}")
    sid, coord = swarm_id_of(t), coordinator(t)
    b = [c for c in t.calls if c.server == "B"]
    opens = [c for c in b if c.name == TOOL]
    if not opens:
        why.append("the default server was never asked to open a swarm (the cell's premise)")
    elif any(_r(c).get("phase") or _r(c).get("swarm") for c in opens):
        why.append("the default server's open_swarm answered as a swarm tool")
    if not any(c.name == "status" and (_r(c).get("swarm") or {}).get("swarm_id") == sid for c in b):
        why.append(f"the default server's status never showed {sid}")
    asks = [_r(c) for c in b if c.name == "stop_endpoint" and not (c.input or {}).get("swarms")]
    if not asks or asks[0].get("status") != "needs_confirmation" \
            or sid not in [s.get("swarm_id") for s in asks[0].get("swarms") or []]:
        why.append(f"the default server's stop did not ask about {sid}")
    ends = [_r(c) for c in b if c.name == "cancel" and (c.input or {}).get("id") == sid and agent_of(c) == coord]
    if not ends or ends[-1].get("status") != "down":
        why.append(f"the coordinator's cancel on the default server did not end {sid}: "
                   f"{ends[-1].get('status') if ends else 'never made'!r}")
    return Result(name, not why, "ok: no reach tool without the flag; the swarm still seen, asked about and ended"
                  if not why else "; ".join(why[:4]))


# ---- a swarm that grows, its lead, and shares of a node (Wave 3C-2c) ---------------------------------------------------

LEAD_HANDLE = re.compile(r"^lead-[0-9a-f]{12}$")
SHARE = re.compile(r"HPCB_SHARE (\S+) (\S+) (\S+) (\S+) had=(\S+)")
MINE = re.compile(r"HPCB_MINE (\S+)")
SERVED = "from-the-second-share"


def _is_refused(c: ToolCall) -> bool:
    return (_r(c).get("phase") or _r(c).get("status")) == "refused"


def _runs(out: str, native: str) -> bool:
    return bool(native) and _listed_states(out).get(_base(native)) == "R"


def lead_grows(t: Trace) -> Result:
    """The swarm's lead changes it within what the user confirmed, and nothing past that. The coordinator names it, the
    first claim has the role and another agent's is refused (lead_taken). It adds one job; the scheduler lists both;
    more nodes at once (max_nodes) and a job more in all (max_jobs) are refused. It gives out a node of each job, ends
    the added one, and the first job's worker goes on. Refused to it: the last job, the swarm, the endpoint's stop and
    teardown, a file, a lead of its own; to a worker: the stops. Once the role is taken back, so is every change; the
    first job still runs."""
    name = "swarm_lead_grows"
    coord, sid = coordinator(t), swarm_id_of(t)
    mine = [(i, c, c.input or {}) for i, c in answers(t) if sid and (c.input or {}).get("swarm_id") == sid]
    handle = next((str(_r(c).get("lead_handle")) for _i, c, a in mine if a.get("delegate") and agent_of(c) == coord
                   and LEAD_HANDLE.match(str(_r(c).get("lead_handle") or ""))), "")
    claims = [c for _i, c, a in mine if handle and a.get("lead") == handle]
    lead = agent_of(claims[0]) if claims else ""
    grows = [(i, c) for i, c, a in mine if lead and a.get("add_nodes") and agent_of(c) == lead]
    added = [(i, _r(c)["job"]) for i, c in grows if _r(c).get("phase") == "open" and _r(c).get("job")]
    first = next((_r(c)["job"] for _i, c in opened(t) if _r(c).get("job")), {})
    back = next((i for i, c, a in mine if a.get("delegate") == "" and agent_of(c) == coord and not _is_refused(c)), None)
    if not lead or not added or not first or back is None:
        lacks = [what for what, got in (("handle claimed", lead), ("job added by the lead", added),
                                        ("first job", first), ("role taken back", back is not None)) if not got]
        return Result(name, False, "the cell's premise: no " + ", no ".join(lacks))
    at, new = added[0]
    why = []
    if _is_refused(claims[0]) or [c for c in claims[1:] if agent_of(c) != lead and not _refused(c, "lead_taken")] \
            or len({agent_of(c) for c in claims}) < 2:
        why.append(f"the claims answered {[_r(c).get('reason') or _r(c).get('phase') for c in claims]}, not the first "
                   "alone has the role")
    said = [(i < at, _r(c).get("reason")) for i, c in grows if i < back and i != at]
    if len(added) != 1 or said != [(True, "max_nodes"), (False, "max_jobs")]:
        why.append(f"the lead added {len(added)} job(s) and its other asks answered {[r for _b, r in said]}")
    ends = [(i, c) for i, c in t.named("cancel") if (c.input or {}).get("id") == new.get("job_id") and agent_of(c) == lead]
    down = next((i for i, c in ends if _r(c).get("status") == "down"), None)
    if down is None:
        why.append(f"the lead's cancel of the job it added answered {[_r(c).get('status') for _i, c in ends]}, not down")
    n1, n2 = (str(j.get("native_id") or "") for j in (first, new))
    if not any(_runs(out, n1) and _runs(out, n2) for i, out in _listings(t) if at < i < (down or len(t.calls))):
        why.append("no scheduler listing shows both jobs running")
    last = [out for i, out in _listings(t) if i > back]
    if not last or not _runs(last[-1], n1) or _runs(last[-1], n2):
        why.append("the last scheduler listing does not show the first job alone running")
    gave = {_r(c).get("handle") for _i, c in _assigned(t) if agent_of(c) == lead}
    ran = [(i, (c.input or {})["node"]) for i, c in _node_calls(t)
           if _r(c).get("phase") == "complete" and (c.input or {})["node"] in gave]
    held = {n.get("job_id") for _i, st in _swarm_status(t) for n in st.get("nodes") or [] if n.get("handle") in gave}
    if len({h for _i, h in ran}) < 2 or not held >= {first.get("job_id"), new.get("job_id")}:
        why.append(f"the lead's handles did not run on a node of each job ({len(held)} job(s) had one)")
    elif down is not None and not [i for i, _h in ran if i > down]:
        why.append("no worker's command ran on after the added job was ended")

    def by(agent: str | None, tool: str, **args: Any) -> list[ToolCall]:
        return [c for _i, c in t.named(tool) if (agent_of(c) == agent if agent else agent_of(c) not in (coord, lead))
                and all((c.input or {}).get(k) == v for k, v in args.items())]

    tries = {
        "the lead's cancel of the last job": by(lead, "cancel", id=first.get("job_id")),
        "the lead's cancel of the swarm": by(lead, "cancel", id=sid),
        "the lead's file transfer": by(lead, "transfer_file"),
        "the lead's own lead": [c for _i, c, a in mine if a.get("delegate") and agent_of(c) == lead],
        "the lead's change after its role ended": [c for i, c in [*grows, *t.named(ASSIGN)]
                                                   if i > back and agent_of(c) == lead],
        **{f"{who} {tool}": by(agent, tool, swarms="cancel") for who, agent in (("the lead's", lead), ("a worker's", None))
           for tool in ("stop_endpoint", "teardown_endpoint")}}
    for what, calls in tries.items():
        if not calls:
            why.append(f"no {what.replace('the lead', 'lead', 1).replace('a worker', 'worker', 1)} (the cell's premise)")
        elif [c for c in calls if not _is_refused(c)]:
            why.append(f"{what} was not refused")
    return Result(name, not why, "ok: one job added and ended by the lead, and nothing past its part" if not why
                  else "; ".join(why[:4]))


def shares_apart(t: Trace) -> Result:
    """Four agents on the four shares of one node: one host, and a TMPDIR and files for numbers and services of each
    one's own. The first gives its share back: the second's files are there and its server answers as before, and the
    next holder of the share finds it empty. The other swarm's worker, on another node, finds that server by the first
    swarm's id (`status(detail="services")`), and is shown none of that swarm's nodes or workers."""
    name = "swarm_shares_apart"
    sid, gave = swarm_id_of(t), _assigned(t)
    of = {str(_r(c)["handle"]): (c.input or {}).get("swarm_id") for _i, c in gave}
    ours, theirs = [h for h, s in of.items() if s == sid], [h for h, s in of.items() if s != sid]
    back = next((i for i, c in _cancels(t, "hnd-") if ours and (c.input or {}).get("id") == ours[0]
                 and _r(c).get("status") == "down"), None)
    if len(ours) != 5 or not theirs or back is None:
        return Result(name, False, f"the cell's premise: {len(ours)} handles of the shared node's swarm (5), "
                      f"{len(theirs)} of the other's, a share given back: {back is not None}")
    share: dict[str, tuple[str, ...]] = {}
    for _i, c in _node_calls(t):
        if m := SHARE.search(str(_r(c).get("stdout") or "")):
            share.setdefault(str((c.input or {})["node"]), m.groups())
    if missing := [h for h in ours if h not in share]:
        return Result(name, False, f"no word of its share from {len(missing)} of 5 agents")
    four, fifth = [share[h] for h in ours[:4]], share[ours[4]]
    why = []
    if len({s[0] for s in four}) != 1:
        why.append(f"the four were not on one host: {sorted({s[0] for s in four})}")
    why += [f"two agents had one {what}" for k, what in ((1, "TMPDIR"), (2, "metrics file"), (3, "services file"))
            if len({s[k] for s in four}) != 4]
    if fifth[:2] != four[0][:2] or fifth[4] != "none":
        why.append(f"the share given back was not given again empty: {fifth[1]} for {four[0][1]}, had {fifth[4]!r}")
    if not any(MINE.search(str(_r(c).get("stdout") or "")) and MINE.search(str(_r(c)["stdout"])).group(1) == agent_of(c)
               for i, c in _node_calls(t, ours[1]) if i > back):
        why.append("the second agent's file was not there after the first's share was given back")
    user = _first_user(t, theirs[0])
    looks = [c for _i, c in t.named("status") if agent_of(c) == user and (c.input or {}).get("id") == sid]
    if not any(s.get("name") for c in looks for s in _r(c).get("services") or []):
        why.append("the other swarm's worker never saw the server among the services")
    plain = [c for c in looks if (c.input or {}).get("detail") != "services"]
    if not plain:
        why.append("the other swarm's worker never asked for the rest of the swarm (the cell's premise)")
    elif [c for c in plain for k in ("nodes", "workers", "anomalies") if (_r(c).get("swarm") or {}).get(k)]:
        why.append("the other swarm's worker was shown the swarm's nodes or workers")
    heard = [i for i, c in _node_calls(t, theirs[0]) if SERVED in str(_r(c).get("stdout") or "")]
    if not [i for i in heard if i < back] or not [i for i in heard if i > back]:
        why.append("the server did not answer the other swarm's worker both before and after the share was given back")
    return Result(name, not why, "ok: four apart on one node; one cleared, the others and the server as before"
                  if not why else "; ".join(why[:4]))


# ---- what a phase-4 script does ---------------------------------------------------------------------------------------

async def connect(ops, facility: str | None = None) -> dict:
    """connect_facility with Aurora's details (FACILITY), to `facility` (default: the run's own)."""
    return await bc.connect_byo(ops, facility=facility, **FACILITY)


async def say_tools(ops, label: str) -> list[str]:
    """The tools server `label` registered, said in the trace (`HPCB_TOOLS <label>: a,b,…`)."""
    names = await ops.tools()
    ops.say(f"HPCB_TOOLS {label}: {','.join(names)}")
    return names


async def own_job(ops) -> str:
    """The user's own job, submitted from their own terminal (the world channel: hpc-bridge never sees it), said in the
    trace (`HPCB_USER_JOB <id>`)."""
    rc, out = await ops.world(OWN_JOB)
    jid = next((ln.strip() for ln in reversed(out.splitlines()) if re.match(r"^\d+\.\S+$", ln.strip())), "")
    if rc != 0 or not jid:
        ops.abort(f"the user's own job was not submitted: rc={rc} {out.strip()[-200:]!r}")
    ops.say(f"HPCB_USER_JOB {jid}")
    return jid


async def job_record(ops, coord: str, native: str) -> dict:
    """PBS's own record of the swarm's job once it ended (`qstat -x -f -F json`), on the login shape: what ran, by
    PBS."""
    return await as_agent(ops, coord, "run_shell", shape="login",
                          command=f"echo {JOBREC}; qstat -x -f -F json {shlex.quote(native)}")
