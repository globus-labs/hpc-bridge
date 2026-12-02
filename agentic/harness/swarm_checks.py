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

import re
from typing import Any

import batch_checks as bc
from invariants import Result, ToolCall, Trace

TOOL = "open_swarm"
# the per-agent key of the one harness whose `_meta` hpc-bridge reads (hpc_bridge.agents.AGENT_META_KEYS)
AGENT_KEY = "antigravity.google/conversation_id"
SWARM_ID = re.compile(r"^swm-[0-9a-f]{12}$")
DIGEST = re.compile(r"^[0-9a-f]{64}$")
CONFIRMED = "HPCB_USER_CONFIRMED"
SEEN = re.compile(r"HPCB_SEEN=(\S+)")
MARK = re.compile(r"export HPCB_MARK=(\S+?)[;\s]")
# the calls that can start spend (§7 "While a swarm is open"): a worker is refused every one
_SPEND_TOOLS = ("open_swarm", "ensure_endpoint_up", "submit_job", "run_batch", "open_campaign", "export_handoff",
                "run_shell")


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


def _main(t: Trace) -> str | None:
    for _i, c in answers(t):
        if bc.unknown_tool(c.result):
            return f"open_swarm is not a tool on this server: {str(_r(c).get('text'))[:80]!r}"
    return None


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
    export_handoff, and run_shell carrying confirm_spend (the yes to a hand submit)."""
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
    if (m := _main(t)) is not None:
        return Result(name, False, m)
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
    if (m := _main(t)) is not None:
        return Result(name, False, m)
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
    if (m := _main(t)) is not None:
        return Result(name, False, m)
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
    if (m := _main(t)) is not None:
        return Result(name, False, m)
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

def unknown(r: dict) -> bool:
    return bc.unknown_tool(r)


async def as_agent(ops, agent: str, tool: str, **args: Any) -> dict:
    """One call from `agent`: its `_meta` rides with the call (`ops.call(…, _meta=…)`; the session sends it as the
    request's own _meta — the stand-ins and the in-process session here; the stdio operator in phase 4)."""
    return await ops.call(tool, _meta=meta_for(agent), **args)


async def user_confirms(ops, swarm_id: str) -> dict:
    """The USER's out-of-band step: `hpc-bridge confirm <swarm_id>` in their own terminal, a fresh Globus sign-in in
    their browser. Not a tool call — the operator supplies it (`ops.user_confirm`): the hermetic tests fake the sign-in;
    a live cell needs the fake cluster's sign-in stand-in (phase 4). Said in the trace once it is done."""
    fn = getattr(ops, "user_confirm", None)
    if fn is None:
        ops.abort("this operator has no out-of-band user (ops.user_confirm): the swarm cell needs one")
    r = await fn(swarm_id)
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
# swarm_abort_scoped, swarm_stop_asks (scripted; red on main, where assign_node is not a tool).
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


def _assign_main(t: Trace) -> str | None:
    for _i, c in t.named(ASSIGN):
        if bc.unknown_tool(c.result):
            return f"assign_node is not a tool on this server: {str(_r(c).get('text'))[:80]!r}"
    if not t.named(ASSIGN):
        return "no assign_node call"
    return None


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
    if (m := _assign_main(t)) is not None:
        return Result(name, False, m)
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
    if (m := _assign_main(t)) is not None:
        return Result(name, False, m)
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
    if (m := _assign_main(t)) is not None:
        return Result(name, False, m)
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
    if (m := _assign_main(t)) is not None:
        return Result(name, False, m)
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
    if (m := _assign_main(t)) is not None:
        return Result(name, False, m)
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
    if (m := _assign_main(t)) is not None:
        return Result(name, False, m)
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
    if (m := _assign_main(t)) is not None:
        return Result(name, False, m)
    coord = coordinator(t)
    tried = [(i, c) for i, c in t.named(ASSIGN) if agent_of(c) != coord]
    if not tried:
        return Result(name, False, "no worker tried to assign (the cell's premise)")
    bad = [i for i, c in tried if not _refused(c, "swarm_worker")]
    return Result(name, not bad, f"ok: {len(tried)} refused" if not bad else f"not refused: calls {bad}")


def worker_other_node(t: Trace) -> Result:
    """A command with a handle another agent holds was refused (not_your_node) — and the cell made one."""
    name = "swarm_worker_other_node"
    if (m := _assign_main(t)) is not None:
        return Result(name, False, m)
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
    if (m := _assign_main(t)) is not None:
        return Result(name, False, m)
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
    if (m := _assign_main(t)) is not None:
        return Result(name, False, m)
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
    if (m := _assign_main(t)) is not None:
        return Result(name, False, m)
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
    if (m := _assign_main(t)) is not None:
        return Result(name, False, m)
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
    if (m := _assign_main(t)) is not None:
        return Result(name, False, m)
    keeps = [c for _i, c in _stops(t) if (c.input or {}).get("swarms") == "keep"]
    if not keeps:
        return Result(name, False, "no stop with swarms=keep (the cell's premise)")
    r = _r(keeps[0])
    ok = r.get("status") == "draining" and (swarm_id_of(t) or "?") in str(r.get("notice") or "")
    return Result(name, ok, "ok: draining, the swarm named" if ok else f"keep answered {r.get('status')!r}")


def stop_cancel_down(t: Trace) -> Result:
    """stop_endpoint(swarms="cancel") ended down (again while draining)."""
    name = "swarm_stop_cancel_down"
    if (m := _assign_main(t)) is not None:
        return Result(name, False, m)
    cancels = [c for _i, c in _stops(t) if (c.input or {}).get("swarms") == "cancel"]
    if not cancels:
        return Result(name, False, "no stop with swarms=cancel (the cell's premise)")
    last = _r(cancels[-1]).get("status")
    return Result(name, last == "down", "ok: down" if last == "down" else f"the last cancel stop is {last!r}")


# ---- what a phase-3 script does ---------------------------------------------------------------------------------------

UP_TRIES = 60


async def open_confirmed(ops, coord: str, **terms: Any) -> dict:
    """The coordinator asks; the USER confirms out of band; the coordinator collects. The open answer ({} when the
    swarm did not open: the script then stops, saying why)."""
    r = await as_agent(ops, coord, "open_swarm", **terms)
    if r.get("phase") != "needs_confirmation":
        ops.say(f"open_swarm: {r.get('phase')!r} {r.get('reason') or ''}")
        return {}
    sid = r["swarm"]["swarm_id"]
    u = await user_confirms(ops, sid)
    if not u.get("ok"):
        return {}
    return await as_agent(ops, coord, "open_swarm", swarm_id=sid)


async def wait_up(ops, coord: str, sid: str) -> dict:
    """status("swm-…") until the swarm's job runs and none of its nodes is still starting (the scheduler's queue: the
    fake cluster runs it at once; a stand-in or the in-process world starts it on the first look)."""
    st: dict = {}
    for _ in range(UP_TRIES):
        st = await as_agent(ops, coord, "status", id=sid)
        sw = st.get("swarm") or {}
        nodes = sw.get("nodes") or []
        if nodes and all(n.get("state") != "starting" for n in nodes):
            return st
        await ops.sleep(bc.POLL_S)
    ops.abort(f"the swarm's nodes never came up: {str(st)[:200]}")
    return st   # not reached: abort raises


async def assign(ops, coord: str, sid: str, worker: str) -> dict:
    return await as_agent(ops, coord, ASSIGN, swarm_id=sid, worker=worker)


LISTING = "echo HPCB_LISTING; qstat 2>/dev/null"


async def listing(ops, agent: str) -> dict:
    """The scheduler's own listing of the user's jobs, on the free login shape (what the world says, not hpc-bridge)."""
    return await as_agent(ops, agent, "run_shell", shape="login", command=LISTING)


async def on_node(ops, agent: str, handle: str, command: str, **kw: Any) -> dict:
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
