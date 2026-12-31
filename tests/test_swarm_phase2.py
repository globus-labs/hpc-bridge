"""Swarm phase 2 (vault `Planned/Agent swarms.md` §5–§8, §13 "Phase 2"; D9, D13, D16, D18).

What it is: hpc-bridge stays a tool that connects ONE agent to compute. When a harness runs several agents through one
hpc-bridge process (a swarm), each agent is told apart by the request's own MCP `_meta`, so each gets its own shell and
its own spend yes. A swarm is asked for with one new tool, `open_swarm`, which states the swarm's budget in plain
scheduler terms and opens only after the USER confirms it themselves, in their own terminal, with a fresh Globus
sign-in — never on a yes the agent relays. Phase 2 submits nothing: it opens the swarm's budget, and refuses spend to
every agent but the one that asked for it. A client that sends no `_meta` (Claude Code) sees no change at all.
(Since 2026-12-20, the user's ruling: the spend yes is the CONVERSATION's — one relayed by any agent of a root covers
every agent of it; an agent of another root, or the implicit agent, needs its own. Shells stay per agent. Claude Code
names its agents by the plugin hook's stamp: tests/test_agent_identity.py.)

Written failing first (stage A, c0a5ea0: strict xfails; the one-agent guards green); green with the build (stage B),
the marks off. Fix round 1 (tests/test_swarm_phase2_r1.py) keeps the confirmation's Globus id_token again (the revised
ruling), so its forged-row test, with signed tokens, lives there.

The surface these tests are written against (the stage-A checkpoint fixes it):

- `hpc_bridge.agents`: its `META_SOURCES` are the only place a harness's key is named (Antigravity's
  "antigravity.google/conversation_id" and "…/root_conversation_id" here). `resolve(ctx) -> Agent`: the request's
  `_meta` (ctx.request_context.meta, the SDK's RequestParams.Meta; extra keys in `model_extra`), else a hook's stamp,
  else the one implicit agent. `Agent(id, root, main)`, `.session(session_id) -> str`: the implicit agent's is the
  session_id as given (unchanged); a named agent's is its own, never another agent's. NO tool gains an argument for
  this.
- The busy guard is per agent; the spend yes is per conversation (`Agent.consent`, the user's ruling of 2026-12-20:
  one relayed by any agent of a root covers every agent of it; another root's agent, or the implicit agent, needs its
  own).
- MCP tool 19, `open_swarm` (flat arguments, HPC vocabulary): agents (required), walltime ("HH:MM:SS", required),
  nodes_per_agent (1; ONE job of agents × nodes_per_agent nodes, the agents share it — the code review's slice 7
  removed the unbuilt job-per-agent mode), queue (the facility's default), account (the session's), cap (the worst
  case), deadline_hours (the walltime — since 2026-12-18 plus 2 h for the queue —; at most 168, now 47), swarm_id (to
  collect the user's confirmation). Answers
  `models.SwarmResult` {phase: needs_confirmation | open | refused, reason, swarm: {swarm_id "swm-"+12 hex, state
  requested | open, coordinator, requested_at}, terms: {facility, agents, nodes_per_agent, jobs, nodes_per_job,
  walltime, queue, account, request (the scheduler line, as a user writes it), hours_per_agent, deadline_hours,
  at_deadline ("drain"), dead_man_minutes (60, D19), cap, unit, rate (per node-hour), worst_case, binds}, digest,
  confirm_command, notice}. reason: needs_confirmation — out_of_band | confirmation_invalid; refused — swarm_worker |
  invalid | no_facility | no_login. The same request again (same agent, same terms) is the same swarm, never a second.
- `hpc_bridge.swarm`: `terms_digest(terms) -> str` (sha256 hex of the terms' canonical JSON), `confirm_nonce(swarm_id,
  digest) -> str`, and two seams the tests fake: `login_identity(app) -> str | None` (the hpc-bridge login's Globus
  identity, from its token storage) and `verify_id_token(token) -> dict` (Globus's signature; raises otherwise).
- `hpc_bridge.confirm`: the console command `hpc-bridge confirm <swm-id>` (server.main dispatches it). `confirm(swarm_id,
  *, sign_in=None, ask=None, state_dir=None) -> ConfirmResult(ok, reason, swarm_id, digest, text)`: shows the terms,
  asks, then a fresh Globus sign-in (`sign_in(*, nonce, identity, message) -> SignedIn(id_token, …)`; prompt=login)
  whose `sub` is the identity the swarm was asked under, whose `iat` is after the request, whose `nonce` is
  confirm_nonce(swarm_id, digest); then writes a `swarm_confirm` row while the digest is still the one shown. reason:
  stale_sign_in | other_identity | other_terms | terms_changed | not_requested | declined | unknown_swarm.
- The ledger: tables `swarm` and `swarm_confirm` (the user's confirmation, its Globus-signed id_token kept for the
  swarm's life and deleted when it closes); an earlier ledger gains them on open. Fix round 1
  (tests/test_swarm_phase2_r1.py) removed the phase-3 reservation (`swarm_agent`, `reserve_swarm_agent`) and its tests:
  no product code called it.
- Roles (D13): the coordinator is the agent that asked. While a swarm is open in this process every other agent — one
  with no `_meta` included — is a worker, refused open_swarm and every spend path (status/phase "refused", reason
  "swarm_worker", a notice that says to ask the coordinator); its free calls run.
"""
from __future__ import annotations

import asyncio
import json
import re
import sqlite3
import sys
import time
import uuid
from pathlib import Path
from types import SimpleNamespace

import pytest
from mcp.server.fastmcp import Context, FastMCP  # module level: FastMCP resolves a tool's annotations here

from hpc_bridge.core import Core
from hpc_bridge.profile import Profile
from hpc_bridge.server import AppCtx
from tests.fakes import FakeFacility
from tests.support.runners import _FakeRunner, _Res
from tests.support.sessions import _confirm_slurm

HERE = Path(__file__).resolve().parent
FIX = HERE / "pool_fixtures"
AGENT_KEY = "antigravity.google/conversation_id"
ROOT_KEY = "antigravity.google/root_conversation_id"
ROOT = "root-7f3e2a10-swarm"
OTHER_ROOT = "root-0b1c2d3e-other"   # another conversation of the same harness
COORD, W1, W2 = "conv-coordinator-0001", "conv-worker-0001", "conv-worker-0002"
W3_OTHER = "conv-worker-0003"   # an agent of OTHER_ROOT
USER = "b6f1c2d4-1111-4a2b-8c3d-000000000001"     # the hpc-bridge login's Globus identity
OTHER = "b6f1c2d4-1111-4a2b-8c3d-000000000002"    # someone else's
SWM = re.compile(r"^swm-[0-9a-f]{12}$")
# ONE 2-node job the two agents share, 2 h (a swarm's only mode)
TERMS = {"agents": 2, "walltime": "02:00:00"}

# the tools of 0.1.27 and the arguments each REQUIRES (less the endpoint handoff's, deleted in consolidation Stage 3):
# phase 2 adds none to any of them
MAIN_REQUIRED = {"authenticate": [], "complete_login": ["code"], "complete_preauth": ["code"], "list_facilities": [],
                 "connect_facility": ["facility"], "ensure_endpoint_up": [], "stop_endpoint": [], "teardown_endpoint": [],
                 "login_shell": ["command"], "run_shell": ["command"], "poll_task": ["task_id"], "reset_session": [],
                 "run_batch": [], "submit_job": [], "status": [], "cancel": ["id"], "open_campaign": []}


# ---- the calls, as a client sends them: through FastMCP's own argument handling, with the request's own _meta ----

def _meta(agent: str, root: str = ROOT) -> dict:
    return {AGENT_KEY: agent, ROOT_KEY: root}


class _Ctx:
    """The slice of an MCP Context a tool reads: the lifespan's session and the request's `_meta` — the SDK's own
    RequestParams.Meta, extra keys and all. `with_meta=False`: a context with no `meta` attribute at all (the shape the
    existing tests' contexts have)."""

    def __init__(self, app, meta: dict | None = None, *, with_meta: bool = True):
        from mcp.types import RequestParams

        rc = SimpleNamespace(lifespan_context=Core(app))
        if with_meta:
            rc.meta = None if meta is None else RequestParams.Meta.model_validate(meta)
        self.request_context = rc

    async def report_progress(self, *a, **k):
        pass


async def _call(app, tool: str, *, agent: str | None = None, root: str = ROOT, **args):
    """One tool call through FastMCP's tool manager (an argument the tool does not take is dropped, as it is for a real
    client), from `agent` of conversation `root` (its `_meta`), else with no `_meta` (a one-agent client)."""
    from hpc_bridge import server

    return await server.mcp._tool_manager.call_tool(tool, args,
                                                    context=_Ctx(app, _meta(agent, root) if agent else None))


def _apps_runners(app, res=None, *, pending=False) -> list:
    made: list = []

    def factory(eid, user_endpoint_config=None, **_kw):
        r = _FakeRunner(eid, res or _Res(0, "ok\n", ""), pending=pending)
        r.user_endpoint_config = dict(user_endpoint_config or {})
        made.append(r)
        return r

    app.runner_factory = factory
    return made


def _warm(*, pending=False, confirmed=True):
    f = FakeFacility()
    f.workers = 1
    app = AppCtx(facility=f, profile=Profile())
    made = _apps_runners(app, pending=pending)
    if confirmed:
        _confirm_slurm(app)
    return app, made


def _sessions(runners) -> list[str]:
    """The session dir each command sent was wrapped in (session_shell.wrap puts `<root>/sessions/<id>` in it)."""
    out = []
    for r in runners:
        for c in r.commands:
            m = re.search(r"/sessions/([A-Za-z0-9_-]+)", c)
            if m and not m.group(1).startswith("_hpc-bridge"):
                out.append(m.group(1))
    return out


# ---- a world a swarm can be asked for in: hpc-bridge's own SSH endpoint (batch phase 3a's), the Globus parts faked ----

class _Globus:
    """The fake Globus Auth. `signed`: every id_token it issued (token -> claims); `verify` refuses any other. `sign_in`
    makes the confirm command's sign-in: a fresh login of `sub`, its token issued at `iat` (default: now, after any
    request), echoing the nonce it is asked for unless `nonce` says otherwise; `last_authentication` (Globus's time of
    the user's last actual sign-in) defaults to the token's `iat`, None leaves it out. Its claims are the ones Globus
    Auth's id_tokens carry — `last_authentication`, no `auth_time` (the live checks of 2026-12-02)."""

    def __init__(self):
        self.signed: dict[str, dict] = {}
        self.sign_ins: list[dict] = []
        # the sign-in also gives a token for the exchange's scope (stage B r3), living `exchange_life` s: the only
        # token a swarm's nodes get (the code review's slice 7 dropped the login-consented fallback)
        self.exchange_tokens = True
        self.exchange_life = 172800.0

    def mint(self, claims: dict) -> str:
        tok = f"idt-{uuid.uuid4().hex}"
        self.signed[tok] = dict(claims)
        return tok

    def verify(self, token: str) -> dict:
        if token not in self.signed:
            raise ValueError("signature verification failed")
        return dict(self.signed[token])

    def sign_in(self, *, sub: str = USER, iat: int | None = None, nonce: str | None = None,
                last_authentication: int | str | None = "iat"):
        from hpc_bridge.confirm import SignedIn

        echo = nonce   # None: echo the nonce the command asks for

        def sign(*, nonce: str, identity: str | None = None, message: str = "", **_kw):
            self.sign_ins.append({"nonce": nonce, "identity": identity, "message": message})
            issued = int(time.time()) if iat is None else int(iat)
            claims = {"sub": sub, "nonce": nonce if echo is None else echo, "aud": "hpc-bridge-native-client",
                      "iat": issued, "exp": issued + 172800, "iss": "https://auth.globus.org"}
            if last_authentication is not None:
                claims["last_authentication"] = issued if last_authentication == "iat" else int(last_authentication)
            if self.exchange_tokens:
                return SignedIn(id_token=self.mint(claims), exchange_token=f"xch-{uuid.uuid4().hex}",
                                exchange_expires_at=issued + self.exchange_life)
            return SignedIn(id_token=self.mint(claims))

        return sign


def _fake_globus(monkeypatch) -> _Globus:
    from hpc_bridge import swarm

    g = _Globus()
    monkeypatch.setattr(swarm, "login_identity", lambda app: USER)
    monkeypatch.setattr(swarm, "verify_id_token", g.verify)
    return g


def _world(tmp_path):
    """Batch phase 3a's world (hpc-bridge's own SSH endpoint, a bash login node with a fake Slurm), with what a swarm's
    open needs since phase 3 submits its job: the exchange (tests/swarm_world.py's fake), `uv` for the counterpart's
    venv on the login node, and the login shape's function task (the exchange token's file)."""
    import types

    from tests.swarm_world import _UV, LINGER_S, FakeClock, FakeExchange, LoginRunner
    from tests.test_campaign_phase3a import _world as campaign_world

    w = campaign_world(tmp_path)
    uv = w.sched.bin / "uv"
    uv.write_text(_UV.replace("$LINGER_S", str(LINGER_S)))
    uv.chmod(0o755)
    w.login.functions, w.login.sent = [], []
    w.login.submit_function = types.MethodType(LoginRunner.submit_function, w.login)
    w.app.exchange = FakeExchange(FakeClock())
    return w


def _not_the_swarms(rows: list[dict]) -> list[dict]:
    """Ledger rows other than a swarm's own job and envelope (phase 3 submits one for an open swarm)."""
    return [r for r in rows if r.get("source") != "swarm" and not str(r.get("approved_by") or "").startswith("swm-")]


async def _ask(w, agent: str = COORD, **over):
    return await _call(w.app, "open_swarm", agent=agent, **{**TERMS, **over})


def _user_confirms(g: _Globus, sid: str, **sign):
    """The USER, in their own terminal: `hpc-bridge confirm <sid>` with a (faked) fresh Globus sign-in."""
    from hpc_bridge import confirm

    return confirm.confirm(sid, sign_in=g.sign_in(**sign), ask=lambda q: "yes")


async def _opened(w, g: _Globus, agent: str = COORD, **over):
    ask = await _ask(w, agent, **over)
    assert ask.phase == "needs_confirmation" and SWM.match(ask.swarm.swarm_id), ask
    done = _user_confirms(g, ask.swarm.swarm_id)
    assert done.ok, done
    out = await _call(w.app, "open_swarm", agent=agent, swarm_id=ask.swarm.swarm_id)
    assert out.phase == "open" and out.swarm.swarm_id == ask.swarm.swarm_id, out
    return out


def _ledger():
    from hpc_bridge.ledger import Ledger

    return Ledger.open()


def _rows(table: str, **where) -> list[dict]:
    led = _ledger()
    try:
        q = f"select * from {table}" + (" where " + " and ".join(f"{k} = ?" for k in where) if where else "")
        return [dict(r) for r in led._con.execute(q, tuple(where.values()))]
    finally:
        led.close()


def _refused_by_role(out) -> bool:
    phase = getattr(out, "phase", None) or getattr(out, "status", None)
    return (phase == "refused" and getattr(out, "reason", None) == "swarm_worker"
            and "coordinator" in (getattr(out, "notice", None) or ""))


# ================================================================================================================
# 1. Who is calling: the request's own _meta, else the one implicit agent
# ================================================================================================================

def test_the_resolver_reads_the_harnesss_per_agent_key_and_no_other():
    """Only the documented per-agent key names an agent: a look-alike key (another harness's, or the swarm's own id)
    is no agent, and the per-agent key alone is."""
    from hpc_bridge import agents

    for meta in ({"example.org/conversation_id": W1}, {"conversation_id": W1}, {ROOT_KEY: W1}):
        assert agents.resolve(_Ctx(object(), meta)).implicit, meta
    a = agents.resolve(_Ctx(object(), {AGENT_KEY: W1}))
    assert (a.id, a.root) == (W1, None)


def test_the_resolver_reads_the_requests_own_meta():
    from hpc_bridge import agents

    a = agents.resolve(_Ctx(object(), _meta(W1)))
    assert (a.id, a.root, a.implicit) == (W1, ROOT, False)


def test_no_meta_is_the_one_implicit_agent():
    from hpc_bridge import agents

    ids = set()
    for ctx in (_Ctx(object()), _Ctx(object(), {"progressToken": 7}), _Ctx(object(), with_meta=False),
                _Ctx(object(), {ROOT_KEY: ROOT})):   # the swarm's id alone names no agent
        a = agents.resolve(ctx)
        assert a.implicit, (ctx, a)
        ids.add(a.id)
    assert len(ids) == 1


async def test_the_sdk_hands_a_tools_meta_to_the_resolver():
    """End to end over the MCP SDK (in memory): the client's `_meta` on tools/call reaches the tool's Context
    (mcp/shared/session.py: request_meta; lowlevel/server.py: RequestContext(meta=…)) and the resolver reads it there."""
    from mcp.shared.memory import create_connected_server_and_client_session

    from hpc_bridge import agents

    probe = FastMCP("probe")

    @probe.tool()
    async def who(ctx: Context) -> str:
        a = agents.resolve(ctx)
        return f"{a.implicit}:{a.id}:{a.root}"

    async with create_connected_server_and_client_session(probe) as client:
        got = await client.call_tool("who", {}, meta=_meta(W2))
        bare = await client.call_tool("who", {})
    assert got.content[0].text == f"False:{W2}:{ROOT}"
    assert bare.content[0].text.startswith("True:")


def test_agents_sessions_are_valid_distinct_and_stable():
    from hpc_bridge import agents
    from hpc_bridge.session_shell import Session

    implicit = agents.resolve(_Ctx(object()))
    assert implicit.session("default") == "default" and implicit.session("build") == "build"   # today's, unchanged
    named = [agents.resolve(_Ctx(object(), _meta(x))) for x in (W1, W2, "x" * 200)]
    seen = set()
    for ag in named:
        for sid in ("default", "build"):
            s = ag.session(sid)
            Session(s, "/tmp")              # a valid session id, whatever the agent's id
            assert s == ag.session(sid)     # stable
            assert s not in seen and s not in ("default", "build")
            seen.add(s)


# ---- guards: green now, green after — nothing changes for a one-agent client --------------------------------------------

def test_no_existing_tool_gains_an_argument_or_changes_a_default():
    """Phase 2 adds no argument to any 0.1.27 tool (identity comes from `_meta`, never a new knob), requires nothing
    new, and keeps run_shell's session_id default."""
    from hpc_bridge import server

    tools = {t.name: t for t in asyncio.run(server.mcp.list_tools())}
    for name, required in MAIN_REQUIRED.items():
        schema = tools[name].inputSchema
        assert sorted(schema.get("required", [])) == sorted(required), name
        assert "agent_id" not in schema["properties"], name
    assert tools["run_shell"].inputSchema["properties"]["session_id"]["default"] == "default"


def test_no_harness_is_named_in_any_tool():
    from hpc_bridge import server

    for t in asyncio.run(server.mcp.list_tools()):
        text = json.dumps({"name": t.name, "schema": t.inputSchema, "description": t.description}).lower()
        for word in ("antigravity", "gemini", "agy"):
            assert not re.search(rf"\b{word}\b", text), (t.name, word)


async def test_one_agent_client_keeps_the_default_session():
    app, made = _warm()
    from hpc_bridge import server

    for ctx in (_Ctx(app), _Ctx(app, with_meta=False)):
        out = await server.run_shell("pwd", ctx, shape="login")
        assert out.phase == "complete", out
    assert _sessions(made) == ["default", "default"]


async def test_one_agent_client_names_its_own_sessions_as_today():
    app, made = _warm()
    await _call(app, "run_shell", command="pwd", shape="login", session_id="build")
    await _call(app, "run_shell", command="pwd", shape="login")
    assert _sessions(made) == ["build", "default"]


async def test_one_agent_client_yes_covers_its_own_calls():
    app, _made = _warm(confirmed=False)
    assert (await _call(app, "run_shell", command="echo hi")).phase == "needs_confirmation"
    assert (await _call(app, "ensure_endpoint_up", confirm_spend=True)).status == "up"
    assert (await _call(app, "run_shell", command="echo hi")).phase == "complete"
    assert (await _call(app, "ensure_endpoint_up")).status == "up"


async def test_one_agent_client_busy_guard_unchanged():
    app, _made = _warm(pending=True)
    first = await _call(app, "run_shell", command="sleep 600", shape="login")
    assert first.phase == "running", first
    again = await _call(app, "run_shell", command="hostname", shape="login")
    assert again.phase == "failed" and "still has a task running" in (again.notice or ""), again


async def test_before_any_swarm_a_second_agent_is_asked_as_today_never_refused():
    """No swarm open: no roles. Another agent's billed call is a spend question, as a one-agent client's is."""
    app, _made = _warm(confirmed=False)
    out = await _call(app, "ensure_endpoint_up", agent=W2)
    assert out.status == "needs_confirmation", out


# ================================================================================================================
# 2. Per-agent state: the shell, the busy guard, the spend yes
# ================================================================================================================

@pytest.mark.parametrize("session_id", [None, "default", "build"])
async def test_two_agents_never_share_a_shell(session_id):
    app, made = _warm()
    extra = {} if session_id is None else {"session_id": session_id}
    for agent in (W1, W2):
        out = await _call(app, "run_shell", agent=agent, command="export HPCB_MARK=x; pwd", shape="login", **extra)
        assert out.phase == "complete", out
    dirs = _sessions(made)
    assert len(dirs) == 2 and dirs[0] != dirs[1], dirs


async def test_one_agents_running_command_never_makes_another_agent_busy():
    app, made = _warm(pending=True)
    first = await _call(app, "run_shell", agent=W1, command="sleep 600", shape="login")
    assert first.phase == "running", first
    other = await _call(app, "run_shell", agent=W2, command="hostname", shape="login")
    assert other.phase == "running" and other.task_id != first.task_id, other    # sent, not refused as busy
    again = await _call(app, "run_shell", agent=W1, command="hostname", shape="login")
    assert again.phase == "failed" and "still has a task running" in (again.notice or ""), again   # its own: busy
    assert len(_sessions(made)) == 2


async def test_a_reset_resets_only_the_calling_agents_session():
    app, made = _warm()
    await _call(app, "run_shell", agent=W1, command="cd /tmp", shape="login")
    await _call(app, "reset_session", agent=W2, shape="login")
    dirs = _sessions(made)
    assert len(dirs) == 2 and dirs[0] != dirs[1], dirs


async def test_a_yes_covers_every_agent_of_its_conversation_and_never_another():
    """Consent is the user's conversation's (the user's ruling of 2026-12-20, replacing phase 2's "one agent's yes
    never covers another"): a yes one agent relays covers every agent of its root; an agent of another root, and the
    implicit agent, still need their own. The shells stay apart."""
    app, made = _warm(confirmed=False)
    yes = await _call(app, "ensure_endpoint_up", agent=W1, confirm_spend=True)
    assert yes.status == "up", yes
    same = await _call(app, "run_shell", agent=W2, command="echo hi")          # W2: W1's conversation
    assert same.phase == "complete", same
    assert (await _call(app, "ensure_endpoint_up", agent=W2)).status == "up"
    sent = sum(len(r.commands) for r in made)
    ask = await _call(app, "ensure_endpoint_up", agent=W2, root=OTHER_ROOT)  # the same id, another conversation
    assert ask.status == "needs_confirmation", ask
    ran = await _call(app, "run_shell", agent=W3_OTHER, root=OTHER_ROOT, command="echo hi")
    assert ran.phase == "needs_confirmation", ran
    nameless = await _call(app, "run_shell", command="echo hi")                # the implicit agent
    assert nameless.phase == "needs_confirmation", nameless
    assert sum(len(r.commands) for r in made) == sent            # nothing was sent on another conversation's yes
    own = await _call(app, "ensure_endpoint_up", agent=W3_OTHER, root=OTHER_ROOT, confirm_spend=True)
    assert own.status == "up", own                               # its own conversation's yes (no swarm, no roles)
    assert (await _call(app, "run_shell", agent=W3_OTHER, root=OTHER_ROOT, command="echo hi")).phase == "complete"
    assert (await _call(app, "run_shell", agent=W2, root=OTHER_ROOT, command="echo hi")).phase == "complete"
    dirs = _sessions(made)
    assert len(set(dirs)) == 2 and "default" not in dirs, dirs  # a shell per agent id (W2's, W3's), whatever the yes


# ================================================================================================================
# 3. open_swarm: the terms in scheduler words, the digest, the out-of-band step
# ================================================================================================================

async def test_open_swarm_asks_with_the_terms_their_digest_and_the_users_own_step(tmp_path, monkeypatch):
    from hpc_bridge import swarm

    _fake_globus(monkeypatch)
    w = _world(tmp_path)
    res = await _ask(w)
    assert res.phase == "needs_confirmation" and res.reason == "out_of_band", res
    sid = res.swarm.swarm_id
    assert SWM.match(sid) and res.swarm.state == "requested" and res.swarm.coordinator == COORD
    assert res.digest == swarm.terms_digest(res.terms.model_dump(mode="json"))
    assert re.fullmatch(r"[0-9a-f]{64}", res.digest)
    assert res.confirm_command and sid in res.confirm_command and "confirm" in res.confirm_command
    row = _ledger().swarm(sid)
    assert row["state"] == "requested" and row["digest"] == res.digest and row["coordinator"] == COORD
    assert row["identity"] == USER                      # the hpc-bridge login it was asked under
    assert _rows("swarm_confirm") == []
    assert w.compute == [] and not any(re.search(r"\b(sbatch|qsub)\b", c) for c in w.login.commands)


async def test_the_terms_are_the_scheduler_request_a_user_would_write(tmp_path, monkeypatch):
    _fake_globus(monkeypatch)
    w = _world(tmp_path)
    t = (await _ask(w)).terms                              # ONE 2-node job they share, 2 h, the default queue
    assert (t.agents, t.nodes_per_agent, t.jobs, t.nodes_per_job) == (2, 1, 1, 2)
    # deadline: the walltime plus the queue allowance (2 h: it counts from the user's sign-in, queue wait included)
    assert (t.walltime, t.queue, t.deadline_hours) == ("02:00:00", "main", 4.0)
    assert "sbatch" in t.request and "--nodes=2" in t.request and "02:00:00" in t.request and "main" in t.request
    # node-hours: its nodes × (the walltime + the 3 min a facility may bill past it)
    assert t.hours_per_agent == pytest.approx(2.05)
    assert t.rate > 0 and t.unit
    assert t.worst_case == pytest.approx(t.jobs * t.nodes_per_job * 2.05 * t.rate)
    assert t.cap == pytest.approx(t.worst_case)            # no cap named: the worst case
    assert "hpc-bridge" in t.binds and "start" in t.binds
    one = (await _ask(w, agents=3, walltime="01:00:00")).terms                # ONE job the agents share
    assert (one.jobs, one.nodes_per_job) == (1, 3) and "--nodes=3" in one.request
    assert one.worst_case == pytest.approx(3 * 1.05 * one.rate)


@pytest.mark.parametrize("over,word", [
    ({"deadline_hours": 48}, "47"),             # stage B r1: at most 47 h (the exchange token minted at the submit)
    ({"walltime": "30:00:00", "deadline_hours": 24}, "walltime"),
    ({"walltime": "2h"}, "HH:MM:SS"),
    ({"walltime": None}, "walltime"),
    ({"agents": None}, "agents"),
    ({"agents": 0}, "agents"),
    ({"nodes_per_agent": 0}, "nodes_per_agent"),
])
async def test_open_swarm_refuses_terms_it_cannot_hold_naming_the_fix(tmp_path, monkeypatch, over, word):
    _fake_globus(monkeypatch)
    w = _world(tmp_path)
    res = await _ask(w, **over)
    assert res.phase == "refused" and res.reason == "invalid" and word in (res.notice or ""), res
    assert _rows("swarm") == []


async def test_open_swarm_needs_a_facility_and_a_login(tmp_path, monkeypatch):
    from hpc_bridge import binding, swarm

    _fake_globus(monkeypatch)
    app = AppCtx(facility=binding._default_local_facility(unbound=True), profile=Profile())
    res = await _call(app, "open_swarm", agent=COORD, **TERMS)
    assert res.phase == "refused" and res.reason == "no_facility" and "connect_facility" in (res.notice or ""), res
    w = _world(tmp_path)
    monkeypatch.setattr(swarm, "login_identity", lambda app: None)
    res = await _ask(w)
    assert res.phase == "refused" and res.reason == "no_login", res
    assert _rows("swarm") == []


# ================================================================================================================
# 4. Out of band: only the user's own confirmation opens a swarm
# ================================================================================================================

async def test_a_relayed_confirm_spend_opens_nothing(tmp_path, monkeypatch):
    _fake_globus(monkeypatch)
    w = _world(tmp_path)
    first = await _ask(w, confirm_spend=True)          # the chat's yes, relayed by the agent on the very first call
    assert first.phase == "needs_confirmation", first
    sid = first.swarm.swarm_id
    for _ in range(3):
        again = await _call(w.app, "open_swarm", agent=COORD, swarm_id=sid, confirm_spend=True)
        assert again.phase == "needs_confirmation" and again.reason == "out_of_band", again
        assert again.swarm.swarm_id == sid and again.digest == first.digest
    again = await _ask(w, confirm_spend=True)          # the whole request again, with the yes
    assert again.phase == "needs_confirmation" and again.swarm.swarm_id == sid, again
    assert _ledger().swarm(sid)["state"] == "requested"
    assert _rows("swarm_confirm") == [] and len(_rows("swarm")) == 1


async def test_the_users_out_of_band_confirmation_opens_the_swarm_and_submits_its_one_job(tmp_path, monkeypatch):
    from hpc_bridge import swarm

    g = _fake_globus(monkeypatch)
    w = _world(tmp_path)
    ask = await _ask(w)
    sid = ask.swarm.swarm_id
    done = _user_confirms(g, sid)
    assert done.ok and done.reason is None and done.digest == ask.digest, done
    sent = g.sign_ins[-1]
    assert sent["identity"] == USER and sid in sent["message"]     # the browser page names the swarm
    assert sent["nonce"] == swarm.confirm_nonce(sid, ask.digest)
    row = _rows("swarm_confirm", swarm_id=sid)
    assert len(row) == 1 and row[0]["digest"] == ask.digest and row[0]["identity"] == USER
    out = await _call(w.app, "open_swarm", agent=COORD, swarm_id=sid)
    assert out.phase == "open" and out.swarm.state == "open" and out.digest == ask.digest, out
    assert _ledger().swarm(sid)["state"] == "open"
    assert _ledger().swarm(sid)["coordinator"] == COORD
    # phase 3 (flipped from phase 2's "submits nothing"): ONE job of the swarm's, through Jobs mode — never a block
    assert w.compute == [] and len(w.sched.calls("sbatch")) == 1
    assert [j["source"] for j in _rows("job")] == ["swarm"] and out.job is not None
    late = _user_confirms(g, sid)                                  # confirming an open swarm again: refused
    assert not late.ok and late.reason == "not_requested", late


@pytest.mark.parametrize("sign,reason", [
    ({"iat": "stale"}, "stale_sign_in"),
    ({"sub": OTHER}, "other_identity"),
    ({"nonce": "other-terms"}, "other_terms"),
])
async def test_a_sign_in_that_does_not_prove_the_users_fresh_yes_confirms_nothing(tmp_path, monkeypatch, sign, reason):
    from hpc_bridge import swarm

    g = _fake_globus(monkeypatch)
    w = _world(tmp_path)
    ask = await _ask(w)
    sid = ask.swarm.swarm_id
    if sign.get("iat") == "stale":           # a token issued BEFORE the swarm was asked for
        sign = {"iat": int(ask.swarm.requested_at) - 3600}   # past the stated clock skew (swarm.SKEW_S)
    if sign.get("nonce") == "other-terms":   # a sign-in bound to some other terms
        sign = {"nonce": swarm.confirm_nonce(sid, "0" * 64)}
    done = _user_confirms(g, sid, **sign)
    assert not done.ok and done.reason == reason, done
    assert _rows("swarm_confirm") == []
    out = await _call(w.app, "open_swarm", agent=COORD, swarm_id=sid)
    assert out.phase == "needs_confirmation", out
    assert _ledger().swarm(sid)["state"] == "requested"


async def test_terms_changed_while_the_user_signed_in_confirm_nothing(tmp_path, monkeypatch):
    g = _fake_globus(monkeypatch)
    w = _world(tmp_path)
    sid = (await _ask(w)).swarm.swarm_id
    inner = g.sign_in()

    def sign(**kw):     # while the browser is open, the swarm's terms change under the command
        led = _ledger()
        led._con.execute("update swarm set digest = ? where id = ?", ("f" * 64, sid))
        led.close()
        return inner(**kw)

    from hpc_bridge import confirm

    done = confirm.confirm(sid, sign_in=sign, ask=lambda q: "yes")
    assert not done.ok and done.reason == "terms_changed", done
    assert _rows("swarm_confirm") == []


def test_hpc_bridge_confirm_is_the_servers_own_console_command(tmp_path, monkeypatch, capsys):
    """`hpc-bridge confirm swm-…` (from the plugin: `uv run --directory <plugin> hpc-bridge confirm swm-…`): the console
    script dispatches it and never starts the MCP server; it shows the terms (the scheduler line) and their digest
    BEFORE the sign-in, asks, exits 0 once confirmed and non-zero otherwise, and never prints the id_token."""
    from hpc_bridge import confirm, server

    g = _fake_globus(monkeypatch)
    w = _world(tmp_path)
    ask = asyncio.run(_ask(w))
    sid = ask.swarm.swarm_id
    monkeypatch.setattr(server.mcp, "run", lambda *a, **k: pytest.fail("the MCP server started"))
    order: list[str] = []
    inner = g.sign_in()

    def sign(**kw):
        order.append(capsys.readouterr().out)          # what the user had seen when the browser opened
        return inner(**kw)

    monkeypatch.setattr(confirm, "sign_in", sign)

    def run(answer: str) -> int:
        monkeypatch.setattr("builtins.input", lambda prompt="": answer)
        monkeypatch.setattr(sys, "argv", ["hpc-bridge", "confirm", sid])
        try:
            rc = server.main()
        except SystemExit as exc:
            rc = exc.code
        return rc

    assert run("no") != 0 and not order and _rows("swarm_confirm") == []    # declined: no sign-in, nothing written
    capsys.readouterr()
    assert run("yes") == 0
    shown = order[-1]
    assert sid in shown and ask.digest[:12] in shown and ask.terms.request in shown
    out = capsys.readouterr().out
    assert not any(tok in shown + out for tok in g.signed)
    assert len(_rows("swarm_confirm", swarm_id=sid)) == 1


# ================================================================================================================
# 5. Roles: while a swarm is open, every other agent is a worker
# ================================================================================================================

async def test_a_worker_is_refused_open_swarm(tmp_path, monkeypatch):
    g = _fake_globus(monkeypatch)
    w = _world(tmp_path)
    sid = (await _opened(w, g)).swarm.swarm_id
    collect = await _call(w.app, "open_swarm", agent=W1, swarm_id=sid)
    assert _refused_by_role(collect), collect
    new = await _ask(w, W1)
    assert _refused_by_role(new), new
    assert len(_rows("swarm")) == 1


_SPEND = [
    ("ensure_endpoint_up", {"shape": "compute", "confirm_spend": True}),
    ("submit_job", {"command": "echo hi", "walltime": "00:10:00", "confirm_spend": True,
                    "envelope": {"deadline_hours": 1, "cap": 100}}),
    ("run_batch", {"command": "echo {n}", "rows": [{"n": 1}], "task_walltime_s": 60, "confirm_spend": True}),
    ("open_campaign", {"pool": {"max_blocks": 1, "walltime": "01:00:00", "task_walltime_s": 300, "partition": "main",
                                "whole_node": True}, "envelope": {"deadline_hours": 1, "cap": 100},
                       "confirm_spend": True}),
    ("run_shell", {"command": "sbatch job.sh", "shape": "login", "confirm_spend": True}),
]


@pytest.mark.parametrize("tool,args", _SPEND, ids=[t for t, _ in _SPEND])
async def test_a_workers_spend_call_is_refused_and_starts_nothing(tmp_path, monkeypatch, tool, args):
    g = _fake_globus(monkeypatch)
    w = _world(tmp_path)
    await _opened(w, g)
    sent = len(w.login.commands)
    out = await _call(w.app, tool, agent=W1, **args)
    assert _refused_by_role(out), out
    assert w.compute == [] and len(w.login.commands) == sent
    assert _not_the_swarms(_rows("job")) == [] and _rows("campaign") == [] and _not_the_swarms(_rows("envelope")) == []
    rt = w.app.shapes.get("compute")
    assert rt is None or rt.runner is None


async def test_a_call_with_no_meta_is_a_workers_while_a_swarm_is_open(tmp_path, monkeypatch):
    g = _fake_globus(monkeypatch)
    w = _world(tmp_path)
    await _opened(w, g)
    out = await _call(w.app, "ensure_endpoint_up", shape="compute", confirm_spend=True)   # no _meta
    assert _refused_by_role(out), out


# (A worker keeps its free login-shape calls: tests/test_swarm_pilot.py, test_a_free_login_shape_command_still_runs…)


# ================================================================================================================
# 6. A repeated request is the same swarm, never a second (no key to manage)
# ================================================================================================================

async def test_the_same_request_again_is_the_same_swarm_never_a_second(tmp_path, monkeypatch):
    g = _fake_globus(monkeypatch)
    w = _world(tmp_path)
    first = await _ask(w)
    again = await _ask(w)                                 # the duplicated turn
    assert again.swarm.swarm_id == first.swarm.swarm_id and again.digest == first.digest, again
    sid = first.swarm.swarm_id
    assert _user_confirms(g, sid).ok
    opened = await _call(w.app, "open_swarm", agent=COORD, swarm_id=sid)
    assert opened.phase == "open", opened
    assert (await _call(w.app, "open_swarm", agent=COORD, swarm_id=sid)).phase == "open"   # collecting twice: open
    late = await _ask(w)                                  # the first turn again, after all that: the same swarm, as it is
    assert late.swarm.swarm_id == sid and late.phase == "open", late
    assert len(_rows("swarm")) == 1
    other = await _ask(w, agents=3)                       # other terms, from the coordinator: another request
    assert other.phase == "needs_confirmation" and other.swarm.swarm_id != sid, other


async def test_other_terms_are_another_request(tmp_path, monkeypatch):
    _fake_globus(monkeypatch)
    w = _world(tmp_path)
    a, b = await _ask(w), await _ask(w, agents=3)
    assert a.swarm.swarm_id != b.swarm.swarm_id and len(_rows("swarm")) == 2


# ================================================================================================================
# 7. The ledger: the migration
# ================================================================================================================

def test_an_earlier_ledger_gains_the_swarm_tables_on_open(tmp_path):
    from hpc_bridge.ledger import Ledger

    d = tmp_path / "state"
    d.mkdir()
    con = sqlite3.connect(d / "ledger.sqlite3")
    con.executescript((FIX / "ledger-0.1.27.sql").read_text())
    con.execute("insert into batch (id, created_at, command, task_walltime_s, state) values "
                "('batch-0123456789ab', 1.0, 'echo', 60, 'done')")
    con.commit()
    con.close()
    led = Ledger.open(d)
    try:
        tables = {r[0] for r in led._con.execute("select name from sqlite_master where type='table'")}
        assert {"swarm", "swarm_confirm", "campaign"} <= tables
        cols = {r[1] for r in led._con.execute("pragma table_info(swarm)")}
        assert {"id", "state", "coordinator", "root_id", "identity", "terms", "digest", "requested_at"} <= cols
        assert led.batch("batch-0123456789ab")["state"] == "done"
        assert led.swarm("swm-000000000000") is None
    finally:
        led.close()
    Ledger.open(d).close()       # a second open is a no-op


# ================================================================================================================
# 8. The tool
# ================================================================================================================

def test_open_swarm_is_the_one_new_tool_with_few_flat_arguments():
    from hpc_bridge import server

    tools = {t.name: t for t in asyncio.run(server.mcp.list_tools())}
    assert "open_swarm" in tools and len(tools) == 23, sorted(tools)          # phase 3 adds assign_node; report_issue;
    # consolidation Stage 3 took the endpoint handoff's tool away; node_telemetry; wait_for; transfer_file
    schema = tools["open_swarm"].inputSchema
    props = schema["properties"]
    assert set(props) == {"agents", "walltime", "nodes_per_agent", "queue", "account", "cap",
                          "deadline_hours", "dead_man_minutes", "swarm_id",          # phase 3: D19's
                          "max_nodes", "max_jobs", "slices_per_node", "gpus_per_slice", "add_nodes", "delegate", "lead",
                          "facility"}, sorted(props)          # consolidation Stage 7: on which connected facility
    assert sorted(schema.get("required", [])) == []      # swarm_id alone collects; the rest is checked in the tool
    flat = {"string", "integer", "number", "boolean", "null"}
    for name, p in props.items():
        kinds = {p.get("type")} if "type" in p else {x.get("type") for x in p.get("anyOf", [])}
        assert kinds <= flat, (name, p)                   # no objects, no arrays (§2: call_mcp_tool)
    doc = tools["open_swarm"].description or ""
    first = doc.split("\n\n", 1)[0]
    assert "swarm" in first and "confirm" in first        # one paragraph: what it is, before the details
    for word in ("needs_confirmation", "hpc-bridge confirm", "swm-", "walltime", "queue", "account"):
        assert word in doc, word
