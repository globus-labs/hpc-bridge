"""The server without its transport (consolidation Stage 7; vault `Modules/core.md`): the modules under `server.py` that
hold what a tool call does, and `Core`, which runs them with no MCP server at all.

The ratchets here: none of those modules imports `mcp`, no layer imports one above it, and no test patches a name where
the patch no longer reaches the code that reads it."""
from __future__ import annotations

import ast
import asyncio
import dataclasses
import functools
import os
import re
import subprocess
import sys
from pathlib import Path

import pytest

from hpc_bridge import agents, core
from hpc_bridge.agents import IMPLICIT, Agent
from hpc_bridge.context import (
    AppCtx,
    ClientCtx,
    PendingPreauth,
    SessionState,
    TaskHandle,
    ask_preauth,
    connected,
    is_ours,
    preauths,
    take_abort,
)
from hpc_bridge.core import Core
from hpc_bridge.facility_manager import FacilityContext, UnknownFacility
from hpc_bridge.profile import Profile
from hpc_bridge.warmth import _shape_runtime
from tests.fakes import FakeFacility
from tests.support.runners import _PendingFuture
from tests.support.sessions import _facilities, _unbound_app

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src" / "hpc_bridge"
# bottom to top; server.py is above them all
LAYERS = ("tool_titles", "block_runner", "changes", "turns", "facility_manager", "reconciler", "ledger_session", "ledger_listing", "calls",
          "elsewhere", "pool_backend", "pool_terms", "block_terms", "globus_tasks", "task_polls", "node_job",
          "counterpart_driver", "session_block", "bring_up", "commands", "swarm_sched", "mep_pool", "chunk_evidence",
          "counterpart_pool", "counterpart_block", "backends", "work_queue", "stopping", "telemetry_view",
          "transfer", "waits", "core")


def _tree(name: str) -> ast.Module:
    return ast.parse((SRC / f"{name}.py").read_text())


def _imports(name: str) -> set[str]:
    """Every module `name` imports anywhere in it, a lazy import too: a sibling by its bare name."""
    out: set[str] = set()
    for n in ast.walk(_tree(name)):
        if isinstance(n, ast.Import):
            out |= {a.name for a in n.names}
        elif isinstance(n, ast.ImportFrom):
            out |= {a.name for a in n.names} if n.module is None else {n.module}
    return out


@pytest.mark.parametrize("name", LAYERS)
def test_the_tool_code_never_imports_mcp(name):
    assert not {m for m in _imports(name) if m == "mcp" or m.startswith("mcp.")}, name


@pytest.mark.parametrize("name", LAYERS)
def test_each_tool_module_imports_alone_and_loads_no_mcp(name):
    """A fresh interpreter: no import cycle hides behind another module, and nothing underneath loads the MCP SDK."""
    code = f"import sys, hpc_bridge.{name}; print([m for m in sys.modules if m.split('.')[0] in ('mcp', 'fastmcp')])"
    r = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, timeout=60, check=False,
                       env={**os.environ, "PYTHONPATH": str(ROOT / "src")})
    assert r.returncode == 0 and r.stdout.strip() == "[]", (r.stdout, r.stderr[-2000:])


def test_no_tool_module_imports_one_above_it():
    for i, name in enumerate(LAYERS):
        above = {*LAYERS[i + 1:], "server"}
        assert not _imports(name) & above, (name, _imports(name) & above)


# ---- the queue and what it runs on ----

# bottom to top: each of these imports only those before it
QUEUE = ("ledger_session", "ledger_listing", "row_engine", "pool_backend", "globus_tasks", "block_terms", "pool_terms",
         "session_block", "mep_pool", "chunk_evidence", "counterpart_pool", "counterpart_block", "backends", "work_queue")
# who may import the ones a facility's compute is behind; `block_terms` and `pool_terms` are words anyone may use
IMPORTED_ONLY_BY = {
    "globus_tasks": {"mep_pool", "session_block", "task_polls"},
    "session_block": {"backends"},
    "mep_pool": {"backends"},
    "chunk_evidence": {"counterpart_pool", "counterpart_block"},
    "counterpart_pool": {"backends", "counterpart_block"},
    "counterpart_block": {"backends"},
    "backends": {"work_queue"},
    "work_queue": {"core", "stopping", "waits"},
}


@functools.cache
def _graph() -> dict[str, set[str]]:
    """Every module in `src/hpc_bridge` to the ones it imports anywhere in it: a lazy import too, and one for the type
    checker. A package (`facility`, `notices`) counts as one module."""
    out: dict[str, set[str]] = {}
    for p in sorted(SRC.rglob("*.py")):
        here = p.relative_to(SRC).with_suffix("").parts
        found = out.setdefault(here[0], set())
        for n in ast.walk(ast.parse(p.read_text())):
            if isinstance(n, ast.Import):
                found |= {a.name.split(".")[1] for a in n.names if a.name.startswith("hpc_bridge.")}
            elif isinstance(n, ast.ImportFrom):
                module = [*here[:-n.level]] if n.level else []
                module += (n.module or "").split(".") if n.module else []
                if not n.level:
                    if module[0] != "hpc_bridge":
                        continue
                    module = module[1:]
                # `from . import x` names modules; `from .x import y` is an import of x, whatever y is
                found |= {module[0]} if module else {a.name for a in n.names}
        found.discard(here[0])
    return out


def test_the_graph_sees_every_kind_of_import():
    """The rules below are only as good as this: an import at the top, a lazy one, and one from inside a package."""
    graph = _graph()
    assert "work_queue" in graph["core"]
    assert "commands" in graph["swarm_sched"]  # inside a function
    assert "queues" in graph["catalog"]  # catalog/entry.py: from .. import queues


def test_the_two_queues_are_gone():
    assert not [n for n in ("batch", "pool") if (SRC / f"{n}.py").exists() or (SRC / n).exists()]
    assert not {m: found & {"batch", "pool"} for m, found in _graph().items() if found & {"batch", "pool"}}


def test_the_queue_s_modules_import_only_downwards():
    graph = _graph()
    for i, name in enumerate(QUEUE):
        above = {*QUEUE[i:], "server"}
        assert not graph[name] & above, (name, graph[name] & above)


@pytest.mark.parametrize("name", IMPORTED_ONLY_BY)
def test_only_these_reach_up_to(name):
    assert {m for m, found in _graph().items() if name in found} == IMPORTED_ONLY_BY[name]


@pytest.mark.parametrize("name", [n for n in IMPORTED_ONLY_BY if n != "globus_tasks"])
def test_no_import_leads_back_to(name):
    """RATCHET. Much of the older code is one import cycle, held together by lazy imports. The queue and its pools stay
    out of it: `globus_tasks`, which that code asks, is where it begins."""
    graph = _graph()
    seen: set[str] = set()
    todo = [name]
    while todo:
        for m in graph.get(todo.pop(), set()) - seen:
            seen.add(m)
            todo.append(m)
    assert name not in seen


def test_the_queue_knows_no_kind_of_pool_and_no_pool_knows_the_queue_or_another_kind():
    graph = _graph()
    kinds = {"session_block", "counterpart_block", "mep_pool", "counterpart_pool"}
    assert not graph["work_queue"] & {*kinds, "globus_tasks"}
    for name in kinds:
        assert not graph[name] & {"work_queue", "backends"}, name
    for block, pool in (("session_block", "mep_pool"), ("counterpart_block", "mep_pool"),
                        ("session_block", "counterpart_pool")):
        assert pool not in graph[block] and block not in graph[pool], (block, pool)


def _names(name: str) -> tuple[set[str], set[str]]:
    """(the names module `name` defines at its top level, every global name its own code reads)."""
    tree = _tree(name)
    defined: set[str] = set()
    for st in tree.body:
        if isinstance(st, ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef):
            defined.add(st.name)
        elif isinstance(st, ast.Assign | ast.AnnAssign):
            targets = st.targets if isinstance(st, ast.Assign) else [st.target]
            defined |= {n.id for t in targets for n in ast.walk(t) if isinstance(n, ast.Name)}
    return defined, {n.id for n in ast.walk(tree) if isinstance(n, ast.Name) and isinstance(n.ctx, ast.Load)}


def test_no_patch_is_lost_on_a_name_server_only_re_exports():
    """`server` re-exports the tool code's names for imports. A patch of one there reaches nothing: it goes on the
    module that defines it, by its path (`monkeypatch.setattr("hpc_bridge.commands._run_shell", …)`)."""
    defined, read = _names("server")
    own = {name: _names(name) for name in LAYERS}
    lost = []
    for p in sorted([*(ROOT / "tests").rglob("*.py"), *(ROOT / "agentic").rglob("*.py"), *(ROOT / "live").rglob("*.py")]):
        if "runs" in p.parts:
            continue
        text = p.read_text()
        for m in re.finditer(r'setattr\(\s*(?:server|srv),\s*"(\w+)"', text):
            if m.group(1) not in defined | read:
                lost.append(f"{p.name}: server.{m.group(1)}")
        for m in re.finditer(r'setattr\(\s*"hpc_bridge\.(\w+)\.(\w+)"', text):
            if m.group(1) in own and m.group(2) not in own[m.group(1)][0] | own[m.group(1)][1]:
                lost.append(f"{p.name}: {m.group(1)}.{m.group(2)}")
    assert not lost, lost


# ---- a personal endpoint runs nothing that bills (Stage 11) ----

# what a Globus Compute template that asks a scheduler for nodes cannot be written without
SCHEDULER_TEMPLATE = re.compile(r"(Slurm|PBSPro|Torque|LSF|GridEngine|Cobalt|HTCondor|Kubernetes)\w*(Provider|Launcher)|"
                                r"\w+Launcher\b|#SBATCH|#PBS|\b(launcher|partition|queue|account|walltime|"
                                r"nodes_per_block|scheduler_options|select_options):\s")


def _said(path: Path) -> list[tuple[int, str]]:
    """(line, text) of every string in `path` that is not a docstring, an f-string's own text too."""
    tree = ast.parse(path.read_text())
    docs = {id(n.body[0].value) for n in ast.walk(tree)
            if isinstance(n, ast.Module | ast.ClassDef | ast.FunctionDef | ast.AsyncFunctionDef)
            and n.body and isinstance(n.body[0], ast.Expr)}
    return [(n.lineno, n.value) for n in ast.walk(tree)
            if isinstance(n, ast.Constant) and isinstance(n.value, str) and id(n) not in docs]


def test_the_personal_endpoint_has_one_template_and_it_names_no_scheduler():
    """RATCHET. What bills on a personal route is a job hpc-bridge submits itself, so `facility/remote.py` holds one
    engine template: a worker on the login node. A second one, or a scheduler's in it, is a second way to be billed."""
    said = _said(SRC / "facility" / "remote.py")
    engines = [text for _line, text in said if "engine:" in text]
    assert len(engines) == 1, [t[:80] for t in engines]
    assert re.findall(r"type: (\w+Provider)", engines[0]) == ["LocalProvider"]
    assert len(engines[0].splitlines()) <= 20
    assert not [(line, m.group(0)) for line, text in said if (m := SCHEDULER_TEMPLATE.search(text))]


def test_the_template_rule_sees_the_templates_it_forbids():
    for text in ("type: SlurmProvider", "type: PBSProProvider", "  launcher:\n    type: SrunLauncher",
                 "scheduler_options: '#SBATCH --gpus=1'", "    nodes_per_block: 2"):
        assert SCHEDULER_TEMPLATE.search(text), text


def test_personal_compute_has_no_switch_and_no_second_pool():
    """RATCHET. Node jobs are how a personal route runs, not a choice: no flag to turn them off, and no pool behind
    Globus Compute but a facility endpoint's own."""
    assert not (SRC / "parsl_pool.py").exists()
    named = [f"{p.relative_to(ROOT)}:{line}" for p in sorted(SRC.rglob("*.py")) for line, text in _said(p)
             if re.search(r"HPC_BRIDGE_COUNTERPART_(POOL|REPL)", text)]
    assert not named, named


# ---- Core: a session, with no MCP server anywhere --------------------------------------------------------------------

async def test_a_session_runs_a_command_with_no_mcp_server():
    session, _bound = _facilities("anvil")
    out = await session.call().run_shell("hostname")
    assert (out.phase, out.exit_code, out.stdout) == ("complete", 0, "anvil\n")


def test_a_call_is_for_the_facility_it_names_else_the_one_connected_last():
    session, bound = _facilities("anvil", "delta")
    assert session.call().app.here is bound["delta"]
    assert session.call(facility="anvil").app.here is bound["anvil"]
    assert session.call().app.here is bound["delta"]          # naming one never moves the default
    assert core.current_call().app.here is bound["delta"]
    core.new_request()
    assert core.current_call() is None


async def _ran_on(session: Core, agent: Agent) -> str:
    """The facility a call of `agent`'s that names none acts on: the one its first yes would be for."""
    return (await session.call(agent).ensure_endpoint_up()).block.facility


async def test_a_conversation_stays_on_its_facility_when_anothers_connect_moves_the_default():
    session, bound = _facilities("anvil", "delta")
    mine, theirs = Agent("mine"), Agent("theirs")
    call = session.call(mine)
    assert await _ran_on(session, mine) == "delta"
    session.app.facility_manager.bind(bound["anvil"])          # what another conversation's connect_facility does
    assert call.app.here is bound["delta"] and session.call(mine).app.here is bound["delta"]
    assert session.call(theirs).app.here is bound["anvil"]     # one that has made no call yet: the one bound last


def _connect(session: Core, agent: Agent, context, client: ClientCtx | None = None) -> None:
    """What a connect_facility of `agent`'s does to whose calls go where (connect._rebind)."""
    connected(session.call(agent, client=client).app.on(context))


async def test_each_agent_of_a_conversation_stays_on_the_facility_it_connected():
    """Two sub-agents, two machines: one's yes had started the other's block, on the other's facility."""
    session, bound = _facilities("anvil", "delta")
    one, two, three = (Agent(name, root="chat") for name in ("one", "two", "three"))
    main = Agent(root="chat", main=True)
    _connect(session, one, bound["anvil"])
    assert await _ran_on(session, three) == "anvil"              # it connected nothing: its conversation's
    _connect(session, two, bound["delta"])
    assert session.call(one).app.here is bound["anvil"] and session.call(two).app.here is bound["delta"]
    assert session.call(three).app.here is bound["anvil"]        # …which stays its own once a call of its own ran there
    assert session.call(main).app.here is bound["delta"]         # its first call: the one connected last
    _connect(session, one, bound["delta"])
    assert session.call(one).app.here is bound["delta"]          # its own connect moves its own calls


def test_a_connect_by_an_agent_nobody_named_moves_no_agent_with_a_facility_of_its_own():
    """The stamp that names a call's agent was missed (its hook failed), or the harness names none: the connect moves
    the calls that name no agent, and those of an agent that has connected nothing. It had wiped every agent's own."""
    session, bound = _facilities("anvil", "delta")
    main, other = Agent(root="chat", main=True), Agent(root="another-chat", main=True)
    _connect(session, main, bound["anvil"])
    _connect(session, IMPLICIT, bound["delta"])
    assert session.call(main).app.here is bound["anvil"] and session.call().app.here is bound["delta"]
    assert session.call(other).app.here is bound["delta"]


def test_a_session_whose_calls_name_no_agent_follows_its_own_connects():
    session, bound = _facilities("anvil", "delta")
    for name in ("anvil", "delta", "anvil"):
        _connect(session, IMPLICIT, bound[name])
        assert session.call().app.here is bound[name], name


@pytest.mark.parametrize("first", [True, False], ids=["the-servers-own-client", "another-client"])
def test_a_call_by_an_agent_nobody_named_is_for_the_facility_connected_last(first):
    """…whoever connected it. A call that missed its stamp had kept every later one on the facility of that moment."""
    session, bound = _facilities("anvil", "delta")
    client = session.app.client if first else session.new_client()
    main = Agent(root="chat", main=True)
    _connect(session, IMPLICIT, bound["anvil"], client)
    assert session.call(client=client).app.here is bound["anvil"]
    _connect(session, main, bound["delta"], client)
    assert session.call(client=client).app.here is bound["delta"]   # the next yes to miss its stamp starts delta's block


def test_a_facility_that_is_not_connected_is_refused_before_anything_runs():
    session, _bound = _facilities("anvil", "delta")
    with pytest.raises(UnknownFacility) as told:
        session.call(facility="polaris")
    assert (told.value.name, told.value.connected) == ("polaris", ["anvil", "delta"])
    with pytest.raises(UnknownFacility) as told:              # nothing connected: the local default is no facility
        Core(_unbound_app()).call(facility="local")
    assert told.value.connected == []


def test_two_calls_have_their_own_notes_and_agent():
    session, _bound = _facilities("anvil", "delta")
    one = session.call(Agent("a1", "root"), "anvil")
    two = session.call(Agent("a2", "root"), "delta")
    one.app.call.login_landed = "signed in"
    assert two.app.call.login_landed != "signed in" and (one.agent.id, two.agent.id) == ("a1", "a2")


async def test_close_ends_every_facility_s_work():
    session, bound = _facilities("anvil", "delta")
    closed = []

    class Runner:
        def __init__(self, name: str) -> None:
            self.name = name

        def close(self) -> None:
            closed.append(self.name)

    for name, context in bound.items():
        context.state.endpoint_id = f"ep-{name}"
        _shape_runtime(session.app.on(context), "compute").runner = Runner(name)
        context.env_runner = Runner(f"{name}'s builds")
        context.tasks["compute-1"] = TaskHandle(future=_PendingFuture(), shape="compute", session_id="default",
                                                command="sleep 60", submitted_at=0.0, ceiling_s=60.0)
    session.app.swarm_logins["ep-far"] = Runner("a swarm's")          # its facility is not connected here
    ran = session.app.reconciler.start("batch", asyncio.sleep(3600))
    await session.close()
    assert sorted(closed) == ["a swarm's", "anvil", "anvil's builds", "delta", "delta's builds"]
    assert ran.cancelled() and not any(c.tasks for c in bound.values())


# ---- several clients of one session ------------------------------------------------------------------------------------

@pytest.mark.parametrize("agent", [IMPLICIT, Agent(root="chat", main=True)], ids=["unnamed", "one-chat-at-both"])
def test_a_clients_connect_never_moves_another_clients_default(agent):
    """…whether their calls name no agent, or one conversation's id is used at both: their `ClientCtx` tells them
    apart."""
    session, bound = _facilities("anvil", "delta")
    a, b = session.new_client(), session.new_client()
    assert session.call(agent, client=a).app.here is bound["anvil"], "each starts where the server did"
    _connect(session, agent, bound["delta"], a)
    assert session.call(agent, client=a).app.here is bound["delta"]
    assert session.call(agent, client=b).app.here is bound["anvil"]
    assert session.call(agent, "delta", client=b).app.here is bound["delta"], "a call that names one is for it"
    assert session.call(agent, client=b).app.here is bound["anvil"], "…and moves none that names none"
    # nor that of the client the server started with, whose own connect moves neither
    assert session.call().app.here is bound["delta"]
    _connect(session, IMPLICIT, bound["anvil"])
    assert session.call().app.here is bound["anvil"] and session.call(client=a).app.here is bound["delta"]


def test_a_client_of_a_server_nothing_was_chosen_for_starts_with_nothing_connected():
    """…whatever another client has connected since: its calls that name none are for no facility yet, and its first
    connect takes a place of its own, never the other's."""
    session = Core(_unbound_app())
    a = session.new_client()
    connect = session.call(client=a).app
    connect.facility = FakeFacility()
    connect.machine = "anvil"
    connected(connect)
    anvil = connect.here
    b = session.new_client()
    for client in (b, session.app.client):
        assert session.call(client=client).app.here.implicit and session.call(client=client).app.here is not anvil
    assert session.call(client=a).app.here is anvil and session.call(client=b, facility="anvil").app.here is anvil
    session.release_client(b)                                    # its placeholder goes with it, the facility stays
    assert session.app.facility_manager.contexts == (session.app.here, anvil)


def test_nothing_a_client_was_asked_or_answered_is_anothers():
    """Every field of `ClientCtx` that a proposal, a yes or a sign-in is kept in, through the view a call gets."""
    session, _bound = _facilities("anvil")
    a, b = (session.call(client=session.new_client()).app for _ in range(2))
    a.proposed_facility = "delta"
    a.proposed_drafts["delta"] = object()
    a.jobs_proposals["terms",] = a.campaign_proposals["pool",] = {"cap": 10}
    a.ask_again_on[""] = "anvil"
    ask_preauth(a, "anvil", "target", resume="connect_facility('anvil')")
    assert preauths(a) == {"anvil": PendingPreauth("target", "connect_facility('anvil')")} and preauths(b) == {}
    for other in (b, session.app):
        assert (other.proposed_facility, other.proposed_drafts, other.pending_preauth, other.jobs_proposals,
                other.campaign_proposals, other.ask_again_on) == (None, {}, {}, {}, {}, {})
    assert len({a.session_token, b.session_token, session.app.session_token}) == 3
    assert a.ledger is b.ledger and a.facility_manager is b.facility_manager and a.reconciler is b.reconciler


def test_the_agents_nobody_names_have_a_shell_and_a_yes_of_their_own_at_each_client():
    """A facility keeps both by agent, and its clients share it: `default` had been one shell for all of them. At the
    client the server started with, both are as they always were."""
    session, _bound = _facilities("anvil")
    a, b, own = session.new_client(), session.new_client(), session.app.client
    main, sub = Agent(root="chat", main=True), Agent("a1", root="chat")
    shells = [session.call(who, client=c).agent.session("default") for who in (IMPLICIT, main) for c in (own, a, b)]
    assert shells[0] == shells[3] == "default" and shells[1] == shells[4] and shells[2] == shells[5], shells
    assert len(set(shells)) == 3 and all(agents.NAMED_SESSION.match(s) for s in set(shells) - {"default"}), shells
    unnamed = [session.call(client=c) for c in (own, a, b)]
    assert [c.agent.consent for c in unnamed] == ["", a.client_key, b.client_key] and a.client_key != b.client_key
    assert [(c.app.call.agent, c.app.call.agent_scope) for c in unnamed] == [("", c.agent.consent) for c in unnamed]
    # an agent that is named is itself at every client, and a conversation's yes is that conversation's
    for client in (own, a):
        got = session.call(sub, client=client).agent
        assert (got.name, got.consent, got.session("default")) == (sub.name, sub.consent, sub.session("default"))
        assert session.call(main, client=client).agent.consent == "root:chat"
    # none can be asked for by name: not another client's shell, nor its yes
    assert unnamed[0].agent.foreign(shells[1]) and unnamed[2].agent.session(shells[1]) != shells[1]
    with agents.stamped({agents.STAMP_AGENT: a.client_key}):
        assert agents.resolve(None) == IMPLICIT


def test_a_client_has_its_own_tools_and_ceiling():
    session, _bound = _facilities("anvil")
    session.app.reach = True
    plain, own = session.new_client(), session.new_client(reach=False, envelope_max="5 node-hours")
    assert (plain.reach, plain.envelope_max) == (True, None)          # as the server started, and its environment's
    assert (own.reach, own.envelope_max) == (False, "5 node-hours") and session.app.reach


def test_every_view_of_a_call_stays_its_clients():
    session, bound = _facilities("anvil", "delta")
    client = session.new_client()
    app = session.call(Agent("a1", "root"), client=client).app
    for view in (app, app.on(bound["delta"]), app.for_call("chat"), *app.views(), session.for_client(client).app,
                 session.for_client(client).call().app):
        assert view.client is client and view.session is session.app.session
    assert app.for_client(session.app.client).client is session.app.client


def test_a_client_that_left_is_forgotten_and_its_work_stays_the_servers():
    session, bound = _facilities("anvil", "delta")
    a, b = session.new_client(), session.new_client()
    _connect(session, IMPLICIT, bound["delta"], b)
    session.release_client(a)
    session.release_client(a)                                     # once: a second release says nothing new
    assert session.app.clients == [session.app.client, b] and session.app.left_tokens == {a.session_token}
    assert is_ours(session.app, a.session_token) and is_ours(session.app, b.session_token)
    assert not is_ours(session.app, "another-server") and not is_ours(session.app, None)
    assert session.app.facility_manager.contexts == (bound["anvil"], bound["delta"])
    assert session.call(client=b).app.here is bound["delta"]


def test_what_a_facility_kept_for_a_client_goes_when_it_leaves():
    """The terms and quotes it was shown, on every facility; another client's stay. Its yes to a block stays named:
    with nobody named, that block would read as the first client's."""
    session, bound = _facilities("anvil", "delta")
    first, a, b = (session.app, *(session.app.for_client(session.new_client()) for _ in range(2)))
    for context in bound.values():
        for app in (first, a, b):
            key = Agent(client=app.client_key).consent
            context.stated_terms[key] = None
            context.batch_quoted.add((app.client_key, "anvil", "ep-1", "main", None, 4))
            context.earlier_told.add((app.client_key, "ep-1", "4242"))
        rt = _shape_runtime(first.on(context), "compute")
        rt.spend_confirmed, rt.confirmed_by = True, {a.client_key}
    session.release_client(a.client)
    kept = {first.client_key, b.client_key}
    for context in bound.values():
        assert set(context.stated_terms) == kept
        assert {q[0] for q in context.batch_quoted} == {t[0] for t in context.earlier_told} == kept
        confirmed = context.shapes["compute"].confirmed_by
        assert confirmed == {a.client_key} and not any(agents.yes_covers(confirmed, key) for key in kept)
    session.release_client(first.client)                          # the first client's own, "", are not told apart
    assert all(set(c.stated_terms) == kept for c in bound.values())


def test_a_local_default_goes_with_the_client_that_left_it():
    """The local default a client started on, where nothing chose a facility, goes once it connects one that is bound
    already: the first client's too."""
    session = Core(_unbound_app())
    first, a = session.app, session.app.for_client(session.new_client())
    manager = session.app.facility_manager
    mine, theirs = first.last, a.last
    assert manager.contexts == (mine, theirs) and mine is not theirs
    anvil = manager.bind(FacilityContext(facility=FakeFacility(), machine="anvil"), default=False)
    connected(a.on(anvil))
    assert manager.contexts == (mine, anvil)
    connected(first.on(anvil))
    assert manager.contexts == (anvil,) and first.last is a.last is anvil
    connected(first.on(anvil))                                    # again: the facility itself is no local default
    assert manager.contexts == (anvil,)


def test_what_was_given_as_one_context_is_still_routed_to_its_owner():
    """`AppCtx(facility=…, profile=…, **given)` takes a field of any of the three, and refuses one of none."""
    app = AppCtx(facility=FakeFacility(), profile=Profile(), machine="anvil", session_token="mine", reach=True,
                 batch_autoloop=False)
    assert (app.here.machine, app.client.session_token, app.client.reach, app.session.batch_autoloop) == (
        "anvil", "mine", True, False)
    app.session_token = "changed"
    assert app.client.session_token == "changed" and app.clients == [app.client]
    kept = [{f.name for f in dataclasses.fields(kind)} for kind in (SessionState, ClientCtx, FacilityContext)]
    assert sum(map(len, kept)) == len(set.union(*kept)), "a field of two of them would be read from the last one"
    with pytest.raises(TypeError):
        AppCtx(facility=FakeFacility(), profile=Profile(), no_such_field=1)


def test_an_abort_a_tick_carried_out_is_said_once_to_each_client():
    session, _bound = _facilities("anvil")
    a, b = (session.call(client=session.new_client()).app for _ in range(2))
    session.app.deadline_aborts["env-1"] = "Envelope env-1's deadline passed."
    for app in (a, b, session.app):
        assert take_abort(app, "env-2") is None
        assert take_abort(app, "env-1") == "Envelope env-1's deadline passed." and take_abort(app, "env-1") is None
    session.app.deadline_aborts["env-1"] = "It was extended, and passed again."     # another abort of the same envelope
    assert take_abort(a, "env-1") and take_abort(a, "env-1") is None


# ---- which facility an answer is about ---------------------------------------------------------------------------------

async def test_an_answer_for_another_facility_than_the_default_says_to_name_it():
    session, bound = _facilities("anvil", "delta")
    for context in bound.values():                                  # no yes yet: each asks for one
        context.shapes.clear()
    asked = await session.call(facility="anvil").ensure_endpoint_up()
    assert asked.status == "needs_confirmation" and asked.notice.endswith("facility='anvil'.")
    # the default's own answer, named or not, says nothing of it: a call that names none is for it
    for call in (session.call(), session.call(facility="delta")):
        assert "facility=" not in (await call.ensure_endpoint_up()).notice
