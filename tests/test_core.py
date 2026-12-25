"""The server without its transport (consolidation Stage 7; vault `Modules/core.md`): the modules under `server.py` that
hold what a tool call does, and `Core`, which runs them with no MCP server at all.

The ratchets here: none of those modules imports `mcp`, no layer imports one above it, and no test patches a name where
the patch no longer reaches the code that reads it."""
from __future__ import annotations

import ast
import asyncio
import functools
import os
import re
import subprocess
import sys
from pathlib import Path

import pytest

from hpc_bridge import core, warmth
from hpc_bridge.agents import IMPLICIT, Agent
from hpc_bridge.context import TaskHandle, connected
from hpc_bridge.core import Core
from hpc_bridge.facility_manager import UnknownFacility
from hpc_bridge.warmth import _shape_runtime
from tests.support.runners import _PendingFuture
from tests.support.sessions import _facilities, _unbound_app

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src" / "hpc_bridge"
# bottom to top; server.py is above them all
LAYERS = ("tool_titles", "block_runner", "facility_manager", "reconciler", "ledger_session", "ledger_listing", "calls",
          "elsewhere", "pool_backend", "pool_terms", "block_terms", "globus_tasks", "task_polls", "node_job",
          "counterpart_driver", "session_block", "bring_up", "commands", "swarm_sched", "pool_tasks", "parsl_pool",
          "mep_pool", "chunk_evidence", "counterpart_pool", "counterpart_block", "backends", "work_queue", "stopping",
          "core")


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
         "pool_tasks", "session_block", "parsl_pool", "mep_pool", "chunk_evidence", "counterpart_pool",
         "counterpart_block", "backends", "work_queue")
# who may import the ones a facility's compute is behind; `block_terms` and `pool_terms` are words anyone may use
IMPORTED_ONLY_BY = {
    "globus_tasks": {"pool_tasks", "session_block", "task_polls"},
    "pool_tasks": {"parsl_pool", "mep_pool"},
    "session_block": {"backends"},
    "parsl_pool": {"backends"},
    "mep_pool": {"backends"},
    "chunk_evidence": {"counterpart_pool", "counterpart_block"},
    "counterpart_pool": {"backends", "counterpart_block"},
    "counterpart_block": {"backends"},
    "backends": {"work_queue"},
    "work_queue": {"core", "stopping"},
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
    kinds = {"session_block", "parsl_pool", "mep_pool"}
    assert not graph["work_queue"] & {*kinds, "pool_tasks", "globus_tasks"}
    for name in ("pool_tasks", *kinds):
        assert not graph[name] & {"work_queue", "backends"}, name
    for name in kinds:
        assert not graph[name] & (kinds - {name}), name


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


def _connect(session: Core, agent: Agent, context) -> None:
    """What a connect_facility of `agent`'s does to whose calls go where (connect._rebind)."""
    call = session.call(agent)
    call.app.facility_manager.bind(context)
    connected(call.app.on(context))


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


def test_a_connect_by_an_agent_nobody_named_moves_every_call():
    """The stamp that names a call's agent was missed (its hook failed): the connect may be any agent's, so every call
    that names no facility follows it, as when no agent is told apart. The next yes had gone to the old facility."""
    session, bound = _facilities("anvil", "delta")
    main = Agent(root="chat", main=True)
    _connect(session, main, bound["anvil"])
    _connect(session, IMPLICIT, bound["delta"])
    assert session.call(main).app.here is bound["delta"] and session.call().app.here is bound["delta"]


def test_a_call_by_an_agent_nobody_named_is_for_the_facility_connected_last():
    """…whoever connected it. A call that missed its stamp had kept every later one on the facility of that moment."""
    session, bound = _facilities("anvil", "delta")
    main = Agent(root="chat", main=True)
    _connect(session, IMPLICIT, bound["anvil"])
    assert session.call().app.here is bound["anvil"]
    _connect(session, main, bound["delta"])
    assert session.call().app.here is bound["delta"]             # the next yes to miss its stamp starts delta's block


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


async def test_close_ends_every_facility_s_work(monkeypatch):
    session, bound = _facilities("anvil", "delta")
    closed, written = [], []

    class Runner:
        def __init__(self, name: str) -> None:
            self.name = name

        def close(self) -> None:
            closed.append(self.name)

    monkeypatch.setattr(warmth, "_persist_checks", lambda app, eid: written.append(eid))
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
    assert sorted(written) == ["ep-anvil", "ep-delta"]
    assert ran.cancelled() and not any(c.tasks for c in bound.values())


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
