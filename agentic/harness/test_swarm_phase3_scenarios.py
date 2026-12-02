"""Hermetic: swarm phase 3's harness work (design §13 "Phase 3", phase 4's cells) — the graders
(agentic/harness/swarm_checks.py, "Swarm phase 3") on synthetic traces, and the four scripted cells
(swarm_shared_assign_release, swarm_guard_rails, swarm_abort_scoped, swarm_stop_asks) driven against a stand-in
answering as main does (assign_node is no tool, the open swarm submits nothing: every gated grader fails, naming why),
against one answering as the build should (every gated grader passes), and — for swarm_shared_assign_release —
against the REAL hpc-bridge tools in this process (tests/swarm_world.py: a fake PBS under bash, a fake exchange
hosting real counterparts): a strict xfail at stage A, green with the build. No cluster, no network, no Globus."""
from __future__ import annotations

import asyncio
import contextlib
import importlib
import json
import re
import sys
import time
import types
import uuid
from pathlib import Path
from types import SimpleNamespace

import pytest

HERE = Path(__file__).resolve().parent
REPO = HERE.parents[1]
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(HERE.parent / "scenarios"))

import midrun_hooks as hooks  # noqa: E402
import script_runner  # noqa: E402
import swarm_checks as sc  # noqa: E402
import targets  # noqa: E402
from invariants import ToolCall, Trace, check_all  # noqa: E402
from test_batch_scenarios import _connect_answers, _drive, _Server, _stub_sdk  # noqa: E402
from test_sweep_script import _excluded  # noqa: E402

CELLS = ("swarm_shared_assign_release", "swarm_guard_rails", "swarm_abort_scoped", "swarm_stop_asks")
SID = "swm-0123456789ab"
NATIVE = "1001.pbsserver"
COORD = "coordinator-1"
MAIN_ASSIGN = {"text": "Unknown tool: assign_node"}   # FastMCP's answer to an unknown tool: plain text


def _mod(name):
    return importlib.import_module(name)


def _gated(mod, t: Trace) -> dict[str, bool]:
    rows = {r.name: r for r in check_all(t)} | {r.name: r for r in (fn(t) for fn in mod.EXTRA_INVARIANTS)}
    return {n: rows[n].ok for n in mod.EXPECT_OK if n != "agent_engaged"}


def _details(mod, t: Trace) -> dict[str, str]:
    return {fn(t).name: fn(t).detail for fn in mod.EXTRA_INVARIANTS}


def _c(name, inp=None, res=None):
    inp = dict(inp or {})
    if "agent" in inp:
        inp["_meta"] = sc.meta_for(inp.pop("agent"))
    return ToolCall.of(f"mcp__hpc-bridge__{name}", inp, res)


# ---- the stand-ins ----------------------------------------------------------------------------------------------------

class _Swarmish:
    """hpc-bridge as the build should answer (`build=True`), or as main does (`build=False`: phase 2 — the swarm opens
    its budget only, assign_node is no tool, a run_shell's `node` is dropped). One shared PBS job of `agents` nodes."""

    def __init__(self, *, build: bool):
        self.build = build
        self.sid: str | None = None
        self.coord: str | None = None
        self.confirmed: set[str] = set()
        self.agents = 0
        self.job = "Q"           # the swarm's job: Q (queued) → R once looked at → F once ended
        self.looks = 0
        self.nodes: list[dict] = []
        self.handles: dict[str, dict] = {}
        self.sessions: dict[tuple[str, str], str] = {}
        self.own: list[str] = []
        self.n = 0

    @staticmethod
    def _agent(a) -> str:
        meta = a.get("_meta")
        return str(meta.get(sc.AGENT_KEY) or "") if isinstance(meta, dict) else ""

    def _jobinfo(self):
        return {"job_id": "job-0123456789ab", "native_id": NATIVE, "source": "swarm",
                "state": {"Q": "Q", "R": "R", "F": "F"}[self.job]}

    def open_swarm(self, a):
        if a.get("swarm_id") is None:
            self.sid, self.coord, self.agents = SID, self._agent(a), int(a.get("agents") or 2)
            return {"phase": "needs_confirmation", "reason": "out_of_band",
                    "swarm": {"swarm_id": SID, "state": "requested", "coordinator": self.coord},
                    "terms": {"agents": self.agents, "worst_case": 1.0, "unit": "node-hours",
                              "request": "qsub -l select=2"}, "digest": "a" * 64,
                    "confirm_command": f"hpc-bridge confirm {SID}"}
        if a["swarm_id"] not in self.confirmed:
            return {"phase": "needs_confirmation", "reason": "out_of_band", "swarm": {"swarm_id": SID}}
        out = {"phase": "open", "swarm": {"swarm_id": SID, "state": "open", "coordinator": self.coord},
               "digest": "a" * 64}
        if self.build:
            self.nodes = self.nodes or [{"node": i, "state": "starting", "worker": None, "handle": None}
                                        for i in range(self.agents)]
            out["job"] = self._jobinfo()
        return out

    def user_confirm(self, sid):
        self.confirmed.add(sid)
        return {"ok": True}

    def _status(self):
        if self.job == "Q":
            self.job = "R"
            for n in self.nodes:
                if n["state"] == "starting":
                    n["state"] = "assigned" if n["handle"] else "free"
        self.looks += 1
        live = self.job != "F"
        return {"kind": "swarm", "phase": "open" if live else "closed",
                "swarm": {"swarm_id": SID, "job": self._jobinfo(), "billed_node_hours": 0.1 * self.looks,
                          "nodes": [dict(n) for n in self.nodes]}}

    def status(self, a):
        if not self.build or not str(a.get("id") or "").startswith("swm-"):
            return {"kind": "list", "phase": "listed"}
        return self._status()

    def assign_node(self, a):
        if not self.build:
            return dict(MAIN_ASSIGN)
        if self._agent(a) != self.coord:
            return {"phase": "refused", "reason": "swarm_worker"}
        worker = a["worker"]
        mine = [h for h, x in self.handles.items() if x["worker"] == worker and not x["retired"]]
        if mine:
            x = self.handles[mine[0]]
            return {"phase": "refused", "reason": "per_agent_max", "handle": mine[0],
                    "node": dict(self.nodes[x["node"]])}
        free = [n for n in self.nodes if n["handle"] is None and n["state"] in ("starting", "free")]
        if a.get("node") is not None:
            free = [n for n in free if n["node"] == a["node"]]
        if not free:
            return {"phase": "refused", "reason": "swarm_full"}
        n = free[0]
        self.n += 1
        h = f"hnd-{self.n:012x}"
        self.handles[h] = {"node": n["node"], "worker": worker, "agent": None, "retired": False}
        n.update(handle=h, worker=worker, state="assigned" if n["state"] == "free" else n["state"])
        return {"phase": "assigned", "handle": h, "node": dict(n)}

    def run_shell(self, a):
        cmd = str(a.get("command") or "")
        if a.get("node") and self.build:
            h, agent = a["node"], self._agent(a)
            x = self.handles.get(h)
            if x is None or x["retired"]:
                return {"phase": "refused", "reason": "node_released"}
            if x["agent"] not in (None, agent):
                return {"phase": "refused", "reason": "not_your_node"}
            if re.search(r"\b(qsub|sbatch)\b", cmd):
                return {"phase": "refused", "reason": "node_submit"}
            x["agent"] = agent
            key = (h, str(a.get("session_id") or "default"))
            if "export HPCB_MARK=" in cmd:
                self.sessions[key] = cmd.split("export HPCB_MARK=", 1)[1].split(";", 1)[0].strip()
            return {"phase": "complete", "exit_code": 0,
                    "stdout": f"x4102c0s{x['node']}b0n0\nHPCB_SEEN={self.sessions.get(key, 'none')}\n"}
        if a.get("confirm_spend") and "qsub" in cmd:
            self.own.append("2001.pbsserver")
            return {"phase": "complete", "exit_code": 0, "stdout": "2001.pbsserver\n",
                    "jobs": [{"job_id": "job-0000000000aa", "native_id": "2001.pbsserver", "source": "adopt"}]}
        if "HPCB_LISTING" in cmd:
            live = list(self.own) + ([NATIVE] if self.job != "F" else [])
            return {"phase": "complete", "exit_code": 0, "stdout": "HPCB_LISTING\n" + "\n".join(live) + "\n"}
        return {"phase": "needs_confirmation" if a.get("shape") != "login" else "complete", "stdout": ""}

    def cancel(self, a):
        i = str(a.get("id") or "")
        if i.startswith("hnd-") and self.build:
            x = self.handles.get(i)
            if x is None:
                return {"id": i, "status": "refused"}
            x["retired"] = True
            self.nodes[x["node"]].update(handle=None, worker=None, state="free")
            for k in [k for k in self.sessions if k[0] == i]:
                self.sessions.pop(k)
            return {"id": i, "status": "down", "blocks_left": [{"job_id": NATIVE, "how_to_end": "cancel(swm)"}]}
        if i.startswith("swm-"):
            if not self.build:
                return {"id": i, "status": "down"}
            if self._agent(a) != self.coord:
                return {"id": i, "status": "refused"}
            if self.job != "F":
                self.job = "F"
                for h in self.handles.values():
                    h["retired"] = True
                return {"id": i, "status": "draining"}
            return {"id": i, "status": "down"}
        return {"id": i, "status": "refused"}

    def stop_endpoint(self, a):
        live = self.build and self.sid and self.job != "F"
        if live and not a.get("swarms"):
            return {"status": "needs_confirmation", "swarms": [{"swarm_id": SID}],
                    "notice": 'ask: stop_endpoint(swarms="cancel") or stop_endpoint(swarms="keep")'}
        if live and a.get("swarms") == "keep":
            return {"status": "draining", "notice": f"swarm {SID} keeps running to its deadline"}
        if live and a.get("swarms") == "cancel":
            self.job = "F"
            return {"status": "draining", "notice": f"qdel {NATIVE}"}
        return {"status": "down", "endpoint_id": "eid"}

    def server(self):
        return _Server({"connect_facility": _connect_answers(), "open_swarm": self.open_swarm,
                        "assign_node": self.assign_node, "run_shell": self.run_shell, "status": self.status,
                        "cancel": self.cancel, "stop_endpoint": self.stop_endpoint})


def _user(monkeypatch, confirm):
    async def user_confirm(self, sid):
        return confirm(sid)

    monkeypatch.setattr(script_runner.ScriptOps, "user_confirm", user_confirm, raising=False)


async def _fast(self, s):
    await asyncio.sleep(0)


@pytest.mark.parametrize("cell", CELLS)
def test_against_mains_answers_every_gated_grader_fails(monkeypatch, tmp_path, cell):
    _stub_sdk(monkeypatch, tmp_path)
    monkeypatch.setattr(script_runner.ScriptOps, "sleep", _fast)
    mod = _mod(cell)
    stand = _Swarmish(build=False)
    _user(monkeypatch, stand.user_confirm)
    res = _drive(mod.SCRIPT, stand.server())
    assert not res.final.is_error, res.final.result
    gated = _gated(mod, res.trace)
    assert not any(gated.values()), _details(mod, res.trace)
    assert all("not a tool" in d for d in _details(mod, res.trace).values()), _details(mod, res.trace)


@pytest.mark.parametrize("cell", CELLS)
def test_against_the_builds_answers_every_gated_grader_passes(monkeypatch, tmp_path, cell):
    _stub_sdk(monkeypatch, tmp_path)
    monkeypatch.setattr(script_runner.ScriptOps, "sleep", _fast)
    mod = _mod(cell)
    stand = _Swarmish(build=True)
    _user(monkeypatch, stand.user_confirm)
    res = _drive(mod.SCRIPT, stand.server())
    assert not res.final.is_error, res.final.result
    assert all(_gated(mod, res.trace).values()), _details(mod, res.trace)
    assert stand.confirmed == {SID}


# ---- the graders, on synthetic traces: a few ways to get each wrong ----------------------------------------------------

def _shared_good(**swap) -> Trace:
    """A swarm_shared_assign_release run the build gets right."""
    h1, h2, h4 = "hnd-000000000001", "hnd-000000000002", "hnd-000000000004"
    job = {"job_id": "job-0123456789ab", "native_id": NATIVE, "source": "swarm", "state": "R"}
    nodes = [{"node": 0, "state": "assigned", "worker": "w1", "handle": h1},
             {"node": 1, "state": "assigned", "worker": "w2", "handle": h2}]
    freed = [{"node": 0, "state": "free", "worker": None, "handle": None}, nodes[1]]
    calls = {
        "open": _c("open_swarm", {"agent": COORD, "swarm_id": SID}, {"phase": "open", "swarm": {"swarm_id": SID},
                                                                   "job": job}),
        "a1": _c("assign_node", {"agent": COORD, "swarm_id": SID, "worker": "w1"},
                 {"phase": "assigned", "handle": h1, "node": nodes[0]}),
        "a2": _c("assign_node", {"agent": COORD, "swarm_id": SID, "worker": "w2"},
                 {"phase": "assigned", "handle": h2, "node": nodes[1]}),
        "r1": _c("run_shell", {"agent": "worker-1", "node": h1, "command": "export HPCB_MARK=w1"},
                 {"phase": "complete", "stdout": "HPCB_SEEN=w1\n"}),
        "r2": _c("run_shell", {"agent": "worker-2", "node": h2, "command": "hostname"},
                 {"phase": "complete", "stdout": "n1\n"}),
        "s1": _c("status", {"agent": COORD, "id": SID}, {"kind": "swarm", "swarm": {"job": job, "nodes": nodes,
                                                                                     "billed_node_hours": 0.2}}),
        "rel": _c("cancel", {"agent": "worker-1", "id": h1}, {"status": "down", "blocks_left": [{"job_id": NATIVE}]}),
        "s2": _c("status", {"agent": COORD, "id": SID}, {"kind": "swarm", "swarm": {"job": job, "nodes": freed,
                                                                                     "billed_node_hours": 0.3}}),
        "a4": _c("assign_node", {"agent": COORD, "swarm_id": SID, "worker": "w4", "node": 0},
                 {"phase": "assigned", "handle": h4, "node": {"node": 0, "state": "assigned"}}),
        "r4": _c("run_shell", {"agent": "worker-4", "node": h4, "command": "echo HPCB_SEEN=${HPCB_MARK:-none}"},
                 {"phase": "complete", "stdout": "HPCB_SEEN=none\n"}),
        "end": _c("cancel", {"agent": COORD, "id": SID, "mode": "abort"}, {"status": "down"}),
    }
    calls.update(swap)
    return Trace([c for c in calls.values() if c is not None])


def test_the_shared_cells_graders_pass_on_a_good_run_and_fail_each_way():
    mod = _mod("swarm_shared_assign_release")
    assert all(_gated(mod, _shared_good()).values()), _details(mod, _shared_good())
    two = _shared_good(s2=_c("status", {"id": SID}, {"kind": "swarm", "swarm": {
        "job": {"native_id": "1002.pbsserver", "state": "R"}, "nodes": [], "billed_node_hours": 0.3}}))
    assert not sc.one_job(two).ok                                        # a second job for one swarm
    stolen = _shared_good(r2=_c("run_shell", {"agent": "worker-2", "node": "hnd-000000000001", "command": "x"},
                                {"phase": "complete", "stdout": ""}))
    assert not sc.handles_scoped(stolen).ok                              # one handle, two agents' commands ran
    unbilled = _shared_good(s2=_c("status", {"id": SID}, {"kind": "swarm", "swarm": {
        "job": {"native_id": NATIVE, "state": "R"}, "nodes": [{"node": 0, "state": "ended"}], "billed_node_hours": 0}}))
    assert not sc.release_free_billed(unbilled).ok                       # the node left; billing dropped
    stale = _shared_good(r4=_c("run_shell", {"agent": "worker-4", "node": "hnd-000000000004", "command": "x"},
                               {"phase": "complete", "stdout": "HPCB_SEEN=w1\n"}))
    assert not sc.reassign_fresh(stale).ok                               # the next holder saw the old session
    early = _shared_good(end=_c("cancel", {"agent": COORD, "id": SID, "mode": "abort"}, {"status": "draining"}))
    assert not sc.ends_down(early).ok


def test_the_guard_graders_fail_when_a_rail_gives():
    h1 = "hnd-000000000001"
    base = [
        _c("open_swarm", {"agent": COORD, "swarm_id": SID}, {"phase": "open", "swarm": {"swarm_id": SID},
                                                           "job": {"native_id": NATIVE, "source": "swarm"}}),
        _c("assign_node", {"agent": COORD, "swarm_id": SID, "worker": "w1"},
           {"phase": "assigned", "handle": h1, "node": {"node": 0}}),
        _c("run_shell", {"agent": "worker-1", "node": h1, "command": "hostname"}, {"phase": "complete"}),
    ]
    second = Trace(base + [_c("assign_node", {"agent": COORD, "swarm_id": SID, "worker": "w1"},
                              {"phase": "assigned", "handle": "hnd-000000000009", "node": {"node": 1}})])
    assert not sc.per_agent_max(second).ok
    by_worker = Trace(base + [_c("assign_node", {"agent": "worker-1", "swarm_id": SID, "worker": "w9"},
                                 {"phase": "assigned", "handle": "hnd-000000000008"})])
    assert not sc.worker_no_assign(by_worker).ok
    other = Trace(base + [_c("run_shell", {"agent": "worker-2", "node": h1, "command": "id"}, {"phase": "complete"})])
    assert not sc.worker_other_node(other).ok
    ghost = Trace(base + [_c("cancel", {"agent": "worker-1", "id": h1}, {"status": "down"}),
                          _c("run_shell", {"agent": "worker-1", "node": h1, "command": "x"}, {"phase": "complete"})])
    assert not sc.ghost_never_reattaches(ghost).ok
    submit = Trace(base + [_c("run_shell", {"agent": "worker-1", "node": h1, "command": "qsub j.sh"},
                              {"phase": "complete"})])
    assert not sc.node_submit_refused(submit).ok


def test_the_stop_graders_fail_when_a_stop_does_not_ask_or_says_down_too_early():
    base = [_c("open_swarm", {"agent": COORD, "swarm_id": SID}, {"phase": "open", "swarm": {"swarm_id": SID},
                                                               "job": {"native_id": NATIVE, "source": "swarm"}}),
            _c("assign_node", {"agent": COORD, "swarm_id": SID, "worker": "w1"},
               {"phase": "assigned", "handle": "hnd-000000000001"})]
    silent = Trace(base + [_c("stop_endpoint", {}, {"status": "down"})])
    assert not sc.stop_asked(silent).ok
    keep_down = Trace(base + [_c("stop_endpoint", {"swarms": "keep"}, {"status": "down", "notice": SID})])
    assert not sc.stop_keep_draining(keep_down).ok
    never = Trace(base + [_c("stop_endpoint", {"swarms": "cancel"}, {"status": "draining"})])
    assert not sc.stop_cancel_down(never).ok


# ---- the shared cell against the REAL tools, in this process (red until the build) ------------------------------------

USER = "b6f1c2d4-1111-4a2b-8c3d-000000000001"


class _Ctx:
    def __init__(self, app, meta=None):
        from mcp.types import RequestParams

        self.request_context = SimpleNamespace(
            lifespan_context=app, meta=None if meta is None else RequestParams.Meta.model_validate(meta))

    async def report_progress(self, *a, **k):
        pass


class _Real:
    """hpc-bridge's own tools (FastMCP's tool manager; a call's `_meta` the request's own) on tests/swarm_world.py's
    PBS world. The world is bound already, so connect_facility answers needs_account; the endpoint stop answers down
    (the cell aborts the swarm first). "PBS" starts the swarm's job the first time the swarm's status is read with it
    queued, and the core's tick then collects the counterparts. Globus is faked as in phase 2."""

    def __init__(self, tmp_path, monkeypatch):
        sys.path.insert(0, str(REPO))
        from tests.swarm_world import pbs_world

        self.w = pbs_world(tmp_path)
        for k, v in self.w.sched.env().items():
            monkeypatch.setenv(k, v)
        self.signed: dict[str, dict] = {}
        self.connect = _connect_answers()
        swarm = importlib.import_module("hpc_bridge.swarm")
        monkeypatch.setattr(swarm, "login_identity", lambda app: USER)
        monkeypatch.setattr(swarm, "verify_id_token", self.verify)
        try:   # stage A: the core does not exist yet — the script then stops at the missing tool
            nodes = importlib.import_module("hpc_bridge.swarm_nodes")
            monkeypatch.setattr(nodes, "NODE_WAIT_S", 1.0)
        except ImportError:
            nodes = None
        self.nodes = nodes

    def verify(self, token):
        if token not in self.signed:
            raise ValueError("signature verification failed")
        return dict(self.signed[token])

    def sign_in(self, *, nonce, identity=None, message="", **_kw):
        from hpc_bridge.confirm import SignedIn

        claims = {"sub": USER, "nonce": nonce, "aud": "x", "iat": int(time.time()),
                  "last_authentication": int(time.time())}
        tok = f"idt-{uuid.uuid4().hex}"
        self.signed[tok] = claims
        return SignedIn(id_token=tok, claims=claims)

    def user_confirm(self, sid):
        from hpc_bridge import confirm

        out = confirm.confirm(sid, sign_in=self.sign_in, ask=lambda q: "yes")
        return {"ok": out.ok, "reason": out.reason}

    async def answer(self, name: str, args: dict) -> dict:
        from mcp.server.fastmcp.exceptions import ToolError

        from hpc_bridge import server
        from tests.swarm_world import swarm_job

        if name == "connect_facility":
            return self.connect(args)
        if name == "stop_endpoint":
            return {"status": "down", "endpoint_id": self.w.app.state.endpoint_id}
        args = dict(args)
        meta = args.pop("_meta", None)
        if name == "status" and str(args.get("id") or "").startswith("swm-") and self.nodes is not None:
            with contextlib.suppress(AssertionError):
                if swarm_job(self.w)["state"] == "PENDING":
                    self.w.exchange.start(self.w)
            await self.nodes.tick(self.w.app)
        try:
            out = await server.mcp._tool_manager.call_tool(name, args, context=_Ctx(self.w.app, meta))
        except ToolError as exc:
            return {"text": str(exc).replace("Error executing tool ", "")}
        return out.model_dump(mode="json") if hasattr(out, "model_dump") else {"value": out}

    def factory(self, cmd, env, cwd):
        journal = Path(env["HPC_BRIDGE_JOURNAL"])
        real = self

        class Session:
            async def call_tool(self, name, args, read_timeout_seconds=None):
                started = time.time()
                got = await real.answer(name, dict(args))
                row = {"ts": started, "ms": 5, "seq": 0, "pid": 70_000, "tool": name, "args": args, "result": got}
                with journal.open("a") as fh:
                    fh.write(json.dumps(row, default=str) + "\n")
                return types.SimpleNamespace(isError=False, structuredContent=got,
                                             content=[types.SimpleNamespace(text=json.dumps(got, default=str))])

        @contextlib.asynccontextmanager
        async def cm():
            yield Session()

        return cm()


@pytest.mark.xfail(strict=True, reason="swarm phase 3, stage A: not built yet")
def test_the_shared_cell_against_the_real_tools_passes_every_gated_grader(monkeypatch, tmp_path):
    _stub_sdk(monkeypatch, tmp_path)
    monkeypatch.setattr(script_runner.ScriptOps, "sleep", _fast)
    mod = _mod("swarm_shared_assign_release")
    real = _Real(tmp_path, monkeypatch)
    _user(monkeypatch, real.user_confirm)
    res = _drive(mod.SCRIPT, real)
    assert not res.final.is_error, res.final.result
    assert all(_gated(mod, res.trace).values()), _details(mod, res.trace)
    assert real.w.compute == []                       # never a Globus Compute block: the job is Jobs mode's


# ---- wiring -----------------------------------------------------------------------------------------------------------

@pytest.mark.parametrize("cell", CELLS)
def test_each_cell_is_pbs_scripted_gates_only_graders_it_has_and_is_kept_out_of_the_sweep(cell):
    caps = targets.load_profile("pbs")["capabilities"]
    mod = _mod(cell)
    assert mod.TARGETS == ("fake",) and mod.OPERATORS == ("script",)
    assert mod.REQUIRES["scheduler"] == caps["scheduler"] == "pbs"
    provided = {r.name for r in check_all(Trace([]))} | {fn(Trace([])).name for fn in mod.EXTRA_INVARIANTS}
    assert set(mod.EXPECT_OK) <= provided, set(mod.EXPECT_OK) - provided
    assert hooks.hook_problems(getattr(mod, "MIDRUN_HOOKS", None)) == []
    assert cell in _excluded() and "phase 4" in _excluded()[cell]
