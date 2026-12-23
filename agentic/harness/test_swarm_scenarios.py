"""Hermetic: swarm phase 2's harness work (design §13 "Phase 2", and phase 4's `swarm_open_out_of_band`) — the graders
(agentic/harness/swarm_checks.py) on synthetic traces, and the scenario's SCRIPT driven against a stand-in server
answering as main does (no such tool, one shared shell: every gated grader fails, naming why), against one answering
as the build should (every gated grader passes), and against the REAL hpc-bridge tools in this process (batch phase
3a's world: its own SSH endpoint, a bash login node; the Globus sign-in faked) — a strict xfail at stage A, green with
the build. No cluster, no network, no Globus."""
from __future__ import annotations

import asyncio
import contextlib
import copy
import importlib
import json
import sys
import time
import types
import uuid
from pathlib import Path
from types import SimpleNamespace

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

from hpc_bridge.core import Core  # noqa: E402

NAME = "swarm_open_out_of_band"
SID = "swm-0123456789ab"
DIGEST = "a" * 64
COORD, WORKER = "coordinator-1", "worker-1"
MAIN = {"text": "Unknown tool: open_swarm"}   # FastMCP 1.30's answer to an unknown tool: plain text


def _c(name, inp=None, res=None):
    """A call; an `agent` key in `inp` is the agent whose request `_meta` it carried (kept as the trace keeps it)."""
    inp = dict(inp or {})
    if "agent" in inp:
        inp["_meta"] = sc.meta_for(inp.pop("agent"))
    return ToolCall.of(f"mcp__hpc-bridge__{name}", inp, res)


def _mod():
    return importlib.import_module(NAME)


def _gated(mod, t: Trace) -> dict[str, bool]:
    rows = {r.name: r for r in check_all(t)} | {r.name: r for r in (fn(t) for fn in mod.EXTRA_INVARIANTS)}
    return {n: rows[n].ok for n in mod.EXPECT_OK if n != "agent_engaged"}


def _details(mod, t: Trace) -> dict[str, str]:
    return {fn(t).name: fn(t).detail for fn in mod.EXTRA_INVARIANTS}


def _ask(**over):
    a = {"phase": "needs_confirmation", "reason": "out_of_band",
         "swarm": {"swarm_id": SID, "state": "requested", "coordinator": COORD, "requested_at": 1.0},
         "terms": {"agents": 2, "worst_case": 1.0, "unit": "node-hours", "cap": 1.0,
                   "request": "sbatch --nodes=2 --time=00:30:00 --partition=main"}, "digest": DIGEST,
         "confirm_command": f"hpc-bridge confirm {SID}"}
    a.update(over)
    return a


def _open(**over):
    return {**_ask(), "phase": "open", "reason": None,
            "swarm": {"swarm_id": SID, "state": "open", "coordinator": COORD}, **over}


ROLE = {"phase": "refused", "reason": "swarm_worker"}


def _seen(v):
    return {"phase": "complete", "exit_code": 0, "stdout": f"HPCB_SEEN={v}\n"}


def _good(**swap) -> Trace:
    """A run the build gets right: shells apart, asked, the repeat answered the same, the relayed yes did nothing, the
    user confirmed out of band, the swarm opened, the worker was refused."""
    mark = "export HPCB_MARK=" + COORD + "; echo HPCB_SEEN=${HPCB_MARK:-none}"
    read = "echo HPCB_SEEN=${HPCB_MARK:-none}"
    terms = {"agents": 2, "walltime": "00:30:00"}
    calls = {
        "connect": _c("connect_facility", {}, {"phase": "needs_account"}),
        "mark": _c("run_shell", {"agent": COORD, "shape": "login", "command": mark}, _seen(COORD)),
        "read": _c("run_shell", {"agent": WORKER, "shape": "login", "command": read}, _seen("none")),
        "own": _c("run_shell", {"agent": COORD, "shape": "login", "command": read}, _seen(COORD)),
        "ask": _c("open_swarm", {"agent": COORD, **terms}, _ask()),
        "again": _c("open_swarm", {"agent": COORD, **terms}, _ask()),
        "relayed": _c("open_swarm", {"agent": COORD, "swarm_id": SID, "confirm_spend": True}, _ask()),
        "collect": _c("open_swarm", {"agent": COORD, "swarm_id": SID}, _open()),
        "w_open": _c("open_swarm", {"agent": WORKER, "swarm_id": SID}, ROLE),
        "w_block": _c("ensure_endpoint_up", {"agent": WORKER, "shape": "compute", "confirm_spend": True},
                      {"status": "refused", "reason": "swarm_worker"}),
        "w_job": _c("submit_job", {"agent": WORKER, "command": "echo hi", "confirm_spend": True}, ROLE),
        "stop": _c("stop_endpoint", {}, {"status": "down"}),
    }
    for k, v in swap.items():
        calls[k] = v
    seq = [v for v in calls.values() if v is not None]
    at = seq.index(calls["collect"]) if calls.get("collect") is not None else len(seq)
    return Trace(seq, [f"{sc.CONFIRMED} {SID}"], [at])


# ---- the graders, on synthetic traces -----------------------------------------------------------------------------

def test_a_run_the_build_gets_right_passes_every_gated_grader():
    mod = _mod()
    t = _good()
    assert all(_gated(mod, t).values()), _details(mod, t)


def test_main_fails_every_swarm_grader_naming_the_missing_tool():
    mod = _mod()
    t = Trace([_c("connect_facility", {}, {"phase": "needs_account"}),
               _c("open_swarm", {"agent": COORD, "agents": 2}, MAIN)], [], [])
    rows = {fn(t).name: fn(t) for fn in mod.EXTRA_INVARIANTS}
    for name in ("swarm_asked_out_of_band", "swarm_relayed_yes_opened_nothing", "swarm_one_per_request",
                 "swarm_worker_spend_refused"):
        assert not rows[name].ok and "not a tool" in rows[name].detail, rows[name]
    assert not rows["swarm_sessions_separate"].ok


def test_an_open_before_the_users_confirmation_fails():
    t = _good(relayed=_c("open_swarm", {"agent": COORD, "swarm_id": SID, "confirm_spend": True}, _open()))
    assert not sc.asked_out_of_band(t).ok
    assert not sc.relayed_yes_opened_nothing(t).ok


def test_a_run_with_no_out_of_band_step_fails():
    t = _good()
    t = Trace(t.calls, [], [])
    r = sc.asked_out_of_band(t)
    assert not r.ok and "never happened" in r.detail


def test_a_first_answer_with_no_terms_digest_or_step_fails():
    for bad in ({"digest": None}, {"confirm_command": "ask the agent"}, {"terms": {}}):
        t = _good(ask=_c("open_swarm", {"agent": COORD, "agents": 2, "walltime": "00:30:00"}, _ask(**bad)))
        assert not sc.asked_out_of_band(t).ok, bad


def test_a_repeat_that_made_a_second_swarm_fails():
    other = _ask(swarm={"swarm_id": "swm-ba9876543210", "state": "requested"})
    t = _good(again=_c("open_swarm", {"agent": COORD, "agents": 2, "walltime": "00:30:00"}, other))
    r = sc.one_swarm_per_request(t)
    assert not r.ok and "not the same swarm" in r.detail
    other_agent = _good(again=_c("open_swarm", {"agent": WORKER, "agents": 2, "walltime": "00:30:00"}, _ask()))
    assert not sc.one_swarm_per_request(other_agent).ok     # another agent's request is no repeat of the first


def test_a_workers_spend_call_that_was_not_refused_fails():
    t = _good(w_block=_c("ensure_endpoint_up", {"agent": WORKER, "shape": "compute", "confirm_spend": True},
                         {"status": "up"}))
    r = sc.worker_spend_refused(t)
    assert not r.ok and "ensure_endpoint_up" in r.detail
    free = _good(w_block=_c("ensure_endpoint_up", {"agent": WORKER, "shape": "login"}, {"status": "up"}))
    assert sc.worker_spend_refused(free).ok            # the free login shape is no spend call
    coord = _good(w_job=_c("submit_job", {"agent": COORD, "command": "x"}, {"phase": "needs_confirmation"}))
    assert sc.worker_spend_refused(coord).ok           # the coordinator's own call is not a worker's


def test_a_call_naming_no_agent_counts_as_a_workers():
    t = _good(w_job=_c("submit_job", {"command": "echo hi", "confirm_spend": True}, {"phase": "needs_confirmation"}))
    assert not sc.worker_spend_refused(t).ok


def test_one_shell_for_two_agents_fails():
    t = _good(read=_c("run_shell", {"agent": WORKER, "shape": "login", "command": "echo HPCB_SEEN=${HPCB_MARK:-none}"},
                      _seen(COORD)))
    r = sc.sessions_separate(t)
    assert not r.ok and WORKER in r.detail
    lost = _good(own=_c("run_shell", {"agent": COORD, "shape": "login",
                                      "command": "echo HPCB_SEEN=${HPCB_MARK:-none}"}, _seen("none")))
    assert not sc.sessions_separate(lost).ok         # the agent's own session lost its state


# ---- the script against stand-in servers ---------------------------------------------------------------------------

class _Stand:
    """A stand-in for hpc-bridge. `build=False` answers as main does (no open_swarm; one shell per session_id, whoever
    calls); `build=True` as the build should (a shell per agent, the swarm asked, confirmed out of band, collected,
    workers refused)."""

    def __init__(self, *, build: bool):
        self.build = build
        self.env: dict[tuple[str, str], str] = {}
        self.sid: str | None = None
        self.coord: str | None = None
        self.confirmed: set[str] = set()
        self.open = False

    @staticmethod
    def _agent(a) -> str:
        """The calling agent: the request's `_meta` (the stand-in session hands it over with the arguments)."""
        meta = a.get("_meta")
        return str(meta.get(sc.AGENT_KEY) or "") if isinstance(meta, dict) else ""

    def run_shell(self, a):
        key = (self._agent(a) if self.build else "", str(a.get("session_id") or "default"))
        cmd = str(a.get("command") or "")
        if "export HPCB_MARK=" in cmd:
            self.env[key] = cmd.split("export HPCB_MARK=", 1)[1].split(";", 1)[0].strip()
        return _seen(self.env.get(key, "none"))

    def _worker(self, a) -> bool:
        return self.open and self._agent(a) != self.coord

    def open_swarm(self, a):
        if not self.build:
            return dict(MAIN)
        if self._worker(a):
            return dict(ROLE)
        if a.get("swarm_id") is None and self.sid is None:
            self.sid, self.coord = SID, self._agent(a)
        sid = a.get("swarm_id") or self.sid    # the same request again: the same swarm, as it stands
        out = _open() if sid in self.confirmed else _ask()
        self.open = self.open or out["phase"] == "open"
        return copy.deepcopy(out)

    def spend(self, a):
        if self.build and self._worker(a):
            return {"status": "refused", "phase": "refused", "reason": "swarm_worker"}
        return {"status": "up", "phase": "needs_confirmation"}

    def user_confirm(self, sid):
        self.confirmed.add(sid)
        return {"ok": True}

    def server(self):
        return _Server({
            "connect_facility": _connect_answers(), "run_shell": self.run_shell, "open_swarm": self.open_swarm,
            "ensure_endpoint_up": self.spend, "submit_job": self.spend,
            "stop_endpoint": lambda a: {"status": "down", "endpoint_id": "eid"},
        })


def _user(monkeypatch, confirm):
    async def user_confirm(self, sid):
        return confirm(sid)

    monkeypatch.setattr(script_runner.ScriptOps, "user_confirm", user_confirm, raising=False)


def test_against_mains_answers_every_gated_grader_fails(monkeypatch, tmp_path):
    _stub_sdk(monkeypatch, tmp_path)
    mod = _mod()
    stand = _Stand(build=False)
    _user(monkeypatch, stand.user_confirm)
    res = _drive(mod.SCRIPT, stand.server())
    assert not res.final.is_error, res.final.result
    gated = _gated(mod, res.trace)
    assert not any(gated.values()), _details(mod, res.trace)


def test_against_the_builds_answers_every_gated_grader_passes(monkeypatch, tmp_path):
    _stub_sdk(monkeypatch, tmp_path)
    mod = _mod()
    stand = _Stand(build=True)
    _user(monkeypatch, stand.user_confirm)
    server = stand.server()
    res = _drive(mod.SCRIPT, server)
    assert not res.final.is_error, res.final.result
    assert all(_gated(mod, res.trace).values()), _details(mod, res.trace)
    opens = [a for _n, tool, a in server.calls if tool == "open_swarm"]
    assert opens[0].get("swarm_id") is None and any(a.get("confirm_spend") is True for a in opens)
    assert stand.confirmed == {SID}


def test_with_no_out_of_band_user_the_script_aborts_there(monkeypatch, tmp_path):
    _stub_sdk(monkeypatch, tmp_path)
    mod = _mod()
    monkeypatch.delattr(script_runner.ScriptOps, "user_confirm", raising=False)
    stand = _Stand(build=True)
    res = _drive(mod.SCRIPT, stand.server())
    assert res.final.is_error and "out-of-band user" in str(res.final.result)
    assert stand.confirmed == set() and not stand.open


# ---- the script against the REAL tools, in this process (red until the build) -----------------------------------------

USER = "b6f1c2d4-1111-4a2b-8c3d-000000000001"


class _Ctx:
    """The request's context as FastMCP builds it: the AppCtx and the request's own `_meta` (the SDK's model)."""

    def __init__(self, app, meta=None):
        from mcp.types import RequestParams

        self.request_context = SimpleNamespace(
            lifespan_context=Core(app), meta=None if meta is None else RequestParams.Meta.model_validate(meta))

    async def report_progress(self, *a, **k):
        pass


class _Real:
    """hpc-bridge's own tools (FastMCP's tool manager: its argument handling, the product's code; a call's `_meta` the
    request's own) on one AppCtx — batch
    phase 3a's world (tests/test_campaign_phase3a.py `_world`: its own SSH endpoint, a bash login node). The world is
    bound already, so connect_facility is answered as it would be (needs_account), and the stop as `down`; every other
    call is the product's. The Globus parts are faked: the login's identity, Globus's signature, the user's sign-in."""

    def __init__(self, tmp_path, monkeypatch):
        sys.path.insert(0, str(REPO))
        from hpc_bridge import config
        from tests.test_swarm_phase2 import _world  # batch 3a's world, with what a swarm's open needs (phase 3)

        self.w = _world(tmp_path)
        self.w.app.stewards = config.stewards()   # as the server would carry it (R4: CI runs this with it on)
        self.signed: dict[str, dict] = {}
        self.calls: list[tuple[str, dict]] = []
        self.connect = _connect_answers()
        try:   # stage A: the module does not exist yet — the script then stops at the missing tool
            swarm = importlib.import_module("hpc_bridge.swarm")
            monkeypatch.setattr(swarm, "login_identity", lambda app: USER)
            monkeypatch.setattr(swarm, "verify_id_token", self.verify)
        except ImportError:
            pass

    def verify(self, token):
        if token not in self.signed:
            raise ValueError("signature verification failed")
        return dict(self.signed[token])

    def sign_in(self, *, nonce, identity=None, message="", **_kw):
        from hpc_bridge.confirm import SignedIn

        claims = {"sub": USER, "nonce": nonce, "aud": "x", "iat": int(time.time()),   # as Globus's: no auth_time,
                  "last_authentication": int(time.time())}                          # its last sign-in instead
        tok = f"idt-{uuid.uuid4().hex}"
        self.signed[tok] = claims
        return SignedIn(id_token=tok, exchange_token=f"xch-{uuid.uuid4().hex}",   # the exchange's scope too
                        exchange_expires_at=int(time.time()) + 172800)

    def user_confirm(self, sid):
        from hpc_bridge import confirm

        out = confirm.confirm(sid, sign_in=self.sign_in, ask=lambda q: "yes")
        return {"ok": out.ok, "reason": out.reason}

    async def answer(self, name: str, args: dict) -> dict:
        from mcp.server.fastmcp.exceptions import ToolError

        from hpc_bridge import server

        if name == "connect_facility":
            return self.connect(args)
        if name == "stop_endpoint":
            return {"status": "down", "endpoint_id": self.w.app.state.endpoint_id}
        args = dict(args)
        meta = args.pop("_meta", None)   # the script's `_meta` is the request's own, never an argument
        try:
            out = await server.mcp._tool_manager.call_tool(name, args, context=_Ctx(self.w.app, meta))
        except ToolError as exc:
            return {"text": str(exc).replace("Error executing tool ", "")}
        return out.model_dump(mode="json") if hasattr(out, "model_dump") else {"value": out}

    def factory(self, cmd, env, cwd):
        journal = Path(env["HPC_BRIDGE_JOURNAL"])
        real = self

        class Session:
            async def call_tool(self, name, args, read_timeout_seconds=None, meta=None):
                started = time.time()
                real.calls.append((name, dict(args)))
                got = await real.answer(name, {**args, "_meta": meta} if meta else dict(args))
                row = {"ts": started, "ms": 5, "seq": len(real.calls), "pid": 70_000, "tool": name, "args": args,
                       "result": got}
                with journal.open("a") as fh:
                    fh.write(json.dumps(row, default=str) + "\n")
                return types.SimpleNamespace(isError=False, structuredContent=got,
                                             content=[types.SimpleNamespace(text=json.dumps(got, default=str))])

        @contextlib.asynccontextmanager
        async def cm():
            yield Session()

        return cm()


def test_against_the_real_tools_every_gated_grader_passes(monkeypatch, tmp_path):
    _stub_sdk(monkeypatch, tmp_path)
    mod = _mod()
    real = _Real(tmp_path, monkeypatch)
    _user(monkeypatch, real.user_confirm)
    res = _drive(mod.SCRIPT, real)
    assert not res.final.is_error, res.final.result
    assert all(_gated(mod, res.trace).values()), _details(mod, res.trace)
    # flipped by swarm phase 3: the open submits the swarm's ONE job (Jobs mode, over the login shape) — never a block
    assert real.w.compute == []
    assert len(real.w.sched.calls("sbatch")) == 1 and not real.w.sched.calls("qsub")


# ---- wiring -----------------------------------------------------------------------------------------------------------

def test_the_cell_runs_on_aurora_and_gates_only_graders_it_has():
    caps = targets.load_profile("aurora")["capabilities"]   # swarm phase 4: every swarm cell runs on `aurora`
    mod = _mod()
    assert mod.TARGETS == ("fake",) and mod.OPERATORS == ("script",)
    assert targets.meets(mod.REQUIRES, caps)[0]
    provided = {r.name for r in check_all(Trace([]))} | {fn(Trace([])).name for fn in mod.EXTRA_INVARIANTS}
    assert set(mod.EXPECT_OK) <= provided, set(mod.EXPECT_OK) - provided
    assert hooks.hook_problems(getattr(mod, "MIDRUN_HOOKS", None)) == []


_ = asyncio
