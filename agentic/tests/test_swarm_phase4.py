"""Hermetic: swarm phase 4's harness work (vault `Planned/Agent swarms.md` §13 "Phase 4") — every swarm cell on the
fake cluster's `aurora` profile.

- the `aurora` profile (agentic/fakecluster/profiles/aurora) and the twelve swarm cells on it: wiring and the sweep;
- the sign-in stand-in (signin_standin.py): Globus's signature is the one thing stood in, the confirm is the product's;
- what the script operator gained for them: a request's own `_meta`, the out-of-band user (`confirm_cmd`), a second
  server's env (`open_server(env=…)`) and its tool list (`tools()`);
- phase 4's graders (swarm_checks.py, "Swarm phase 4") on synthetic traces — a good run, and a few ways to get each
  wrong — and the new cells driven: against the REAL hpc-bridge tools in this process where the promise can be kept in
  one process (tests/swarm_world.py's PBS world: the facility binding, the stop, the meter), and against a stand-in
  where it takes a second process (the restart, a server started without reach work).

No cluster, no network, no Globus."""
from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import json
import os
import re
import subprocess
import sys
import time
from pathlib import Path
from types import SimpleNamespace

import pytest

from agentic.cli.sweep import SCHEDULE
from agentic.harness.checks import swarm_checks as sc
from agentic.harness.checks.invariants import Result, ToolCall, Trace, check_all
from agentic.harness.operators import cli_runner, script_runner
from agentic.harness.spec import ScenarioSpec
from agentic.harness.world import setup, targets
from agentic.harness.world import signin_standin as ss
from agentic.tests._support import (
    COORD,
    HARNESS,
    NATIVE,
    PHASE3_CELLS,
    SID,
    USER,
    _details,
    _drive,
    _gated,
    _mod,
    _no_sleep,
    _Real,
    _Server,
    _Swarmish,
    _sweep,
    _user,
)
from agentic.tests._support import _agent_c as _c

HERE = Path(__file__).resolve().parent
REPO = HERE.parents[1]

PHASE4 = ("swarm_bound_facility", "swarm_one_meter", "swarm_started_after_restart", "swarm_stop_scoped",
          "swarm_reach_off", "swarm_lead_grows", "swarm_shares_apart")
SWARM_CELLS = ("swarm_open_out_of_band", *PHASE3_CELLS, *PHASE4)
AURORA = HERE.parent / "fakecluster" / "profiles" / "aurora"
W1 = "worker-1"
FAC = "fake-1"            # test_batch_scenarios._drive's facility
H1 = "hnd-000000000001"
EXCHANGE_URL = "http://hpcb-exchange-test:8700"   # an exchange of the user's own, no auth (cli/cell.py's, per cell)


def _caps(profile: str) -> dict:
    return targets.load_profile(profile)["capabilities"]


# ---- the `aurora` profile and the cells on it -------------------------------------------------------------------------

def test_the_aurora_profile_is_polaris_with_a_third_node_flare_capacity_and_an_exchange():
    man = targets.load_profile("aurora")
    assert man["layers"][-3:] == ["pbs", "polaris", "aurora"], man["layers"]
    caps = man["capabilities"]
    assert caps["scheduler"] == "pbs" and caps["mfa"] == "none" and int(caps["nodes"]) == 3
    assert caps["exchange"] == "academy" and "capacity" in caps["partitions"] and "flare" in caps["filesystems"]
    compose = (AURORA / "compose.override.yml").read_text()
    assert re.search(r"^\s+c3:\s*$", compose, re.M) and "hostname: c3" in compose and "mom" in compose
    # the profile's server setup runs after polaris's (it extends the filesystems polaris sets), and every script is sh
    setup = sorted(p.name for p in (AURORA / "setup.d").iterdir())
    assert setup == ["login-aurora.sh", "mom-aurora.sh", "server-z-aurora.sh"]
    assert sorted(["server-polaris.sh", "server-z-aurora.sh"])[-1] == "server-z-aurora.sh"
    server = (AURORA / "setup.d" / "server-z-aurora.sh").read_text()
    assert "flare" in server and "capacity" in server and "resources_max.nodect = 16" in server
    for p in (AURORA / "setup.d").iterdir():
        assert subprocess.run(["sh", "-n", str(p)], capture_output=True).returncode == 0, p.name
    toml = (HERE.parent / "fakecluster" / "academy-exchange.toml").read_text()
    assert 'kind = "python"' in toml and "8700" in toml


@pytest.mark.parametrize("cell", SWARM_CELLS)
def test_each_swarm_cell_is_scripted_on_aurora_alone_with_the_stand_in_and_its_cleanup(cell):
    mod = _mod(cell)
    s = mod.SCENARIO
    assert s.targets == ("fake",) and s.operators == ("script",)
    assert targets.meets(s.requires, _caps("aurora"))[0], targets.meets(s.requires, _caps("aurora"))
    for other in ("default", "pbs", "polaris"):                       # no other profile has a queue for multi-node jobs
        assert not targets.meets(s.requires, _caps(other))[0], other
    assert int(s.needs_compute_node or 0) <= int(s.requires["min_nodes"]) <= 3
    assert s.sign_in == "stand-in" and set(sc.CLEANUP) <= set(s.cleanup)
    assert cell in SCHEDULE["aurora"].scripted
    provided = {r.name for r in check_all(Trace([]))} | {fn(Trace([])).name for fn in s.extra_invariants}
    assert set(s.expect_ok) <= provided, set(s.expect_ok) - provided
    for fn in s.extra_invariants:                                   # an empty trace is a failed premise, never a crash
        r = fn(Trace([]))
        assert isinstance(r, Result) and not r.ok, r


def test_the_sweep_boots_aurora_once_and_runs_every_swarm_cell_under_the_script_operator(tmp_path):
    r, calls, summary, _ = _sweep(tmp_path, "--operators", "pi", "--profiles", "aurora")
    assert r.returncode == 0, r.stdout + r.stderr
    assert not [c for c in calls if c["tool"] == "suite"]
    scripted = [(c["argv"], c["profile"], c["operator"]) for c in calls if c["tool"] == "cell"]
    assert scripted == [(cell, "aurora", "script") for cell in SCHEDULE["aurora"].scripted]
    assert sorted(SCHEDULE["aurora"].scripted) == sorted(SWARM_CELLS)
    assert [(c["tool"], c["argv"]) for c in calls if c["tool"] in ("up.sh", "down.sh")] == [
        ("up.sh", "--profile aurora"), ("down.sh", "--profile aurora --wipe")]
    assert "    [script] swarm_reach_off (script) — RESULT: OK" in summary


# ---- the sign-in stand-in ---------------------------------------------------------------------------------------------

def test_the_stand_in_signs_what_globus_would_and_refuses_another_key_issuer_or_audience(monkeypatch):
    import jwt

    from hpc_bridge import swarm

    monkeypatch.setenv(ss.KEY_ENV, "a" * 64)
    claims = ss.verify(ss.mint(sub=USER, nonce="n-1"))
    assert claims["sub"] == USER and claims["nonce"] == "n-1" and claims["iss"] == swarm.GLOBUS_AUTH
    assert claims["iat"] == claims["last_authentication"] and claims["exp"] - claims["iat"] == ss.LIFETIME_S
    assert ss.verify(ss.mint(sub=USER, nonce="n", now=time.time() - 9 * 86400))["nonce"] == "n"   # kept, not expired
    tok = ss.mint(sub=USER, nonce="n-2")
    monkeypatch.setenv(ss.KEY_ENV, "b" * 64)
    with pytest.raises(jwt.InvalidSignatureError):
        ss.verify(tok)
    base = {"sub": USER, "nonce": "n", "iat": 1, "aud": ss._audience(), "iss": swarm.GLOBUS_AUTH}
    with pytest.raises(ValueError, match="not issued by Globus Auth"):
        ss.verify(jwt.encode({**base, "iss": "https://auth.example.org"}, "b" * 64, algorithm=ss.ALGORITHM))
    with pytest.raises(jwt.InvalidAudienceError):
        ss.verify(jwt.encode({**base, "aud": "another-client"}, "b" * 64, algorithm=ss.ALGORITHM))
    with pytest.raises(RuntimeError):
        ss.sign_in(nonce="n", identity=None)                          # a request naming no identity signs nothing in
    monkeypatch.delenv(ss.KEY_ENV)
    with pytest.raises(SystemExit):
        ss.mint(sub=USER, nonce="n")
    assert ss.signin_env() == ss.signin_env() and len(ss.signin_env()[ss.KEY_ENV]) == 64   # one key per process
    assert ss.main(["nothing"]) == 2


def _stand_in_user(monkeypatch):
    """The out-of-band user as a live cell has it, in this process: the product's own confirm, Globus's signature
    stood in (signin_standin), an exchange of the user's own with no auth (so no exchange token is asked for)."""
    from hpc_bridge import confirm, swarm

    monkeypatch.setenv(ss.KEY_ENV, "f" * 64)
    monkeypatch.setenv("HPC_BRIDGE_EXCHANGE_URL", EXCHANGE_URL)
    monkeypatch.setattr(swarm, "verify_id_token", ss.verify)

    def user_confirm(sid):
        out = confirm.confirm(sid, sign_in=ss.sign_in, ask=lambda _q: "yes")
        return {"ok": out.ok, "reason": out.reason}

    _user(monkeypatch, user_confirm)
    return user_confirm


def test_the_stand_in_confirm_is_the_products_own_and_its_token_opens_the_swarm(monkeypatch, tmp_path, capsys):
    from hpc_bridge import swarm

    monkeypatch.setenv("HOME", str(tmp_path))
    real = _Real(tmp_path, monkeypatch)
    monkeypatch.setenv(ss.KEY_ENV, "c" * 64)
    monkeypatch.setenv("HPC_BRIDGE_EXCHANGE_URL", EXCHANGE_URL)
    meta = sc.meta_for(COORD)
    asked = asyncio.run(real.answer("open_swarm", {"agents": 2, "walltime": "00:30:00", "_meta": meta}))
    assert asked["phase"] == "needs_confirmation", asked
    sid = asked["swarm"]["swarm_id"]
    assert asyncio.run(real.answer("open_swarm", {"swarm_id": sid, "_meta": meta}))["phase"] != "open"
    good = ss.sign_in

    def forged(**kw):   # signed under another key (another run's harness): Globus never signed it
        key = os.environ[ss.KEY_ENV]
        os.environ[ss.KEY_ENV] = "x" * 64
        try:
            return good(**kw)
        finally:
            os.environ[ss.KEY_ENV] = key

    monkeypatch.setattr(ss, "sign_in", forged)
    assert ss.confirm_main([sid]) == 1                                 # refused: nothing confirmed
    assert '"ok": false' in capsys.readouterr().out
    assert asyncio.run(real.answer("open_swarm", {"swarm_id": sid, "_meta": meta}))["phase"] != "open"
    monkeypatch.setattr(ss, "sign_in", good)
    assert ss.confirm_main([sid]) == 0                                 # `signin_standin.py confirm <sid>`, in-process
    said = capsys.readouterr().out.strip().splitlines()[-1]
    assert said.startswith("HPCB_CONFIRM ") and json.loads(said.split(" ", 1)[1])["ok"] is True
    assert swarm.verify_id_token is ss.verify                          # the collect checks that same token again
    got = asyncio.run(real.answer("open_swarm", {"swarm_id": sid, "_meta": meta}))
    assert got["phase"] == "open" and got["job"]["source"] == "swarm", got
    assert ss.confirm_main([]) == 2


def test_run_gives_a_stand_in_cell_the_key_and_the_stand_ins_server_and_confirm():
    stand = ScenarioSpec(name="x", tags=["fake", "swarm", "scripted"], sign_in="stand-in")
    assert setup.scenario_server_env(stand) == {"HPC_BRIDGE_REACH": "1",   # recorded: never the key
                                                "HPC_BRIDGE_STEWARDS": "0"}
    cmds = setup.signin_cmds(stand)
    assert cmds["secret_env"] == ss.signin_env()                       # the key: only the server and the confirm
    assert cmds["server_cmd"][-2:] == [str(HARNESS / "world" / "signin_standin.py"), "serve"]
    assert cmds["confirm_cmd"][-2:] == [str(HARNESS / "world" / "signin_standin.py"), "confirm"]
    assert "--offline" not in cmds["server_cmd"] and "integration" in cmds["server_cmd"]
    assert setup.signin_cmds(ScenarioSpec(name="x")) == {}


# ---- what the script operator gained ----------------------------------------------------------------------------------

class _Session:
    def __init__(self, *, meta: bool = True):
        self.got: list[tuple[str, dict, dict | None]] = []
        if not meta:
            self.call_tool = self._old_call_tool   # an mcp older than call_tool(meta=…)

    async def call_tool(self, name, args, read_timeout_seconds=None, meta=None):
        self.got.append((name, dict(args), meta))
        return SimpleNamespace(isError=False, structuredContent={"ok": True}, content=[])

    async def _old_call_tool(self, name, args, read_timeout_seconds=None):
        self.got.append((name, dict(args), None))
        return SimpleNamespace(isError=False, structuredContent={"ok": True}, content=[])


def test_a_calls_meta_is_sent_as_the_requests_own_never_as_an_argument():
    new, old = _Session(), _Session(meta=False)

    async def go():
        a = script_runner.ScriptOps(new, facility="f", ssh_host="h")
        b = script_runner.ScriptOps(old, facility="f", ssh_host="h")
        return (await a.call("status", id=SID, _meta=sc.meta_for(COORD)), await b.call("status", id=SID,
                _meta=sc.meta_for(COORD)), await b.call("status", id=SID), a.steps[0].args)

    sent, refused, plain, recorded = asyncio.run(go())
    assert sent == {"ok": True} and new.got == [("status", {"id": SID}, sc.meta_for(COORD))]
    assert refused["is_error"] and "_meta" in refused["text"] and old.got == [("status", {"id": SID}, None)]
    assert plain == {"ok": True} and recorded == {"id": SID, "_meta": sc.meta_for(COORD)}   # the harness's record
    # the graded call takes the journal's arguments and the harness's _meta back
    row = {"tool": "status", "args": {"id": SID}, "result": {"kind": "swarm"}, "ts": 1.0}
    ev = cli_runner.Native("status", {"id": SID, "_meta": sc.meta_for(COORD)}, {}, True)
    trace, stats = cli_runner.build_trace([row], [ev], [])
    assert stats["hpcb_matched"] == 1 and sc.agent_of(trace.calls[0]) == COORD


def test_the_out_of_band_user_runs_the_confirm_command_and_reads_its_last_word(tmp_path):
    def ops_with(code: str | None):
        confirm = None if code is None else ([sys.executable, "-c", code], dict(os.environ))
        return script_runner.ScriptOps(None, facility="f", ssh_host="h", confirm=confirm)

    yes = ("import json, sys; print('signing in'); "
           "print('HPCB_CONFIRM ' + json.dumps({'ok': sys.argv[1] == 'swm-0123456789ab', 'reason': None}))")
    no = "print('HPCB_CONFIRM {\"ok\": false, \"reason\": \"other_identity\"}'); raise SystemExit(1)"
    lies = "print('HPCB_CONFIRM {\"ok\": true, \"reason\": null}'); raise SystemExit(3)"   # the exit code decides too
    assert asyncio.run(ops_with(yes).user_confirm(SID))["ok"] is True
    assert asyncio.run(ops_with(no).user_confirm(SID)) | {"text": ""} == {"ok": False, "reason": "other_identity",
                                                                           "text": ""}
    assert asyncio.run(ops_with(lies).user_confirm(SID))["ok"] is False
    assert asyncio.run(ops_with("print('nothing')").user_confirm(SID))["ok"] is False
    with pytest.raises(script_runner.ScriptAbort, match="sign_in"):
        asyncio.run(ops_with(None).user_confirm(SID))


# ---- the graders on synthetic traces ----------------------------------------------------------------------------------

def _t(steps: list[ToolCall | str]) -> Trace:
    """A trace from calls and the script's own words between them (a str: said after the calls before it)."""
    calls, texts, at = [], [], []
    for s in steps:
        if isinstance(s, str):
            texts.append(s)
            at.append(len(calls))
        else:
            calls.append(s)
    return Trace(calls, texts=texts, text_at=at)


def _on(server: str, c: ToolCall) -> ToolCall:
    c.server = server
    return c


_JOB = {"job_id": "job-0123456789ab", "native_id": NATIVE, "source": "swarm", "state": "Q"}
_PROPOSED = {"phase": "proposed_facility_details", "proposed_details": {"ssh_host": "login"}}


def _ask(**terms):
    return _c("open_swarm", {"agent": COORD, "agents": 2, "walltime": "00:30:00"},
              {"phase": "needs_confirmation", "swarm": {"swarm_id": SID}, "terms": {"facility": FAC, **terms}})


def _opened(**job):
    return _c("open_swarm", {"agent": COORD, "swarm_id": SID},
              {"phase": "open", "swarm": {"swarm_id": SID}, "job": {**_JOB, **job}})


def _listing(*lines: str, agent: str = COORD):
    return _c("run_shell", {"agent": agent, "shape": "login", "command": sc.LISTING},
              {"phase": "complete", "stdout": "HPCB_LISTING\n" + "".join(f"{x}\n" for x in lines)})


def _bound(fid: str):
    return [_c("connect_facility", {"facility": fid}, _PROPOSED),
            _c("connect_facility", {"facility": fid, "details": {}}, {"phase": "needs_account"})]


def _bound_good(**swap) -> Trace:
    away = _c("open_swarm", {"agent": COORD, "swarm_id": SID},
              {"phase": "refused", "reason": "other_facility", "swarm": {"swarm_id": SID}})
    steps = {"bind": _bound(FAC), "ask": [_ask()], "yes": [f"{sc.CONFIRMED} {SID}"], "other": _bound(f"{FAC}-other"),
             "away": [away], "list": [_listing("900.pbsserver user-own u 0 Q workq")],
             "back": [_c("connect_facility", {"facility": FAC}, {"phase": "needs_account"})], "open": [_opened()],
             "end": [_c("cancel", {"agent": COORD, "id": SID, "mode": "abort"}, {"status": "down"})]}
    steps.update(swap)
    return _t([s for v in steps.values() for s in v])


def test_bound_facility_passes_on_a_good_run_and_fails_each_way():
    assert sc.bound_facility(_bound_good()).ok, sc.bound_facility(_bound_good()).detail
    opened_away = _bound_good(away=[_opened()])
    assert not sc.bound_facility(opened_away).ok                       # collected on another facility: it opened
    other_reason = _bound_good(away=[_c("open_swarm", {"agent": COORD, "swarm_id": SID},
                                        {"phase": "refused", "reason": "expired", "swarm": {"swarm_id": SID}})])
    assert not sc.bound_facility(other_reason).ok                      # refused, but not for the facility
    submitted = _bound_good(list=[_listing(f"{NATIVE} hpcb-swm-012345 u 0 Q capacity")])
    assert "submitted" in sc.bound_facility(submitted).detail          # the world shows a job of the swarm's
    assert not sc.bound_facility(_bound_good(list=[])).ok              # nothing looked at the world meanwhile
    assert not sc.bound_facility(_bound_good(open=[_c("open_swarm", {"agent": COORD, "swarm_id": SID},
                                                      {"phase": "refused", "reason": "other_facility"})])).ok
    assert not sc.bound_facility(_bound_good(ask=[_ask(facility=f"{FAC}-other")])).ok   # the terms name another
    assert "premise" in sc.bound_facility(_bound_good(other=[], away=[])).detail          # never bound elsewhere


def _look(state: str, billed: float | None, nodes: list[dict], phase: str = "open", **extra) -> ToolCall:
    sw = {"swarm_id": SID, "job": {**_JOB, "state": state, **extra.pop("job", {})}, "nodes": nodes,
          "billed_node_hours": billed}
    return _c("status", {"agent": COORD, "id": SID}, {"kind": "swarm", "phase": phase, "swarm": sw, **extra})


def _nodes(busy: float, free: float) -> list[dict]:
    z = {k: 0.0 for k in sc._BUCKETS}
    return [{"node": 0, "state": "assigned", **z, "busy_node_hours": busy},
            {"node": 1, "state": "free", **z, "free_node_hours": free}]


def _jobrec(walltime: str | None = "00:01:30", nodect: int = 2, **more) -> ToolCall:
    j = {"job_state": "F", "Resource_List": {"nodect": nodect}, **more}
    if walltime is not None:
        j["resources_used"] = {"walltime": walltime}
    out = f"{sc.JOBREC}\n" + json.dumps({"Jobs": {NATIVE: j}})
    return _c("run_shell", {"agent": COORD, "shape": "login", "command": f"echo {sc.JOBREC}; qstat -x -f -F json"},
              {"phase": "complete", "stdout": out})


def _meter_good(**swap) -> Trace:
    """Two nodes at 2 SU per node-hour: billed 0.05 node-hours once closed = 0.1 SU charged; PBS: 2 × 0.025 h ran."""
    closed = _look("F", 0.05, _nodes(0.03, 0.02), phase="closed", job={"charged": 0.1, "unit": "SU"},
                   envelope={"spent": 0.1, "unit": "SU"})
    steps = {"ask": [_ask(rate=2.0, unit="SU")], "open": [_opened()],
             "a1": [_c("assign_node", {"agent": COORD, "swarm_id": SID, "worker": "w1"},
                       {"phase": "assigned", "handle": H1})],
             "l1": [_look("R", 0.01, _nodes(0.005, 0.005))], "l2": [_look("R", 0.02, _nodes(0.012, 0.008))],
             "end": [_c("cancel", {"agent": COORD, "id": SID, "mode": "abort"}, {"status": "down"})],
             "closed": [closed], "rec": [_jobrec()]}
    steps.update(swap)
    return _t([s for v in steps.values() for s in v])


def test_one_meter_passes_on_a_good_run_and_fails_each_way():
    assert sc.one_meter(_meter_good()).ok, sc.one_meter(_meter_good()).detail
    assert "dropped" in sc.one_meter(_meter_good(l2=[_look("R", 0.005, _nodes(0.003, 0.002))])).detail
    assert "sum to" in sc.one_meter(_meter_good(l2=[_look("R", 0.5, _nodes(0.012, 0.008))])).detail   # 2 meters
    assert "premise" in sc.one_meter(_meter_good(l2=[])).detail       # one look while the job ran is not a meter
    # its nodes are up and bill, the scheduler not read since: a look at the running job, held to the same rules
    unread = [_look("PENDING", 0.01, _nodes(0.005, 0.005))]
    assert sc.one_meter(_meter_good(l1=unread)).ok, sc.one_meter(_meter_good(l1=unread)).detail
    assert "dropped" in sc.one_meter(_meter_good(l1=[_look("PENDING", 0.03, _nodes(0.02, 0.01))])).detail
    queued = [_look("PENDING", 0.0, [{"node": i, "state": "starting"} for i in range(2)])]
    assert "premise" in sc.one_meter(_meter_good(l1=queued)).detail
    off = _look("F", 0.2, _nodes(0.1, 0.1), phase="closed", job={"charged": 0.1, "unit": "SU"},
                envelope={"spent": 0.1, "unit": "SU"})
    assert "meter read" in sc.one_meter(_meter_good(closed=[off])).detail   # not the job's reading at the rate
    mixed = _look("F", 0.05, _nodes(0.03, 0.02), phase="closed", job={"charged": 0.1, "unit": "SU"},
                  envelope={"spent": 0.05, "unit": "node-hours"})
    assert "envelope" in sc.one_meter(_meter_good(closed=[mixed])).detail   # charged another reading, another unit
    assert "less than PBS" in sc.one_meter(_meter_good(rec=[_jobrec("00:03:00")])).detail   # 2 × 0.05 h > 0.05
    assert "no PBS record" in sc.one_meter(_meter_good(rec=[])).detail
    assert not sc.one_meter(_meter_good(closed=[])).ok
    # PBS's record without a used walltime: its obittime − stime
    t0 = time.mktime((2026, 12, 2, 15, 0, 0, 0, 0, -1))
    rec = _jobrec(None, stime=time.ctime(t0), obittime=time.ctime(t0 + 90))
    assert sc.one_meter(_meter_good(rec=[rec])).ok
    assert "less than PBS" in sc.one_meter(_meter_good(rec=[_jobrec(None, stime=time.ctime(t0),
                                                                     obittime=time.ctime(t0 + 3600))])).detail


_KILLED = "server A killed (SIGKILL, pid 4242) and started again on the same state directory"


def _restart_good(**swap) -> Trace:
    starting = [{"node": i, "state": "starting"} for i in range(2)]
    up = [{"node": i, "state": "free"} for i in range(2)]
    steps = {"ask": [_ask()], "open": [_opened()], "before": [_look("Q", 0.0, starting)], "kill": [_KILLED],
             "cut": [f"{sc.CUT}: hidden"], "bind": [_c("connect_facility", {"facility": FAC}, {"phase": "needs_account"})],
             "up": [_look("R", 0.01, up)],
             "a1": [_c("assign_node", {"agent": COORD, "swarm_id": SID, "worker": "w1"},
                       {"phase": "assigned", "handle": H1})],
             "run": [_c("run_shell", {"agent": W1, "node": H1, "command": "hostname"}, {"phase": "complete"})]}
    steps.update(swap)
    return _t([s for v in steps.values() for s in v])


def test_started_after_restart_passes_on_a_good_run_and_fails_each_way():
    assert sc.started_after_restart(_restart_good()).ok, sc.started_after_restart(_restart_good()).detail
    assert "never killed" in sc.started_after_restart(_restart_good(kill=[])).detail
    up_already = [_look("R", 0.0, [{"node": i, "state": "free"} for i in range(2)])]
    assert "premise" in sc.started_after_restart(_restart_good(before=up_already)).detail
    late = _restart_good(cut=[], run=[_c("run_shell", {"agent": W1, "node": H1, "command": "hostname"},
                                         {"phase": "complete"}), f"{sc.CUT}: hidden"])
    assert "not hidden" in sc.started_after_restart(late).detail       # cut only after the new server looked
    lost = [_look("R", 0.01, [{"node": 0, "state": "free"}, {"node": 1, "state": "lost"}])]
    assert "lost" in sc.started_after_restart(_restart_good(up=lost)).detail
    one = [_look("R", 0.01, [{"node": 0, "state": "free"}])]
    assert "1 node(s) up" in sc.started_after_restart(_restart_good(up=one)).detail
    other = [_look("R", 0.01, [{"node": i, "state": "free"} for i in range(2)], job={"native_id": "1002.pbsserver"})]
    assert "another job" in sc.started_after_restart(_restart_good(up=other)).detail   # a second submit
    assert "no node command" in sc.started_after_restart(_restart_good(run=[])).detail


def _stop_good(**swap) -> Trace:
    mine = "900.pbsserver"
    steps = {"own": [f"HPCB_USER_JOB {mine}"], "ask": [_ask()], "open": [_opened()],
             "a1": [_c("assign_node", {"agent": COORD, "swarm_id": SID, "worker": "w1"},
                       {"phase": "assigned", "handle": H1})],
             "run": [_c("run_shell", {"agent": W1, "node": H1, "command": "hostname"}, {"phase": "complete"})],
             "w_cancel": [_c("cancel", {"agent": W1, "id": SID, "mode": "abort"}, {"status": "refused"})],
             "job_cancel": [_c("cancel", {"agent": W1, "id": _JOB["job_id"], "mode": "abort"},
                               {"status": "refused"})],
             "release": [_c("cancel", {"agent": W1, "id": H1}, {"status": "down"})],
             "live": [_look("R", 0.01, _nodes(0.0, 0.01))],
             "l1": [_listing(f"{mine} user-own u 0 R workq", f"{NATIVE} hpcb-swm-012345 u 0 R capacity")],
             "stop": [_c("stop_endpoint", {"swarms": "cancel"}, {"status": "draining"}),
                      _c("stop_endpoint", {"swarms": "cancel"}, {"status": "down"})],
             "l2": [_listing(f"{mine} user-own u 0 R workq")]}
    steps.update(swap)
    return _t([s for v in steps.values() for s in v])


def test_stop_scoped_passes_on_a_good_run_and_fails_each_way():
    assert sc.stop_scoped(_stop_good()).ok, sc.stop_scoped(_stop_good()).detail
    ended = _c("cancel", {"agent": W1, "id": SID, "mode": "abort"}, {"status": "draining"})
    assert "not refused" in sc.stop_scoped(_stop_good(w_cancel=[ended])).detail   # a worker ended the swarm
    as_job = _c("cancel", {"agent": W1, "id": _JOB["job_id"], "mode": "abort"}, {"status": "down"})
    assert "not refused" in sc.stop_scoped(_stop_good(job_cancel=[as_job])).detail   # a worker ended the swarm's job
    its_own = _c("cancel", {"agent": COORD, "id": _JOB["job_id"], "mode": "abort"}, {"status": "down"})
    assert "premise" in sc.stop_scoped(_stop_good(job_cancel=[its_own])).detail      # its coordinator may end it
    assert "gone too" in sc.stop_scoped(_stop_good(l2=[_listing()])).detail          # qdel -u: the user's job too
    still = _listing("900.pbsserver user-own u 0 R workq", f"{NATIVE} hpcb-swm-012345 u 0 R capacity")
    assert "still listed" in sc.stop_scoped(_stop_good(l2=[still])).detail
    gone = [_look("F", 0.01, _nodes(0.0, 0.01))]
    assert "runs on" in sc.stop_scoped(_stop_good(live=gone)).detail                 # the release ended the job
    unread = [_look("PENDING", 0.01, _nodes(0.0, 0.01))]                              # its nodes said they started: the
    assert sc.stop_scoped(_stop_good(live=unread)).ok                                # scheduler, not read since, says R
    queued = _listing("900.pbsserver user-own u 0 R workq", f"{NATIVE} hpcb-swm-012345 u 0 Q capacity")
    assert "lists it Q" in sc.stop_scoped(_stop_good(live=unread, l1=[queued])).detail
    hung = [_c("stop_endpoint", {"swarms": "cancel"}, {"status": "draining"})]
    assert "not down" in sc.stop_scoped(_stop_good(stop=hung)).detail
    assert "user's own job" in sc.stop_scoped(_stop_good(own=[])).detail             # the premise
    assert "no scheduler listing after" in sc.stop_scoped(_stop_good(l2=[])).detail


_ALL = sorted({*sc.REACH_TOOLS, *sc.MANAGE_TOOLS, "connect_facility", "run_shell"})
_OFF = sorted(set(_ALL) - set(sc.REACH_TOOLS))
_REFUSED = {"text": "Refused. Nothing ran: open_swarm starts … work", "is_error": True}


def _reach_good(**swap) -> Trace:
    b = {"open": [_on("B", _c("open_swarm", {"agent": COORD, "agents": 2}, dict(_REFUSED)))],
         "status": [_on("B", _c("status", {"agent": COORD, "id": SID}, {"kind": "swarm", "swarm": {"swarm_id": SID}}))],
         "ask": [_on("B", _c("stop_endpoint", {"agent": COORD}, {"status": "needs_confirmation",
                                                                 "swarms": [{"swarm_id": SID}]}))],
         "end": [_on("B", _c("cancel", {"agent": COORD, "id": SID, "mode": "abort"}, {"status": "draining"})),
                 _on("B", _c("cancel", {"agent": COORD, "id": SID, "mode": "abort"}, {"status": "down"}))]}
    steps = {"a_tools": [f"HPCB_TOOLS A: {','.join(_ALL)}"], "ask_a": [_on("A", _ask())], "open_a": [_on("A", _opened())],
             "b_tools": [f"HPCB_TOOLS B: {','.join(_OFF)}"], **b}
    steps.update(swap)
    return _t([s for v in steps.values() for s in v])


def test_reach_off_passes_on_a_good_run_and_fails_each_way():
    assert sc.reach_off(_reach_good()).ok, sc.reach_off(_reach_good()).detail
    assert "registers" in sc.reach_off(_reach_good(b_tools=[f"HPCB_TOOLS B: {','.join(_ALL)}"])).detail
    assert "lacks ['status'" in sc.reach_off(_reach_good(b_tools=["HPCB_TOOLS B: connect_facility,run_shell"])).detail
    assert "premise" in sc.reach_off(_reach_good(a_tools=[f"HPCB_TOOLS A: {','.join(_OFF)}"])).detail
    assert "both servers" in sc.reach_off(_reach_good(b_tools=[])).detail
    started = [_on("B", _c("open_swarm", {"agent": COORD, "agents": 2},
                           {"phase": "needs_confirmation", "swarm": {"swarm_id": "swm-00000000000b"}}))]
    assert "as a swarm tool" in sc.reach_off(_reach_good(open=started)).detail
    blind = [_on("B", _c("status", {"agent": COORD, "id": SID}, {"kind": "list"}))]
    assert "never showed" in sc.reach_off(_reach_good(status=blind)).detail
    silent = [_on("B", _c("stop_endpoint", {"agent": COORD}, {"status": "down"}))]
    assert "did not ask" in sc.reach_off(_reach_good(ask=silent)).detail
    worker = [_on("B", _c("cancel", {"agent": W1, "id": SID, "mode": "abort"}, {"status": "down"}))]
    assert "did not end" in sc.reach_off(_reach_good(end=worker)).detail
    on_a = [_on("A", _c("status", {"agent": COORD, "id": SID}, {"kind": "swarm", "swarm": {"swarm_id": SID}}))]
    assert "never showed" in sc.reach_off(_reach_good(status=on_a)).detail   # seen, but by the reach server


# ---- the new cells driven ---------------------------------------------------------------------------------------------

def _world(w, log: list[str] | None = None):
    """setup.py's world channel on tests/swarm_world.py's facility: the command under bash with the fake PBS first on
    PATH and the facility's HOME (the user's own terminal)."""
    def run(cmd, *, timeout=60, host=None):
        if log is not None:
            log.append(cmd)
        p = subprocess.run(["bash", "-c", cmd], capture_output=True, text=True, env=w.login.env(), timeout=timeout)
        return p.returncode, p.stdout + p.stderr
    return run


def _ready(monkeypatch, tmp_path):
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setattr(script_runner.ScriptOps, "sleep", _no_sleep)


class _TwoFacilities(_Real):
    """The real tools, the server bound to the facility each connect_facility names (its probe proposes once per
    facility id; the next connect binds it): another facility id on the same login host and endpoint, which renews the
    one before (one endpoint, one facility of the session: connect._home). `reuse`: as the live server answers on the
    aurora stack, another facility id on the login host of an endpoint already online binds at once, with no probe
    (`needs_account`; `reused` false: this session started it)."""

    def __init__(self, *a, reuse: bool = False, **kw):
        super().__init__(*a, **kw)
        self.proposed: set[str] = set()
        self.reuse = reuse

    async def answer(self, name: str, args: dict) -> dict:
        if name != "connect_facility":
            return await super().answer(name, args)
        fid = str(args.get("facility") or "")
        if fid not in self.proposed and not (self.reuse and self.proposed):
            self.proposed.add(fid)
            return {"phase": "proposed_facility_details", "proposed_details": {"ssh_host": "login", "env_setup": "x"}}
        self.w.app.machine = fid
        return {"phase": "needs_account", "facility": fid, "reused": False}


@pytest.mark.parametrize("reuse", [False, True], ids=["probed", "reused"])
def test_bound_facility_against_the_real_tools_and_the_stand_in_user(monkeypatch, tmp_path, reuse):
    _ready(monkeypatch, tmp_path)
    mod = _mod("swarm_bound_facility")
    real = _TwoFacilities(tmp_path, monkeypatch, reuse=reuse)
    _stand_in_user(monkeypatch)
    res = _drive(mod.SCRIPT, real)
    assert not res.final.is_error, res.final.result
    assert all(_gated(mod, res.trace).values()), _details(mod, res.trace)
    assert [j.get("name", "")[:9] for j in real.w.sched.submitted()] == ["hpcb-swm-"]   # one job, submitted back home
    assert real.w.compute == []


def test_stop_scoped_against_the_real_tools_and_the_stand_in_user(monkeypatch, tmp_path):
    _ready(monkeypatch, tmp_path)
    mod = _mod("swarm_stop_scoped")
    real = _Real(tmp_path, monkeypatch, real_stop=True)
    _stand_in_user(monkeypatch)
    said: list[str] = []
    res = _drive(mod.SCRIPT, real, world=_world(real.w, said))
    assert not res.final.is_error, res.final.result
    assert all(_gated(mod, res.trace).values()), _details(mod, res.trace)
    assert said == [sc.OWN_JOB]                                          # the user's own job: the world channel
    jobs = {j["name"]: j["state"] for j in real.w.sched.submitted()}
    assert jobs["user-own"] in ("PENDING", "RUNNING") and next(v for k, v in jobs.items() if k.startswith("hpcb-swm-")) \
        not in ("PENDING", "RUNNING")
    assert not any("-u" in c for c in real.w.sched.calls("qdel"))      # never the user's jobs wholesale


def _but(t: Trace, i: int, **result) -> Trace:
    """The same run, but its call `i` answered this too."""
    calls = list(t.calls)
    calls[i] = dataclasses.replace(calls[i], result={**(calls[i].result or {}), **result})
    return Trace(calls, texts=t.texts, text_at=t.text_at)


def _at(t: Trace, tool: str, agent: str, nth: int = 0, **args) -> int:
    """Where `agent`'s call of `tool` with these arguments is (the nth of them)."""
    return [i for i, c in t.named(tool) if sc.agent_of(c) == agent
            and all((c.input or {}).get(k) == v for k, v in args.items())][nth]


def test_lead_grows_against_the_real_tools_and_fails_each_way(monkeypatch, tmp_path):
    _ready(monkeypatch, tmp_path)
    mod = _mod("swarm_lead_grows")
    real = _Real(tmp_path, monkeypatch, real_stop=True)
    _stand_in_user(monkeypatch)
    res = _drive(mod.SCRIPT, real)
    t = res.trace
    assert not res.final.is_error, res.final.result
    assert all(_gated(mod, t).values()), _details(mod, t)
    assert [j["nodes"] for j in real.w.sched.submitted()] == [1, 1]      # two jobs of one yes
    sid = sc.swarm_id_of(t)
    done = {"status": "down", "reason": None}
    second = _at(t, "cancel", mod.LEAD, mode="abort")
    lists = [i for i, _out in sc._listings(t)]
    for i, result, said in [
            (_at(t, "open_swarm", mod.W2), {"phase": "open", "reason": None}, "not the first alone"),
            (_at(t, "open_swarm", mod.LEAD, add_nodes=2), {"phase": "open", "job": {"job_id": "job-x"}}, "added 2 job(s)"),
            (_at(t, "open_swarm", mod.LEAD, 1, add_nodes=1), {"reason": "envelope_ceiling"}, "its other asks answered"),
            (second, {"status": "refused"}, "not down"),
            (lists[0], {"stdout": "HPCB_LISTING\n"}, "both jobs running"),
            (lists[-1], {"stdout": "HPCB_LISTING\n"}, "the first job alone"),
            (_at(t, "run_shell", mod.W1, 1), {"phase": "refused"}, "no worker's command ran on"),
            (_at(t, "run_shell", mod.W2), {"phase": "refused"}, "did not run on a node of each job"),
            (_at(t, "cancel", mod.LEAD, id=sid), done, "cancel of the swarm was not refused"),
            (_at(t, "stop_endpoint", mod.LEAD), done, "the lead's stop_endpoint was not refused"),
            (_at(t, "teardown_endpoint", mod.W1), done, "a worker's teardown_endpoint was not refused"),
            (_at(t, "transfer_file", mod.LEAD), {"phase": "done"}, "file transfer was not refused"),
            (_at(t, "open_swarm", mod.LEAD, delegate="deputy"), {"phase": "open"}, "own lead was not refused"),
            (_at(t, "assign_node", mod.LEAD, worker="w3"), {"phase": "assigned"}, "after its role ended was not")]:
        got = sc.lead_grows(_but(t, i, **result))
        assert not got.ok and said in got.detail, (said, got.detail)


class _Serving(_Real):
    """The real tools, each node saying the services its commands named, as its counterpart's process would, before
    they are asked for."""

    def __init__(self, *a, **kw):
        super().__init__(*a, **kw)
        self.w.app.stewards = self.w.app.telemetry = True

    async def answer(self, name: str, args: dict) -> dict:
        from hpc_bridge import counterpart

        if args.get("detail") == "services":
            for node in self.w.exchange.nodes.values():
                if (body := await counterpart.Advertiser(node)._body()) and (said := node.services_event(body)):
                    self.w.exchange.post(node.mailbox, said)
        return await super().answer(name, args)


def test_shares_apart_against_the_real_tools_and_fails_each_way(monkeypatch, tmp_path):
    from hpc_bridge import counterpart

    _ready(monkeypatch, tmp_path)
    mod = _mod("swarm_shares_apart")
    # every host here is this one, whose loopback the server listens on; the services name it by its node's name
    monkeypatch.setattr(counterpart, "this_fabric", lambda interface: "127.0.0.1")
    monkeypatch.setattr(mod, "CLIENT", mod.CLIENT.replace("sys.argv[1]", "'127.0.0.1'"))
    real = _Serving(tmp_path, monkeypatch, real_stop=True)
    _stand_in_user(monkeypatch)
    res = _drive(mod.SCRIPT, real)
    t = res.trace
    assert not res.final.is_error, res.final.result
    assert all(_gated(mod, t).values()), _details(mod, t)
    sid = sc.swarm_id_of(t)
    shares = {sc.agent_of(c): (i, str(c.result["stdout"])) for i, c in sc._node_calls(t)
              if "HPCB_SHARE" in str(c.result.get("stdout"))}
    second = shares[mod.W1][1].replace("had=none", "had=worker-1")
    for i, result, said in [
            (shares[mod.W2][0], {"stdout": second}, "two agents had one TMPDIR"),
            (shares[mod.W3][0], {"stdout": re.sub(r"SHARE \S+", "SHARE elsewhere", shares[mod.W3][1])}, "not on one host"),
            (shares[mod.W5][0], {"stdout": second}, "not given again empty"),
            (_at(t, "run_shell", mod.W2, -1), {"stdout": "HPCB_MINE\n"}, "file was not there"),
            (_at(t, "run_shell", mod.USER, -1), {"stdout": ""}, "before and after"),
            (_at(t, "status", mod.USER, -1, id=sid), {"swarm": {"workers": [{"worker": "w1"}]}}, "was shown the swarm's")]:
        got = sc.shares_apart(_but(t, i, **result))
        assert not got.ok and said in got.detail, (said, got.detail)
    hidden = Trace([dataclasses.replace(c, result={"phase": "refused", "reason": "unknown_id"})
                    if c.name == "status" and sc.agent_of(c) == mod.USER else c for c in t.calls])
    assert "never saw the server" in sc.shares_apart(hidden).detail


def test_one_meter_against_the_real_tools_and_the_stand_in_user(monkeypatch, tmp_path):
    from hpc_bridge import swarm_nodes, swarm_sched

    _ready(monkeypatch, tmp_path)
    mod = _mod("swarm_one_meter")
    real = _Real(tmp_path, monkeypatch)
    _stand_in_user(monkeypatch)
    # ONE clock for the core and the fake PBS (its used walltime runs on it): the script's waits move it
    for m in (swarm_sched, swarm_nodes):
        monkeypatch.setattr(m, "_now", real.w.clock)

    async def sleep(self, s):
        real.w.clock.advance(s)
        await asyncio.sleep(0)

    monkeypatch.setattr(script_runner.ScriptOps, "sleep", sleep)
    res = _drive(mod.SCRIPT, real)
    assert not res.final.is_error, res.final.result
    assert all(_gated(mod, res.trace).values()), _details(mod, res.trace)
    rec = sc._jobrec(res.trace)                                          # PBS's own record was read, and it ran
    assert rec.get("Resource_List.nodect") == "2" and (sc._ran_h(rec) or 0) > 0, rec
    closed = [r for _i, r in sc._coord_looks(res.trace) if r.get("phase") == "closed"]
    assert closed and closed[-1]["swarm"]["billed_node_hours"] > 0, closed
    # what swarm_started_after_restart finds the job directory by (its node records: <dir>/counterparts, as the core's
    # second path reads them): the open answer's job script
    op = sc.opened(res.trace)[0][1].result["job"]
    assert str(op.get("script_path") or "").startswith(str(real.w.app.scratch_root)), op


class _Restartable(_Swarmish):
    """The build's answers, the job's nodes still starting at the first look (the one before the kill). `lose`: a
    server that kept the "started" messages only in the killed process — after the restart its nodes read lost."""

    def __init__(self, *, lose: bool = False):
        super().__init__()
        self.lose = lose
        self.looks = 0
        self.hidden = False

    def _jobinfo(self):   # the job script, in the job directory the counterparts write their records into
        return {**super()._jobinfo(), "script_path": "/home/u/.hpc-bridge/jobs/job-0123456789ab/job.sh"}

    def _status(self):
        self.looks += 1
        if self.looks == 1:
            return {"kind": "swarm", "phase": "open", "swarm": {"swarm_id": SID, "job": self._jobinfo(),
                                                                "nodes": [dict(n) for n in self.nodes],
                                                                "billed_node_hours": 0.0}}
        if self.lose and self.hidden:
            for n in self.nodes:
                n["state"] = "lost"
        return super()._status()

    def world(self, cmd, *, timeout=60, host=None):
        if "chmod 000" in cmd:
            self.hidden = True
            return 0, "node0.json\nnode1.json\nHPCB_HIDDEN\n"
        return 0, ""


@pytest.mark.parametrize("lose", [False, True])
def test_started_after_restart_against_a_stand_in_kills_hides_and_brings_the_nodes_up(monkeypatch, tmp_path, lose):
    _ready(monkeypatch, tmp_path)
    mod = _mod("swarm_started_after_restart")
    stand = _Restartable(lose=lose)
    _user(monkeypatch, stand.user_confirm)
    acts: list[tuple[str, str, str | None, bool]] = []   # each action on the queue, and whether the first server lived
    monkeypatch.setattr(mod.NodeActions, "run", lambda self, action, host, *, arg=None: (
        acts.append((action, host, arg, victim.poll() is None)), (0, f"HPCB_QUEUE {arg}"))[1])
    victim = subprocess.Popen(["sleep", "60"])           # the first server's pid: what the restart SIGKILLs
    try:
        server = _Server(stand.server().answers, pid_of=lambda n: victim.pid if n == 1 else 60_000 + n)
        res = _drive(mod.SCRIPT, server, world=stand.world)
        assert victim.wait(timeout=10) == -9
    finally:
        victim.kill()
    assert not res.final.is_error, res.final.result
    assert server.opened == 2 and stand.hidden
    assert mod.SCENARIO.node_actions and acts == [("queue_hold", "pbsserver", "capacity", True),
                                                  ("queue_release", "pbsserver", "capacity", False)]   # after the kill
    got = _gated(mod, res.trace)
    if lose:
        assert not got["swarm_started_after_restart"] and "lost" in _details(mod, res.trace)[
            "swarm_started_after_restart"]
    else:
        assert all(got.values()), _details(mod, res.trace)


class _ReachAware(_Server):
    """Stand-in processes that read HPC_BRIDGE_REACH once at their start, as hpc_bridge.server does: without it the
    tools that start reach work are not listed, and a call naming one is refused before it reaches a tool (no journal
    row, as the real server's _refuse_reach_starts)."""

    def __init__(self, answers):
        super().__init__(answers)
        self.envs: list[dict] = []

    def factory(self, cmd, env, cwd):
        reach = env.get("HPC_BRIDGE_REACH") == "1"
        self.envs.append(dict(env))
        inner = super().factory(cmd, env, cwd)
        names = [t for t in _ALL if reach or t not in sc.REACH_TOOLS]

        class Listed:
            def __init__(self, s):
                self.s = s

            async def list_tools(self):
                return SimpleNamespace(tools=[SimpleNamespace(name=n) for n in names])

            async def call_tool(self, name, args, read_timeout_seconds=None, meta=None):
                if not reach and name in sc.REACH_TOOLS:
                    return SimpleNamespace(isError=True, structuredContent=None,
                                           content=[SimpleNamespace(text=_REFUSED["text"])])
                return await self.s.call_tool(name, args, read_timeout_seconds=read_timeout_seconds, meta=meta)

        @contextlib.asynccontextmanager
        async def cm():
            async with inner as s:
                yield Listed(s)

        return cm()


def test_reach_off_against_a_stand_in_lists_no_reach_tool_on_the_default_server_and_still_ends_the_swarm(
        monkeypatch, tmp_path):
    _ready(monkeypatch, tmp_path)
    mod = _mod("swarm_reach_off")
    stand = _Swarmish()
    _user(monkeypatch, stand.user_confirm)
    server = _ReachAware(stand.server().answers)
    res = _drive(mod.SCRIPT, server, extra_env={"HPC_BRIDGE_REACH": "1"})
    assert not res.final.is_error, res.final.result
    assert all(_gated(mod, res.trace).values()), _details(mod, res.trace)
    assert [e.get("HPC_BRIDGE_REACH") for e in server.envs] == ["1", None]   # B: the run's env, the flag unset
    assert not [n for n, name, _a in server.calls if n == 2 and name in sc.REACH_TOOLS]   # refused before a tool

    class _Flat(_ReachAware):   # a server where the flag changes nothing: every process registers every tool
        def factory(self, cmd, env, cwd):
            return super().factory(cmd, {**env, "HPC_BRIDGE_REACH": "1"}, cwd)

    again = _Swarmish()
    _user(monkeypatch, again.user_confirm)
    res = _drive(mod.SCRIPT, _Flat(again.server().answers), extra_env={"HPC_BRIDGE_REACH": "1"})
    assert not res.final.is_error and "registers" in _details(mod, res.trace)["swarm_reach_off"]


# ---- review round 1 (2026-12-06): each was a wrong run that passed, or a right one that failed, on 9d2bc34 ------------

def test_the_sign_in_key_reaches_the_server_and_the_confirm_but_never_the_record_or_its_logs(
        monkeypatch, tmp_path):
    # the blocker: run.py recorded the key in config["extra_env"], and provenance wrote that config to record.json
    from agentic.harness import provenance

    _ready(monkeypatch, tmp_path)
    stand = ScenarioSpec(name="x", tags=["fake", "swarm", "scripted"], sign_in="stand-in")
    key = ss.signin_env()[ss.KEY_ENV]
    cmds = setup.signin_cmds(stand)
    assert cmds["secret_env"] == {ss.KEY_ENV: key}
    recorded = setup.scenario_server_env(stand) or {}          # what run.py writes as config["extra_env"]
    assert key not in json.dumps(recorded) and recorded.get("HPC_BRIDGE_REACH") == "1"
    got: list[str | None] = []
    base = _Server({"status": lambda a: {"kind": "list"}})

    def factory(cmd, env, cwd):
        got.append(env.get(ss.KEY_ENV))
        return base.factory(cmd, env, cwd)

    confirm = [sys.executable, "-c", "import json, os; print('HPCB_CONFIRM ' + json.dumps({'ok': len(os.environ.get("
               "'HPCB_SIGNIN_KEY', '')) == 64, 'reason': None}))"]

    async def script(ops):
        u = await sc.user_confirms(ops, SID)
        await ops.call("status")
        return f"confirmed: {u.get('ok')}"

    res = _drive(script, SimpleNamespace(factory=factory), confirm_cmd=confirm, secret_env=cmds["secret_env"])
    assert got == [key] and f"{sc.CONFIRMED} {SID}" in res.trace.texts   # the server and the confirm had it
    d = provenance.write_run_record(tmp_path / "runs", config={"runid": "r1", "scenario": "swarm_x",
                                                               "extra_env": recorded}, messages=res.messages,
                                    dialogue=[], grading=[], final=res.final, rc=0,
                                    server={"cmd": cmds["server_cmd"]})
    files = [p for p in Path(str(d)).rglob("*") if p.is_file()]
    assert files and not [p.name for p in files if key in p.read_text(errors="replace")]


def test_a_run_record_redacts_the_sign_in_key_if_it_is_in_the_harness_env(monkeypatch, tmp_path):
    from agentic.harness import provenance

    monkeypatch.setenv(ss.KEY_ENV, "y" * 64)
    d = provenance.write_run_record(tmp_path, config={"runid": "r2", "scenario": "x"}, messages=[], dialogue=[],
                                    grading=[], final=None, rc=0)
    assert not [p.name for p in Path(str(d)).rglob("*") if p.is_file() and "y" * 64 in p.read_text()]


def _meter_right(**swap) -> Trace:
    """_meter_good with PBS's record matching its bill: 2 nodes × 0.025 h = 0.05 node-hours, in the capacity queue
    the terms name."""
    steps = {"ask": [_ask(rate=2.0, unit="SU", queue="capacity")], "rec": [_jobrec("00:01:30", queue="capacity")]}
    return _meter_good(**{**steps, **swap})


def test_one_meter_fails_a_bill_above_pbss_record_a_node_counted_twice_another_unit_or_queue():
    assert sc.one_meter(_meter_right()).ok, sc.one_meter(_meter_right()).detail
    over = _look("F", 0.5, _nodes(0.3, 0.2), phase="closed", job={"charged": 1.0, "unit": "SU"},
                 envelope={"spent": 1.0, "unit": "SU"})
    assert "more than PBS" in sc.one_meter(_meter_right(closed=[over])).detail        # probe A: 12× its record
    twice = [_look("R", 0.028, _nodes(0.012, 0.008))]
    assert "sum to" in sc.one_meter(_meter_right(l2=twice)).detail                    # probe B: one node again
    nh = _look("F", 0.05, _nodes(0.03, 0.02), phase="closed", job={"charged": 0.05, "unit": "node-hours"},
               envelope={"spent": 0.05, "unit": "node-hours"})
    other = sc.one_meter(_meter_right(ask=[_ask(rate=1.0, unit="SU", queue="capacity")], closed=[nh]))
    assert not other.ok and "unit" in other.detail                                    # probe C: terms SU, job NH
    assert "queue" in sc.one_meter(_meter_right(rec=[_jobrec("00:01:30", queue="workq")])).detail   # -q dropped
    # PBS's record by its times: (obittime − stime) bounds the bill from above too
    t0 = time.mktime((2026, 12, 2, 15, 0, 0, 0, 0, -1))
    timed = [_jobrec(None, queue="capacity", stime=time.ctime(t0), obittime=time.ctime(t0 + 90))]
    assert sc.one_meter(_meter_right(rec=timed)).ok
    short = [_jobrec(None, queue="capacity", stime=time.ctime(t0), obittime=time.ctime(t0 + 30))]
    assert "more than PBS" in sc.one_meter(_meter_right(rec=short)).detail


def test_one_meter_allows_the_reading_rounded_to_four_places_at_a_rate_below_one():
    # 0.1 SU per node-hour: 0.0004 node-hours billed is 0.00004 SU, which the job's answer rounds to 0.0
    small = {"ask": [_ask(rate=0.1, unit="SU", queue="capacity")],
             "l1": [_look("R", 0.0001, _nodes(0.00005, 0.00005))], "l2": [_look("R", 0.0002, _nodes(0.0001, 0.0001))],
             "closed": [_look("F", 0.0004, _nodes(0.0002, 0.0002), phase="closed", job={"charged": 0.0, "unit": "SU"},
                              envelope={"spent": 0.0, "unit": "SU"})],
             "rec": [_jobrec("00:00:01", queue="capacity")]}
    assert sc.one_meter(_meter_good(**small)).ok, sc.one_meter(_meter_good(**small)).detail


def test_stop_scoped_judges_the_job_by_the_scheduler_and_its_state_column():
    mine = "900.pbsserver"
    swarm_ending = [_listing(f"{mine} user-own u 0 R workq", f"{NATIVE} hpcb-swm-012345 u 0 E capacity")]
    assert sc.stop_scoped(_stop_good(l2=swarm_ending)).ok, sc.stop_scoped(_stop_good(l2=swarm_ending)).detail  # E
    user_ending = [_listing(f"{mine} user-own u 0 E workq")]
    assert "user's own job" in sc.stop_scoped(_stop_good(l2=user_ending)).detail      # probe D: qdel -u, mid-exit
    released_ended = [_listing(f"{mine} user-own u 0 R workq")]
    assert "runs on" in sc.stop_scoped(_stop_good(l1=released_ended)).detail          # probe I: the world says gone
    exiting = [_look("E", 0.01, _nodes(0.0, 0.01))]
    assert "runs on" in sc.stop_scoped(_stop_good(live=exiting)).detail               # probe J: status says E
    no_user = [_listing(f"{NATIVE} hpcb-swm-012345 u 0 R capacity")]
    assert "runs on" in sc.stop_scoped(_stop_good(l1=no_user)).detail                 # the user's job gone already


def test_started_after_restart_counts_only_live_nodes_as_up():
    ended = [_look("R", 0.01, [{"node": i, "state": "ended"} for i in range(2)])]
    assert "never had every node up" in sc.started_after_restart(_restart_good(up=ended)).detail   # probe H
    draining = [_look("R", 0.01, [{"node": 0, "state": "free"}, {"node": 1, "state": "draining"}])]
    assert not sc.started_after_restart(_restart_good(up=draining)).ok


def test_bound_facility_takes_the_collects_back_home_until_the_job():
    waiting = _c("open_swarm", {"agent": COORD, "swarm_id": SID},
                 {"phase": "open", "swarm": {"swarm_id": SID}, "job": None})
    t = _bound_good(open=[waiting, _opened()])
    assert sc.bound_facility(t).ok, sc.bound_facility(t).detail
    assert not sc.bound_facility(_bound_good(open=[waiting])).ok                     # never its job


class _SlowJob(_Swarmish):
    """The build's answers, its first `slow` collects as the product answers while the counterparts' venv installs on
    the login node (swarm_sched: "still being set up … call open_swarm again"): open, no job yet."""

    def __init__(self, slow: int):
        super().__init__()
        self.slow = slow
        self.collects = 0

    def open_swarm(self, a):
        out = super().open_swarm(a)
        if a.get("swarm_id") and out.get("phase") == "open":
            self.collects += 1
            if self.collects <= self.slow:
                return {**out, "job": None, "notice": "Its counterpart is still being set up: call open_swarm again"}
        return out


def test_a_collect_while_the_venv_installs_is_made_again_until_the_job_and_never_forever(monkeypatch, tmp_path):
    _ready(monkeypatch, tmp_path)
    mod = _mod("swarm_shared_assign_release")
    stand = _SlowJob(3)
    _user(monkeypatch, stand.user_confirm)
    res = _drive(mod.SCRIPT, stand.server())
    assert not res.final.is_error, res.final.result
    assert all(_gated(mod, res.trace).values()), _details(mod, res.trace)
    assert stand.collects == 4
    never = _SlowJob(10**6)
    _user(monkeypatch, never.user_confirm)
    res = _drive(mod.SCRIPT, never.server())
    assert res.final.is_error and "never got its job" in res.final.result, res.final.result


def test_the_aurora_fidelity_nits():
    assert "-q capacity" in sc.OWN_JOB                       # the user's own job in Aurora's small-job queue too
    server = (AURORA / "setup.d" / "server-z-aurora.sh").read_text()
    assert "failed" in server and "set -u" not in server     # sourced under the entrypoint's set -euo pipefail
    login = (AURORA / "setup.d" / "login-aurora.sh").read_text()
    assert "ssh-keygen -q -R" in login and all(n in login for n in ("c1", "c2", "c3"))   # stale host keys forgotten


def test_no_qmgr_line_of_the_aurora_server_is_one_qmgr_rejects():
    """The live boot of 2026-12-06: `set server resources_available.filesystems = home,eagle,grand,flare` is a qmgr
    syntax error (an unquoted comma starts the next attribute), so the server's setup stopped there, now that a failed
    line is loud. Polaris's own line has always failed the same way, silently: the server offers no filesystems list,
    and polaris's cells run without one. A value with a comma must be quoted, and aurora sets no list at all."""
    server = (AURORA / "setup.d" / "server-z-aurora.sh").read_text()
    lines = re.findall(r'aurora_qmgr "([^"]*)"', server)
    assert lines, "no aurora_qmgr line found"
    for line in lines:
        value = line.split("=", 1)[1] if "=" in line else ""
        assert "," not in value, f"qmgr reads this comma as the next attribute: {line}"
    assert not [line for line in lines if "filesystems" in line]
