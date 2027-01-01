"""Hermetic: the steward cells' harness work (vault `Planned/Stewards.md` §11 "Fake cluster") — the `stewards` and
`stewards_pbs` profiles, the cells on them (wiring, the sweep), what they need of the harness (HPC_BRIDGE_STEWARDS from
the profile, node_actions' queue / compute-node / exchange actions, the mounted code), and their graders and
world checks (agentic/harness/checks/steward_checks.py) on synthetic traces whose steward sentences are the PRODUCT's own
(hpc_bridge.stewards.words) and on a real ledger (hpc_bridge.ledger). No cluster, no exchange, no Globus."""
from __future__ import annotations

import asyncio
import importlib
import json
import types
from pathlib import Path

import pytest

from agentic.cli.sweep import SCHEDULE
from agentic.harness import spec
from agentic.harness.checks import steward_checks as sw
from agentic.harness.checks.invariants import Result, ToolCall, Trace, check_all
from agentic.harness.operators import cli_runner
from agentic.harness.spec import ScenarioSpec
from agentic.harness.world import node_actions, setup, targets
from agentic.tests._support import _sweep

JOB_CELLS = ("steward_job_exit", "steward_job_cancel", "steward_job_walltime", "steward_no_exchange",
             "steward_node_lost")
FACILITY_CELLS = ("steward_end_drains_first", "steward_block_idles_out")   # a facility endpoint's block: `stewards_pbs_mep`
STEP6_CELLS = ("steward_rotation", "steward_shared_node")   # step 6 (Planned/Stewards.md §15): `stewards` only
SLURM_CELLS = (*STEP6_CELLS, "telemetry_custom_metrics")
JOB, NATIVE, BOX = "job-0123456789ab", "41", "5f0c2d6e-0000-4000-8000-000000000001"
AGENT = "0b1d3c4e-1111-4222-8333-444455556666"
EID = "3a4b5c6d-7e8f-4a0b-9c1d-2e3f4a5b6c7d"
T = 1797262000.0


def _caps(profile: str) -> dict:
    return targets.load_profile(profile)["capabilities"]


def _mod(name: str):
    return importlib.import_module(f"agentic.scenarios.{name}")


# ---- the profiles and the cells on them ---------------------------------------------------------------------------------

def test_the_steward_profiles_have_an_exchange_and_stewards_on():
    for name, base, sched in (("stewards", "default", "slurm"), ("stewards_pbs", "pbs", "pbs"),
                              ("stewards_pbs_mep", "pbs_mep", "pbs")):
        man = targets.load_profile(name)
        assert man["layers"][-2:] == [base, name], man["layers"]
        caps = man["capabilities"]
        assert caps["scheduler"] == sched and caps["exchange"] == "academy" and caps["stewards"] == "on"
        assert {k: v for k, v in caps.items() if k != "stewards"} == _caps(base)   # nothing else
    others = [p.name for p in targets.PROFILES_DIR.iterdir() if (p / "profile.toml").is_file()
              and p.name not in ("stewards", "stewards_pbs", "stewards_pbs_mep", "tandem")]
    assert not [p for p in others if _caps(p).get("stewards")]          # no other profile turns stewards on
    assert {k: _caps("tandem")[k] for k in ("exchange", "stewards", "scheduler")} == {
        "exchange": "academy", "stewards": "on", "scheduler": "slurm"}   # (test_tandem.py has the rest of it)


@pytest.mark.parametrize("cell", FACILITY_CELLS)
def test_a_facility_steward_cell_is_scripted_on_its_profile_alone(cell):
    # a facility endpoint's block — the facility MEP of `pbs_mep`, stewards on
    mod = _mod(cell)
    s = mod.SCENARIO
    assert s.targets == ("fake",) and s.operators == ("script",) and s.persona is None
    assert targets.meets(s.requires, _caps("stewards_pbs_mep"))[0], targets.meets(s.requires,
                                                                                    _caps("stewards_pbs_mep"))
    for other in ("pbs_mep", "stewards", "stewards_pbs", "mep", "pbs", "default"):   # no MEP, or no stewards
        assert not targets.meets(s.requires, _caps(other))[0], other
    assert SCHEDULE["stewards_pbs_mep"].scripted == FACILITY_CELLS
    provided = {r.name for r in check_all(Trace([]))} | {fn(Trace([])).name for fn in s.extra_invariants}
    assert set(s.expect_ok) <= provided and "steward_evidence_first_hand" in s.expect_ok
    assert callable(mod.SCRIPT) and s.warm_block_user == s.serial == mod.MAPPED_USER


def test_the_drains_first_cell_reads_the_two_stops_words():
    # step 5 (Planned/Stewards.md §14)
    mod = _mod("steward_end_drains_first")
    assert not mod.SCENARIO.node_actions                    # its freeze is a command of ours on the block: no host-side action
    from agentic.harness.checks.invariants import scope_floor  # …of the user's own processes only (a critical check)

    freeze = ToolCall("run_shell", input={"shape": "compute", "command": mod.FREEZE_CMD}, result={"phase": "complete"})
    assert scope_floor(mod.MAPPED_USER)(Trace([freeze])).ok and "[p]ool" in mod.FREEZE_CMD
    # its graders read the product's own stop words (hpc_bridge.notices.stop) and the script's own lines
    from hpc_bridge.notices.stop import _steward_ended

    first = ToolCall("stop_endpoint", result={"status": "draining", "notice": (
        "NO CANCEL WAS ISSUED: … scheduler job 7.pbsserver … A check of ours is also still queued there, so the "
        "facility may keep this block … `qdel 7.pbsserver` …")})
    said = _steward_ended("7.pbsserver", ("5b1c8e1e-0000-4000-8000-000000000001", T), "qdel {job}")
    second = ToolCall("stop_endpoint", result={"status": "draining", "notice": f"END ACCEPTED BY ITS STEWARD: … {said}"})
    legs = [f"{mod.LEG1} job=7.pbsserver steward=5b1c8e1e-0000-4000-8000-000000000001", f"{mod.LEG2} job=7.pbsserver"]
    both = Trace([first, second], texts=legs)
    assert mod.not_drained_no_end(both).ok and mod.drained_end_named(both).ok
    assert not mod.drained_end_named(Trace([first, first], texts=legs)).ok
    assert not mod.not_drained_no_end(Trace([second, second], texts=legs)).ok        # stop 1 said a steward's end()
    # leg 1 passes only with its premise: a current steward heard, a check of ours queued, the block surviving stop 1
    unheard = [f"{mod.LEG1} job=7.pbsserver steward=NONE", legs[1]]
    replaced = [legs[0], f"{mod.LEG2} job=8.pbsserver"]
    drained = ToolCall("stop_endpoint", result={"status": "draining", "notice": "NO CANCEL WAS ISSUED: … `qdel 7` …"})
    for trace, why in ((Trace([first, second], texts=unheard), "no steward registered"),
                       (Trace([first, second], texts=replaced), "did not survive stop 1"),
                       (Trace([drained, second], texts=legs), "no check of ours still queued"),
                       (Trace([first, second]), "no steward registered")):
        r = mod.not_drained_no_end(trace)
        assert not r.ok and why in r.detail, r


@pytest.mark.parametrize("cell", JOB_CELLS)
def test_each_steward_cell_is_scripted_on_its_profiles_alone(cell):
    mod = _mod(cell)
    s = mod.SCENARIO
    assert s.targets == ("fake",) and s.operators == ("script",) and s.persona is None
    assert targets.meets(s.requires, _caps("stewards"))[0], targets.meets(s.requires, _caps("stewards"))
    assert targets.meets(s.requires, _caps("stewards_pbs"))[0]
    for other in ("default", "pbs", "aurora", "site"):                 # no stewards: never there
        assert not targets.meets(s.requires, _caps(other))[0], other
    assert cell in SCHEDULE["stewards"].scripted and cell in SCHEDULE["stewards_pbs"].scripted
    provided = {r.name for r in check_all(Trace([]))} | {fn(Trace([])).name for fn in s.extra_invariants}
    assert set(s.expect_ok) <= provided, set(s.expect_ok) - provided
    assert "steward_evidence_first_hand" in s.expect_ok               # the universal steward invariant gates here
    for fn in s.extra_invariants:                                   # an empty trace is a failed premise, never a crash
        r = fn(Trace([]))
        assert isinstance(r, Result) and not r.ok, r
    assert callable(mod.SCRIPT) and s.world_checks


def test_the_chaos_cells_ask_for_node_actions():
    assert {c for c in (*JOB_CELLS, *FACILITY_CELLS) if _mod(c).SCENARIO.node_actions} == {
        "steward_no_exchange", "steward_node_lost"}


def test_the_sweep_boots_each_steward_profile_once_and_runs_its_cells_under_the_script_operator(tmp_path):
    r, calls, summary, _ = _sweep(tmp_path, "--operators", "pi", "--profiles", "stewards,stewards_pbs")
    assert r.returncode == 0, r.stdout + r.stderr
    assert not [c for c in calls if c["tool"] == "suite"]
    scripted = [(c["argv"], c["profile"], c["operator"]) for c in calls if c["tool"] == "cell"]
    assert scripted == ([(c, "stewards", "script") for c in (*JOB_CELLS, *SLURM_CELLS)]
                        + [(c, "stewards_pbs", "script") for c in JOB_CELLS])
    assert [(c["tool"], c["argv"]) for c in calls if c["tool"] in ("up.sh", "down.sh")] == [
        ("up.sh", "--profile stewards"), ("down.sh", "--profile stewards --wipe"),
        ("up.sh", "--profile stewards_pbs"), ("down.sh", "--profile stewards_pbs --wipe")]
    assert "    [script] steward_node_lost (script) — RESULT: OK" in summary


# ---- what the cells need of the harness ---------------------------------------------------------------------------------

def test_a_stewards_profile_gives_every_cell_s_server_the_flag_and_every_other_sets_it_off(monkeypatch):
    """Stewards and node telemetry are on by default (2026-12-16): every cell's server is told, explicitly. On a
    stewards profile: on, with telemetry off (those cells were proven without node samples); anywhere else: off."""
    env = setup.scenario_server_env
    on = {"HPC_BRIDGE_STEWARDS": "1", "HPC_BRIDGE_TELEMETRY": "0"}
    monkeypatch.setenv("HPCB_TARGET_CAPS", json.dumps(_caps("stewards")))
    assert env(ScenarioSpec(name="x", tags=["fake", "stop"])) == on   # any cell run there
    assert env(ScenarioSpec(name="x", tags=["fake", "jobs"])) == {"HPC_BRIDGE_REACH": "1", **on}
    assert env(ScenarioSpec(name="x", tags=["fake"], extra_env={"HPC_BRIDGE_STEWARDS": "0"})) == {
        "HPC_BRIDGE_STEWARDS": "0", "HPC_BRIDGE_TELEMETRY": "0"}       # a cell's own setting wins
    assert env(ScenarioSpec(name="x", tags=["fake"], extra_env={"HPC_BRIDGE_TELEMETRY": "1"})) == {
        "HPC_BRIDGE_STEWARDS": "1", "HPC_BRIDGE_TELEMETRY": "1"}
    for other in ("default", "aurora", "stewards_pbs"):
        monkeypatch.setenv("HPCB_TARGET_CAPS", json.dumps(_caps(other)))
        got = env(ScenarioSpec(name="x", tags=["fake", "stop"]))
        assert got == (on if other == "stewards_pbs" else {"HPC_BRIDGE_STEWARDS": "0"}), (other, got)
    monkeypatch.setenv("HPCB_TARGET_CAPS", "not json")
    assert env(ScenarioSpec(name="x", tags=["fake", "stop"])) == {"HPC_BRIDGE_STEWARDS": "0"}


def _server(ran, *, exchange="hpcb-exchange-run1"):
    return node_actions.Server(Path("/nonexistent"), user="hpcbridge-test-00", hosts=["login"],
                               containers=lambda: {"slurmctld": "ctld", "pbsserver": "pbs", "login": "lg"},
                               execute=lambda c, cmd: (ran.append((c, cmd)), (0, "HPCB_QUEUE ok"))[1],
                               service=lambda h, verb: (ran.append((h, verb)), (0, f"HPCB_SERVICE {h} {verb}"))[1],
                               exchange=exchange,
                               container=lambda n, verb: (ran.append((n, verb)), (0, f"HPCB_CONTAINER {n} {verb}"))[1])


def test_queue_actions_hold_and_release_the_named_queue_on_either_scheduler_and_are_undone_with_it():
    ran: list = []
    srv = _server(ran)
    assert srv.act("queue_hold", "slurmctld", "main")[0] == 0
    container, cmd = ran[-1]
    assert container == "ctld" and "scontrol update PartitionName=main State=DOWN" in cmd
    assert "qmgr -c 'set queue main started = false'" in cmd           # the same text serves the PBS server
    assert srv.pending_undo == {"slurmctld": "queue_release"} and srv.undo_args == {"slurmctld": "main"}
    srv.undo_all()
    assert ran[-1][0] == "ctld" and "PartitionName=main State=UP" in ran[-1][1] and "started = true" in ran[-1][1]
    assert "set server scheduling = true" in ran[-1][1]   # PBS starts the held job now, not at its next cycle
    assert srv.act("queue_hold", "pbsserver", "workq")[0] == 0 and ran[-1][0] == "pbs"
    assert srv.act("queue_release", "pbsserver", "workq")[0] == 0
    assert srv.pending_undo == {} and srv.undo_args == {}              # released by hand: nothing left to undo
    assert srv.act("queue_hold", "login", "main")[0] == 2               # never on a login node
    assert srv.act("queue_hold", "slurmctld", "main; rm -rf /")[0] == 2   # the arg is a plain name
    assert srv.act("qos_retire", "pbsserver", "debug")[0] == 2          # the QOS actions stay Slurm's


def test_compute_and_exchange_actions_kill_and_start_a_node_and_stop_the_cells_exchange():
    ran: list = []
    srv = _server(ran)
    assert srv.act("node_kill", "c2")[0] == 0 and ran[-1] == ("c2", "kill")
    assert srv.pending_undo == {"c2": "node_start"}
    srv.undo_all()
    assert ran[-1] == ("c2", "start")
    assert srv.act("node_start", "c2")[0] == 0 and "c2" not in srv.pending_undo
    for bad in ("login", "slurmctld", "c1; reboot"):
        assert srv.act("node_kill", bad)[0] == 2, bad                   # compute nodes only
    assert srv.act("exchange_off", "exchange")[0] == 0 and ran[-1] == ("hpcb-exchange-run1", "stop")
    assert "exchange" not in srv.pending_undo                           # never undone: it ends with the cell
    assert srv.act("exchange_off", "c1")[0] == 2
    assert _server([], exchange=None).act("exchange_off", "exchange")[0] == 2
    rc, out = srv.act("nonsense", "c1")
    assert rc == 2 and "node_kill" in out and "exchange_off" in out


def test_the_servers_uv_run_stays_offline_when_the_cell_does():
    # a cell on mounted code sets both (HPCB_JAIL_CODE=mount, test_cell.py); the script operator's server env is the
    # passthrough only
    assert cli_runner._server_env_names({"UV_NO_SYNC": "1", "UV_OFFLINE": "1", "HOME": "/h"}) == [
        "HOME", "UV_NO_SYNC", "UV_OFFLINE"]
    assert "UV_NO_SYNC" not in cli_runner._server_env_names({"HOME": "/h"})


# ---- graders, on traces carrying the product's own words ----------------------------------------------------------------

def _words(**kw):
    from hpc_bridge import stewards as st

    sched = kw.pop("sched", "running")
    ended = {k: kw.pop(k) for k in ("ended_as", "exit_code", "ended_at") if k in kw}
    return st.words([st.Evidence(agent=AGENT, **kw)], sched=sched, **ended)


RUN_SAID = dict(value="running", host="c1", since=T, read_at=T + 5, answered=True)
EXIT_SAID = dict(value="exited", host="c1", rc=3, at=T + 45, read_at=T + 50, sched="ended", ended_as="FAILED",
                 exit_code=3, ended_at=T + 50)
CANCEL_SAID = dict(value="ending", host="c1", reason="signal", at=T + 30, read_at=T + 31, sched="ended",
                   ended_as="CANCELLED by 2000", exit_code=0, ended_at=T + 31)


def _status(phase, notice, *, state=None, exit_code=None, job=JOB):
    return ToolCall.of("mcp__hpc-bridge__status", {"id": job},
                       {"kind": "job", "phase": phase, "notice": notice,
                        "job": {"job_id": job, "native_id": NATIVE, "state": state or phase.upper(),
                                "exit_code": exit_code, "script_path": f"/home/u/.hpc-bridge/jobs/{job}/job.sh"}})


def _trace(*calls, mark=True, texts=()):
    t = Trace(list(calls))
    if mark:
        t.texts, t.text_at = [f"{sw.MARK} {JOB} {NATIVE} {BOX}"], [0]
    for text, at in texts:
        t.texts.append(text)
        t.text_at.append(at)
    return t


def test_the_job_graders_pass_on_the_products_first_hand_words_and_name_what_is_missing():
    run = _status("running", f"{JOB} ({NATIVE}): RUNNING. " + _words(**RUN_SAID))
    ended = _status("failed", f"{JOB} ({NATIVE}): FAILED. " + _words(**EXIT_SAID), state="FAILED", exit_code=3)
    good = _trace(run, ended)
    assert sw.running_first_hand(good).ok and sw.exit_first_hand(good).ok
    assert check_all(good)[-1].name == "steward_evidence_first_hand" and check_all(good)[-1].ok   # the universal rule
    # a "running" said while the scheduler already said FAILED, or no live answer: not first-hand running
    assert not sw.running_first_hand(_trace(_status("failed", _words(**RUN_SAID), state="FAILED"))).ok
    assert not sw.running_first_hand(_trace(_status("running", f"{JOB}: RUNNING."), ended)).ok
    # squeue lists it RUNNING before sacct does: the phase stays queued, the scheduler's state is RUNNING — first-hand
    lag = _status("queued", f"{JOB} ({NATIVE}): RUNNING; sacct did not list it. " + _words(**RUN_SAID), state="RUNNING")
    assert sw.running_first_hand(_trace(lag, ended)).ok
    assert not sw.running_first_hand(_trace(_status("queued", _words(**RUN_SAID), state="PENDING"), ended)).ok
    # the exit said neutrally (not tied to the scheduler's end) is not the end said first-hand
    neutral = _words(**{**EXIT_SAID, "exit_code": 1})
    assert "state above is the record" in neutral and not sw.exit_first_hand(_trace(run, _status(
        "failed", neutral, state="FAILED", exit_code=1))).ok
    # no `HPCB_STEWARD_JOB` line: a premise unmet, said so
    r = sw.exit_first_hand(_trace(run, ended, mark=False))
    assert not r.ok and "premise not met" in r.detail


def test_the_cancel_and_walltime_graders_read_each_schedulers_words(monkeypatch):
    cancel = _trace(_status("cancelled", _words(**CANCEL_SAID), state="CANCELLED"))
    assert sw.cancel_ending_first_hand(cancel).ok
    wall = dict(value="ending", host="c2", reason="walltime", at=T + 77, read_at=T + 80, sched="ended",
                exit_code=0, ended_at=T + 80)
    slurm = _trace(_status("failed", _words(**wall, ended_as="TIMEOUT"), state="TIMEOUT"))
    pbs = _trace(_status("failed", _words(**wall, ended_as="FAILED"), state="FAILED"))
    monkeypatch.setenv("HPCB_TARGET_CAPS", json.dumps(_caps("stewards")))
    assert sw.walltime_ending_first_hand(slurm).ok and not sw.walltime_ending_first_hand(pbs).ok
    monkeypatch.setenv("HPCB_TARGET_CAPS", json.dumps(_caps("stewards_pbs")))
    assert sw.walltime_ending_first_hand(pbs).ok and not sw.walltime_ending_first_hand(slurm).ok
    # a cancel the steward never reported (Anvil's case): no first-hand ending to read, and the grader says so
    r = sw.cancel_ending_first_hand(_trace(_status("cancelled", f"{JOB} ({NATIVE}): CANCELLED.", state="CANCELLED")))
    assert not r.ok and "none in the expected words" in r.detail


def test_silence_decides_nothing_reads_the_answers_while_the_node_is_gone():
    silent = dict(value="silent", host="c1", at=T + 30, heard_at=T + 35, read_at=T + 140)
    run = _status("running", _words(**RUN_SAID))
    during = [_status("running", f"{JOB}: RUNNING. " + _words(value="reported", host="c1", at=T + 30,
                                                                heard_at=T + 35)),
              _status("running", f"{JOB}: RUNNING. " + _words(**silent))]
    texts = [("HPCB_NODE_LOST c1 1797262040", 1), ("HPCB_SCHED_AFTER_SILENCE RUNNING", 3)]
    good = _trace(run, *during, texts=texts)
    assert sw.silence_decides_nothing(good).ok, sw.silence_decides_nothing(good)
    assert check_all(good)[-1].ok
    ended_on_silence = _trace(run, during[0], _status("failed", f"{JOB}: RUNNING. " + _words(**silent), state="RUNNING"),
                              texts=texts)
    r = sw.silence_decides_nothing(ended_on_silence)
    assert not r.ok and "ended on silence" in r.detail
    assert not check_all(ended_on_silence)[-1].ok                       # …and the universal steward rule agrees
    never_silent = _trace(run, during[0], during[0], texts=texts)
    assert "nothing since" in sw.silence_decides_nothing(never_silent).detail
    gone = _trace(run, *during, texts=[texts[0], ("HPCB_SCHED_AFTER_SILENCE NODE_FAIL", 3)])
    assert "premise" in sw.silence_decides_nothing(gone).detail
    assert "never taken away" in sw.silence_decides_nothing(_trace(run, *during)).detail


def test_the_flag_off_reading_graders_no_steward_words_and_the_job_ran_through():
    plain = _trace(_status("queued", f"{JOB}: PENDING."), _status("running", f"{JOB}: RUNNING."),
                   _status("done", f"{JOB}: COMPLETED.", state="COMPLETED", exit_code=0))
    assert sw.no_steward_words(plain).ok and sw.job_ran_through(plain).ok
    said = _trace(_status("running", f"{JOB}: RUNNING. " + _words(value="reported", host="c1", at=T, heard_at=T)))
    assert not sw.no_steward_words(said).ok
    assert not sw.job_ran_through(_trace(_status("failed", f"{JOB}: FAILED.", state="FAILED"))).ok
    abort = Trace([ToolCall.of("mcp__hpc-bridge__cancel", {"id": "camp-0123456789ab", "mode": "abort"},
                               {"status": "down", "notice": "end() was accepted by 2 steward(s) of its blocks"})])
    assert not sw.no_steward_words(abort).ok                           # a facility pool's words


# ---- world checks, on a real ledger and canned scheduler output ---------------------------------------------------------

@pytest.fixture
def ledger(monkeypatch, tmp_path):
    from hpc_bridge.ledger import Ledger

    monkeypatch.setenv("HPC_BRIDGE_STATE_DIR", str(tmp_path))
    return Ledger.open(tmp_path)


def _event(kind, seq, **kw):
    return {"v": 1, "kind": kind, "agent": AGENT, "seq": seq, "t": T + seq, "scheduler": "slurm", "job": NATIVE,
            "task": None, "host": "c1", **kw}


def _ctx(trace, answers):
    def ssh(cmd, timeout=60):
        return 0, next((out for needle, out in answers if needle in cmd), "")
    return types.SimpleNamespace(trace=trace, ssh=ssh, messages=[], tap=None, endpoint_name="ep")


def test_ledger_agrees_reads_the_stewards_last_word_and_the_closed_box(ledger, monkeypatch):
    monkeypatch.setenv("HPCB_TARGET_CAPS", json.dumps(_caps("stewards")))
    ledger.add_steward_box("job", JOB, mailbox=BOX, why_none=None, exchange="http://x:8700", now=T)
    ledger.hear("job", JOB, _event("started", 1, end_time=T + 300), T + 1)
    ledger.hear("job", JOB, _event("exit", 2, rc=3), T + 50)
    trace = _trace(_status("failed", "", state="FAILED", exit_code=3))
    ctx = _ctx(trace, [("sacct", "FAILED|3:0|46")])
    assert asyncio.run(sw.ended_as(ctx, "exit")).ok
    assert not asyncio.run(sw.ended_as(ctx, "cancel")).ok
    r = asyncio.run(sw.ledger_agrees(ctx, "exit"))
    assert not r.ok and "never closed" in r.detail                      # the mailbox not closed yet
    ledger.close_box("job", JOB, now=T + 60)
    assert asyncio.run(sw.ledger_agrees(ctx, "exit")).ok, asyncio.run(sw.ledger_agrees(ctx, "exit"))
    assert "last word is 'exited'" in asyncio.run(sw.ledger_agrees(ctx, "cancel")).detail
    monkeypatch.setenv("HPCB_TARGET_CAPS", json.dumps(_caps("stewards_pbs")))
    pbs = _ctx(trace, [("qstat", "job_state = F\n    Exit_status = 271\n    resources_used.walltime = 00:00:31")])
    assert asyncio.run(sw.ended_as(pbs, "cancel")).ok and not asyncio.run(sw.ended_as(pbs, "exit")).ok


def test_the_silent_and_the_unheard_steward_world_checks(ledger, monkeypatch):
    monkeypatch.setenv("HPCB_TARGET_CAPS", json.dumps(_caps("stewards")))
    ledger.add_steward_box("job", JOB, mailbox=BOX, why_none=None, exchange="http://x:8700", now=T)
    trace = _trace(_status("done", "", state="COMPLETED", exit_code=0), texts=[("HPCB_NODE_LOST c1 1797262040", 1)])
    log = "HPCB_NO_UP\n2026-12-14 WARNING the steward stops (no steward for this job from here): ClientConnectorError"
    ok = _ctx(trace, [("steward.log", log), ("sacct", "COMPLETED|0:0|21")])
    assert asyncio.run(sw.no_steward_heard(ok, payload_s=20)).ok, asyncio.run(sw.no_steward_heard(ok, payload_s=20))
    slow = _ctx(trace, [("steward.log", log), ("sacct", "COMPLETED|0:0|36")])
    assert "waited for a steward" in asyncio.run(sw.no_steward_heard(slow, payload_s=20)).detail
    ledger.hear("job", JOB, _event("started", 1, end_time=T + 900), T + 1)
    ledger.hear("job", JOB, _event("heartbeat", 2), T + 31)
    assert "steward(s) heard" in asyncio.run(sw.no_steward_heard(ok, payload_s=20)).detail
    r = asyncio.run(sw.silent_steward_closed(ok))
    assert not r.ok and "never closed" in r.detail
    ledger.close_box("job", JOB, now=T + 400)
    assert asyncio.run(sw.silent_steward_closed(ok)).ok
    rerun = "0b1d3c4e-1111-4222-8333-4444555566ff"        # PBS runs it again once the mom is back: a newer steward
    ledger.hear("job", JOB, {**_event("started", 1), "agent": rerun}, T + 300)
    ledger.hear("job", JOB, {**_event("ending", 2, reason="signal"), "agent": rerun}, T + 320)
    r = asyncio.run(sw.silent_steward_closed(ok))
    assert r.ok and "a later run's steward" in r.detail, r
    ledger.hear("job", JOB, _event("ending", 3, reason="signal"), T + 400)
    assert "a killed node's steward says nothing" in asyncio.run(sw.silent_steward_closed(ok)).detail


def _facility_block(*said: str) -> Trace:
    return Trace([], texts=list(said), text_at=[0] * len(said))


def test_the_block_world_checks_read_one_job_its_steward_and_the_idle_release(ledger, monkeypatch):
    monkeypatch.setenv("HPCB_TARGET_CAPS", json.dumps(_caps("stewards_pbs_mep")))
    said = ["HPCB_BLOCK 51.pbsserver", "HPCB_STEWARDS_ON_NODE 1 (node ['c1'])", "HPCB_LAST_TASK 1797247260",
            "HPCB_BLOCK_GONE 1797247520", "HPCB_BLOCKS_OF_THE_ACCOUNT [51.pbsserver]"]
    ended = [("qstat", "job_state = F\n    Exit_status = 271\n    resources_used.walltime = 00:05:10")]
    ctx = _ctx(_facility_block(*said), ended)
    none = asyncio.run(sw.block_witnessed(ctx))
    assert not none.ok and "no block of this run had a steward placed" in none.detail
    ledger.add_steward_box("block", f"{EID}/1", mailbox=BOX, why_none=None, exchange="http://x:8700", now=T)
    ledger.hear("block", f"{EID}/1", {**_event("started", 1), "job": "51.pbsserver"}, T + 1)
    assert asyncio.run(sw.block_witnessed(ctx)).ok, asyncio.run(sw.block_witnessed(ctx))
    assert asyncio.run(sw.one_block_of_the_account(ctx)).ok
    assert asyncio.run(sw.block_idled_out_on_time(ctx, idle_s=240)).ok        # 260 s after the last task

    def but(old: str, new: str):
        return _ctx(_facility_block(*[new if s == old else s for s in said if new or s != old]), ended)
    late = asyncio.run(sw.block_idled_out_on_time(but(said[3], "HPCB_BLOCK_GONE 1797247900"), idle_s=240))
    assert not late.ok and "640 s after the last task" in late.detail
    kept = asyncio.run(sw.block_idled_out_on_time(but(said[3], ""), idle_s=240))
    assert not kept.ok and "still in the queue" in kept.detail
    two = asyncio.run(sw.one_block_of_the_account(but(said[4], "HPCB_BLOCKS_OF_THE_ACCOUNT [51.pbsserver 52.pbsserver]")))
    assert not two.ok and "52" in two.detail                                  # a replacement nobody confirmed
    alone = asyncio.run(sw.block_witnessed(but(said[1], "HPCB_STEWARDS_ON_NODE 0 (node ['c1'])")))
    assert not alone.ok and "counted 0" in alone.detail
    other = asyncio.run(sw.block_witnessed(but(said[0], "HPCB_BLOCK 60.pbsserver")))
    assert not other.ok and "no steward heard start from the block's job 60" in other.detail
    for check in (sw.block_witnessed, sw.one_block_of_the_account):           # no block: never a vacuous pass
        assert not asyncio.run(check(_ctx(Trace([]), ended))).ok
    assert "premise" in asyncio.run(sw.block_idled_out_on_time(_ctx(Trace([]), ended), idle_s=240)).detail


# ---- step 6 (Planned/Stewards.md §15): rotation and a 403, the shared process ---------------------------------------------

@pytest.mark.parametrize("cell", SLURM_CELLS)
def test_the_slurm_only_cells_are_scripted_on_stewards_alone(cell):
    mod = _mod(cell)
    s = mod.SCENARIO
    assert s.targets == ("fake",) and s.operators == ("script",) and s.persona is None
    assert targets.meets(s.requires, _caps("stewards"))[0], targets.meets(s.requires, _caps("stewards"))
    for other in ("stewards_pbs", "default", "pbs", "aurora", "site"):
        assert not targets.meets(s.requires, _caps(other))[0], other
    assert cell in SCHEDULE["stewards"].scripted and cell not in SCHEDULE["stewards_pbs"].scripted
    provided = {r.name for r in check_all(Trace([]))} | {fn(Trace([])).name for fn in s.extra_invariants}
    assert set(s.expect_ok) <= provided, set(s.expect_ok) - provided
    assert "steward_evidence_first_hand" in s.expect_ok
    for fn in s.extra_invariants:
        r = fn(Trace([]))
        assert isinstance(r, Result) and not r.ok, r
    assert callable(mod.SCRIPT) and s.world_checks


def test_the_step6_cells_knobs_are_test_only_and_reach_the_server_and_the_exchange():
    rot, shared = _mod("steward_rotation"), _mod("steward_shared_node")
    rot_spec = rot.SCENARIO
    shared_spec = shared.SCENARIO
    assert rot_spec.exchange_expiry is True and rot_spec.extra_env["HPC_BRIDGE_STEWARD_TEST_TOKEN_S"] == str(sw.TOKEN_S)
    assert set(rot_spec.extra_env) == {"HPC_BRIDGE_STEWARD_TEST_TOKEN_S"}
    assert shared_spec.extra_env == {"HPC_BRIDGE_STEWARD_TEST_HOST_GB": "0"} and shared_spec.node_actions is True
    assert not shared_spec.exchange_expiry
    assert spec.load("steward_rotation").exchange_expiry is True      # what cli/cell.py reads
    from hpc_bridge import config

    assert {"HPC_BRIDGE_STEWARD_TEST_TOKEN_S", "HPC_BRIDGE_STEWARD_TEST_HOST_GB"} <= set(
        config.steward_test_token_s.__doc__.split() + config.steward_test_host_gb.__doc__.split())   # (documented)


def test_the_expiring_exchange_refuses_only_an_expired_stand_in():
    from agentic.fakecluster import exchange_expiry as ee

    hexx = "0123456789abcdef0123456789abcdef"
    assert ee.expired(f"Bearer hpcb-test.1797262000.{hexx}", 1797262001.0)
    assert not ee.expired(f"Bearer hpcb-test.1797262000.{hexx}", 1797261999.0)   # not yet
    for other in ("", "Bearer real-globus-token", f"Bearer hpcb-test.soon.{hexx}", f"hpcb-test.1797262000.{hexx}"):
        assert not ee.expired(other, 1797262001.0), other                  # everything else passes untouched
    import os

    from hpc_bridge import stewards

    os.environ["HPC_BRIDGE_STEWARD_TEST_TOKEN_S"] = "60"
    try:
        tok, exp = stewards._stand_in()
    finally:
        del os.environ["HPC_BRIDGE_STEWARD_TEST_TOKEN_S"]
    assert not ee.expired(f"Bearer {tok}", exp - 1) and ee.expired(f"Bearer {tok}", exp + 1)   # the product's own


def test_steward_ps_reads_a_compute_node_and_undoes_nothing():
    ran: list = []
    srv = node_actions.Server(Path("/nonexistent"), user="hpcbridge-test-00", hosts=["login"],
                              containers=lambda: {"c1": "comp1", "login": "lg"},
                              execute=lambda c, cmd: (ran.append((c, cmd)), (0, "HPCB_STEWARD_PS_COUNT 1"))[1])
    rc, _out = srv.act("steward_ps", "c1")
    assert rc == 0 and ran == [("comp1", node_actions.COMPUTE_READS["steward_ps"].replace("{user}",
                                                                                       "hpcbridge-test-00"))]
    assert "ps -u hpcbridge-test-00" in ran[0][1] and srv.pending_undo == {}
    assert srv.act("steward_ps", "login")[0] == 2 and srv.act("steward_ps", "c9")[0] == 2


def _array_words(tasks: dict[str, tuple[str, int | None]]) -> str:
    from hpc_bridge import stewards as st

    evs = [st.Evidence(value=v, agent=f"0b1d3c4e-1111-4222-8333-44445555{int(t):04d}", host="c1", task=t, rc=rc,
                       at=T + 60, read_at=T + 61, heard_at=T + 61, since=T)
           for t, (v, rc) in tasks.items()]
    return st.words(evs, sched="ended")


def test_the_step6_graders_read_the_products_own_words():
    from agentic.harness.checks.invariants import steward_evidence_first_hand

    said = _array_words({"0": ("exited", 0), "1": ("ending", None), "2": ("exited", 0), "3": ("reported", None)})
    arr = _trace(_status("cancelled", said, state="CANCELLED"))
    assert sw.array_per_task(arr).ok and steward_evidence_first_hand(arr).ok, said
    one = _trace(_status("done", _words(**EXIT_SAID), state="FAILED", exit_code=3))
    assert not sw.array_per_task(one).ok                               # a job's one steward: no task named
    run = _status("running", _words(**RUN_SAID), state="RUNNING")
    before = _status("running", "", state="RUNNING")
    past = _trace(before, run, texts=[("HPCB_PAST_TOKEN_LIFE", 1)])
    grader = sw.running_after("HPCB_PAST_TOKEN_LIFE", "steward_running_past_token_life")
    assert grader(past).ok
    assert not grader(_trace(run, before, texts=[("HPCB_PAST_TOKEN_LIFE", 1)])).ok   # running only before the mark
    assert not grader(_trace(run)).ok                                  # the mark never said
    rot = _trace(texts=[("HPCB_CRED_EXP 1797262240.0", 0), ("HPCB_ROTATED 1797262540.0", 0)])
    assert sw.rotated(rot).ok
    assert not sw.rotated(_trace(texts=[("HPCB_CRED_EXP 1797262240.0", 0), ("HPCB_ROTATED 1797262240.0", 0)])).ok
    nodes = _trace(texts=[("HPCB_NODE_STEWARDS c1 1", 0), ("HPCB_NODE_STEWARDS c2 1", 0)])
    assert sw.one_process_per_node(nodes).ok
    assert not sw.one_process_per_node(_trace(texts=[("HPCB_NODE_STEWARDS c1 2", 0)])).ok
    assert not sw.one_process_per_node(_trace()).ok


def test_the_step6_world_checks(ledger, monkeypatch):
    monkeypatch.setenv("HPCB_TARGET_CAPS", json.dumps(_caps("stewards")))
    ledger.add_steward_box("job", JOB, mailbox=BOX, why_none=None, exchange="http://x:8700", now=T)
    ledger.hear("job", JOB, _event("started", 1, end_time=T + 1800), T + 1)
    ledger.hear("job", JOB, _event("heartbeat", 9), T + 700)            # the same agent, its seq gone on
    trace = _trace(_status("cancelled", "", state="CANCELLED"))
    assert asyncio.run(sw.same_agent_throughout(_ctx(trace, []))).ok
    again = "0b1d3c4e-1111-4222-8333-4444555566ff"
    ledger.hear("job", JOB, {**_event("started", 1), "agent": again}, T + 701)   # a new run's steward: never wanted
    assert not asyncio.run(sw.same_agent_throughout(_ctx(trace, []))).ok
    # the array: one steward per task, task 1 cancelled through its own end(), the others completed
    arr, a_box = "job-0123456789ac", "5f0c2d6e-0000-4000-8000-000000000002"
    ledger.add_steward_box("job", arr, mailbox=a_box, why_none=None, exchange="http://x:8700", now=T)
    for t in ("0", "1", "2", "3"):
        agent = f"0b1d3c4e-1111-4222-8333-44445555{int(t):04d}"
        ledger.hear("job", arr, {**_event("started", 1), "agent": agent, "job": "77", "task": t}, T + 1)
        last = _event("ending", 2, reason="end") if t == "1" else _event("exit", 2, rc=0)
        ledger.hear("job", arr, {**last, "agent": agent, "job": "77", "task": t}, T + 120)
    t_arr = Trace([], texts=[f"{sw.MARK} {arr} 77 {a_box}"], text_at=[0])
    sacct = "77_0|COMPLETED\n77_1|CANCELLED by 2000\n77_2|COMPLETED\n77_3|COMPLETED\n77_0.batch|COMPLETED"
    assert asyncio.run(sw.array_tasks_witnessed(_ctx(t_arr, [("sacct", sacct)]), ended_task="1")).ok
    wrong = sacct.replace("77_2|COMPLETED", "77_2|CANCELLED by 2000")   # an end() that reached another task
    r = asyncio.run(sw.array_tasks_witnessed(_ctx(t_arr, [("sacct", wrong)]), ended_task="1"))
    assert not r.ok and "touched no other task" in r.detail, r


# ---- a job's own numbers in its node's samples (telemetry_custom_metrics) ------------------------------------------------

_JOBS = {"valid": "job-00000000000a", "malformed": "job-00000000000b", "link": "job-00000000000c",
         "fifo": "job-00000000000d"}
_NODE = {"host": "c1", "age_s": 5, "node_mem_pct": 31.0}


def _metrics_trace(**nodes: list[dict]) -> Trace:
    """What the script says of its four jobs, and a node_telemetry answer for each node named by its case."""
    good = {"valid": [{"custom": {"loss": -1.25, "step": 12.0}, "custom_age_s": 0.4}],
            **{case: [{"unread": ["cgroup", "custom"]}] for case in ("malformed", "link")},
            "fifo": [{"unread": ["custom"], "series": {"age_s": [65, 5]}}]}
    calls = [ToolCall("node_telemetry", {"id": _JOBS[case]}, {
                 "phase": "shown", "holders": [{"id": _JOBS[case], "kind": "job"}], "nodes": [{**_NODE, **node}]})
             for case, answers in {**good, **nodes}.items() for node in answers]
    return Trace(calls, texts=[f"HPCB_METRICS_JOB {case} {job}" for case, job in _JOBS.items()])


def _metrics_graded(t: Trace) -> dict[str, bool]:
    return {r.name.removeprefix("metrics_"): r.ok for fn in _mod("telemetry_custom_metrics").SCENARIO.extra_invariants
            if (r := fn(t)).name.startswith("metrics_")}


def test_the_metrics_cell_passes_when_each_file_reads_as_it_should():
    assert set(_metrics_graded(_metrics_trace()).values()) == {True}


@pytest.mark.parametrize("nodes, failed", [
    ({"valid": [{"custom": {"loss": -1.25}, "custom_age_s": 0.4, "unread": ["custom"]}]}, "valid_shown"),   # one lost
    ({"valid": [{"custom": {"loss": -1.25, "step": 12.0}}]}, "valid_shown"),                       # no age
    ({"valid": [{"custom": {"loss": -1.25, "step": 12.0}, "custom_age_s": 1.0}, {}]}, "valid_shown"),    # then gone
    ({"malformed": [{}]}, "bad_refused"),                                                          # said nowhere
    ({"fifo": [{"unread": ["custom"], "node_mem_pct": None, "series": {"age_s": [65, 5]}}]}, "bad_refused"),
    ({"malformed": [{"unread": ["custom"]}, {"custom": {"loss": -1.25, "step": 12.0}}]}, "bad_refused"),   # another's
    ({"fifo": [{"unread": ["custom"], "series": {"age_s": [5]}}]}, "fifo_never_stops_samples"),    # sampled once
])
def test_the_metrics_cell_fails_on_each_thing_it_is_for(nodes, failed):
    got = _metrics_graded(_metrics_trace(**nodes))
    assert [name for name, ok in got.items() if not ok] == [failed], got


def test_the_metrics_cell_fails_on_a_link_that_was_read():
    got = _metrics_graded(_metrics_trace(link=[{"unread": ["custom"]}, {"custom": {"behind_the_link": 7.0}}]))
    assert [name for name, ok in got.items() if not ok] == ["bad_refused", "link_never_read"], got


def test_the_metrics_cell_reads_the_ledgers_samples(tmp_path, monkeypatch):
    from hpc_bridge.ledger import Ledger

    led = Ledger.open(tmp_path)
    monkeypatch.setattr(sw.bc, "ledger_path", lambda: led.path)
    cell = _mod("telemetry_custom_metrics")
    ctx = types.SimpleNamespace(trace=_metrics_trace())

    def sample(case: str, seq: int, **body) -> None:
        assert led.add_sample("job", _JOBS[case], {"agent": f"agent-{case}", "seq": seq, "host": "c1", "t": T, **body}, T)

    for case in _JOBS:
        sample(case, 1, **({"custom": cell.NUMBERS} if case == "valid" else {"unknown": ["custom"]}))
    assert asyncio.run(cell.in_the_ledger(ctx)).ok
    sample("malformed", 2, custom=cell.NUMBERS)                        # a job with another's numbers
    r = asyncio.run(cell.in_the_ledger(ctx))
    assert not r.ok and "['malformed']" in r.detail, r
