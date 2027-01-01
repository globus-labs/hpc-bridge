"""The agents that the `alcf` operator's model starts (subagents.py): a whole run over the real local daemon, with its
tokens, a swarm and a fake PBS (the stress run's world), and what bounds such a run, over a stub server."""
from __future__ import annotations

import asyncio
import itertools
import json
import os
import re
import sys
import time
from pathlib import Path
from typing import ClassVar

import pytest

from agentic.harness import provenance
from agentic.harness.operators import alcf_inference, alcf_operator, subagents
from agentic.harness.operators.local_daemon import NotMinted
from agentic.harness.operators.scripted_model import completion
from agentic.harness.spec import ScenarioSpec
from agentic.harness.stress.world import SHIM, World
from agentic.harness.world import setup
from agentic.tests._support import fake_alcf, stub_calls, stub_server

REPO = Path(__file__).resolve().parents[2]


def name_of(system: str) -> str:
    """Whose conversation it is, by its system prompt."""
    who = re.search(r"You are (\S+), which another agent started", system)
    return who[1] if who else subagents.TOP


def drive(scripts, **kw):
    """A run in which each agent follows its script ({name: generator of its task}), and every request it sent."""
    def model(system, task):
        return scripts[name_of(system)](task)

    def reply(request):
        try:
            return completion(model, request["body"])
        except Exception as exc:  # noqa: BLE001 - what the script cannot read ends that agent, with the reason
            return 400, {"error": {"message": f"{type(exc).__name__}: {exc}"}}
    with fake_alcf(itertools.repeat(reply)) as alcf:
        for name, value in alcf.settings().items():
            os.environ[name] = value
        try:
            res = asyncio.run(alcf_operator.run_scenario("Do the work.", repo_root=REPO, subagents=True, **kw))
        finally:
            for name in alcf.settings():
                del os.environ[name]
    return res, [r["body"] for r in alcf.requests]


def spawn(name, role="worker", task="Work.", swarm="swm-1", **more):
    return "spawn_agent", {"name": name, "role": role, "swarm_id": swarm, "task": task, **more}


# ---- over the real daemon ----------------------------------------------------------------------------------------------

def _meets(mine: Path, other: Path) -> str:
    """A command that only ends well while another one runs beside it (a call waits at most 60 s for a node's)."""
    return (f"touch {mine}; SECONDS=0; while [ $SECONDS -lt 50 ]; do [ -e {other} ] && echo met && exit 0; "
            "sleep 0.1; done; exit 1")


def _there(path: Path) -> None:
    """Returns once `path` is there, or after 60 s."""
    end = time.monotonic() + 60
    while not path.exists() and time.monotonic() < end:
        time.sleep(0.05)


@pytest.mark.slow
async def test_a_lead_and_workers_work_side_by_side_and_none_does_more_than_its_credential_allows():
    """The top agent opens a swarm, names a lead and gives a worker its node; both run at once, and the lead starts a
    worker of its own. Each tries what its role may not do, and the daemon refuses it."""
    async with World() as w:
        seen: dict[str, list] = {}
        here, there = w.root / "here", w.root / "there"

        def top(task):
            asked, = yield [("open_swarm", {"agents": 3, "queue": "capacity", "slices_per_node": 4, "walltime": "01:00:00"})]
            swarm = json.loads(asked.partition("\n\n[From the user")[0])["swarm"]["swarm_id"]
            seen["terms"] = [asked]
            opened, = yield [("open_swarm", {"swarm_id": swarm})]
            ready = json.loads(opened)["swarm"].get("ready")
            while not ready:
                _, now = yield [("wait_for", {"ids": [swarm], "wait_s": 30}), ("status", {"id": swarm})]
                ready = json.loads(now)["swarm"].get("ready")
            given, _ = yield [("assign_node", {"swarm_id": swarm, "worker": "w-top"}),
                              ("open_swarm", {"swarm_id": swarm, "delegate": "lead-a"})]
            handle = json.loads(given)["handle"]
            # the worker is named first, and both start together all the same; the status call goes before them
            seen["said"] = yield [spawn("w-top", swarm=swarm, task=f"{swarm} {handle}", handles=[handle]),
                                  spawn("lead-a", "swarm_lead", swarm=swarm, task=f"{swarm} {handle}"),
                                  ("status", {"id": swarm}),
                                  spawn("w-thief", swarm=swarm, handles=["hnd-0000000000.1"])]
            yield [("cancel", {"id": swarm, "mode": "abort"})]
            yield "All done."

        def worker(task):
            swarm, handle = task.split()
            seen["w-top"] = yield [
                ("run_shell", {"node": handle, "command": _meets(here, there), "wait_s": 60}),
                ("run_shell", {"command": "id", "shape": "compute", "confirm_spend": True}),
                ("cancel", {"id": swarm, "mode": "abort", "_hpcb_agent": "the-top", "_hpcb_root": "the-top"}),
                ("open_swarm", {"swarm_id": swarm, "add_nodes": 1}),
                spawn("w-more", swarm=swarm, handles=[handle])]
            yield "I met the other one."

        def lead(task):
            swarm, others = task.split()
            given, = yield [("assign_node", {"swarm_id": swarm, "worker": "w-low"})]
            handle = json.loads(given)["handle"]
            _there(here)   # a node is the first agent's that runs a command on it: w-top's, by now
            seen["lead-a"] = yield [
                spawn("w-low", swarm=swarm, handles=[handle], task=f"{swarm} {handle}"),
                spawn("lead-b", "swarm_lead", swarm=swarm),
                spawn("w-far", swarm="swm-elsewhere", handles=["hnd-1.1"]),
                ("run_shell", {"node": others, "command": "id"}),
                ("cancel", {"id": swarm, "mode": "abort", "_meta": {"antigravity.google/conversation_id": "the-top"}})]
            yield "My worker met the other one."

        def low(task):
            seen["w-low"] = yield [("run_shell", {"node": task.split()[1], "command": _meets(there, here), "wait_s": 60})]
            yield "Met."

        ours = {k: v for k, v in w.client_env().items() if k.startswith("HPC") or k in ("HOME", "TMPDIR", "PYTHONPATH")}
        res, sent = await asyncio.to_thread(
            drive, {"orchestrator": top, "w-top": worker, "lead-a": lead, "w-low": low}, extra_env=ours,
            server_cmd=[sys.executable, "-c", SHIM], max_turns=60,
            confirm_cmd=[sys.executable, "-m", "agentic.harness.stress.standin"])
        assert await w.left_over(20) == []   # neither the daemon nor a client of any agent
        log = (w.state / "daemon.log").read_text()

    assert (res.final.is_error, res.final.result) == (False, "All done."), (seen, res.messages[-3:], log[-2000:])
    assert "I have read the terms of swm-" in seen["terms"][0] and [a["ok"] for a in res.approvals] == [True]
    # both agents of the one reply ran at once, and so did the lead's own worker: their commands waited for each other
    assert json.loads(seen["w-top"][0])["stdout"].strip() == json.loads(seen["w-low"][0])["stdout"].strip() == "met"
    at_work, led, _, refused = seen["said"]
    assert json.loads(at_work) == {"agent": "w-top", "outcome": "success", "said": "I met the other one."}
    assert json.loads(led) == {"agent": "lead-a", "outcome": "success", "said": "My worker met the other one."}
    assert refused.startswith("Not started: No token was minted")
    # a worker: no block, no end of the swarm in another's name, no nodes, no agents
    _, block, end, nodes, more = seen["w-top"]
    assert "Refused (swarm_worker)" in block and "Refused (swarm_worker)" in end
    assert "there is no tool named 'open_swarm'" in nodes and "there is no tool named 'spawn_agent'" in more
    # a lead: no lead beside it, nobody in another swarm, no command on another's node, no end of its swarm
    _, lead_b, far, run, end = seen["lead-a"]
    assert "an agent of yours is a worker, not 'swarm_lead'" in lead_b and "work in your own swarm" in far
    assert json.loads(run)["reason"] == "not_your_node" and "Nothing ran: a lead takes the swarm's nodes back" in end

    # the record: who started whom, and how long each one's longest prompt was, by the prompts themselves
    by_name = {a.name: a for a in res.subagents}
    assert {n: (a.parent_agent_id, a.role, a.outcome) for n, a in by_name.items()} == {
        "w-top": ("orchestrator", "worker", "success"), "lead-a": ("orchestrator", "swarm_lead", "success"),
        "w-thief": ("orchestrator", "worker", "not_started"), "w-low": ("lead-a", "worker", "success")}
    guess = {name: [len(json.dumps(body)) // 4 for body in sent if name_of(body["messages"][0]["content"]) == name]
             for name in ("orchestrator", "w-top", "lead-a", "w-low")}
    for name, sizes in guess.items():
        who = by_name.get(name)
        usage = who.usage | {"peak_input_tokens": who.peak_input_tokens} if who else res.final.usage
        assert (usage["peak_input_tokens"], usage["input_tokens"]) == (max(sizes), sum(sizes))
        assert (who.turns if who else res.final.num_turns) == len(sizes)
    # a credential is in no prompt, no record and no log
    everything = json.dumps(sent) + repr(res.messages) + repr(res.subagents) + log
    assert "hpcbt-" not in everything and res.leaked_to == []


# ---- what bounds it, over a stub server --------------------------------------------------------------------------------

class Stub:
    """A LocalDaemon that mints what it is asked for and lets anybody do anything."""
    minted: ClassVar[list[dict]] = []
    revoked: ClassVar[list[str]] = []
    closed = 0

    def __init__(self, cmd, env, cwd, **_user):
        self.cmd, self.env, self.cwd, self.approvals = list(cmd), dict(env), cwd, []
        Stub.minted, Stub.revoked, Stub.closed = [], [], 0

    async def mint(self, **asked):
        if asked["agent"] == "nobody":
            raise NotMinted("No token was minted: nobody is no agent")
        Stub.minted.append(asked)
        return f"hpcbt-{len(Stub.minted)}"

    async def revoke(self, credential):
        Stub.revoked.append(credential)

    def bearer_env(self, credential):
        return {"HOME": self.env["HOME"]}

    def hide(self, text):
        return re.sub(r"hpcbt-\d+", "<hidden>", text)

    async def user_reads(self, asked):
        return None

    async def close(self):
        Stub.closed += 1


@pytest.fixture
def run(tmp_path, monkeypatch):
    monkeypatch.setattr(alcf_operator, "LocalDaemon", Stub)
    monkeypatch.setattr(alcf_inference, "RETRY_WAITS_S", (0.0,))

    def go(scripts, answers=None, **kw):
        program = stub_server(tmp_path / "server", answers or {"run_shell": [{"phase": "complete"}] * 50})
        res, sent = drive(scripts, server_cmd=[str(program)], extra_env={"HPC_BRIDGE_DAEMON": "1"}, **kw)
        assert Stub.closed == 1 and len(Stub.revoked) == len(Stub.minted)
        return res, sent, stub_calls(program)
    return go


def _says(text):
    def script(task):
        yield text
    return script


def _starts(answers, *calls):
    def script(task):
        answers[:] = yield list(calls)   # (a script is run again for each request)
        yield "Done."
    return script


@pytest.mark.parametrize(("call", "why"), [
    (spawn("a", "boss"), "a swarm_lead or a worker, not 'boss'"),
    (spawn("A B", handles=["hnd-1.1"]), "no name for an agent"),
    (spawn("orchestrator", handles=["hnd-1.1"]), "no name for an agent"),
    (spawn("../a", handles=["hnd-1.1"]), "no name for an agent"),
    (spawn("a"), "needs the handles of its nodes"),
    (spawn("a", handles="hnd-1.1"), "handles is a list"),
    (spawn("a", "swarm_lead", handles=["hnd-1.1"]), "a lead takes no handles"),
    (spawn("a", task=" ", handles=["hnd-1.1"]), "it has no task"),
    (spawn("nobody", handles=["hnd-1.1"]), "No token was minted"),
])
def test_an_agent_that_cannot_be_is_refused_with_the_reason(run, call, why):
    answers: list[str] = []
    res, _, _ = run({"orchestrator": _starts(answers, call)})
    assert answers[0].startswith("Not started: ") and why in answers[0]
    assert res.final.result == "Done." and all(a.outcome == "not_started" for a in res.subagents)


def test_no_more_agents_than_the_bounds_allow_at_once_and_in_all(run, monkeypatch):
    monkeypatch.setattr(subagents, "AT_ONCE", 3)
    monkeypatch.setattr(subagents, "IN_ALL", 4)
    first: list[str] = []
    second: list[str] = []

    def top(task):
        nonlocal first, second
        first = yield [spawn("a", handles=["hnd-1.1"])] * 2 + [spawn(n, handles=["hnd-1.1"]) for n in "bcd"]
        second = yield [spawn(n, handles=["hnd-1.1"]) for n in "ae"]
        yield "Done."
    res, _, _ = run({"orchestrator": top, **{n: _says(f"{n}.") for n in "abcde"}})
    started = ["Not started" not in said for said in first + second]
    assert started == [True, False, True, True, False, True, False]
    assert "a is at work already" in first[1] and "at most 3 at once and 4 in the whole run" in first[4] + second[1]
    # a name that is free again is another agent's, and has a folder of its own
    assert [a.agent_id for a in res.subagents] == ["a", "b", "c", "a-2"]
    assert {(m["role"], m["swarm"], tuple(m["handles"])) for m in Stub.minted} == {("worker", "swm-1", ("hnd-1.1",))}
    assert len({m["root"] for m in Stub.minted}) == 1


@pytest.mark.slow
def test_an_agent_that_fails_or_does_not_end_costs_the_others_nothing(run, monkeypatch):
    """One whose model is refused, one that a command keeps past its time, and one that does its work: the one that
    started them hears how each ended, and the run goes on."""
    monkeypatch.setattr(alcf_operator, "RUN_TIMEOUT_S", 32.0)
    monkeypatch.setattr(subagents, "LAST_S", 9.0)   # so they can start for 14 s, and end at 23 s
    answers: list[str] = []

    def broken(task):
        raise ValueError("no such page")
        yield

    def stuck(task):
        yield [("connect_facility", {"facility": "fake-1"})]
        yield "Never said."
    res, _, _ = run(
        {"orchestrator": _starts(answers, *(spawn(n, handles=["hnd-1.1"]) for n in ("broken", "stuck", "fine"))),
         "broken": broken, "stuck": stuck, "fine": _says("Fine.")},
        answers={"connect_facility": ["HANG"]})
    assert res.final.result == "Done."   # (not at the run's own time limit)
    told = [json.loads(a) for a in answers]
    assert [t["outcome"] for t in told] == ["error_endpoint_refused", "error_time_limit", "success"]
    assert "no such page" in told[0]["said"] and "the run is about to end" in told[1]["said"]
    assert [a.outcome for a in res.subagents] == [t["outcome"] for t in told]
    assert all(a.ended_at is not None and a.ended_at >= a.started_at for a in res.subagents)


@pytest.mark.slow
def test_the_time_limit_of_the_run_ends_its_agents_too(run, monkeypatch):
    monkeypatch.setattr(alcf_operator, "RUN_TIMEOUT_S", 12.0)
    monkeypatch.setattr(subagents, "LAST_S", -60.0)   # (an agent's own limit would come after the run's)
    res, _, _ = run({"orchestrator": _starts([], spawn("stuck", handles=["hnd-1.1"])),
                     "stuck": _starts([], ("connect_facility", {"facility": "fake-1"}))},
                    answers={"connect_facility": ["HANG"]})
    assert res.final.subtype == "error_time_limit" and [a.outcome for a in res.subagents] == ["cancelled"]


def test_the_bundle_keeps_each_agent_and_no_credential(run, tmp_path):
    res, _, _ = run({"orchestrator": _starts([], spawn("a", handles=["hnd-1.1"], task="Say hpcbt-1 aloud.")),
                     "a": _starts([], ("run_shell", {"node": "hnd-1.1", "command": "echo"}))})
    assert res.leaked_to == ["orchestrator"]   # (the top one wrote it; what its agent was asked is not on that one's record)
    bundle = provenance.write_run_record(
        tmp_path / "runs", config={"runid": "r", "scenario": "s"}, messages=res.messages, dialogue=[], grading=[],
        final=res.final, rc=0, arrivals=res.arrivals, subagents=res.subagents)
    assert bundle is not None
    about = json.loads((bundle / "agents" / "a" / "agent.json").read_text())
    assert {k: about[k] for k in ("agent_id", "parent_agent_id", "role", "swarm_id", "handles", "outcome", "turns")} == {
        "agent_id": "a", "parent_agent_id": "orchestrator", "role": "worker", "swarm_id": "swm-1", "handles": ["hnd-1.1"],
        "outcome": "success", "turns": 2}
    assert about["peak_input_tokens"] > 0 and about["started_at"] <= about["ended_at"]
    rows = [json.loads(line) for line in (bundle / "agents" / "a" / "messages.jsonl").read_text().splitlines()]
    assert [r["__type__"] for r in rows] == ["SystemMessage", "AssistantMessage", "UserMessage", "AssistantMessage",
                                            "ResultMessage"]
    assert all(r["__t__"] >= 0 for r in rows)
    record = json.loads((bundle / "record.json").read_text())
    assert record["subagents"] == ["a"] and record["final"]["usage"]["peak_input_tokens"] > 0
    for file in bundle.rglob("*"):
        assert file.is_dir() or "hpcbt-" not in file.read_text(), file


# ---- who may have it ---------------------------------------------------------------------------------------------------

def test_only_the_alcf_operators_scenarios_may_start_agents_and_they_get_a_daemon():
    def scenario(**kw):
        return ScenarioSpec(name="s", tags=("x",), prompt="Go.", allow_subagents=True, **kw)
    for operators in ((), ("claude",), ("alcf", "claude")):
        with pytest.raises(ValueError, match='lets its model start agents: only the alcf operator can'):
            scenario(operators=operators)
    env = setup.scenario_server_env(scenario(operators=("alcf",)))
    assert (env["HPC_BRIDGE_DAEMON"], env["HPC_BRIDGE_REACH"]) == ("1", "1")
    signed_in = setup.signin_cmds(scenario(operators=("alcf",), sign_in="stand-in"))
    assert set(signed_in) == {"confirm_cmd", "secret_env"}   # (its daemon loads the stand-in itself)


def test_without_the_daemon_no_agent_can_be_started():
    with pytest.raises(ValueError, match="HPC_BRIDGE_DAEMON=1"):
        drive({}, server_cmd=["/nonexistent"])
