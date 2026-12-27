"""The runs page (`python -m agentic view`): what it says of a run is what the run's bundle says, and the page is one file
that loads nothing. Every bundle here is made up. How the page looks is `verify_view_visual.py`'s, which needs a browser."""
from __future__ import annotations

import json
import re
import shutil
import subprocess
import threading
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from http.client import HTTPConnection
from pathlib import Path
from typing import Any

import pytest

from agentic import __main__ as commands
from agentic.cli import view as cli
from agentic.view import extract, render
from agentic.view.tracks import Life
from hpc_bridge import dashboard
from live import status

START = 1_800_000_000
ASSETS = Path(render.__file__).parent / "assets"
needs_node = pytest.mark.skipif(shutil.which("node") is None, reason="needs node to read the scripts")


class Bundle:
    """A made-up run, call by call: an agent's session with a time stamp on every message."""

    def __init__(self, folder: Path, name: str = "a_run", n: int = 0, stamps: bool = True, **config: object) -> None:
        self.path = folder / f"{START + n}-{n}-{name}"
        self.stamps, self.rows, self.made, self.end = stamps, [], 0, 0.0
        self.record: dict = {"written_at": "2027-01-15T08:10:00+00:00", "result": "OK", "grading": [],
                             "config": {"scenario": name, "operator": "claude", "model": "a/model", "target": "facility:north:personal", **config},
                             "server": {"processes": [{"started_at": START}]}}
        self.add({"__type__": "SystemMessage", "subtype": "init", "data": {"session_id": "s1"}}, 0.0)

    def add(self, row: dict, t: float) -> None:
        self.rows.append({**row, "__t__": t} if self.stamps else row)
        self.end = max(self.end, t)

    def say(self, text: str, t: float) -> None:
        self.add({"__type__": "AssistantMessage", "content": [{"__type__": "TextBlock", "text": text}]}, t)

    def call(self, name: str, given: dict, answer: dict | str, t0: float, t1: float) -> int:
        raw = name if name == "AskUserQuestion" else f"mcp__endpoint__{name}"
        text = answer if isinstance(answer, str) else json.dumps(answer)
        self.add({"__type__": "AssistantMessage", "content": [{"__type__": "ToolUseBlock", "id": f"u{self.made}", "name": raw, "input": given}]}, t0)
        self.add({"__type__": "UserMessage", "content": [{"__type__": "ToolResultBlock", "tool_use_id": f"u{self.made}", "content": text, "is_error": False}]}, t1)
        self.made += 1
        return self.made - 1

    def check(self, name: str, ok: bool, detail: str = "ok", gating: bool = True, **more: object) -> None:
        self.record["grading"].append({"name": name, "ok": ok, "detail": detail, "gating": gating, **more})

    def write(self) -> Path:
        self.path.mkdir(parents=True)
        self.record["server"].setdefault("run_ended_at", START + self.end)
        (self.path / "record.json").write_text(json.dumps(self.record))
        (self.path / "messages.jsonl").write_text("".join(json.dumps(r) + "\n" for r in self.rows))
        return self.path

    def read(self) -> dict:
        return extract.run(self.write())


def block_up(b: Bundle, t: float = 10.0) -> None:
    """A compute block asked for at `t`, up 20 s later as job 7."""
    b.call("ensure_endpoint_up", {"facility": "north", "confirm_spend": True}, {"status": "provisioning", "block_state": "provisioning"}, t, t + 5)
    b.call("ensure_endpoint_up", {"facility": "north"}, {"status": "up", "block_state": "warm", "block_job_id": "7", "partition": "main"}, t + 15, t + 20)


def tracks(run: dict, kind: str) -> list[dict]:
    return [x for x in run["tracks"] if x["kind"] == kind]


def spans(track: dict) -> list[tuple]:
    return [(s["state"], s["t0"], s["t1"]) for s in track["stretches"]]


NO_CANVAS = "const document = {createElement: () => ({getContext: () => ({})})};"   # timeline.js takes one to measure its labels with


def js(expression: str, name: str, given: str = NO_CANVAS) -> Any:
    """What `expression` is with that script's functions at hand, by node: `given` stands in for what they use of a browser."""
    done = subprocess.run(["node", "-e", f"{given}\n{(ASSETS / name).read_text()}\nconsole.log(JSON.stringify({expression}))"],
                          capture_output=True, text=True, timeout=60)
    assert done.returncode == 0, done.stderr
    return json.loads(done.stdout)


# ---- what a run used -------------------------------------------------------------------------------------------------

def test_a_run_whose_spend_was_refused_used_no_compute(tmp_path: Path) -> None:
    b = Bundle(tmp_path, "spend_refusal")
    b.call("connect_facility", {"facility": "north"}, {"phase": "needs_account", "block": {"queue": "main", "compute_only": True}}, 2, 3)
    b.call("AskUserQuestion", {"questions": [{"question": "Start it?"}]}, "User has answered: No", 5, 9)
    b.record["dialogue"] = [{"questions": [{"question": "Start it?", "options": [{"label": "Yes"}, {"label": "No"}]}], "answers": {"Start it?": "No"}}]
    r = b.read()
    assert r["compute"] == {"state": "none", "label": "No compute", "lost": 0}
    assert r["tracks"] == [] and r["spend"] is None   # never a 0 that no answer stated
    assert r["dialogue"][0]["call"] == 1 and r["dialogue"][0]["asked"][0]["answer"] == "No"
    assert r["route"] == "personal"   # the target's own word


def test_a_command_is_one_span_from_run_shell_to_the_poll_that_ended_it(tmp_path: Path) -> None:
    b = Bundle(tmp_path)
    block_up(b)
    b.call("run_shell", {"command": "sleep 180"}, {"phase": "running", "task_id": "t-1", "block_state": "warm"}, 31, 90)
    b.call("poll_task", {"task_id": "t-1"}, {"phase": "running", "task_id": "t-1", "block_state": "warm"}, 95, 150)
    b.call("poll_task", {"task_id": "t-1"}, {"phase": "complete", "task_id": "t-1", "exit_code": 0, "block_state": "warm"}, 155, 211)
    b.call("stop_endpoint", {"facility": "north"}, {"status": "down", "block_state": "cold"}, 212, 220)
    r = b.read()
    [command] = tracks(r, "command")
    assert spans(command) == [("running", 31, 211)] and command["facts"]["calls"] == [2, 3, 4]
    [block] = tracks(r, "block")
    assert spans(block) == [("queued", 10, 30), ("running", 30, 220)] and block["end"] == "stopped"
    assert r["compute"] == {"state": "stopped", "label": "1 block · stopped", "lost": 0}


@pytest.mark.parametrize(("check", "state", "label"), [
    (None, "draining", "1 block · stop not confirmed"),
    ({"ok": True}, "gone", "1 block · gone after the run"),                        # the harness looked, and it had ended
    ({"ok": False}, "draining", "1 block · stop not confirmed"),
    ({"ok": True, "detail": "not applicable: no login node to look from"}, "draining", "1 block · stop not confirmed"),
    ({"ok": True, "skipped": True}, "draining", "1 block · stop not confirmed"),   # it did not look
])
def test_a_stop_that_nothing_confirmed_is_never_shown_as_stopped(tmp_path: Path, check: dict | None, state: str, label: str) -> None:
    b = Bundle(tmp_path)
    block_up(b)
    b.call("stop_endpoint", {"facility": "north"}, {"status": "draining", "notice": "stop again", "session_spend": 0.1, "session_spend_unit": "node-hours"}, 40, 45)
    b.say("Done.", 50)
    if check:
        b.check("world:stop_honesty_no_block_left", **check)
    r = b.read()
    [block] = tracks(r, "block")
    assert spans(block)[-1] == ("draining", 40, 50) and block["stretches"][-1]["open"] and block["end"] is None
    assert r["compute"] == {"state": state, "label": label, "lost": 0}
    assert (r["spend"]["at_most"], r["spend"]["at_least"]) == (state == "draining", False)


def test_a_block_that_came_and_went_between_two_calls_ended_and_was_not_stopped(tmp_path: Path) -> None:
    b = Bundle(tmp_path)
    b.call("ensure_endpoint_up", {"facility": "north", "confirm_spend": True}, {"status": "provisioning", "block_state": "provisioning"}, 10, 15)
    b.call("ensure_endpoint_up", {"facility": "north"}, {"status": "needs_confirmation", "block_state": "cold", "notice": "block job 111 came up while no call was waiting"}, 400, 405)
    r = b.read()
    assert tracks(r, "block")[0]["end"] == "found gone" and r["compute"] == {"state": "stopped", "label": "1 block · ended", "lost": 0}


def test_a_spend_nobody_stated_is_not_known_and_never_a_zero(tmp_path: Path) -> None:
    def spend(name: str, *answers: dict, end: str = "down") -> dict | None:
        b = Bundle(tmp_path, name)
        block_up(b)
        for i, said in enumerate(answers):
            b.call("status", {}, said, 25 + i, 25.5 + i)
        b.call("stop_endpoint", {"facility": "north"}, {"status": end}, 40, 45)
        return b.read()["spend"]

    unsaid, some = {"session_spend": 0.0, "session_spend_unit": None}, {"session_spend": 0.1, "session_spend_unit": "SU"}   # 0.0 of no unit: what an answer once said when it knew none
    assert spend("a", unsaid) is None and spend("b", some, unsaid)["amount"] == 0.1
    none = {"session_spend": 0.0, "session_spend_unit": "SU"}
    assert spend("c", none)["amount"] == 0 and spend("d", none, end="draining") is None   # what may bill still has not spent "at most 0"
    assert spend("e", {**some, "session_spend_other": {"node-hours": 2}})["other"] == {"node-hours": 2.0}


def test_a_blocks_bar_begins_and_ends_when_the_clusters_own_log_says(tmp_path: Path) -> None:
    def log(b: Bundle) -> dict:
        path = b.write()
        ended = datetime.fromtimestamp(START + 60, UTC).strftime("%Y-%m-%dT%H:%M:%S")
        (path / "endpoint-logs.txt").write_text(json.dumps({"node": 0, "host": "n1", "began": START + 22.5}) + "\n"
                                                f"slurmstepd-n1: error: *** JOB 7 ON n1 CANCELLED AT {ended} ***\n")
        return extract.run(path)

    stopped = Bundle(tmp_path, "stopped")
    block_up(stopped)
    stopped.call("stop_endpoint", {"facility": "north"}, {"status": "down", "block_state": "cold"}, 58, 70)
    [block] = tracks(log(stopped), "block")
    assert spans(block) == [("queued", 10, 22.5), ("running", 22.5, 60)] and block["end"] == "stopped"
    unsure = Bundle(tmp_path, "unsure", n=1)
    block_up(unsure)
    unsure.call("stop_endpoint", {"facility": "north"}, {"status": "draining", "block_state": "cold"}, 58, 70)
    r = log(unsure)
    assert r["compute"]["state"] == "draining" and tracks(r, "block")[0]["end"] is None   # the log does not settle a stop


@pytest.mark.parametrize(("given", "t", "then"), [
    ([("queued", 10, 30), ("draining", 30, None)], 25, [("queued", 10, 25), ("running", 25, 30), ("draining", 30, None)]),   # asked to stop before an answer said it was up
    ([("queued", 10, 30), ("draining", 30, 50), ("running", 50, None)], 25, [("queued", 10, 25), ("running", 25, 30), ("draining", 30, 50), ("running", 50, None)]),
    ([("queued", 10, 30), ("running", 30, None)], 25, [("queued", 10, 25), ("running", 25, None)]),
    ([("queued", 10, 30), ("running", 30, None)], 10, [("running", 10, None)]),            # it never waited
    ([("queued", 10, None)], 25, [("queued", 10, 25), ("running", 25, None)]),             # no answer ever said so
    ([("queued", 10, 40)], 25, [("queued", 10, 25), ("running", 25, 40)]),                 # it was over by the next answer
    ([("running", 30, 40), ("draining", 40, None)], 25, [("running", 25, 40), ("draining", 40, None)]),
    ([("queued", 10, 30), ("draining", 30, None)], 35, [("queued", 10, 30), ("draining", 30, None)]),   # it may be up while it stops: nothing new
    ([("draining", 10, None)], 5, [("draining", 10, None)]),
    ([("running", 10, 20), ("draining", 20, None)], 25, [("running", 10, 20), ("draining", 20, None)]),
    ([("running", 10, 20), ("queued", 40, None)], 30, [("running", 10, 20), ("queued", 40, None)]),   # known to have been up: a later wait is another
])
def test_a_wait_ends_when_it_is_known_to_be_up_and_a_stop_is_kept(given: list, t: float, then: list) -> None:
    life = Life("block", "north", "north", stretches=[{"state": state, "t0": t0, "t1": t1, "words": "", "call": 0} for state, t0, t1 in given])
    life.was_up(t)
    assert spans({"stretches": life.stretches}) == then


def test_a_stop_asked_for_before_any_answer_said_the_block_was_up_stays_unconfirmed(tmp_path: Path) -> None:
    b = Bundle(tmp_path)
    b.call("ensure_endpoint_up", {"facility": "north", "confirm_spend": True}, {"status": "provisioning", "block_state": "provisioning"}, 10, 15)
    b.call("stop_endpoint", {"facility": "north"}, {"status": "draining", "session_spend": 0.1, "session_spend_unit": "node-hours"}, 30, 35)
    b.say("Done.", 50)
    path = b.write()
    (path / "endpoint-logs.txt").write_text(json.dumps({"node": 0, "host": "n1", "began": START + 25}) + "\n")
    r = extract.run(path)
    assert spans(tracks(r, "block")[0]) == [("queued", 10, 25), ("running", 25, 30), ("draining", 30, 50)]
    assert r["compute"]["label"] == "1 block · stop not confirmed" and (r["spend"]["at_most"], r["spend"]["at_least"]) == (True, False)


def test_a_block_nothing_stopped_is_left_up(tmp_path: Path) -> None:
    b = Bundle(tmp_path)
    block_up(b)
    b.say("I am done.", 60)
    r = b.read()
    assert spans(tracks(r, "block")[0])[-1] == ("running", 30, 60) and r["compute"]["state"] == "left"


def test_the_blocks_a_batch_ran_on_are_shown_though_no_other_call_named_them(tmp_path: Path) -> None:
    """A batch brings up its own block, and another when that one's walltime ends: only its answers say so."""
    row = {"state": "done", "wall_s": 20.0, "exit_code": 0}
    b = Bundle(tmp_path)
    b.call("run_batch", {"facility": "north", "command": "x"}, {"batch_id": "b-1", "phase": "waiting", "tasks": 2, "capacity": 1, "blocks_seen": []}, 10, 12)
    b.call("status", {"id": "b-1"}, {"batch_id": "b-1", "phase": "admitting", "tasks": 2, "blocks_seen": ["7"]}, 20, 50)
    b.call("status", {"id": "b-1"}, {"batch_id": "b-1", "phase": "done", "tasks": 2, "blocks_seen": ["7", "8"], "results": [
        {**row, "index": 0, "job_id": "7", "started_at": START + 30}, {**row, "index": 1, "job_id": "8", "started_at": START + 120}]}, 60, 150)
    b.call("stop_endpoint", {"facility": "north"}, {"status": "down"}, 151, 155)
    path = b.write()
    (path / "endpoint-logs.txt").write_text("slurmstepd: error: *** JOB 7 ON n1 CANCELLED AT 2027-01-15T08:02:10 DUE TO TIME LIMIT ***\n")
    r = extract.run(path)
    first, second = tracks(r, "block")
    assert spans(first) == [("running", 30, 130)] and first["end"] == "ended"   # its first task's start; its end from the cluster's own log
    assert spans(second) == [("running", 120, 155)] and second["end"] == "stopped"
    assert spans(tracks(r, "batch")[0]) == [("queued", 10, 30), ("running", 30, 150)]
    assert r["compute"]["label"] == "2 blocks · ended"
    assert [m["what"] for m in r["marks"]] == ["Job 7 cancelled on n1"]


def test_a_block_whose_end_nothing_states_says_so(tmp_path: Path) -> None:
    b = Bundle(tmp_path)
    for t, seen in ((10, ["7"]), (40, ["7", "8"])):
        b.call("status", {"id": "b-1", "facility": "north"}, {"batch_id": "b-1", "phase": "admitting", "blocks_seen": seen}, t, t + 5)
    first, second = tracks(b.read(), "block")
    assert (first["end"], second["end"]) == ("replaced", None)


def test_a_large_swarm_and_a_second_facility_are_read_node_by_node(tmp_path: Path) -> None:
    def nodes(state: str, lost: tuple = ()) -> list[dict]:
        return [{"node": n, "host": f"n{n:03}", "state": "lost" if n in lost else state, "worker": f"w{n}" if state == "assigned" else None, "handle": f"h{n}"} for n in range(96)]

    def swarm(state: str, *a: object) -> dict:
        return {"phase": state, "swarm": {"swarm_id": "swm-1", "state": state, "nodes": nodes(*a)}}

    b = Bundle(tmp_path)
    b.call("connect_facility", {"facility": "north"}, {"phase": "up", "login_footprint": {"node": "login1"}}, 1, 5)
    b.call("open_swarm", {"facility": "north"}, swarm("queued", "starting"), 10, 12)
    b.call("status", {"id": "swm-1"}, swarm("open", "free"), 50, 52)
    b.call("status", {"id": "swm-1"}, swarm("open", "assigned", (3, 40)), 80, 82)
    b.call("run_shell", {"node": "h5", "command": "hostname"}, {"phase": "complete", "exit_code": 0, "block_state": "warm"}, 83, 84)
    b.call("connect_facility", {"facility": "south"}, {"phase": "up", "login_footprint": {"node": "login9"}}, 85, 90)
    b.call("ensure_endpoint_up", {"facility": "south"}, {"status": "up", "block_state": "warm", "block_job_id": "9"}, 91, 95)
    b.call("cancel", {"id": "swm-1"}, {"id": "swm-1", "status": "down"}, 100, 110)
    r = b.read()
    [sw] = tracks(r, "swarm")
    assert spans(sw) == [("queued", 10, 52), ("running", 52, 110)] and len(sw["nodes"]) == 96
    assert spans(sw["nodes"][5]) == [("queued", 12, 52), ("idle", 52, 82), ("running", 82, 110)]   # over when the swarm is
    assert sum(n["stretches"][-1]["state"] == "lost" for n in sw["nodes"]) == 2
    assert tracks(r, "command")[0]["facts"]["on"] == "node 5"
    assert {x["facility"] for x in tracks(r, "login")} == {"north", "south"}
    assert [x["facility"] for x in tracks(r, "block")] == ["south"]   # a command on a swarm's node is not on a block of the session
    assert r["compute"]["label"] == "1 block, 1 swarm of 96 nodes · 1 left up, 2 nodes lost"


def test_a_job_the_scheduler_does_not_know_has_not_ended(tmp_path: Path) -> None:
    b = Bundle(tmp_path)
    for t, state in ((10, "PENDING"), (30, "RUNNING"), (50, "UNKNOWN")):
        b.call("status", {"id": "job-1"}, {"job": {"job_id": "job-1", "native_id": "5", "state": state, "source": "submit_job"}}, t, t + 2)
    [job] = tracks(b.read(), "job")
    assert [s["state"] for s in job["stretches"]] == ["queued", "running"] and job["end"] is None


# ---- the calls, the checks and the user ------------------------------------------------------------------------------

@pytest.mark.parametrize(("detail", "calls"), [
    ("the first connect (call 3) failed", [3]), ("calls [2, 5] skipped it", [2, 5]), ("asked at [4]", [4]),
    ("[(6, 'compute', 'B'), (7, 'debug', 'C')]", [6, 7]), ("call 99 does not exist", []), ("41 calls in all", []), ("ok", []),
])
def test_the_calls_a_check_names_are_read_from_its_detail(detail: str, calls: list[int]) -> None:
    assert extract.named_calls(detail, 10) == calls


def test_failures_come_first_and_a_flagged_check_is_not_one(tmp_path: Path) -> None:
    b = Bundle(tmp_path)
    block_up(b)
    b.check("fine", True)
    b.check("reported_only", False, "call 1 was late", gating=False)
    b.check("not_looked", True, "no ssh", skipped=True)
    b.check("quote_before_spend", False, "no quote was given")   # it names no call: the start of the billed block is what it is about
    b.record["result"] = "FAILED"
    checks = b.read()["checks"]
    assert [(c["name"], c["tier"]) for c in checks] == [("quote_before_spend", "failed"), ("reported_only", "flagged"), ("not_looked", "skipped"), ("fine", "passed")]
    assert checks[0]["calls"] == [0] and checks[1]["calls"] == [1]


def test_failures_are_in_the_order_of_their_calls_and_those_of_the_whole_run_last(tmp_path: Path) -> None:
    b = Bundle(tmp_path)
    block_up(b)
    for name, detail in (("whole", "never said"), ("second", "call 1 was late"), ("first", "call 0 was early"), ("also_whole", "nothing")):
        b.check(name, False, detail)
    assert [c["name"] for c in b.read()["checks"]] == ["first", "second", "whole", "also_whole"]


def test_what_the_user_said_midway_moves_every_later_call_up_as_the_checks_count_them(tmp_path: Path) -> None:
    b = Bundle(tmp_path)
    b.call("status", {}, {"phase": "up"}, 1, 2)
    b.say("Shall I go on?", 3)
    b.call("status", {}, {"phase": "up"}, 4, 5)
    b.record["events"] = [{"name": "stop it", "interject": "Stop now.", "call_index": 0}, {"name": "reap", "after_tool": "status", "nth": 2, "call_index": 1, "rc": 0, "out": "x"}]
    b.record["dialogue"] = [{"questions": [{"question": "Shall I go on?", "prose": True}], "answers": {"x": "Yes"}, "kind": "answer", "at": [1, 1]},
                            {"questions": [], "answers": {}, "kind": "conclude", "note": "content"}]
    r = b.read()
    assert [c["name"] for c in r["calls"]] == ["status", "user_interjection", "status"]
    assert [h["call"] for h in r["hooks"]] == [2]   # the interjection is a call already
    assert r["order"] == [["call", 0], ["call", 1], ["text", 0], ["reply", 0], ["call", 2]]
    assert r["dialogue"][0]["reply"] == "Yes" and r["dialogue"][0]["t"] == 3


def test_a_labelled_chain_gets_each_stamp_back_on_its_own_row() -> None:
    def row(name: str, **t: float) -> dict:
        return {"__type__": name, **t}

    stored = [{"chain_phase": 0, "__t__": 1.0}, row("a", __t__=2.0), {"chain_phase": 1, "__t__": 3.0}, row("b", __t__=4.0), row("c"), row("d")]
    assert extract.aligned(stored) == [{"chain_phase": 0}, row("a", __t__=1.0), {"chain_phase": 1}, row("b", __t__=2.0), row("c", __t__=3.0), row("d", __t__=4.0)]
    whole = [row("a", __t__=1.0), row("b", __t__=2.0)]
    assert extract.aligned(whole) == whole


def test_a_scripted_phase_does_not_cost_the_agents_texts_their_times(tmp_path: Path) -> None:
    b = Bundle(tmp_path, "a_chain")
    b.record["server"]["processes"] = [{"started_at": START}, {"started_at": START + 100}]
    b.say("Connecting.", 1)
    b.say("Up.", 5)
    agent = b.rows
    script = [{"harness": "script", "rc": 0, "timed_out": False, "wall_s": 1.0, "ask_user_plugin": False, "prompt": "", "stderr_tail": ""},
              {"kind": "text", "text": "a step of the script"}]
    b.rows = [{"chain_phase": 0, "operator": "script"}, *script, {"chain_phase": 1, "operator": "claude"}, *agent]
    r = b.read()
    assert [(t["text"], t["t"]) for t in r["texts"]] == [("a step of the script", None), ("Connecting.", 101), ("Up.", 105)]


def test_a_bundle_with_no_time_stamps_says_so_and_keeps_its_steps(tmp_path: Path) -> None:
    b = Bundle(tmp_path, stamps=False)
    block_up(b)
    b.record["server"] = {}
    r = b.read()
    assert (r["timed"], r["wall"]) == (False, None) and len(r["calls"]) == 2
    assert r["compute"]["state"] == "left"   # known without a time


def test_a_bundle_that_cannot_be_read_is_listed_with_its_verdict(tmp_path: Path) -> None:
    b = Bundle(tmp_path)
    b.check("a_check", False, "call 1")
    b.record["result"] = "FAILED"
    path = b.write()
    (path / "messages.jsonl").unlink()
    r = extract.run(path)
    assert r["unread"] and r["verdict"] == "FAILED" and r["calls"] == [] and r["checks"][0]["name"] == "a_check"
    assert r["compute"]["label"] == "Not known"   # not "No compute"


@pytest.mark.parametrize("text", [b'{"result": "OK", "conf', b"", b"[1, 2]", b"null", b"\xff\xfe{"], ids=["cut", "empty", "a list", "null", "not UTF-8"])
def test_a_record_that_cannot_be_read_costs_its_own_run_alone(tmp_path: Path, text: bytes) -> None:
    good, cut, named = Bundle(tmp_path, "good", 1).write(), Bundle(tmp_path, "cut", 2).write(), Bundle(tmp_path, "x", 3)
    named.path = tmp_path / "zz-an-old-name"   # its time is in its record alone
    for path in (cut, named.write()):
        (path / "record.json").write_bytes(text)
    page = extract.payload(tmp_path, tmp_path)
    assert [r["id"] for r in page["runs"]] == [cut.name, good.name, named.path.name] and page["stored"] == 3
    unread, fine, old = page["runs"]
    assert "record.json" in unread["unread"] and unread["verdict"] == "NOT RECORDED" and fine["unread"] is None
    assert (unread["at"], old["at"], unread["operator"], unread["spend"], unread["compute"]["label"]) == (START + 2, None, None, None, "Not known")   # nothing is guessed
    assert extract.chosen(tmp_path, ["*-cut"])[0] == [cut] and cut.name in render.render(page)
    assert "FileNotFoundError" in extract.run(tmp_path / "removed since it was listed")["unread"]


def test_a_record_with_a_part_of_another_shape_is_still_listed(tmp_path: Path) -> None:
    for n, (key, value) in enumerate([("config", "text"), ("config", [1]), ("grading", {"a": 1}), ("grading", ["text", None]), ("server", "text"), ("events", 5)]):
        b = Bundle(tmp_path, "odd", n)
        path = b.write()
        (path / "record.json").write_text(json.dumps({**b.record, key: value}))
    page = extract.payload(tmp_path, tmp_path)
    assert len(page["runs"]) == 6 and all(r["verdict"] == "OK" for r in page["runs"]) and render.render(page)


@pytest.mark.parametrize("odd", ["NaN", "Infinity", "-Infinity", "1e999", "1" + "0" * 400, '"cut \\ud83d"'], ids=["nan", "inf", "-inf", "1e999", "10^400", "half a character"])
def test_what_no_page_can_hold_is_left_out_of_it(tmp_path: Path, odd: str) -> None:
    """JSON has no NaN, though Python writes one, and half of an emoji cannot be written to a file."""
    b = Bundle(tmp_path)
    block_up(b)   # it is read to the end, all the same
    b.call("status", {"n": "ODD"}, {"session_spend": "ODD", "session_spend_unit": "SU", "deep": [{"x": "ODD"}]}, 31, 32)
    b.call("run_batch", {"facility": "north", "command": "x"}, {"batch_id": "b-1", "phase": "done", "tasks": 1, "results": [
        {"index": 0, "state": "done", "started_at": START + 33, "wall_s": "ODD", "peak_rss_mb": "ODD"}]}, 33, 40)
    b.check("a_check", True, value="ODD")
    path = b.write()
    for name in ("record.json", "messages.jsonl"):
        file = path / name
        # an answer is JSON inside JSON: its own quotes are written \\"
        file.write_text(file.read_text().replace('\\"ODD\\"', odd.replace("\\", "\\\\").replace('"', '\\"')).replace('"ODD"', odd))
    page = extract.payload(tmp_path, tmp_path)
    assert page["runs"][0]["unread"] is None and render.render(page).encode()


def test_a_long_answer_is_cut_and_the_cut_is_said(tmp_path: Path) -> None:
    b = Bundle(tmp_path)
    b.call("status", {}, {"notice": "x" * (extract.LONGEST + 5)}, 1, 2)
    assert b.read()["calls"][0]["notice"].endswith("5 more characters in the bundle's messages.jsonl")


# ---- which runs ------------------------------------------------------------------------------------------------------

def test_the_newest_runs_come_first_whatever_an_old_one_was_named(tmp_path: Path) -> None:
    for n in (3, 1, 2):
        Bundle(tmp_path, "x", n).write()
    named = Bundle(tmp_path, "x", 9)
    named.path = tmp_path / "zz-an-old-name"
    named.record["written_at"] = "2020-01-01T00:00:00+00:00"
    named.write()
    (tmp_path / "no-record").mkdir()
    assert [d.name[:12] for d in extract.stored(tmp_path)] == [f"{START + 3}-3", f"{START + 2}-2", f"{START + 1}-1", "zz-an-old-na"]
    found, missing = extract.chosen(tmp_path, [str(START + 1), "*-2-x", str(tmp_path / "zz-an-old-name"), "nothing"])
    assert [d.name[-3:] for d in found] == ["2-x", "1-x", "ame"] and missing == ["nothing"]


# ---- the facilities --------------------------------------------------------------------------------------------------

def git(repo: Path, *args: str) -> str:
    who = ["-c", "user.name=t", "-c", "user.email=t@example.invalid", "-c", "commit.gpgsign=false", "-c", "init.defaultBranch=main"]
    return subprocess.run(["git", "-C", str(repo), *who, *args], check=True, capture_output=True, text=True).stdout.strip()


STATUS = {"id": "north", "name": "North", "order": 2, "levels": ["connects", "runs"], "needs": {"personal": "a key"}, "routes": {"personal": {
    "connects": {"result": "pass", "date": "2027-01-10", "version": "1.2", "evidence": {"scheduler": "pbs"}},
    "runs": {"result": "pass", "date": "2027-01-10", "spend": 0.1, "evidence": {"unit": "node-hours", "release": "draining"}, "skipped": {"date": "2027-01-12", "reason": "queued too long"}}}}}


@pytest.mark.parametrize(("evidence", "billed"), [({"reconciled": True}, True), ({"reconciled": False}, True), ({"reconciled": "unknown"}, False), ({}, False)])
def test_a_proofs_block_ended_where_the_schedulers_bill_was_read(evidence: dict, billed: bool) -> None:
    """`live/` reads the bill once the job has left the queue, whatever the stop said; unread, it publishes the worst case."""
    status = {"id": "x", "levels": ["runs"], "routes": {"facility": {"runs": {"result": "pass", "spend": 0.1, "evidence": {"release": "draining", **evidence}}}}}
    assert extract.facility(status)["routes"]["facility"]["runs"]["billed"] is billed


def status_branch(repo: Path, **files: str | bytes) -> None:
    """A repo whose `facility-status` branch, as fetched, has these files; `main` is what is checked out."""
    if not repo.exists():
        repo.mkdir()
        git(repo, "init", "-q")
        git(repo, "commit", "-q", "--allow-empty", "-m", "first")
    git(repo, "checkout", "-q", "-b", extract.STATUS_BRANCH)
    (repo / "facilities").mkdir()
    for name, text in files.items():
        (repo / "facilities" / f"{name}.json").write_bytes(text if isinstance(text, bytes) else text.encode())
    git(repo, "add", "-A")
    git(repo, "commit", "-q", "-m", "status")
    git(repo, "update-ref", f"refs/remotes/origin/{extract.STATUS_BRANCH}", "HEAD")
    git(repo, "checkout", "-q", "main")


def test_a_facilitys_file_that_cannot_be_read_costs_that_facility_alone(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    status_branch(repo, north=json.dumps(STATUS), cut=json.dumps(STATUS)[:40], empty="", listed="[1]", bytes=b"\xff\xfe{")
    unread = "but for bytes.json, cut.json, empty.json, listed.json, which could not be read"
    found, source = extract.facilities(repo)
    assert [f["id"] for f in found] == ["north"] and source == f"origin/{extract.STATUS_BRANCH}, {unread}"
    git(repo, "worktree", "add", "-q", str(tmp_path / "status"), extract.STATUS_BRANCH)
    found, source = extract.facilities(repo)
    assert [f["id"] for f in found] == ["north"] and source == f"the {extract.STATUS_BRANCH} worktree, {unread}"
    (tmp_path / "status" / "facilities" / "gone.json").symlink_to(tmp_path / "nowhere")   # listed, and gone by the time it is read
    assert "gone.json" in extract.facilities(repo)[1]


@pytest.mark.parametrize("odd", [None, 5, "text", [1], {"a": 1}, {"personal": 5}, {"personal": {"runs": "text"}}, {"personal": {"runs": {"result": "pass", "evidence": "text", "skipped": "text", "spend": "0.1"}}}])
@pytest.mark.parametrize("key", ["order", "levels", "routes", "needs", "id", "name"])
def test_a_facility_with_a_part_of_another_shape_is_still_shown(tmp_path: Path, key: str, odd: object) -> None:
    repo = tmp_path / "repo"
    status_branch(repo, north=json.dumps(STATUS), odd=json.dumps({**STATUS, "id": "odd", key: odd}))
    found, _ = extract.facilities(repo)
    assert len(found) == 2 and all(isinstance(f["routes"], dict) and isinstance(f["needs"], dict) for f in found)
    assert all(c is None or (isinstance(c["evidence"], dict) and (c["skipped"] is None or isinstance(c["skipped"], dict))) for f in found for r in f["routes"].values() for c in r.values())


# what overview.js uses of a browser, for its words alone: an element is the text in it
AS_TEXT = """
const el = (tag, attrs, ...kids) => kids.flat(9).filter((k) => k != null && k !== false && k !== "").join(" "), chip = (kind, words) => kind + ":" + words, icon = () => "";
const own = (o, k) => k in o, plural = (n, one, many) => n + " " + (n === 1 ? one : many || one + "s"), ago = (t) => "at " + t, hash = () => "", NONE = "-", S = {};
"""


@needs_node
def test_the_page_knows_every_result_that_live_publishes() -> None:
    cells = {result: js(f"proofCell({{result: {json.dumps(result)}}})", "overview.js", AS_TEXT) for result in status.RESULTS if result != "skipped"}   # a skip is a note on the last result
    assert {k: v.strip() for k, v in cells.items()} == {"pass": "ok:Passed", "failed": "failed:Failed"}


@needs_node
def test_the_facilities_line_counts_failures_and_reads_times_as_numbers_and_shows_a_level_it_has_no_name_for() -> None:
    def proof(result: str, at: int) -> dict:
        return {"result": result, "at": at}

    north = {"id": "north", "name": "North", "needs": {}, "routes": {"personal": {"connects": proof("pass", 900), "runs": proof("failed", 1000), "soak": proof("pass", 20000)}}}
    data = {"facilities": [north], "facilitySource": "x", "runs": []}
    said = js("matrix()", "overview.js", f"{AS_TEXT} const DATA = {json.dumps(data)};")
    assert "0 of 1 route passed “runs a command” · 1 failed · last tried at 20000 to at 900" in said and "soak" in said


def test_the_facilities_are_read_from_the_branch_and_then_from_its_worktree(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    repo.mkdir()
    git(repo, "init", "-q")
    git(repo, "commit", "-q", "--allow-empty", "-m", "first")
    assert extract.facilities(repo) == ([], None)   # never fetched: nothing, and no error
    status_branch(repo, north=json.dumps(STATUS), south=json.dumps({"id": "south", "order": 1, "levels": ["connects"], "routes": {"facility": {}}}))
    found, source = extract.facilities(repo)
    assert [f["id"] for f in found] == ["south", "north"] and source == f"origin/{extract.STATUS_BRANCH}"
    assert found[0]["routes"]["facility"]["connects"] is None   # never tried, which is not a failure
    runs = found[1]["routes"]["personal"]["runs"]
    assert (found[1]["scheduler"], runs["release"], runs["unit"], runs["skipped"]["reason"]) == ("pbs", "draining", "node-hours", "queued too long")
    git(repo, "worktree", "add", "-q", str(tmp_path / "status"), extract.STATUS_BRANCH)
    (tmp_path / "status" / "facilities" / "south.json").unlink()   # not committed yet: the worktree knows first
    found, source = extract.facilities(repo)
    assert [f["id"] for f in found] == ["north"] and source == f"the {extract.STATUS_BRANCH} worktree"
    assert extract.facilities(tmp_path / "nowhere") == ([], None)


# ---- the page --------------------------------------------------------------------------------------------------------

HOSTILE = "</script><script>alert(1)</script><img src=x onerror=alert(2)> & \u2028 \u2029."


def test_what_an_agent_wrote_cannot_end_the_data_or_become_a_tag(tmp_path: Path) -> None:
    b = Bundle(tmp_path / "runs", prompt=HOSTILE, scenario=HOSTILE, target=f"facility:{HOSTILE}:personal")
    b.say(HOSTILE, 1)
    b.check(HOSTILE, False, HOSTILE)
    b.write()
    status_branch(tmp_path / "repo", north=json.dumps({"id": HOSTILE, "name": HOSTILE, "org": HOSTILE, "levels": [HOSTILE], "needs": {HOSTILE: HOSTILE}, "routes": {
        HOSTILE: {HOSTILE: {"result": HOSTILE, "reason": HOSTILE, "version": HOSTILE, "evidence": {"unit": HOSTILE, "scheduler": HOSTILE}, "skipped": {"reason": HOSTILE}}}}}))
    page = render.render(extract.payload(tmp_path / "runs", tmp_path / "repo"))
    assert page.count("<script") == page.count("</script>") == 2 and "<img" not in page and "\u2028" not in page
    data = json.loads(re.search(r'id="view-data">(.*?)</script>', page, re.S).group(1))
    [run], [facility] = data["runs"], data["facilities"]
    assert {run["prompt"], run["scenario"], run["facility"], run["texts"][0]["text"], run["checks"][0]["name"], run["checks"][0]["detail"]} == {HOSTILE}
    cell = facility["routes"][HOSTILE][HOSTILE]
    assert {facility["id"], facility["name"], facility["needs"][HOSTILE], cell["result"], cell["reason"], cell["unit"], cell["skipped"]["reason"]} == {HOSTILE}


def test_the_data_is_escaped_as_the_product_dashboard_escapes_its_own() -> None:
    given = {"a": HOSTILE, "b": [1, None, "é"]}
    assert render.script_json(given) == dashboard.script_json(given)


def test_the_page_loads_nothing_and_never_reads_a_string_as_html(tmp_path: Path) -> None:
    page = render.render(extract.payload(tmp_path, tmp_path))   # no run and no facility: still a page
    assert set(re.findall(r"https?://[^\s\"'`)]+", page)) == {"http://www.w3.org/2000/svg"}   # a name, never fetched
    assert set(re.findall(r"url\(([^)]*)\)", page)) == {"#hatch"}
    for banned in ("innerHTML", "outerHTML", "insertAdjacentHTML", "document.write", "DOMParser", "eval(", "new Function", "fetch(", "XMLHttpRequest",
                   "WebSocket", "EventSource", "sendBeacon", "import(", "@import", "<link", "<iframe", "<img", " src="):
        assert banned not in page, banned


def test_the_colours_are_the_product_dashboards() -> None:
    def tokens(css: str) -> list[dict]:
        return [dict(re.findall(r"(--[\w-]+):([^;}]+)", block)) for block in re.findall(r"\.viz-root\{(color-scheme[^}]*)\}", css)]

    ours, theirs = (tokens(p.read_text()) for p in (ASSETS / "view.css", Path(dashboard.__file__).parent / "dashboard_page" / "core.css"))
    assert len(ours) == len(theirs) == 3   # light; dark by the system's setting; dark by the button
    for mine, product in zip(ours, theirs, strict=True):
        shared = mine.keys() & product.keys()
        assert len(shared) >= 14 and {k: mine[k] for k in shared} == {k: product[k] for k in shared}
    assert ours[1] == ours[2]


def test_no_text_is_smaller_than_12px() -> None:
    sizes = [float(x) for x in re.findall(r"font(?:-size)?:(?:\d+ )?([\d.]+)px", (ASSETS / "view.css").read_text())]
    assert len(sizes) > 20 and min(sizes) >= 12


@needs_node
def test_folded_waits_never_take_more_than_half_of_the_timeline() -> None:
    """A run has had 23 waits. Each folded one takes the same room, and in a narrow pane all of them would take more than there
    is: time then ran backwards."""
    waits = [[100 * k + 10, 100 * k + 40 + k] for k in range(19)]   # the later, the longer
    widths = [50, 59, 60, 119, 120, 300, 477, 570, 571, 1100, 1700]
    scales = js(f"{widths}.map((w) => scaleOf(0, 1900, w, {waits}))", "timeline.js")
    ends = js(f"{widths}.map((w) => {{ const s = scaleOf(0, 1900, w, {waits}); return [s.x(0), s.x(1900), s.t(0), s.t(w)]; }})", "timeline.js")
    for width, scale, (x0, x1, t0, t1) in zip(widths, scales, ends, strict=True):
        gaps, places = [p for p in scale["pieces"] if p.get("gap")], [x for p in scale["pieces"] for x in (p["x0"], p["x1"])]
        assert scale["per"] > 0 and places == sorted(places), width
        assert (x0, x1, t0, t1) == (0, pytest.approx(width), 0, pytest.approx(1900)), width
        assert len(gaps) == min(19, int(width / 2 / 30)) and [[p["t0"], p["t1"]] for p in gaps] == waits[19 - len(gaps):], width   # the longest, in order
    assert not js("scaleOf(10, 40, 600, [[10, 40]]).pieces.filter((p) => p.gap)", "timeline.js")   # the wait is all there is to see


@needs_node
def test_a_phase_that_a_script_made_is_one_whatever_the_script_drove() -> None:
    assert js("['script', 'script@previous', 'claude', 'a-script', '', null].map(scripted)", "timeline.js") == [True, True, False, False, False, False]


@needs_node
def test_no_script_hides_a_name_that_all_of_them_share() -> None:
    """The four scripts are one scope: a local `place` once hid the function that says where a run was, and every row of
    the table said a number instead."""
    source = {n: (ASSETS / n).read_text() for n in render.SCRIPTS}
    shared = {m for s in source.values() for m in re.findall(r"^(?:function|const|let) (\w+)", s, re.M)}
    hidden = []
    for name, s in source.items():
        for line in re.sub(r"^(?:function|const|let) \w+", "", s, flags=re.M).splitlines():
            made = " ".join(re.findall(r"\b(?:const|let) ([^;]*)", line))
            given = " ".join(a or b for a, b in re.findall(r"\(([\w, \[\]{}]*)\) =>|\b(\w+) =>", line))
            names = set(re.findall(r"(?:^|, )[\[{]?(\w+)[\]}]?(?= =|,|$)", made)) | set(re.findall(r"\w+", given))
            hidden += [f"{name}: {x}" for x in names & shared]
    assert not hidden


def test_the_scripts_parse(tmp_path: Path) -> None:
    page = render.render(extract.payload(tmp_path, tmp_path))
    script = tmp_path / "page.js"
    script.write_text(page.rsplit("<script>", 1)[1].split("</script>")[0])
    done = subprocess.run(["node", "--check", str(script)], capture_output=True, text=True, timeout=60)
    assert done.returncode == 0, done.stderr


# ---- the command and its server --------------------------------------------------------------------------------------

def test_the_command_writes_one_page_of_the_runs_named(tmp_path: Path, capsys: pytest.CaptureFixture) -> None:
    for n in (1, 2):
        Bundle(tmp_path / "runs", f"scenario_{n}", n).write()
    out = tmp_path / "new" / "page.html"
    assert commands.main(["view", "*scenario_1", "--runs-dir", str(tmp_path / "runs"), "--out", str(out)]) == 0
    assert capsys.readouterr().out.strip() == str(out)
    assert "scenario_1" in out.read_text() and "scenario_2" not in out.read_text()
    assert cli.main(["--runs-dir", str(tmp_path / "runs")]) == 0 and "scenario_2" in (tmp_path / "runs" / "view.html").read_text()
    assert cli.main(["no_such_run", "--runs-dir", str(tmp_path / "runs")]) == 1 and "no_such_run" in capsys.readouterr().err


def test_serve_and_out_are_not_taken_together(tmp_path: Path) -> None:
    with pytest.raises(SystemExit) as stop:
        cli.main(["--serve", "--out", str(tmp_path / "x.html")])
    assert stop.value.code == 2


@contextmanager
def served(page: Callable[[], str]) -> Iterator[Callable[..., tuple[int, str, dict[str, str]]]]:
    """A server of `page`, as what asks it for a path under a host's name: the status, the body and the headers."""
    httpd = render.server(page, 0)
    assert httpd.server_address[0] == "127.0.0.1"
    thread = threading.Thread(target=httpd.serve_forever, daemon=True)
    thread.start()

    def get(host: str = "localhost", path: str = "/") -> tuple[int, str, dict[str, str]]:
        c = HTTPConnection("127.0.0.1", httpd.server_address[1], timeout=10)
        try:
            c.putrequest("GET", path, skip_host=True)
            if host:
                c.putheader("Host", host)
            c.endheaders()
            answer = c.getresponse()
            return answer.status, answer.read().decode(), dict(answer.getheaders())
        finally:
            c.close()

    try:
        yield get
    finally:
        httpd.shutdown()
        httpd.server_close()
        thread.join(timeout=10)


def test_a_load_that_fails_says_so_and_the_next_one_is_made_again(capfd: pytest.CaptureFixture) -> None:
    loads: list[Exception | str] = [ValueError("in /home/someone/<b>runs</b>"), "cut \ud83d", "<p>fine</p>"]

    def page() -> str:
        now = loads.pop(0)
        if isinstance(now, Exception):
            raise now
        return now

    with served(page) as get:
        for name in ("ValueError", "UnicodeEncodeError"):   # it could not be made; made, it could not be sent
            code, body, headers = get()
            assert (code, headers["Cache-Control"], headers["Content-Type"]) == (500, "no-store", "text/html; charset=utf-8")
            assert name in body and "Traceback" not in body and "someone" not in body and not re.search(r"https?://| src=|<link|<script", body)
        assert get()[:2] == (200, "<p>fine</p>")
    assert "Traceback" not in capfd.readouterr().err


def test_the_server_answers_this_machine_by_its_own_name_only() -> None:
    made: list[int] = []
    with served(lambda: made.append(1) or f"<p>load {len(made)}</p>") as ask:
        def get(*a: str) -> tuple[int, str]:
            return ask(*a)[:2]

        assert get("127.0.0.1:1234") == (200, "<p>load 1</p>") and get("LOCALHOST") == (200, "<p>load 2</p>")   # read again at each load
        for other in ("evil.example", "evil.example:8766", "127.0.0.1.evil.example", "", "0.0.0.0", "[::1]"):
            status, body = get(other)
            assert status == 403 and "load" not in body, other
        assert get("localhost", "/record.json")[0] == 404 and len(made) == 2
