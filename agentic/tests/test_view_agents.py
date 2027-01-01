"""The agents that were started in a run, on the runs page: each has a lane of its own, on the run's clock and under the
agent that started it. Every bundle here is made up, as in test_view.py."""
from __future__ import annotations

import json
import os
import re
from pathlib import Path
from typing import Any

import pytest

from agentic.tests._support import ASSETS, HOSTILE, START, Bundle, block_up, js, needs_node
from agentic.view import extract, render

WORDS = "const own = (o, k) => Object.hasOwn(o, k), clock = String, span = (s) => s + ' s', plural = (n, one) => n + ' ' + one + (n === 1 ? '' : 's'), S = {};"
NO_BROWSER = f"const document = {{createElement: () => ({{getContext: () => ({{measureText: (s) => ({{width: 6 * s.length}})}})}})}}; {WORDS}"


class Child(Bundle):
    """An agent that was started `at` seconds into a run that is written already. Its own stamps begin at 0."""

    def __init__(self, run: Path, name: str, at: float = 10, parent: str = "orchestrator", role: str = "worker", **said: object) -> None:
        super().__init__(run, name)
        self.path, self.at = run / "agents" / name, at
        self.said: dict[str, Any] = {"agent_id": name, "parent_agent_id": parent, "role": role, "swarm_id": None, "handles": [], "outcome": "success", "result": "Done.",
                                     "peak_input_tokens": 41234, "turns": 17, "usage": {"input_tokens": 90000, "output_tokens": 800}, "started_at": START + at, **said}

    def write(self) -> Path:
        self.path.mkdir(parents=True)
        (self.path / "agent.json").write_text(json.dumps({"ended_at": START + self.at + self.end, **self.said}))
        (self.path / "messages.jsonl").write_text("".join(json.dumps(r) + "\n" for r in self.rows))
        return self.path


def orchestrated(folder: Path, name: str = "a_run", stamps: bool = True) -> Path:
    """A run of 200 s whose agent started others."""
    b = Bundle(folder, name, stamps=stamps)
    b.call("spawn_agent", {"name": "compute-lead", "role": "swarm_lead", "task": "Sweep it."}, "All 8 passed.", 10, 190)
    b.say("The sweep is done.", 200)
    b.record["final"] = {"usage": {"peak_input_tokens": 83120}}
    return b.write()


def worker(run: Path, name: str, at: float = 10, parent: str = "orchestrator", **said: object) -> Path:
    """One of its agents, with two calls."""
    c = Child(run, name, at, parent, **said)
    c.call("run_shell", {"command": "make check"}, {"phase": "complete", "exit_code": 0, "stdout": "ok"}, 2, 5)
    c.call("run_shell", {"command": "make bench"}, {"phase": "complete", "exit_code": 2, "stderr": "no rule"}, 6, 9.5)
    return c.write()


# ---- a run that started none -----------------------------------------------------------------------------------------

def test_a_run_that_started_no_agent_reads_as_it_did_before_there_were_any(tmp_path: Path) -> None:
    """`BEFORE` is what the extractor gave for this bundle before it knew of agents, key for key and in the same order."""
    b = Bundle(tmp_path, "one_agent")
    b.call("connect_facility", {"facility": "north"}, {"phase": "ready"}, 1, 2)
    block_up(b)
    b.call("run_shell", {"command": "hostname"}, {"phase": "complete", "task_id": "t-1", "exit_code": 0, "stdout": "n1", "block_state": "warm"}, 31, 33.5)
    b.say("It ran on n1.", 35)
    b.record["final"] = {"usage": {"input_tokens": 900, "output_tokens": 30, "peak_input_tokens": 800}}   # said, but there is no one to tell it from
    got = b.read()
    assert json.dumps(got) == json.dumps(BEFORE)
    (b.path / "agents").mkdir()
    (b.path / "agents" / "notes.txt").write_text("no agent")
    assert json.dumps(extract.run(b.path)) == json.dumps(BEFORE)   # a folder with no agent in it


@needs_node
def test_a_run_that_started_no_agent_has_the_rows_it_had(tmp_path: Path) -> None:
    rows = js(f"rowsOf({json.dumps({**BEFORE, 'tracks': []})})", "timeline.js", NO_BROWSER)
    assert [(w["name"], w["sub"]) for w in rows] == [("Agent", "4 calls")]
    assert [(i["step"], i["title"], i["lane"]) for i in rows[0]["items"]][:2] == [("c0", "Call 0: connect_facility", 0), ("c1", "Call 1: ensure_endpoint_up", 0)]


# ---- the agents it started -------------------------------------------------------------------------------------------

def test_each_agent_is_on_the_runs_clock_under_the_one_that_started_it(tmp_path: Path) -> None:
    run = orchestrated(tmp_path)
    worker(run, "a-late-worker", 60, "compute-lead")
    worker(run, "early-worker", 30, "compute-lead", turns=3, peak_input_tokens=9000)
    worker(run, "compute-lead", 11, role="swarm_lead")
    worker(run, "other-lead", 12, role="swarm_lead")
    worker(run, "its-worker", 20, "other-lead")
    r = extract.run(run)
    assert [(a["agent_id"], a["depth"], a["parent_agent_id"], a["role"]) for a in r["agents"]] == [
        ("compute-lead", 0, "orchestrator", "swarm_lead"), ("early-worker", 1, "compute-lead", "worker"), ("a-late-worker", 1, "compute-lead", "worker"),
        ("other-lead", 0, "orchestrator", "swarm_lead"), ("its-worker", 1, "other-lead", "worker")]
    early = r["agents"][1]
    assert (early["t0"], early["t1"], early["turns"], early["peak_input_tokens"], early["outcome"], early["result"]) == (30, 39.5, 3, 9000, "success", "Done.")
    assert [(c["i"], c["name"], c["t0"], c["t1"], c["command"], c["outcome"]) for c in early["calls"]] == [
        (0, "run_shell", 32, 35, "make check", "ok"), (1, "run_shell", 36, 39.5, "make bench", "ok")]
    assert early["calls"][1]["result"]["exit_code"] == 2 and not any(a["notes"] for a in r["agents"])
    assert r["peak_input_tokens"] == 83120 and r["wall"] == 200 and [c["name"] for c in r["calls"]] == ["spawn_agent"]


def ended_turn(b: Bundle, t: float, **usage: object) -> None:
    b.add({"__type__": "ResultMessage", "subtype": "success", "result": "Done.", "usage": usage}, t)


def test_a_record_with_no_peak_has_the_largest_of_the_turns_own(tmp_path: Path) -> None:
    """A run that was stopped has no usage in its `final`, and its messages have that of each turn that ended."""
    b = Bundle(tmp_path)
    b.call("spawn_agent", {"name": "lead"}, "Done.", 1, 30)
    for t, usage in ((31, {"peak_input_tokens": 700}), (40, {"peak_input_tokens": 5200, "input_tokens": 9000}), (50, {"peak_input_tokens": 900}), (60, {"input_tokens": 99})):
        ended_turn(b, t, **usage)
    b.record["final"] = {"usage": None}
    run = b.write()
    worker(run, "lead")
    assert extract.run(run)["peak_input_tokens"] == 5200
    (run / "record.json").write_text(json.dumps({**b.record, "final": {"usage": {"peak_input_tokens": 0}}}))
    assert extract.run(run)["peak_input_tokens"] == 0   # what the record says stands


def test_an_agent_whose_agent_json_cannot_be_read_has_its_peak_from_its_messages(tmp_path: Path) -> None:
    run = orchestrated(tmp_path)
    c = Child(run, "lead")
    c.call("run_shell", {"command": "ls"}, {"phase": "complete", "exit_code": 0}, 1, 2)
    ended_turn(c, 3, peak_input_tokens=4100)
    (c.write() / "agent.json").write_text('{"agent_id": "lead", "peak')
    [a] = extract.run(run)["agents"]
    assert a["peak_input_tokens"] == 4100 and a["turns"] is None


def test_what_the_agents_were_told_of_the_cluster_is_on_the_runs_tracks(tmp_path: Path) -> None:
    """The run's own agent asked for the swarm, and only the agents that it started saw it run."""
    def swarm(state: str, node: str, worker: str | None = None) -> dict[str, Any]:
        return {"swarm": {"swarm_id": "swm-1", "state": state, "nodes": [{"node": 0, "host": "n1", "state": node, "worker": worker}]}}
    b = Bundle(tmp_path, "a_run")
    b.call("open_swarm", {"swarm_id": "swm-1"}, {"phase": "open", **swarm("open", "starting")}, 1, 2)
    b.call("spawn_agent", {"name": "lead", "role": "swarm_lead", "task": "Sweep it."}, "Done.", 10, 190)
    b.call("cancel", {"id": "swm-1"}, {"status": "down", "id": "swm-1"}, 191, 195)
    run = b.write()
    for name, at, state in (("lead", 10, "assigned"), ("second", 60, "lost")):   # (its `at`; the calls are 2 to 5 s on)
        c = Child(run, name, at)
        c.call("status", {"id": "swm-1"}, swarm("open", state, name), 2, 5)
        c.write()
    r = extract.run(run)
    [x] = r["tracks"]
    assert [(s["state"], s["t0"], s["t1"], s["call"]) for s in x["stretches"]] == [("queued", 1, 15, 0), ("running", 15, 195, "a0c0")]
    assert [(s["state"], s["t0"], s["t1"], s["call"]) for s in x["nodes"][0]["stretches"]] == [
        ("queued", 2, 15, 0), ("running", 15, 65, "a0c0"), ("lost", 65, 195, "a1c0")]
    assert (r["compute"]["state"], r["compute"]["lost"]) == ("stopped", 1)


def test_a_run_whose_agents_may_have_used_compute_is_not_said_to_have_used_none(tmp_path: Path) -> None:
    """Calls with no place on the run's clock are on no track."""
    run = orchestrated(tmp_path)
    assert extract.run(run)["compute"]["state"] == "none"
    worker(run, "lead", started_at=None)
    assert extract.run(run)["compute"] == {"state": "unknown", "label": "None by the orchestrator", "lost": 0}


def test_an_agents_long_texts_are_cut_as_the_runs_own_are(tmp_path: Path) -> None:
    run = orchestrated(tmp_path)
    c = Child(run, "lead", result="r" * 20_000)
    c.call("run_shell", {"command": "cat log"}, {"phase": "complete", "exit_code": 0, "stdout": "x" * 20_000}, 1, 2)
    c.write()
    [a] = extract.run(run)["agents"]
    for text in (a["result"], a["calls"][0]["result"]["stdout"]):
        assert len(text) < extract.LONGEST + 100 and "12,000 more characters" in text


# ---- an agent whose files are not whole ------------------------------------------------------------------------------

def broken(run: Path, name: str, agent_json: str | None = None, rows: str | None = None, **said: object) -> dict[str, Any]:
    """What the page is given of one agent with that in its files; the one beside it must be read in any case."""
    folder = worker(run, name, **said)
    for file, text in (("agent.json", agent_json), ("messages.jsonl", rows)):
        if text is not None:
            (folder / file).write_text(text)
    worker(run, "whole", 50)
    r = extract.run(run)
    assert "unread" not in r or not r["unread"]
    found = {a["agent_id"]: a for a in r["agents"]}
    assert len(found) == 2 and found["whole"]["notes"] == [] and len(found["whole"]["calls"]) == 2
    return found[name]


@pytest.mark.parametrize("text", ["", '{"agent_id": "bad", "turns"', "[1, 2]", "null"])
def test_an_agent_json_that_cannot_be_read_leaves_the_agents_calls(tmp_path: Path, text: str) -> None:
    a = broken(orchestrated(tmp_path), "bad", text)
    assert [c["command"] for c in a["calls"]] == ["make check", "make bench"]
    assert a["role"] is a["turns"] is a["peak_input_tokens"] is a["t0"] is a["calls"][0]["t0"] is None
    assert a["notes"][0].startswith("Its agent.json could not be read (") and "does not say when it started" in a["notes"][1]


def test_a_file_that_is_not_there_is_said(tmp_path: Path) -> None:
    run = orchestrated(tmp_path)
    (run / "agents" / "empty").mkdir(parents=True)
    [a] = extract.run(run)["agents"]
    assert a["calls"] == [] and [n for n in a["notes"] if "(there is none)" in n] == [
        "Its agent.json could not be read (there is none).", "Its messages.jsonl could not be read (there is none)."]


def test_a_last_line_that_was_cut_leaves_those_before_it(tmp_path: Path) -> None:
    run = orchestrated(tmp_path)
    whole = (worker(run, "first") / "messages.jsonl").read_text()
    a = broken(orchestrated(tmp_path / "other"), "bad", rows=whole[:-40])
    assert [(c["command"], c["t1"]) for c in a["calls"]] == [("make check", 15), ("make bench", None)]
    assert a["calls"][1]["outcome"] == "unanswered" and a["notes"] == ["1 line of its messages.jsonl could not be read."]


@pytest.mark.parametrize("rows", ['{"__type__": "AssistantMessage", "content": [{"__type__": "ToolUseBlock", "id": [], "name": 3, "input": "x"}]}\n', "[1]\n7\n", "\n"])
def test_rows_of_another_shape_do_not_break_the_page(tmp_path: Path, rows: str) -> None:
    a = broken(orchestrated(tmp_path), "bad", rows=rows)
    assert a["turns"] == 17 and a["calls"] == []


def test_calls_with_no_stamps_are_kept_without_a_time(tmp_path: Path) -> None:
    run = orchestrated(tmp_path)
    c = Child(run, "lead")
    c.stamps, c.rows = False, []
    c.call("run_shell", {"command": "ls"}, {"phase": "complete", "exit_code": 0}, 1, 2)
    c.write()
    [a] = extract.run(run)["agents"]
    assert a["t0"] == 10 and a["calls"][0]["command"] == "ls" and a["calls"][0]["t0"] is None and a["notes"] == ["Its calls have no time stamps."]


@pytest.mark.parametrize(("started", "why"), [(None, "does not say when it started"), ("soon", "does not say when it started"), (True, "does not say when it started"),
                                              (START * 1000, "outside of the run's time"), (0, "outside of the run's time")])
def test_a_start_that_cannot_be_right_gives_no_time(tmp_path: Path, started: object, why: str) -> None:
    """Milliseconds for seconds would make the axis of the whole run a thousand years long."""
    a = broken(orchestrated(tmp_path), "bad", json.dumps({"started_at": started, "ended_at": START + 20, "turns": 4}))
    assert a["t0"] is a["t1"] is a["calls"][0]["t0"] is None and a["turns"] == 4 and why in a["notes"][0]


WRONG_END = "Its agent.json has it end before it started or after the run did"


@pytest.mark.parametrize(("ended", "why"), [(None, "When it ended is not recorded"), (START - 5, WRONG_END), (START + 8, WRONG_END), (START + 260, WRONG_END),
                                            (START * 1000, WRONG_END)])
def test_an_end_that_is_not_recorded_or_cannot_be_right_is_the_last_call(tmp_path: Path, ended: object, why: str) -> None:
    a = broken(orchestrated(tmp_path), "bad", json.dumps({"started_at": START + 10, "ended_at": ended}))
    assert (a["t0"], a["t1"], a["notes"]) == (10, 19.5, [f"{why}: it is shown up to its last call."])


@pytest.mark.parametrize(("started", "ended", "shown"), [(150, 200.04, (150, 200)), (30, 29.98, (30, 30)), (-0.04, 20, (0, 20)), (200.02, 200.05, (200, 200))])
def test_a_time_that_rounding_put_outside_of_the_run_is_moved_to_its_edge(tmp_path: Path, started: float, ended: float, shown: tuple[float, float]) -> None:
    """record.json keeps tenths of a second of when the run began and ended, and agent.json has the whole of it."""
    run = orchestrated(tmp_path)
    Child(run, "lead", started, ended_at=START + ended).write()
    [a] = extract.run(run)["agents"]
    assert ((a["t0"], a["t1"]), a["notes"]) == (shown, [])


@pytest.mark.parametrize("ended", [START + 200.04, None])
def test_no_call_of_an_agent_goes_past_the_runs_end_by_rounding(tmp_path: Path, ended: float | None) -> None:
    run = orchestrated(tmp_path)
    worker(run, "lead", 190.54, ended_at=ended)
    r = extract.run(run)
    [a] = r["agents"]
    assert (r["wall"], a["t1"], a["calls"][1]["t0"], a["calls"][1]["t1"]) == (200, 200, 196.54, 200)


def test_a_run_whose_own_beginning_is_not_known_gives_its_agents_no_time(tmp_path: Path) -> None:
    b = Bundle(tmp_path)
    b.call("spawn_agent", {"name": "lead"}, "Done.", 1, 30)
    b.record["server"] = {"processes": []}
    run = b.write()
    worker(run, "lead")
    [a] = extract.run(run)["agents"]
    assert a["t0"] is None and len(a["calls"]) == 2 and "when the run itself began is not recorded" in a["notes"][0]


def test_a_run_with_no_stamps_still_has_its_agents(tmp_path: Path) -> None:
    run = orchestrated(tmp_path, stamps=False)
    worker(run, "lead")
    r = extract.run(run)
    assert not r["timed"] and r["agents"][0]["turns"] == 17 and len(r["agents"][0]["calls"]) == 2


# ---- who started it, and whose files are read ------------------------------------------------------------------------

def test_an_agent_has_its_folders_name_whatever_its_file_calls_it(tmp_path: Path) -> None:
    run = orchestrated(tmp_path)
    worker(run, "lead", agent_id="../../../secret")
    worker(run, "twin", 20, agent_id="lead")
    a, b = extract.run(run)["agents"]
    assert (a["agent_id"], a["notes"]) == ("lead", ["Its agent.json calls it ../../../secret."])
    assert (b["agent_id"], b["notes"]) == ("twin", ["Its agent.json calls it lead."]) and len(b["calls"]) == 2


def test_an_agent_whose_parent_is_not_in_the_bundle_is_shown_and_it_is_said(tmp_path: Path) -> None:
    run = orchestrated(tmp_path)
    worker(run, "stray", parent="gone-lead")
    worker(run, "orchestrator", 20)   # a name that is the top agent's: its own parent, were it read as one
    a, b = extract.run(run)["agents"]
    assert (a["depth"], a["notes"]) == (0, ["The agent that started it, gone-lead, has no folder in the bundle."])
    assert (b["agent_id"], b["depth"], b["notes"]) == ("orchestrator", 0, [])


def test_agents_that_started_one_another_are_each_shown_once(tmp_path: Path) -> None:
    run = orchestrated(tmp_path)
    for name, parent, at in (("a", "b", 10), ("b", "a", 20), ("c", "b", 30), ("self", "self", 40), ("lead", "orchestrator", 50)):
        worker(run, name, at, parent)
    agents = extract.run(run)["agents"]
    assert [(a["agent_id"], a["depth"]) for a in agents] == [("lead", 0), ("a", 0), ("b", 1), ("c", 2), ("self", 0)]
    assert [a["agent_id"] for a in agents if a["notes"]] == ["a", "self"]


@pytest.mark.parametrize("link", ["agents", "agents/lead", "agents/lead/agent.json", "agents/lead/messages.jsonl"])
def test_a_link_out_of_the_bundle_is_not_followed(tmp_path: Path, link: str) -> None:
    """A bundle may come from somewhere else: what its links name on this machine is not its to show."""
    outside = worker(orchestrated(tmp_path / "another"), "lead", result="SECRET", role="SECRET")
    (outside / "messages.jsonl").write_text((outside / "messages.jsonl").read_text().replace("make check", "SECRET"))
    run = orchestrated(tmp_path / "runs")
    folder = run / "agents" / "lead"
    if link.count("/") == 2:
        worker(run, "lead")
        (run / link).unlink()
    else:
        (run / link).parent.mkdir(exist_ok=True)
    (run / link).symlink_to({"agents": outside.parent, "agents/lead": outside}.get(link, outside / folder.joinpath(link).name))
    r = extract.run(run)
    assert "SECRET" not in json.dumps(r)
    if link == "agents":
        assert "agents" not in r
    else:
        assert r["agents"][0]["agent_id"] == "lead" and "a link that leads out of the bundle" in " ".join(r["agents"][0]["notes"])


def test_a_pipe_in_a_files_place_is_not_waited_on(tmp_path: Path) -> None:
    run = orchestrated(tmp_path)
    folder = worker(run, "lead")
    (folder / "messages.jsonl").unlink()
    os.mkfifo(folder / "messages.jsonl")
    assert extract.run(run)["agents"][0]["calls"] == []


# ---- the page --------------------------------------------------------------------------------------------------------

def test_what_a_started_agent_wrote_cannot_end_the_data_or_become_a_tag(tmp_path: Path) -> None:
    run = orchestrated(tmp_path / "runs")
    c = Child(run, "lead", role=HOSTILE, parent=HOSTILE, result=HOSTILE, outcome=HOSTILE, agent_id=HOSTILE)
    c.call("run_shell", {"command": HOSTILE}, HOSTILE, 1, 2)
    c.write()
    page = render.render(extract.payload(tmp_path / "runs", tmp_path))
    assert page.count("<script") == page.count("</script>") == 2 and "<img" not in page and "\u2028" not in page
    [a] = json.loads(re.search(r'id="view-data">(.*?)</script>', page, re.S).group(1))["runs"][0]["agents"]
    assert a["result"] == a["calls"][0]["command"] == HOSTILE and " ".join(HOSTILE.split()) == a["role"] == a["outcome"]


def laid_out(run: Path, shut: str = "") -> list[dict[str, Any]]:
    r = extract.run(run)
    for a in r["agents"]:
        a["shut"] = a["agent_id"] == shut
    return js(f"rowsOf({json.dumps(r)})", "timeline.js", NO_BROWSER)


@needs_node
def test_a_lane_says_who_the_agent_is_and_its_marks_open_its_calls(tmp_path: Path) -> None:
    run = orchestrated(tmp_path)
    worker(run, "lead", 11, role="swarm_lead")
    worker(run, "hand", 30, "lead", outcome="error_max_turns")
    top, lead, hand, commands = laid_out(run)
    assert top["name"] == "orchestrator" and top["sub"] == "1 call, peak 83K"
    assert lead["name"] == "lead" and lead["sub"] == "peak 41K · 17 turns" and "swarm_lead, started by orchestrator\n17 turns\npeak 41,234 tokens" in lead["title"]
    assert [(i["step"], i["t0"], i["t1"], i["lane"]) for i in lead["items"]] == [("a0", 11, 20.5, 0), ("a0c0", 13, 16, 1), ("a0c1", 17, 20.5, 1)]
    assert lead["items"][1]["title"] == "lead, call 0: run_shell"
    assert hand["icon"] == "failed" and hand["sub"].startswith("failed · ") and "error_max_turns" in hand["title"] and hand["items"][1]["step"] == "a1c0"
    assert commands["name"] == "Commands" and [i["step"] for i in commands["items"]] == ["a0c0", "a0c1", "a1c0", "a1c1"]


@needs_node
def test_a_lane_that_is_shut_has_its_agents_life_alone_and_hides_those_it_started(tmp_path: Path) -> None:
    run = orchestrated(tmp_path)
    worker(run, "lead", 11)
    worker(run, "hand", 30, "lead")
    worker(run, "second", 40)
    assert [w["name"] for w in laid_out(run)] == ["orchestrator", "lead", "hand", "second", "Commands"]
    rows = laid_out(run, "lead")
    assert [(w["name"], len(w["items"]), w["lanes"]) for w in rows[:-1]] == [("orchestrator", 1, 1), ("lead", 1, 1), ("second", 3, 2)]
    assert rows[2]["items"][1]["step"] == "a2c0"   # a step keeps its name, whatever is shut


@needs_node
def test_an_agent_with_no_time_has_a_lane_with_nothing_drawn(tmp_path: Path) -> None:
    run = orchestrated(tmp_path)
    worker(run, "lead", started_at=None, ended_at=None)
    [_, lead] = laid_out(run)
    assert lead["items"] == [] and lead["icon"] == "risk" and lead["sub"] == "incomplete · peak 41K · 17 turns"
    assert "does not say when it started" in lead["title"]


# As much of a page's elements as the story needs to be made of: what each is in, and whether it is open or hidden.
ELEMENTS = """
class Element {
  constructor(tag, attrs, kids) { Object.assign(this, {tagName: tag.toUpperCase(), hidden: false, open: false, scrollTop: 0, parentElement: null, ...attrs, classList: {add() {}, remove() {}}}); this.append(kids); }
  append(...kids) { for (const k of kids.flat(Infinity)) if (k instanceof Element) k.parentElement = this; }
  closest(tag) { return this.tagName === tag.toUpperCase() ? this : this.parentElement && this.parentElement.closest(tag); }
  getBoundingClientRect() { return {top: 0}; }
  replaceChildren() {}
}
const made = [], el = (tag, attrs, ...kids) => { made.push(new Element(tag, attrs, kids)); return made[made.length - 1]; };
const icon = () => "", chip = icon, broken = icon, DATA = {runsDir: "runs"};
let stretch = null;
const zoomed = () => stretch;
"""


@needs_node
def test_a_call_that_is_picked_is_in_sight_with_the_agent_it_is_of(tmp_path: Path) -> None:
    """The story is zoomed to a time when the agent was at work no more, and one of its calls is picked in the timeline."""
    run = orchestrated(tmp_path)
    worker(run, "lead", 11)
    worker(run, "second", 30)
    shown = """(() => {
      const s = story(RUN), by = (id) => made.find((x) => x.id === "step-" + id), seen = [];
      const look = () => seen.push(["a0", "a0c1", "a0c0", "a1"].map((id) => !by(id).hidden).concat(by("a0c1").parentElement.closest("details").open));
      stretch = [100, 150]; s.zoom(); look();
      s.pick("a0c1", true); look();
      return seen;
    })()""".replace("RUN", json.dumps(extract.run(run)))
    away, picked = js(shown, "story.js", f"{NO_BROWSER}\n{ELEMENTS}\n{(ASSETS / 'timeline.js').read_text()}")
    assert away == [False, False, False, False, False]
    assert picked == [True, True, False, False, True]   # the agent and that call alone, and the list of its calls is open


BEFORE: dict[str, Any] = {
    "id": "1800000000-0-one_agent", "scenario": "one_agent", "what": None, "operator": "claude", "model": "a/model", "persona": None, "scheduler": None,
    "commit": None, "at": 1800000000.0, "verdict": "OK", "why": None, "prompt": None, "goal": None, "facility": "north", "target": "facility",
    "route": "personal", "timed": True, "wall": 35.0, "phases": [], "calls": [{"i": 0, "name": "connect_facility", "kind": "tool", "phase": 0, "t0": 1.0,
    "t1": 2.0, "outcome": "ok", "summary": "phase: ready", "shape": None, "command": None, "output": None, "notice": None, "server": None,
    "input": {"facility": "north"}, "result": {"phase": "ready"}}, {"i": 1, "name": "ensure_endpoint_up", "kind": "tool", "phase": 0, "t0": 10.0,
    "t1": 15.0, "outcome": "ok", "summary": "status: provisioning", "shape": "compute", "command": None, "output": None, "notice": None, "server": None,
    "input": {"facility": "north", "confirm_spend": True}, "result": {"status": "provisioning", "block_state": "provisioning"}}, {"i": 2,
    "name": "ensure_endpoint_up", "kind": "tool", "phase": 0, "t0": 25.0, "t1": 30.0, "outcome": "ok", "summary": "status: up", "shape": "compute",
    "command": None, "output": None, "notice": None, "server": None, "input": {"facility": "north"}, "result": {"status": "up", "block_state": "warm",
    "block_job_id": "7", "partition": "main"}}, {"i": 3, "name": "run_shell", "kind": "tool", "phase": 0, "t0": 31.0, "t1": 33.5, "outcome": "ok",
    "summary": "phase: complete · exit_code: 0", "shape": "compute", "command": "hostname", "output": "n1", "notice": None, "server": None,
    "input": {"command": "hostname"}, "result": {"phase": "complete", "task_id": "t-1", "exit_code": 0, "stdout": "n1", "block_state": "warm"}}],
    "texts": [{"text": "It ran on n1.", "t": 35.0, "after": 4, "phase": 0}], "dialogue": [], "order": [["call", 0], ["call", 1], ["call", 2], ["call",
    3], ["text", 0]], "hooks": [], "marks": [], "tracks": [{"kind": "block", "id": "block 1", "facility": "north", "facts": {"job": "7",
    "queue": "main"}, "end": None, "stretches": [{"state": "queued", "t0": 10.0, "t1": 30.0, "words": "", "call": 1, "open": False}, {"state": "running",
    "t0": 30.0, "t1": 35.0, "words": "", "call": 2, "open": True}], "rows": [], "nodes": []}, {"kind": "command", "id": "t-1", "facility": "north",
    "facts": {"command": "hostname", "calls": [3], "seen": 33.5, "exit_code": 0}, "end": "done", "stretches": [{"state": "running", "t0": 31.0,
    "t1": 33.5, "words": "", "call": 3, "open": False}], "rows": [], "nodes": []}], "compute": {"state": "left", "label": "1 block · left up",
    "lost": 0}, "spend": None, "tokens": {"input": 900, "output": 30}, "checks": [], "unread": None,
}
