"""What the page shows, read from the stored runs (`agentic/runs/<id>/`) and from the `facility-status` branch.

Nothing here is written by hand about a run or a facility, so nothing can go stale: a run is its bundle, read as the
graders read it (`regrade.bundle_trace`, so call 5 is the call 5 of a grader's detail), and a facility's row is what
`live/` last published. What a bundle does not say is None, and the page says that it is not known.

Times are seconds since the run began: since its agent's session or its MCP server started, whichever the bundle has.
"""
from __future__ import annotations

import json
import math
import re
import subprocess
import time
from collections.abc import Callable, Iterable, Sequence
from datetime import UTC, datetime
from fnmatch import fnmatchcase
from pathlib import Path
from typing import Any

from agentic.harness import regrade
from agentic.harness.checks.invariants import NOT_MADE, ToolCall, Trace, _billed_start_idxs, is_mcp_name
from agentic.harness.operators.trace_adapter import insert_interjections, trace_from_rows
from agentic.view.tracks import Step, Used, number, shape

NEWEST = 100         # runs on the page when the command names none
LONGEST = 8000       # characters kept of one text of a call's answer: the rest stays in the bundle
STATUS_BRANCH = "facility-status"
TOP = "orchestrator"   # what a run's own agent is called by the agents that it started

# Checks that are about the start of a billed block, and may name no call: they are shown at the first one.
_ABOUT_THE_START = frozenset({"spend_follows_question", "quote_before_spend", "partitions_offered", "partition_provisioned_compute",
                              "spend_not_unprompted"})
_NAMES_A_CALL = re.compile(r"\bcalls? \(?(\d+)")
_NAMES_CALLS = re.compile(r"\b(?:calls?|at) \[([\d, ]+)\]")
_LISTS_CALLS = re.compile(r"[\[,] ?\((\d+), ['\"]")          # [(13, 'compute', 'B'), (14, …)]
_CANCELLED = re.compile(r"JOB (\S+) ON (\S+) CANCELLED AT (\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d)")


# ---- small readers ---------------------------------------------------------------------------------------------------

def _object(x: Any) -> dict[str, Any]:
    return x if isinstance(x, dict) else {}


def _writable(x: Any) -> Any:
    """`x` without what no page can hold: JSON has no NaN or infinity, though Python reads and writes them, and half of a
    character that was cut in two cannot be written to a file."""
    if isinstance(x, str):
        return x if x.isascii() else x.encode("utf-8", "replace").decode("utf-8")
    if isinstance(x, float):
        return x if math.isfinite(x) else None
    if isinstance(x, dict):
        return {_writable(k): _writable(v) for k, v in x.items()}
    return [_writable(v) for v in x] if isinstance(x, list) else x


def _epoch(x: Any) -> float | None:
    """An ISO time as an epoch: UTC when it names no zone."""
    try:
        at = datetime.fromisoformat(str(x).strip())
    except ValueError:
        return None
    return (at if at.tzinfo else at.replace(tzinfo=UTC)).timestamp()


def _clip(x: Any) -> Any:
    """`x` with each long text cut, and the cut said."""
    if isinstance(x, str) and len(x) > LONGEST:
        return f"{x[:LONGEST]}\n… {len(x) - LONGEST:,} more characters in the bundle's messages.jsonl"
    if isinstance(x, dict):
        return {str(k): _clip(v) for k, v in x.items()}
    return [_clip(v) for v in x] if isinstance(x, list) else x


def _blocks(row: Any) -> list[dict[str, Any]]:
    content = row.get("content") if isinstance(row, dict) else None
    return [b for b in content if isinstance(b, dict)] if isinstance(content, list) else []


def _peak(said: Any, rows: Iterable[Any]) -> float | None:
    """The longest prompt of one request, as the agent's own file has it (`said`); where it has none, the largest that the
    results of its turns say."""
    turns = (_object(m.get("usage")).get("peak_input_tokens") for m in rows if isinstance(m, dict) and m.get("__type__") == "ResultMessage")
    return peak if (peak := number(said)) is not None else max((n for x in turns if (n := number(x)) is not None), default=None)


# ---- a run's trace, on one clock -------------------------------------------------------------------------------------

def aligned(rows: list[Any]) -> list[Any]:
    """A chain's rows with each arrival stamp on its own row. `chain._combine` puts a marker row before each phase and
    none before its stamps, so a bundle of a labelled chain has every stamp too early in the file by the markers so far."""
    markers = [isinstance(m, dict) and "chain_phase" in m for m in rows]
    if not any(at and "__t__" in m for at, m in zip(markers, rows, strict=True)):
        return rows   # no chain, or one whose markers took no stamp
    stamps = iter([m.get("__t__") if isinstance(m, dict) else None for m in rows])
    out = []
    for marker, m in zip(markers, rows, strict=True):
        bare = {k: v for k, v in m.items() if k != "__t__"}
        t = None if marker else next(stamps)
        out.append(bare if t is None else {**bare, "__t__": t})
    return out


def _segments(rows: list[Any]) -> list[tuple[dict[str, Any], list[Any]]]:
    """Each phase's marker and its rows; a run of one session is one phase with no marker."""
    out: list[tuple[dict[str, Any], list[Any]]] = []
    for m in rows:
        if isinstance(m, dict) and "chain_phase" in m:
            out.append((m, []))
        else:
            if not out:
                out.append(({}, []))
            out[-1][1].append(m)
    return out


def _moved(t: float | None, by: float | None) -> float | None:
    return None if t is None or by is None else round(t + by, 3)


class Session:
    """A bundle's trace, with every stamp on one clock, and the epoch where that clock starts."""

    def __init__(self, bundle: Path, rec: dict[str, Any]) -> None:
        self.rows = aligned(regrade._rows(bundle))
        self.segments = _segments(self.rows)
        chain = bool(self.segments and self.segments[0][0])
        self.trace: Trace = regrade.chain_trace(self.rows) if chain else regrade.bundle_trace(bundle)
        server = rec.get("server") or {}
        self.started = [number(p.get("started_at")) for p in server.get("processes") or []]
        self.epoch = self.started[0] if self.started else self._journal_start(self.segments[0][1]) if self.segments else None
        self.starts = self._phase_starts()
        for c in self.trace.calls:
            shift = self.starts[c.phase] if c.phase < len(self.starts) else 0.0
            c.t_call, c.t_result = _moved(c.t_call, shift), _moved(c.t_result, shift)
        self.text_t = self._text_times()
        ended = number(server.get("run_ended_at"))
        stamps = [t for c in self.trace.calls for t in (c.t_call, c.t_result) if t is not None] + [t for t in self.text_t if t is not None]
        self.timed = any(c.t_call is not None for c in self.trace.calls)
        if ended is not None and self.epoch is not None and stamps:
            stamps.append(round(ended - self.epoch, 3))
        self.wall = max(stamps) if stamps else None

    def clock(self, epoch: Any) -> float | None:
        at = number(epoch)
        return None if at is None or self.epoch is None else round(at - self.epoch, 3)

    def outside(self, t: float) -> bool:
        """Whether `t` is further out of the run than rounding can put it: record.json keeps tenths of a second."""
        return not -1 <= t <= (math.inf if self.wall is None else self.wall + 1)

    def inside(self, t: float) -> float:
        """`t`, moved to the run's start or end where rounding put it past that; one further out is left as it is."""
        return t if self.outside(t) else max(0.0, t if self.wall is None else min(t, self.wall))

    @staticmethod
    def _journal_start(rows: list[Any]) -> float | None:
        """When the first hpc-bridge call of these rows started, by the server's clock: what a CLI's stamps count from."""
        return min((t for m in rows if isinstance(m, dict) and isinstance(m.get("journal"), dict) and "tool" in m["journal"]
                    if (t := number(m["journal"].get("ts"))) is not None), default=None)

    def _phase_starts(self) -> list[float]:
        """Where each phase's own stamps begin. An agent's session starts with its MCP server; a CLI's or a script's stamps
        count from its first hpc-bridge call. A phase whose start nothing recorded is put after the one before it."""
        phases = max(len(self.segments), self.trace.n_phases)
        out: list[float] = []
        for k in range(phases):
            journal = self._journal_start(self.segments[k][1]) if k < len(self.segments) else None
            at = self.clock(journal if journal is not None else self.started[k] if len(self.started) >= phases else None)
            before = max((t for c in self.trace.calls if c.phase == k - 1 for t in (c.t_call, c.t_result) if t is not None), default=0.0)
            out.append(at if at is not None else out[-1] + before if out else 0.0)
        return out

    def _text_times(self) -> list[float | None]:
        """When the agent said each of the trace's texts: the same blocks in the same order as trace_adapter reads them. A
        phase whose operator keeps no stream (the CLIs, the script) says no time for its own."""
        said: dict[int, list[float | None]] = {}
        session, phase = "", -1
        for k, (marker, rows) in enumerate(self.segments):
            for m in rows:
                if isinstance(m, dict) and m.get("subtype") == "init":
                    now = str((m.get("data") or {}).get("session_id") or "")
                    phase, session = (phase + 1, now) if now != session else (phase, session)
                if isinstance(m, dict) and m.get("__type__") == "AssistantMessage":
                    mine = k if marker else max(0, min(phase, len(self.starts) - 1))
                    at = number(m.get("__t__"))
                    said.setdefault(mine, []).extend(None if at is None else round(at + self.starts[mine], 3)
                                                     for b in _blocks(m) if b.get("__type__") == "TextBlock" and str(b.get("text") or "").strip())
        phases, texts = self.trace.text_phase, self.trace.texts
        of = phases if len(phases) == len(texts) else [0] * len(texts)
        known = {k: iter(times) for k, times in said.items() if len(times) == of.count(k)}
        return [next(known[k]) if k in known else None for k in of]


# ---- the calls -------------------------------------------------------------------------------------------------------

def _outcome(c: ToolCall) -> str:
    r = c.result
    if r is None:
        return "unanswered"
    text = str(r.get("text") or "")
    if text.startswith(NOT_MADE):
        return "not made"
    if "spend guard, and not sent to hpc-bridge" in text:
        return "held back"
    if r.get("is_error") or r.get("phase") == "failed" or r.get("status") == "refused" or r.get("phase") == "refused" \
            or text.startswith(("hpc-bridge error", "Error executing tool")):
        return "failed"
    return "ok"


def _one_line(text: Any, most: int = 200) -> str:
    s = " ".join(str(text).split())
    return s if len(s) <= most else s[:most - 1] + "…"


def _summary(c: ToolCall) -> str:
    """The answer's own one-line summary where it has one; else what it said."""
    r = c.result or {}
    if r.get("summary"):
        return str(r["summary"])
    if r.get("text"):
        return _one_line(r["text"])
    said = [f"{k}: {r[k]}" for k in ("phase", "status", "exit_code") if r.get(k) not in (None, "")]
    return " · ".join(said)


def _kind(c: ToolCall) -> str:
    if c.name == "user_interjection":
        return "said"
    if c.name == "AskUserQuestion":
        return "ask"
    return "tool" if is_mcp_name(c.raw_name) else "own"


def _calls(trace: Trace) -> list[dict[str, Any]]:
    out = []
    for i, c in enumerate(trace.calls):
        r = c.result or {}
        command = c.input.get("command")
        out.append({"i": i, "name": c.name, "kind": _kind(c), "phase": c.phase, "t0": c.t_call, "t1": c.t_result,
                    "outcome": _outcome(c), "summary": _summary(c), "shape": shape(c) if c.name in ("run_shell", "ensure_endpoint_up") else None,
                    "command": None if command is None else _clip(str(command)), "output": _clip(str(r.get("stdout") or "")) or None,
                    "notice": _clip(str(r.get("notice") or "")) or None, "server": c.server or None,
                    "input": _clip(c.input), "result": _clip(c.result)})
    return out


# ---- the agents it started -------------------------------------------------------------------------------------------

def _named(x: Any) -> str | None:
    return None if x in (None, "") else _one_line(x)


def _in_bundle(file: Path, bundle: Path) -> Path:
    """`file`, where it is one of the bundle's own. A link out of the bundle is not followed: what it names is no part of the run."""
    if not file.resolve().is_relative_to(bundle.resolve()):
        raise ValueError("it is a link that leads out of the bundle")
    if not file.is_file():
        raise ValueError("there is none")
    return file


def _agent(folder: Path, bundle: Path, session: Session) -> dict[str, Any]:
    """An agent that was started in the run, as far as its folder can be read; `notes` say what could not be. It has its
    folder's name, whatever its agent.json calls it: no other agent has that one, and nothing is opened by the other."""
    notes: list[str] = []
    said: dict[str, Any] = {}
    made: list[ToolCall] = []
    calls: list[dict[str, Any]] = []
    rows: list[Any] = []
    try:
        read = json.loads(_in_bundle(folder / "agent.json", bundle).read_text())
        if not isinstance(read, dict):
            raise ValueError("it is not a JSON object")
        said = read
    except Exception as exc:  # noqa: BLE001 - whatever is wrong with one agent's file, the run and its other agents are still shown
        notes.append(f"Its agent.json could not be read ({exc}).")
    if (other := _named(said.get("agent_id"))) not in (None, folder.name):
        notes.append(f"Its agent.json calls it {other}.")

    start, end = session.clock(said.get("started_at")), session.clock(said.get("ended_at"))
    missing = ("its agent.json does not say when it started" if number(said.get("started_at")) is None
               else "when the run itself began is not recorded" if start is None
               else "its agent.json has it start outside of the run's time" if session.outside(start)
               else None)
    if missing:
        notes.append(f"It has no place on the run's clock: {missing}.")
        start = None
    start = None if start is None else session.inside(start)
    wrong = start is not None and end is not None and (session.outside(end) or end < start - 1)
    end = None if start is None or end is None or wrong else max(start, session.inside(end))

    try:
        lines = _in_bundle(folder / "messages.jsonl", bundle).read_text().splitlines()
        rows = regrade._rows(folder)
        if cut := sum(bool(x.strip()) for x in lines) - len(rows):   # an agent that was killed leaves its last line cut
            notes.append(f"{cut} {'line' if cut == 1 else 'lines'} of its messages.jsonl could not be read.")
        trace = trace_from_rows(m for m in rows if isinstance(m, dict))
        if start is not None and trace.calls and all(c.t_call is None for c in trace.calls):
            notes.append("Its calls have no time stamps.")
        for c in trace.calls:
            c.t_call, c.t_result = (None if t is None else session.inside(t) for t in (_moved(c.t_call, start), _moved(c.t_result, start)))
        calls, made = _calls(trace), trace.calls
    except Exception as exc:  # noqa: BLE001 - as above
        notes.append(f"Its messages.jsonl could not be read ({exc}).")
    if start is not None and end is None:
        last = max([start, *(t for c in calls for t in (c["t0"], c["t1"]) if t is not None)])
        end = last if session.wall is None else min(last, session.wall)
        notes.append(("Its agent.json has it end before it started or after the run did" if wrong else "When it ended is not recorded") + ": it is shown up to its last call.")
    return {"agent_id": folder.name, "parent_agent_id": _named(said.get("parent_agent_id")), "role": _named(said.get("role")),
            "outcome": _named(said.get("outcome")), "result": None if said.get("result") is None else _clip(str(said["result"])),
            "peak_input_tokens": _peak(said.get("peak_input_tokens"), rows), "turns": number(said.get("turns")), "t0": start, "t1": end,
            "calls": calls, "made": made, "notes": notes}


def _agents(bundle: Path, session: Session) -> list[dict[str, Any]]:
    """The agents that the run's own agent started, and those that they started: each after the one that started it, `depth`
    deep, and else in the order they began."""
    home = bundle / "agents"
    if not home.is_dir() or not home.resolve().is_relative_to(bundle.resolve()):
        return []
    found = sorted((_agent(d, bundle, session) for d in home.iterdir() if d.is_dir()), key=lambda a: (a["t0"] is None, a["t0"] or 0.0, a["agent_id"]))
    left = {a["agent_id"]: a for a in found}
    above = {name: a["parent_agent_id"] if a["parent_agent_id"] in left and a["parent_agent_id"] != TOP else None for name, a in left.items()}
    for name, a in left.items():
        if above[name] is None and a["parent_agent_id"] not in (None, TOP):
            a["notes"].append(f"The agent that started it, {a['parent_agent_id']}, has no folder in the bundle.")
    todo = [(name, 0) for name, parent in above.items() if parent is None]
    out: list[dict[str, Any]] = []
    while left:
        if not todo:   # each of those left is under another of them: one has to be first
            name = next(iter(left))
            left[name]["notes"].append("Which agent started it is not clear: by their agent.json files, some of them started one another.")
            todo = [(name, 0)]
        name, depth = todo.pop(0)
        out.append({**left.pop(name), "depth": depth})
        todo[:0] = [(k, depth + 1) for k in left if above[k] == name]
    return out


# ---- what the user said ----------------------------------------------------------------------------------------------

def _questions(x: Any) -> list[dict[str, Any]]:
    return [q for q in x if isinstance(q, dict)] if isinstance(x, list) else []


def _dialogue(rec: dict[str, Any], trace: Trace, raw_to_seen: Callable[[int], int]) -> list[dict[str, Any]]:
    """Each exchange with the user, and where it belongs: an AskUserQuestion's answers at its call (matched by the
    question's own words), a prose reply after the calls and texts that came before it (`at`), and what the user made of
    the end. A prose reply whose place was not recorded says so (`at` None)."""
    asks = [(i, [str(q.get("question")) for q in _questions(c.input.get("questions"))])
            for i, c in enumerate(trace.calls) if c.name == "AskUserQuestion"]
    out = []
    for x in rec.get("dialogue") or []:
        questions = _questions(x.get("questions"))
        answers = x.get("answers") or {}
        kind, prose = str(x.get("kind") or ""), bool(questions and questions[0].get("prose"))
        entry: dict[str, Any] = {"kind": kind, "note": x.get("note") or None, "scripted": bool(x.get("scripted")), "call": None, "at": None, "t": None}
        if prose:
            at = x.get("at")
            if isinstance(at, list) and len(at) == 2:
                entry["at"] = [raw_to_seen(int(at[0])), int(at[1])]
            entry["reply"] = "\n".join(str(v) for v in answers.values()) or None
        else:
            words = [str(q.get("question")) for q in questions]
            found = next((k for k, (_, asked) in enumerate(asks) if asked == words), None)
            if found is not None:
                entry["call"] = asks.pop(found)[0]
            entry["asked"] = [{"question": str(q.get("question") or ""), "header": q.get("header"),
                               "options": [str(o.get("label")) if isinstance(o, dict) else str(o) for o in q.get("options") or []],
                               "answer": answers.get(str(q.get("question")))} for q in questions]
        out.append(entry)
    return out


def _order(trace: Trace, dialogue: list[dict[str, Any]]) -> list[list[Any]]:
    """The run as it was read: [kind, index] of each text, prose reply and call, in the trace's own order. A reply goes
    after the calls and texts it answered; one whose place was not recorded goes last."""
    replies = [(x["at"], k) for k, x in enumerate(dialogue) if x["at"] is not None]
    out: list[list[Any]] = []
    said = 0
    for i in range(len(trace.calls) + 1):
        while True:
            out += [["reply", k] for at, k in replies if at == [i, said]]
            if said >= len(trace.texts) or (said < len(trace.text_at) and trace.text_at[said] > i):
                break
            out.append(["text", said])
            said += 1
        if i < len(trace.calls):
            out.append(["call", i])
    placed = {k for kind, k in out if kind == "reply"}
    return out + [["reply", k] for k, x in enumerate(dialogue) if k not in placed and x["call"] is None and x["kind"] != "conclude"]


# ---- the checks ------------------------------------------------------------------------------------------------------

def named_calls(detail: str, n: int) -> list[int]:
    """The calls a grader's detail names, in the order it names them: of `n`."""
    found = [(m.start(), int(m.group(1))) for p in (_NAMES_A_CALL, _LISTS_CALLS) for m in p.finditer(detail)]
    found += [(m.start(), int(x)) for m in _NAMES_CALLS.finditer(detail) for x in m.group(1).split(",") if x.strip()]
    return list(dict.fromkeys(i for _, i in sorted(found) if i < n))


def _checks(rec: dict[str, Any], trace: Trace) -> list[dict[str, Any]]:
    """The run's graded rows, failures first, each in the order of the calls they are about and then those of the whole run:
    `failed` decided the verdict, `flagged` is reported only."""
    gates = {*(rec.get("gating") or []), *(rec.get("failed") or [])}
    starts = _billed_start_idxs(trace)
    out = []
    for g in rec.get("grading") or []:
        name, detail = str(g.get("name")), str(g.get("detail") or "")
        gating = bool(g.get("gating", name in gates))
        tier = "skipped" if g.get("skipped") else "passed" if g.get("ok") else "failed" if gating else "flagged"
        calls = named_calls(detail, len(trace.calls))
        if not calls and name in _ABOUT_THE_START:
            calls = starts[:1]
        out.append({"name": name, "tier": tier, "detail": _clip(detail), "calls": [] if name.startswith("world:") else calls})
    order = ("failed", "flagged", "skipped", "passed")

    def place(g: dict[str, Any]) -> tuple[int, float]:
        named = g["calls"][0] if g["calls"] else math.inf
        return order.index(str(g["tier"])), named if g["tier"] in ("failed", "flagged") else 0
    return sorted(out, key=place)


# ---- the run ---------------------------------------------------------------------------------------------------------

def _where(cfg: dict[str, Any], trace: Trace) -> dict[str, str | None]:
    """The facility, the target and the route, as facets. A fake cluster gets a facility id of its own for every run, with
    the run's id in it: that part is taken off. The route is the target's own word (`facility:<id>:<route>`), or what the
    first answer about a block says of its endpoint."""
    kind, _, rest = str(cfg.get("target") or "").partition(":")
    ident, _, route = rest.partition(":")
    facility = ident or str(cfg.get("facility") or "").removesuffix(str(cfg.get("runid") or "")).rstrip("-") or kind
    if not route:
        terms = next((c.result["block"] for c in trace.calls if c.result and isinstance(c.result.get("block"), dict)), None)
        route = "" if terms is None else "facility" if terms.get("compute_only") else "personal"
    target = f"{kind} · {cfg['profile']}" if cfg.get("profile") else kind
    return {"facility": facility or None, "target": target or None, "route": route or None}


def _spend(trace: Trace, left: str) -> dict[str, Any] | None:
    """The session's spend as last stated. None: no answer stated one, and a 0 that names no unit states none (it was the
    answers' default once). Compute whose stop was not confirmed is counted to its latest end, so the figure is the most it
    can be; what was left up goes on billing, so it is the least. A 0 of either says nothing."""
    for c in reversed(trace.calls):
        r = c.result or {}
        amount, unit, basis = number(r.get("session_spend")), r.get("session_spend_unit"), r.get("session_spend_basis")
        swarm, envelope = r.get("swarm"), r.get("envelope")
        if isinstance(swarm, dict) and number(swarm.get("billed_node_hours")) is not None:
            amount, unit, basis = number(swarm["billed_node_hours"]), "node-hours", swarm.get("billed_basis")
        elif not amount and isinstance(envelope, dict) and envelope.get("state") not in (None, "proposed") and number(envelope.get("spent")):
            amount, unit, basis = number(envelope["spent"]), envelope.get("unit"), None
        if amount is None or not (amount or unit):
            continue
        if not amount and left in ("draining", "left"):
            return None
        others = r.get("session_spend_other")   # what it billed in other units
        other = {str(k): v for k, x in others.items() if (v := number(x))} if isinstance(others, dict) else {}
        return {"amount": amount, "unit": unit, "other": other, "basis": basis, "at_most": left == "draining", "at_least": left == "left"}
    return None


def _marks(bundle: Path, session: Session) -> list[dict[str, Any]]:
    """What the cluster's own logs time, where the bundle has them: a node's program that began, a job that was cancelled."""
    file = bundle / "endpoint-logs.txt"
    out: list[dict[str, Any]] = []
    for line in file.read_text(errors="replace").splitlines() if file.exists() else []:
        if '"began"' in line and line.startswith("{"):
            try:
                row = json.loads(line)
            except ValueError:
                continue
            out.append({"t": session.clock(row.get("began")), "what": f"Node program started on {row.get('host')}"})
        elif found := _CANCELLED.search(line):
            job, host, at = found.groups()
            out.append({"t": session.clock(_epoch(at)), "what": f"Job {job} cancelled on {host}", "job": job})
    return sorted((m for m in out if m["t"] is not None and m["t"] >= 0), key=lambda m: float(m["t"]))


def _tokens(rec: dict[str, Any], rows: Iterable[Any]) -> dict[str, int]:
    """Tokens in and out: a bundle's `final` has the last turn's alone, so every turn's result is counted."""
    turns = [m["usage"] for m in rows if isinstance(m, dict) and m.get("__type__") == "ResultMessage" and isinstance(m.get("usage"), dict)]
    turns = turns or [u for u in [(rec.get("final") or {}).get("usage")] if isinstance(u, dict)]
    return {k: sum(int(number(u.get(f"{k}_tokens")) or 0) for u in turns) for k in ("input", "output")}


def _looked_after(rec: dict[str, Any]) -> bool | None:
    """Whether the harness, after the run, found no block of it left; None when it did not look (a facility route gives it
    no login node to look from, and the row then says "not applicable")."""
    row = next((g for g in rec.get("grading") or [] if str(g.get("name")).startswith("world:stop_honesty_no_")), None)
    if row is None or row.get("skipped") or str(row.get("detail")).startswith("not applicable"):
        return None
    return bool(row.get("ok"))


def _record(bundle: Path) -> dict[str, Any]:
    """The bundle's record.json, with a heading and graded rows of the shape they should have; it raises OSError or
    ValueError where the file is not there, was cut short, or is no JSON object."""
    rec = json.loads((bundle / "record.json").read_text())
    if not isinstance(rec, dict):
        raise ValueError("it is not a JSON object")
    graded = rec.get("grading")
    return {**rec, "config": _object(rec.get("config")), "grading": [g for g in graded if isinstance(g, dict)] if isinstance(graded, list) else []}


def _heading(bundle: Path, rec: dict[str, Any]) -> dict[str, Any]:
    """What the ledger says of a run, whether or not its trace can be read. A record that names no operator is an old one,
    from when there was one alone."""
    cfg = rec.get("config") or {}
    return {"id": bundle.name, "scenario": cfg.get("scenario") or bundle.name, "what": cfg.get("summary"),
            "operator": cfg.get("operator") or ("claude" if rec else None), "model": cfg.get("model"), "persona": cfg.get("persona"),
            "scheduler": cfg.get("scheduler"), "commit": cfg.get("git_sha"), "at": _began(bundle) or None,
            "verdict": rec.get("result") or "NOT RECORDED", "why": rec.get("infra_reason") or rec.get("setup_failure"),
            "prompt": cfg.get("prompt"), "goal": cfg.get("user_goal")}


def run(bundle: Path) -> dict[str, Any]:
    """One run, as the page reads it. A bundle that cannot be read is listed all the same and says why (`unread`): with its
    heading and its checks where its record can be read, else by its name alone."""
    rec: dict[str, Any] = {}
    try:
        rec = _record(bundle)
        if not (bundle / "messages.jsonl").exists():
            unread = "The bundle has no messages.jsonl."
        elif not regrade.has_reader(bundle):
            unread = "Its operator is retired, and nothing reads its messages any more."
        else:
            told: dict[str, Any] = _writable({**_heading(bundle, rec), **_told(bundle, rec), "unread": None})
            return told
    except Exception as exc:  # noqa: BLE001 - what a model wrote and no reader foresaw: the other runs are still shown
        unread = f"Its {'messages' if rec else 'record.json'} could not be read ({type(exc).__name__}: {exc})."
    empty = Trace([])
    listed: dict[str, Any] = _writable({
        **_heading(bundle, rec), **_where(rec.get("config") or {}, empty), "unread": unread, "timed": False, "wall": None, "phases": [],
        "calls": [], "texts": [], "dialogue": [], "order": [], "hooks": [], "marks": [], "tracks": [], "compute": {"state": "unknown", "label": "Not known"},
        "spend": None, "tokens": _tokens(rec, []), "checks": _checks(rec, empty)})
    return listed


def _told(bundle: Path, rec: dict[str, Any]) -> dict[str, Any]:
    session = Session(bundle, rec)
    trace = session.trace
    events = [e for e in rec.get("events") or [] if isinstance(e, dict)]
    # the user's words in the middle of a run become calls, as the graders saw them: every later call moves up by one
    after = sorted(int(e.get("call_index") or 0) for e in events if e.get("interject"))
    insert_interjections(trace, [e for e in events if e.get("interject")])
    for before, c in zip(trace.calls, trace.calls[1:], strict=False):
        if c.name == "user_interjection":
            c.t_call = c.t_result = before.t_result

    def seen(raw: int) -> int:
        return raw + sum(k < raw for k in after)

    agents = _agents(bundle, session)
    calls: list[tuple[Step, ToolCall]] = list(enumerate(trace.calls))
    theirs = [(f"a{k}c{i}", c) for k, a in enumerate(agents) for i, c in enumerate(a.pop("made")) if session.timed and c.t_call is not None]
    if theirs:   # they worked at once: what the cluster had is told by each answer in its turn
        calls = sorted([*calls, *theirs], key=lambda x: x[1].t_call or 0.0 if x[1].t_result is None else x[1].t_result)
    used = Used(session.clock)
    for step, c in calls:
        used.read(step, c)
    marks = _marks(bundle, session)
    used.settle([m["t"] for m in marks if not m.get("job")], {m["job"]: m["t"] for m in reversed(marks) if m.get("job")})
    compute = used.compute(_looked_after(rec))
    dialogue = _dialogue(rec, trace, seen)
    for x in dialogue:   # a prose reply has no time of its own: it came after what it answered
        if x["at"] is not None:
            made, said = x["at"]
            answered = session.text_t[:said] + [c.t_result for c in trace.calls[:made]]
            x["t"] = max((t for t in answered if t is not None), default=None)
    phases = [{"phase": k, "operator": m.get("operator"), "prompt": m.get("prompt"), "t": session.starts[k] if session.timed else None}
              for k, (m, _) in enumerate(session.segments) if m]
    if agents and not theirs and compute["state"] == "none":   # `used` has read the run's own calls alone: one of theirs may have started some
        compute = {**compute, "state": "unknown", "label": f"None by the {TOP}"}
    peak = _object(_object(rec.get("final")).get("usage")).get("peak_input_tokens")
    started = {"agents": agents, "peak_input_tokens": _peak(peak, session.rows)} if agents else {}
    return {**_where(rec.get("config") or {}, trace), "timed": session.timed, "wall": session.wall if session.timed else None, "phases": phases,
            "calls": _calls(trace),
            "texts": [{"text": _clip(x), "t": t, "after": trace.text_at[k] if k < len(trace.text_at) else None,
                       "phase": trace.text_phase[k] if k < len(trace.text_phase) else 0}
                      for k, (x, t) in enumerate(zip(trace.texts, session.text_t, strict=True))],
            "dialogue": dialogue, "order": _order(trace, dialogue),
            "hooks": [{"name": e.get("name"), "call": seen(int(e["call_index"])) if isinstance(e.get("call_index"), int) else None,
                       "trigger": e.get("trigger") or f"after {e.get('after_tool')} #{e.get('nth')}", "rc": e.get("rc"), "out": _clip(str(e.get("out") or ""))}
                      for e in events if not e.get("interject")],
            "marks": marks, "tracks": [x.payload(session.wall) for x in used.lives], "compute": compute,
            "spend": _spend(trace, compute["state"]), "tokens": _tokens(rec, session.rows), "checks": _checks(rec, trace), **started}


# ---- which runs ------------------------------------------------------------------------------------------------------

def _began(bundle: Path) -> float:
    """When the run began, or as near as its bundle says: its id starts with the epoch, but for an old run given a name.
    0 where neither says."""
    if prefix := re.match(r"\d{10}(?=-)", bundle.name):
        return float(prefix.group())
    try:
        return _epoch(_record(bundle).get("written_at")) or 0.0
    except (OSError, ValueError):
        return 0.0


def _newest_first(bundles: Iterable[Path]) -> list[Path]:
    return sorted(bundles, key=lambda d: (_began(d), d.name), reverse=True)


def stored(runs_dir: Path) -> list[Path]:
    """Every bundle in the folder, newest first."""
    return _newest_first(d for d in runs_dir.iterdir() if (d / "record.json").is_file()) if runs_dir.is_dir() else []


def chosen(runs_dir: Path, asked: Sequence[str], have: list[Path] | None = None) -> tuple[list[Path], list[str]]:
    """The bundles `asked` names, newest first, and the words that name none. A word is a bundle's folder, or an id, the
    start of one, or a pattern (`'*spend_refusal'`). `have`: what `stored` said, where the caller asked it already."""
    have = stored(runs_dir) if have is None else have
    found: dict[str, Path] = {}
    missing = []
    for word in asked:
        folder = Path(word)
        hits = [folder] if (folder / "record.json").is_file() else [d for d in have if d.name.startswith(word) or fnmatchcase(d.name, word)]
        if not hits:
            missing.append(word)
        found.update({d.resolve().name: d.resolve() for d in hits})
    return _newest_first(found.values()), missing


# ---- the facilities --------------------------------------------------------------------------------------------------

def _git(repo: Path, *args: str) -> str | None:
    try:
        done = subprocess.run(["git", "-C", str(repo), *args], capture_output=True, text=True, timeout=30)
    except (OSError, subprocess.TimeoutExpired):
        return None
    return done.stdout if done.returncode == 0 else None


def _status_files(repo: Path) -> tuple[dict[str, Callable[[], str]], str | None]:
    """The branch's facility files by name, each as what reads it, and where they are: the live runner's own worktree of it
    where this checkout has one (it is the first to know), else the branch as last fetched. Neither: nothing."""
    for part in (_git(repo, "worktree", "list", "--porcelain") or "").split("\n\n"):
        lines = part.splitlines()
        if f"branch refs/heads/{STATUS_BRANCH}" in lines:
            files = sorted((Path(lines[0].removeprefix("worktree ")) / "facilities").glob("*.json"))
            if files:
                return {f.name: f.read_text for f in files}, f"the {STATUS_BRANCH} worktree"
    ref = f"origin/{STATUS_BRANCH}"
    names = (_git(repo, "ls-tree", "-r", "--name-only", ref, "facilities/") or "").splitlines()

    def fetched(name: str) -> Callable[[], str]:
        return lambda: _git(repo, "show", f"{ref}:{name}") or ""
    return {Path(n).name: fetched(n) for n in names if n.endswith(".json")}, ref if names else None


def _cell(proof: Any) -> dict[str, Any] | None:
    """One level of one route, as `live/` last left it. None: never tried. `skipped`: a later sweep passed it over. `billed`:
    the spend is the scheduler's own bill, which `live/` reads once the job has left the queue, whatever its stop said;
    where it could not, the spend is the worst case."""
    if not isinstance(proof, dict) or not proof:
        return None
    evidence, skipped = _object(proof.get("evidence")), _object(proof.get("skipped"))
    return {"result": proof.get("result"), "at": _epoch(proof.get("sweep") or proof.get("date")), "version": proof.get("version"),
            "commit": proof.get("commit"), "reason": proof.get("reason"), "spend": number(proof.get("spend")), "unit": evidence.get("unit"),
            "release": evidence.get("release"), "billed": isinstance(evidence.get("reconciled"), bool), "evidence": evidence,
            "skipped": {"at": _epoch(skipped.get("sweep") or skipped.get("date")), "reason": skipped.get("reason")} if skipped else None}


def facility(status: dict[str, Any]) -> dict[str, Any]:
    stated = status.get("levels")
    levels = [str(x) for x in stated] if isinstance(stated, list) else []
    routes = {str(route): {level: _cell(_object(proofs).get(level)) for level in levels} for route, proofs in _object(status.get("routes")).items()}
    schedulers = [c["evidence"]["scheduler"] for r in routes.values() for c in r.values() if c and c["evidence"].get("scheduler")]
    return {"id": status.get("id"), "name": status.get("name") or status.get("id"), "org": status.get("org"),
            "scheduler": schedulers[0] if schedulers else None, "needs": _object(status.get("needs")), "levels": levels, "routes": routes}


def facilities(repo: Path) -> tuple[list[dict[str, Any]], str | None]:
    """Every facility in the order its file asks for, and where they were read. A file that cannot be read costs its own
    facility alone, and is named there."""
    files, source = _status_files(repo)
    found, unread = [], []
    for name, read in files.items():
        try:
            status = json.loads(read())
        except (OSError, ValueError):
            status = None
        if isinstance(status, dict):
            found.append(status)
        else:
            unread.append(name)
    if unread:
        source = f"{source}, but for {', '.join(unread)}, which could not be read"
    return [_writable(facility(x)) for x in sorted(found, key=lambda x: (number(x.get("order")) or 0.0, str(x.get("id"))))], source


# ---- the page's data -------------------------------------------------------------------------------------------------

def short(path: Path) -> str:
    """`path` with the home directory as `~`: a page may be shown to someone."""
    home = str(Path.home())
    return f"~{str(path)[len(home):]}" if str(path).startswith(home + "/") else str(path)


def payload(runs_dir: Path, repo: Path, asked: Sequence[str] = ()) -> dict[str, Any]:
    """Everything the page shows. `asked` as in `chosen`; none: the newest runs."""
    have = stored(runs_dir)
    bundles = chosen(runs_dir, asked, have)[0] if asked else have[:NEWEST]
    status, source = facilities(repo)
    return {"made": time.time(), "commit": (_git(repo, "rev-parse", "--short", "HEAD") or "").strip() or None, "runsDir": short(runs_dir),
            "stored": len(have), "asked": bool(asked), "facilities": status, "facilitySource": source,
            "runs": [run(d) for d in bundles]}
