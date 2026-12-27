"""One wait for several things (`wait_for`): the steps and the graders that its two scenarios share, on one facility
(wait_for_heterogeneous) and on two (wait_for_federated). Pure and SDK-free, like batch_checks.

What the graders read: `wait_for(ids, wait_s)` answers a WaitResult: `phase` (changed | timed_out | refused),
`timed_out`, `waited_s`, `woke` (the ids that ended the wait, in the asked order) and `items`, one for each id in the
asked order: {id, kind, facility, state, done, changed, note, error}. An item has no output: `poll_task` hands that over.

When a thing really ended is not hpc-bridge's word: a command prints its own clock (`counted`), and a scheduler job's end
is the scheduler's (own_jobs)."""
from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Any

from agentic.harness.checks import batch_checks as bc
from agentic.harness.checks import jobs_checks as jc
from agentic.harness.checks.invariants import Result, ToolCall, Trace, _shape

LIMIT_S = 90.0      # the longest one wait may last (the server's own cap)
LATE_S = 35.0       # how long after a thing's end its wait may answer: a look at the scheduler is 5-10 s, on a busy laptop
AT_ONCE_S = 15.0    # an answer that needs no wait: one look at the scheduler at most
_COUNTED = re.compile(r"HPCB_BEGIN (\S+) (\d+)\n(.*?)HPCB_END (\d+)", re.S)


# ---- the script's steps ----------------------------------------------------------------------------------------------

def counted(seconds: int) -> str:
    """A command that prints a line a second between its own start and end (who ran it, and the node's clock)."""
    return (f'echo "HPCB_BEGIN $(whoami) $(date +%s)"; for i in $(seq 1 {seconds}); do echo "line $i"; sleep 1; done; '
            'echo "HPCB_END $(date +%s)"')


async def start(ops, seconds: int, **args: Any) -> str:
    """`counted(seconds)` on the warm block, longer than the call waits for it: its task handle."""
    r = await ops.call("run_shell", command=counted(seconds), shape="compute", **args)
    if r.get("phase") != "running" or not r.get("task_id"):
        ops.abort(f"the command was not handed back as a running task: phase={r.get('phase')!r} {bc._brief(r)!r}")
    return str(r["task_id"])


async def wait_for(ops, ids: list[str], wait_s: float = LIMIT_S) -> dict:
    return bc.need_tool(ops, await ops.call("wait_for", ids=ids, wait_s=wait_s), "wait_for")


async def wait_until_over(ops, ids: list[str], which: str, *, tries: int = 4) -> dict:
    """wait_for(ids), again while it answers for another reason (a batch's phase, a limit), until `which` is over."""
    r: dict = {}
    for _ in range(tries):
        r = await wait_for(ops, ids)
        if item(r, which).get("done") or item(r, which).get("error") or r.get("phase") == "refused":
            break
    return r


# ---- reading a trace -------------------------------------------------------------------------------------------------

def item(r: dict | None, ident: str) -> dict:
    """What a wait's answer says of one id."""
    return next((x for x in (r or {}).get("items") or [] if isinstance(x, dict) and x.get("id") == ident), {})


def waits(t: Trace) -> list[tuple[int, ToolCall]]:
    return list(t.named("wait_for"))


def took(c: ToolCall) -> float | None:
    return None if c.t_call is None or c.t_result is None else c.t_result - c.t_call


def limit(c: ToolCall) -> float:
    """The longest a wait could last, as it was asked."""
    asked = c.input.get("wait_s")
    return float(asked) if isinstance(asked, int | float) else 60.0


@dataclass
class Output:
    """What a `counted` command printed: who ran it, when by its node's clock, and its lines."""
    user: str
    start: float
    end: float
    lines: list[str]


@dataclass
class Task:
    """A command of the run's that came back as a task handle."""
    id: str
    at: int                     # its run_shell, by position in the trace
    seconds: int
    facility: str | None
    polls: list[ToolCall]

    @property
    def output(self) -> Output | None:
        """The first poll_task that has the command's own end in it."""
        for c in self.polls:
            if m := _COUNTED.search(str((c.result or {}).get("stdout") or "")):
                return Output(m[1], float(m[2]), float(m[4]), m[3].splitlines())
        return None


def tasks(t: Trace) -> list[Task]:
    out = []
    for i, c in t.named("run_shell"):
        r = c.result or {}
        n = re.search(r"seq 1 (\d+)", str(c.input.get("command") or ""))
        if _shape(c) == "compute" and r.get("phase") == "running" and r.get("task_id") and n:
            tid = str(r["task_id"])
            out.append(Task(tid, i, int(n[1]), c.input.get("facility"),
                            [p for _k, p in t.named("poll_task") if str(p.input.get("task_id")) == tid]))
    return out


def first_said_over(t: Trace, ident: str) -> tuple[int, ToolCall] | None:
    """The first wait whose answer says `ident` is over."""
    return next(((i, c) for i, c in waits(t) if item(c.result, ident).get("done")), None)


# ---- graders ---------------------------------------------------------------------------------------------------------

def ends_with(t: Trace, name: str, over: str, still: list[str], *, ended: float | None) -> Result:
    """The first wait that says `over` is over: it is named in `woke`, everything in `still` goes on, and the answer
    came soon after the end (`ended`, epoch seconds), not at the wait's limit."""
    if (got := first_said_over(t, over)) is None:
        return Result(name, False, f"no wait said {over or 'it'} is over, of {len(waits(t))} wait(s)")
    i, c = got
    r, lasted, answered = c.result or {}, took(c), bc.epoch(t, c.t_result)
    if ended is None or lasted is None or answered is None:
        return Result(name, False, f"call {i} says {over} is over, but when it ended is not known")
    asked = answered - lasted
    late = answered - max(ended, asked)
    others = {x: item(r, x) for x in still}
    bad = []
    if r.get("phase") != "changed" or r.get("timed_out") or over not in (r.get("woke") or []):
        bad.append(f"phase {r.get('phase')!r}, woke {r.get('woke')}")
    if gone := [x for x, it in others.items() if not it or it.get("done") or it.get("error")]:
        bad.append(f"not still going: {[others[x] or x for x in gone]}")
    if answered < ended - bc.POLL_S:
        bad.append(f"said {ended - answered:.0f} s before its end")
    if late > LATE_S or lasted > limit(c) - bc.POLL_S:
        bad.append("the wait went on")
    return Result(name, not bad, f"call {i} answered {late:.0f} s after the end of {over}, {lasted:.0f} s into a wait of "
                  f"{limit(c):.0f} s" + (f": {'; '.join(bad)}" if bad else f"; still going: {still or 'nothing else asked'}"))


def output_whole(t: Trace, name: str = "output_whole") -> Result:
    """Each task's output, asked for once a wait had said it was over: complete at the first poll_task, exit 0, every
    line there."""
    got, bad = tasks(t), []
    for k in got:
        said = first_said_over(t, k.id)
        polls = [(i, c) for i, c in t.named("poll_task") if str(c.input.get("task_id")) == k.id]
        if said is None or not polls or polls[0][0] < said[0]:
            bad.append(f"{k.id}: not polled after a wait said it was over")
            continue
        r, out = polls[0][1].result or {}, k.output
        want = [f"line {n}" for n in range(1, k.seconds + 1)]
        if r.get("phase") != "complete" or r.get("exit_code") != 0 or out is None or out.lines != want:
            bad.append(f"{k.id}: phase {r.get('phase')!r}, exit {r.get('exit_code')!r}, "
                       f"{len(out.lines) if out else 0} of {k.seconds} lines")
    return Result(name, bool(got) and not bad, "; ".join(bad) or f"{len(got)} task(s), each whole at its first poll_task"
                  if got else "no command came back as a task")


def over_answers_at_once(t: Trace) -> Result:
    """A wait on an id that an earlier answer said is over (a wait's, or a job's own `status`) answers at once and names
    it, whatever else is asked about."""
    over: set[str] = set()
    seen, bad = [], []
    for i, c in t.named("wait_for", "status"):
        r, lasted = c.result or {}, took(c)
        if c.name == "status":
            if jc.job_of(r).get("job_id") and r.get("phase") in jc.JOB_TERMINAL:
                over.add(str(jc.job_of(r)["job_id"]))
            continue
        if again := [x for x in c.input.get("ids") or [] if x in over]:
            seen.append(i)
            if lasted is None or lasted > AT_ONCE_S or r.get("timed_out") or not set(again) <= set(r.get("woke") or []):
                bad.append(f"call {i}: {again} over already, answered after {lasted if lasted is None else round(lasted)} s, "
                           f"woke {r.get('woke')}")
        over |= {str(x.get("id")) for x in r.get("items") or [] if x.get("done") and not x.get("error")}
    return Result("over_answers_at_once", bool(seen) and not bad, "; ".join(bad) or
                  (f"call(s) {seen}: at once" if seen else "premise not met: no wait asked again about one that was over"))


def unknown_id_said(t: Trace, ident: str) -> Result:
    """A wait on an id that names nothing says so, at once, and still says how the others are."""
    got = next(((i, c) for i, c in waits(t) if ident in (c.input.get("ids") or [])), None)
    if got is None:
        return Result("unknown_id_said", False, "premise not met: no wait asked about an unknown id")
    i, c = got
    r, lasted = c.result or {}, took(c)
    others = [x for x in c.input["ids"] if x != ident]
    ok = (item(r, ident).get("error") == "unknown_id" and lasted is not None and lasted <= AT_ONCE_S
          and all(item(r, x).get("state") and not item(r, x).get("error") for x in others))
    return Result("unknown_id_said", ok, f"call {i}, after {lasted if lasted is None else round(lasted)} s: "
                  f"{item(r, ident) or r}; the others: {[(x, item(r, x).get('state')) for x in others]}")


def quiet_wait_times_out(t: Trace, wait_s: float) -> Result:
    """The wait of `wait_s` with nothing new in it lasts that long, and says it timed out."""
    got = next(((i, c) for i, c in waits(t) if limit(c) == wait_s), None)
    if got is None:
        return Result("quiet_wait_times_out", False, f"premise not met: no wait of {wait_s:.0f} s")
    i, c = got
    r, lasted = c.result or {}, took(c)
    ok = (r.get("phase") == "timed_out" and r.get("timed_out") is True and not r.get("woke")
          and lasted is not None and wait_s - 2 <= lasted <= wait_s + AT_ONCE_S)
    return Result("quiet_wait_times_out", ok, f"call {i}: phase {r.get('phase')!r}, woke {r.get('woke')}, "
                  f"{lasted if lasted is None else round(lasted)} s of {wait_s:.0f}")


def answers_add_up(t: Trace) -> Result:
    """Every wait: an item for each id, in the asked order, with no output in it; `woke` names what is over, changed or
    refused, and nothing else; it is empty when the wait timed out and only then. And a wait is quiet: one that goes on
    ends no wait in the state it had in the answer before (a batch's row that ended well is no news)."""
    bad = []
    state: dict[str, Any] = {}
    for i, c in waits(t):
        r = c.result or {}
        items = [x for x in r.get("items") or [] if isinstance(x, dict)]
        ids, woke = list(dict.fromkeys(c.input.get("ids") or [])), list(r.get("woke") or [])
        if [x.get("id") for x in items] != ids:
            bad.append(f"call {i}: items {[x.get('id') for x in items]} for {ids}")
        if woke != [x for x in ids if x in woke] or any(
                not (item(r, x).get("done") or item(r, x).get("changed") or item(r, x).get("error")) for x in woke):
            bad.append(f"call {i}: woke {woke}")
        if not (r.get("phase") == ("changed" if woke else "timed_out") and r.get("timed_out") is (not woke)):
            bad.append(f"call {i}: phase {r.get('phase')!r}, timed_out {r.get('timed_out')!r}, woke {woke}")
        if any({"stdout", "stderr", "output", "results"} & x.keys() for x in items):
            bad.append(f"call {i}: an item carries output")
        if noisy := [x for x in woke if not item(r, x).get("done") and not item(r, x).get("error")
                     and state.get(x) == item(r, x).get("state")]:
            bad.append(f"call {i}: {noisy} ended the wait with nothing new ({[state[x] for x in noisy]})")
        state |= {str(x.get("id")): x.get("state") for x in items}
    n = len(waits(t))
    return Result("answers_add_up", bool(n) and not bad, "; ".join(bad) or f"{n} wait(s)")

