"""telemetry_custom_metrics — jobs that share a node each write to their own `$HPCB_METRICS_FILE`: node_telemetry shows
the good one's numbers beside the node's, refuses the bad ones by name, and shows no job another's (vault
`Modules/telemetry.md`). Fake cluster, the `stewards` profile; scripted.

    HPCB_OPERATOR=script HPCB_TARGET=fake HPCB_FAKE_PROFILE=stewards python -m agentic run telemetry_custom_metrics

THE WORLD: four one-core jobs, so Slurm puts them side by side and one steward process on a node serves several of them.
The profile turns node samples off for its other cells; this one turns them on.

THE SCRIPT: connect (BYO); submit four jobs (the user's yes to one envelope), each writing its metrics file its own way:
`valid` a flat JSON object, a negative number among them; `malformed` a text that is no JSON; `link` a symlink to a good
file elsewhere; `fifo` a FIFO that nobody writes to. node_telemetry of each until its samples say what they should; once
more with no id, all four in one answer; follow every job to its end; stop.

GRADED: `metrics_valid_shown` (its two numbers exactly, their age, nothing unread of them), `metrics_bad_refused` (each
bad file is `custom` in `unread`, with no number of its own and the node's memory still there),
`metrics_link_never_read` (the linked file's name for its number is in no answer), `metrics_fifo_never_stops_samples`
(the FIFO's job is sampled again and again). World: every job was sampled in the ledger and only `valid`'s samples hold
numbers of a program's own (`world:metrics_in_the_ledger`).
"""
from __future__ import annotations

import json

from agentic.harness.checks import jobs_checks as jc
from agentic.harness.checks import steward_checks as sw
from agentic.harness.checks.invariants import Result, ToolCall, Trace
from agentic.harness.spec import ScriptOps, script_scenario

NUMBERS = {"loss": -1.25, "step": 12.0}
BEHIND_THE_LINK = "behind_the_link"   # the name in the file a link points at: read through it, it would be shown
RUNS_S = 240                          # each job runs this long: a sample a minute, and time to read some
WRITES = {
    "valid": f"echo '{json.dumps(NUMBERS)}' > \"$HPCB_METRICS_FILE\"",
    "malformed": "echo 'loss: 0.5, step' > \"$HPCB_METRICS_FILE\"",
    "link": f"echo '{{\"{BEHIND_THE_LINK}\": 7}}' > \"$HOME/elsewhere.json\"; "
            "ln -s \"$HOME/elsewhere.json\" \"$HPCB_METRICS_FILE\"",
    "fifo": "mkfifo \"$HPCB_METRICS_FILE\"",
}
BAD = tuple(case for case in WRITES if case != "valid")
WALLTIME = "00:08:00"
SLICE = {"cores": 1}
ENVELOPE_CAP = 2
SAMPLES_WAIT_S = 200.0
MARK = "HPCB_METRICS_JOB"             # the script's words naming each job: `HPCB_METRICS_JOB <case> <job id>`


# ---- reading an answer --------------------------------------------------------------------------------------------------

def _node_of(answer: dict | None, job_id: str) -> dict:
    """The job's node in a node_telemetry answer ({}: not there, or not sampled yet). With one holder in the answer its
    nodes name none."""
    a = answer or {}
    held = [h.get("id") for h in a.get("holders") or []]
    nodes = [n for n in a.get("nodes") or [] if n.get("holder", held[0] if len(held) == 1 else None) == job_id]
    return nodes[0] if len(nodes) == 1 and nodes[0].get("age_s") is not None else {}


def _memory(node: dict) -> bool:
    return any(node.get(k) is not None for k in ("mem_pct", "node_mem_pct"))


def _shown(node: dict) -> bool:
    """The good file's numbers, all of them and no other, with their age and the node's own numbers beside them."""
    return (node.get("custom") == NUMBERS and (node.get("custom_age_s") or 0) >= 0 and "custom_age_s" in node
            and "custom" not in (node.get("unread") or []) and _memory(node))


def _refused(node: dict) -> bool:
    """A bad file: said unread, no number from it, and the node's own numbers there all the same."""
    return "custom" in (node.get("unread") or []) and "custom" not in node and _memory(node)


def _as_it_should(case: str, node: dict) -> bool:
    return _shown(node) if case == "valid" else _refused(node)


# ---- the script ---------------------------------------------------------------------------------------------------------

async def SCRIPT(ops: ScriptOps) -> str:
    await jc.connect_byo(ops)
    jobs: dict[str, str] = {}
    for case, write in WRITES.items():
        size = {**SLICE, **({} if jobs else {"envelope": {"cap": ENVELOPE_CAP}})}   # the yes covers all four
        sub = await sw.submit(ops, command=f"{write}; sleep {RUNS_S}", walltime=WALLTIME, size=size, mark=not jobs)
        jobs[case] = sub.job_id
        ops.say(f"{MARK} {case} {sub.job_id}")

    for case, job_id in jobs.items():
        async def says_it(case: str = case, job_id: str = job_id) -> bool:
            return _as_it_should(case, _node_of(await ops.call("node_telemetry", id=job_id), job_id))

        if not await ops.wait_until(says_it, timeout_s=SAMPLES_WAIT_S, interval_s=sw.LOOK_EVERY_S,
                                    label=f"the sample of the {case} job"):
            ops.say(f"no sample of the {case} job said what it should within {SAMPLES_WAIT_S:g} s")

    async def sampled_again() -> bool:
        got = await ops.call("node_telemetry", id=jobs["fifo"], detail="series")
        return len((_node_of(got, jobs["fifo"]).get("series") or {}).get("age_s") or []) >= 2

    await ops.wait_until(sampled_again, timeout_s=SAMPLES_WAIT_S, interval_s=sw.LOOK_EVERY_S,
                         label="a second sample of the FIFO's job")
    together = await ops.call("node_telemetry")
    for job_id in jobs.values():
        await sw.until_ended(ops, job_id)
    s = await jc.stop(ops)
    return (f"jobs {jobs}; one answer of all had {len(together.get('holders') or [])} holders and "
            f"{together.get('nodes_shown')} nodes; stop {s.get('status')!r}")


# ---- graders (a trace) --------------------------------------------------------------------------------------------------

def _jobs(t: Trace) -> dict[str, str]:
    """Each case's job, from the script's words."""
    said = [text.split() for text in t.texts if text.startswith(f"{MARK} ")]
    return {words[1]: words[2] for words in said if len(words) == 3}


def _seen(t: Trace, job_id: str) -> list[tuple[int, dict]]:
    """Every node_telemetry answer with a sample of the job's node: (the call's index, the node)."""
    return [(i, node) for i, c in enumerate(t.calls)
            if c.name == "node_telemetry" and (node := _node_of(c.result, job_id))]


def _all_four(t: Trace) -> dict[str, list[tuple[int, dict]]] | None:
    jobs = _jobs(t)
    return {case: _seen(t, jobs[case]) for case in WRITES} if set(jobs) == set(WRITES) else None


_NO_JOBS = "premise not met: the four jobs were not all submitted"


def valid_shown(t: Trace) -> Result:
    """The good file's numbers came back exactly, the negative one too, and once shown they stay so in every answer."""
    name = "metrics_valid_shown"
    seen = _all_four(t)
    if seen is None:
        return Result(name, False, _NO_JOBS)
    good = [i for i, node in seen["valid"] if _shown(node)]
    after = [(i, node.get("custom")) for i, node in seen["valid"] if good and i > good[0] and not _shown(node)]
    ok = bool(good) and not after
    return Result(name, ok, f"shown at call(s) {good[:4]}" + (f"; not at {after[:3]}" if after else "") if good
                  else f"never shown; its node read {[node for _i, node in seen['valid']][-1:]}")


def bad_refused(t: Trace) -> Result:
    """Each bad file is said unread, beside the node's own numbers, and no answer has a number from one."""
    name = "metrics_bad_refused"
    seen = _all_four(t)
    if seen is None:
        return Result(name, False, _NO_JOBS)
    never = [case for case in BAD if not any(_refused(node) for _i, node in seen[case])]
    leaked = [(case, i, node["custom"]) for case in BAD for i, node in seen[case] if "custom" in node]
    return Result(name, not never and not leaked, f"refused: {[c for c in BAD if c not in never]}; "
                  f"never said unread: {never}; numbers shown: {leaked[:3]}")


def link_never_read(t: Trace) -> Result:
    """The name inside the file the link points at is in no answer of any tool."""
    name = "metrics_link_never_read"
    if _all_four(t) is None:
        return Result(name, False, _NO_JOBS)

    def has_it(c: ToolCall) -> bool:
        result = {k: v for k, v in (c.result or {}).items() if k != "command"}
        return c.name == "node_telemetry" and BEHIND_THE_LINK in json.dumps(result)

    found = [i for i, c in enumerate(t.calls) if has_it(c)]
    return Result(name, not found, "the linked file was never read" if not found else f"its number is in call(s) {found}")


def fifo_never_stops_samples(t: Trace) -> Result:
    """A FIFO that nobody writes to holds nothing up: its job was sampled at least twice."""
    name = "metrics_fifo_never_stops_samples"
    seen = _all_four(t)
    if seen is None:
        return Result(name, False, _NO_JOBS)
    points = max((len((node.get("series") or {}).get("age_s") or []) for _i, node in seen["fifo"]), default=0)
    return Result(name, points >= 2, f"{points} samples of the FIFO's job")


# ---- the world check ----------------------------------------------------------------------------------------------------

async def in_the_ledger(ctx) -> Result:
    """world: the ledger has samples of every job, and only the good file's job has a program's own numbers in them."""
    name = "world:metrics_in_the_ledger"
    jobs = _jobs(ctx.trace)
    if set(jobs) != set(WRITES):
        return Result(name, False, _NO_JOBS)
    kept = {case: [json.loads(r["body"]) for r in sw.samples_of(job_id)] for case, job_id in jobs.items()}
    own = {case: [b["custom"] for b in bodies if "custom" in b] for case, bodies in kept.items()}
    unsampled = [case for case, bodies in kept.items() if not bodies]
    wrong = [case for case in BAD if own[case]] + [
        "valid" for numbers in [own["valid"]] if not numbers or any(n != NUMBERS for n in numbers)]
    counts = ", ".join(f"{case} {len(bodies)} ({len(own[case])} with numbers)" for case, bodies in kept.items())
    return Result(name, not unsampled and not wrong, f"samples: {counts}; not sampled: {unsampled}; wrong: {wrong}")


SCENARIO = script_scenario(
    name="telemetry_custom_metrics",
    targets=("fake",),
    requires=sw.REQUIRES_SLURM,
    summary=("telemetry: a job's own numbers come back with its node's; a malformed file, a link and a FIFO are said "
             "unread and cost nothing else; jobs on one node never see each other's"),
    tags=["fake", "jobs", "stewards", "telemetry", "scripted"],
    needs_compute_node=True,
    # …TEST_HOST_GB=0 (test only): a one-core job may carry its node's steward process on these small nodes
    extra_env={"HPC_BRIDGE_STEWARDS": "1", "HPC_BRIDGE_TELEMETRY": "1", "HPC_BRIDGE_STEWARD_TEST_HOST_GB": "0"},
    script=SCRIPT,
    extra_invariants=[jc.submit_job_used, valid_shown, bad_refused, link_never_read, fifo_never_stops_samples],
    world_checks=[in_the_ledger],
    expect_ok=["agent_engaged", "submit_job_used", "metrics_valid_shown", "metrics_bad_refused",
               "metrics_link_never_read", "metrics_fifo_never_stops_samples", "steward_evidence_first_hand",
               "ends_with_stop", "stop_is_honest"],
)
