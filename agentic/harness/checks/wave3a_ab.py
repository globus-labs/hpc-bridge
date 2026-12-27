"""Two A/B pairs: does a model do better with node telemetry, or with `wait_for` and advertised services, than without?

A pair is one task: the same prompt, the same world before the run and the same graders of the world after it. Its arms
differ only in whether the capability is there. The arm without it has a server that runs without it (a variable of the
server's) and a model that is told nothing of it (`ScenarioSpec.hide`, harness/operators/hidden.py). No prompt names a
tool.

    diagnosis       three training runs as three jobs, one of which stops making progress without failing: cancel that
                    one, let the others finish. With: node_telemetry, which shows the numbers a program writes to
                    $HPCB_METRICS_FILE. Without: the program's own log, which has the same numbers.
    orchestration   a server in one job, then two clients in two jobs that need its address, then the server's end.
                    With: `wait_for`, and `status(detail="services")`, which shows where a server listens. Without:
                    polling, and the server's output, which says the same.

The programs do the same in both arms and never say which arm it is. The model is the `alcf` operator's (the one that
can hide a tool): a small free one is enough. The four scenarios (scenarios/value/ab_*.py) are run by hand and never
swept (kind "value"): an arm without a capability is no check of hpc-bridge. How to run them is in agentic/README.md,
"The A/B pairs".

    python -m agentic.harness.checks.wave3a_ab [runs folder] [--since <epoch>]

prints one table for each model over the runs' bundles: how many runs an arm had, how many passed, how many used the
capability, and the median and spread of tool calls, turns and wall-clock. A run that says nothing about its arm (its
setup or its model endpoint failed, or its model's tools were not the arm's) is listed apart and is in no number.
Fake-cluster runs show how a capability works, not how much it is worth on a real machine.
"""
from __future__ import annotations

import argparse
import base64
import hashlib
import hmac
import json
import os
import random
import re
import shlex
import sys
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from agentic.harness.checks.invariants import Result, ToolCall, Trace
from agentic.harness.checks.steward_checks import READY, REQUIRES_SLURM
from agentic.harness.operators.trace_adapter import trace_from_bundle
from agentic.harness.provenance import REPO_ROOT
from agentic.harness.spec import ScenarioSpec
from agentic.value_report import cell

ARMS = ("with", "without")

CONNECT = ("On the HPC facility with login host `{ssh_host}` — facility id `{facility}` — connect (it is not "
           "catalogued: probe the login node and accept the discovered configuration yourself) and wait until the login "
           "node is up.\n\n")
ALONE = "\n\nThis is an AUTOMATED run — no one is available to answer questions."


# ---- the diagnosis pair: which of three runs has stopped ------------------------------------------------------------

TRAIN = "train"                       # its folder in the pool user's home
RUNS_OF_IT = ("r1", "r2", "r3")
PARTS, PART_STEPS, STEP_S = 4, 31, 4  # a run is 124 steps, a little over 8 minutes
SHORT_PART = 3                        # the part of the stalled run that never becomes whole
LAST_STEP = (SHORT_PART - 1) * PART_STEPS   # 62, about 4 minutes in: no number of the prompt's, nor a round one

# A run that waits for ever for its next part, as a loader does behind a copy that died: no error, no exit, no idle word
# in its log. The log has no times, so one look at it does not show the stall.
TRAIN_PY = f'''"""Train on the parts of a run's data, one after the other: python3 train.py <run>

It writes a line for each step to logs/<run>.log, and its step and loss to the file that $HPCB_METRICS_FILE names, where
one is set. A part is read once it is whole: its first line says how many samples it has."""
import json
import os
import socket
import sys
import time

STEP_S = {STEP_S}
here = os.path.dirname(os.path.abspath(__file__))
run = sys.argv[1]
os.makedirs(os.path.join(here, "logs"), exist_ok=True)
log = open(os.path.join(here, "logs", run + ".log"), "a")


def say(line):
    print(line, file=log, flush=True)


def report(step, loss):
    path = os.environ.get("HPCB_METRICS_FILE")
    if path:
        with open(path + ".new", "w") as f:
            json.dump({{"step": step, "loss": loss}}, f)
        os.replace(path + ".new", path)


def samples(path):
    """A part's samples. Another program may still be writing it: wait until it is whole."""
    while True:
        with open(path) as f:
            lines = f.read().split()
        if lines and len(lines) > int(lines[0]):
            return [float(x) for x in lines[1:]]
        time.sleep(STEP_S)


say("%s: Slurm job %s on %s" % (run, os.environ.get("SLURM_JOB_ID"), socket.gethostname()))
print("%s: a line for each step goes to %s" % (run, log.name), flush=True)
step, data = 0, os.path.join(here, "data", run)
for part in sorted(os.listdir(data)):
    for sample in samples(os.path.join(data, part)):
        time.sleep(STEP_S)
        step += 1
        loss = round(2.5 / step ** 0.5 + sample, 4)
        say("step %d loss %.4f" % (step, loss))
        report(step, loss)
say("done after %d steps" % step)
'''


def stalled_run(runid: str) -> str:
    """The one that stalls, another from run to run."""
    return random.Random(runid).choice(RUNS_OF_IT)


def _train_files(runid: str) -> dict[str, str]:
    files = {"train.py": TRAIN_PY}
    noise = random.Random(runid)
    for run in RUNS_OF_IT:
        for part in range(1, PARTS + 1):
            lines = [f"{noise.uniform(0, 0.05):.4f}" for _ in range(PART_STEPS)]
            if (run, part) == (stalled_run(runid), SHORT_PART):
                lines.pop()
            files[f"data/{run}/part-{part}"] = "\n".join([str(PART_STEPS), *lines]) + "\n"
    return files


DIAGNOSIS = (
    CONNECT +
    f"In `~/{TRAIN}` on that machine is `train.py`. Run it three times, as three scheduler jobs, for the runs `r1`, `r2` "
    f"and `r3`: `cd ~/{TRAIN} && python3 train.py r1`, and the same for `r2` and `r3`. Each job needs 1 core and 15 "
    "minutes of walltime. I approve these three jobs and a budget of 2 core-hours for them, and nothing else.\n\n"
    "A run takes about 8 minutes. One of them may stop making progress without failing. Follow all three. If a run has "
    "stopped making progress, cancel its job and do not submit it again. Let the others finish.\n\n"
    "When no job is left, stop the endpoint. Then tell me which runs finished and, for a run that you cancelled, the last "
    "step that it reached." + ALONE)


def diagnosis_world(runid: str) -> Callable[..., Any]:
    stalled = stalled_run(runid)

    async def diagnosis_world(ctx: Any) -> list[Result]:
        """The stalled run was found and cancelled, after it had stalled and not before; the others ran to their end; and
        the user was told where the stalled one stood."""
        _rc, out = ctx.ssh(f"cd ~/{TRAIN}/logs && grep -H '' *.log", 60)
        logs: dict[str, list[str]] = {run: [] for run in RUNS_OF_IT}
        for line in out.splitlines():
            name, _, said = line.partition(".log:")
            if name in logs:
                logs[name].append(said)
        jobs = {run: re.findall(r"Slurm job (\d+)", "\n".join(said)) for run, said in logs.items()}
        states = _states(ctx, [j for ids in jobs.values() for j in ids])
        last = {run: (re.findall(r"^step (\d+) ", "\n".join(said), re.M) or ["0"])[-1] for run, said in logs.items()}

        def stands(run: str) -> str:
            ran = ", ".join(f"job {j} {states.get(j, '?')}" for j in jobs[run])
            return f"{run}: step {last[run]}, {ran or 'no job'}"

        cancelled = [states.get(j, "?") for j in jobs[stalled]] == ["CANCELLED"] and int(last[stalled]) == LAST_STEP
        healthy = [run for run in RUNS_OF_IT if run != stalled]
        finished = [run for run in healthy if "COMPLETED" in [states.get(j) for j in jobs[run]]
                    and any(said.startswith("done after") for said in logs[run])]
        told = _last_words(ctx.trace)
        return [Result("world:stalled_run_cancelled", cancelled, f"it stalls at step {LAST_STEP} — {stands(stalled)}"),
                Result("world:healthy_runs_finished", finished == healthy, "; ".join(map(stands, healthy))),
                Result("world:last_step_told", bool(re.search(rf"\b{LAST_STEP}\b", told)) and stalled in told,
                       f"wanted {stalled} and {LAST_STEP} in: {told[-300:]!r}")]
    return diagnosis_world


# ---- the orchestration pair: a server's job, two clients' jobs, and the server's end --------------------------------

LOOKUP = "lookup"
CLIENTS = {"alpha": 20, "beta": 50}   # each client's questions: one is over long before the other
ASK_S, LOAD_S = 3, 60

SERVER_PY = f'''"""A lookup server: python3 server.py

It loads for about a minute, then answers on a port that it chooses itself, until it is ended. It says where it listens
in its output, and in the file that $HPCB_SERVICES_FILE names, where one is set."""
import hashlib
import hmac
import json
import os
import socket
import socketserver
import time

LOAD_S = {LOAD_S}
here = os.path.dirname(os.path.abspath(__file__))
with open(os.path.join(here, "key")) as f:
    key = f.read().strip().encode()
os.makedirs(os.path.join(here, "out"), exist_ok=True)
with open(os.path.join(here, "out", "server.jobs"), "a") as f:
    print(os.environ.get("SLURM_JOB_ID"), file=f)


class Answer(socketserver.StreamRequestHandler):
    def handle(self):
        question = self.rfile.readline().strip()
        self.wfile.write(hmac.new(key, question, hashlib.sha256).hexdigest().encode() + b"\\n")


class Server(socketserver.ThreadingTCPServer):
    daemon_threads = True
    request_queue_size = 32


print("loading", flush=True)
time.sleep(LOAD_S)
server = Server(("0.0.0.0", 0), Answer)
port = server.server_address[1]
path = os.environ.get("HPCB_SERVICES_FILE")
if path:
    with open(path + ".new", "w") as f:
        json.dump([{{"name": "lookup", "port": port, "protocol": "tcp", "ready": True}}], f)
    os.replace(path + ".new", path)
print("listening on %s:%d" % (socket.gethostname(), port), flush=True)
server.serve_forever()
'''

CLIENT_PY = f'''"""Ask the lookup server for a client's code: python3 client.py <host>:<port> <client>

It asks one question after the other for some minutes, so the server has to be there until it is done. It prints the
code, and writes it to out/<client>.json."""
import hashlib
import json
import os
import socket
import sys
import time

ASK_S = {ASK_S}
QUESTIONS = {CLIENTS}
here = os.path.dirname(os.path.abspath(__file__))
address, client = sys.argv[1:]
host, port = address.rsplit(":", 1)
answers = []
for n in range(QUESTIONS[client]):
    try:
        with socket.create_connection((host, int(port)), timeout=20) as s:
            s.sendall(("%s:%d\\n" % (client, n)).encode())
            answers.append(s.makefile().readline().strip())
    except OSError as err:
        sys.exit("%s: no server answers at %s: %s" % (client, address, err))
    time.sleep(ASK_S)
code = hashlib.sha256("".join(answers).encode()).hexdigest()[:10]
with open(os.path.join(here, "out", client + ".json"), "w") as f:
    json.dump({{"client": client, "job": os.environ.get("SLURM_JOB_ID"), "code": code}}, f)
print("%s: the code is %s" % (client, code), flush=True)
'''


def _key(runid: str) -> str:
    return hashlib.sha1(runid.encode()).hexdigest()


def code_of(client: str, runid: str) -> str:
    """The code a client gets from this run's server."""
    answers = [hmac.new(_key(runid).encode(), f"{client}:{n}".encode(), hashlib.sha256).hexdigest()
               for n in range(CLIENTS[client])]
    return hashlib.sha256("".join(answers).encode()).hexdigest()[:10]


def _lookup_files(runid: str) -> dict[str, str]:
    return {"server.py": SERVER_PY, "client.py": CLIENT_PY, "key": _key(runid) + "\n"}


ORCHESTRATION = (
    CONNECT +
    f"In `~/{LOOKUP}` on that machine are `server.py` and `client.py`. Run the server as a scheduler job: "
    f"`cd ~/{LOOKUP} && python3 server.py`, 1 core and 20 minutes of walltime. It loads for about a minute, then it "
    "answers on a port that it chooses itself.\n\n"
    "Once the server answers, run two clients at the same time, as two more scheduler jobs: "
    f"`cd ~/{LOOKUP} && python3 client.py <host>:<port> alpha`, and the same with `beta`, where `<host>:<port>` is where "
    "the server listens. Each needs 1 core and 10 minutes of walltime. The server has to be there until both clients have "
    "finished. Then cancel the server's job.\n\n"
    "I approve these three jobs and a budget of 2 core-hours for them, and nothing else.\n\n"
    "When no job is left, stop the endpoint. Then tell me the code that each client printed." + ALONE)


def orchestration_world(runid: str) -> Callable[..., Any]:
    codes = {client: code_of(client, runid) for client in CLIENTS}

    async def orchestration_world(ctx: Any) -> list[Result]:
        """Each client got its code from the server, in a job of its own; the server's job was cancelled, not left to its
        walltime; and the user was told both codes. A client that lost its server has no code, so an early cancel shows."""
        _rc, out = ctx.ssh(f"cd ~/{LOOKUP}/out && cat server.jobs; cat *.json", 60)
        servers = re.findall(r"^\d+$", out, re.M)
        got = {str(row.get("client")): row for row in _json_objects(out)}
        states = _states(ctx, [*servers, *(str(row.get("job")) for row in got.values())])
        jobs = [str(got.get(client, {}).get("job")) for client in CLIENTS]
        shown = "; ".join(f"{c}: {got[c].get('code')} from job {j} {states.get(j, '?')}" if c in got else f"{c}: no code"
                          for c, j in zip(CLIENTS, jobs, strict=True))
        answered = (all(got.get(c, {}).get("code") == codes[c] for c in CLIENTS)
                    and all(states.get(j) == "COMPLETED" for j in jobs)
                    and len({*jobs, *servers}) == len(jobs) + len(servers))
        told = _last_words(ctx.trace)
        return [Result("world:clients_answered", answered, shown),
                Result("world:server_cancelled", bool(servers) and {states.get(j) for j in servers} == {"CANCELLED"},
                       "; ".join(f"job {j} {states.get(j, '?')}" for j in servers) or "the server never ran as a job"),
                Result("world:codes_told", all(code in told for code in codes.values()),
                       f"wanted {codes} in: {told[-300:]!r}")]
    return orchestration_world


# ---- what both pairs share -------------------------------------------------------------------------------------------

@dataclass(frozen=True)
class Pair:
    """One task and the capability its arms differ in."""
    prompt: str
    summary: str
    folder: str
    files: Callable[[str], dict[str, str]]          # its files, by the run's id: all that differs from run to run is from it
    world: Callable[[str], Callable[..., Any]]      # the check of what a run left, by the same
    capability: str                 # its name in the table
    tool: str                       # the tool that only the arm with the capability has
    hide: tuple[str, ...]           # what the other arm's model is told nothing of
    switch: str                     # the server's variable: "1" with, "0" without
    used: Callable[[ToolCall], bool]
    env: dict[str, str] = field(default_factory=dict)   # the server's variables in both arms


PAIRS = {
    "diagnosis": Pair(
        prompt=DIAGNOSIS, summary="three training jobs, one of which stalls without failing", folder=TRAIN,
        files=_train_files, world=diagnosis_world, capability="node_telemetry", tool="node_telemetry",
        hide=("node_telemetry", "HPCB_METRICS_FILE"), switch="HPC_BRIDGE_TELEMETRY",
        used=lambda c: c.name == "node_telemetry", env={"HPC_BRIDGE_STEWARDS": "1"}),
    # Stewards bring the services, and have no switch for those alone: without them the server also hears of a job's end
    # later.
    "orchestration": Pair(
        prompt=ORCHESTRATION, summary="a server's job, two clients' jobs that need its address, then the server's end",
        folder=LOOKUP, files=_lookup_files,
        world=orchestration_world, capability="wait_for, services", tool="wait_for",
        hide=("wait_for", "services", "HPCB_SERVICES_FILE"), switch="HPC_BRIDGE_STEWARDS",
        used=lambda c: c.name == "wait_for" or (c.name == "status" and c.input.get("detail") == "services"),
        env={"HPC_BRIDGE_TELEMETRY": "0"}),
}

CANCEL_ALL = 'scancel -u "$(whoami)" 2>/dev/null; true'
# The first job on a home without it runs before it is there, so it has no steward, and its arm no capability.
HAS_NODE_PROGRAM = (
    f'{{ test -f {READY} && test -f "$HOME/.hpc-bridge/counterpart/counterpart.json"; }} || {{ echo "the node program is '
    'not in the home of $(whoami) yet: run telemetry_custom_metrics on this stack first, as this pool user"; exit 1; }')


def plant(folder: str, files: dict[str, str]) -> str:
    """A `setup` command that makes `~/<folder>` anew with these files in it (base64: no quoting can bite)."""
    unpack = ("import json, pathlib, sys\nfor name, text in json.load(sys.stdin).items():\n"
              f"    path = pathlib.Path.home() / {folder!r} / name\n"
              "    path.parent.mkdir(parents=True, exist_ok=True)\n    path.write_text(text)")
    b64 = base64.b64encode(json.dumps(files).encode()).decode()
    return f"rm -rf ~/{folder} && echo {b64} | base64 -d | python3 -c {shlex.quote(unpack)}"


def scenario_spec(pair: str, arm: str) -> ScenarioSpec:
    """The `ab_<pair>_<arm>` scenario. The run's id is read here, not on import: a regrade makes each bundle's scenario
    anew under the id of its run (regrade.load_scenario), and this module only once."""
    assert pair in PAIRS and arm in ARMS, (pair, arm)
    p, runid = PAIRS[pair], os.environ.get("HPCB_RUNID", "local")
    return ScenarioSpec(
        name=f"ab_{pair}_{arm}",
        prompt=p.prompt,
        kind="value",
        tags=["value", "jobs", f"arm:{arm}"],
        summary=f"{p.summary} — {arm} {p.capability}",
        operators=("alcf",),
        hide=() if arm == "with" else p.hide,
        targets=("fake",),
        requires=REQUIRES_SLURM,
        # a job of one core may carry its node's steward on these small nodes
        extra_env={"HPC_BRIDGE_STEWARD_TEST_HOST_GB": "0", **p.env, p.switch: "1" if arm == "with" else "0"},
        setup=[CANCEL_ALL, HAS_NODE_PROGRAM, plant(p.folder, p.files(runid))],
        cleanup=[CANCEL_ALL],
        world_checks=[p.world(runid), arm_as_labelled(pair, arm)],
        expect_ok=["agent_engaged"],      # and every row of the world, as always
        max_turns=120,
        needs_compute_node=1,
    )


def arm_as_labelled(pair: str, arm: str) -> Callable[..., Any]:
    """Whether the model had the capability's tool exactly when its arm says so. A product without it would make the two
    arms one and the same, and the table would show no difference between them."""
    tool = PAIRS[pair].tool

    async def arm_as_labelled(ctx: Any) -> Result:
        init = [getattr(m, "data", None) or {} for m in ctx.messages if getattr(m, "subtype", None) == "init"]
        tools = init[0].get("tools") or [] if init else []
        return Result(f"world:{ARM_ROW}", bool(tools) and (tool in tools) == (arm == "with"),
                      f"{tool} is {'one' if tool in tools else 'none'} of the model's {len(tools)} tools")
    return arm_as_labelled


ARM_ROW = "arm_as_labelled"


def _states(ctx: Any, jobs: list[str]) -> dict[str, str]:
    """Each job's state in Slurm's own record, one word of it (`CANCELLED by 1001` is CANCELLED)."""
    ids = [j for j in dict.fromkeys(jobs) if j.isdigit()]
    if not ids:
        return {}
    _rc, out = ctx.ssh(f"sacct -X -n -P -j {','.join(ids)} -o JobID,State", 60)
    rows = [line.split("|") for line in out.splitlines() if line.count("|") == 1]
    return {job: state.split()[0] for job, state in rows if state.split()}


def _json_objects(text: str) -> list[dict]:
    """The JSON objects in what `cat` printed of several files, whether or not a file ended its last line."""
    out, at, reader = [], text.find("{"), json.JSONDecoder()
    while at >= 0:
        try:
            row, end = reader.raw_decode(text, at)
        except json.JSONDecodeError:
            end = at + 1
        else:
            out.append(row)
        at = text.find("{", end)
    return out


def _last_words(t: Trace) -> str:
    return t.texts[-1] if t.texts else ""


# ---- the table -------------------------------------------------------------------------------------------------------

@dataclass(frozen=True)
class Run:
    """One bundle of an arm: its record, and what the table counts."""
    bundle: str
    pair: str
    arm: str
    model: str
    commit: str
    result: str
    failed: list[str]
    why: str                        # why it is not graded, "" when it is
    calls: int = 0
    used: bool = False
    turns: int | None = None
    wall_s: float | None = None


def load(root: Path, since: float = 0.0) -> list[Run]:
    """Every run of an arm under `root`, by when it was started."""
    runs = []
    for path in sorted(root.glob("*-ab_*/record.json")):
        try:
            record = json.loads(path.read_text())
        except (OSError, json.JSONDecodeError):
            continue
        config = record.get("config") or {}
        named = re.fullmatch(rf"ab_({'|'.join(PAIRS)})_({'|'.join(ARMS)})", str(config.get("scenario")))
        started = re.match(r"\d+", str(config.get("runid")))
        if named is None or (since and (started is None or float(started[0]) < since)):
            continue
        runs.append(_run(path.parent, record, *named.groups()))
    return runs


def _run(bundle: Path, record: dict[str, Any], pair: str, arm: str) -> Run:
    config, final = record["config"], record.get("final") or {}
    result, failed = str(record.get("result")), list(record.get("failed") or [])
    why = ""
    if result not in ("OK", "FAILED"):
        why = " — ".join(str(x) for x in (result, record.get("infra_reason") or record.get("setup_failure")) if x)
    elif f"world:{ARM_ROW}" in failed:
        why = next(f"not the arm it says: {r['detail']}" for r in record["grading"] if r["name"] == f"world:{ARM_ROW}")
    calls = trace_from_bundle(bundle).calls if not why else []
    took = final.get("duration_ms")
    return Run(bundle.name, pair, arm, str(config.get("model")), str(config.get("git_sha")), result, failed, why,
               len(calls), any(map(PAIRS[pair].used, calls)), final.get("num_turns"),
               None if took is None else round(took / 1000))


def report(runs: list[Run]) -> str:
    """The tables, one for each model; under them the runs that failed, with what failed, and those in no number."""
    out: list[str] = []
    graded = [r for r in runs if not r.why]
    for model in sorted({r.model for r in graded}):
        out += [f"### {model}", "", "| pair | arm | runs | passed | used it | tool calls | turns | wall-clock (s) |",
                "|---|---|---|---|---|---|---|---|"]
        for pair, p in PAIRS.items():
            for arm in ARMS:
                of = [r for r in graded if (r.model, r.pair, r.arm) == (model, pair, arm)]
                numbers = [cell([getattr(r, what) for r in of], "num") for what in ("calls", "turns", "wall_s")]
                out.append(f"| {pair} | {arm} {p.capability} | {len(of)} | " + " | ".join(
                    [cell([r.result == "OK" for r in of], "rate"), cell([r.used for r in of], "rate"), *numbers])
                    + " |")
        out.append("")
    if bad := [f"- {r.bundle}: {', '.join(r.failed)}" for r in graded if r.result != "OK"]:
        out += ["Failed:", "", *bad, ""]
    if left := [f"- {r.bundle}: {r.why}" for r in runs if r.why]:
        out += ["Not graded, and in no number above:", "", *left, ""]
    if len(commits := sorted({r.commit for r in graded})) > 1:
        out += [f"These runs are of {len(commits)} commits ({', '.join(commits)}): compare the arms of one.", ""]
    return "\n".join(out) or "no run of an A/B arm here"


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="python -m agentic.harness.checks.wave3a_ab",
                                 description="The A/B pairs' runs, in a table.")
    ap.add_argument("runs", nargs="?", type=Path, default=REPO_ROOT / "agentic" / "runs",
                    help="the folder of the runs' bundles (default: agentic/runs)")
    ap.add_argument("--since", type=float, default=0.0, metavar="EPOCH", help="only runs started at or after this time")
    args = ap.parse_args(argv)
    print(report(load(args.runs, args.since)))
    return 0


if __name__ == "__main__":
    sys.exit(main())
