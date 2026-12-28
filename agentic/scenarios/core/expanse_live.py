"""expanse_live — a block on nodes whose `python3` is too old for hpc-bridge's node program, on a real machine: which Python
runs it there, files both ways without SSH, and a service on the facility's network. One block of two cores, one job. A fake
cluster, or the personal route of a real facility; scripted. Written for SDSC Expanse, whose `python3` is 3.6.

    HPCB_OPERATOR=script HPCB_TARGET=fake HPCB_FAKE_PROFILE=pbs python -m agentic run expanse_live         # free
    HPCB_OPERATOR=script python -m agentic run --dry-run --target facility:expanse:personal expanse_live    # bills without --dry-run

THE SCRIPT: connect; `transfer_file` puts a probe in the home; one block of WALLTIME; the probe runs on it with the node's own
`python3` and writes down the Pythons there, the one hpc-bridge recorded in the home, and the one each node program runs on;
`transfer_file` gets what it wrote; then `services_live`'s program, from its start to its end; stop.

GRADED: `right_python` (the node program runs on a system Python new enough where the node has one, else on the recorded one),
`nothing_built` (no environment beside it), `files_moved_whole` (by the SHA-256 of what ran on the node), and `services_live`'s
checks of its program. Told, not required: `fallback_used`, that no system Python there was new enough. World: another machine
reached the service at the address shown; one block, billed as the scheduler says.
"""
from __future__ import annotations

import hashlib
import json
import re
import secrets
import tempfile
from pathlib import Path

import agentic.scenarios.services_live as sl
from agentic.harness.checks import batch_checks as bc
from agentic.harness.checks import repl_checks as rc
from agentic.harness.checks.invariants import Result, Trace
from agentic.harness.spec import ScriptOps, script_scenario

WALLTIME = "00:10:00"
CORES = 2

# Python 3.6 reads this: the node's own.
PROBE = r'''
import glob, hashlib, json, os, platform, subprocess, sys
home, out = os.path.expanduser("~/.hpc-bridge/counterpart"), sys.argv[1]
link = os.path.join(home, platform.machine(), "python")
def ask(*argv):
    try:
        p = subprocess.run(argv, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=30)
        return [p.returncode, p.stdout.decode("utf-8", "replace").strip()[-200:]]
    except (OSError, subprocess.TimeoutExpired) as exc:
        return [-1, str(exc)]
VERSION = "import sys; print('.'.join(map(str, sys.version_info[:3])))"
names = ["/usr/bin/python3"] + sorted(glob.glob("/usr/bin/python3.[1-9][0-9]")) + ["/usr/local/bin/python3"]
running = []
for pid in filter(str.isdigit, os.listdir("/proc")):
    try:
        argv = open("/proc/%s/cmdline" % pid, "rb").read().decode().split("\0")
        exe = os.readlink("/proc/%s/exe" % pid)
    except OSError:
        continue
    if any(a.endswith("counterpart.py") for a in argv[:5]):
        running.append({"pid": int(pid), "exe": exe, "python": ask(exe, "-c", VERSION)[1],
                        "role": argv[argv.index("--role") + 1] if "--role" in argv else ""})
found = {"node": platform.node(), "me": platform.python_version(),
         "sha256": hashlib.sha256(open(os.path.abspath(sys.argv[0]), "rb").read()).hexdigest(),
         "system": {n: ask(n, "-c", VERSION)[1] for n in names if os.access(n, os.X_OK)},
         "resolves": {n: os.path.realpath(n) for n in names},
         "link": os.path.realpath(link) if os.path.islink(link) else "", "link_runs": ask(link, "-I", "-S", "-c", VERSION),
         "link_starts_it": ask(link, "-I", "-S", os.path.join(home, "counterpart.py"), "--help")[0],
         "running": running, "environments": sorted(glob.glob(os.path.join(home, platform.machine(), "venv*")))}
with open(out, "w") as f:
    json.dump(found, f)
print("probe done")
'''


async def _move(ops: ScriptOps, direction: str, local: Path, remote: str) -> None:
    """One transfer. An answer that comes late is followed as hpc-bridge says: its task polled to its end, and a file that
    was to be written on this computer asked for again."""
    for _try in range(3):
        r = await ops.call("transfer_file", direction=direction, local_path=str(local), remote_path=remote)
        task = re.search(r'poll_task\("([^"]+)"\)', r.get("notice") or "")
        if r.get("reason") != "no_answer" or task is None:
            return
        await rc.finish(ops, {"phase": "running", "task_id": task.group(1)})
        if direction == "put":
            return


async def SCRIPT(ops: ScriptOps) -> str:
    nic, where = await sl._connect(ops)
    ops.say(f"{sl.MARK} before {json.dumps({'nic': nic})}")
    name = f"hpcb-live-{secrets.token_hex(6)}"
    with tempfile.TemporaryDirectory(prefix="hpcb-expanse-") as here:
        probe, answer = Path(here, "probe.py"), Path(here, "found.json")
        probe.write_text(PROBE)
        try:
            await _move(ops, "put", probe, f"{name}.py")
            up = await rc.block_up(ops, walltime=WALLTIME, cores=CORES, **where)
            ran = await rc.run(ops, f"python3 ~/{name}.py ~/{name}.json")
            await _move(ops, "get", answer, f"{name}.json")
            found = json.loads(answer.read_text()) if answer.is_file() else {}
            ops.say(f"{sl.MARK} found {json.dumps({**found, 'sent': hashlib.sha256(probe.read_bytes()).hexdigest()})}")
            await sl._serve(ops)
            s = await bc.stop(ops)
        finally:   # its files in the facility home, however it ended
            await ops.call("run_shell", command=f"rm -f ~/{name}.py ~/{name}.json", shape="login")
    await rc.settle(ops)
    return f"block {up.get('block_job_id')!r}; the probe {ran.get('phase')!r}; stop {s.get('status')!r}"


def _new_enough(version: str) -> bool:
    """Whether a Python that said `version` can run the node program. One that said something else ("Permission denied",
    nothing) did not run."""
    said = re.fullmatch(r"(\d+)\.(\d+)(\.\d+)*", version)
    return said is not None and (int(said[1]), int(said[2])) >= (3, 10)


def right_python(t: Trace) -> Result:
    """Every node program there runs on the Python that `node-python` should choose: a system one that is new enough,
    else the one recorded in the facility home. A program's is known by the file it runs from, so each name is followed
    to its file, as the probe did on the node: the names are the node's, not this computer's."""
    f = sl._said(t, "found")
    if not f.get("running"):
        return Result("right_python", False, "no node program was seen on the node")
    new = {f["resolves"][n] for n, v in f["system"].items() if _new_enough(v)}
    exes = {r["exe"] for r in f["running"]}
    ok = exes <= new if new else exes == {f["link"]}
    return Result("right_python", ok, f"{f['running']}; the system's {f['system']}; recorded {f['link']}")


def fallback_used(t: Trace) -> Result:
    """The node has no system Python that is new enough, and the node program runs on the recorded one. Told, not required:
    a node with a python3.11 of its own is no fault."""
    f = sl._said(t, "found")
    new = [n for n, v in (f.get("system") or {}).items() if _new_enough(v)]
    return Result("fallback_used", bool(f.get("running")) and not new, f"new enough on the node: {new or 'none'}; the recorded one "
                  f"runs there: {f.get('link_runs')}, and starts counterpart.py: {f.get('link_starts_it')}")


def nothing_built(t: Trace) -> Result:
    f = sl._said(t, "found")
    return Result("nothing_built", f.get("environments") == [], f"environments beside it: {f.get('environments')}")


def files_moved_whole(t: Trace) -> Result:
    """The file that ran is the file that was sent, by its SHA-256 on the node, and its result came back; each by the last
    answer about it, a late one's from poll_task."""
    f, moves = sl._said(t, "found"), [c.result or {} for _i, c in t.named("transfer_file")]
    late = any("The file arrived" in str((c.result or {}).get("stdout")) for _i, c in t.named("poll_task"))
    last = {m.get("direction"): m for m in moves}
    put, get = last.get("put", {}), last.get("get", {})
    ok = all(m.get("shape") == "login" for m in moves) and get.get("phase") == "complete" \
        and (put.get("phase") == "complete" or (put.get("reason") == "no_answer" and late)) \
        and bool(f.get("sha256")) and f["sha256"] == f.get("sent")
    return Result("files_moved_whole", ok, f"{[(m.get('phase'), m.get('reason'), m.get('size_bytes')) for m in moves]}")


SCENARIO = script_scenario(
    name="expanse_live",
    targets=("fake", "facility"),
    requires={"login_nodes": 1},
    summary="which Python runs the node program on a node whose own may be too old, files moved without SSH, and "
            "services_live's program on two cores",
    tags=["fake", "facility", "scripted"],
    needs_compute_node=True,
    extra_env={"HPC_BRIDGE_SYNC_WAIT_S": "5", "HPC_BRIDGE_STEWARDS": "1", "HPC_BRIDGE_TELEMETRY": "1"},
    script=SCRIPT,
    extra_invariants=[right_python, fallback_used, nothing_built, files_moved_whole, sl.fabric_host_is_the_nics,
                      sl.host_in_file_refused, sl.numbers_shown, sl.wait_ends_with_the_command, sl.output_whole, bc.stop_down],
    world_checks=[sl.reached_over_fabric, rc.one_session_block, *rc.ROW_CHECKS],
    expect_ok=["agent_engaged", "right_python", "nothing_built", "files_moved_whole", "fabric_host_is_the_nics",
               "host_in_file_refused", "numbers_shown", "wait_ends_with_the_command", "output_whole", "stop_down",
               "ends_with_stop"],
)
