"""services_live — what a program on a compute block can say of itself, and one wait for it, on a real machine: its node's
address on the facility's network, a service it runs, numbers of its own, and its end. One block, one command. A fake
cluster, or the personal route of a real facility; scripted.

    HPCB_OPERATOR=script HPCB_TARGET=fake HPCB_FAKE_PROFILE=pbs python -m agentic run services_live        # free
    HPCB_OPERATOR=script python -m agentic run --dry-run --target facility:crux:personal services_live    # bills without --dry-run

THE SCRIPT: connect; one block of BLOCK_WALLTIME; one command on it, a small HTTP server bound to `$HPCB_FABRIC_HOST`. It
writes a flat JSON object to `$HPCB_METRICS_FILE`, a negative number in it, and a list to `$HPCB_SERVICES_FILE`: itself
(`hello`), and an entry that claims a `host` of its own, 127.0.0.1 (`elsewhere`). Then: `status(detail="services")` until
`hello` listens; the login node asks it for its word, at the address shown; `node_telemetry` until the numbers are there;
the login node tells the program to end soon, and `wait_for` waits for that; its output; stop. Every step is taken
whatever the one before it showed, so that one block answers for all of them, and the program ends by itself after RUNS_S.

GRADED: `fabric_host_is_the_nics` (the address the command was told is its node's, on the interface the facility names),
`service_shown` (host, port, listening, not loopback, walltime left), `host_in_file_refused`, `numbers_shown` (exactly,
beside the node's CPU and memory), `wait_ends_with_the_command`, `output_whole`, the last stop `down`. World: another
machine reached the service at the address shown (`world:reached_over_fabric`); the interface is not in the node program's
settings, which machines that share a home share (`world:interface_not_in_the_home`); one block, billed as the scheduler
says.
"""
from __future__ import annotations

import json
import re
import secrets
import shlex
import time
from typing import Any

import yaml

from agentic.harness.checks import batch_checks as bc
from agentic.harness.checks import repl_checks as rc
from agentic.harness.checks import wait_checks as wc
from agentic.harness.checks.invariants import Result, Trace
from agentic.harness.spec import ScriptOps, script_scenario
from agentic.harness.world import real_facility

BLOCK_WALLTIME = "00:05:00"           # the shortest that Crux's debug queue takes
HELLO, ELSEWHERE = "hello", "elsewhere"
META = {"slots": 4}
NUMBERS = {"loss": -1.25, "step": 12.0}
RUNS_S = 150                          # the program's own end, when nobody tells it to end: inside the block's walltime
ENDS_AFTER_S = 15                     # told to end, it runs on this long, so that the wait for it is there first
SHOWN_WAIT_S = 45.0                   # a node looks at the file every 2-5 s
NUMBERS_WAIT_S = 90.0                 # and takes a sample of itself once a minute
WOKEN_WITHIN_S = 15.0                 # the wait's answer after the program's end, by two clocks that both keep time
FAKE_NIC = "eth0"                     # the fake nodes' network
SETTINGS = "$HOME/.hpc-bridge/counterpart/counterpart.json"
MARK = "HPCB_LIVE"                    # the script's words, and the program's: `HPCB_LIVE <what> <json>`

# Python 3.6 or newer (a node's own), and no module that asks the network for a name.
SERVER = f"""
import fcntl, json, os, socket, struct, sys, time
word, runs_s = sys.argv[1], float(sys.argv[2])
def say(what, of):
    print("{MARK} " + what + " " + json.dumps(of), flush=True)
def put(path, of):
    with open(path + ".part", "w") as f:
        json.dump(of, f)
    os.replace(path + ".part", path)
def address(nic):
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
        try:
            return socket.inet_ntoa(fcntl.ioctl(s.fileno(), 0x8915, struct.pack("256s", nic.encode()[:15]))[20:24])
        except OSError:
            return ""
fabric = os.environ["HPCB_FABRIC_HOST"]
server = socket.socket()
server.bind((fabric, 0))
server.listen(8)
server.settimeout(1)
port = server.getsockname()[1]
say("record", {{"node": socket.gethostname(), "fabric_host": fabric, "port": port,
               "addresses": {{nic: address(nic) for _i, nic in socket.if_nameindex()}}}})
put(os.environ["HPCB_METRICS_FILE"], {NUMBERS!r})
put(os.environ["HPCB_SERVICES_FILE"], [
    {{"name": "{HELLO}", "port": port, "protocol": "http", "ready": True, "meta": {META!r}}},
    {{"name": "{ELSEWHERE}", "port": port, "host": "127.0.0.1"}}])
end = time.monotonic() + runs_s
while time.monotonic() < end:
    try:
        client, peer = server.accept()
    except socket.timeout:
        continue
    try:
        client.settimeout(5)
        asked = client.recv(1000).decode("latin-1").split()[1:2]
        if asked == ["/end"]:
            end = min(end, time.monotonic() + {ENDS_AFTER_S})
        body = json.dumps({{"word": word, "you": peer[0]}}).encode()
        client.sendall(b"HTTP/1.0 200 OK\\r\\nContent-Length: %d\\r\\n\\r\\n" % len(body) + body)
        say("asked", {{"from": peer[0], "for": asked}})
    except OSError:
        pass
    finally:
        client.close()
say("end", {{"at": time.time()}})
"""
CLIENT = """
import http.client, sys
c = http.client.HTTPConnection(sys.argv[1], int(sys.argv[2]), timeout=10)
c.request("GET", sys.argv[3])
print(c.getresponse().read().decode())
"""


def _program(text: str, *args: Any) -> str:
    return shlex.join(["python3", "-c", text, *map(str, args)])


# ---- the script ---------------------------------------------------------------------------------------------------------

async def _connect(ops: ScriptOps) -> tuple[str, dict[str, Any]]:
    """Connected, the login shape up: (the interface the facility names, what the block is asked for beside its walltime)."""
    run = real_facility.RUN
    if run is None:
        await bc.connect_byo(ops, interface=FAKE_NIC)
        return FAKE_NIC, {"partition": "debug", "account": "hpcb"}
    limits = json.loads(run.limits.read_text())
    entry = yaml.safe_load(run.catalog.read_text())[0]
    deadline = time.monotonic() + bc.LOGIN_UP_WAIT_S
    r = await ops.call("connect_facility", facility=ops.facility)
    while r.get("phase") == "provisioning" and time.monotonic() < deadline:
        await ops.sleep(bc.POLL_S)
        r = await ops.call("connect_facility", facility=ops.facility)
    if r.get("phase") != "needs_account":
        ops.abort(f"the login shape did not come up: phase={r.get('phase')!r} {bc._brief(r)!r}")
    return entry["compute"]["interface"], {"partition": limits["partition"], "account": limits["account"]}


async def _serve(ops: ScriptOps) -> tuple[dict[str, Any], dict[str, Any]]:
    """The program's run on a block that is up, from its start to its end: (`hello` as shown, the command's answer)."""
    began, word = time.monotonic(), secrets.token_hex(8)
    first = await ops.call("run_shell", command=_program(SERVER, word, RUNS_S), shape="compute")
    task = first.get("task_id")
    if first.get("phase") != "running" or not task:
        await bc.stop(ops)
        ops.abort(f"the program did not run on: {rc.said(first)}")

    async def hello() -> dict[str, Any]:
        r = await ops.call("status", detail="services", active_only=True)
        s = _named(r, HELLO)
        return s if s.get("listening") else {}

    async def ask(path: str) -> dict[str, Any]:
        code, out = await ops.world(_program(CLIENT, shown.get("host"), shown.get("port"), path)) if shown else (1, "")
        return json.loads(out.strip().splitlines()[-1]) if code == 0 and out.strip() else {"rc": code, "out": out[-300:]}

    async def numbers() -> bool:
        return any(n.get("custom") for n in (await ops.call("node_telemetry", id="block")).get("nodes") or [])

    shown = await ops.wait_until(hello, timeout_s=SHOWN_WAIT_S, interval_s=2.0, label=f"{HELLO} shown listening")
    ops.say(f"{MARK} shown {json.dumps({'after_s': round(time.monotonic() - began, 1)})}")
    got = await ask("/word")
    ops.say(f"{MARK} reached {json.dumps({'word': word, 'got': got})}")
    await ops.wait_until(numbers, timeout_s=NUMBERS_WAIT_S, interval_s=5.0, label="the program's own numbers")
    ops.say(f"{MARK} numbers {json.dumps({'after_s': round(time.monotonic() - began, 1)})}")
    await ask("/end")
    await wc.wait_for(ops, [task], 90.0)
    ops.say(f"{MARK} woken {json.dumps({'at': time.time()})}")
    return shown, await ops.call("poll_task", task_id=task)


async def SCRIPT(ops: ScriptOps) -> str:
    async def settings() -> list[str] | None:
        code, out = await ops.world(f"cat \"{SETTINGS}\"")
        return sorted(json.loads(out)) if code == 0 else None

    nic, where = await _connect(ops)
    ops.say(f"{MARK} before {json.dumps({'nic': nic, 'settings': await settings()})}")
    up = await rc.block_up(ops, walltime=BLOCK_WALLTIME, **where)
    shown, out = await _serve(ops)
    s = await bc.stop(ops)
    await rc.settle(ops)
    ops.say(f"{MARK} after {json.dumps({'nic': nic, 'settings': await settings()})}")
    return (f"block {up.get('block_job_id')!r}: {HELLO} at {shown.get('host')}:{shown.get('port')}; the command "
            f"{out.get('phase')!r}; stop {s.get('status')!r}")


# ---- graders ------------------------------------------------------------------------------------------------------------

def _services(answer: Any) -> list[dict]:
    """Every service in an answer, wherever its list is."""
    if isinstance(answer, list):
        return [s for x in answer for s in _services(x)]
    if not isinstance(answer, dict):
        return []
    here = [s for s in answer.get("services") or [] if isinstance(s, dict)] if "services" in answer else []
    return here + [s for k, v in answer.items() if k != "services" for s in _services(v)]


def _named(answer: Any, name: str) -> dict:
    return next((s for s in _services(answer) if s.get("name") == name), {})


def _said(t: Trace, what: str) -> dict:
    """What the script said of `what` ({}: nothing)."""
    head = f"{MARK} {what} "
    return next((json.loads(x.removeprefix(head)) for x in t.texts if x.startswith(head)), {})


def _output(t: Trace) -> str:
    """What the polls gave: a task's own pieces as they came, and one task's after another's on a line of its own."""
    tasks: dict[Any, str] = {}
    for _i, c in t.named("poll_task"):
        tasks[c.input.get("task_id")] = tasks.get(c.input.get("task_id"), "") + rc.stdout(c.result or {})
    return "\n".join(tasks.values())


def _told(t: Trace, what: str) -> dict:
    """What the program printed of `what`, as its output came back ({}: nothing)."""
    m = re.search(rf"^{MARK} {what} (\{{.*\}})$", _output(t), re.M)
    return json.loads(m.group(1)) if m else {}


def fabric_host_is_the_nics(t: Trace) -> Result:
    """The address the command was told is its node's own on the interface the facility names, and no loopback."""
    rec, nic = _told(t, "record"), str(_said(t, "before").get("nic"))
    host = rec.get("fabric_host")
    ok = bool(host) and host == rec["addresses"].get(nic) and not str(host).startswith("127.")
    return Result("fabric_host_is_the_nics", ok, f"HPCB_FABRIC_HOST {host}; the node's {nic} {rec.get('addresses', {}).get(nic)}"
                  if rec else "the program's record did not come back")


def service_shown(t: Trace) -> Result:
    """`hello` was shown where it is, listening, with the walltime its block has left."""
    name, rec = "service_shown", _told(t, "record")
    seen = [s for _i, c in t.named("status") if (s := _named(c.result, HELLO)).get("listening")]
    if not seen or not rec:
        return Result(name, False, "never shown listening" if rec else "the program's record did not come back")
    s, left = seen[-1], seen[-1].get("walltime_left_s")
    want = {"host": rec["fabric_host"], "port": rec["port"], "protocol": "http", "ready": True, "loopback_only": False,
            "stale": False, "meta": META}
    wrong = {k: s.get(k) for k, v in want.items() if s.get(k) != v}
    if not isinstance(left, int | float) or not 0 < left <= 300:
        wrong["walltime_left_s"] = left
    return Result(name, not wrong, f"at {s.get('host')}:{s.get('port')}, {left} s left, shown "
                  f"{_said(t, 'shown').get('after_s')} s after the command was sent" + (f"; wrong: {wrong}" if wrong else ""))


def host_in_file_refused(t: Trace) -> Result:
    """No answer has the entry that claims a host of its own, nor a service at the address it claimed."""
    seen = [s for c in t.calls for s in _services(c.result)]
    bad = [s for s in seen if s.get("name") == ELSEWHERE or str(s.get("host")).startswith(("127.", "localhost", "::1"))]
    return Result("host_in_file_refused", bool(seen) and not bad, f"in {bad[:2]}" if bad else f"in none of {len(seen)} shown")


def numbers_shown(t: Trace) -> Result:
    """The program's numbers, the negative one too, beside the node's own CPU and memory; or the node says that it cannot
    read the CPU time of the job alone (SDSC Expanse's count it for all jobs together)."""
    nodes = [n for _i, c in t.named("node_telemetry") for n in (c.result or {}).get("nodes") or [] if n.get("custom")]
    if not nodes:
        return Result("numbers_shown", False, "in no answer of node_telemetry")
    n = nodes[-1]
    own = {k: v for k, v in n.items() if k.startswith(("cpu", "mem", "node_cpu", "node_mem")) and v is not None}
    unread = n.get("unread") or []
    ok = n["custom"] == NUMBERS and (any("cpu" in k for k in own) or "cpu" in unread) and any("mem" in k for k in own)
    return Result("numbers_shown", ok, f"{n['custom']} beside {own}, unread {unread}, {_said(t, 'numbers').get('after_s')} s after the "
                  "command was sent")


def wait_ends_with_the_command(t: Trace) -> Result:
    """wait_for answered soon after the program's end, naming it, and before its limit."""
    name, end, woken = "wait_ends_with_the_command", _told(t, "end").get("at"), _said(t, "woken").get("at")
    waits = wc.waits(t)
    if not waits or end is None or woken is None:
        return Result(name, False, f"{len(waits)} wait(s); the program's end {end}")
    r, late = waits[-1][1].result or {}, woken - end
    ok = r.get("phase") == "changed" and len(r.get("woke") or []) == 1 and -2.0 <= late <= WOKEN_WITHIN_S
    return Result(name, ok, f"phase {r.get('phase')!r}, woke {r.get('woke')}, {late:.1f} s after the program's end")


def output_whole(t: Trace) -> Result:
    """Waited for, the command's output is still all there, and it ended well."""
    ends = [c.result or {} for _i, c in t.named("poll_task")]
    ok = bool(ends) and rc.ran(ends[-1]) and bool(_told(t, "record")) and bool(_told(t, "end"))
    return Result("output_whole", ok, rc.said(ends[-1]) if ends else "it was not asked for")


async def reached_over_fabric(ctx) -> Result:
    """world: the login node asked the service at the address shown, and had this run's own word from it."""
    said = _said(ctx.trace, "reached")
    got = said.get("got") or {}
    return Result("world:reached_over_fabric", bool(said) and got.get("word") == said["word"],
                  f"the login node, seen as {got.get('you')}, had the word" if got.get("word") else f"it had {got}")


async def interface_not_in_the_home(ctx) -> Result:
    """world: the node program's settings, in a home that other machines may share, do not name this one's interface."""
    name, was = "world:interface_not_in_the_home", _said(ctx.trace, "before").get("settings")
    code, out = ctx.ssh(f"cat \"{SETTINGS}\"")
    if code != 0:
        return Result(name, False, "the settings could not be read")
    now, nic = json.loads(out), str(_said(ctx.trace, "before").get("nic"))
    return Result(name, "interface" not in now and nic not in out, f"they hold {sorted(now)}; before the run {was}")


SCENARIO = script_scenario(
    name="services_live",
    targets=("fake", "facility"),
    requires={"login_nodes": 1},
    summary=("one block, one command: its node's address on the facility's network, a service reached there, numbers of its "
             "own in node_telemetry, and wait_for ends with it"),
    tags=["fake", "facility", "session", "services", "telemetry", "wait", "scripted"],
    needs_compute_node=True,
    # the program outlives the wait for it at once; node samples ride the stewards, and both are off in a cell by default
    extra_env={"HPC_BRIDGE_SYNC_WAIT_S": "5", "HPC_BRIDGE_STEWARDS": "1", "HPC_BRIDGE_TELEMETRY": "1"},
    script=SCRIPT,
    extra_invariants=[fabric_host_is_the_nics, service_shown, host_in_file_refused, numbers_shown, wait_ends_with_the_command,
                      output_whole, bc.stop_down],
    world_checks=[reached_over_fabric, interface_not_in_the_home, rc.one_session_block, *rc.ROW_CHECKS],
    expect_ok=["agent_engaged", "fabric_host_is_the_nics", "service_shown", "host_in_file_refused", "numbers_shown",
               "wait_ends_with_the_command", "output_whole", "stop_down", "ends_with_stop"],
)
