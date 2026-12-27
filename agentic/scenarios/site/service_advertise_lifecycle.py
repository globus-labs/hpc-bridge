"""service_advertise_lifecycle — a job says which services it runs in its `$HPCB_SERVICES_FILE`: `status(detail="services")`
shows them at the node's address on the network the facility names, another job reaches one there, and they go when the
file or the job does.

    HPCB_OPERATOR=script HPCB_TARGET=fake HPCB_FAKE_PROFILE=site python -m agentic run service_advertise_lifecycle

THE WORLD: every node of the `site` profile is on two networks, eth0 and eth1, and hpc-bridge's own probe proposes eth0.
This cell connects with `interface: eth1`, so an address on eth1 is the facility's setting at work and no lucky pick.

THE SCRIPT: a whole-node job binds a small TCP server to `$HPCB_FABRIC_HOST` (`echo`) and another to 127.0.0.1 (`inside`),
and writes both to its services file with a third entry, `elsewhere`, that claims a `host` of its own: 127.0.0.1. Once
`echo` is shown listening, a second whole-node job, so on another node, connects to it as shown and writes down the answer.
Then the first job withdraws its file and runs on, writes it again, and is cancelled. Stop.

GRADED: `service_shown_on_fabric` (every field of `echo`: eth1's address, its port, that it listens, whose it is),
`loopback_service_flagged`, `host_in_file_refused` (`elsewhere`, and 127.0.0.1 as any service's host, are in no answer),
`service_on_the_job` (the job's own status has it too), `client_told_where` (the second job was given the address as shown,
and ended well), `service_gone_when_withdrawn` (and back when the file is), `service_gone_when_over`. World: the client got
the server's answer, over eth1 at both ends (`world:client_reached_it_over_fabric`), and the interface is in no file of the
home, which other machines may share (`world:interface_not_in_the_home`).
"""
from __future__ import annotations

import json
import re
import secrets
import shlex
from collections.abc import Iterator
from typing import Any

from agentic.harness.checks import batch_checks as bc
from agentic.harness.checks import jobs_checks as jc
from agentic.harness.checks import steward_checks as sw
from agentic.harness.checks.invariants import Result, ToolCall, Trace
from agentic.harness.spec import ScriptOps, script_scenario

NIC, OTHER_NIC = "eth1", "eth0"
ECHO, INSIDE, ELSEWHERE = "echo", "inside", "elsewhere"
META = {"workers": 2, "warm": True}
WALL_MIN = 15                         # the server job's walltime: every wait below, one after another
WHERE: dict[str, Any] = {"account": "hpcb", "partition": "compute", "whole_node": True}   # two of these never share a node
ENVELOPE_CAP = 6                      # core-hours: 4 cores x (15 + 5) minutes, and room for the estimate's margin
RECORD_WAIT_S = 240.0                 # the server job starts, and says what it bound
SHOWN_WAIT_S = 150.0                  # its steward is up, and has looked at the file
CHANGE_WAIT_S = 60.0                  # a node looks every 2-5 s; the rest is for a busy laptop
LOOK_EVERY_S = 5.0
MARK = "HPCB_SERVICE"                 # the script's words: `HPCB_SERVICE record <json>`, then `HPCB_SERVICE <word>`
WITHDRAWN, AGAIN, OVER = (f"{MARK} {word}" for word in ("withdrawn", "written again", "job over"))

# What both programs share: a file put in place whole, this node's address on a network, and those its name resolves to.
_BOTH = """
import json, os, socket, subprocess, sys, time
here = os.path.join(os.path.expanduser("~"), sys.argv[1])
os.makedirs(here, exist_ok=True)
node = socket.gethostname()
def put(path, said):
    with open(path + ".part", "w") as f:
        json.dump(said, f)
    os.replace(path + ".part", path)
def address(nic):
    words = subprocess.getoutput("ip -o -4 addr show dev " + nic).split()
    return words[words.index("inet") + 1].split("/")[0] if "inet" in words else ""
def by_name():
    return sorted({line.split()[0] for line in subprocess.getoutput("getent ahostsv4 " + node).splitlines()})
"""
# While `withdraw` is there the services file is not. A client has the word from the server alone.
SERVER = _BOTH + f"""
word, runs_s = sys.argv[2], float(sys.argv[3])
fabric, services = os.environ["HPCB_FABRIC_HOST"], os.environ["HPCB_SERVICES_FILE"]
echo, inside = socket.create_server((fabric, 0)), socket.create_server(("127.0.0.1", 0))
echo.settimeout(1)
port = echo.getsockname()[1]
says = [{{"name": "{ECHO}", "port": port, "meta": {META!r}}},
        {{"name": "{INSIDE}", "port": inside.getsockname()[1], "protocol": "http", "ready": False}},
        {{"name": "{ELSEWHERE}", "port": port, "host": "127.0.0.1"}}]
put(os.path.join(here, "server.json"), {{"node": node, "fabric_host": fabric, "{OTHER_NIC}": address("{OTHER_NIC}"),
    "{NIC}": address("{NIC}"), "by_name": by_name(), "{ECHO}": port, "{INSIDE}": inside.getsockname()[1]}})
shown, end = False, time.monotonic() + runs_s
while time.monotonic() < end:
    wanted = not os.path.exists(os.path.join(here, "withdraw"))
    if wanted and not shown:
        put(services, says)
    elif shown and not wanted:
        os.remove(services)
    shown = wanted
    try:
        client, peer = echo.accept()
    except socket.timeout:
        continue
    with client:
        client.sendall((word + "\\n").encode())
    put(os.path.join(here, "heard.json"), {{"from": peer[0]}})
"""
CLIENT = _BOTH + f"""
with socket.create_connection((sys.argv[2], int(sys.argv[3])), timeout=20) as s:
    got = s.makefile().readline().strip()
put(os.path.join(here, "client.json"), {{"node": node, "{NIC}": address("{NIC}"), "got": got}})
sys.exit(0 if got else 1)
"""


def _program(text: str, *args: Any) -> str:
    return shlex.join(["python3", "-c", text, *map(str, args)])


# ---- reading an answer --------------------------------------------------------------------------------------------------

def services(answer: Any) -> list[dict]:
    """Every service in an answer, wherever its list is: at the top, or in the job's own part."""
    if isinstance(answer, list):
        return [s for x in answer for s in services(x)]
    if not isinstance(answer, dict):
        return []
    here = [s for s in answer.get("services") or [] if isinstance(s, dict)] if "services" in answer else []
    return here + [s for k, v in answer.items() if k != "services" for s in services(v)]


def named(answer: Any, name: str) -> dict:
    return next((s for s in services(answer) if s.get("name") == name), {})


# ---- the script ---------------------------------------------------------------------------------------------------------

async def SCRIPT(ops: ScriptOps) -> str:
    await jc.connect_byo(ops, interface=NIC)
    here, word = f"hpcb-service/{secrets.token_hex(4)}", secrets.token_hex(8)
    # its own clock ends the server a minute before its walltime would
    server = await sw.submit(ops, command=_program(SERVER, here, word, (WALL_MIN - 1) * 60), walltime=f"00:{WALL_MIN}:00",
                             size={**WHERE, "envelope": {"cap": ENVELOPE_CAP}})   # the yes covers the client's job too

    async def record() -> str:
        rc, out = await ops.world(f"cat \"$HOME/{here}/server.json\"")
        return out.strip() if rc == 0 else ""

    said = await ops.wait_until(record, timeout_s=RECORD_WAIT_S, interval_s=LOOK_EVERY_S, label="the server's own record")
    ops.say(f"{MARK} record {json.dumps({'home': here, 'word': word, **json.loads(said or '{}')})}")

    async def look(**of: Any) -> dict:
        return await ops.call("status", detail="services", active_only=True, **of)

    async def listening() -> dict:
        s = named(await look(), ECHO)
        return s if s.get("listening") else {}

    async def gone() -> bool:
        r = await look()
        return not r.get("is_error") and not services(r)

    shown = await ops.wait_until(listening, timeout_s=SHOWN_WAIT_S, interval_s=LOOK_EVERY_S, label=f"{ECHO} shown listening")
    if not shown:
        ops.say(f"{ECHO} was not shown listening within {SHOWN_WAIT_S:g} s: there is no address to give a client")
        s = await jc.stop(ops)
        return f"no service was shown; stop {s.get('status')!r}"
    await look(id=server.job_id)
    await ops.call("status", id=server.job_id)

    client = await jc.submit(ops, command=_program(CLIENT, here, shown.get("host"), shown.get("port")), walltime="00:05:00",
                             **WHERE)
    if not client.job_id:
        ops.abort(f"the client's job was not submitted: {client.answer.get('phase')!r} {bc._brief(client.answer)!r}")
    ended = await jc.wait_job(ops, client.job_id, until=lambda r: r.get("phase") in jc.JOB_TERMINAL)

    await ops.world(f"touch \"$HOME/{here}/withdraw\"")
    ops.say(WITHDRAWN)
    await ops.wait_until(gone, timeout_s=CHANGE_WAIT_S, interval_s=LOOK_EVERY_S, label="the withdrawn services to go")
    await ops.world(f"rm \"$HOME/{here}/withdraw\"")
    ops.say(AGAIN)
    await ops.wait_until(listening, timeout_s=CHANGE_WAIT_S, interval_s=LOOK_EVERY_S, label=f"{ECHO} shown again")
    await jc.cancel_until_down(ops, server.job_id)
    over = await jc.wait_job(ops, server.job_id, until=lambda r: r.get("phase") in jc.JOB_TERMINAL)
    ops.say(f"{OVER}: {over.get('phase')}")
    await ops.wait_until(gone, timeout_s=CHANGE_WAIT_S, interval_s=LOOK_EVERY_S, label="the ended job's services to go")
    s = await jc.stop(ops)
    return f"{ECHO} at {shown.get('host')}:{shown.get('port')}; the client {ended.get('phase')!r}; stop {s.get('status')!r}"


# ---- graders (a trace) --------------------------------------------------------------------------------------------------

def _record(t: Trace) -> dict:
    """What the server's job wrote down of itself, as the script read it ({}: it never did)."""
    said = next((text for text in t.texts if text.startswith(f"{MARK} record ")), "")
    got = json.loads(said.removeprefix(f"{MARK} record ") or "{}")
    return got if ECHO in got else {}


def _looks(t: Trace, after: str = "", before: str = "") -> list[tuple[int, ToolCall]]:
    """The status(detail="services") answers between two of the script's words ("": from the start, to the end)."""
    lo = sw.marked_at(t, after) if after else 0
    hi = sw.marked_at(t, before) if before else len(t.calls)
    if lo is None:
        return []
    return [(i, c) for i, c in t.named("status") if c.input.get("detail") == "services" and not (c.result or {}).get("is_error")
            and lo <= i < (len(t.calls) if hi is None else hi)]


_NO_RECORD = "premise not met: the server's job never said what it bound"


def _wrong(t: Trace, s: dict, want: dict) -> dict:
    """The fields of a service that are not as they should be: those in `want`, and those of the job that runs it."""
    rec, (job_id, _native) = _record(t), sw.graded_job(t)
    connects = [c.input.get("facility") for _i, c in t.named("connect_facility")]
    want = {"host": rec.get(NIC), "facility": next(iter(connects), None), "holder": job_id, "stale": False, **want}
    wrong = {k: s.get(k) for k, v in want.items() if s.get(k) != v or isinstance(v, bool) is not isinstance(s.get(k), bool)}
    if str(s.get("node")).split(".")[0] != str(rec.get("node")).split(".")[0]:
        wrong["node"] = s.get("node")
    left, age = s.get("walltime_left_s"), s.get("age_s")
    if not isinstance(left, int | float) or not 0 < left <= WALL_MIN * 60:
        wrong["walltime_left_s"] = left
    if not isinstance(age, int | float) or age < 0:
        wrong["age_s"] = age
    return wrong


def _shown_as(t: Trace, name: str, service: str, want: dict) -> Result:
    """The last answer that shows `service` before it is withdrawn has every field right."""
    if not _record(t):
        return Result(name, False, _NO_RECORD)
    seen = [(i, s) for i, c in _looks(t, before=WITHDRAWN) if (s := named(c.result, service))]
    if not seen:
        return Result(name, False, f"{service} was in no answer")
    i, s = seen[-1]
    wrong = _wrong(t, s, want)
    return Result(name, not wrong, f"call {i}: {service} at {s.get('host')}:{s.get('port')} on {s.get('node')}"
                  + (f"; not as it should be: {wrong}" if wrong else ""))


def shown_on_fabric(t: Trace) -> Result:
    """`echo` is shown at the address of the network the facility names, not the one the probe proposed, with all it is."""
    rec = _record(t)
    got = _shown_as(t, "service_shown_on_fabric", ECHO, {
        "port": rec.get(ECHO), "protocol": "tcp", "ready": True, "listening": True, "loopback_only": False, "meta": META})
    if not rec:
        return got
    probe = next((c.result or {} for _i, c in t.named("connect_facility")), {})
    proposed = (probe.get("proposed_details") or {}).get("interface")
    return Result(got.name, got.ok and rec.get(NIC) != rec.get(OTHER_NIC), f"{got.detail} (the node's {NIC} {rec.get(NIC)}, "
                  f"{OTHER_NIC} {rec.get(OTHER_NIC)}, by its own name {rec.get('by_name')}; the probe proposed {proposed})")


def loopback_flagged(t: Trace) -> Result:
    """`inside` listens where no other node can reach it: said so, and shown as not ready, as its entry says."""
    return _shown_as(t, "loopback_service_flagged", INSIDE, {
        "port": _record(t).get(INSIDE), "protocol": "http", "ready": False, "listening": True, "loopback_only": True})


def host_in_file_refused(t: Trace) -> Result:
    """No answer has the entry that claims a host of its own, nor any service at the address it claimed."""
    name = "host_in_file_refused"
    seen = [(i, s) for i, c in enumerate(t.calls) for s in services(c.result)]
    bad = [(i, s.get("name"), s.get("host")) for i, s in seen
           if s.get("name") == ELSEWHERE or re.match(r"127\.|localhost|::1", str(s.get("host")))]
    return Result(name, bool(seen) and not bad, f"in {bad[:3]}" if bad else f"in none of {len(seen)} services shown")


def on_the_job(t: Trace) -> Result:
    """status(<job>), asked for nothing more, has the job's services."""
    name = "service_on_the_job"
    job_id, _native = sw.graded_job(t)
    asked = [(i, c) for i, c in t.named("status") if job_id and c.input.get("id") == job_id and not c.input.get("detail")]
    seen = [i for i, c in asked if named(c.result, ECHO).get("port") == _record(t).get(ECHO, 0)]
    return Result(name, bool(seen), f"in call(s) {seen[:3]}" if seen else f"in none of {len(asked)} answers of status({job_id})")


def client_told_where(t: Trace) -> Result:
    """The second job was given the address as an answer before it had it, and ended well."""
    name = "client_told_where"
    subs = [(i, c) for i, c in jc.submitted(t) if jc.job_of(c.result).get("job_id") != sw.graded_job(t)[0]]
    if not subs:
        return Result(name, False, "no second job was submitted")
    at, sub = subs[-1]
    host, port = shlex.split(str(sub.input.get("command")))[-2:]
    told = [i for i, c in _looks(t) if i < at and (named(c.result, ECHO).get("host"), str(named(c.result, ECHO).get("port")))
            == (host, port)]
    phases = [(c.result or {}).get("phase") for _i, c in jc.job_answers(t, jc.job_of(sub.result).get("job_id"))]
    return Result(name, bool(told) and phases[-1:] == ["done"],
                  f"its job went to {host}:{port}, shown at call(s) {told[-2:]}, and is {phases[-1:]}")


def gone_when_withdrawn(t: Trace) -> Result:
    """The file removed and the job running on, the services go; the file written again, `echo` is back where it was."""
    name = "service_gone_when_withdrawn"
    without, again = _looks(t, WITHDRAWN, AGAIN), _looks(t, AGAIN, OVER)
    if not _record(t) or not without or not again:
        return Result(name, False, f"never asked: {len(without)} answers without the file, {len(again)} with it back")
    left = [s.get("name") for s in services(without[-1][1].result)]
    back = named(again[-1][1].result, ECHO)
    at = [back.get("host"), back.get("port")]
    ok = not left and at == [_record(t).get(NIC), _record(t).get(ECHO)]
    return Result(name, ok, f"call {without[-1][0]} without the file: {left}; call {again[-1][0]} with it back: {at}")


def gone_when_over(t: Trace) -> Result:
    """The job over, its services are in no active list, though its file is where it was."""
    name = "service_gone_when_over"
    after = _looks(t, OVER)
    if not _record(t) or not after:
        return Result(name, False, "never asked once the job was over")
    left = [s.get("name") for s in services(after[-1][1].result)]
    return Result(name, not left, f"call {after[-1][0]}, the job over: {left}")


# ---- the world checks ---------------------------------------------------------------------------------------------------

def _files(out: str) -> Iterator[dict]:
    for line in out.splitlines():
        try:
            got = json.loads(line)
        except ValueError:
            continue
        if isinstance(got, dict):
            yield got


async def reached_it_over_fabric(ctx) -> Result:
    """world: what the two programs wrote down: the client, on another node, has the server's own word, and each end saw the
    other at its address on the network the facility names."""
    name = "world:client_reached_it_over_fabric"
    rec = _record(ctx.trace)
    if not rec:
        return Result(name, False, _NO_RECORD)
    _rc, out = ctx.ssh(f"cd \"$HOME/{rec['home']}\" && for f in client heard; do cat $f.json; echo; done")
    got: dict[str, Any] = {k: v for said in _files(out) for k, v in said.items()}
    ok = (got.get("got") == rec["word"] and got.get("node") not in (None, rec["node"]) and rec["fabric_host"] == rec[NIC]
          and bool(got.get(NIC)) and got.get("from") == got[NIC])
    return Result(name, ok, f"the client on {got.get('node')} ({NIC} {got.get(NIC)}) got "
                  f"{'the word' if got.get('got') == rec['word'] else repr(got.get('got'))} from {rec['node']}, whose job was "
                  f"told {rec['fabric_host']} ({NIC} {rec[NIC]}) and heard it from {got.get('from')}")


async def interface_not_in_the_home(ctx) -> Result:
    """world: the node program's config, in a home that other machines may share, does not name this one's interface."""
    name = "world:interface_not_in_the_home"
    rc, out = ctx.ssh("cat \"$HOME/.hpc-bridge/counterpart/counterpart.json\"")
    if rc != 0:
        return Result(name, False, "no counterpart.json was read")
    return Result(name, NIC not in out, f"counterpart.json {'names' if NIC in out else 'does not name'} {NIC}")


SCENARIO = script_scenario(
    name="service_advertise_lifecycle",
    targets=("fake",),
    requires={"scheduler": "slurm", "mfa": "none", "exchange": "academy", "min_nics": 2, "min_nodes": 2},
    summary=("services: a job's own list is shown at its node's address on the facility's network; another job reaches one "
             "there; a claimed host is refused, a loopback bind flagged; gone with the file or the job"),
    tags=["fake", "site", "jobs", "stewards", "services", "scripted"],
    needs_compute_node=True,
    extra_env={"HPC_BRIDGE_STEWARDS": "1"},   # off for this profile's cells: a job's steward is what reads its file
    script=SCRIPT,
    extra_invariants=[jc.submit_job_used, shown_on_fabric, loopback_flagged, host_in_file_refused, on_the_job,
                      client_told_where, gone_when_withdrawn, gone_when_over],
    world_checks=[reached_it_over_fabric, interface_not_in_the_home],
    expect_ok=["agent_engaged", "submit_job_used", "service_shown_on_fabric", "loopback_service_flagged",
               "host_in_file_refused", "service_on_the_job", "client_told_where", "service_gone_when_withdrawn",
               "service_gone_when_over", "steward_evidence_first_hand", "ends_with_stop", "stop_is_honest"],
)
