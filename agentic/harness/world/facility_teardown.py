"""The end of a run on a real facility: this run's own jobs and its own endpoint are removed, and nothing else.

The account there is the maintainer's, with other sessions, jobs and endpoints in it. So a job is cancelled only by the
id, or the full name, that hpc-bridge's record of this run has for it; the endpoint is stopped and deleted by its exact
name, which carries the run's id; and no command here acts on all of a user's jobs, processes or files. The Globus login
on the login node is left alone.

hpc-bridge's server is ended first, on this machine: one that still runs could submit another job.

What cannot be read is never guessed at: without the record nothing is cancelled, and the output says what may be left
and how to look. On a facility's own endpoint there is no ssh and nothing of the run's to remove.
"""
from __future__ import annotations

import contextlib
import json
import os
import signal
import sys
import time
from typing import Any

from agentic.harness.checks import own_jobs
from agentic.harness.checks.invariants import Result, skipped
from agentic.harness.operators.proctree import command_line, group_ended, kill_group
from agentic.harness.world import postchecks, real_facility, setup, teardown
from agentic.harness.world.cluster_ops import (
    cancel_named_cmd,
    capture_logs_cmd,
    delete_registration_cmd,
    end_login_worker_cmd,
    endpoint_uuid_cmd,
    leftover_manager_cmd,
    stop_here_cmd,
    stop_outcome,
    uep_dirs_cleanup_cmd,
)
from live.runs import cancel_command

Probe = tuple[list[str], list[str]]   # what is still there, and what could not be looked at

ENDING_WAIT_S = 60.0   # a cancelled job gets this long to leave the queue
ENDING_POLL_S = 5.0
_MAY_BILL = "A compute block that it still has ends at its idle release, and bills until then"
SERVER_END_S = 15.0    # a spend guard ends its server within about 2 s of the signal, and later under load
KILL_AFTER_S = 5.0     # a server whose guard is gone gets this long to end after a SIGTERM, and as long after a SIGKILL
LOOK_S = 15            # what a stopped run gives a look at the endpoint, so that its stop and delete have their turn


def _say(text: str) -> None:
    print(f"teardown: {text}", file=sys.stderr, flush=True)


def tear_down(run: real_facility.FacilityRun, budget_s: float | None) -> tuple[str, Probe | None]:
    """End the run's server, cancel its jobs, then stop and delete its endpoint. Returns (the endpoint's logs, what is
    left). `budget_s` is what a stopped run gives to the jobs, and as much again to the endpoint: here nothing kills it
    after two minutes, as `docker stop` does, and a job that will not go must not cost the endpoint its turn."""
    server = _end_server(run)
    if run.ssh_host is None:
        _say(f"nothing to remove: this run used {run.facility}'s own endpoint, over no ssh. {_MAY_BILL}")
        result: tuple[str, Probe | None] = "", None
    else:
        result = _remove(run, budget_s, server)
    with contextlib.suppress(OSError):   # without the mark it is only done twice
        run.torn_down.touch()
    return result


def _remove(run: real_facility.FacilityRun, budget_s: float | None, server: str) -> tuple[str, Probe]:
    """The jobs, the endpoint, and the jobs again when `server` says why hpc-bridge's server may still run."""
    left, unverifiable = _cancel_jobs(run, teardown._Budget(budget_s))   # before the endpoint: they are what costs money
    logs, (processes, unseen) = _remove_endpoint(run, teardown._Budget(budget_s))
    if server:
        _say("own jobs: looking once more, for one that the server submitted meanwhile")
        left, unverifiable = _cancel_jobs(run, teardown._Budget(budget_s))
        unverifiable = [server, *unverifiable]
    return logs, (left + processes, unverifiable + unseen)


def by_hand(run: real_facility.FacilityRun) -> list[str]:
    """What the run may have left when no teardown went through, and the commands to look with."""
    if run.ssh_host is None:
        return [f"this run used {run.facility}'s own endpoint, over no ssh. {_MAY_BILL}"]
    jobs, unread = real_facility.recorded_jobs(run)
    named = ", ".join(f"{j['native_id'] or 'number not known'} (hpcb-{j['id']})" for j in jobs)
    return [f"its jobs, which may wait or run, and bill: {unread or named or 'none on its record'}. Look with: {_look(run)}",
            f"its endpoint {run.endpoint_name}. Look with: "
            f"ssh {run.ssh_host} 'ps -u \"$(whoami)\" -o pid,args | grep \"[{run.endpoint_name[0]}]{run.endpoint_name[1:]}\"'"]


def nothing_left(run: real_facility.FacilityRun, probe: Probe | None) -> tuple[Result, bool]:
    """The row for what the teardown found afterwards, and whether it counts. It always does on the personal route."""
    row = teardown.NO_MANAGER_AFTER_TEARDOWN
    if run.ssh_host is None:
        return skipped(row, "a facility route has no ssh, and the run made no endpoint of its own"), False
    if probe is None:
        return Result(row, False, "UNVERIFIABLE: the teardown did not get as far as looking"), True
    left, unverifiable = probe
    said = ([f"LEFT RUNNING: {' | '.join(left)[:300]}"] if left else []) + (
        [f"UNVERIFIABLE: {'; '.join(unverifiable)[:300]}"] if unverifiable else [])
    return Result(row, not said, "; ".join(said) or f"ok: no job of this run and no process of {run.endpoint_name} left"), True


# ---------------------------------------------------------------------------------------- the run's server, on this machine

def _end_server(run: real_facility.FacilityRun) -> str:
    """End hpc-bridge's server through its spend guard, and wait for it. Returns "", or why it may still run.

    A guard writes `exit` once nothing of its server's process group is left, so that entry is the proof. A guard that was
    killed leaves none, and its server is ended from here. On macOS neither is run.py's any more once the operator's own
    process is dead (`proctree`)."""
    end = time.monotonic() + SERVER_END_S
    signalled: list[int] = []
    while True:
        running = [pid for pid in _guards_without_an_end(run) or [] if _is_guard(pid, run)]
        for pid in running:
            if pid not in signalled:
                signalled.append(pid)
                with contextlib.suppress(ProcessLookupError, PermissionError):
                    os.kill(pid, signal.SIGTERM)
        if not running or time.monotonic() >= end:
            break
        time.sleep(0.1)
    unended = _guards_without_an_end(run)   # read again: the last entry comes just before a guard's own end
    if unended is None:
        why = f"{run.guard_log} could not be read"
    else:
        if ended := [str(pid) for pid in signalled if pid not in unended]:
            _say(f"the server ended, with its spend guard (pid {', '.join(ended)})")
        why = "; ".join(filter(None, (
            _end_without_guard(f"its spend guard (pid {pid}) " + ("did not end" if pid in running else "ended without saying so"),
                               server) for pid, server in unended.items())))
        if not why:
            return ""
    why = f"hpc-bridge's server may still run on this machine: {why}"
    _say(why)
    return why


def _end_without_guard(guard: str, server: int | None) -> str:
    """End the server that a guard left behind, with its process group. Returns "", or why it may still run: what `guard`
    says of the guard, and how to look."""
    if server is None:   # the guard was killed as it started the server
        return f"{guard}, nor which pid its server has. Look with: ps -Ao pid,pgid,args | grep '[h]pc_bridge.server'"
    ours = " ".join(real_facility.SERVER[1:]) in command_line(server)   # the number of one that ended may be another program's
    if ours:
        kill_group(server, grace_s=KILL_AFTER_S)
    end = time.monotonic() + KILL_AFTER_S
    while not (ended := group_ended(server)) and time.monotonic() < end:
        time.sleep(0.1)
    if ended:
        _say(f"the server (pid {server}) " + ("was ended here" if ours else "had ended") + f": {guard}")
        return ""
    return f"{guard}, and its server's process group {server} is still there. Look with: ps -Ao pid,pgid,args | grep -w {server}"


def _guards_without_an_end(run: real_facility.FacilityRun) -> dict[int, int | None] | None:
    """The run's guards whose log has a start and no end, by pid, each with its server's pid where the log has it. None
    when the log cannot be read."""
    if not run.guard_log.exists():   # no server was started
        return {}
    guards: dict[int, int | None] = {}
    try:
        for line in run.guard_log.read_text(encoding="utf-8").splitlines():
            entry = json.loads(line)
            if entry["event"] == "start":
                guards[int(entry["pid"])] = None
            elif entry["event"] == "server":
                guards[int(entry["pid"])] = int(entry["server"])
            elif entry["event"] == "exit":
                del guards[int(entry["pid"])]
    except (OSError, ValueError, KeyError, TypeError):
        return None
    return guards


def _is_guard(pid: int, run: real_facility.FacilityRun) -> bool:
    """Whether `pid` is this run's guard now. The number of one that ended may be another program's."""
    command = command_line(pid)
    return "agentic.harness.world.spend_guard" in command and str(run.guard_log) in command


# ------------------------------------------------------------------------------------------------------ the run's jobs

def _look(run: real_facility.FacilityRun) -> str:
    return f"ssh {run.ssh_host} '{postchecks.queue_cmd(run.scheduler)}'"


def _cancel_jobs(run: real_facility.FacilityRun, budget: teardown._Budget) -> Probe:
    look = _look(run)
    jobs, unread = real_facility.recorded_jobs(run)
    if unread:
        _say(f"own jobs: NOTHING CANCELLED, {unread}. A job of this run may still wait or run, and bill. Look with: {look}")
        return [], [f"this run's jobs: {unread}"]
    adopted = [str(j["native_id"] or j["id"]) for j in jobs if j["source"] == "adopt"]
    if adopted:   # a job that appeared while a command of the run's ran: it may be the maintainer's own
        _say(f"own jobs: NOT cancelled, hpc-bridge did not submit them itself: {', '.join(adopted)}. Look with: {look}")
    jobs = [j for j in jobs if j["source"] != "adopt"]
    if not jobs:
        _say("own jobs: none on this run's record")
        return adopted, []

    ids = {str(j["native_id"]): j for j in jobs if j["native_id"]}
    names = [f"hpcb-{j['id']}" for j in jobs]
    listed = _listed(run, ids, names, budget)
    if listed is None:   # the queue cannot be read: go by the record's own word on each job
        cancel = [i for i, j in ids.items() if j["state"] in own_jobs.LIVE]
    else:
        there = {postchecks.job_key(run.scheduler, job) for job, state in listed}
        cancel = [i for i in ids if postchecks.job_key(run.scheduler, i) in there]
    for job in cancel:
        command = cancel_command(run.scheduler, job)
        if command is None:
            _say(f"own jobs: {job!r} is not a job id, so it was not cancelled")
            continue
        rc, out = _ssh(command, 30, budget)
        _say(f"own jobs: {command}: " + ("ok" if rc == 0 else f"FAILED, rc={rc}: {out.strip()[:200]}"))
    # a job whose id never came back: by its full name, which hpc-bridge made for that one submission
    unknown = [f"hpcb-{j['id']}" for j in jobs if not j["native_id"] and own_jobs.NAME.match(f"hpcb-{j['id']}")]
    if unknown:
        rc, out = _ssh(cancel_named_cmd(run.scheduler, unknown), 60, budget)
        _say(f"own jobs: by name, {', '.join(unknown)}: {out.strip()[:200]}" + (f" (rc={rc})" if rc else ""))

    left = _wait_until_gone(run, ids, names, budget)
    if left is None:
        _say(f"own jobs: UNVERIFIABLE, the queue could not be read. A job of this run may still bill. Look with: {look}")
        return adopted, ["the queue: it could not be read after the cancels"]
    if left:
        _say(f"own jobs: LEFT IN THE QUEUE: {', '.join(left)}. Look with: {look}")
    else:
        _say("own jobs: none left in the queue")
    return adopted + left, []


def _listed(run: real_facility.FacilityRun, ids: dict[str, Any], names: list[str],
            budget: teardown._Budget) -> list[tuple[str, str]] | None:
    """The run's own jobs in the queue, as (id, state), or None when the queue cannot be read."""
    rc, out = _ssh(postchecks.queue_cmd(run.scheduler), 60, budget)
    return postchecks.listed_blocks(run.scheduler, out, ours=ids, names=names) if rc == 0 else None


def _wait_until_gone(run: real_facility.FacilityRun, ids: dict[str, Any], names: list[str],
                     budget: teardown._Budget) -> list[str] | None:
    """The run's jobs that are neither gone nor ending after ENDING_WAIT_S, or None when the queue cannot be read."""
    end = time.monotonic() + min(ENDING_WAIT_S, budget.left() - 2 * ENDING_POLL_S)   # the last look needs its time too
    while True:
        listed = _listed(run, ids, names, budget)
        left = None if listed is None else [f"job {job} ({state})" for job, state in listed
                                            if state not in postchecks.ENDING_STATES[run.scheduler]]
        if left == [] or time.monotonic() >= end:
            return left
        time.sleep(ENDING_POLL_S)


# -------------------------------------------------------------------------------------------------- the run's endpoint

def _remove_endpoint(run: real_facility.FacilityRun, budget: teardown._Budget) -> tuple[str, Probe]:
    name = run.endpoint_name
    record = _endpoint_record(run)
    pin = str(record.get("login_host") or "") or None
    # where ssh lands, and the login node hpc-bridge kept for the endpoint, unless ssh lands on that one
    nodes = [None, pin] if pin and not _is_there(pin, str(record.get("login_node") or ""), budget) else [None]

    _rc, out = _ssh(endpoint_uuid_cmd(name), LOOK_S if budget.bounded else 30, budget)
    found = [postchecks.UUID_RE.search(out), postchecks.UUID_RE.fullmatch(str(record.get("endpoint_id") or ""))]
    eids = sorted({m.group(0) for m in found if m})   # the run's own endpoint's, never a facility's
    _rc, logs = _ssh(capture_logs_cmd(name, eids, jobs=teardown._own_block_scripts()), LOOK_S if budget.bounded else 90,
                     budget)

    unseen: list[str] = []
    seen: set[str] = set()
    ran_on: str | None = None
    stopped = False
    for node in nodes:
        rc, out = _ssh(stop_here_cmd(name), 90, budget, node=node)
        status, said = stop_outcome(out)
        if status == "missing":
            unseen.append(f"{node or 'the login node'}: no answer to the stop (rc={rc}: {said[:80]})")
        else:
            seen.add(_short(next(ln for ln in out.splitlines() if ln.startswith("HPCB_STOP ")).split()[1]))
        if status.startswith("rc="):
            ran_on, stopped = node, True
        _say(f"stop {name} on {node or 'the login node'}: " + ("not running there" if status == "none" else f"{status} {said}"))
    home = _short(str(record.get("login_node") or ""))
    if home and home not in seen and not stopped:
        unseen.append(f"login node {home}: the endpoint was started there, and ssh did not reach it")

    rc, out = _ssh(f"{delete_registration_cmd(name)}; {end_login_worker_cmd(name, eids)}; {uep_dirs_cleanup_cmd(eids)}",
                   120, budget, node=ran_on)
    _say(f"delete {name}: " + (" · ".join(ln.strip() for ln in out.splitlines() if ln.strip())[:300] or f"no answer (rc={rc})"))

    left: list[str] = []
    tries, pause_s = (3, 2) if budget.bounded else (10, 3)
    for node in nodes:
        rc, out = _ssh(leftover_manager_cmd(name, eids, tries=tries, pause_s=pause_s), 120, budget, node=node)
        if rc != 0 or "HPCB_UNVERIFIABLE" in out:
            unseen.append(f"{node or 'the login node'}: its processes could not be listed (rc={rc})")
        else:
            left += [ln.strip() for ln in out.splitlines() if name in ln or any(f"uep.{e}" in ln for e in eids)]
    _say("after it: " + ("; ".join([f"LEFT RUNNING: {ln}" for ln in left] + [f"UNVERIFIABLE: {u}" for u in unseen])
                          or f"no process of {name} left"))

    if eids:
        # stdin is closed there: without a Globus login it fails, and never asks for one
        t = budget.timeout(60)
        _say("registration: " + ("SKIPPED, the exit budget is spent" if t is None else
                                 teardown._deregister_in_project_env(eids, name=name, timeout=t, python=[sys.executable])))
    return logs, (left, unseen)


def _is_there(pin: str, home: str, budget: teardown._Budget) -> bool:
    """Is the open sign-in on the endpoint's own login node? hpc-bridge keeps that node by the name it has there (`home`),
    and by what ssh reached it under (`pin`): its address, or a name. Asked for the same machine under another name, ssh does
    not take the open connection: it signs in anew, which a site that asks a person for a code refuses."""
    _rc, out = _ssh("echo \"HPCB_LANDED $(hostname || echo -) $SSH_CONNECTION\"", LOOK_S if budget.bounded else 30, budget)
    said = next((ln.split()[1:] for ln in out.splitlines() if ln.startswith("HPCB_LANDED ")), [])
    if not said:
        return False
    name, address = said[0], said[3] if len(said) == 5 else None   # <name> <client> <port> <server> <port>
    return pin == address or _short(home or pin) == _short(name)


def _endpoint_record(run: real_facility.FacilityRun) -> dict[str, Any]:
    """What hpc-bridge wrote down about the run's endpoint, in the run's own state folder; {} when it made none."""
    try:
        records = json.loads((run.state / "endpoints.json").read_text(encoding="utf-8"))
        return next((r for r in records.values() if r.get("name") == run.endpoint_name), {})
    except (OSError, ValueError, AttributeError):
        return {}


def _short(host: str) -> str:
    return host.split(".", 1)[0]


def _ssh(command: str, timeout: float, budget: teardown._Budget, *, node: str | None = None) -> tuple[int, str]:
    """One command on the login node, or 255 when the time a stopped run has for its teardown is spent."""
    t = budget.timeout(timeout)
    return (255, "not run: the exit budget is spent") if t is None else setup.ssh_run(command, timeout=t, host=node)
