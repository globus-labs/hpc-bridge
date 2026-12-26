#!/usr/bin/env python3
"""NODE ACTIONS: a scripted step takes ONE login node of the fake cluster away mid-run, and gives it back — the world a
returning user meets when the login node their endpoint was pinned to no longer answers (the Perlmutter report,
2026-10-29: `CANNOT REACH login22…`, a pin no connect would drop).

Only the HOST can act on a node (`docker exec` into its container, as root), while the SCRIPT runs in the jail, so the
two halves meet in the runs volume both mount, as the admin tap's do (harness/world/admin_tap.py):
- HOST — run_smoke.sh starts `node_actions.py serve --req <runs>/.node-actions-<runid> …` in the background for a
  scenario that declares `NODE_ACTIONS = True` (scenario_knobs.py prints it), and stops it on exit. It answers each
  request line the jail appends to the request file — `{"id", "action", "host"}` — with a line in `<req>.done`
  (`{"id", "rc", "out"}`). It runs only the actions named in ACTIONS below, only on the run's own login nodes (the
  profile's `login_hosts`), in the container compose runs under that hostname. It UNDOES what it did when it stops
  (SIGTERM from the EXIT trap, or its parent gone): a node it took away is given back, so no later cell meets it.
- JAIL — a SCRIPT asks with `NodeActions.from_env().run(action, host)` and waits for the answer.

ACTIONS (each a root shell command in the node's container; `{user}` = the cell's pool user):
- `sshd_off` — the node's port-22 sshd stops answering on the network (it listens on 127.0.0.1 only: a drop-in plus a
  SIGHUP, so the daemon — PID 1 of the login container — re-executes in place and the container lives on) and the pool
  user's processes there are killed (its sessions, an ssh ControlMaster's included, and anything it left running): a
  connection to the node is now REFUSED, while the round-robin name still lists it (OpenSSH then tries the next
  address). Undone by `sshd_on`.
- `sshd_on` — the drop-in removed, SIGHUP: the node answers on port 22 again.
- `sshd_closed` — `sshd_off`, but only the pool user's SSH SESSIONS there are killed (their `sshd:` processes, so no
  ssh ControlMaster rides through), never the rest of what it runs: a login node CLOSED to new logins while the
  processes on it run on — the returning-user cells' dead pin (returning.py), where an endpoint manager may still run
  on the node no one can reach any more. Undone by `sshd_on`.

CONTROLLER actions run in the controller's container (`slurmctld`), not on a login node, and take an `arg` (a short
lowercase name):
- `qos_retire` — the site retires a QOS: `arg` is added to /etc/slurm/retired_qos.conf, which the `nersc` profile's
  submit filter reads on every submit (job_submit.lua), so a job naming it is refused from then on. Undone by
  `qos_restore`, which empties the list.

SERVICE actions stop or start a whole service container of the stack (the host's `docker stop` / `docker start`), named
by its hostname (batch phase 2a):
- `dbd_off` — the accounting daemon (`slurmdbd`) goes away: `sacct` fails at once while slurmctld and `squeue` carry on,
  so a job hpc-bridge submitted is missing from sacct. Undone by `dbd_on` (slurmctld resends what it kept).

The steward cells (harness/checks/steward_checks.py) add three more kinds:
- QUEUE actions run on the scheduler's controller (`slurmctld`, or `pbsserver` on a PBS profile) and take the queue as
  `arg`: `queue_hold` — new jobs queue but none starts (Slurm: the partition DOWN; PBS: the queue `started = false`), so
  a cell can change the world between a submit and the job's start; undone by `queue_release` (the same `arg`).
- COMPUTE actions act on a compute node's container, named by its hostname (`c1`, `c2`, …): `node_kill` — `docker kill`,
  the node gone at once as if its power failed (no auto-restart: a killed container counts as stopped by hand), its
  scheduler left to notice; undone by `node_start` (`docker start`: the node boots and rejoins).
- COMPUTE READS change nothing: `steward_ps` lists the pool user's steward processes on a compute node, and their
  count (step 6: one shared steward process per node).
- EXCHANGE actions act on the cell's own Academy exchange container (run_smoke.sh's `hpcb-exchange-<run id>`, handed in
  as `--exchange`), named by the host `exchange`: `exchange_off` — `docker stop` (it was started `--rm`, so it is gone:
  its name no longer resolves). Never undone: the cell's exchange ends with the cell.

Stdlib only: the host half runs on the host's python3; the jail half is imported by scenarios (which scenario_knobs.py
imports on the host).
"""
from __future__ import annotations

import argparse
import contextlib
import json
import os
import re
import signal
import subprocess
import sys
import time
from collections.abc import Callable
from pathlib import Path
from types import FrameType
from typing import Any

ENV = "HPCB_NODE_ACTIONS"   # the jail-side path of this cell's request file (run_smoke.sh sets it)
_DROPIN = "/etc/ssh/sshd_config.d/zz-hpcb-node-down.conf"
_HUP = 'kill -HUP "$(cat /run/sshd.pid)"'
_LISTEN = "sleep 1; echo \"HPCB_NODE $(hostname) port22=$(ss -Hltn 'sport = :22' | awk '{print $4}' | tr '\\n' ' ')\""
_RETIRED = "/etc/slurm/retired_qos.conf"
_QOS_SAID = f"echo \"HPCB_QOS retired: $(tr '\\n' ' ' < {_RETIRED} 2>/dev/null)\""
ACTIONS: dict[str, str] = {
    "sshd_off": f"printf 'ListenAddress 127.0.0.1\\n' > {_DROPIN} && {_HUP} && {{ pkill -KILL -u {{user}} || true; }} "
                f"&& {_LISTEN}",
    "sshd_closed": f"printf 'ListenAddress 127.0.0.1\\n' > {_DROPIN} && {_HUP} && "
                   f"{{ pkill -KILL -u {{user}} -f '^sshd' || true; }} && {_LISTEN}",
    "sshd_on": f"rm -f {_DROPIN} && {_HUP} && {_LISTEN}",
    "qos_retire": f"printf '%s\\n' {{arg}} >> {_RETIRED} && chmod 644 {_RETIRED} && {_QOS_SAID}",
    "qos_restore": f"rm -f {_RETIRED} && {_QOS_SAID}",
    # the scheduler's own command for each (Slurm's scontrol where the controller has it, else PBS's qmgr), then the
    # queue's state as the scheduler reads it back. PBS starts nothing on a queue's start alone: `scheduling = true`
    # asks its scheduler for a cycle now (else the held job waited for its next one, minutes away)
    "queue_hold": ("if command -v scontrol >/dev/null 2>&1; then scontrol update PartitionName={arg} State=DOWN && "
                   "echo \"HPCB_QUEUE {arg} $(scontrol show partition {arg} | grep -o ' State=[A-Z]*')\"; else "
                   "qmgr -c 'set queue {arg} started = false' && "
                   "echo \"HPCB_QUEUE {arg} $(qmgr -c 'list queue {arg} started' | grep started)\"; fi"),
    "queue_release": ("if command -v scontrol >/dev/null 2>&1; then scontrol update PartitionName={arg} State=UP && "
                      "echo \"HPCB_QUEUE {arg} $(scontrol show partition {arg} | grep -o ' State=[A-Z]*')\"; else "
                      "qmgr -c 'set queue {arg} started = true' && qmgr -c 'set server scheduling = true' && "
                      "echo \"HPCB_QUEUE {arg} $(qmgr -c 'list queue {arg} started' | grep started)\"; fi"),
}
UNDO = {"sshd_off": "sshd_on", "sshd_closed": "sshd_on", "qos_retire": "qos_restore", "dbd_off": "dbd_on",
        "queue_hold": "queue_release", "node_kill": "node_start"}
CONTROLLER_ACTIONS = frozenset({"qos_retire", "qos_restore", "queue_hold", "queue_release"})
CONTROLLER = "slurmctld"   # the controller container's hostname (fakecluster/docker-compose.yml)
QUEUE_ACTIONS = frozenset({"queue_hold", "queue_release"})
QUEUE_CONTROLLERS = (CONTROLLER, "pbsserver")   # a queue action's host: Slurm's controller, or the PBS server
# COMPUTE actions: `docker <verb>` of a compute node's container, by its hostname (c1, c2, … in every compose file)
COMPUTE_ACTIONS = {"node_kill": "kill", "node_start": "start"}
_COMPUTE_HOST = re.compile(r"^c[0-9]{1,2}$")
# COMPUTE READS (step 6): a root command in a compute node's container that changes nothing — `steward_ps`: the pool
# user's steward processes on that node (`HPCB_STEWARD_PS <pid> <its command line>` each, then their count): how a cell
# sees ONE shared steward process per node serving every job's steward there
COMPUTE_READS = {"steward_ps": "ps -u {user} -o pid=,args= | awk '/counterpart[.]py --role steward/ "
                               "{n++; print \"HPCB_STEWARD_PS\", $0} END {print \"HPCB_STEWARD_PS_COUNT\", n+0}'"}
# EXCHANGE actions: `docker <verb>` of the cell's own exchange container (run_smoke.sh hands its name in: --exchange)
EXCHANGE_ACTIONS = {"exchange_off": "stop"}
EXCHANGE_HOST = "exchange"
# SERVICE actions stop or start a whole service container (`docker stop` / `docker start`), not a command inside one:
# `dbd_off` takes the accounting daemon away (slurmdbd is its container's PID 1), so `sacct` fails at once ("Connection
# refused") while slurmctld and `squeue` carry on and keep their records for it — a ledger job is then missing from
# sacct (batch phase 2a, meter_missing_from_sacct_full_walltime); `dbd_on` gives it back and slurmctld resends them.
SERVICE_ACTIONS = {"dbd_off": ("stop", "slurmdbd"), "dbd_on": ("start", "slurmdbd")}
_ARG = re.compile(r"^[a-z][a-z0-9_]{0,31}$")
ACTION_TIMEOUT_S = 60
POLL_S = 0.5


def done_path(req: Path | str) -> Path:
    req = Path(req)
    return req.with_name(req.name + ".done")


def files(req: Path | str) -> list[Path]:
    return [Path(req), done_path(req), Path(str(req) + ".pid")]


def _lines(path: Path) -> list[dict]:
    try:
        text = path.read_text()
    except OSError:
        return []
    out = []
    for line in text.splitlines():
        with contextlib.suppress(ValueError):
            row = json.loads(line)
            if isinstance(row, dict):
                out.append(row)
    return out


# ---- the host half --------------------------------------------------------------------------------------------------

def docker_containers(project: str) -> dict[str, str]:
    """hostname -> container name, for the running compose service containers of `project`."""
    ids = subprocess.run(["docker", "ps", "-q", "--filter", f"label=com.docker.compose.project={project}",
                          "--filter", "label=com.docker.compose.oneoff=False"],
                         capture_output=True, text=True, timeout=30).stdout.split()
    if not ids:
        return {}
    rows = subprocess.run(["docker", "inspect", "-f", "{{.Config.Hostname}}|{{.Name}}", *ids],
                          capture_output=True, text=True, timeout=30).stdout.splitlines()
    return {h: n.lstrip("/") for h, _, n in (r.partition("|") for r in rows) if h and n}


def docker_exec(container: str, cmd: str) -> tuple[int, str]:
    try:
        r = subprocess.run(["docker", "exec", container, "bash", "-c", cmd], capture_output=True, text=True,
                           timeout=ACTION_TIMEOUT_S, stdin=subprocess.DEVNULL)
        return r.returncode, (r.stdout + r.stderr)[-2000:]
    except subprocess.TimeoutExpired:
        return 124, f"node action timed out after {ACTION_TIMEOUT_S} s"
    except OSError as exc:
        return 127, f"{type(exc).__name__}: {exc}"


def docker_service(project: str, hostname: str, verb: str) -> tuple[int, str]:
    """`docker stop|start` the compose service container of `project` whose hostname is `hostname` — a stopped one
    too (`docker ps -a`: `dbd_on` starts the container `dbd_off` stopped)."""
    try:
        ids = subprocess.run(["docker", "ps", "-aq", "--filter", f"label=com.docker.compose.project={project}",
                              "--filter", "label=com.docker.compose.oneoff=False"],
                             capture_output=True, text=True, timeout=30).stdout.split()
        rows = subprocess.run(["docker", "inspect", "-f", "{{.Config.Hostname}}|{{.Name}}", *ids],
                              capture_output=True, text=True, timeout=30).stdout.splitlines() if ids else []
        name = next((n.lstrip("/") for h, _, n in (r.partition("|") for r in rows) if h == hostname), None)
        if name is None:
            return 2, f"no container of {project} answers to the hostname {hostname!r}"
        r = subprocess.run(["docker", verb, name], capture_output=True, text=True, timeout=ACTION_TIMEOUT_S,
                           stdin=subprocess.DEVNULL)
        return r.returncode, f"HPCB_SERVICE {hostname} {verb}: {(r.stdout + r.stderr).strip()[-300:]}"
    except (subprocess.SubprocessError, OSError) as exc:
        return 127, f"{type(exc).__name__}: {exc}"


def docker_verb(name: str, verb: str) -> tuple[int, str]:
    """`docker <verb> <name>` of one container by its own name (the cell's exchange: no compose service)."""
    try:
        r = subprocess.run(["docker", verb, name], capture_output=True, text=True, timeout=ACTION_TIMEOUT_S,
                           stdin=subprocess.DEVNULL)
        return r.returncode, f"HPCB_CONTAINER {name} {verb}: {(r.stdout + r.stderr).strip()[-300:]}"
    except (subprocess.SubprocessError, OSError) as exc:
        return 127, f"{type(exc).__name__}: {exc}"


class Server:
    """Answers the jail's requests; remembers what to undo."""

    def __init__(self, req: Path, *, user: str, hosts: list[str], containers: Callable[[], dict[str, str]],
                 execute: Callable[[str, str], tuple[int, str]] = docker_exec,
                 service: Callable[[str, str], tuple[int, str]] | None = None, exchange: str | None = None,
                 container: Callable[[str, str], tuple[int, str]] = docker_verb) -> None:
        self.req, self.user, self.hosts = Path(req), user, list(hosts)
        self._containers, self._execute = containers, execute
        self._service = service
        self.exchange, self._container = exchange, container
        self.answered: set[int] = set()
        self.answers: list[str] = []   # the done file's lines: written whole each time (admin_tap.publish)
        self.pending_undo: dict[str, str] = {}   # host -> the action that gives it back
        self.undo_args: dict[str, str] = {}      # host -> the arg that undo takes (a queue action's queue)

    def _undo_after(self, rc: int, action: str, host: str, arg: str | None = None) -> None:
        if rc == 0 and action in UNDO:
            self.pending_undo[host] = UNDO[action]
            if arg is not None:
                self.undo_args[host] = arg
        elif rc == 0:
            self.pending_undo = {h: a for h, a in self.pending_undo.items() if not (h == host and a == action)}
            if host not in self.pending_undo:
                self.undo_args.pop(host, None)

    def act(self, action: str, host: str, arg: str | None = None) -> tuple[int, str]:
        if action in COMPUTE_ACTIONS:
            if not _COMPUTE_HOST.match(host):
                return 2, f"{action} acts on a compute node (c1, c2, …), not {host!r}"
            if self._service is None:
                return 2, "no service channel on this host"
            rc, out = self._service(host, COMPUTE_ACTIONS[action])
            self._undo_after(rc, action, host)
            return rc, out
        if action in COMPUTE_READS:
            if not _COMPUTE_HOST.match(host):
                return 2, f"{action} reads a compute node (c1, c2, …), not {host!r}"
            container = self._containers().get(host)
            if not container:
                return 2, f"no running container answers to the hostname {host!r}"
            return self._execute(container, COMPUTE_READS[action].replace("{user}", self.user))
        if action in EXCHANGE_ACTIONS:
            if host != EXCHANGE_HOST:
                return 2, f"{action} acts on the cell's exchange (host {EXCHANGE_HOST!r}), not {host!r}"
            if not self.exchange:
                return 2, "this cell has no exchange of its own (the profile declares none, or run_smoke.sh gave none)"
            return self._container(self.exchange, EXCHANGE_ACTIONS[action])
        if action in SERVICE_ACTIONS:
            verb, svc = SERVICE_ACTIONS[action]
            if host != svc:
                return 2, f"{action} acts on the {svc!r} service, not {host!r}"
            if self._service is None:
                return 2, "no service channel on this host"
            rc, out = self._service(svc, verb)
            if rc == 0 and action in UNDO:
                self.pending_undo[host] = UNDO[action]
            elif rc == 0:
                self.pending_undo = {h: a for h, a in self.pending_undo.items() if not (h == host and a == action)}
            return rc, out
        if action not in ACTIONS:
            return 2, (f"unknown node action {action!r} (have: "
                       f"{sorted({*ACTIONS, *SERVICE_ACTIONS, *COMPUTE_ACTIONS, *COMPUTE_READS, *EXCHANGE_ACTIONS})})")
        if action in QUEUE_ACTIONS:
            if host not in QUEUE_CONTROLLERS:
                return 2, f"{action} runs on the scheduler's controller ({' or '.join(QUEUE_CONTROLLERS)}), not {host!r}"
        elif action in CONTROLLER_ACTIONS:
            if host != CONTROLLER:
                return 2, f"{action} runs on the controller ({CONTROLLER!r}), not {host!r}"
        elif host not in self.hosts:
            return 2, f"{host!r} is not one of this cluster's login nodes {self.hosts}"
        if "{arg}" in ACTIONS[action] and not (isinstance(arg, str) and _ARG.match(arg)):
            return 2, f"{action} takes a short lowercase name as its arg, not {arg!r}"
        container = self._containers().get(host)
        if not container:
            return 2, f"no running container answers to the hostname {host!r}"
        rc, out = self._execute(container, ACTIONS[action].replace("{user}", self.user).replace("{arg}", arg or ""))
        self._undo_after(rc, action, host, arg if "{arg}" in ACTIONS[action] else None)
        return rc, out

    def answer_new(self) -> int:
        from agentic.harness.world.admin_tap import publish

        n = 0
        for row in _lines(self.req):
            rid = row.get("id")
            if not isinstance(rid, int) or rid in self.answered:
                continue
            self.answered.add(rid)
            arg = row.get("arg")
            rc, out = self.act(str(row.get("action")), str(row.get("host")), arg if isinstance(arg, str) else None)
            if not self.answers:
                done_path(self.req).touch()
            self.answers.append(json.dumps({"id": rid, "rc": rc, "out": out}) + "\n")
            publish(done_path(self.req), "".join(self.answers))
            print(f"node action #{rid}: {row.get('action')} on {row.get('host')} -> rc={rc} {out.strip()[-160:]}",
                  file=sys.stderr, flush=True)
            n += 1
        return n

    def undo_all(self) -> None:
        for host, action in list(self.pending_undo.items()):
            rc, out = self.act(action, host, self.undo_args.get(host))
            print(f"node action undo: {action} on {host} -> rc={rc} {out.strip()[-160:]}", file=sys.stderr, flush=True)


class _Stop(Exception):
    pass


def _raise_stop(_signum: int, _frame: FrameType | None) -> None:
    raise _Stop


def serve(req: Path, *, user: str, hosts: list[str], project: str, parent_pid: int | None = None,
          exchange: str | None = None) -> None:
    from agentic.harness.world.admin_tap import (
        alive,  # the same parent watch as the tap's (a run_smoke.sh killed outright)
    )

    srv = Server(req, user=user, hosts=hosts, containers=lambda: docker_containers(project),
                 service=lambda svc, verb: docker_service(project, svc, verb), exchange=exchange)
    for sig in (signal.SIGTERM, signal.SIGINT):
        signal.signal(sig, _raise_stop)
    with contextlib.suppress(OSError):
        Path(str(req) + ".pid").write_text(f"{os.getpid()}\n")
    try:
        while alive(parent_pid):
            srv.answer_new()
            time.sleep(POLL_S)
    except _Stop:
        pass
    finally:
        signal.signal(signal.SIGTERM, signal.SIG_IGN)   # the undo runs to its end
        srv.undo_all()
        for f in files(req):
            with contextlib.suppress(OSError):
                f.unlink()


def main(argv: list[str]) -> int:
    ap = argparse.ArgumentParser(description="Answer a scripted cell's node actions (run_smoke.sh).")
    ap.add_argument("--req", required=True, type=Path, help="the request file, in the runs volume")
    ap.add_argument("--user", required=True, help="the cell's pool user: `{user}` in an action")
    ap.add_argument("--hosts", required=True, help="the profile's login hosts, comma-separated")
    ap.add_argument("--project", default=os.environ.get("HPCB_FAKE_PROJECT", "hpcb-fake"))
    ap.add_argument("--parent-pid", type=int, default=None)
    ap.add_argument("--exchange", default=None, help="the cell's own exchange container (exchange_off acts on it)")
    args = ap.parse_args(argv)
    serve(args.req, user=args.user, hosts=[h for h in args.hosts.split(",") if h], project=args.project,
          parent_pid=args.parent_pid, exchange=args.exchange or None)
    return 0


# ---- the jail half --------------------------------------------------------------------------------------------------

class NodeActions:
    """What a SCRIPT asks the host with. Without a request file (no NODE_ACTIONS knob, not the fake target) every call
    answers rc 2, saying so: the script treats that as a premise unmet."""

    def __init__(self, req: Path | str | None) -> None:
        self.req = Path(req) if req else None

    @classmethod
    def from_env(cls) -> NodeActions:
        return cls(os.environ.get(ENV, "").strip() or None)

    def run(self, action: str, host: str, *, arg: str | None = None, timeout_s: float = ACTION_TIMEOUT_S + 30,
            sleep: Callable[[float], None] = time.sleep) -> tuple[int, str]:
        if self.req is None:
            return 2, f"no node-action channel (${ENV} unset: the scenario must declare NODE_ACTIONS, on the fake target)"
        rid = len(_lines(self.req)) + 1
        row: dict[str, Any] = {"id": rid, "action": action, "host": host}
        if arg is not None:
            row["arg"] = arg
        with self.req.open("a") as fh:
            fh.write(json.dumps(row) + "\n")
        deadline = time.monotonic() + timeout_s
        while time.monotonic() < deadline:
            for row in _lines(done_path(self.req)):
                if row.get("id") == rid:
                    return int(row.get("rc", 1)), str(row.get("out", ""))
            sleep(POLL_S)
        return 124, f"the host did not answer node action #{rid} ({action} on {host}) within {timeout_s:.0f} s"


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
