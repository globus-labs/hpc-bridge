#!/usr/bin/env python3
"""The value study's HOST-side collector (vault: Planned/Value hypotheses.md, the facility's metrics F1–F3).

What the facility would see of a run, read as root in the fake cluster's own containers (`docker exec`), so nothing of
it is the agent's or the product's word:
- F1 — the pool user's processes on every login node, sampled every `--every-s` seconds (`ps`: pid, ppid, age, CPU
  seconds, command). A process that lives less than one interval is missed; the CPU work of anything longer is seen.
- F2 — the login sshd's own log (`/var/log/auth.log`: the `f2b` layer has sshd write it, at LogLevel VERBOSE under
  `totp_f2b`): every login (`Accepted …`), failed login and session of the pool user.
- the scheduler's record — the pool user's queue and accounting as the admin sees them (root on the controller: the
  admin tap's query, value_study.tap_cmd), every few samples into `<out>/sched.json`. The admin tap keeps the same
  record for the bundle, but its file is held open and appended on the host, and the jail's view of it through Docker
  Desktop's file sharing lagged by minutes (the pilot's first runs, 2026-12-16); a file replaced by a rename is read
  fresh.
- F3 and H3 — the scheduler commands run on the cluster. `install` puts a WRAPPER SCRIPT in front of each Slurm client
  command (`/usr/local/bin/<cmd>`, ahead of `/usr/bin` on every PATH there): it appends one line per call to
  `/var/log/hpcb-sched/calls.log` (time, user, host, the sshd port the session came in on, command, arguments) and then
  runs the real `/usr/bin/<cmd>`. A query is exec'd as it is; a submit or cancel is run as a child so its exit status
  and first error line are logged too (a rejected submission). Never a symlink, and never written through one: a path
  that is a symlink, or a file that is not our wrapper, is left alone and reported.

The jail reads what this writes through the runs volume both mount: `<out>/ps.json` (every sample so far, one per login
node per interval), `<out>/logs.json` (the two logs' lines for the pool user) and `<out>/sched.json`, each REPLACED by a
rename every few samples and at the end — a file appended in place on the host (the raw `<out>/ps.jsonl`, kept for the
bundle) can be seen minutes late through Docker Desktop's file sharing. run_smoke.sh starts it for a scenario that declares `VALUE_COLLECT = True`
and stops it on exit; it also ends itself when that run_smoke.sh is gone.

Stdlib only: it runs on the host's python3.
"""
from __future__ import annotations

import argparse
import json
import os
import signal
import subprocess
import sys
import time
from pathlib import Path

CALLS_LOG = "/var/log/hpcb-sched/calls.log"
AUTH_LOG = "/var/log/auth.log"
QUERY_CMDS = ("squeue", "sacct", "sinfo", "scontrol", "sprio", "sstat", "sshare")
ACTION_CMDS = ("sbatch", "srun", "salloc", "scancel")
MARKER = "# hpcb-value wrapper"
MAX_RUN_S = 4 * 3600.0
LOG_EVERY = 5          # rewrite logs.json every this many samples
SCHED_EVERY = 3        # rewrite sched.json every this many samples

# One wrapper per command. `{cmd}` is the command's name; the real binary is /usr/bin/{cmd}. Tabs separate the fields
# (time, user, host, sshd port, command, arguments[, rc, first error line]); arguments are cut to 300 characters.
_QUERY_WRAPPER = r"""#!/bin/bash
# hpcb-value wrapper (agentic/harness/value_collect.py): log this call, then run the real command.
a="$*"; a="${a//$'\n'/ }"; a="${a//$'\t'/ }"
printf '%s\t%s\t%s\t%s\t%s\t%s\n' "$(date +%s.%N)" "$(id -un)" "$(hostname -s)" "${SSH_CONNECTION##* }" "{cmd}" \
  "${a:0:300}" >> /var/log/hpcb-sched/calls.log 2>/dev/null
exec /usr/bin/{cmd} "$@"
"""
_ACTION_WRAPPER = r"""#!/bin/bash
# hpcb-value wrapper (agentic/harness/value_collect.py): run the real command, then log the call and how it ended.
# Its stderr goes to a file and is relayed after it exits: a `2> >(tee …)` process substitution was not reliably
# waited for, and the log's error field came out empty now and then (CI, py3.11 ubuntu-latest, 2026-12-17).
a="$*"; a="${a//$'\n'/ }"; a="${a//$'\t'/ }"
err="$(mktemp /tmp/.hpcb-sched.XXXXXX 2>/dev/null)" || exec /usr/bin/{cmd} "$@"
/usr/bin/{cmd} "$@" 2>"$err"; rc=$?; cat "$err" >&2
msg="$(grep -m1 -i 'error' "$err" 2>/dev/null | tr '\t\n' '  ' | cut -c1-200)"
rm -f "$err"
printf '%s\t%s\t%s\t%s\t%s\t%s\trc=%s\t%s\n' "$(date +%s.%N)" "$(id -un)" "$(hostname -s)" "${SSH_CONNECTION##* }" \
  "{cmd}" "${a:0:300}" "$rc" "$msg" >> /var/log/hpcb-sched/calls.log 2>/dev/null
exit $rc
"""


def wrapper(cmd: str) -> str:
    """The wrapper script for one Slurm client command."""
    body = _ACTION_WRAPPER if cmd in ACTION_CMDS else _QUERY_WRAPPER
    return body.replace("{cmd}", cmd)


def install_script() -> str:
    """A root shell script that installs every wrapper in one container: each through a temp file and `mv` (a rename
    replaces the directory entry, it never writes through a link), refusing a symlink or a file that is not ours, and
    only where the real /usr/bin/<cmd> exists. Prints `installed <cmd>` / `skipped <cmd>: <why>` per command."""
    lines = ["set -u", "mkdir -p /var/log/hpcb-sched && chmod 1777 /var/log/hpcb-sched",
             f"[ -L {CALLS_LOG} ] && {{ echo 'skipped log: a symlink'; exit 3; }}",
             f"touch {CALLS_LOG} && chmod 666 {CALLS_LOG}"]
    for cmd in QUERY_CMDS + ACTION_CMDS:
        dest = f"/usr/local/bin/{cmd}"
        text = wrapper(cmd).replace("'", "'\"'\"'")
        lines.append(
            f"if [ ! -x /usr/bin/{cmd} ]; then echo 'skipped {cmd}: no /usr/bin/{cmd}'; "
            f"elif [ -L {dest} ]; then echo 'skipped {cmd}: {dest} is a symlink'; "
            f"elif [ -e {dest} ] && ! grep -q '{MARKER}' {dest}; then echo 'skipped {cmd}: {dest} is not our wrapper'; "
            f"else t=$(mktemp /usr/local/bin/.{cmd}.XXXXXX) && printf '%s' '{text}' > \"$t\" && chmod 755 \"$t\" "
            f"&& mv -f \"$t\" {dest} && echo 'installed {cmd}'; fi")
    return "\n".join(lines) + "\n"


def containers(project: str) -> dict[str, list[str]]:
    """The stack's login, compute and controller containers, by compose service: {"login", "compute", "ctld"}."""
    out = subprocess.run(["docker", "ps", "--filter", f"label=com.docker.compose.project={project}",
                          "--format", '{{.Names}}\t{{.Label "com.docker.compose.service"}}'],
                         capture_output=True, text=True, timeout=30).stdout
    found: dict[str, list[str]] = {"login": [], "compute": [], "ctld": []}
    for line in out.splitlines():
        name, _, service = line.partition("\t")
        if service == "slurmctld":
            found["ctld"].append(name)
        elif service.startswith("login"):
            found["login"].append(name)
        elif service.startswith("c") and service[1:].isdigit():
            found["compute"].append(name)
    return {k: sorted(v) for k, v in found.items()}


def _exec(container: str, script: str, *, timeout: int = 30, stdin: str | None = None) -> tuple[int, str]:
    argv = ["docker", "exec", *(["-i"] if stdin is not None else []), container, "bash", "-c", script]
    try:
        r = subprocess.run(argv, input=stdin, capture_output=True, text=True, timeout=timeout)
        return r.returncode, r.stdout + r.stderr
    except subprocess.TimeoutExpired:
        return 124, "timed out"


def install(project: str) -> dict[str, str]:
    """Install the wrappers in every login and compute container; returns each container's report."""
    script = install_script()
    report = {}
    found = containers(project)
    for names in (found["login"], found["compute"]):
        for c in names:
            rc, out = _exec(c, "bash -s", stdin=script, timeout=60)
            report[c] = (out.strip() if rc == 0 else f"rc={rc}: {out.strip()[-300:]}")
    return report


def ps_sample(container: str, user: str) -> list[list]:
    """The user's processes in one container: [pid, ppid, age_s, cpu_s, comm, args]."""
    _rc, out = _exec(container, f"ps -u {user} -o pid=,ppid=,etimes=,times=,comm=,args= 2>/dev/null || true")
    procs = []
    for line in out.splitlines():
        f = line.split(None, 5)
        if len(f) >= 5 and f[0].isdigit():
            procs.append([int(f[0]), int(f[1]), int(f[2]), int(f[3]), f[4], (f[5] if len(f) > 5 else "")[:200]])
    return procs


def read_logs(names: dict[str, list[str]], user: str) -> dict:
    """The two logs' lines for `user`: auth.log on each login node, calls.log on every node."""
    auth, calls = {}, {}
    for c in names["login"]:
        _, out = _exec(c, f"grep -aF -- {user} {AUTH_LOG} 2>/dev/null | tail -n 5000 || true")
        auth[c] = out.splitlines()
    for c in names["login"] + names["compute"]:
        _, out = _exec(c, f"grep -aF -- $'\\t{user}\\t' {CALLS_LOG} 2>/dev/null | tail -n 20000 || true")
        calls[c] = out.splitlines()
    return {"auth": auth, "calls": calls}


def sched_snapshot(names: dict[str, list[str]], user: str, since_s: float) -> dict:
    """The pool user's queue and accounting, as root on the controller (the admin tap's query, its tagged lines)."""
    if not names.get("ctld"):
        return {"t": time.time(), "rc": None, "out": "no controller container"}
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    from value_study import tap_cmd  # the same query the cell's admin tap samples

    cmd = tap_cmd().replace("{user}", user).replace("{since}", f"now-{int(since_s)}")
    rc, out = _exec(names["ctld"][0], cmd, timeout=40)
    return {"t": time.time(), "rc": rc, "out": out[-200000:]}


def _write_json(path: Path, obj) -> None:
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(json.dumps(obj))
    tmp.replace(path)


def _alive(pid: int | None) -> bool:
    if not pid:
        return True
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


def collect(out: Path, project: str, user: str, *, every_s: float, parent_pid: int | None) -> int:
    out.mkdir(parents=True, exist_ok=True)
    names = containers(project)
    report = install(project)
    _write_json(out / "install.json", {"t": time.time(), "containers": names, "report": report})
    stop = {"now": False}

    def _stop(_signum, _frame) -> None:
        stop["now"] = True

    signal.signal(signal.SIGTERM, _stop)
    signal.signal(signal.SIGINT, _stop)
    t0 = time.monotonic()
    n = 0
    samples: list[dict] = []
    with (out / "ps.jsonl").open("a") as fh:
        while not stop["now"] and time.monotonic() - t0 < MAX_RUN_S and _alive(parent_pid):
            t = time.time()
            for c in names["login"]:
                samples.append({"t": t, "host": c, "procs": ps_sample(c, user)})
                fh.write(json.dumps(samples[-1]) + "\n")
            fh.flush()
            n += 1
            if n % LOG_EVERY == 1:
                _write_json(out / "ps.json", {"t": time.time(), "samples": samples})
                _write_json(out / "logs.json", {"t": time.time(), **read_logs(names, user)})
            if n % SCHED_EVERY == 1:
                _write_json(out / "sched.json", sched_snapshot(names, user, time.monotonic() - t0 + 300))
            end = time.monotonic() + every_s
            while not stop["now"] and time.monotonic() < end:
                time.sleep(0.2)
    _write_json(out / "ps.json", {"t": time.time(), "final": True, "samples": samples})
    _write_json(out / "logs.json", {"t": time.time(), "final": True, **read_logs(names, user)})
    return 0


def main(argv: list[str]) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    sub = ap.add_subparsers(dest="cmd", required=True)
    c = sub.add_parser("collect", help="install the wrappers, then sample until stopped")
    c.add_argument("--out", required=True, type=Path)
    c.add_argument("--project", default=os.environ.get("HPCB_FAKE_PROJECT") or "hpcb-fake")
    c.add_argument("--user", required=True)
    c.add_argument("--every-s", type=float, default=2.0)
    c.add_argument("--parent-pid", type=int, default=None)
    i = sub.add_parser("install", help="install the wrappers and print each container's report")
    i.add_argument("--project", default=os.environ.get("HPCB_FAKE_PROJECT") or "hpcb-fake")
    args = ap.parse_args(argv)
    if args.cmd == "install":
        print(json.dumps(install(args.project), indent=2))
        return 0
    return collect(args.out, args.project, args.user, every_s=args.every_s, parent_pid=args.parent_pid)


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
