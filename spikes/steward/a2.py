#!/usr/bin/env python3
"""Spike A2: a steward in a job we write (fake Slurm `default`, compose project hpcb-steward).

Cases (each a `submit_job`-shaped job.sh: jobs.job_script's body plus ONE steward line before the payload):
  normal     payload `sleep 15; exit 3`: start -> registration, status() round trips, heartbeats, `exit` rc=3
  end        payload traps USR1: checkpoint(USR1) reaches it; end() -> the job gone; `ending` reason end()
  scancel    the user's scancel: `ending` within KillWait (30 s)
  walltime   --time=1 min: `ending` at the time limit, reason walltime
  kill       docker kill of the node: silence, the exchange's heartbeat goes stale, the orphan mailbox stays

Every timestamp is taken inside the Docker VM (job, steward, collector, scheduler), never on the host.
Run from the repo root with OUT set (the collector's dir) after stack.sh up/nodes/ours/exchange/collector/conf:
  OUT=… python3 spikes/steward/a2.py [case …]      -> $OUT/a2-<case>.json and a summary line each
"""
from __future__ import annotations

import base64
import json
import os
import subprocess
import sys
import threading
import time
from typing import Any

OUT = os.environ["OUT"]
P = "hpcb-steward"
LOGIN, CTLD, COL = f"{P}-login-1", f"{P}-slurmctld-1", "hpcb-steward-col"
USER = "hpcbridge-test-00"
HOME = f"/home/{USER}"

STEWARD_LINE = (
    '__hpcb_sw=; __hpcb_swh="$HOME/.hpc-bridge/steward"; '
    'if [ -x "$__hpcb_swh/venv/bin/python" ] && [ -f "$__hpcb_swh/steward.json" ]; then '
    'HPCB_T0="$__hpcb_t0" "$__hpcb_swh/venv/bin/python" "$__hpcb_swh/steward.py" --ledger-id {ledger} '
    '--dir "$__hpcb_dir" </dev/null >>"$__hpcb_dir/steward${{__hpcb_task:+.$__hpcb_task}}.log" 2>&1 & '
    '__hpcb_sw=$!; fi')
STEWARD_WAIT = ('if [ -n "$__hpcb_sw" ] && [ -e "$__hpcb_dir/steward.up${__hpcb_task:+.$__hpcb_task}" ]; then '
                'for __i in $(seq 150); do kill -0 "$__hpcb_sw" 2>/dev/null || break; sleep 0.1; done; fi')


def sh(*cmd: str, input_: str | None = None, timeout: float = 120) -> str:
    r = subprocess.run(list(cmd), input=input_, capture_output=True, text=True, timeout=timeout)
    if r.returncode != 0:
        raise RuntimeError(f"{cmd[:4]}… rc={r.returncode}: {r.stderr.strip()[-400:]}")
    return r.stdout


def dx(container: str, script: str, *, user: str | None = None, input_: str | None = None,
       timeout: float = 120) -> str:
    return sh("docker", "exec", "-i", *(["-u", user] if user else []), container, "bash", "-c", script,
              input_=input_, timeout=timeout)


def ctl(*args: str, timeout: float = 60) -> Any:
    out = sh("docker", "exec", COL, "/opt/ours/venv/bin/python", "/spike/ctl.py", *args, timeout=timeout)
    return json.loads(out.strip().splitlines()[-1])


def vm_now() -> float:
    return float(dx(CTLD, "date +%s.%N"))


def events() -> list[dict[str, Any]]:
    try:
        with open(os.path.join(OUT, "events.jsonl")) as fh:
            return [json.loads(ln) for ln in fh if ln.strip()]
    except FileNotFoundError:
        return []


def wait_event(job: str, kind: str, timeout: float, agent: str | None = None) -> dict[str, Any] | None:
    end = time.time() + timeout
    while time.time() < end:
        for e in events():
            if e.get("job") == job and e.get("kind") == kind and (agent is None or e.get("agent") == agent):
                return e
        time.sleep(0.2)
    return None


def job_sh(ledger: str, payload: str, walltime: str, nodelist: str | None = None) -> str:
    jdir = f"{HOME}/.hpc-bridge/jobs/{ledger}"
    b64 = base64.b64encode(payload.encode()).decode()
    lines = ["#!/bin/bash", f"#SBATCH --job-name=hpcb-{ledger}", "#SBATCH --nodes=1", f"#SBATCH --time={walltime}",
             "#SBATCH --partition=main", "#SBATCH --ntasks-per-node=1", "#SBATCH --cpus-per-task=1"]
    if nodelist:
        lines.append(f"#SBATCH --nodelist={nodelist}")
    lines += [
        "__hpcb_t0=$(date +%s.%N)",
        f"# hpc-bridge {ledger} (steward spike A2): jobs.job_script's body, plus the steward line before the payload",
        f"__hpcb_dir={jdir}",
        '__hpcb_task="${SLURM_ARRAY_TASK_ID:-${PBS_ARRAY_INDEX:-}}"',
        "# the job's steward: a background child of this script, never a Compute task; it dies with the job",
        STEWARD_LINE.format(ledger=ledger),
        'cd "$__hpcb_dir"',
        f'( eval "$(printf %s {b64} | base64 --decode)" )',
        "__hpcb_rc=$?",
        'echo "$__hpcb_rc" > "$__hpcb_dir/exit_code${__hpcb_task:+.$__hpcb_task}"',
        "# a steward that registered reports the exit code and ends: wait for it, never more than 15 s",
        STEWARD_WAIT,
        'exit "$__hpcb_rc"',
    ]
    return "\n".join(lines) + "\n"


def submit(ledger: str, text: str) -> str:
    jdir = f"{HOME}/.hpc-bridge/jobs/{ledger}"
    dx(LOGIN, f"mkdir -p {jdir} && cat > {jdir}/job.sh", user=USER, input_=text)
    return dx(LOGIN, f"cd {jdir} && sbatch --parsable --output={jdir}/slurm-%j.out job.sh", user=USER).strip()


def watch_queue(job: str, timeout: float) -> tuple[threading.Thread, list[tuple[float, str]]]:
    """squeue transitions of a job, timed inside the controller, until it is no longer listed."""
    seen: list[tuple[float, str]] = []
    script = (f'prev=; end=$(( $(date +%s) + {int(timeout)} )); while [ $(date +%s) -lt $end ]; do '
              f's=$(squeue -h -j {job} -o %T 2>/dev/null); '
              'if [ "$s" != "$prev" ]; then echo "$(date +%s.%N) ${s:-GONE}"; prev=$s; fi; '
              '[ -z "$s" ] && break; sleep 0.1; done')

    def run() -> None:
        for ln in dx(CTLD, script, timeout=timeout + 30).splitlines():
            t, s = ln.split(" ", 1)
            seen.append((float(t), s))

    th = threading.Thread(target=run, daemon=True)
    th.start()
    return th, seen


def sacct(job: str) -> dict[str, str]:
    for _ in range(40):
        out = dx(LOGIN, f"sacct -X -n -P -j {job} -o JobID,State,ExitCode,Start,End,NodeList", user=USER).strip()
        if out:
            f = out.splitlines()[0].split("|")
            if f[1] not in ("RUNNING", "PENDING", "COMPLETING"):
                return dict(zip(["job", "state", "exit", "start", "end", "nodes"], f, strict=False))
        time.sleep(1)
    return {"state": "unknown"}


def epoch(slurm_ts: str) -> float | None:
    try:
        return float(dx(CTLD, f"date -d '{slurm_ts}' +%s"))
    except Exception:  # noqa: BLE001
        return None


def steward_procs(node: str, job: str) -> int:
    out = dx(f"{P}-{node}-1", "ps -eo pid,args | grep '[s]teward.py' || true")
    return len([ln for ln in out.splitlines() if ln.strip()])


def startup(e: dict[str, Any], job_start: float | None) -> dict[str, Any]:
    t0 = e.get("t0")
    return {"job_start_slurm": job_start, "script_t0": t0,
            "t0_to_python_s": round(e["t_proc"] - t0, 3) if t0 else None,
            "import_s": round(e["t_imported"] - e["t_proc"], 3),
            "register_s": round(e["t_registered"] - e["t_imported"], 3),
            "runtime_up_s": round(e["t_running"] - e["t_registered"], 3),
            "started_fanin_s": round(e["t_recv"] - e["t_sent"], 4),
            "t0_to_started_recv_s": round(e["t_recv"] - t0, 3) if t0 else None,
            "slurm_start_to_started_recv_s": round(e["t_recv"] - job_start, 3) if job_start else None}


def mbox(agent: str) -> dict[str, Any]:
    return ctl("mbox", agent)[agent]


# ---- the cases ---------------------------------------------------------------------------------------------------

def case_normal() -> dict[str, Any]:
    led = f"a2-normal-{int(time.time())}"
    job = submit(led, job_sh(led, "sleep 15; exit 3", "00:05:00"))
    st = wait_event(job, "started", 60)
    assert st, "no started event"
    rtt = ctl("status", st["agent"], "--n", "10")
    mb_live = mbox(st["agent"])
    ex = wait_event(job, "exit", 60)
    time.sleep(3)
    acct = sacct(job)
    hbs = [e for e in events() if e.get("job") == job and e["kind"] == "heartbeat"]
    end_e = epoch(acct.get("end", ""))
    return {"case": "normal", "job": job, "ledger": led, "startup": startup(st, epoch(acct.get("start", ""))),
            "status_rtt_ms": rtt["rtt_ms"], "status_first_ms": rtt["first_ms"],
            "status_median_rest_ms": rtt["median_rest_ms"], "ctl_client_open_ms": rtt["client_open_ms"],
            "heartbeats": len(hbs), "heartbeat_fanin_ms": [round((e["t_recv"] - e["t_sent"]) * 1000, 2) for e in hbs],
            "exit_event": {"rc": ex.get("rc") if ex else None,
                           "recv_minus_slurm_end_s": round(ex["t_recv"] - end_e, 2) if ex and end_e else None},
            "mailbox_while_running": mb_live, "mailbox_after": mbox(st["agent"]), "sacct": acct,
            "steward_procs_left": steward_procs(acct.get("nodes", "c1"), job),
            "agree": bool(ex and ex.get("rc") == 3 and acct.get("state") == "FAILED" and acct.get("exit") == "3:0")}


def case_end() -> dict[str, Any]:
    led = f"a2-end-{int(time.time())}"
    payload = ('trap \'echo "CHECKPOINT $(date +%s.%N)" >> checkpoint.marker\' USR1; '
               'while :; do sleep 1; done')
    job = submit(led, job_sh(led, payload, "00:10:00"))
    st = wait_event(job, "started", 60)
    assert st, "no started event"
    time.sleep(1)
    cp = ctl("checkpoint", st["agent"], "--sig", "USR1")
    time.sleep(2.5)
    marker = dx(LOGIN, f"cat {HOME}/.hpc-bridge/jobs/{led}/checkpoint.marker 2>/dev/null || true", user=USER).strip()
    th, seen = watch_queue(job, 90)
    time.sleep(0.5)
    en = ctl("end", st["agent"])
    th.join()
    ending = wait_event(job, "ending", 40)
    acct = sacct(job)
    gone = next((t for t, s in seen if s == "GONE"), None)
    left_r = next((t for t, s in seen if s != "RUNNING"), None)
    return {"case": "end", "job": job, "ledger": led, "checkpoint": cp, "checkpoint_marker": marker,
            "end_answer": en, "queue": seen,
            "end_call_to_not_running_s": round(left_r - en["t_call"], 2) if left_r else None,
            "end_call_to_gone_s": round(gone - en["t_call"], 2) if gone else None,
            "ending_event": ({"reason": ending.get("reason"), "t_recv_minus_end_call_s":
                              round(ending["t_recv"] - en["t_call"], 2)} if ending else None),
            "mailbox_after": mbox(st["agent"]), "sacct": acct,
            "steward_procs_left": steward_procs(acct.get("nodes", "c1"), job),
            "agree": bool(ending and ending.get("reason") == "end()" and acct.get("state", "").startswith("CANCELLED"))}


def case_scancel() -> dict[str, Any]:
    led = f"a2-scancel-{int(time.time())}"
    job = submit(led, job_sh(led, "sleep 600", "00:10:00"))
    st = wait_event(job, "started", 60)
    assert st, "no started event"
    time.sleep(2)
    th, seen = watch_queue(job, 90)
    time.sleep(0.5)
    t_sc = float(dx(LOGIN, f"date +%s.%N; scancel {job}", user=USER).split()[0])
    th.join()
    ending = wait_event(job, "ending", 40)
    acct = sacct(job)
    gone = next((t for t, s in seen if s == "GONE"), None)
    return {"case": "scancel", "job": job, "ledger": led, "t_scancel": t_sc, "queue": seen,
            "scancel_to_gone_s": round(gone - t_sc, 2) if gone else None,
            "ending_event": ({"reason": ending.get("reason"), "scancel_to_recv_s": round(ending["t_recv"] - t_sc, 3),
                              "signal_to_recv_s": round(ending["t_recv"] - ending["t_signal"], 4)} if ending else None),
            "within_killwait": bool(ending and ending["t_recv"] - t_sc < 30),
            "mailbox_after": mbox(st["agent"]), "sacct": acct,
            "steward_procs_left": steward_procs(acct.get("nodes", "c1"), job),
            "agree": bool(ending and ending.get("reason") == "signal"
                          and acct.get("state", "").startswith("CANCELLED"))}


def case_walltime() -> dict[str, Any]:
    led = f"a2-walltime-{int(time.time())}"
    job = submit(led, job_sh(led, "sleep 600", "00:01:00"))
    st = wait_event(job, "started", 60)
    assert st, "no started event"
    ending = wait_event(job, "ending", 200)
    acct = sacct(job)
    end_time = st.get("end_time")
    return {"case": "walltime", "job": job, "ledger": led, "slurm_job_end_time": end_time,
            "ending_event": ({"reason": ending.get("reason"), "signal_minus_end_time_s":
                              round(ending["t_signal"] - end_time, 2) if end_time else None,
                              "signal_to_recv_s": round(ending["t_recv"] - ending["t_signal"], 4)} if ending else None),
            "mailbox_after": mbox(st["agent"]), "sacct": acct,
            "steward_procs_left": steward_procs(acct.get("nodes", "c1"), job),
            "agree": bool(ending and ending.get("reason") == "walltime" and acct.get("state") == "TIMEOUT")}


def case_kill() -> dict[str, Any]:
    led = f"a2-kill-{int(time.time())}"
    job = submit(led, job_sh(led, "sleep 3600", "00:30:00", nodelist="c1"))
    st = wait_event(job, "started", 60)
    assert st, "no started event"
    agent = st["agent"]
    wait_event(job, "heartbeat", 30)
    t_kill = vm_now()
    sh("docker", "kill", f"{P}-c1-1")
    timeline: list[dict[str, Any]] = []
    inactive_at = None
    slurm_states: list[tuple[float, str, str]] = []
    prev = None
    deadline = time.time() + 420
    while time.time() < deadline:
        now = vm_now()
        mb = mbox(agent)
        q = dx(CTLD, f"echo \"$(squeue -h -j {job} -o %T 2>/dev/null)|$(sinfo -h -n c1 -o %t)\"", timeout=30)
        jst, nst = (q.strip().split("|") + [""])[:2]
        cur = (jst or "GONE", nst or "?")
        if cur != prev:
            slurm_states.append((round(now - t_kill, 1), cur[0], cur[1]))
            prev = cur
        last = max((e["t_recv"] for e in events() if e.get("agent") == agent), default=None)
        timeline.append({"t": round(now - t_kill, 1), "mbox": mb["status"], "hb_age_s": mb["hb_age_s"],
                         "last_event_age_s": round(now - last, 1) if last else None})
        if mb["status"] == "INACTIVE" and inactive_at is None:
            inactive_at = round(now - t_kill, 1)
        if cur[0] not in ("RUNNING", "COMPLETING") and inactive_at is not None:
            break
        time.sleep(5)
    dead_status = ctl("status", agent, "--n", "1", "--timeout", "5")
    after = [e for e in events() if e.get("job") == job and e.get("agent") != agent]
    term = ctl("terminate", agent)
    acct_now = dx(CTLD, f"sacct -X -n -P -j {job} -o JobID,State,ExitCode,NodeList; "
                        f"scontrol show job {job} 2>/dev/null | grep -oE '(JobState|Restarts|NodeList)=[^ ]+'",
                  timeout=30).strip()
    cleanup = dx(CTLD, f"scancel {job}; sleep 1; squeue -h -j {job} -o %T || true", timeout=30).strip()
    sh("docker", "start", f"{P}-c1-1")
    for _ in range(60):
        st_c1 = dx(CTLD, "sinfo -h -n c1 -o %t", timeout=30).strip()
        if st_c1 == "idle":
            break
        if st_c1.startswith(("down", "drain")):
            dx(CTLD, "scontrol update nodename=c1 state=resume || true", timeout=30)
        time.sleep(2)
    return {"case": "kill", "job": job, "ledger": led, "agent": agent, "t_kill_vm": t_kill,
            "last_event_before_kill": max(e["t_recv"] for e in events() if e.get("agent") == agent) - t_kill,
            "inactive_after_kill_s": inactive_at, "slurm": slurm_states, "timeline": timeline[::3],
            "status_to_dead_steward": dead_status, "events_from_a_requeued_steward": len(after),
            "requeued_agents": sorted({e["agent"] for e in after}),
            "orphan_terminate": term, "sacct_after": acct_now, "cleanup": cleanup,
            "c1_after": dx(CTLD, "sinfo -h -n c1 -o %t", timeout=30).strip()}


def case_footprint() -> dict[str, Any]:
    """The steward's cost on the node while it runs (one steward process)."""
    led = f"a2-footprint-{int(time.time())}"
    job = submit(led, job_sh(led, "sleep 25", "00:05:00", nodelist="c2"))
    wait_event(job, "started", 60)
    time.sleep(2)
    node = f"{P}-c2-1"
    pid = dx(node, "pgrep -f '[s]teward.py' | head -1").strip()
    res = {"case": "footprint", "job": job,
           "ps": dx(node, f"ps -o rss=,vsz=,nlwp= -p {pid}").split(),   # RSS kB, VSZ kB, threads
           "fds": dx(node, f"ls /proc/{pid}/fd | wc -l").strip(),
           "tcp_to_exchange": dx(node, "awk 'NR>1 && $3 ~ /:21FC$/' /proc/net/tcp | wc -l").strip()}
    wait_event(job, "exit", 60)
    return res


def case_noexchange() -> dict[str, Any]:
    """An exchange that never answers (a blackhole address): the payload is not delayed, the job ends at most 15 s
    after it, and the steward does not outlive the job script."""
    conf = dx(LOGIN, "cat ~/.hpc-bridge/steward/steward.json", user=USER)
    bad = json.loads(conf)
    bad["exchange"] = "http://10.255.255.1:8700"
    dx(LOGIN, "cat > ~/.hpc-bridge/steward/steward.json", user=USER, input_=json.dumps(bad))
    try:
        led = f"a2-noex-{int(time.time())}"
        job = submit(led, job_sh(led, "echo payload-start $(date +%s.%N); sleep 2; exit 0", "00:05:00"))
        acct = sacct(job)
    finally:
        dx(LOGIN, "cat > ~/.hpc-bridge/steward/steward.json", user=USER, input_=conf)
    s, e = epoch(acct.get("start", "")), epoch(acct.get("end", ""))
    time.sleep(1)
    return {"case": "noexchange", "job": job, "sacct": acct, "elapsed_s": (e - s) if s and e else None,
            "steward_procs_left_1s_after": steward_procs(acct.get("nodes", "c1"), job),
            "agree": acct.get("state") == "COMPLETED"}


CASES = {"normal": case_normal, "end": case_end, "scancel": case_scancel, "walltime": case_walltime,
         "kill": case_kill, "footprint": case_footprint, "noexchange": case_noexchange}


def main() -> None:
    names = sys.argv[1:] or ["normal", "end", "scancel", "walltime", "kill"]
    for n in names:
        t = time.time()
        try:
            res = CASES[n]()
        except Exception as exc:  # noqa: BLE001
            res = {"case": n, "error": repr(exc)}
        res["wall_s"] = round(time.time() - t, 1)
        with open(os.path.join(OUT, f"a2-{n}.json"), "w") as fh:
            json.dump(res, fh, indent=1, default=str)
        print(json.dumps({k: v for k, v in res.items() if k not in ("timeline", "queue")}, default=str)[:1500])


if __name__ == "__main__":
    main()
