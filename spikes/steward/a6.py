#!/usr/bin/env python3
"""Spike A6: two facilities, one exchange, one collector.

Fake Slurm (`hpcb-steward`, 2262) and fake PBS (`hpcb-steward-pbs`, 2264) stacks. The exchange and the collector run on
a network of their own (`hpcb-steward_ours`), the exchange published on 127.0.0.1:18700 only; every steward reaches it
by the outside path, `http://host.docker.internal:18700` (the `host_forward` topology). Neither facility can name it.

  a6.py setup      # PBS stack up + steward venv, exchange/collector on hpcb-steward_ours, steward.json on both stacks
  a6.py run        # jobs on both, one view, then two cut-offs of PBS (docker pause; network disconnect)
Results: $OUT/a6.json. Timestamps from inside the Docker VM.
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

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import a2  # the shared helpers

OUT = os.environ["OUT"]
HERE = os.path.dirname(os.path.abspath(__file__))
URL = "http://host.docker.internal:18700"
PBS = "hpcb-steward-pbs"
PLOGIN, PSERVER = f"{PBS}-login-1", f"{PBS}-pbsserver-1"
PMOMS = [f"{PBS}-c1-1", f"{PBS}-c2-1"]
SNODES = ["hpcb-steward-c1-1", "hpcb-steward-c2-1"]
ENV = {**os.environ, "EX_NET": "hpcb-steward_ours"}


def stack(*args: str) -> str:
    r = subprocess.run([os.path.join(HERE, "stack.sh"), *args], capture_output=True, text=True, env=ENV, timeout=600)
    if r.returncode:
        raise RuntimeError(f"stack.sh {args}: {r.stderr[-500:]}")
    return r.stdout


def pbs_job_sh(ledger: str, payload: str, walltime: str) -> str:
    jdir = f"{a2.HOME}/.hpc-bridge/jobs/{ledger}"
    b64 = base64.b64encode(payload.encode()).decode()
    lines = ["#!/bin/bash", f"#PBS -N hpcb-{ledger}", "#PBS -l select=1:ncpus=1", f"#PBS -l walltime={walltime}",
             "#PBS -q workq", "__hpcb_t0=$(date +%s.%N)", f"__hpcb_dir={jdir}",
             '__hpcb_task="${SLURM_ARRAY_TASK_ID:-${PBS_ARRAY_INDEX:-}}"',
             a2.STEWARD_LINE.format(ledger=ledger), 'cd "$__hpcb_dir"',
             f'( eval "$(printf %s {b64} | base64 --decode)" )', "__hpcb_rc=$?",
             'echo "$__hpcb_rc" > "$__hpcb_dir/exit_code${__hpcb_task:+.$__hpcb_task}"', a2.STEWARD_WAIT,
             'exit "$__hpcb_rc"']
    return "\n".join(lines) + "\n"


def qsub(ledger: str, text: str) -> str:
    jdir = f"{a2.HOME}/.hpc-bridge/jobs/{ledger}"
    a2.dx(PLOGIN, f"mkdir -p {jdir} && cat > {jdir}/job.sh", user=a2.USER, input_=text)
    return a2.dx(PLOGIN, f"cd {jdir} && qsub -o {jdir}/pbs.out -j oe job.sh", user=a2.USER).strip()


def started(jobs: list[str], timeout: float) -> dict[str, dict[str, Any]]:
    out: dict[str, dict[str, Any]] = {}
    end = time.time() + timeout
    while time.time() < end and len(out) < len(jobs):
        for e in a2.events():
            if e.get("job") in jobs and e["kind"] == "started":
                out[e["job"]] = e
        time.sleep(1)
    return out


def hb_stats(agents: set[str], t_from: float, t_to: float) -> dict[str, Any]:
    hbs = [e for e in a2.events() if e.get("agent") in agents and e["kind"] == "heartbeat"
           and t_from <= e["t_recv"] <= t_to]
    fan = sorted((e["t_recv"] - e["t_sent"]) * 1000 for e in hbs)
    return {"n": len(hbs), "expected": int(len(agents) * (t_to - t_from) / 10),
            "fanin_ms_p50": round(fan[len(fan) // 2], 1) if fan else None,
            "fanin_ms_max": round(fan[-1], 1) if fan else None}


def peers() -> dict[str, int]:
    """The remote addresses of the exchange's established connections (who reaches it, and from where)."""
    out = a2.dx("hpcb-steward-ex", "awk 'NR>1 && $4==\"01\" && $2 ~ /:21FC$/ {print $3}' /proc/net/tcp")
    seen: dict[str, int] = {}
    for h in out.split():
        ip = ".".join(str(int(h[i:i + 2], 16)) for i in (6, 4, 2, 0))
        seen[ip] = seen.get(ip, 0) + 1
    return seen


def mboxes(agents: dict[str, str]) -> dict[str, str]:
    r = a2.ctl("mbox", *agents.values(), timeout=60)
    return {j: r[a]["status"] for j, a in agents.items()}


def write_ids(name: str, ids: list[str]) -> str:
    with open(os.path.join(OUT, name), "w") as fh:
        fh.write("\n".join(ids) + "\n")
    return f"/out/{name}"


def setup() -> None:
    print(stack("up", "pbs")[-300:])
    print(stack("nodes", "pbs"))
    print(stack("nodes", "slurm"))
    print(stack("exchange", "publish"))
    print(stack("collector"))
    print(stack("conf", "slurm", "fake-slurm", URL, "10", "30"))
    print(stack("conf", "pbs", "fake-pbs", URL, "10", "30"))


def run() -> dict[str, Any]:
    res: dict[str, Any] = {}
    # the outside path only: no facility node can name the exchange; both reach the published port
    res["reach"] = {c: a2.dx(c, "getent hosts exchange >/dev/null && echo NAMED || echo not-named; "
                            "timeout 3 bash -c '</dev/tcp/host.docker.internal/18700' && echo outside-ok || echo no")
                    .split() for c in (SNODES[0], PMOMS[0])}
    res["ips"] = {c: a2.sh("docker", "inspect", "-f", "{{range .NetworkSettings.Networks}}{{.IPAddress}} {{end}}", c)
                  .strip() for c in (*SNODES, *PMOMS, "hpcb-steward-ex", "hpcb-steward-col")}
    t = int(time.time())
    sj = [a2.submit(f"a6-s{i}-{t}", a2.job_sh(f"a6-s{i}-{t}", "sleep 1800", "00:40:00")) for i in range(3)]
    pj = [qsub(f"a6-p{i}-{t}", pbs_job_sh(f"a6-p{i}-{t}", "sleep 1800", "00:40:00")) for i in range(3)]
    sj.append(a2.submit(f"a6-s-short-{t}", a2.job_sh(f"a6-s-short-{t}", "sleep 8; exit 4", "00:05:00")))
    pj.append(qsub(f"a6-p-short-{t}", pbs_job_sh(f"a6-p-short-{t}", "sleep 8; exit 5", "00:05:00")))
    st = started(sj + pj, 180)
    res["jobs"] = {"slurm": sj, "pbs": pj, "started": {j: (e["facility"], e["host"]) for j, e in st.items()}}
    time.sleep(15)
    res["view"] = a2.ctl("view")["view"]
    res["exits"] = {e["job"]: (e["facility"], e.get("rc")) for e in a2.events()
                    if e.get("job") in (sj[-1], pj[-1]) and e["kind"] == "exit"}
    res["exchange_peers"] = peers()
    s_agents = {j: st[j]["agent"] for j in sj[:3] if j in st}
    p_agents = {j: st[j]["agent"] for j in pj[:3] if j in st}
    all_ids = write_ids("a6-ids.txt", [*s_agents.values(), *p_agents.values()])
    serial_ids = write_ids("a6-ids-pbsfirst.txt", [*p_agents.values(), *s_agents.values()])
    t0 = float(a2.dx(a2.CTLD, "date +%s.%N"))
    time.sleep(40)
    t1 = float(a2.dx(a2.CTLD, "date +%s.%N"))
    res["baseline"] = {"slurm_hb": hb_stats(set(s_agents.values()), t0, t1),
                       "pbs_hb": hb_stats(set(p_agents.values()), t0, t1),
                       "pull": a2.ctl("pull", "--ids-file", all_ids, "--timeout", "5")}

    def cut(kind: str, hold: float) -> dict[str, Any]:
        out: dict[str, Any] = {"kind": kind, "hold_s": hold}
        tc = float(a2.dx(a2.CTLD, "date +%s.%N"))
        if kind == "pause":
            a2.sh("docker", "pause", *PMOMS)
        else:
            for m in PMOMS:
                a2.sh("docker", "network", "disconnect", f"{PBS}_default", m)
        time.sleep(10)
        out["pull_bounded_concurrent"] = a2.ctl("pull", "--ids-file", all_ids, "--timeout", "5")
        serial: dict[str, Any] = {}

        def run_serial() -> None:   # the failure mode: one call at a time, PBS first, each allowed 30 s
            serial.update(a2.ctl("pull", "--ids-file", serial_ids, "--concurrency", "1", "--timeout", "30",
                                 timeout=400))

        th = threading.Thread(target=run_serial)
        th.start()
        marks = []
        th0 = time.time()   # host clock, for pacing only (every measurement is a VM timestamp)
        while time.time() - th0 < hold:
            marks.append({"t": round(float(a2.dx(a2.CTLD, "date +%s.%N")) - tc, 1),
                          "pbs_mbox": mboxes(p_agents), "slurm_mbox": mboxes(s_agents)})
            time.sleep(15)
        th.join()
        out["pull_serial_pbs_first"] = serial
        tr = float(a2.dx(a2.CTLD, "date +%s.%N"))
        out["during"] = {"slurm_hb": hb_stats(set(s_agents.values()), tc + 1, tr),
                         "pbs_hb": hb_stats(set(p_agents.values()), tc + 1, tr), "marks": marks}
        if kind == "pause":
            a2.sh("docker", "unpause", *PMOMS)
        else:
            for m in PMOMS:
                alias = m.split("-")[-2]
                a2.sh("docker", "network", "connect", "--alias", alias, f"{PBS}_default", m)
        time.sleep(90)
        ta = float(a2.dx(a2.CTLD, "date +%s.%N"))
        out["after"] = {"slurm_hb": hb_stats(set(s_agents.values()), tr + 30, ta),
                        "pbs_hb": hb_stats(set(p_agents.values()), tr + 30, ta),
                        "pbs_mbox": mboxes(p_agents),
                        "pull": a2.ctl("pull", "--ids-file", all_ids, "--timeout", "5"),
                        "pbs_jobs": a2.dx(PLOGIN, "qstat -a 2>/dev/null | tail -n +6 || true", user=a2.USER).strip(),
                        "pbs_steward_logs": a2.dx(
                            PLOGIN, "for f in ~/.hpc-bridge/jobs/a6-p[0-9]-*/steward.log; do "
                            "grep -E 'WARNING|ERROR|shut|Shut' $f | tail -2; done", user=a2.USER).strip()[-1500:],
                        "pbs_steward_procs": [a2.dx(m, "pgrep -f '[s]teward.py' | wc -l").strip() for m in PMOMS]}
        out["t_cut"], out["t_restore"] = tc, tr
        return out

    res["cut_pause"] = cut("pause", 110)
    res["cut_network"] = cut("network", 110)
    res["view_end"] = a2.ctl("view")["view"]
    # end every job; who reports `ending`
    tq = float(a2.dx(a2.CTLD, "date +%s.%N"))
    a2.dx(a2.LOGIN, "scancel " + " ".join(sj[:3]), user=a2.USER)
    a2.dx(PLOGIN, "qdel " + " ".join(pj[:3]) + " || true", user=a2.USER)
    time.sleep(20)
    res["endings"] = {e["job"]: (e["facility"], e.get("reason"), round(e["t_recv"] - tq, 2)) for e in a2.events()
                      if e.get("job") in sj + pj and e["kind"] == "ending"}
    return res


def main() -> None:
    if sys.argv[1] == "setup":
        setup()
        return
    res = run()
    with open(os.path.join(OUT, "a6.json"), "w") as fh:
        json.dump(res, fh, indent=1, default=str)
    print(json.dumps(res, default=str)[:4000])


if __name__ == "__main__":
    main()
