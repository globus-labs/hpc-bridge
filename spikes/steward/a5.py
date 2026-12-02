#!/usr/bin/env python3
"""Spike A5: N stewards to one collector (fake Slurm `default`, compose project hpcb-steward).

  a5.py scale N P K MODE   # N = P processes x K stewards, in ONE job on c2. MODE:
                           #   push<S>  push heartbeat every S s; ends with a scancel (the `ending` burst)
                           #   pull     no push heartbeat; status() sweeps; ends with kill -9 (N orphans to close)
  a5.py footprint K        # one process of K stewards: RSS / threads / fds (the marginal cost per steward)
  a5.py array T [nosteward]  # an array of T tasks (`sleep 5`, one steward each unless `nosteward`)

Each scale run restarts the exchange and the collector first (the Python backend never frees a mailbox, so memory is
measured from a clean start), with Academy's own exchange heartbeat at 30 s. Each steward keeps its own HTTP session,
listener and heartbeat, so the exchange sees N clients however they are packed into processes. Every call is bounded.
Results: $OUT/a5-<label>.json. Timestamps from inside the Docker VM.
"""
from __future__ import annotations

import json
import os
import statistics
import sys
import time
from typing import Any

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import a2  # the shared helpers: dx, ctl, submit, sacct, …

OUT = os.environ["OUT"]
HERE = os.path.dirname(os.path.abspath(__file__))
EX, COL, C2 = "hpcb-steward-ex", "hpcb-steward-col", "hpcb-steward-c2-1"
SW = f"{a2.HOME}/.hpc-bridge/steward"


def stack(*args: str) -> str:
    return a2.sh(os.path.join(HERE, "stack.sh"), *args, timeout=300)


class Events:
    """Reads $OUT/events.jsonl incrementally."""

    def __init__(self) -> None:
        self.path = os.path.join(OUT, "events.jsonl")
        self.pos = os.path.getsize(self.path) if os.path.exists(self.path) else 0
        self.items: list[dict[str, Any]] = []

    def poll(self) -> list[dict[str, Any]]:
        new = []
        with open(self.path) as fh:
            fh.seek(self.pos)
            for ln in fh:
                if ln.endswith("\n"):
                    new.append(json.loads(ln))
                    self.pos += len(ln.encode())
                else:
                    break
        self.items += new
        return new


def ex_proc() -> dict[str, float]:
    """The exchange process (PID 1 of its container): CPU seconds and RSS."""
    st, status = a2.dx(EX, "cat /proc/1/stat; grep -E 'VmRSS|VmHWM' /proc/1/status").split("\n", 1)
    f = st.rsplit(")", 1)[1].split()
    rss = {ln.split(":")[0]: int(ln.split()[1]) for ln in status.strip().splitlines()}
    return {"cpu_s": (int(f[11]) + int(f[12])) / 100, "rss_mb": round(rss["VmRSS"] / 1024, 1),
            "hwm_mb": round(rss["VmHWM"] / 1024, 1), "t": time.time()}


def node_procs() -> list[dict[str, Any]]:
    out = a2.dx(C2, "for p in $(pgrep -f '[s]teward.py --count'); do "
                    "echo $p $(awk '/VmRSS/{print $2}' /proc/$p/status) $(awk '{print $14+$15}' /proc/$p/stat) "
                    "$(ls /proc/$p/task | wc -l) $(ls /proc/$p/fd | wc -l); done")
    rows = []
    for ln in out.strip().splitlines():
        pid, rss, ticks, thr, fds = ln.split()
        rows.append({"pid": int(pid), "rss_mb": int(rss) / 1024, "cpu_s": int(ticks) / 100, "threads": int(thr),
                     "fds": int(fds)})
    return rows


def pct(xs: list[float], p: float) -> float | None:
    if not xs:
        return None
    xs = sorted(xs)
    return round(xs[min(len(xs) - 1, round(p / 100 * (len(xs) - 1)))], 2)


def ctl(*args: str, timeout: float = 300) -> Any:
    return a2.ctl(*args, timeout=timeout)


def scale_job(label: str, p: int, k: int) -> str:
    jdir = f"{a2.HOME}/.hpc-bridge/jobs/{label}"
    text = "\n".join([
        "#!/bin/bash", f"#SBATCH --job-name=hpcb-{label}", "#SBATCH --nodes=1", "#SBATCH --time=01:00:00",
        "#SBATCH --partition=main", "#SBATCH --nodelist=c2", "#SBATCH --ntasks-per-node=1", "#SBATCH --cpus-per-task=4",
        "__hpcb_t0=$(date +%s.%N)", f"__hpcb_dir={jdir}",
        f"# A5: {p} steward processes x {k} stewards each, children of this script",
        f"for __p in $(seq 0 {p - 1}); do HPCB_T0=$__hpcb_t0 {SW}/venv/bin/python {SW}/steward.py --count {k} "
        f'--tag p$__p --ledger-id {label} --dir {jdir} </dev/null >>{jdir}/steward.$__p.log 2>&1 & done',
        "sleep 3500", ""])
    return a2.submit(label, text)


def scale(n: int, p: int, k: int, mode: str) -> dict[str, Any]:
    assert n == p * k
    label = f"a5-{n}-{mode}-{int(time.time())}"
    hb = int(mode[4:]) if mode.startswith("push") else 0
    stack("exchange")
    stack("collector")
    stack("conf", "slurm", "fake-slurm", "http://exchange:8700", str(hb), "30")
    ev = Events()
    res: dict[str, Any] = {"label": label, "n": n, "p": p, "k": k, "mode": mode, "hb_s": hb,
                           "exchange_idle": ex_proc()}
    col0 = ctl("stats")["stats"]
    job = scale_job(label, p, k)
    res["job"] = job
    started: dict[str, dict[str, Any]] = {}
    deadline = time.time() + 600
    while len(started) < n and time.time() < deadline:
        for e in ev.poll():
            if e.get("job") == job and e["kind"] == "started":
                started[e["agent"]] = e
        time.sleep(0.5)
    st = list(started.values())
    t0 = min(e["t0"] for e in st) if st else None
    res["registered"] = len(st)
    if st:
        recv = sorted(e["t_recv"] for e in st)
        res["registration"] = {
            "first_started_s": round(recv[0] - t0, 2), "last_started_s": round(recv[-1] - t0, 2),
            "rate_per_s": round(len(st) / max(recv[-1] - t0, 1e-6), 1),
            "per_process_register_s_p50": pct([e["t_registered"] - e["t_imported"] for e in st], 50),
            "per_process_register_s_max": pct([e["t_registered"] - e["t_imported"] for e in st], 100),
            "import_s_p50": pct([e["t_imported"] - e["t_proc"] for e in st], 50),
            "started_fanin_ms_p50": pct([(e["t_recv"] - e["t_sent"]) * 1000 for e in st], 50),
            "started_fanin_ms_p99": pct([(e["t_recv"] - e["t_sent"]) * 1000 for e in st], 99)}
    ids_file = os.path.join(OUT, f"ids-{label}.txt")
    with open(ids_file, "w") as fh:
        fh.write("\n".join(started) + "\n")
    cids = f"/out/ids-{label}.txt"
    time.sleep(5)
    procs = node_procs()
    res["node"] = {"processes": len(procs), "rss_mb_per_process_p50": pct([r["rss_mb"] for r in procs], 50),
                   "rss_mb_total": round(sum(r["rss_mb"] for r in procs)), "threads_p50": pct(
                       [r["threads"] for r in procs], 50), "fds_p50": pct([r["fds"] for r in procs], 50)}
    res["exchange_registered"] = ex_proc()
    # the steady state: what each liveness source costs
    window = max(90, 3 * hb) if hb else 90
    e0, c0, n0 = ex_proc(), ctl("stats")["stats"], node_procs()
    t_w0 = time.time()
    time.sleep(window)
    e1, c1, n1 = ex_proc(), ctl("stats")["stats"], node_procs()
    w = e1["t"] - e0["t"]
    hbs = [e for e in ev.poll() + [x for x in ev.items if x.get("job") == job]
           if e.get("job") == job and e["kind"] == "heartbeat" and e["t_recv"] >= t_w0]
    hbs = list({(h["agent"], h["seq"]): h for h in hbs}.values())
    fan = [(h["t_recv"] - h["t_sent"]) * 1000 for h in hbs]
    res["steady"] = {
        "window_s": round(w, 1),
        "exchange_cpu_pct": round(100 * (e1["cpu_s"] - e0["cpu_s"]) / w, 1), "exchange_rss_mb": e1["rss_mb"],
        "collector_cpu_pct": round(100 * (c1["cpu_s"] - c0["cpu_s"]) / w, 1),
        "collector_events": c1["events"] - c0["events"],
        "node_cpu_pct_total": round(100 * (sum(r["cpu_s"] for r in n1) - sum(r["cpu_s"] for r in n0)) / w, 1),
        "heartbeats": len(hbs), "heartbeats_expected": int(n * w / hb) if hb else 0,
        "fanin_ms_p50": pct(fan, 50), "fanin_ms_p99": pct(fan, 99), "fanin_ms_max": pct(fan, 100)}
    res["discover"] = [ctl("discover") for _ in range(3)]
    res["exchange_hb_read"] = ctl("hb", "--ids-file", cids, "--concurrency", "200", "--timeout", "10")
    if not hb:
        sweeps = []
        for conc in ("0", "200", "50"):
            for _ in range(2):
                e0 = ex_proc()
                r = ctl("pull", "--ids-file", cids, "--concurrency", conc, "--timeout", "10")
                e1 = ex_proc()
                r["concurrency"] = int(conc) or n
                r["exchange_cpu_s"] = round(e1["cpu_s"] - e0["cpu_s"], 2)
                sweeps.append(r)
        res["pull"] = sweeps
    res["collector_total"] = {k: c1[k] - col0[k] for k in ("cpu_s", "events")}
    # the end
    if hb:   # scancel: every steward pushes `ending` and closes its mailbox
        ev.poll()
        t_sc = float(a2.dx(a2.LOGIN, f"date +%s.%N; scancel {job}", user=a2.USER).split()[0])
        time.sleep(40)
        ends = [e for e in ev.poll() + ev.items if e.get("job") == job and e["kind"] == "ending"]
        ends = list({e["agent"]: e for e in ends}.values())
        lat = sorted(e["t_recv"] - t_sc for e in ends)
        res["end_scancel"] = {"ending_received": len(ends), "within_30s": sum(1 for x in lat if x <= 30),
                              "p50_s": pct(lat, 50), "p99_s": pct(lat, 99), "max_s": pct(lat, 100),
                              "discover_after": ctl("discover"), "exchange_after": ex_proc()}
    else:    # kill -9: N orphans, then our sweep closes them
        a2.dx(C2, "pkill -9 -f '[s]teward.py --count' || true")
        time.sleep(2)
        before = ex_proc()
        disc = ctl("discover")
        term = ctl("terminate", "--ids-file", cids, "--concurrency", "200", "--timeout", "10")
        res["orphans"] = {"discover_lists_orphans": disc, "terminate_all": term, "exchange_before": before,
                          "exchange_after": ex_proc(), "discover_after": ctl("discover")}
        a2.dx(a2.LOGIN, f"scancel {job}", user=a2.USER)
    time.sleep(3)
    res["steward_procs_left"] = len(node_procs())
    return res


def footprint(k: int) -> dict[str, Any]:
    label = f"a5-fp{k}-{int(time.time())}"
    stack("conf", "slurm", "fake-slurm", "http://exchange:8700", "10", "30")
    ev = Events()
    job = scale_job(label, 1, k)
    deadline = time.time() + 120
    n = 0
    while n < k and time.time() < deadline:
        n += sum(1 for e in ev.poll() if e.get("job") == job and e["kind"] == "started")
        time.sleep(0.5)
    time.sleep(5)
    procs = node_procs()
    a2.dx(a2.LOGIN, f"scancel {job}", user=a2.USER)
    return {"label": label, "k": k, "started": n, "procs": procs}


def array(t: int, steward: bool) -> dict[str, Any]:
    label = f"a5-array{t}-{'sw' if steward else 'nosw'}-{int(time.time())}"
    stack("conf", "slurm", "fake-slurm", "http://exchange:8700", "30", "30")
    ev = Events()
    e0 = ex_proc()
    text = a2.job_sh(label, "sleep 5", "00:05:00")
    if not steward:
        text = "\n".join(ln for ln in text.splitlines() if "__hpcb_swh" not in ln) + "\n"
    text = text.replace("#SBATCH --nodes=1", f"#SBATCH --nodes=1\n#SBATCH --array=0-{t - 1}")
    t_sub = float(a2.dx(a2.LOGIN, "date +%s.%N"))
    job = a2.submit(label, text)
    while True:   # until no task of the array is listed
        left = a2.dx(a2.CTLD, f"squeue -h -r -j {job} -o %i 2>/dev/null | wc -l").strip()
        if left == "0":
            break
        time.sleep(2)
    t_done = float(a2.dx(a2.LOGIN, "date +%s.%N"))
    time.sleep(3)
    ev.poll()
    evs = [e for e in ev.items if str(e.get("cancel_id", "")).startswith(f"{job}_")]
    st = [e for e in evs if e["kind"] == "started"]
    ex = [e for e in evs if e["kind"] == "exit"]
    acct = a2.dx(a2.LOGIN, f"sacct -n -P -X -j {job} -o State | sort | uniq -c", user=a2.USER).strip()
    elapsed = a2.dx(a2.LOGIN, f"sacct -n -P -X -j {job} -o ElapsedRaw", user=a2.USER).split()
    el = [int(x) for x in elapsed if x.isdigit()]
    return {"label": label, "tasks": t, "steward": steward, "job": job,
            "turnaround_s": round(t_done - t_sub, 1),
            "task_elapsed_s_mean": round(statistics.mean(el), 2) if el else None,
            "task_elapsed_s_max": max(el) if el else None, "sacct": acct,
            "started_events": len(st), "exit_events": len(ex), "exit_rc0": sum(1 for e in ex if e.get("rc") == 0),
            "t0_to_started_s_p50": pct([e["t_recv"] - e["t0"] for e in st], 50),
            "t0_to_started_s_p99": pct([e["t_recv"] - e["t0"] for e in st], 99),
            "exchange_before": e0, "exchange_after": ex_proc(), "discover_after": ctl("discover"),
            "steward_procs_left_c1_c2": [len(a2.dx(f"hpcb-steward-{c}-1", "pgrep -f '[s]teward.py' || true").split())
                                         for c in ("c1", "c2")]}


def main() -> None:
    cmd = sys.argv[1]
    if cmd == "scale":
        n, p, k, mode = int(sys.argv[2]), int(sys.argv[3]), int(sys.argv[4]), sys.argv[5]
        res = scale(n, p, k, mode)
        name = f"a5-scale-{n}-{mode}"
    elif cmd == "footprint":
        res = footprint(int(sys.argv[2]))
        name = f"a5-footprint-{sys.argv[2]}"
    elif cmd == "array":
        sw = not (len(sys.argv) > 3 and sys.argv[3] == "nosteward")
        res = array(int(sys.argv[2]), sw)
        name = f"a5-array-{sys.argv[2]}-{'sw' if sw else 'nosw'}"
    else:
        raise SystemExit(__doc__)
    with open(os.path.join(OUT, f"{name}.json"), "w") as fh:
        json.dump(res, fh, indent=1, default=str)
    print(json.dumps(res, default=str)[:3000])


if __name__ == "__main__":
    main()
