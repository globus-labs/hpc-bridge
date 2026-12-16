"""The node telemetry page with demo data: no facility, no exchange, no steward runs (vault
`Planned/Node telemetry.md`).

It builds a throwaway hpc-bridge ledger with made-up records — two jobs of an envelope, a session block, a job whose
steward went quiet, a job that was OOM-killed, a healthy one — and samples SIMULATED the way the stewards' telemetry
role sends them (one a minute), read through hpc-bridge's own code (`telemetry.clean_sample`, `Ledger.add_sample`),
then writes the page with `hpc-bridge dashboard`'s renderer. The page says its samples are simulated.

    uv run --offline python scripts/dashboard_demo.py [--out FILE] [--serve [--port N]]

Every name in it is made up (nodes c007, g001…; scheduler jobs 1001…; facility demo-cluster).
"""
from __future__ import annotations

import argparse
import math
import random
import sys
import tempfile
import time
import uuid
from pathlib import Path
from typing import Any

NOTE = "Demo: simulated samples from scripts/dashboard_demo.py — no facility was reached and no steward ran."
PERIOD = 60.0
HOURS = 6.0


def _hex(r: random.Random, n: int = 12) -> str:
    return "".join(r.choice("0123456789abcdef") for _ in range(n))


def build(state_dir: Path, now: float, *, seed: int = 7) -> dict[str, str]:
    """The demo ledger in `state_dir`, as of `now`. Returns each scenario's record ref."""
    from hpc_bridge import telemetry
    from hpc_bridge.ledger import Ledger, Owner

    r = random.Random(seed)
    led = Ledger.open(state_dir)
    session = "s" + _hex(r, 15)
    owner = Owner.here()
    env_gpu, env_cpu = f"env-{_hex(r)}", f"env-{_hex(r)}"
    led.add_envelope(env_gpu, facility="demo-cluster", account=None, unit="GPU-hours", cap=40.0,
                     deadline=now + 86400, approved_by=session, owner=owner, now=now - 5 * 3600)
    led.add_envelope(env_cpu, facility="demo-cluster", account=None, unit="node-hours", cap=60.0,
                     deadline=now + 86400, approved_by=session, owner=owner, now=now - 5 * 3600)
    refs: dict[str, str] = {}

    def job(name: str, env: str, native: str, *, partition: str, cores: int, gpus: int, memory_gb: float,
            state: str, started: float, charged: float, committed: float, ended: float | None = None,
            meter: str = "sacct") -> str:
        jid = f"job-{_hex(r)}"
        led.reserve_job(env, jid, session=session, worst_case=committed + charged + 1, partition=partition,
                        native_id=native, state=state, now=started - 60, cores=cores, gpus=gpus,
                        memory_gb=memory_gb, walltime_s=8 * 3600.0, scheduler="slurm")
        led.update_job(jid, sched_state="RUNNING" if state == "running" else "FAILED", charged=charged,
                       committed=committed, metered_at=now - 90, ended_at=ended, meter_source=meter)
        refs[name] = jid
        return jid

    def steward(kind: str, ref: str, host: str, native: str, began: float, *, last: float,
                body: Any, until: float | None = None, read_at: float | None = None,
                exit_rc: int | None = None) -> None:
        mailbox = str(uuid.uuid4())
        led.add_steward_box(kind, ref, mailbox=mailbox, why_none=None, exchange="https://exchange.example.invalid/v1",
                            now=began - 30)
        agent, seq = str(uuid.uuid4()), 0
        ident = {"v": 1, "agent": agent, "record": ref, "scheduler": "slurm", "job": native, "task": None,
                 "host": host}

        def ev(kind_: str, t: float, **kw: Any) -> dict[str, Any]:
            nonlocal seq
            seq += 1
            return {**ident, "kind": kind_, "seq": seq, "t": t, **kw}

        led.hear(kind, ref, ev("started", began, end_time=began + 8 * 3600), began + 2)
        t, i = max(began, now - HOURS * 3600) + PERIOD, 0
        while t <= last:
            led.hear(kind, ref, ev("heartbeat", t - 30), t + 2)
            s = telemetry.clean_sample(ev("sample", t, period_s=PERIOD, **body(i, t)))
            assert s is not None
            led.add_sample(kind, ref, s, t + 2)
            t, i = t + PERIOD, i + 1
        if exit_rc is not None:
            led.hear(kind, ref, ev("exit", last + 5, rc=exit_rc), last + 7)
        led.read_result(kind, ref, ok=True, now=read_at if read_at is not None else now - 20)

    def node(load: float, used_mb: float, cpus: int = 64, total_mb: float = 257_000.0) -> dict[str, Any]:
        return {"node_cpu_pct": min(100.0, load / cpus * 100), "load1": round(load, 2), "ncpu": cpus,
                "mem_total_mb": total_mb, "mem_used_mb": used_mb}

    def jitter(x: float, w: float) -> float:
        return max(0.0, x + r.uniform(-w, w))

    # 1. a GPU job of four GPUs: busy for two hours, then idle while it still bills GPU-hours
    g_start = now - 3 * 3600
    gj = job("gpu_idle", env_gpu, "1001", partition="gpu", cores=16, gpus=4, memory_gb=120.0, state="running",
             started=g_start, charged=10.6, committed=21.4)

    def gpu_body(i: int, t: float) -> dict[str, Any]:
        busy = t < now - 50 * 60
        util = (lambda: jitter(86, 9)) if busy else (lambda: jitter(1.5, 1.5))
        return {**node(jitter(14 if busy else 1.2, 1), jitter(98_000 if busy else 61_000, 1500)),
                "job_cpu_used": jitter(12 if busy else 0.4, 1), "job_cpus": 16,
                "job_mem_mb": jitter(80_000 if busy else 52_000, 900), "job_mem_limit_mb": 122_880,
                "job_oom_kills": 0,
                "gpus": [{"util": min(100, util()), "mem": jitter(61_000 if busy else 4_000, 500), "total": 81_920}
                         for _ in range(4)], "unknown": []}
    steward("job", gj, "g001", "1001", g_start, last=now - 25, body=gpu_body)

    # 2. a CPU job whose memory climbs toward its limit
    m_start = now - 2.5 * 3600
    mj = job("mem_near", env_cpu, "1002", partition="shared", cores=8, gpus=0, memory_gb=32.0, state="running",
             started=m_start, charged=1.9, committed=5.3)

    def mem_body(i: int, t: float) -> dict[str, Any]:
        frac = min(0.95, 0.30 + 0.65 * (t - m_start) / (now - m_start))
        return {**node(jitter(7.6, 0.6), jitter(140_000, 2000)), "job_cpu_used": jitter(7.4, 0.5), "job_cpus": 8,
                "job_mem_mb": jitter(32_768 * frac, 200), "job_mem_limit_mb": 32_768, "job_oom_kills": 0,
                "gpus": None, "unknown": []}
    steward("job", mj, "c007", "1002", m_start, last=now - 25, body=mem_body)

    # 3. a job OOM-killed an hour ago: its payload exited 137, the scheduler says FAILED
    o_start, o_end = now - 4 * 3600, now - 3600
    oj = job("oom", env_cpu, "1003", partition="shared", cores=4, gpus=0, memory_gb=16.0, state="failed",
             started=o_start, charged=0.75, committed=0.0, ended=o_end + 60)

    def oom_body(i: int, t: float) -> dict[str, Any]:
        frac = min(1.0, 0.4 + 0.6 * (t - o_start) / (o_end - o_start))
        return {**node(jitter(3.9, 0.3), jitter(90_000, 1500)), "job_cpu_used": jitter(3.8, 0.2), "job_cpus": 4,
                "job_mem_mb": jitter(16_384 * frac, 120), "job_mem_limit_mb": 16_384,
                "job_oom_kills": 1 if o_end - t < 2 * PERIOD else 0, "gpus": None, "unknown": []}
    steward("job", oj, "c003", "1003", o_start, last=o_end, body=oom_body, exit_rc=137)

    # 4. the session's block (run_shell rides it): bursts of work, then idle for the last ten minutes
    b_up = now - 95 * 60
    eid = str(uuid.UUID(int=r.getrandbits(128), version=4))
    request = f"blk-{_hex(r, 8)}"
    led.record_block(eid, request, facility="demo-cluster", entry=None, mep=False, scheduler="slurm",
                     uec_hash=_hex(r, 16), partition="debug", account=None, walltime_s=4 * 3600.0, session=session,
                     owner_host="demo-laptop", owner_pid=1, owner_start=None, now=b_up - 120)
    led.block_up(eid, request, "2001", at=b_up)
    refs["block"] = f"{eid}/{request}"

    def block_body(i: int, t: float) -> dict[str, Any]:
        burst = (t < now - 10 * 60) and (int((t - b_up) / 600) % 2 == 0)
        return {**node(jitter(28 if burst else 0.3, 2), jitter(30_000, 800), cpus=32, total_mb=128_000),
                "job_cpu_used": jitter(26 if burst else 0.2, 1.5) if burst else jitter(0.2, 0.15), "job_cpus": 32,
                "job_mem_mb": jitter(9_000 if burst else 2_200, 300), "job_mem_limit_mb": 125_000,
                "job_oom_kills": 0, "gpus": None, "unknown": []}
    steward("block", refs["block"], "c012", "2001", b_up, last=now - 25, body=block_body)

    # 5. a job whose steward has sent nothing for twenty minutes, though our reads succeed: unknown, nothing more
    q_start = now - 2 * 3600
    qj = job("quiet", env_cpu, "1004", partition="shared", cores=8, gpus=0, memory_gb=32.0, state="running",
             started=q_start, charged=1.4, committed=4.0, meter="none")   # not metered yet: its worst case shown

    def quiet_body(i: int, t: float) -> dict[str, Any]:
        return {**node(jitter(6.2, 0.5), jitter(70_000, 1000)), "job_cpu_used": jitter(6.0, 0.5), "job_cpus": 8,
                "job_mem_mb": jitter(12_000, 400), "job_mem_limit_mb": 32_768, "job_oom_kills": 0, "gpus": None,
                "unknown": []}
    steward("job", qj, "c021", "1004", q_start, last=now - 20 * 60, body=quiet_body)

    # 6. a healthy job: steady CPU, memory well inside its limit, its cgroup's CPU set read
    h_start = now - 5.5 * 3600
    hj = job("healthy", env_cpu, "1005", partition="shared", cores=16, gpus=0, memory_gb=64.0, state="running",
             started=h_start, charged=5.2, committed=7.0)

    def healthy_body(i: int, t: float) -> dict[str, Any]:
        wave = 0.5 + 0.4 * math.sin(i / 17.0)
        return {**node(jitter(15 * wave + 1, 0.8), jitter(150_000, 2000)), "job_cpu_used": jitter(15 * wave, 0.8),
                "job_cpus": 16, "job_mem_mb": jitter(30_000, 1500), "job_mem_limit_mb": 65_536, "job_oom_kills": 0,
                "gpus": None, "unknown": []}
    steward("job", hj, "c015", "1005", h_start, last=now - 25, body=healthy_body)
    led.close()
    return refs


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description="Write the node telemetry page with demo data (simulated samples).")
    p.add_argument("--out", default="hpc-bridge-dashboard-demo.html", help="the HTML file to write")
    p.add_argument("--serve", action="store_true", help="serve it on 127.0.0.1 instead (rebuilt at each load)")
    p.add_argument("--port", type=int, default=8765)
    args = p.parse_args(argv)
    from hpc_bridge import dashboard, telemetry
    from hpc_bridge.ledger import Ledger

    state = Path(tempfile.mkdtemp(prefix="hpcb-dashboard-demo-"))
    now = time.time()
    build(state, now)
    if args.serve:
        httpd = dashboard.serve(state, port=args.port, hours=HOURS, note=NOTE)
        print(f"demo: http://127.0.0.1:{httpd.server_address[1]}/ (Ctrl-C ends it; the ledger is in {state})")
        try:
            httpd.serve_forever()
        except KeyboardInterrupt:
            pass
        return 0
    led = Ledger.open(state)
    try:
        page = dashboard.render(telemetry.view(led, now, hours=HOURS), now, hours=HOURS, source="a demo ledger",
                                note=NOTE)
    finally:
        led.close()
    Path(args.out).write_text(page)
    print(f"demo: wrote {args.out} ({len(page) // 1024} KB)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
