"""The node telemetry page with demo data: no facility, no exchange, no steward runs (vault
`Planned/Node telemetry.md`).

It builds a throwaway hpc-bridge ledger with made-up records and samples SIMULATED the way the stewards' telemetry role
sends them (one a minute), read through hpc-bridge's own code (`telemetry.clean_sample`, `Ledger.add_samples`), then
writes the page with `hpc-bridge dashboard`'s renderer. The page says its samples are simulated. `build_fleet` (the
page's demo): ~600 nodes in 30 holders over three hours, with the design mockup's scripted problems — a GPU job array
whose last 20 tasks stall, memory creeping toward its limit, two OOM kills, a silent block, one silent node, an idle
CPU job, a GPU part unknown for 20 minutes, gaps. `build` (the tests' small one): six hand-made scenarios.

    uv run --offline python scripts/dashboard_demo.py [--out FILE] [--serve [--port N]]

Every name in it is made up (nodes c1001, g0401…; scheduler jobs 482113…; facilities fakehpc, fakegpu, fakelab).
"""
from __future__ import annotations

import argparse
import json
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
                     owner_host="demo-laptop", owner_pid=1, owner_start=None, nodes=1, now=b_up - 120)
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


# ---- the fleet: ~600 nodes in 30 holders, three hours of samples (the design mockup's scripted problems) ----------
# Ported from the timeline-wall mockup's simulation (direction C). Every name is made up; the samples are SIMULATED
# and go through hpc-bridge's own code (telemetry.clean_sample, Ledger.add_samples) into a throwaway ledger, beside
# made-up records (envelopes, jobs — an array's tasks each on a node of its own —, campaigns and their pool blocks,
# session blocks) and their stewards' `started` and `heartbeat` events (Ledger.hear).
MINUTES = 180
FAC = {"fakehpc": ("c", 1001, 128, 256, 0), "fakegpu": ("g", 401, 64, 512, 80), "fakelab": ("l", 101, 64, 256, 48)}
# id, kind, facility, partition, nodes, GPUs a node, profile, minutes since it began, scripted problem
SPECS = [
    ("s17", "job", "fakegpu", "gpu", 64, 4, "train", 290, "stall20"),
    ("md07", "campaign", "fakehpc", "cpu", 128, 0, "mpi", 420, "onesilent"),
    ("s21", "job", "fakegpu", "gpu", 96, 4, "infer", 200, None),
    ("cl12", "campaign", "fakehpc", "cpu", 80, 0, "mpi", 600, "gap9"),
    ("113", "job", "fakegpu", "gpu", 32, 4, "train", 380, "deepdips"),
    ("190", "job", "fakehpc", "bigmem", 24, 0, "mpi", 260, "memcreep"),
    ("a3", "block", "fakehpc", "cpu", 16, 0, "mpi", 340, "silent15"),
    ("201", "job", "fakegpu", "gpu", 16, 4, "train", 150, "oom7"),
    ("244", "job", "fakelab", "cpu", 8, 0, "mpi", 240, "cpuidle52"),
    ("ft03", "campaign", "fakegpu", "gpu", 32, 4, "infer", 500, "gpuunknown"),
    ("260", "job", "fakehpc", "cpu", 12, 0, "mpi", 210, "oom38"),
    ("301", "job", "fakegpu", "gpu", 8, 4, "train", 100, None),
    ("b9", "block", "fakelab", "cpu", 8, 0, "mpi", 700, None),
    ("288", "job", "fakehpc", "cpu", 20, 0, "mpi", 130, None),
    ("275", "job", "fakegpu", "gpu", 16, 4, "infer", 170, None),
    ("310", "job", "fakegpu", "gpu", 2, 4, "train", 95, "gpuidle18"),
    ("322", "job", "fakelab", "gpu", 1, 8, "train", 60, None),
    ("330", "job", "fakehpc", "cpu", 4, 0, "mpi", 25, None),
    ("331", "job", "fakehpc", "cpu", 2, 0, "serial", 300, None),
    ("c2", "block", "fakelab", "cpu", 2, 0, "serial", 480, None),
    ("335", "job", "fakegpu", "gpu", 1, 4, "infer", 45, None),
    ("338", "job", "fakehpc", "cpu", 3, 0, "mpi", 160, None),
    ("340", "job", "fakelab", "cpu", 4, 0, "mpi", 220, None),
    ("342", "job", "fakegpu", "gpu", 4, 4, "train", 330, None),
    ("347", "job", "fakehpc", "debug", 1, 0, "serial", 75, None),
    ("351", "job", "fakelab", "gpu", 2, 8, "infer", 140, None),
    ("c5", "block", "fakehpc", "cpu", 4, 0, "mpi", 260, None),
    ("355", "job", "fakegpu", "gpu", 2, 4, "infer", 190, None),
    ("358", "job", "fakehpc", "cpu", 2, 0, "serial", 110, None),
    ("360", "job", "fakelab", "debug", 1, 0, "serial", 35, None),
]


def _node_samples(r: random.Random, prof: str, scen: str | None, i: int, g: int, ncpu: int, mem_mb: float,
                  gpu_mb: float, t0: int, hp: dict[str, float]) -> list[dict[str, Any] | None]:
    """One node's samples, a minute apart, over MINUTES (None: no sample that minute), shaped as the steward sends
    them. The scripted problems are the mockup's."""
    T = MINUTES
    limit = mem_mb - 8192
    g_base = [(89 + r.random() * 8) if prof == "train" else (r.random() - 0.5) * 12 for _ in range(g)]
    gm_base = [(72 + r.random() * 16) if prof == "train" else (48 + r.random() * 14) for _ in range(g)]
    c_base = {"train": 18 + r.random() * 14, "infer": 0.0, "mpi": 89 + r.random() * 8}.get(prof, 30 + r.random() * 30)
    m_base = {"train": 55 + r.random() * 17, "infer": 38 + r.random() * 17, "mpi": 45 + r.random() * 25}.get(
        prof, 15 + r.random() * 20)
    inf_base, mem_final, drift = 45 + r.random() * 30, 84 + r.random() * 12, (r.random() - 0.5) * 6
    phase = r.randrange(int(hp["period"]))
    out: list[dict[str, Any] | None] = [None] * T
    load, kills = c_base / 100 * ncpu, 0
    for t in range(t0, T):
        gm_scale, missing, gunk = 1.0, False, False
        gu: list[float] = []
        if prof == "train":
            ck = ((t + phase) % hp["period"]) < hp["dip"]
            c = 45 + r.random() * 15 if ck else c_base + (r.random() - 0.5) * 6
            m = m_base + math.sin(t / 23 + i) * 1.5 + (r.random() - 0.5) * 1.2
            gu = [((2 + r.random() * 6) if scen == "deepdips" else (18 + r.random() * 15)) if ck
                  else b + (r.random() - 0.5) * 7 for b in g_base]
        elif prof == "infer":
            lvl = inf_base + 16 * math.sin(2 * math.pi * (t + hp["iphase"] + i * 0.7) / hp["iper"])
            c, m = 8 + lvl * 0.18 + (r.random() - 0.5) * 4, m_base + (r.random() - 0.5) * 1.5
            gu = [lvl + b + (r.random() - 0.5) * 10 for b in g_base]
        elif prof == "mpi":
            io = ((t + hp["iophase"]) % hp["ioper"]) < 3
            c = 32 + r.random() * 14 if io else c_base + (r.random() - 0.5) * 4
            m = m_base + drift * (t / T) + (r.random() - 0.5) * 1.4
        else:
            c, m = c_base + (r.random() - 0.5) * 10, m_base + (r.random() - 0.5)
        if scen == "stall20" and i >= 44 and t >= 139:
            c, gu = 1 + r.random() * 2.5, [r.random() * 2.2 for _ in gu]
        if scen == "memcreep":
            m = 64 + (mem_final - 64) * (t - t0) / max(1, T - 1 - t0) + (r.random() - 0.5) * 1.2
        if scen == "silent15" and t >= 165:
            missing = True
        if scen == "oom7" and i == 5:
            if 150 <= t < 173:
                m = 70 + (t - 150) / 22 * 29.5
            if t == 173:
                kills += 1
            if t >= 173:
                m, gu, c, gm_scale = 31 + r.random() * 3, [r.random() * 2 for _ in gu], 2 + r.random() * 3, 0.03
        if scen == "oom38" and i == 3:
            if 136 <= t < 142:
                m = 75 + (t - 136) * 4.6
            if t == 142:
                kills += 1
            if t >= 142:
                m = 40 + r.random() * 2
        if scen == "cpuidle52" and t >= 127:
            c = 0.5 + r.random() * 2.2
        if scen == "gpuunknown" and i == 7 and 150 <= t < 170:
            gunk = True
        if scen == "gap9" and 10 <= i < 16 and 100 <= t < 109:
            missing = True
        if scen == "onesilent" and i == 77 and t >= 176:
            missing = True
        if scen == "gpuidle18" and t >= 161:
            gu, c = [r.random() * 3 for _ in gu], 1.5 + r.random() * 2
        if missing or (t > t0 and t < T - 4 and r.random() < 0.0016):   # a dropped sample: a gap, never a value
            continue
        c, m = min(max(c, 0.0), 100.0), min(max(m, 0.0), 100.0)
        load = load * 0.75 + (c / 100 * ncpu * (0.96 + r.random() * 0.08)) * 0.25
        node_mem = (m / 100 * limit + 6144)
        out[t] = {"period_s": 60.0, "node_cpu_pct": min(100.0, c * 0.97 + 1.5 + r.random() * 1.5),
                  "load1": round(load, 2), "ncpu": ncpu, "mem_total_mb": mem_mb, "mem_used_mb": round(node_mem),
                  "job_cpu_used": round(c / 100 * ncpu, 2), "job_cpus": ncpu, "job_mem_mb": round(m / 100 * limit),
                  "job_mem_limit_mb": limit, "job_oom_kills": kills,
                  "gpus": None if not g or gunk else [
                      {"util": round(min(max(x, 0.0), 100.0), 1),
                       "mem": round(min(max(gm_base[k] + (r.random() - 0.5) * 2, 0.0), 100.0) * gm_scale / 100
                                    * gpu_mb),
                       "total": gpu_mb} for k, x in enumerate(gu)],
                  "unknown": ["gpu"] if gunk else []}
    return out


def build_fleet(state_dir: Path, now: float, *, seed: int = 20261216) -> dict[str, str]:
    """The demo fleet's ledger in `state_dir`, as of `now`: SPECS' 30 holders and their ~600 nodes, three hours of
    simulated samples each. Returns each holder's spec id → its record ref."""
    from hpc_bridge import telemetry
    from hpc_bridge.ledger import Ledger, Owner

    r = random.Random(seed)
    led = Ledger.open(state_dir)
    owner = Owner.here()
    session = "s" + _hex(r, 15)
    T = MINUTES
    start = math.floor(now / 60.0) * 60.0 - 60.0 - (T - 1) * 60.0   # minute 0 (telemetry.timeline's)
    envs: dict[tuple[str, str], str] = {}

    def envelope(fac: str, unit: str) -> str:
        if (fac, unit) not in envs:
            envs[(fac, unit)] = eid = f"env-{_hex(r)}"
            led.add_envelope(eid, facility=fac, account=None, unit=unit, cap=1e6, deadline=now + 86400,
                             approved_by=session, owner=owner, now=now - 12 * 3600)
        return envs[(fac, unit)]

    counters = {k: v[1] for k, v in FAC.items()}
    refs: dict[str, str] = {}
    for sid, kind, fac, part, n, g, prof, began_min, scen in SPECS:
        prefix, _first, ncpu, mem_gb, gpu_gb = FAC[fac]
        mem_mb = (1024 if part == "bigmem" else mem_gb) * 1024.0
        unit = "GPU-hours" if g and kind != "block" else "node-hours"
        per_node = float(g) if unit == "GPU-hours" else 1.0
        began = now - began_min * 60.0
        native = str(482000 + int(sid)) if sid.isdigit() else str(490000 + r.randrange(9000))
        if kind == "job":
            ref = f"job-{_hex(r)}"
            hours = began_min / 60.0
            led.reserve_job(envelope(fac, unit), ref, session=session, worst_case=n * per_node * 8, nodes=1,
                            tasks=n, array_spec=f"0-{n - 1}" if n > 1 else None, partition=part, state="running",
                            native_id=native, now=began - 60, cores=ncpu, gpus=g, walltime_s=8 * 3600.0,
                            rate=per_node, scheduler="slurm")   # a job's rate is per task (jobs.Spec.rate)
            led.update_job(ref, sched_state="RUNNING", meter_source="sacct", charged=round(n * per_node * hours, 2),
                           committed=round(n * per_node * max(0.0, 8 - hours), 2), metered_at=now - 90,
                           array_counts=json.dumps({"RUNNING": n}) if n > 1 else "{}")
        elif kind == "campaign":
            ref = f"cmp-{_hex(r)}"
            job = f"job-{_hex(r)}"
            led.reserve_job(envelope(fac, unit), job, session=session, worst_case=n * per_node * 10, nodes=n,
                            source="campaign", state="running", now=began - 60, partition=part, blocks=n,
                            scheduler="slurm")
            led.add_campaign(ref, facility=fac, endpoint_id=str(uuid.UUID(int=r.getrandbits(128), version=4)),
                             scheduler="slurm", session=session, owner=owner, uec={}, uec_hash=_hex(r, 16), pool={},
                             terms={}, task_walltime_s=600.0, walltime_s=8 * 3600.0, max_blocks=n, nodes=1,
                             workers_per_node=None, drain_period_s=60.0, max_idletime_s=120.0,
                             deadline=now + 6 * 3600, at_deadline="drain", envelope_id=envelope(fac, unit),
                             job_id=job, block_request=1, now=began - 60)
        else:
            eid = str(uuid.UUID(int=r.getrandbits(128), version=4))
            request = f"blk-{sid}{_hex(r, 4)}"
            led.record_block(eid, request, facility=fac, entry=None, mep=False, scheduler="slurm",
                             uec_hash=_hex(r, 16), partition=part, account=None, walltime_s=12 * 3600.0,
                             session=session, owner_host="demo-laptop", owner_pid=1, owner_start=None,
                             nodes=n, now=began - 120)
            led.block_up(eid, request, native, at=began)
            ref = f"{eid}/{request}"
        refs[sid] = ref
        led.add_steward_box(kind, ref, mailbox=str(uuid.uuid4()), why_none=None,
                            exchange="https://exchange.example.invalid/v1", now=began - 30)
        hr = random.Random(f"{seed}/{sid}")
        hp = {"period": 18 + hr.randrange(10), "dip": 1 + hr.randrange(2), "ioper": 35 + hr.randrange(15),
              "iper": 40 + hr.random() * 30, "iphase": hr.random() * 100}
        hp["iophase"] = hr.randrange(int(hp["ioper"]))
        counters[fac] += hr.randrange(18)
        t0 = max(0, T - began_min)
        for i in range(n):
            host = f"{prefix}{counters[fac]:04d}"
            counters[fac] += 1
            nr = random.Random(f"{seed}/{sid}/{i}")
            agent = str(uuid.UUID(int=nr.getrandbits(128), version=4))
            task_native = f"{native}_{i}" if kind == "job" and n > 1 else native if kind != "campaign" else str(
                491000 + nr.randrange(9000))
            ident = {"v": 1, "agent": agent, "record": ref, "scheduler": "slurm",
                     "job": task_native.split("_")[0], "task": str(i) if "_" in task_native else None, "host": host}
            seq = 1
            led.hear(kind, ref, {**ident, "kind": "started", "seq": seq, "t": max(began, start - 3600)},
                     max(began, start - 3600) + 2)
            rows, last = [], None
            for t, body in enumerate(_node_samples(nr, prof, scen, i, g, ncpu, mem_mb, gpu_gb * 1024.0, t0, hp)):
                if body is None:
                    continue
                seq += 1
                at = start + t * 60.0 + 20.0
                got = telemetry.clean_sample({**ident, "kind": "sample", "seq": seq, "t": at - 2.0, **body})
                assert got is not None
                rows.append((got, at))
                last = at
            led.add_samples(kind, ref, rows)
            if last is not None:
                led.hear(kind, ref, {**ident, "kind": "heartbeat", "seq": seq + 1, "t": last - 1}, last)
        led.read_result(kind, ref, ok=True, now=now - 5)
    led.close()
    return refs


def write_page(state: Path, out: Path, now: float, *, hours: float = MINUTES / 60) -> int:
    """The page for the demo ledger in `state`, written to `out` (the home directory never shown). Its size."""
    from hpc_bridge import dashboard, telemetry
    from hpc_bridge.ledger import Ledger

    led = Ledger.open(state)
    try:
        page = dashboard.render(telemetry.timeline(led, now, minutes=round(hours * 60)), source="a demo ledger",
                                note=NOTE)
    finally:
        led.close()
    out.write_text(page)
    return len(page)


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description="Write the node telemetry page with demo data: ~600 simulated nodes in 30 "
                                            "holders, three hours of samples, through hpc-bridge's own code.")
    p.add_argument("--out", default="hpc-bridge-dashboard-demo.html", help="the HTML file to write")
    p.add_argument("--serve", action="store_true", help="serve it on 127.0.0.1 instead (rebuilt at each load)")
    p.add_argument("--port", type=int, default=8765)
    args = p.parse_args(argv)
    from hpc_bridge import dashboard

    state = Path(tempfile.mkdtemp(prefix="hpcb-dashboard-demo-"))
    now = time.time()
    t0 = time.monotonic()
    build_fleet(state, now)
    built = time.monotonic() - t0
    if args.serve:
        httpd = dashboard.serve(state, port=args.port, hours=MINUTES / 60, note=NOTE)
        print(f"demo: http://127.0.0.1:{httpd.server_address[1]}/ (Ctrl-C ends it; the ledger is in {state})")
        try:
            httpd.serve_forever()
        except KeyboardInterrupt:
            pass
        return 0
    size = write_page(state, Path(args.out), now)
    print(f"demo: wrote {args.out} ({size // 1024} KB; the ledger built in {built:.1f} s, the page in "
          f"{time.monotonic() - t0 - built:.1f} s)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
