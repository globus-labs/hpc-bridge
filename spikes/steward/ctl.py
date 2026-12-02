#!/usr/bin/env python3
"""One-shot control client for the steward spikes (a user mailbox of ours, opened and closed per call). JSON out.

  ctl.py --exchange URL status AID [--n 10] [--timeout 10]   # status() round trips, ms
  ctl.py --exchange URL end AID                               # end(): when it answered
  ctl.py --exchange URL checkpoint AID [--sig USR1]
  ctl.py --exchange URL mbox AID [AID ...]                    # the exchange's own view: status + heartbeat age
  ctl.py --exchange URL terminate AID [AID ...]               # close (orphan) mailboxes
  ctl.py --exchange URL discover                              # every live hpcb_steward.Steward, and how long it took
  ctl.py --exchange URL view | stats                          # the collector's (id from --collector-id-file)
  ctl.py --exchange URL pull --ids-file FILE [--concurrency 0] [--timeout 10]   # status() to many, concurrently (A5)
  ctl.py --exchange URL hb|terminate --ids-file FILE [--concurrency 0]   # the exchange's heartbeat read / close, many
"""
from __future__ import annotations

import argparse
import asyncio
import json
import logging
import resource
import statistics
import sys
import time
import uuid
from typing import Any

from academy.exchange.cloud.client import HttpExchangeFactory
from academy.handle import Handle
from academy.identifier import AgentId
from academy.serialize import SerializationStrategy

JSON = SerializationStrategy.JSON


def aid(s: str) -> AgentId[Any]:
    return AgentId(uid=uuid.UUID(s))


def cpu() -> float:
    ru = resource.getrusage(resource.RUSAGE_SELF)
    return ru.ru_utime + ru.ru_stime


def pct(xs: list[float], p: float) -> float | None:
    if not xs:
        return None
    xs = sorted(xs)
    return round(xs[min(len(xs) - 1, round(p / 100 * (len(xs) - 1)))], 2)


async def call(h: Handle[Any], name: str, timeout: float, *a: Any, **kw: Any) -> tuple[float, Any]:
    t = time.perf_counter()
    try:
        r = await asyncio.wait_for(h.action(name, *a, **kw), timeout)
    except Exception as exc:  # noqa: BLE001
        r = {"error": repr(exc)[:300]}
    return (time.perf_counter() - t) * 1000, r


async def amain(a: argparse.Namespace) -> Any:
    factory = HttpExchangeFactory(a.exchange, retries=1)
    t_open = time.perf_counter()
    async with await factory.create_user_client(name="ctl") as uc:
        open_ms = (time.perf_counter() - t_open) * 1000
        if a.cmd in ("view", "stats"):
            with open(a.collector_id_file) as fh:
                h = Handle(aid(fh.read().strip()), request_serializer=JSON)
            ms, r = await call(h, a.cmd, a.timeout)
            return {"ms": round(ms, 1), a.cmd: r}
        if a.cmd == "status":
            h = Handle(aid(a.ids[0]), request_serializer=JSON)
            rtts, last = [], None
            for _ in range(a.n):
                ms, last = await call(h, "status", a.timeout)
                rtts.append(round(ms, 2))
            return {"client_open_ms": round(open_ms, 1), "rtt_ms": rtts, "first_ms": rtts[0],
                    "median_rest_ms": statistics.median(rtts[1:]) if len(rtts) > 1 else None, "last": last}
        if a.cmd == "end":
            h = Handle(aid(a.ids[0]), request_serializer=JSON)
            t_call = time.time()
            ms, r = await call(h, "end", a.timeout)
            return {"t_call": t_call, "t_answer": t_call + ms / 1000, "ms": round(ms, 1), "result": r}
        if a.cmd == "checkpoint":
            h = Handle(aid(a.ids[0]), request_serializer=JSON)
            ms, r = await call(h, "checkpoint", a.timeout, a.sig)
            return {"ms": round(ms, 1), "result": r}
        if a.cmd == "mbox":
            out = {}
            for s in a.ids:
                st = await uc.status(aid(s))
                try:
                    age = await uc.heartbeat_status(aid(s))
                except Exception as exc:  # noqa: BLE001
                    age = repr(exc)[:80]
                out[s] = {"status": st.value if hasattr(st, "value") else str(st), "hb_age_s": age}
            return out
        if a.cmd in ("hb", "terminate") and a.ids_file:   # A5: the exchange's own heartbeat read / orphan sweep
            with open(a.ids_file) as fh:
                ids = [ln.strip() for ln in fh if ln.strip()]
            sem = asyncio.Semaphore(a.concurrency or len(ids))

            async def one_hb(s: str) -> Any:
                async with sem:
                    try:
                        if a.cmd == "hb":
                            return await asyncio.wait_for(uc.heartbeat_status(aid(s)), a.timeout)
                        await asyncio.wait_for(uc.terminate(aid(s)), a.timeout)
                        return "ok"
                    except Exception as exc:  # noqa: BLE001
                        return repr(exc)[:60]

            r0, t = cpu(), time.perf_counter()
            res = await asyncio.gather(*(one_hb(s) for s in ids))
            wall = (time.perf_counter() - t) * 1000
            ages = [x for x in res if isinstance(x, float)]
            return {"n": len(ids), "sweep_ms": round(wall, 1), "client_cpu_s": round(cpu() - r0, 3),
                    "ok": len(ages) if a.cmd == "hb" else res.count("ok"),
                    "stale_over_90s": sum(1 for x in ages if x > 90),
                    "max_age_s": round(max(ages), 1) if ages else None,
                    "errors": sorted({x for x in res if isinstance(x, str) and x != "ok"})[:5]}
        if a.cmd == "terminate":
            out = {}
            for s in a.ids:
                before = (await uc.status(aid(s))).value
                t = time.perf_counter()
                await uc.terminate(aid(s))
                out[s] = {"before": before, "after": (await uc.status(aid(s))).value,
                          "ms": round((time.perf_counter() - t) * 1000, 1)}
            return out
        if a.cmd == "discover":
            t = time.perf_counter()
            found = await uc.discover("hpcb_steward.Steward")
            return {"n": len(found), "ms": round((time.perf_counter() - t) * 1000, 1)}
        if a.cmd == "pull":
            with open(a.ids_file) as fh:
                ids = [ln.strip() for ln in fh if ln.strip()]
            sem = asyncio.Semaphore(a.concurrency or len(ids))
            handles = [Handle(aid(s), request_serializer=JSON) for s in ids]

            async def one(h: Handle[Any]) -> tuple[float, Any]:
                async with sem:
                    return await call(h, "status", a.timeout)

            r0, t = cpu(), time.perf_counter()
            res = await asyncio.gather(*(one(h) for h in handles))
            wall = (time.perf_counter() - t) * 1000
            ccpu = cpu() - r0
            ok = [ms for ms, r in res if isinstance(r, dict) and "error" not in r]
            return {"n": len(ids), "ok": len(ok), "failed": len(ids) - len(ok), "sweep_ms": round(wall, 1),
                    "client_cpu_s": round(ccpu, 3),
                    "p50_ms": pct(ok, 50), "p99_ms": pct(ok, 99), "max_ms": pct(ok, 100),
                    "errors": sorted({r["error"][:80] for _, r in res if isinstance(r, dict) and "error" in r})[:5]}
    raise SystemExit(f"unknown command {a.cmd}")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--exchange", default="http://exchange:8700")
    ap.add_argument("--collector-id-file", default="/out/collector.id")
    ap.add_argument("cmd")
    ap.add_argument("ids", nargs="*")
    ap.add_argument("--n", type=int, default=10)
    ap.add_argument("--timeout", type=float, default=10)
    ap.add_argument("--sig", default="USR1")
    ap.add_argument("--ids-file", default="")
    ap.add_argument("--concurrency", type=int, default=0)
    a = ap.parse_args()
    logging.getLogger("academy.exchange.cloud.client").setLevel(logging.CRITICAL)   # see steward.py
    json.dump(asyncio.run(amain(a)), sys.stdout, default=str)
    sys.stdout.write("\n")


if __name__ == "__main__":
    main()
