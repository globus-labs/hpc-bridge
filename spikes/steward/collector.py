#!/usr/bin/env python3
"""The steward spikes' collector: ONE Academy agent mailbox of ours that every steward pushes its events to.

JSON only (A1). `event(ev)` appends the event, stamped `t_recv`, to <out>/events.jsonl and folds it into a view keyed by
(facility, job or array task); `view()` returns that view, each row with its age; `stats()` returns the process's CPU
seconds and the event count (A5). Its id is written to <out>/collector.id for the stack script to put in steward.json.

  collector.py --exchange http://exchange:8700 --out /out
"""
from __future__ import annotations

import argparse
import asyncio
import json
import logging
import os
import resource
import time
from typing import Any

from academy.agent import Agent, action
from academy.exchange.cloud.client import HttpExchangeFactory
from academy.runtime import Runtime, RuntimeConfig
from academy.serialize import SerializationStrategy

JSON = SerializationStrategy.JSON


class Collector(Agent):
    def __init__(self, out: str) -> None:
        super().__init__()
        self.fh = open(os.path.join(out, "events.jsonl"), "a", buffering=1)  # noqa: SIM115
        self.rows: dict[str, dict[str, Any]] = {}
        self.n = 0

    @action
    async def event(self, ev: dict[str, Any]) -> bool:
        t = time.time()
        if not isinstance(ev, dict):
            return False
        ev = {**ev, "t_recv": t}
        self.n += 1
        self.fh.write(json.dumps(ev) + "\n")
        key = f"{ev.get('facility')}/{ev.get('rid') or ev.get('cancel_id')}"
        row = self.rows.setdefault(key, {"facility": ev.get("facility"), "job": ev.get("cancel_id"),
                                         "ledger_id": ev.get("ledger_id"), "events": 0})
        row["events"] += 1
        row.update(agent=ev.get("agent"), host=ev.get("host"), last=ev.get("kind"), last_t=t)
        if ev.get("kind") in ("started", "exit", "ending"):
            row[ev["kind"]] = {k: ev.get(k) for k in ("t_sent", "t_recv", "rc", "reason", "signal") if k in ev}
        return True

    @action
    async def view(self) -> dict[str, Any]:
        now = time.time()
        return {k: {**r, "age_s": round(now - r["last_t"], 1)} for k, r in sorted(self.rows.items())}

    @action
    async def stats(self) -> dict[str, Any]:
        ru = resource.getrusage(resource.RUSAGE_SELF)
        return {"cpu_s": ru.ru_utime + ru.ru_stime, "maxrss_kb": ru.ru_maxrss, "events": self.n, "t": time.time()}


async def amain(args: argparse.Namespace) -> None:
    factory = HttpExchangeFactory(args.exchange, retries=3)
    uc = await factory.create_user_client(start_listener=False)
    try:
        reg = await uc.register_agent(Collector, name="hpcb-collector")
    finally:
        await uc.close()
    tmp = os.path.join(args.out, "collector.id.tmp")
    with open(tmp, "w") as fh:
        fh.write(str(reg.agent_id.uid))
    os.replace(tmp, os.path.join(args.out, "collector.id"))
    rt = Runtime(Collector(args.out), exchange_factory=factory, registration=reg,
                 config=RuntimeConfig(allowed_deserializers={JSON}, default_serializer=JSON))
    await rt.run_until_complete()


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--exchange", required=True)
    ap.add_argument("--out", required=True)
    args = ap.parse_args()
    logging.basicConfig(level=logging.WARNING)
    logging.getLogger("academy.exchange.cloud.client").setLevel(logging.CRITICAL)   # see steward.py
    asyncio.run(amain(args))


if __name__ == "__main__":
    main()
