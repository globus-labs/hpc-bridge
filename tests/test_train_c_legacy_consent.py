"""Train C (2026-12-17, approved by the maintainer): node-health rows written before #399 carry `why_none` `consent`,
the name before `no_exchange_consent`. `telemetry._NO_STEWARD` had no words for it, so the page showed the raw key;
it now reads as `no_exchange_consent` does. Made-up ids only."""
from __future__ import annotations

import time

from hpc_bridge import telemetry
from hpc_bridge.ledger import Ledger
from tests.test_dashboard_legible_r4 import build_r4


def test_a_row_written_before_399_reads_as_no_exchange_consent_on_the_page(tmp_path):
    now = time.time()
    build_r4(tmp_path, now)
    led = Ledger.open(tmp_path)
    try:
        for ref, why, native in (("job-0000000000e1", "consent", "7801"),
                                 ("job-0000000000e2", "no_exchange_consent", "7802")):
            led.reserve_job("env-bbbbbbbbbbb2", ref, session="s1", worst_case=6.0, nodes=1, rate=2.0, state="running",
                            native_id=native, partition="cpu", walltime_s=86400, no_requeue=1, now=now - 3600)
            led.update_job(ref, sched_state="RUNNING", meter_source="sacct", charged=1.0, committed=5.0,
                           metered_at=now - 60, live_seen_at=now - 60)
            led.add_steward_box("job", ref, mailbox=None, why_none=why, exchange=None, now=now - 3600)
        p = telemetry.timeline(led, now, minutes=180)
        old, new = (next(h for h in p["holders"] if h["ref"] == r) for r in ("job-0000000000e1", "job-0000000000e2"))
        assert old["why"] == new["why"] == f"no steward: {telemetry._NO_STEWARD['no_exchange_consent']}", old["why"]
        assert old["why"] != "no steward: consent"   # never the raw key
    finally:
        led.close()
