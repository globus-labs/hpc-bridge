"""A live-runner worker process with hpc-bridge faked, for tests/test_live_runner.py's real-process tests: the facility
endpoints are answered here, every call recorded as one JSON line in the file HPCB_FAKE_LOG names, and then the real
worker runs (`live.workers.main`). Nothing here reaches a facility or Globus: any other hpc-bridge entry point the
worker reached would raise.

HPCB_FAKE_MODE:
- `meet:N`: a connect waits (20 s at most) until N facilities' connects have begun, so workers running at once are
  seen to overlap;
- `hang`: a connect waits until it is cancelled (a Ctrl-C passed on to the worker);
- `crash:<facility>`: that facility's worker ends at once, handing back nothing;
- `sigint-at-start:<facility>`: that worker is sent a Ctrl-C before anything else it does (before its handler is in
  place, as a Ctrl-C passed on the instant it started would be);
- `sigint-after-sweep`: each worker is sent a Ctrl-C once its sweep has ended, before its result is written.
"""
from __future__ import annotations

import asyncio
import json
import os
import pickle
import signal
import sys
import time
from pathlib import Path

_MODE = os.environ.get("HPCB_FAKE_MODE", "")
if _MODE.startswith("sigint-at-start:") and pickle.loads(Path(sys.argv[1]).read_bytes()).facility == \
        _MODE.split(":", 1)[1]:
    os.kill(os.getpid(), signal.SIGINT)   # blocked since the worker started (workers.Process): it waits for main


def _log(**kw) -> None:
    with open(os.environ["HPCB_FAKE_LOG"], "a", encoding="utf-8") as fh:
        fh.write(json.dumps({**kw, "pid": os.getpid(), "t": time.time()}) + "\n")


def _begun() -> int:
    lines = Path(os.environ["HPCB_FAKE_LOG"]).read_text(encoding="utf-8").splitlines()
    return sum(json.loads(ln)["call"] == "connect" for ln in lines)


async def connect(app, facility, ssh_host=None, details=None, route=None):
    from globus_compute_sdk.sdk.auth.token_storage import _get_storage_filepath

    from hpc_bridge.models import ConnectFacilityResult

    app._fake_facility = facility
    _log(call="connect", facility=facility, state=os.environ.get("HPC_BRIDGE_STATE_DIR"),
         tokens=_get_storage_filepath(), session=os.getsid(0), stdin_tty=os.isatty(0))
    mode = os.environ.get("HPCB_FAKE_MODE", "")
    if mode.startswith("meet:"):
        deadline = time.time() + 20
        while _begun() < int(mode.split(":", 1)[1]) and time.time() < deadline:
            await asyncio.sleep(0.05)
    elif mode == "hang":
        await asyncio.sleep(30)
    await asyncio.sleep(0.3)
    _log(call="connected", facility=facility)
    return ConnectFacilityResult(phase="needs_account", facility=facility, notice="attached")


async def teardown(app, *a, **kw):
    from hpc_bridge.models import EndpointStatus

    _log(call="teardown", facility=getattr(app, "_fake_facility", None))
    return EndpointStatus(status="down", block_state="cold", notice="detached")


async def refused(*a, **kw):
    raise AssertionError("the fake worker reached an hpc-bridge entry point it does not answer")


def main() -> None:
    from hpc_bridge import server

    server._connect_facility = connect
    server._teardown_endpoint = teardown
    for name in ("_run_shell", "_ensure_endpoint_up", "_stop_endpoint", "_run_batch", "_submit_job",
                 "_open_campaign", "_export_handoff"):
        setattr(server, name, refused)
    mode = os.environ.get("HPCB_FAKE_MODE", "")
    if mode.startswith("crash:"):
        job = pickle.loads(Path(sys.argv[1]).read_bytes())
        if job.facility == mode.split(":", 1)[1]:
            print("this worker ends here, handing back nothing")
            sys.stdout.flush()
            os._exit(3)
    if mode == "sigint-after-sweep":
        from live import run

        real_sweep = run.sweep

        async def sweep_then_ctrl_c(*a, **kw):
            await real_sweep(*a, **kw)
            os.kill(os.getpid(), signal.SIGINT)   # lands once the sweep has ended: its results must still come back
            time.sleep(0.2)

        run.sweep = sweep_then_ctrl_c
    from live import workers

    code = workers.main(sys.argv[1:])
    sys.stdout.flush()
    os._exit(code)


if __name__ == "__main__":
    main()
