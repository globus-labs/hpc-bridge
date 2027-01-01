"""What Python runs first in every process that agentic/harness/stress starts with this folder on PYTHONPATH.

The local daemon is started by hpc-bridge itself (`python -P -m hpc_bridge.daemon <directory>`), as for any user, so
nobody can hand it the stress run's stand-ins. This gives them to it, right before its event loop runs. Every other
process here (a shim, a node program) goes on untouched, and pays for one look at its command line."""
import os
import sys

if os.environ.get("HPCB_STRESS_WORLD") and "hpc_bridge.daemon" in sys.orig_argv:
    import asyncio
    from collections.abc import Coroutine
    from typing import Any

    _run = asyncio.run

    def run(main: Coroutine[Any, Any, Any], **kw: Any) -> Any:
        async def in_the_world() -> Any:
            from agentic.harness.stress import standin

            standin.install()
            return await main

        return _run(in_the_world(), **kw)

    asyncio.run = run
