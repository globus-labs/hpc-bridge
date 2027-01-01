"""What Python runs first in the local daemon of a run with a sign-in stand-in (operators/local_daemon.py puts this folder
on PYTHONPATH). hpc-bridge starts its daemon itself (`python -P -m hpc_bridge.daemon <directory>`), as for any user, so
nobody can hand it the stand-in (world/signin_standin.py): this does, right before its event loop runs. Every other
process goes on untouched."""
import os
import sys

if os.environ.get("HPCB_SIGNIN_KEY") and "hpc_bridge.daemon" in sys.orig_argv:
    import asyncio
    from collections.abc import Coroutine
    from typing import Any

    _run = asyncio.run

    def run(main: Coroutine[Any, Any, Any], **kw: Any) -> Any:
        async def with_the_user() -> Any:
            from agentic.harness.world import signin_standin

            signin_standin._install()
            return await main

        return _run(with_the_user(), **kw)

    asyncio.run = run
