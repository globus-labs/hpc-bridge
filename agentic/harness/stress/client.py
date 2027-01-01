"""An MCP client over a real hpc-bridge shim, as an agent's host starts one, that times each of its calls."""
from __future__ import annotations

import asyncio
import contextlib
import json
import subprocess
import sys
import time
from dataclasses import dataclass
from typing import Any, NamedTuple

from agentic.harness.stress.world import SHIM, World

ANSWER_S = 60.0   # the longest a call may take before it counts as one that never came back


class Gone(Exception):
    """The shim ended, or its answer never came."""


class Timed(NamedTuple):
    role: str        # coordinator | swarm_lead | worker
    tool: str        # …and the detail it was asked for, where it was
    ms: float
    at: float        # when it was answered (time.time)


@dataclass(frozen=True)
class Answer:
    """What a tool said: its structured answer, or the error it or the gate before it ended with (`error`)."""

    said: dict[str, Any]
    error: str

    def __getitem__(self, key: str) -> Any:
        return self.said.get(key)


class Client:
    """One agent's connection. `role` is what its calls are counted under in `times`, which its run gave it. Calls may
    overlap: the coordinator makes many at once."""

    def __init__(self, role: str, process: asyncio.subprocess.Process, times: list[Timed]) -> None:
        self.role = role
        self._p = process
        self._times = times
        self._n = 0
        self._waiting: dict[int, asyncio.Future[dict[str, Any]]] = {}
        self._reading = asyncio.create_task(self._read())

    @classmethod
    async def start(cls, w: World, role: str, times: list[Timed], **own: str) -> Client:
        """Through a shim of its own with these settings (`own`: a token, …), up to the end of MCP's handshake."""
        p = await asyncio.create_subprocess_exec(
            sys.executable, "-c", SHIM, env=w.client_env(**own), limit=2**24, stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE, stderr=subprocess.DEVNULL)
        me = cls(role, p, times)
        try:
            await me._ask("initialize", {"protocolVersion": "2025-06-18", "capabilities": {},
                                         "clientInfo": {"name": "stress", "version": "1"}})
        except BaseException:
            await me.leave()
            raise
        me._tell({"method": "notifications/initialized"})
        return me

    async def call(self, tool: str, meta: dict[str, str] | None = None, *, timed: bool = True, **arguments: Any
                   ) -> Answer:
        """What `tool` answered. `timed` False keeps a call that waits on purpose out of the latencies."""
        began = time.perf_counter()
        got = await self._ask("tools/call", {"name": tool, "arguments": arguments, **({"_meta": meta} if meta else {})})
        if timed:
            what = f"{tool} {arguments['detail']}" if "detail" in arguments else tool
            self._times.append(Timed(self.role, what, (time.perf_counter() - began) * 1000, time.time()))
        if "error" in got:
            return Answer({}, str(got["error"].get("message")))
        result = got["result"]
        if result.get("isError"):
            return Answer({}, str(result["content"][0]["text"]))
        return Answer(result["structuredContent"], "")

    async def tools(self) -> set[str]:
        return {str(t["name"]) for t in (await self._ask("tools/list", {}))["result"]["tools"]}

    @property
    def alive(self) -> bool:
        return self._p.returncode is None and not self._reading.done()

    async def leave(self) -> None:
        """The host closes its end; the shim ends by itself, or is made to."""
        assert self._p.stdin is not None
        self._p.stdin.close()
        try:
            await asyncio.wait_for(self._p.wait(), 10)
        except TimeoutError:
            self._p.kill()
            await self._p.wait()
        await self._reading

    # ---- the wire ----------------------------------------------------------------------------------------------------

    def _tell(self, message: dict[str, Any]) -> None:
        assert self._p.stdin is not None
        self._p.stdin.write(json.dumps({"jsonrpc": "2.0", **message}).encode() + b"\n")

    async def _ask(self, method: str, params: dict[str, Any]) -> dict[str, Any]:
        if self._reading.done():
            raise Gone(f"{self.role}: the shim is gone")
        self._n += 1
        n = self._n
        answer: asyncio.Future[dict[str, Any]] = asyncio.get_running_loop().create_future()
        self._waiting[n] = answer
        try:
            self._tell({"id": n, "method": method, "params": params})
            return await asyncio.wait_for(answer, ANSWER_S)
        except (TimeoutError, OSError) as exc:
            raise Gone(f"{self.role}: no answer to {params.get('name', method)}: {type(exc).__name__}") from exc
        finally:
            del self._waiting[n]

    async def _read(self) -> None:
        assert self._p.stdout is not None
        with contextlib.suppress(OSError):
            while (line := await self._p.stdout.readline()).endswith(b"\n"):   # (one cut off by a killed daemon is none)
                said = json.loads(line)
                if (answer := self._waiting.get(said.get("id"))) is not None and not answer.done():
                    answer.set_result(said)
        for answer in self._waiting.values():
            if not answer.done():
                answer.set_exception(Gone(f"{self.role}: the shim ended"))
