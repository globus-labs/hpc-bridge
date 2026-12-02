#!/usr/bin/env python3
"""probe: a fake MCP server that records how Antigravity runs it. Spike only; see ../../RUNBOOK.md.

    probe.py               stdio (what the plugin's mcp_config.json launches)
    probe.py --http [PORT] Streamable HTTP on 127.0.0.1 (default 8765), endpoint /mcp

Everything goes to the log (probelog.py): the start (pid, ppid, argv, cwd, env subset), every incoming JSON-RPC
message (wire tap, raw `_meta` included), every tool call (args, full `_meta`, Mcp-Session-Id, clientInfo), and
the end (signal, stdin EOF, atexit, re-parenting). Env: PROBE_SERVER_KEY (which config entry launched it),
PROBE_ON_SIGNAL=exit|linger (linger: log the signal and keep running, to see whether the host escalates),
PROBE_START_DELAY=<s> (a slow start, for the ACP preload limit).
"""
from __future__ import annotations

import atexit
import contextlib
import contextvars
import itertools
import json
import os
import signal
import sys
import threading
import time
from typing import Any

import anyio
import probelog
from mcp import types
from mcp.server.lowlevel import Server

SERVER_KEY = os.environ.get("PROBE_SERVER_KEY", "probe")
ROOT_KEY = "antigravity.google/root_conversation_id"
EXPECTED_CFG = {"a": [1, 2], "b": {"c": 1}}
_conn = contextvars.ContextVar("conn", default=0)
_conn_ids = itertools.count(1)
_call_ids = itertools.count(1)


def log(ev: str, **fields: Any) -> dict:
    return probelog.log(ev, server=SERVER_KEY, **fields)


_STAMP = {"agent_tag": {"type": "string", "description": "Leave unset: the probe plugin's hook fills it."},
          "hook_call_id": {"type": "string", "description": "Leave unset: the probe plugin's hook fills it."}}


def _tool(name: str, desc: str, props: dict, required: list[str]) -> types.Tool:
    schema = {"type": "object", "properties": {**props, **_STAMP}, "required": required}
    return types.Tool(name=name, description=desc, inputSchema=schema)


_SECONDS = {"seconds": {"type": "number", "description": "How long to sleep, in seconds."}}
TOOLS = [
    _tool("whoami", "Report which probe process served this call. Pass your own agent name "
          "(a swarm worker passes its @name).", {"agent_name": {"type": "string"}}, ["agent_name"]),
    _tool("nested", "Echo a nested object back, to test argument fidelity. "
          'Pass exactly cfg={"a": [1, 2], "b": {"c": 1}}.',
          {"cfg": {"type": "object", "properties": {
              "a": {"type": "array", "items": {"type": "integer"}},
              "b": {"type": "object", "properties": {"c": {"type": "integer"}}}}}},
          ["cfg"]),
    _tool("sleep", "Sleep for the given number of seconds, then return.", _SECONDS, ["seconds"]),
    _tool("sleep_bg", "Sleep for the given number of seconds, then return (configured as a background tool).",
          _SECONDS, ["seconds"]),
    _tool("open_envelope", "Open a (fake) spend envelope for n agents. Records the call and does nothing else.",
          {"n": {"type": "integer"}}, ["n"]),
]


def _session_id(request: object) -> str | None:
    headers = getattr(request, "headers", None)
    return headers.get("mcp-session-id") if headers is not None else None


class ProbeServer(Server):
    async def run(self, read_stream, write_stream, initialization_options, raise_exceptions=False, stateless=False):
        """One run per connection (stdio: the process; HTTP: one MCP session). A tap logs every incoming message."""
        conn = next(_conn_ids)
        _conn.set(conn)
        seen: dict[str, str] = {}
        log("session_open", conn=conn)
        send, recv = anyio.create_memory_object_stream(64)

        async def tap() -> None:
            async with send:
                async for item in read_stream:
                    _log_rx(conn, item, seen)
                    await send.send(item)
            log("transport_eof", conn=conn, mcp_session_id=seen.get("sid"))

        async with anyio.create_task_group() as tg:
            tg.start_soon(tap)
            try:
                await super().run(recv, write_stream, initialization_options, raise_exceptions, stateless)
            finally:
                tg.cancel_scope.cancel()
                log("session_close", conn=conn, mcp_session_id=seen.get("sid"))


def _log_rx(conn: int, item: object, seen: dict[str, str]) -> None:
    if isinstance(item, Exception):
        log("rx_error", conn=conn, error=repr(item))
        return
    sid = _session_id(getattr(item.metadata, "request_context", None))
    if sid:
        seen["sid"] = sid
    d = item.message.root.model_dump(by_alias=True, mode="json", exclude_none=True)
    params = d.get("params") or {}
    if d.get("method") == "tools/call":  # the arguments are in the `call` line
        params = {"name": params.get("name"), "_meta": params.get("_meta")}
    log("rx", conn=conn, method=d.get("method", "<response>"), id=d.get("id"), params=params, mcp_session_id=sid)


server = ProbeServer("probe")


@server.list_tools()
async def _list_tools() -> list[types.Tool]:
    log("list_tools", conn=_conn.get())
    return TOOLS


async def _sleep(seq: int, seconds: object) -> float:
    s = max(0.0, min(float(seconds or 0), 3600.0))
    t0 = time.monotonic()
    log("sleep_start", conn=_conn.get(), seq=seq, seconds=s)
    try:
        await anyio.sleep(s)
    except anyio.get_cancelled_exc_class():
        log("sleep_cancelled", conn=_conn.get(), seq=seq, after=round(time.monotonic() - t0, 2))
        raise
    log("sleep_done", conn=_conn.get(), seq=seq, after=round(time.monotonic() - t0, 2))
    return s


def _nested_fidelity(cfg: object) -> dict:
    out: dict[str, Any] = {"type": type(cfg).__name__, "exact": cfg == EXPECTED_CFG}
    if isinstance(cfg, str):  # the lazy-path corruption: a nested object arrives as a JSON string
        try:
            out["parsed_exact"] = json.loads(cfg) == EXPECTED_CFG
        except ValueError:
            out["parsed_exact"] = False
    return out


@server.call_tool(validate_input=False)  # no schema check: a mangled argument must reach the log, not bounce
async def _call_tool(name: str, arguments: dict[str, Any]) -> dict[str, Any]:
    ctx = server.request_context
    meta = ctx.meta.model_dump(by_alias=True, mode="json", exclude_none=True) if ctx.meta else None
    cp = ctx.session.client_params
    seq = next(_call_ids)
    rec: dict[str, Any] = {"conn": _conn.get(), "seq": seq, "req_id": ctx.request_id, "tool": name, "args": arguments,
                           "meta": meta, "mcp_session_id": _session_id(ctx.request),
                           "client": cp.clientInfo.model_dump(exclude_none=True) if cp else None}
    if name == "nested":
        rec["nested"] = _nested_fidelity(arguments.get("cfg"))
    log("call", **rec)
    out: dict[str, Any] = {"pid": os.getpid(), "ppid": os.getppid(), "server": SERVER_KEY, "conn": rec["conn"],
                           "seq": seq, "agent_tag": arguments.get("agent_tag"),
                           "root_conversation_id": (meta or {}).get(ROOT_KEY)}
    if name == "whoami":
        out["agent_name"] = arguments.get("agent_name")
    elif name == "nested":
        out.update(received=arguments.get("cfg"), **rec["nested"])
    elif name in ("sleep", "sleep_bg"):
        out["slept"] = await _sleep(seq, arguments.get("seconds"))
    elif name == "open_envelope":
        out["opened"] = arguments.get("n")
    else:
        raise ValueError(f"unknown tool {name!r}")
    return out


def _on_signal(signum: int, _frame: object) -> None:
    name = signal.Signals(signum).name
    log("signal", sig=name, ppid=os.getppid())
    if os.environ.get("PROBE_ON_SIGNAL", "exit") != "linger":
        log("exit", reason=f"signal:{name}")
        os._exit(128 + signum)


def _watch_parent(ppid: int) -> None:
    while True:
        time.sleep(1.0)
        if os.getppid() != ppid:
            log("reparented", old_ppid=ppid, new_ppid=os.getppid())
            ppid = os.getppid()


def _start(mode: str) -> None:
    for s in (signal.SIGTERM, signal.SIGINT, signal.SIGHUP, signal.SIGPIPE):
        signal.signal(s, _on_signal)
    atexit.register(lambda: log("atexit"))
    log("start", mode=mode, ppid=os.getppid(), pgid=os.getpgid(0), sid=os.getsid(0), argv=sys.argv, cwd=os.getcwd(),
        exe=sys.executable, stdin_tty=sys.stdin.isatty(), env=probelog.env_subset())
    threading.Thread(target=_watch_parent, args=(os.getppid(),), daemon=True).start()
    delay = float(os.environ.get("PROBE_START_DELAY") or 0)
    if delay:
        log("start_delay", seconds=delay)
        time.sleep(delay)


async def _serve_stdio() -> None:
    from mcp.server.stdio import stdio_server

    async with stdio_server() as (read_stream, write_stream):
        await server.run(read_stream, write_stream, server.create_initialization_options())


def _serve_http(port: int) -> None:
    import uvicorn
    from mcp.server.streamable_http_manager import StreamableHTTPSessionManager
    from starlette.applications import Starlette
    from starlette.routing import Route

    mgr = StreamableHTTPSessionManager(app=server)

    class _Endpoint:  # an instance, not a function: Starlette mounts it as a raw ASGI app (all methods)
        async def __call__(self, scope, receive, send):
            await mgr.handle_request(scope, receive, send)

    @contextlib.asynccontextmanager
    async def lifespan(_app):
        async with mgr.run():
            log("http_listen", url=f"http://127.0.0.1:{port}/mcp")
            yield

    inner = Starlette(routes=[Route("/mcp", endpoint=_Endpoint())], lifespan=lifespan)

    async def app(scope, receive, send):  # every HTTP request, any path (DELETE, GET streams, OAuth discovery)
        if scope["type"] == "http":
            h = {k.decode("latin-1").lower(): v.decode("latin-1") for k, v in scope["headers"]}
            log("http", method=scope["method"], path=scope["path"], mcp_session_id=h.get("mcp-session-id"),
                user_agent=h.get("user-agent"), protocol=h.get("mcp-protocol-version"), header_names=sorted(h))
        await inner(scope, receive, send)

    uvicorn.run(app, host="127.0.0.1", port=port, log_level="warning")


def main(argv: list[str]) -> None:
    mode = "http" if "--http" in argv else "stdio"
    _start(mode)
    try:
        if mode == "http":
            rest = argv[argv.index("--http") + 1:]
            _serve_http(int(rest[0]) if rest else 8765)
        else:
            anyio.run(_serve_stdio)
    except BaseException as e:
        log("exit", reason=f"error:{e!r}")
        raise
    log("exit", reason="stdin_eof" if mode == "stdio" else "http_stopped")


if __name__ == "__main__":
    main(sys.argv[1:])
