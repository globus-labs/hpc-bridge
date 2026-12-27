"""The page: one self-contained HTML document, and the local server that rebuilds it at each load.

The page loads nothing (no other script, style sheet, font or image) and sends nothing. Its data rides inside one JSON
script element, and every text it shows goes in by `textContent`, which is its scripts' own rule: what a model or a
cluster wrote is never read as HTML.
"""
from __future__ import annotations

import json
from collections.abc import Callable
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from importlib import resources
from typing import Any

SCRIPTS = ("overview.js", "timeline.js", "story.js", "app.js")   # app.js last: it starts the page


def _asset(name: str) -> str:
    return (resources.files("agentic.view") / "assets" / name).read_text(encoding="utf-8")


def script_json(obj: Any) -> str:
    """`obj` as JSON that is safe inside a `<script type="application/json">`: no `<`, `>` or `&` (so no `</script>` can
    end it), nor the two separators JavaScript reads as line ends. The rule of hpc-bridge's own dashboard
    (`src/hpc_bridge/dashboard.py`), written again here so that this page needs nothing installed; a test holds them equal."""
    text = json.dumps(obj, separators=(",", ":"), ensure_ascii=False, allow_nan=False)
    for ch, esc in (("<", "\\u003c"), (">", "\\u003e"), ("&", "\\u0026"), ("\u2028", "\\u2028"), ("\u2029", "\\u2029")):
        text = text.replace(ch, esc)
    return text


def render(payload: dict[str, Any]) -> str:
    """The whole page, from `extract.payload`'s data."""
    scripts = "\n".join(f"/* ---- {name} ---- */\n{_asset(name)}" for name in SCRIPTS)
    return ('<!DOCTYPE html>\n<html lang="en"><head><meta charset="utf-8">'
            '<meta name="viewport" content="width=device-width,initial-scale=1">'
            f"<title>hpc-bridge · test runs</title><style>\n{_asset('view.css')}\n</style></head>\n"
            '<body class="viz-root"><noscript>This page draws its runs with JavaScript.</noscript>\n'
            f'<script type="application/json" id="view-data">{script_json(payload)}</script>\n'
            f'<script>\n(function () {{\n"use strict";\n{scripts}\n}})();\n</script>\n</body></html>\n')


def failure(exc: Exception) -> str:
    """The page in place of one that could not be made. It names the kind of error alone: its words may hold a path."""
    return ('<!DOCTYPE html>\n<html lang="en"><head><meta charset="utf-8"><title>hpc-bridge · test runs</title></head>\n'
            f"<body><h1>The page could not be made</h1><p>Reading the runs ended in {type(exc).__name__}. Load it again: each load reads "
            "them anew. If it stays, <code>python -m agentic view</code> shows the whole error.</p></body></html>\n")


def _host_name(header: str | None) -> str:
    """The name a Host header gives, in lower case, without its port; "" when there is none."""
    host = (header or "").strip().lower()
    name, colon, port = host.rpartition(":")
    return name if colon and port.isdigit() else host


def server(page: Callable[[], str], port: int) -> ThreadingHTTPServer:
    """A server on 127.0.0.1 alone whose `/` is `page()`, made again at each load; a load that fails is a 500 that says so,
    and the server goes on. It answers a request whose Host header
    names this machine by its loopback name, and gives any other 403: a web site whose own name was made to point at
    127.0.0.1 (DNS rebinding) cannot read the runs. The caller runs it (`serve_forever`)."""
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            if _host_name(self.headers.get("Host")) not in ("localhost", "127.0.0.1"):
                self.send_error(403)
                return
            if self.path.split("?", 1)[0] not in ("/", "/index.html"):
                self.send_error(404)
                return
            try:
                code, body = 200, page().encode()
            except Exception as exc:  # noqa: BLE001 - whatever this load met, the next may not
                code, body = 500, failure(exc).encode()
            self.send_response(code)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, format: str, *args: Any) -> None:  # noqa: A002 - http.server's name
            pass

    return ThreadingHTTPServer(("127.0.0.1", port), Handler)
