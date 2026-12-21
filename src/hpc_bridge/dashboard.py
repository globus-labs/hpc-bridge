"""The node telemetry page: `hpc-bridge dashboard` (vault `Planned/Node telemetry.md`, `Modules/dashboard.md`). A
prototype.

What it is: one self-contained HTML file — no network, nothing fetched; its styles, its script and its data inline.
The overview is one line of what bills now and one table row per job (or block, or campaign): where it runs, its nodes
and how many report ("1 of 5 reporting"; a node no steward samples is "not sampled", never idle), its state in plain
words, since when (the reader's local time), its rate, CPU and GPU now, memory peak, flag, and a small strip of the
window where it has samples. A job past its walltime since it was last read running (telemetry.page_ran_out_at:
#368's bound, adopted jobs too) is "ended, not confirmed", and one never read is "never read": both collapsed in a
group of their own, in no figure of now. A row opens the job's page: one plain
sentence, its notes, ONE chart on one time axis (a row per node, a cell per minute; the min / median / max line only
where two nodes or more report), a legend of what is on screen, a node's own charts on a click, the ids behind a
disclosure. The health data is the stewards' samples (hpc_bridge.telemetry.timeline: per-minute series per node, a
gap kept a gap); what holds each node and what it bills is the ledger's, as `telemetry.view` joins it — never
understated. It reaches no facility and no exchange. Its writes to the ledger are two: opening it (`Ledger.open` adds
any table or column an earlier build's file lacks) and the samples' prune (`telemetry.prune`: none older than 7
days); it writes no other row. The page (one disclosure away) and `--help` say how to turn telemetry off
(config.TELEMETRY_OFF_WORDS), and what a sample holds (config.TELEMETRY_SAMPLE_WORDS); its one link is to the user's
page on it (DOCS_URL: a link the reader may follow, never fetched).

The page's code is in `dashboard_page/` (`data.js` reads the embedded data, `ui.js`, `overview.js`, `job.js`,
`page.js`, `core.css`); this module embeds it with the data. `hpc-bridge dashboard [--state-dir DIR] [--out FILE]
[--hours H]` writes the file (default: the state dir's dashboard.html); `--serve [--port N]` serves it on 127.0.0.1
only, rebuilt at each load, the page reloading itself every minute with its view kept (the job open, the options
picked, where it was scrolled).
"""
from __future__ import annotations

import argparse
import json
import sys
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

from . import telemetry

REFRESH_S = 60       # a served page reloads itself this often (the stewards sample once a minute)
DEFAULT_PORT = 8765
DEFAULT_HOURS = 3.0  # the window's history: 15 min, 1 h and 3 h views
PAGE_DIR = Path(__file__).with_name("dashboard_page")
PAGE_JS = ("data.js", "ui.js", "overview.js", "job.js", "page.js")   # data, the UI, the overview, a job's page
# what the page shows and what a sample holds, for a person: the page's one link (followed by the reader, never fetched)
DOCS_URL = "https://github.com/globus-labs/hpc-bridge/blob/main/docs/user/stewards.md#the-node-health-page"


def _asset(name: str) -> str:
    return (PAGE_DIR / name).read_text(encoding="utf-8")


def script_json(obj: Any) -> str:
    """`obj` as JSON safe inside a `<script type="application/json">`: no `<`, `>` or `&` (so no `</script>` can end
    it), nor the two line separators JavaScript treats as line ends — each escaped inside its JSON string."""
    text = json.dumps(obj, separators=(",", ":"), ensure_ascii=False, allow_nan=False)
    for ch, esc in (("<", "\\u003c"), (">", "\\u003e"), ("&", "\\u0026"), ("\u2028", "\\u2028"),
                    ("\u2029", "\\u2029")):
        text = text.replace(ch, esc)
    return text


def render(payload: dict[str, Any], *, note: str | None = None, source: str = "",
           refresh_s: int | None = None) -> str:
    """The whole page from `telemetry.timeline`'s payload: one self-contained HTML document. Every text the page shows
    goes in by textContent (its script's own rule), and the data rides inside one JSON script element (`script_json`).
    `note`: a line in the top bar (the demo's: its samples are simulated). `source`: where the data came from (the
    ledger's path, the home directory written `~`). `refresh_s`: the page reloads itself (served) — its script does it
    (`refresh` in the data; ui.js `reloadEvery`), keeping the view: the open job, the options picked, the scroll. A
    `<meta>` refresh does it only where scripting is off: it reloads the URL the page was first loaded at, so the hash
    holding the open job would be lost and the job's page closed at every refresh."""
    from .config import TELEMETRY_OFF_WORDS, TELEMETRY_SAMPLE_WORDS

    data = dict(payload, note=note, source=source, optOut=TELEMETRY_OFF_WORDS, sampleWords=TELEMETRY_SAMPLE_WORDS,
                docs=DOCS_URL, refresh=int(refresh_s) if refresh_s else None)
    js = "\n".join(f"/* ---- {name} ---- */\n" + _asset(name) for name in PAGE_JS)
    refresh = f'<noscript><meta http-equiv="refresh" content="{int(refresh_s)}"></noscript>' if refresh_s else ""
    return ("<!DOCTYPE html>\n<html lang=\"en\"><head><meta charset=\"utf-8\">"
            '<meta name="viewport" content="width=device-width,initial-scale=1">'
            f"{refresh}<title>hpc-bridge · node telemetry</title><style>\n{_asset('core.css')}\n</style></head>\n"
            '<body class="viz-root"><noscript>This page draws its node telemetry with JavaScript.</noscript>\n'
            f'<script type="application/json" id="hpcb-data">{script_json(data)}</script>\n'
            f'<script>\n(function () {{\n"use strict";\n{js}\n}})();\n</script>\n</body></html>\n')


# ---- the command -----------------------------------------------------------------------------------------------------

def _state_dir(given: str | None) -> Path:
    from .state import _state_dir as default

    return Path(given).expanduser() if given else default()


def _home_short(path: Path) -> str:
    """`path` with the home directory written `~` (the page never shows the user's name)."""
    home = str(Path.home())
    s = str(path)
    return "~" + s[len(home):] if home and (s == home or s.startswith(home.rstrip("/") + "/")) else s


def page(state_dir: Path, *, hours: float, note: str | None = None, refresh_s: int | None = None,
         now: float | None = None) -> str:
    """The page from the ledger in `state_dir` (which must exist: it is never created just to look). Samples past
    their 7 days are pruned first (`telemetry.prune`: they expire even where no server reads any more)."""
    from .ledger import Ledger

    path = state_dir / "ledger.sqlite3"
    if not path.exists():
        raise FileNotFoundError(f"no hpc-bridge ledger at {path}")
    led = Ledger.open(state_dir)
    try:
        t = time.time() if now is None else now
        telemetry.prune(led, t)
        return render(telemetry.timeline(led, t, minutes=round(hours * 60)), note=note,
                      source=f"ledger {_home_short(path)}", refresh_s=refresh_s)
    finally:
        led.close()


def _host_name(header: str | None) -> str:
    """The host name a Host header names, its port (`:<digits>`) taken off, in lower case; "" when there is none."""
    h = (header or "").strip().lower()
    name, sep, port = h.rpartition(":")
    return name if sep and port.isdigit() else h


def serve(state_dir: Path, *, port: int, hours: float, note: str | None = None) -> ThreadingHTTPServer:
    """A server on 127.0.0.1 only (never another interface) whose `/` is the page, rebuilt from the ledger at each
    load and reloading itself every REFRESH_S. Only a request whose Host header names this machine's loopback by
    name — `localhost` or `127.0.0.1`, any case, any port (a forwarded port, `ssh -L` or an editor's, arrives under
    another) — is answered; any other gets 403, so a web page whose own name was made to point at 127.0.0.1 (DNS
    rebinding) cannot read it. The caller runs it (`serve_forever`)."""
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:   # (http.server's name)
            if _host_name(self.headers.get("Host")) not in ("localhost", "127.0.0.1"):
                self.send_error(403)
                return
            if self.path.split("?", 1)[0] not in ("/", "/index.html"):
                self.send_error(404)
                return
            try:
                body = page(state_dir, hours=hours, note=note, refresh_s=REFRESH_S).encode()
                code = 200
            except Exception as exc:  # noqa: BLE001 - said on the page, never a traceback
                empty = {"v": 1, "now": time.time() // 60 * 60, "T": round(hours * 60), "facilities": [], "kinds": [],
                         "holders": [], "rules": telemetry.timeline_rules()}
                body = render(empty, note=f"The ledger could not be read: {type(exc).__name__}",
                              refresh_s=REFRESH_S).encode()   # it keeps trying: a passing lock or error clears
                code = 500
            self.send_response(code)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, format: str, *args: Any) -> None:  # noqa: A002 - http.server's name
            pass

    return ThreadingHTTPServer(("127.0.0.1", port), Handler)


def main(argv: list[str] | None = None) -> int:
    """`hpc-bridge dashboard`: 0 once written (or served until Ctrl-C), 1 when there is no ledger to read."""
    from .config import TELEMETRY_OFF_WORDS, TELEMETRY_SAMPLE_WORDS

    p = argparse.ArgumentParser(prog="hpc-bridge dashboard", description=(
        "Write the node telemetry page: what the stewards on the nodes sampled, joined with what hpc-bridge's ledger "
        "says holds each node and what it bills. It reaches no facility; it drops samples older than 7 days and "
        "writes nothing else to the ledger."), epilog=f"{TELEMETRY_SAMPLE_WORDS} {TELEMETRY_OFF_WORDS}")
    p.add_argument("--state-dir", default=None, help="hpc-bridge's state directory (its HPC_BRIDGE_STATE_DIR)")
    p.add_argument("--out", default=None, help="the HTML file to write (default: <state dir>/dashboard.html)")
    p.add_argument("--hours", type=float, default=DEFAULT_HOURS, help="how far back the page looks (default 3)")
    p.add_argument("--serve", action="store_true", help="serve the page on 127.0.0.1, rebuilt at each load")
    p.add_argument("--port", type=int, default=DEFAULT_PORT, help=f"the port --serve listens on (default "
                                                                   f"{DEFAULT_PORT})")
    p.add_argument("--note", default=None, help=argparse.SUPPRESS)   # a line under the title (the demo's)
    args = p.parse_args(argv)
    state = _state_dir(args.state_dir)
    if not (state / "ledger.sqlite3").exists():
        print(f"hpc-bridge dashboard: no ledger at {state / 'ledger.sqlite3'}: nothing to show (pass --state-dir)",
              file=sys.stderr)
        return 1
    if args.serve:
        httpd = serve(state, port=args.port, hours=args.hours, note=args.note)
        print(f"hpc-bridge dashboard: http://127.0.0.1:{httpd.server_address[1]}/ (Ctrl-C ends it)", file=sys.stdout,
              flush=True)
        try:
            httpd.serve_forever()
        except KeyboardInterrupt:
            pass
        finally:
            httpd.server_close()
        return 0
    out = Path(args.out).expanduser() if args.out else state / "dashboard.html"
    out.write_text(page(state, hours=args.hours, note=args.note))
    print(f"hpc-bridge dashboard: wrote {out}", file=sys.stdout)   # (the command's answer: stdout on purpose)
    return 0
