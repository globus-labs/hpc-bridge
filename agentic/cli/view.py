"""Write the page of the stored runs and of the facilities' state, or serve it on this machine: `python -m agentic view`.

It reads the bundles in `agentic/runs/` and the `facility-status` branch as last fetched. It starts no run, asks no
model and reaches no facility.
"""
from __future__ import annotations

import argparse
import sys
import webbrowser
from pathlib import Path

from agentic.cli import REPO, RUNS, say
from agentic.view import extract, render

PORT = 8766   # beside the product's own dashboard, 8765


def main(argv: list[str]) -> int:
    p = argparse.ArgumentParser(prog="python -m agentic view", description=(
        f"The stored runs as one web page: a table of them, and each run's timeline and story. The newest {extract.NEWEST} runs, or those named."))
    p.add_argument("run", nargs="*", help="a run's id, the start of one, a pattern ('*spend_refusal'), or a bundle's folder")
    p.add_argument("--runs-dir", type=Path, default=RUNS, help="where the bundles are (default: agentic/runs)")
    p.add_argument("--out", type=Path, help="the HTML file to write (default: view.html in the runs' folder)")
    p.add_argument("--open", action="store_true", help="open the page in the browser")
    p.add_argument("--serve", action="store_true", help="serve the page on 127.0.0.1 instead, read again at each load")
    p.add_argument("--port", type=int, default=PORT, help=f"the port --serve listens on (default {PORT}; 0: any free one)")
    a = p.parse_args(argv)
    if a.serve and a.out:
        p.error("--serve writes no file: leave --out out")
    runs_dir = a.runs_dir.expanduser().resolve()
    missing = extract.chosen(runs_dir, a.run)[1]
    if missing:
        print(f"no run {', '.join(missing)} in {runs_dir}", file=sys.stderr)
        return 1

    def page() -> str:
        return render.render(extract.payload(runs_dir, REPO, a.run))

    if a.serve:
        httpd = render.server(page, a.port)
        url = f"http://127.0.0.1:{httpd.server_address[1]}/"
        say(f"{url} (Ctrl-C ends it)")
        if a.open:
            webbrowser.open(url)
        try:
            httpd.serve_forever()
        except KeyboardInterrupt:
            pass
        finally:
            httpd.server_close()
        return 0
    out = (a.out or runs_dir / "view.html").expanduser().resolve()
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(page(), encoding="utf-8")
    say(str(out))
    if a.open:
        webbrowser.open(out.as_uri())
    return 0
