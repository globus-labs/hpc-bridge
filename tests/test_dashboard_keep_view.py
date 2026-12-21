"""The served node telemetry page keeps its view across its reload (the maintainer's report, 2026-12-20: "when it
updates, it closes the open view for a job").

The cause: the served page reloaded itself by a `<meta http-equiv="refresh">`, which reloads the URL the page was first
loaded at — so the URL hash, where the page keeps the job open, its node and metric, the window and the filters
(`ui.js` `writeHash`, by history.replaceState), was dropped at every refresh, and the job's page closed.

Pinned here:
- the served page reloads by its own script (`refresh` in its data; `ui.js` `reloadEvery`: `location.reload()` keeps
  the hash), the scroll of the page and of the job's page and the disclosures open saved to sessionStorage just before
  and read back once at the next boot; the `<meta>` refresh only inside `<noscript>` (scripting off: as before);
- the page written to a file never reloads (no `<meta>` refresh, no `refresh`);
- THE PAGE ITSELF in jsdom (tests/dashboard_reload_probe.js, where jsdom is on this machine — `HPCB_JSDOM`; nothing is
  downloaded): booted at a job's hash with a saved view, the job's page is open with the disclosure the view kept, and
  the saved view is consumed; its reload timer saves the view for the next boot; a saved view naming a job no longer on
  the page opens nothing, without an error; the written page sets no reload timer.
"""
from __future__ import annotations

import json
import re
import subprocess
import threading
import urllib.error
import urllib.request
from pathlib import Path

import pytest

from hpc_bridge import dashboard
from tests.test_dashboard import _small
from tests.test_dashboard_billing import _jsdom

GONE = "job-0000gone0000"   # a job no longer on the page


def _data(page: str) -> dict:
    return json.loads(re.search(r'id="hpcb-data">(.*?)</script>', page, re.S).group(1))


@pytest.mark.slow
def test_the_served_page_reloads_by_its_script_keeping_its_view(tmp_path):
    _small(tmp_path)
    httpd = dashboard.serve(tmp_path, port=0, hours=3.0)
    threading.Thread(target=httpd.serve_forever, daemon=True).start()
    try:
        with urllib.request.urlopen(f"http://127.0.0.1:{httpd.server_address[1]}/", timeout=10) as r:
            body = r.read().decode()
    finally:
        httpd.shutdown()
        httpd.server_close()
    assert _data(body)["refresh"] == dashboard.REFRESH_S
    # the <meta> refresh only where scripting is off: once, inside <noscript>
    assert body.count('http-equiv="refresh"') == 1
    assert f'<noscript><meta http-equiv="refresh" content="{dashboard.REFRESH_S}"></noscript>' in body
    # the script's reload, the view saved just before it, and read back at the next boot
    for hook in ("if (P.refresh) reloadEvery(P.refresh);", "location.reload();", "saveView();",
                 "sessionStorage.setItem(VIEW_KEY", "const saved = takeSavedView();", "if (saved) restoreScroll(saved);"):
        assert hook in body, hook


def test_the_written_page_never_reloads(tmp_path):
    _small(tmp_path)
    page = dashboard.page(tmp_path, hours=3.0)
    assert 'http-equiv="refresh"' not in page and _data(page)["refresh"] is None


# ---- the page itself, in jsdom ---------------------------------------------------------------------------------------

def _probe(tmp_path: Path, html: str, hash_: str, saved: dict | None) -> dict:
    got = _jsdom()
    if got is None:
        pytest.skip("jsdom is not on this machine (HPCB_JSDOM: the jsdom package's directory; node on the PATH or "
                    "HPCB_NODE): nothing is downloaded")
    node, pkg = got
    page = tmp_path / "page.html"
    page.write_text(html)
    run = subprocess.run([node, str(Path(__file__).with_name("dashboard_reload_probe.js")), pkg, str(page), hash_,
                          json.dumps(saved) if saved else ""], capture_output=True, text=True, timeout=120)
    assert run.returncode == 0, run.stderr[-3000:]
    out = json.loads(run.stdout.strip().splitlines()[-1])
    assert out["errors"] == [], out["errors"]
    return out


def test_the_page_comes_back_with_its_job_open_and_saves_its_view_before_reloading(tmp_path):
    _small(tmp_path)
    served = dashboard.page(tmp_path, hours=3.0, refresh_s=dashboard.REFRESH_S)
    hid = next(h["id"] for h in _data(served)["holders"] if h["live"])
    out = _probe(tmp_path, served, f"h={hid}", {"h": hid, "y": 0, "dy": 120, "open": ["ids"]})
    assert out["drawerOpen"] and out["lead"], out                       # the job's page, open again
    assert out["openDisclosures"] == ["ids"], out                       # …its ids still shown
    assert out["drawerScrollTop"] == 120, out                           # …scrolled where it was read
    assert out["savedViewLeft"] is None                                 # read once: a reload of one's own starts afresh
    assert out["reloadDelayMs"] == dashboard.REFRESH_S * 1000
    assert out["savedForNextBoot"] == {"h": hid, "y": 0, "dy": 120, "open": ["ids"]}


def test_a_saved_view_whose_job_is_gone_opens_nothing(tmp_path):
    _small(tmp_path)
    served = dashboard.page(tmp_path, hours=3.0, refresh_s=dashboard.REFRESH_S)
    out = _probe(tmp_path, served, f"h={GONE}", {"h": GONE, "y": 0, "dy": 300, "open": []})
    assert not out["drawerOpen"] and out["lead"] is None, out


def test_the_written_page_sets_no_reload_timer(tmp_path):
    _small(tmp_path)
    out = _probe(tmp_path, dashboard.page(tmp_path, hours=3.0), "", None)
    assert out["reloadDelayMs"] is None and not out["drawerOpen"], out


@pytest.mark.slow
def test_the_error_page_keeps_refreshing_so_a_passing_ledger_error_clears(tmp_path, monkeypatch):
    """A ledger that cannot be read gets the 500 page; it carries the same refresh, so a passing lock or error clears at
    the next reload instead of stopping the page until a hand reload."""
    def broken(*_a, **_k):
        raise OSError("the ledger is locked")

    monkeypatch.setattr(dashboard, "page", broken)
    httpd = dashboard.serve(tmp_path, port=0, hours=3.0)
    threading.Thread(target=httpd.serve_forever, daemon=True).start()
    try:
        with pytest.raises(urllib.error.HTTPError) as got:
            urllib.request.urlopen(f"http://127.0.0.1:{httpd.server_address[1]}/", timeout=10)
        body = got.value.read().decode()
    finally:
        httpd.shutdown()
        httpd.server_close()
    assert got.value.code == 500
    assert "The ledger could not be read: OSError" in body
    assert _data(body)["refresh"] == dashboard.REFRESH_S
