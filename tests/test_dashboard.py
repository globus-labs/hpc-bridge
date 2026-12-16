"""The node telemetry page (hpc_bridge.dashboard; vault `Planned/Node telemetry.md`): a prototype's tests.

What is pinned: the page is one self-contained document (nothing fetched: no URL, no link, no external script), every
text from the ledger or a node escaped, dark mode its own steps, every flag an icon and a label (never colour alone), a
chart's line broken at a gap and "no reading" where there is none, a table view; `hpc-bridge dashboard` reads the
ledger only (it never creates one just to look), writes the file, and `--serve` binds 127.0.0.1 only.
"""
from __future__ import annotations

import http.client
import importlib.util
import re
import sys
import threading
import time
import urllib.error
import urllib.request
from pathlib import Path

import pytest

from hpc_bridge import dashboard, server, telemetry
from hpc_bridge.telemetry import Flag, Holding, Point

ROOT = Path(__file__).resolve().parents[1]
NOW = 1_800_000_000.0


def _demo(tmp: Path) -> dict[str, str]:
    spec = importlib.util.spec_from_file_location("dashboard_demo", ROOT / "scripts" / "dashboard_demo.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod.build(tmp, time.time())


def _pt(t: float, v: float | None) -> Point:
    return Point(at=t, t=t, cpu_pct=v, mem_pct=v, node_cpu_pct=v, node_mem_pct=v, gpu_mean=None, gpu_max=None, gpus=0,
                 raw={"period_s": 60.0})


def test_the_page_is_self_contained_and_escapes_what_it_shows():
    evil = '<script>alert("x")</script>'
    h = Holding(kind="job", ref="job-x", agent="a", holder=f"job {evil}", host=evil, session=evil, state=evil,
                billing=evil, live=True, points=[_pt(NOW - 120, 10.0), _pt(NOW - 60, 20.0)],
                flags=[Flag("oom_kill", "critical", evil, evil), Flag("silent", "unknown", "No sample lately", "x")])
    page = dashboard.render([h], NOW, note=evil)
    assert evil not in page and "&lt;script&gt;" in page
    assert page.count("<script>") == 1                       # its own hover script, inline
    for banned in ("http://", "https://", "<link", "@import", "url(", " src="):
        assert banned not in page, banned
    assert "prefers-color-scheme: dark" in page and ':root[data-theme="dark"]' in page   # dark mode: its own steps
    assert page.count('class="flag lv-') == 2 and page.count('<svg class="ico"') >= 2   # each flag: icon and label


def test_a_chart_breaks_its_line_at_a_gap_and_says_no_reading_where_there_is_none():
    pts = [_pt(NOW - 3600 + 60 * i, 40.0) for i in range(5)] + [_pt(NOW - 600 + 60 * i, 60.0) for i in range(5)]
    svg = dashboard.chart(pts, lambda p: p.cpu_pct, label="CPU", start=NOW - 7200, end=NOW, period=60.0)
    assert svg.count('<polyline class="line"') == 2          # two stretches, never a line across the silence
    assert '>60 %</text>' in svg and 'r="4"' in svg          # the newest value, labelled, its 8 px dot
    empty = dashboard.chart([_pt(NOW - 60, None)], lambda p: p.cpu_pct, label="GPU", start=NOW - 7200, end=NOW,
                            period=60.0)
    assert "no reading" in empty and "polyline" not in empty
    over = dashboard.chart([_pt(NOW - 120, 250.0), _pt(NOW - 60, -5.0)], lambda p: p.cpu_pct, label="x",
                           start=NOW - 7200, end=NOW, period=60.0)
    ys = [float(y) for y in re.findall(r",(-?[0-9.]+)", re.search(r'class="line" points="([^"]+)"', over).group(1))]
    assert all(dashboard.PAD_T <= y <= dashboard.H - dashboard.PAD_B for y in ys)   # held to 0–100 %


def test_the_demo_page_shows_every_record_its_flags_and_a_table_view(tmp_path):
    refs = _demo(tmp_path)
    page = dashboard.page(tmp_path, hours=6.0, note="demo")
    for ref in refs.values():
        assert ref.split("/")[-1] in page
    for label in ("GPU idle while billed", "OOM kill", "Memory near its limit", "CPU idle while billed",
                  "No sample lately"):
        assert f'<span class="lbl">{label}' in page, label
    assert page.count("<details>") == len(refs) and "Samples as a table" in page
    assert not re.search(r"\bdown\b", page.replace("pull-down", ""))


def test_the_command_never_creates_a_ledger_just_to_look(tmp_path, capsys):
    empty = tmp_path / "state"
    empty.mkdir()
    assert dashboard.main(["--state-dir", str(empty)]) == 1
    assert list(empty.iterdir()) == [] and "no ledger" in capsys.readouterr().err


def test_the_command_writes_the_page(tmp_path, capsys):
    _demo(tmp_path)
    out = tmp_path / "page.html"
    assert dashboard.main(["--state-dir", str(tmp_path), "--out", str(out), "--hours", "6"]) == 0
    assert out.read_text().startswith("<!DOCTYPE html>") and str(out) in capsys.readouterr().out


def test_hpc_bridge_dashboard_is_the_console_script_s_subcommand(monkeypatch):
    got: list[list[str]] = []
    monkeypatch.setattr(dashboard, "main", lambda argv: got.append(argv) or 0)
    monkeypatch.setattr(sys, "argv", ["hpc-bridge", "dashboard", "--hours", "2"])
    with pytest.raises(SystemExit) as e:
        server.main()
    assert e.value.code == 0 and got == [["--hours", "2"]]


def test_serve_binds_loopback_only_and_rebuilds_the_page_at_each_load(tmp_path):
    _demo(tmp_path)
    httpd = dashboard.serve(tmp_path, port=0, hours=6.0)
    try:
        assert httpd.server_address[0] == "127.0.0.1"
        t = threading.Thread(target=httpd.serve_forever, daemon=True)
        t.start()
        url = f"http://127.0.0.1:{httpd.server_address[1]}"
        with urllib.request.urlopen(url + "/", timeout=10) as r:
            body = r.read().decode()
            assert r.status == 200 and r.headers["Content-Type"].startswith("text/html")
        assert f'http-equiv="refresh" content="{dashboard.REFRESH_S}"' in body and "Node telemetry" in body
        with pytest.raises(urllib.error.HTTPError) as e:
            urllib.request.urlopen(url + "/ledger.sqlite3", timeout=10)
        assert e.value.code == 404
        port = httpd.server_address[1]
        for host, want in ((f"localhost:{port}", 200), ("LOCALHOST:9999", 200), ("127.0.0.1", 200),
                           ("127.0.0.1:18765", 200),   # review round 2: any port (ssh -L, an editor's forwarding)
                           ("attacker.example:8765", 403), (f"evil.example:{port}", 403), ("localhost.evil:1", 403),
                           ("127.0.0.1.nip.io:80", 403), ("", 403)):   # DNS rebinding: refused
            c = http.client.HTTPConnection("127.0.0.1", port, timeout=10)
            c.putrequest("GET", "/", skip_host=True)
            if host:
                c.putheader("Host", host)
            c.endheaders()
            r = c.getresponse()
            r.read()
            assert r.status == want, host
            c.close()
    finally:
        httpd.shutdown()
        httpd.server_close()


def test_the_page_writes_the_home_directory_as_a_tilde(tmp_path, monkeypatch):
    _demo(tmp_path)
    monkeypatch.setattr(Path, "home", classmethod(lambda cls: tmp_path.parent))
    page = dashboard.page(tmp_path, hours=6.0)
    assert str(tmp_path) not in page and f"ledger ~/{tmp_path.name}/ledger.sqlite3" in page


def test_an_empty_window_says_so():
    page = dashboard.render([], NOW)
    assert "nothing to show" in page and telemetry.summary([])["shown"] == 0
