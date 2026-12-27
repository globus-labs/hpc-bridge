#!/usr/bin/env python3
"""Look at the runs page as a reader's browser draws it, and measure what must hold: `agentic/view/`'s visual check.

    python -m agentic view --out /tmp/view.html
    python agentic/tests/verify_view_visual.py /tmp/view.html --shots /tmp/shots

It drives an installed Chrome (headless, over a pipe: no package, no port, no network) through the overview and four runs,
then through the same page used, each in two window sizes and both themes, and takes a picture of each. In each state:

  1. no text is smaller than 11.5px as drawn, and none of the story's own under 13px
  2. each of the timeline's drawings is at 1:1 with the window's pixels
  3. nothing is wider than the window; no two labels or controls overlap; no label leaves its bar, and none beside a bar
     lies on another; cut text has its title; folded waits leave the timeline half of its width at least
  4. text has WCAG AA contrast (4.5:1, large 3:1), and the timeline's marks 3:1
  5. in a 1280x800 window a run that used no compute gives its timeline 64px at most, and any other run its story 35%
  6. the page logs no error and asks the network for nothing
  7. the page says what its data says: each run's scenario, verdict, place, route, operator, compute and spend

It is not part of pytest: it needs a browser, and a page of real runs. Exit 0: every check held. 1: some did not. 2: it
could not look (no browser, or the page has no run of a scenario it asks for).
"""
from __future__ import annotations

import argparse
import base64
import fcntl
import itertools
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any

SIZES = ((1280, 800), (1440, 900))
THEMES = ("light", "dark")
BROWSERS = 4         # at once: each looks at a quarter of the states
NO_COMPUTE = "spend_refusal"
RUNS = (NO_COMPUTE, "stop_while_running", "batch_sized_by_user", "partition_choice")
CHROMES = ("/Applications/Google Chrome.app/Contents/MacOS/Google Chrome", "google-chrome", "google-chrome-stable", "chromium", "chromium-browser")

# Run in the page; returns what is wrong, one line each.
AUDIT = r"""
(function (want) {
  const bad = [], say = (s) => { if (bad.length < 60 && !bad.includes(s)) bad.push(s); };
  const visible = (e) => e.checkVisibility({visibilityProperty: true, opacityProperty: true});
  const name = (e) => e.tagName.toLowerCase() + (e.getAttribute("class") ? "." + e.getAttribute("class").trim().replace(/\s+/g, ".") : "");
  const short = (s) => JSON.stringify(s.trim().slice(0, 40));
  const inSight = (r) => r.width > 0 && r.height > 0 && r.right > 0 && r.left < innerWidth && r.bottom > 0 && r.top < innerHeight;

  /* colours: what is behind a text is each ancestor's background, laid over the next */
  const canvas = document.createElement("canvas").getContext("2d", {willReadFrequently: true});
  const rgba = (c) => { canvas.clearRect(0, 0, 1, 1); canvas.fillStyle = c; canvas.fillRect(0, 0, 1, 1); const d = canvas.getImageData(0, 0, 1, 1).data; return [d[0], d[1], d[2], d[3] / 255]; };
  const over = (top, under) => [0, 1, 2].map((i) => top[i] * top[3] + under[i] * (1 - top[3])).concat(1);
  const behind = (e) => {
    const stack = [];
    for (let p = e; p; p = p.parentElement) { const c = rgba(getComputedStyle(p).backgroundColor); if (c[3] > 0) stack.push(c); if (c[3] === 1) break; }
    return stack.reverse().reduce((under, c) => over(c, under), [255, 255, 255, 1]);
  };
  const light = (c) => { const [r, g, b] = c.slice(0, 3).map((v) => { v /= 255; return v <= 0.03928 ? v / 12.92 : ((v + 0.055) / 1.055) ** 2.4; }); return 0.2126 * r + 0.7152 * g + 0.0722 * b; };
  const ratio = (a, b) => { const [x, y] = [light(a), light(b)].sort((p, q) => q - p); return (x + 0.05) / (y + 0.05); };
  const fillsOf = (bar) => {   // a hatch has two colours: its ground and its lines
    const f = getComputedStyle(bar).fill;
    return f.startsWith("url") ? [getComputedStyle(document.querySelector(".hatch-bg")).fill, getComputedStyle(document.querySelector(".hatch-line")).stroke] : [f];
  };

  /* 1 and 4: every text */
  const walk = document.createTreeWalker(document.body, NodeFilter.SHOW_TEXT);
  let texts = 0;
  for (let n = walk.nextNode(); n; n = walk.nextNode()) {
    const e = n.parentElement;
    if (!n.data.trim() || /^(SCRIPT|STYLE|NOSCRIPT|OPTION)$/.test(e.tagName) || !visible(e) || e.closest(".sr")) continue;
    const range = document.createRange(); range.selectNodeContents(n);
    const box = range.getBoundingClientRect();
    if (!box.width || !box.height) continue;
    texts++;
    const css = getComputedStyle(e), svg = e.ownerSVGElement, ctm = svg ? e.getScreenCTM() : null;
    const px = parseFloat(css.fontSize) * (ctm ? Math.min(Math.abs(ctm.a), Math.abs(ctm.d)) : 1);
    if (px < 11.5) say("text " + px.toFixed(1) + "px: " + short(n.data) + " in " + name(e));
    if (px < 13 && e.closest(".prose, .step .pick, .step p:not(.meta), .qa, .callout, .bubble") && !e.closest("code, pre, .meta, table")) say("story text " + px.toFixed(1) + "px: " + short(n.data) + " in " + name(e));
    if (e.closest("button:disabled")) continue;   // WCAG leaves a control that is off out
    const ink = rgba(svg ? css.fill : css.color), bar = svg && e.dataset.bar != null ? svg.querySelector('[data-spot="' + e.dataset.bar + '"]') : null;
    const grounds = bar ? fillsOf(bar).map(rgba) : [behind(svg ? svg.parentElement : e)];
    const need = parseFloat(css.fontSize) >= 24 || (parseFloat(css.fontSize) >= 18.66 && parseInt(css.fontWeight) >= 700) ? 3 : 4.5;
    for (const g of grounds) { const k = ratio(over(ink, g), g); if (k < need) say("contrast " + k.toFixed(2) + ":1 (needs " + need + "): " + short(n.data) + " in " + name(e)); }
  }
  if (texts < 20) say("only " + texts + " texts on the page: it did not draw");

  /* 4: the timeline's marks, against what is behind them: by their outline, or their fill */
  for (const m of document.querySelectorAll(".plot .bar, .plot .said, .plot .mark")) {
    const css = getComputedStyle(m), g = behind(m.ownerSVGElement.parentElement), shades = [css.stroke, ...fillsOf(m)].filter((c) => c && c !== "none");
    const k = Math.max(...shades.map((c) => ratio(over(rgba(c), g), g)));
    if (k < 3) say("mark contrast " + k.toFixed(2) + ":1: " + name(m));
  }

  /* 2: the drawings' scale */
  const drawings = [...document.querySelectorAll(".plot svg, .tl-axis svg")].filter(visible);
  for (const s of drawings) { const m = s.getScreenCTM(); if (Math.abs(m.a - 1) > 0.02 || Math.abs(m.d - 1) > 0.02 || Math.abs(m.b) + Math.abs(m.c) > 0.001) say("a drawing is at " + m.a.toFixed(3) + " by " + m.d.toFixed(3)); }
  if (want.timeline && drawings.length < 2) say("the timeline is not drawn");

  /* 3: width, overlaps, cut text, folded waits */
  const root = document.documentElement;
  if (root.scrollWidth > innerWidth) say("the page is " + root.scrollWidth + "px wide in a window of " + innerWidth);
  if (want.run && root.scrollHeight > innerHeight + 1) say("a run's page is " + root.scrollHeight + "px tall in a window of " + innerHeight);
  const plot = document.querySelector(".plot"), folds = [...document.querySelectorAll(".plot .gap")].map((e) => e.getBoundingClientRect());
  if (want.folds && !folds.length) say("no wait is folded");
  if (folds.length && folds.reduce((n, r) => n + r.width, 0) > plot.clientWidth / 2) say(folds.length + " folded waits take more than half of a timeline " + plot.clientWidth + "px wide");
  const overlaps = (what, list) => {
    const boxes = list.filter(visible).map((e) => [e, e.getBoundingClientRect()]).filter(([, r]) => r.width && r.height);
    for (let i = 0; i < boxes.length; i++) for (let j = i + 1; j < boxes.length; j++) {
      const [a, p] = boxes[i], [b, q] = boxes[j];
      if (Math.min(p.right, q.right) - Math.max(p.left, q.left) > 0.5 && Math.min(p.bottom, q.bottom) - Math.max(p.top, q.top) > 0.5) say(what + " overlap: " + short(a.textContent) + " and " + short(b.textContent));
    }
  };
  for (const s of document.querySelectorAll("svg")) {
    const labels = [...s.querySelectorAll("text")], box = s.getBoundingClientRect();
    overlaps("labels", labels);
    for (const t of labels) { const r = t.getBoundingClientRect(); if (r.left < box.left - 1 || r.right > box.right + 1 || r.top < box.top - 1 || r.bottom > box.bottom + 1) say("a label leaves its drawing: " + short(t.textContent)); }
  }
  for (const row of document.querySelectorAll(".top, .top .right, .facts, .verdicts, .filters, .tl-ctl, .legend, .banner, .step .head, .steps, .track .name")) {
    overlaps("parts of " + name(row), [...row.children]);
    const box = row.getBoundingClientRect();
    if (visible(row) && !row.matches(".steps, .track .name")) for (const k of row.children) { const r = k.getBoundingClientRect(); if (visible(k) && r.width && (r.right > box.right + 1 || r.left < box.left - 1 || (getComputedStyle(row).overflowY === "visible" && (r.bottom > box.bottom + 1 || r.top < box.top - 1)))) say("leaves " + name(row) + ": " + short(k.textContent)); }
  }
  for (const t of document.querySelectorAll("text[data-bar]")) {
    const r = t.getBoundingClientRect(), b = t.ownerSVGElement.querySelector('[data-spot="' + t.dataset.bar + '"]').getBoundingClientRect();
    if (r.right > b.right + 1 || r.left < b.left - 1 || r.top < b.top - 1 || r.bottom > b.bottom + 1) say("a label leaves its bar: " + short(t.textContent));
  }
  for (const t of document.querySelectorAll("text[data-beside]")) {
    const r = t.getBoundingClientRect();
    for (const b of t.ownerSVGElement.querySelectorAll(".bar, .mark, .said, .trouble")) {
      const q = b.getBoundingClientRect();
      if (Math.min(r.right, q.right) - Math.max(r.left, q.left) > 0.5 && Math.min(r.bottom, q.bottom) - Math.max(r.top, q.top) > 4) say("a label lies on " + name(b) + ": " + short(t.textContent));
    }
  }
  for (const e of document.querySelectorAll("body *")) {
    if (!visible(e) || e.closest("svg, .sr") || !e.clientWidth) continue;
    const css = getComputedStyle(e);
    if (e.scrollWidth > e.clientWidth + 1 && css.overflowX === "hidden" && e.textContent.trim() && !e.closest("[title]") && e.tagName !== "SELECT" && css.textOverflow === "ellipsis") say("cut with no title: " + short(e.textContent) + " in " + name(e));
    if (e.scrollWidth > e.clientWidth + 1 && css.overflowX === "hidden" && css.textOverflow !== "ellipsis" && !e.matches(".track, .pane, body, .plot") && !e.closest("[title]")) say("text runs out of " + name(e) + ": " + short(e.textContent));
  }

  /* 5: the room each pane has */
  const of = (q) => { const e = document.querySelector(q); return e && visible(e) ? e.getBoundingClientRect() : null; };
  const banner = of(".banner"), chart = of(".pane.tl"), story = of(".pane.story"), room = {};
  if (want.run && !story) say("the story is not drawn");
  else if (want.run) {
    room.timeline = Math.round((banner || chart || {height: 0}).height); room.story = Math.round(100 * story.height / innerHeight);
    if (want.budget && want.flat && (!banner || banner.height > 64)) say("a run with no compute gives its timeline " + room.timeline + "px (64 at most)");
    if (want.budget && !want.flat && !want.side && story.height < 0.35 * innerHeight) say("the story has " + room.story + "% of the window (35 at least)");
  }
  /* 7: what the page says of each run, against the run */
  const says = (id, text, words) => { for (const w of words) if (!text.includes(w)) say(id + " does not say " + JSON.stringify(w) + ": " + JSON.stringify(text.slice(0, 160))); };
  if (want.run) says(want.name, document.querySelector(".top").textContent + document.querySelector(".facts").textContent, want.words);
  else {
    const rows = [...document.querySelectorAll("table.runs tbody tr")];
    if (rows.length !== want.rows.length) say(rows.length + " rows for " + want.rows.length + " runs");
    rows.forEach((e, i) => { if (want.rows[i]) says("row " + (i + 1), e.textContent, want.rows[i]); });
  }
  return {bad, texts, labels: document.querySelectorAll(".plot text").length, bars: document.querySelectorAll(".plot .bar").length, room};
})
"""


class Ended(RuntimeError):
    """The browser itself died, whatever it was showing."""


class Chrome:
    """A headless Chrome with one tab, spoken to in its own protocol over two pipes (its fd 3 and 4)."""

    def __init__(self, program: str) -> None:
        self.profile = tempfile.mkdtemp(prefix="agentic-view-chrome-")
        to_read, self.write = os.pipe()
        self.read, to_write = os.pipe()
        high = [fcntl.fcntl(fd, fcntl.F_DUPFD, 20) for fd in (to_read, to_write)]   # clear of 3 and 4 themselves
        self.process = subprocess.Popen(
            ["/bin/sh", "-c", f'exec "$@" 3<&{high[0]} 4>&{high[1]}', "sh", program, "--headless=new", "--remote-debugging-pipe",
             f"--user-data-dir={self.profile}", "--no-first-run", "--no-default-browser-check", "--disable-background-networking",
             "--disable-component-update", "--disable-extensions", "--hide-scrollbars", "about:blank"],
            pass_fds=high, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        for fd in (to_read, to_write, *high):
            os.close(fd)
        self.buffer, self.ids, self.session, self.events = b"", itertools.count(1), None, []
        target = self.send("Target.createTarget", url="about:blank")["targetId"]
        self.session = self.send("Target.attachToTarget", targetId=target, flatten=True)["sessionId"]
        for domain in ("Page", "Runtime", "Network", "Log"):
            self.send(f"{domain}.enable")

    def _next(self) -> dict[str, Any]:
        while b"\0" not in self.buffer:
            got = os.read(self.read, 1 << 20)
            if not got:
                raise Ended("the browser ended")
            self.buffer += got
        message, self.buffer = self.buffer.split(b"\0", 1)
        return json.loads(message)

    def send(self, method: str, **params: Any) -> dict[str, Any]:
        mine = next(self.ids)
        call = {"id": mine, "method": method, "params": params, **({"sessionId": self.session} if self.session else {})}
        try:
            os.write(self.write, json.dumps(call).encode() + b"\0")
        except BrokenPipeError:
            raise Ended("the browser ended") from None
        while True:
            got = self._next()
            if got.get("id") == mine:
                if "error" in got:
                    raise RuntimeError(f"{method}: {got['error']}")
                return got["result"]
            if "method" in got:
                self.events.append(got)

    def run(self, script: str) -> Any:
        got = self.send("Runtime.evaluate", expression=script, awaitPromise=True, returnByValue=True)
        if "exceptionDetails" in got:
            raise RuntimeError(got["exceptionDetails"].get("exception", {}).get("description") or got["exceptionDetails"]["text"])
        return got["result"].get("value")

    def go(self, url: str, size: tuple[int, int], theme: str) -> None:
        self.send("Emulation.setDeviceMetricsOverride", width=size[0], height=size[1], deviceScaleFactor=2, mobile=False)
        self.send("Emulation.setEmulatedMedia", features=[{"name": "prefers-color-scheme", "value": theme}])
        self.send("Page.navigate", url="about:blank")   # the same page with another hash would not load again
        self.events.clear()
        self.send("Page.navigate", url=url)
        for _ in range(200):
            if self.run("document.readyState === 'complete' && location.href !== 'about:blank'"):
                break
            time.sleep(0.05)
        self.settle()

    def settle(self) -> None:
        self.run("new Promise((done) => requestAnimationFrame(() => requestAnimationFrame(() => done(1))))")

    def picture(self, path: Path) -> None:
        path.write_bytes(base64.b64decode(self.send("Page.captureScreenshot", format="png")["data"]))

    def complaints(self, page: str) -> list[str]:
        """What the page logged as an error or threw, and what it asked the network for, since `go`."""
        out = []
        for e in self.events:
            p = e.get("params", {})
            if e["method"] == "Runtime.exceptionThrown":
                d = p["exceptionDetails"]
                out.append(f"threw: {d.get('exception', {}).get('description') or d['text']}")
            elif e["method"] == "Runtime.consoleAPICalled" and p["type"] in ("error", "assert"):
                out.append(f"console.error: {[a.get('value') or a.get('description') for a in p['args']]}")
            elif e["method"] == "Log.entryAdded" and p["entry"]["level"] == "error":
                out.append(f"logged: {p['entry']['text']}")
            elif e["method"] == "Network.requestWillBeSent" and p["request"]["url"].split("#")[0] != page:
                out.append(f"asked the network for {p['request']['url'][:120]}")
        return out

    def close(self) -> None:
        try:
            self.session = None
            self.send("Browser.close")
        except (RuntimeError, OSError):
            pass
        try:
            self.process.wait(timeout=10)
        except subprocess.TimeoutExpired:
            self.process.kill()
            self.process.wait()
        for fd in (self.read, self.write):
            os.close(fd)
        shutil.rmtree(self.profile, ignore_errors=True)


# A click on one route of the facilities: the list stays open, that row is marked, and it is not chosen before it is asked for.
CHOOSE = """(async () => {
  const frame = () => new Promise((done) => requestAnimationFrame(() => requestAnimationFrame(done))), marked = () => [...document.querySelectorAll(".matrix tbody tr")].findIndex((e) => e.matches(".on"));
  if (marked() !== -1) throw new Error("a route is marked before one is chosen");
  document.querySelector(".matrix summary").click(); await frame();
  document.querySelectorAll(".matrix tbody tr")[NTH].click(); await frame();
  if (!document.querySelector(".matrix").open || marked() !== NTH) throw new Error("the route that was chosen is not marked, or the facilities closed");
})()"""


def words(r: dict[str, Any]) -> list[str]:
    """What the page must say of a run wherever it names it, in the table and on the run's own page."""
    spend, none = r["spend"], r["compute"]["state"] == "none"
    amount = "none" if none else "not stated"
    if spend and (spend["amount"] or not none):
        amount = f"{float(format(spend['amount'], '.3g')):.10f}".rstrip("0").rstrip(".")   # three figures, as the page rounds
    said = [r["scenario"], {"OK": "Passed", "FAILED": "Failed"}.get(r["verdict"]), r["facility"], r["route"] and f"{r['route']} route", r["operator"],
            *r["compute"]["label"].split(" · "), amount, *((spend["unit"], *spend["other"]) if spend and amount != "none" else ()),
            "at most" if spend and spend["at_most"] else "at least" if spend and spend["at_least"] else None]
    return [w for w in said if w]


def waits(r: dict[str, Any]) -> int:
    """About how many waits the page can fold in a run: how often no call began or ended for some while."""
    times = sorted(t for c in r["calls"] for t in (c["t0"], c["t1"]) if t is not None)
    return sum(b - a > 20 for a, b in itertools.pairwise(times))


def states(data: dict[str, Any]) -> list[dict[str, Any]]:
    """The five states every change is judged on, then the same page used: the facilities folded, one of their routes
    chosen, a pane beside the other, waits folded, the run with the most of them folded in a narrow pane, a zoom, a failure
    picked, the timeline of a run with no compute shown, and where the page has one, a run whose compute was left up, one
    whose stop was not confirmed, and one with its reasons listed. A scenario's run is its newest that failed, else its newest."""
    def of(scenario: str) -> dict[str, Any]:
        runs = [r for r in data["runs"] if r["scenario"] == scenario and r["timed"]]
        if not runs:
            raise LookupError(f"the page has no timed run of {scenario}")
        return next((r for r in runs if r["verdict"] == "FAILED"), runs[0])

    def run(name: str, scenario: str, extra: str = "", **more: Any) -> dict[str, Any]:
        r = of(scenario)
        flat = r["compute"]["state"] == "none" and "tl=1" not in extra
        return {"name": name, "hash": f"#run={r['id']}{extra}", "run": True, "flat": flat, "timeline": not flat, "side": "side=1" in extra, "words": words(r), **more}

    failed = of("partition_choice")
    step = next((f"c{c['calls'][0]}" for c in failed["checks"] if c["tier"] == "failed" and c["calls"]), "end")
    wall = of("stop_while_running")["wall"]
    left = {state: next((r for r in data["runs"] if r["timed"] and r["compute"]["state"] == state), None) for state in ("left", "draining")}
    rows = [words(r) + [c["name"] for c in r["checks"] if c["tier"] == "failed"][:1] for r in data["runs"]]
    routes = [(f["id"], route) for f in data["facilities"] for route in f["routes"]]
    here = [(r["facility"], r["route"]) for r in data["runs"]]
    chosen = max(routes, key=here.count, default=None)   # the route with the most runs on the page: maybe none
    waited = max((r for r in data["runs"] if r["timed"] and r["compute"]["state"] != "none"), key=waits)
    return [{"name": "overview", "hash": "", "before": "document.querySelector('.matrix').open = true", "run": False, "rows": rows},
            *[run(s, s) for s in RUNS], {"name": "used-ledger", "hash": "", "run": False, "rows": rows},
            *[{"name": f"used-{state}", "hash": f"#run={r['id']}", "run": True, "flat": False, "timeline": True, "side": False, "words": words(r)} for state, r in left.items() if r],
            *[{"name": "used-reasons", "hash": f"#run={r['id']}", "run": True, "flat": False, "timeline": True, "side": False, "words": words(r),
               "before": "document.querySelector('.verdicts [aria-expanded]').click()"}
              for r in data["runs"] if r["timed"] and r["compute"]["state"] != "none" and sum(c["tier"] == "failed" for c in r["checks"]) > 2][:1],
            run("used-side-by-side", "partition_choice", f"&side=1&step={step}"), run("used-failure-picked", "partition_choice", f"&step={step}"),
            run("used-waits-folded", "stop_while_running", "&waits=1", folds=True),
            {"name": "used-many-folded", "hash": f"#run={waited['id']}&side=1&waits=1", "run": True, "flat": False, "timeline": True, "side": True, "words": words(waited),
             "folds": waits(waited) > 0, "before": "document.querySelector('.work').style.setProperty('--part', '480px')"},
            *([{"name": "used-facility-chosen", "hash": "", "run": False, "rows": [row for row, at in zip(rows, here, strict=True) if at == chosen],
                "before": CHOOSE.replace("NTH", str(routes.index(chosen)))}] if chosen else []),
            run("used-zoomed", "batch_sized_by_user", "&t0=60&t1=125"),
            run("used-zoomed-in-a-wait", "stop_while_running", f"&t0={wall * 0.3:.0f}&t1={wall * 0.5:.0f}&waits=1"),
            run("used-no-compute-shown", NO_COMPUTE, "&tl=1"),
            run("used-all-open", "partition_choice", before="for (const d of document.querySelectorAll('.story details')) d.open = true")]


def main() -> int:
    p = argparse.ArgumentParser(description=(__doc__ or "").split("\n\n")[0])
    p.add_argument("page", type=Path, help="the page `python -m agentic view` wrote")
    p.add_argument("--shots", type=Path, help="the folder for the pictures (none are kept without it)")
    p.add_argument("--every-run", action="store_true", help="look at every run on the page as well, in the smaller window (no pictures)")
    p.add_argument("--chrome", help="the browser's program (default: an installed Chrome or Chromium)")
    a = p.parse_args()
    program = a.chrome or next((found for c in CHROMES if (found := shutil.which(c))), None)
    if program is None:
        print("no Chrome or Chromium found: name one with --chrome", file=sys.stderr)
        return 2
    found = re.search(r'<script type="application/json" id="view-data">(.*?)</script>', a.page.read_text(encoding="utf-8"), re.S)
    if found is None:
        print(f"{a.page} is not a page of `python -m agentic view`", file=sys.stderr)
        return 2
    data = json.loads(found.group(1))
    try:
        todo = [(size, theme, state) for size, theme in itertools.product(SIZES, THEMES) for state in states(data)]
    except LookupError as exc:
        print(exc, file=sys.stderr)
        return 2
    for r in data["runs"] if a.every_run else ():
        flat = not r["timed"] or r["compute"]["state"] == "none"
        todo.append((SIZES[0], "light", {"name": r["id"], "hash": f"#run={r['id']}", "run": True, "flat": flat, "timeline": not flat, "side": False, "words": words(r), "no_picture": True}))
    if a.shots:
        a.shots.mkdir(parents=True, exist_ok=True)
    url = a.page.resolve().as_uri()

    def look_at(chrome: Chrome, size: tuple[int, int], theme: str, state: dict[str, Any]) -> tuple[bool, str]:
        chrome.go(url + state["hash"], size, theme)
        got: dict[str, Any] = {"bad": [], "texts": 0, "bars": 0, "labels": 0, "room": {}}
        try:
            if state.get("before"):
                chrome.run(state["before"])
                chrome.settle()
            got = chrome.run(f"({AUDIT})({json.dumps({**state, 'budget': size == (1280, 800)})})")
        except Ended:
            raise
        except RuntimeError as exc:   # nothing drawn to look at: said as what it is
            got["bad"] = [f"the page could not be looked at: {str(exc).splitlines()[0]}"]
        bad = got["bad"] + chrome.complaints(url)
        if a.shots and not state.get("no_picture"):
            chrome.picture(a.shots / f"{state['name']}-{size[0]}x{size[1]}-{theme}.png")
        room = f"timeline {got['room']['timeline']}px, story {got['room']['story']}%" if got["room"] else ""
        line = f"{'FAIL' if bad else 'ok  '} {state['name']:24} {size[0]}x{size[1]} {theme:5} {got['texts']:4} texts {got['bars']:3} bars {got['labels']:3} labels  {room}"
        return not bad, "\n       ".join([line, *bad])

    def look(part: list[Any]) -> list[tuple[bool, str]]:
        """What each of these states came to, in a browser of its own. Chrome can die of itself, so a state it died on gets
        one more, new browser; a state that ends two of them has failed."""
        out, chrome = [], Chrome(program)
        try:
            for size, theme, state in part:
                for last in (False, True):
                    try:
                        out.append(look_at(chrome, size, theme, state))
                        break
                    except Ended:
                        chrome.close()
                        chrome = Chrome(program)
                        if last:
                            out.append((False, f"FAIL {state['name']:24} {size[0]}x{size[1]} {theme:5} the browser ended twice on it"))
        finally:
            chrome.close()
        return out

    with ThreadPoolExecutor(BROWSERS) as pool:
        parts = list(pool.map(look, [todo[k::BROWSERS] for k in range(BROWSERS)]))
    done = [parts[k % BROWSERS][k // BROWSERS] for k in range(len(todo))]   # in the order asked
    print("\n".join(line for _, line in done))
    passed = sum(ok for ok, _ in done)
    print(f"{passed} of {len(done)} states passed")
    return 0 if passed == len(done) else 1


if __name__ == "__main__":
    raise SystemExit(main())
