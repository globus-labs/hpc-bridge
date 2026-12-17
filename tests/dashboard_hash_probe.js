// The node telemetry page opened with a given URL hash, in jsdom (tests/test_dashboard_legible_r3.py; the review of
// #397's probe). Usage: node dashboard_hash_probe.js <jsdom package dir> <page.html> <hash>. Prints one JSON object: the
// errors, the overview's rows, and whether the job page still closes once the hash is cleared (a bad hash must never
// wedge the page). No network: the page is inline; the canvas is a no-op.
const {JSDOM, VirtualConsole} = require(process.argv[2]);
const fs = require("fs");
const html = fs.readFileSync(process.argv[3], "utf8");
const errors = [];
const vc = new VirtualConsole();
vc.on("jsdomError", (e) => { if (!/Not implemented/.test(String(e.message))) errors.push("jsdomError: " + e.message); });
vc.on("error", (e) => errors.push("console.error: " + e));
const noop = () => {};
const ctx = () => new Proxy({}, {get: (t, k) => (k in t ? t[k] : (k === "createPattern" ? () => ({setTransform: noop}) : noop)),
                                 set: (t, k, v) => { t[k] = v; return true; }});
const dom = new JSDOM(html, {
  runScripts: "dangerously", pretendToBeVisual: true, virtualConsole: vc,
  url: "http://127.0.0.1:8765/#" + process.argv[4],
  beforeParse(w) {
    w.HTMLCanvasElement.prototype.getContext = function () { return ctx(); };
    w.matchMedia = () => ({matches: false, addEventListener: noop});
    w.DOMMatrix = class { scale() { return this; } };
    w.scrollTo = noop;
    w.addEventListener("error", (e) => errors.push("window.error: " + ((e.error && e.error.message) || e.message)));
  },
});
const w = dom.window, doc = w.document;
const drawer = doc.querySelector(".drawer");
const rows = doc.querySelectorAll("tr.jrow").length;
const opened = !!(drawer && drawer.classList.contains("open"));
const shown = doc.querySelector(".drawer .seg button[aria-pressed='true']");
const metric = shown ? shown.textContent : null;
w.location.hash = "";
w.dispatchEvent(new w.HashChangeEvent("hashchange"));
console.log(JSON.stringify({errors, rows, opened, metric,
                            drawerStillOpenAfterHashCleared: !!(drawer && drawer.classList.contains("open"))}));
