// The node telemetry page's reload, in jsdom (tests/test_dashboard_keep_view.py). Usage: node dashboard_reload_probe.js
// <jsdom package dir> <page.html> <hash> <saved view JSON, or "">. Opens the page at the hash with that view in
// sessionStorage (as the served page's last reload left it), then fires its reload timer by hand. Prints one JSON
// object: the errors, the view on screen after the boot (the job's page's scroll too), whether the saved view was read
// once, the reload timer's delay (null: none — the page written to a file never reloads), and the view the timer saved
// for the next boot.
// No network: the page is inline; the canvas is a no-op; jsdom's location.reload() is a no-op ("Not implemented").
const {JSDOM, VirtualConsole} = require(process.argv[2]);
const fs = require("fs");
const html = fs.readFileSync(process.argv[3], "utf8");
const [hash, saved] = [process.argv[4], process.argv[5]];
const errors = [];
const vc = new VirtualConsole();
vc.on("jsdomError", (e) => { if (!/Not implemented/.test(String(e.message))) errors.push("jsdomError: " + (e.stack || e.message)); });
vc.on("error", (e) => errors.push("console.error: " + e));
const noop = () => {};
const ctx = () => new Proxy({}, {get: (t, k) => (k in t ? t[k] : (k === "createPattern" ? () => ({setTransform: noop}) : noop)),
                                 set: (t, k, v) => { t[k] = v; return true; }});
const timers = [];   // [callback, delay]: kept, not run, so the probe fires the reload itself
const dom = new JSDOM(html, {
  runScripts: "dangerously", pretendToBeVisual: true, virtualConsole: vc, url: "http://127.0.0.1:8765/#" + hash,
  beforeParse(w) {
    w.HTMLCanvasElement.prototype.getContext = function () { return ctx(); };
    w.matchMedia = () => ({matches: false, addEventListener: noop});
    w.DOMMatrix = class { scale() { return this; } };
    w.scrollTo = noop;
    w.setTimeout = (fn, ms) => { timers.push([fn, ms]); return timers.length; };
    if (saved) w.sessionStorage.setItem("hpcb-dashboard-view", saved);
    w.addEventListener("error", (e) => errors.push("window.error: " + ((e.error && e.error.stack) || e.message)));
  },
});
const w = dom.window, doc = w.document;
const drawer = doc.querySelector(".drawer");
const out = {
  drawerOpen: !!(drawer && drawer.classList.contains("open")),
  lead: (doc.querySelector(".drawer h2.lead") || {}).textContent || null,
  openDisclosures: [...doc.querySelectorAll("details[open]")].map((d) => d.className),
  drawerScrollTop: (doc.querySelector(".drawer .dr-b") || {}).scrollTop ?? null,
  savedViewLeft: w.sessionStorage.getItem("hpcb-dashboard-view"),
};
const reload = timers.find(([, ms]) => ms >= 1000);
out.reloadDelayMs = reload ? reload[1] : null;
if (reload) {
  reload[0]();   // the timer fires; no input since the boot, so it saves the view and reloads
  out.savedForNextBoot = JSON.parse(w.sessionStorage.getItem("hpcb-dashboard-view"));
}
out.errors = errors;
console.log(JSON.stringify(out));
